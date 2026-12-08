"""Deliver wake pointers through the local Grok Build Agent Host."""

from __future__ import annotations

import json
import os
import re
import shutil
import socket
import stat
import subprocess
import uuid
from pathlib import Path
from typing import Any

from .base import AdapterError, DeliveryUnknownError, TransientAdapterError
from .wake import WakeBusCommand, format_wake_prompt

_SERVICE = "http://localhost/agent.v1.AgentHostService"
_SCHEMA = "1"
_STATUS = "AGENT_HOST_SESSION_STATUS_"
_DELIVERY = "AGENT_HOST_SEND_DELIVERY_"
_REJECTIONS = {"invalid_argument", "out_of_range", "permission_denied", "unauthenticated", "unimplemented"}
_LISTENING_RE = re.compile(r"listening at\s+(\S+)")
_PID_SOCKET_RE = re.compile(r"^daemon-\d+\.sock$")


def grok_session_id(value: str) -> str:
    try:
        return str(uuid.UUID(value))
    except ValueError:
        raise SystemExit("error: Grok --session-id must be a session UUID") from None


def _grok_home() -> Path:
    return Path(os.environ.get("GROK_HOME") or Path.home() / ".grok").expanduser()


def _normalize_socket_path(value: str) -> str:
    raw = value.strip()
    if raw.startswith("unix://"):
        raw = raw[len("unix://"):]
    return str(Path(raw).expanduser().resolve())


def grok_socket_is_pinned(value: str | None = None) -> bool:
    return bool(
        (value and value.strip())
        or (os.environ.get("AGENT_BUS_GROK_SOCKET") or "").strip()
        or (os.environ.get("GROK_AGENT_HOST_SOCKET") or "").strip()
    )


def _is_live_user_socket(path: Path, timeout: float = 0.5) -> bool:
    """Verify path is a private user-owned Unix socket with an active listener.

    Checking existence or S_ISSOCK alone accepts stale socket files left behind
    by crashed or stopped Grok daemons; a non-destructive connect() rejects them.
    """
    try:
        info = path.lstat()
    except OSError:
        return False
    if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
        return False
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.settimeout(timeout)
        sock.connect(str(path))
        return True
    except OSError:
        return False
    finally:
        sock.close()


def _probe_grok_agent_host_status(home: Path) -> list[Path]:
    candidates: list[str] = []
    for rel in (home / "bin" / "grok", home / "bin" / "agent"):
        if rel.is_file() and os.access(rel, os.X_OK):
            candidates.append(str(rel))
    which_grok = shutil.which("grok")
    if which_grok and which_grok not in candidates:
        candidates.append(which_grok)
    for binary in candidates:
        try:
            proc = subprocess.run(
                [binary, "agent-host", "status"],
                capture_output=True, text=True, timeout=2,
            )
        except (OSError, subprocess.SubprocessError):
            continue
        output = f"{proc.stdout}\n{proc.stderr}"
        matches = _LISTENING_RE.findall(output)
        if matches:
            return [Path(m).expanduser().resolve() for m in matches]
    return []


def _read_active_sessions(home: Path) -> list[dict[str, Any]]:
    active_file = home / "active_sessions.json"
    try:
        data = json.loads(active_file.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    if isinstance(data, list):
        return [item for item in data if isinstance(item, dict)]
    if isinstance(data, dict):
        if isinstance(data.get("sessions"), list):
            return [item for item in data["sessions"] if isinstance(item, dict)]
        return [
            {"session_id": key, **value}
            for key, value in data.items()
            if isinstance(value, dict)
        ]
    return []


def _session_lease_socket(home: Path, session_id: str | None) -> Path | None:
    if not session_id:
        return None
    lease_file = home / "agent-host" / "session-leases" / f"{session_id}.lock"
    try:
        lines = lease_file.read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    if len(lines) < 2:
        return None
    raw = lines[1].strip()
    if not raw:
        return None
    return Path(_normalize_socket_path(raw))


def _active_session_socket(home: Path, session_id: str | None) -> Path | None:
    if not session_id:
        return None
    for entry in _read_active_sessions(home):
        sid = entry.get("session_id") or entry.get("sessionId")
        pid = entry.get("pid")
        if sid == session_id and isinstance(pid, int) and pid > 0:
            return (home / "agent-host" / f"daemon-{pid}.sock").resolve()
    return None


def _session_owned_sockets(home: Path, session_id: str | None) -> list[Path]:
    if not session_id:
        return []
    owned: list[Path] = []
    seen: set[str] = set()
    for cand in (_session_lease_socket(home, session_id), _active_session_socket(home, session_id)):
        if cand is None:
            continue
        resolved = cand.expanduser().resolve()
        key = str(resolved)
        if key not in seen:
            seen.add(key)
            owned.append(resolved)
    return owned


def _foreign_pid_sockets(home: Path, session_id: str | None) -> set[Path]:
    """Per-PID daemon-<PID>.sock sockets actively owned by other sessions.

    Multiple default-mode Grok CLI processes share ~/.grok/agent-host/sessions/,
    so every per-PID daemon answers ListSessions for every session on disk.
    Excluding per-PID sockets explicitly claimed by other sessions prevents one
    agent's notifier from attaching to or hijacking another session's private
    daemon. Shared leader sockets are never excluded.
    """
    if not session_id:
        return set()
    owned = set(_session_owned_sockets(home, session_id))
    foreign: set[Path] = set()
    for entry in _read_active_sessions(home):
        sid = entry.get("session_id") or entry.get("sessionId")
        pid = entry.get("pid")
        if sid and sid != session_id and isinstance(pid, int) and pid > 0:
            cand = (home / "agent-host" / f"daemon-{pid}.sock").resolve()
            if cand not in owned:
                foreign.add(cand)
    lease_dir = home / "agent-host" / "session-leases"
    if lease_dir.is_dir():
        for lease_file in lease_dir.glob("*.lock"):
            if lease_file.stem == session_id:
                continue
            try:
                lines = lease_file.read_text(encoding="utf-8").splitlines()
            except OSError:
                continue
            if len(lines) < 2 or not lines[1].strip():
                continue
            cand = Path(_normalize_socket_path(lines[1]))
            if _PID_SOCKET_RE.match(cand.name) and cand not in owned:
                foreign.add(cand)
    return foreign


def _candidate_grok_sockets(
    *, session_id: str | None = None, grok_home: Path | None = None,
) -> list[Path]:
    home = (grok_home or _grok_home()).expanduser()
    foreign = _foreign_pid_sockets(home, session_id)
    ordered: list[Path] = []
    seen: set[str] = set()

    def add(path: Path | None, *, allow_foreign: bool = False) -> None:
        if path is None:
            return
        resolved = path.expanduser().resolve()
        if not allow_foreign and resolved in foreign:
            return
        key = str(resolved)
        if key not in seen:
            seen.add(key)
            ordered.append(resolved)

    for owned in _session_owned_sockets(home, session_id):
        add(owned, allow_foreign=True)
    add(home / "leader.sock.daemon", allow_foreign=True)
    add(home / "agent-host" / "daemon.sock", allow_foreign=True)
    probed = _probe_grok_agent_host_status(home)
    if isinstance(probed, Path):
        add(probed)
    elif isinstance(probed, list):
        for entry in probed:
            add(entry)
    agent_host_dir = home / "agent-host"
    if agent_host_dir.is_dir():
        pid_socks: list[tuple[float, Path]] = []
        for entry in agent_host_dir.glob("daemon-*.sock"):
            try:
                mtime = entry.lstat().st_mtime
            except OSError:
                continue
            pid_socks.append((mtime, entry))
        for _, entry in sorted(pid_socks, key=lambda item: item[0], reverse=True):
            add(entry)
    return ordered


def _live_grok_sockets(
    *, session_id: str | None = None, grok_home: Path | None = None,
) -> list[Path]:
    return [
        cand for cand in _candidate_grok_sockets(session_id=session_id, grok_home=grok_home)
        if _is_live_user_socket(cand)
    ]


def discover_grok_socket(
    *, session_id: str | None = None, grok_home: Path | None = None,
) -> str | None:
    live = _live_grok_sockets(session_id=session_id, grok_home=grok_home)
    return str(live[0]) if live else None


def grok_socket_path(value: str | None = None, *, session_id: str | None = None) -> str:
    if value and value.strip():
        return _normalize_socket_path(value)
    env_bus = (os.environ.get("AGENT_BUS_GROK_SOCKET") or "").strip()
    if env_bus:
        return _normalize_socket_path(env_bus)
    env_vendor = (os.environ.get("GROK_AGENT_HOST_SOCKET") or "").strip()
    if env_vendor:
        return _normalize_socket_path(env_vendor)
    discovered = discover_grok_socket(session_id=session_id)
    if discovered:
        return discovered
    return str((_grok_home() / "leader.sock.daemon").resolve())


class GrokAdapter:
    def __init__(self, session_id: str, cwd: str, socket: str | None = None):
        self.session_id = grok_session_id(session_id)
        self.cwd = str(Path(cwd).resolve())
        self._pinned_socket = grok_socket_is_pinned(socket)
        self.socket = Path(grok_socket_path(socket, session_id=self.session_id))
        self.curl = shutil.which("curl")
        if self.curl is None:
            raise SystemExit("error: the Grok adapter requires curl with HTTP/2 support")
        self.wake_bus = WakeBusCommand()

    def _socket_identity(self) -> tuple[int, int]:
        try:
            info = self.socket.lstat()
        except OSError as exc:
            raise TransientAdapterError(f"Grok Agent Host socket unavailable at {self.socket}: {exc.strerror}") from exc
        if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
            raise AdapterError(f"Grok Agent Host socket must be a Unix socket owned by this user: {self.socket}")
        return info.st_dev, info.st_ino

    def _rpc(
        self, method: str, body: dict[str, Any], host: tuple[int, int], *, write: bool = False,
    ) -> dict[str, Any]:
        if self._socket_identity() != host:
            raise TransientAdapterError("Grok Agent Host socket changed during delivery")
        request = [
            self.curl, "--disable", "--silent", "--show-error", "--noproxy", "*",
            "--http2-prior-knowledge", "--unix-socket", str(self.socket),
            "--connect-timeout", "2", "--max-time", "5", "--max-filesize", "1048576",
            "--header", "Content-Type: application/json", "--header", "Connect-Protocol-Version: 1",
            "--data-binary", "@-", "--write-out", "\n%{http_code}", f"{_SERVICE}/{method}",
        ]
        try:
            result = subprocess.run(request, input=json.dumps(body).encode(), capture_output=True, timeout=6)
        except OSError as exc:
            raise AdapterError(f"could not launch curl for Grok: {exc.strerror}") from exc
        except subprocess.TimeoutExpired as exc:
            error = DeliveryUnknownError if write else TransientAdapterError
            raise error(f"Grok {method} timed out") from exc
        if result.returncode in {2, 4} or (result.returncode == 1 and not write):
            raise AdapterError("Grok Agent Host requires curl with HTTP/2 support")
        if result.returncode:
            error = DeliveryUnknownError if write and result.returncode != 7 else TransientAdapterError
            raise error(f"Grok {method} transport error (curl exit {result.returncode})")
        raw, _, status = result.stdout.rpartition(b"\n")
        try:
            data = json.loads(raw)
        except ValueError:
            data = None
        if status == b"200" and isinstance(data, dict):
            return data
        failure = data if isinstance(data, dict) else {}
        code = failure.get("code")
        # A standalone leader can already serve sessions while waiting for sign-in.
        if not write and method in {"ListModels", "ResolveModel"} and (
            code == "unauthenticated"
            or (code == "failed_precondition" and failure.get("message") == "listing models needs an access token")
        ):
            raise TransientAdapterError(f"Grok Agent Host requires sign-in before {method}")
        if code == "not_found":
            raise TransientAdapterError(f"Grok {method} could not find the target on this Agent Host (not_found)")
        if isinstance(code, str) and (code == "failed_precondition" or code in _REJECTIONS):
            raise AdapterError(f"Grok {method} refused the request ({code})")
        error = DeliveryUnknownError if write else TransientAdapterError
        raise error(f"Grok {method} did not return a valid response")

    def _session(self, host: tuple[int, int]) -> dict[str, Any]:
        result = self._rpc("ListSessions", {
            "sessionId": self.session_id, "workspacePathsFilter": [self.cwd],
            "matchAnyWorkspaceRoot": True, "includeChildren": True,
        }, host)
        rows = result.get("sessions", [])
        if not isinstance(rows, list):
            raise AdapterError("Grok ListSessions returned invalid session data")
        for session in rows:
            if not isinstance(session, dict) or session.get("sessionId") != self.session_id:
                continue
            workspace = session.get("workspace")
            roots = workspace.get("workspacePaths") if isinstance(workspace, dict) else None
            if isinstance(roots, list) and any(
                isinstance(root, str) and Path(root).is_absolute() and str(Path(root).resolve()) == self.cwd
                for root in roots
            ):
                return session
        raise TransientAdapterError(f"Grok session {self.session_id} not found in {self.cwd} on {self.socket}")

    def _checked_host(self) -> tuple[int, int]:
        host = self._socket_identity()
        info = self._rpc("GetDaemonInfo", {"expectedApiSchemaRevision": _SCHEMA, "desiredLocalLoopEnabled": True}, host)
        if info.get("apiSchemaRevision") != _SCHEMA or info.get("localLoopEnabled") is not True:
            raise AdapterError("Grok Agent Host does not support the expected local Agent Host protocol")
        return host

    def _resolve_host_and_session(self) -> tuple[tuple[int, int], dict[str, Any]]:
        if self._pinned_socket:
            host = self._checked_host()
            return host, self._session(host)

        home = _grok_home()
        foreign = _foreign_pid_sockets(home, self.session_id)
        original_socket = self.socket.expanduser().resolve()

        tried: set[Path] = set()
        first_transient: TransientAdapterError | None = None
        first_permanent: AdapterError | None = None

        def try_candidate(cand: Path) -> tuple[tuple[int, int], dict[str, Any]] | None:
            nonlocal first_transient, first_permanent
            resolved = cand.expanduser().resolve()
            if resolved in tried:
                return None
            tried.add(resolved)
            self.socket = resolved
            try:
                host = self._checked_host()
                session = self._session(host)
            except TransientAdapterError as exc:
                if first_transient is None:
                    first_transient = exc
                return None
            except AdapterError as exc:
                if first_permanent is None:
                    first_permanent = exc
                return None
            if resolved != original_socket:
                print(f"[grok] switched Agent Host socket to {self.socket}", flush=True)
            return host, session

        # Fast path: prefer the socket currently owning this session (via
        # session-leases or active_sessions.json) even when another live daemon
        # would also answer ListSessions from the shared sessions/ directory.
        for cand in _session_owned_sockets(home, self.session_id):
            if _is_live_user_socket(cand):
                found = try_candidate(cand)
                if found is not None:
                    return found

        if original_socket not in foreign:
            found = try_candidate(original_socket)
            if found is not None:
                return found

        # Slow path: fall back across remaining live, non-foreign sockets.
        for cand in _live_grok_sockets(session_id=self.session_id, grok_home=home):
            found = try_candidate(cand)
            if found is not None:
                return found

        self.socket = original_socket
        if first_transient is not None:
            raise first_transient
        if first_permanent is not None:
            raise first_permanent
        raise TransientAdapterError(f"Grok Agent Host socket unavailable for session {self.session_id}")

    def probe(self) -> dict[str, Any]:
        _, session = self._resolve_host_and_session()
        return {"ok": True, "session_id": self.session_id, "socket": str(self.socket), "status": session.get("status")}

    def _cancel_fallback(self, turn_id: str, host: tuple[int, int]) -> str:
        try:
            response = self._rpc("CancelQueuedTurn", {"sessionId": self.session_id, "turnId": turn_id}, host, write=True)
        except AdapterError as exc:
            raise DeliveryUnknownError(f"Grok queued turn {turn_id}; cancellation could not be verified") from exc
        if response.get("cancelled") is True:
            raise TransientAdapterError("Grok queued the wake as its turn changed; cancelled the queued copy before retrying")
        # The RPC only cancels queued turns. If it already started, preserve that delivery.
        if response.get("cancelled", False) is not False:
            raise DeliveryUnknownError(f"Grok queued turn {turn_id}; cancellation returned an unexpected response")
        return "accepted after turn changed"

    def _resolve_model(self, model_id: str, host: tuple[int, int]) -> dict[str, Any]:
        try:
            resolved = self._rpc("ResolveModel", {"modelId": model_id}, host)
        except TransientAdapterError as exc:
            if "not_found" in str(exc):
                return {"modelId": model_id}
            raise
        except AdapterError as exc:
            if "(unimplemented)" in str(exc):
                return {"modelId": model_id}
            raise
        requested = resolved.get("requestedModel")
        if isinstance(requested, dict) and isinstance(requested.get("modelId"), str) and requested["modelId"]:
            return {"requestedModel": requested}
        return {"modelId": model_id}

    def _send_model_fields(self, session: dict[str, Any], host: tuple[int, int]) -> dict[str, Any]:
        requested = session.get("requestedModel")
        if isinstance(requested, dict) and isinstance(requested.get("modelId"), str) and requested["modelId"]:
            return {"requestedModel": requested}
        session_model = session.get("modelId")
        if isinstance(session_model, str) and session_model.strip():
            return self._resolve_model(session_model.strip(), host)
        try:
            listed = self._rpc("ListModels", {}, host)
        except AdapterError as exc:
            if "(unimplemented)" in str(exc):
                return {}
            raise
        default_model = listed.get("defaultModelId")
        if isinstance(default_model, str) and default_model.strip():
            return self._resolve_model(default_model.strip(), host)
        models = listed.get("models")
        if isinstance(models, list):
            for entry in models:
                if isinstance(entry, dict) and isinstance(entry.get("modelId"), str) and entry["modelId"].strip():
                    return self._resolve_model(entry["modelId"].strip(), host)
        return {}

    def inject(self, message: dict[str, Any]) -> None:
        host, session = self._resolve_host_and_session()
        status = session.get("status")
        active_turn = session.get("runningTurnId")
        if status == _STATUS + "AWAITING_INPUT":
            raise TransientAdapterError("Grok session is awaiting user input")
        if status == _STATUS + "RUNNING" and isinstance(active_turn, str) and active_turn:
            method = "SendAction"
        elif status == _STATUS + "IDLE" and not active_turn and not session.get("queuedTurnIds"):
            method = "SendMessage"
        else:
            raise TransientAdapterError("Grok session is changing turns")

        message_id = message["message_id"]
        agent_id = message["to_agent"]
        native_id = str(uuid.uuid5(uuid.NAMESPACE_URL, json.dumps([
            "agent-bus", str(self.wake_bus.db_path), agent_id, message_id,
        ])))
        prompt = format_wake_prompt(self.wake_bus.command(), message)
        user_message = {"text": prompt, "messageId": native_id}
        if method == "SendAction":
            fields = {"action": {"injectContextAction": {
                "expectedRunId": active_turn, "injectionId": native_id,
                "userContext": {"userMessage": user_message},
            }}}
        else:
            fields = {**user_message, **self._send_model_fields(session, host)}
        response = self._rpc(method, {"sessionId": self.session_id, **fields}, host, write=True)
        turn_id = response.get("turnId")
        delivery = response.get("deliveredAs")
        if not isinstance(turn_id, str) or not turn_id:
            raise DeliveryUnknownError(f"Grok {method} returned no turn ID")
        if method == "SendAction" and delivery == _DELIVERY + "STEERED" and turn_id == active_turn:
            route = "steered"
        elif delivery == _DELIVERY + "QUEUE":
            route = "accepted"
            if method == "SendAction":
                if turn_id == active_turn:
                    raise DeliveryUnknownError("Grok SendAction returned its prior turn as queued")
                route = self._cancel_fallback(turn_id, host)
            else:
                try:
                    after = self._session(host)
                except AdapterError:
                    # The daemon already accepted the pointer. Never resend to verify it.
                    after = {}
                queued_ids = after.get("queuedTurnIds")
                running = after.get("runningTurnId")
                if isinstance(queued_ids, list) and turn_id in queued_ids and (
                    (running and running != turn_id) or after.get("status") == _STATUS + "AWAITING_INPUT"
                ):
                    route = self._cancel_fallback(turn_id, host)
        else:
            raise DeliveryUnknownError(f"Grok {method} returned an unexpected delivery result")
        print(f"[grok {agent_id}] {route} {message_id} into turn {turn_id}", flush=True)
