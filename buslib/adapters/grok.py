"""Deliver wake pointers through the local Grok Build Agent Host."""

from __future__ import annotations

import json
import os
import shutil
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


def grok_session_id(value: str) -> str:
    try:
        return str(uuid.UUID(value))
    except ValueError:
        raise SystemExit("error: Grok --session-id must be a session UUID") from None


def grok_socket_path(value: str | None) -> str:
    if value:
        return str(Path(value).expanduser().resolve())
    home = Path(os.environ.get("GROK_HOME") or Path.home() / ".grok").expanduser()
    return str((home / "leader.sock.daemon").resolve())


class GrokAdapter:
    def __init__(self, session_id: str, cwd: str, socket: str | None = None):
        self.session_id = grok_session_id(session_id)
        self.cwd = str(Path(cwd).resolve())
        self.socket = Path(grok_socket_path(socket))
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

    def probe(self) -> dict[str, Any]:
        session = self._session(self._checked_host())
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
        host = self._checked_host()
        session = self._session(host)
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
