"""Deliver message pointers to an existing Antigravity conversation."""

from __future__ import annotations

import http.client
import ipaddress
import json
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import urllib.error
import urllib.request
import uuid
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .base import AdapterError, DeliveryUnknownError, TransientAdapterError, is_transient_error, native_send_error
from .wake import WakeBusCommand, format_wake_prompt

_LS_ADDR_RE = re.compile(r"^(?:[A-Za-z0-9.-]+|\[[0-9A-Fa-f:]+\]):[0-9]{1,5}$")
_STRIP_ENV_VARS = (
    "ANTIGRAVITY_CONVERSATION_ID",
    "ANTIGRAVITY_TRAJECTORY_ID",
    "ANTIGRAVITY_SOURCE_METADATA",
)
_DAEMON_DISCOVERY_CAP = 16
_DAEMON_JSON_MAX_BYTES = 65536
_TRUTHY_VALUES = {"1", "true", "yes", "on"}
_FALSY_VALUES = {"0", "false", "no", "off"}


def antigravity_conversation_id(value: str) -> str:
    try:
        return str(uuid.UUID(value))
    except (TypeError, ValueError):
        raise SystemExit("error: Antigravity --session-id must be a conversation UUID") from None


def normalize_ls_address(value: str | None = None) -> str:
    raw = (
        value
        if value is not None
        else os.environ.get("AGENT_BUS_ANTIGRAVITY_LS_ADDRESS") or os.environ.get("ANTIGRAVITY_LS_ADDRESS") or ""
    )
    addr = raw.strip()
    if not addr:
        return ""
    if addr.startswith("http://"):
        addr = addr[len("http://") :]
    addr = addr.rstrip("/")
    if not _LS_ADDR_RE.fullmatch(addr):
        raise SystemExit("error: invalid Antigravity language server address; expected loopback host:port")
    host, port_text = addr.rsplit(":", 1)
    port = int(port_text)
    if not 1 <= port <= 65535:
        raise SystemExit("error: invalid Antigravity language server address; port must be 1..65535")
    if host.lower() in {"localhost", "localhost."}:
        return f"localhost:{port}"
    try:
        ip = ipaddress.ip_address(host.strip("[]"))
    except ValueError:
        raise SystemExit("error: Antigravity language server address must be loopback") from None
    if not ip.is_loopback:
        raise SystemExit("error: Antigravity language server address must be loopback")
    return f"[{ip}]:{port}" if ip.version == 6 else f"{ip}:{port}"


def resolve_csrf_token(override: str | None = None) -> str:
    raw = override if override is not None else os.environ.get("ANTIGRAVITY_CSRF_TOKEN") or ""
    return raw.strip()


def _redact(text: str, token: str) -> str:
    return text.replace(token, "<redacted>") if token else text


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_AGENTAPI_SUBCOMMAND_EXES = {"language_server", "language_server.exe", "agy", "agy.exe"}


def resolve_antigravity_cli(cli_path: str | None = None) -> list[str] | None:
    if cli_path:
        resolved = shutil.which(cli_path)
        if resolved is None:
            cand = Path(cli_path).expanduser()
            if cand.is_file() and os.access(cand, os.X_OK):
                resolved = str(cand)
        if resolved is None:
            return None
        abs_path = os.path.abspath(resolved)
        if Path(abs_path).name.lower() in _AGENTAPI_SUBCOMMAND_EXES:
            return [abs_path, "agentapi"]
        return [abs_path]

    found = shutil.which("agentapi")
    if found:
        return [os.path.abspath(found)]

    app_data = os.environ.get("ANTIGRAVITY_APP_DATA_DIR")
    if app_data:
        app_agentapi = Path(app_data).expanduser() / "bin" / "agentapi"
        if app_agentapi.is_file() and os.access(app_agentapi, os.X_OK):
            return [str(app_agentapi.resolve())]

    if exe := os.environ.get("ANTIGRAVITY_AGENTAPI_EXE"):
        exe_which = shutil.which(exe)
        cand = Path(exe_which) if exe_which else Path(exe).expanduser()
        if cand.is_file() and os.access(cand, os.X_OK):
            resolved_exe = str(cand.resolve())
            if cand.name.lower() in {"agentapi", "agentapi.exe"}:
                return [resolved_exe]
            return [resolved_exe, "agentapi"]

    home_agentapi = Path.home() / ".gemini" / "antigravity" / "bin" / "agentapi"
    if home_agentapi.is_file() and os.access(home_agentapi, os.X_OK):
        return [str(home_agentapi.resolve())]

    ls_candidates: list[Path] = [Path("/Applications/Antigravity.app/Contents/Resources/bin/language_server")]
    if agy_which := shutil.which("agy"):
        ls_candidates.append(Path(agy_which))
    ls_candidates.append(Path.home() / ".local" / "bin" / "agy")
    for cand in ls_candidates:
        if cand.is_file() and os.access(cand, os.X_OK):
            return [str(cand.resolve()), "agentapi"]
    return None


def _agentapi_env(ls_address: str, csrf_token: str) -> dict[str, str]:
    env = dict(os.environ)
    for key in _STRIP_ENV_VARS:
        env.pop(key, None)
    env["ANTIGRAVITY_LS_ADDRESS"] = ls_address
    env["ANTIGRAVITY_CSRF_TOKEN"] = csrf_token
    return env


def _json_error(text: str) -> str | None:
    raw = (text or "").strip()
    if not raw:
        return None
    try:
        data = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    if isinstance(data, dict):
        err = data.get("error")
        if isinstance(err, str) and err.strip():
            return err.strip()
        if isinstance(err, dict):
            msg = err.get("message") or json.dumps(err, ensure_ascii=False)
            return str(msg).strip()
    return None


def _read_rpc(ls_address: str, csrf_token: str, method: str, payload: dict, timeout: float) -> str:
    """Keep all authenticated probes on the selected loopback endpoint."""
    ls_address = normalize_ls_address(ls_address)
    req = urllib.request.Request(
        f"http://{ls_address}/{method}",
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
        },
    )
    req.add_unredirected_header("x-antigravity-csrf-token", csrf_token)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
    with opener.open(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="replace")


def get_conversation(
    conversation_id: str,
    *,
    ls_address: str,
    csrf_token: str,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """Read conversation state from Antigravity's ConversationService."""
    ls_address = normalize_ls_address(ls_address)
    try:
        raw = _read_rpc(ls_address, csrf_token, "product.v1.ConversationService/GetConversation",
                        {"conversationId": conversation_id}, timeout)
    except urllib.error.HTTPError as exc:
        if 300 <= exc.code < 400:
            return {"ok": False, "code": "redirect", "probe_error": "Antigravity language server returned a redirect"}
        err_body = ""
        try:
            err_body = exc.read().decode("utf-8", errors="replace")
        except OSError:
            pass
        code = ""
        message = f"HTTP {exc.code}"
        try:
            parsed = json.loads(err_body)
            if isinstance(parsed, dict):
                if isinstance(parsed.get("code"), str):
                    code = parsed["code"]
                if isinstance(parsed.get("message"), str) and parsed["message"].strip():
                    message = parsed["message"].strip()
        except (ValueError, RecursionError):
            if err_body.strip():
                message = err_body.strip()[:300]
        if not code:
            if exc.code == 404:
                code = "not_found"
            elif exc.code in {401, 403}:
                code = "unauthenticated"
            else:
                code = f"http_{exc.code}"
        return {
            "ok": False,
            "http_status": exc.code,
            "code": _redact(code, csrf_token),
            "probe_error": _redact(message, csrf_token)[:300],
            "ls_address": ls_address,
            "conversation_id": conversation_id,
        }
    except (OSError, http.client.HTTPException, ValueError) as exc:
        return {
            "ok": False,
            "code": "unreachable",
            "probe_error": _redact(f"{type(exc).__name__}: {exc}", csrf_token)[:300],
            "ls_address": ls_address,
            "conversation_id": conversation_id,
        }

    try:
        data = json.loads(raw)
    except (ValueError, RecursionError):
        return {
            "ok": False,
            "code": "invalid_json",
            "probe_error": "GetConversation returned non-JSON",
            "ls_address": ls_address,
            "conversation_id": conversation_id,
        }
    if not isinstance(data, dict):
        return {
            "ok": False,
            "code": "invalid_json",
            "probe_error": "GetConversation returned unexpected payload",
            "ls_address": ls_address,
            "conversation_id": conversation_id,
        }
    confirmed = data["id"].strip() if isinstance(data.get("id"), str) else None
    if "id" in data and confirmed != conversation_id:
        return {"ok": False, "code": "wrong_conversation", "probe_error": "GetConversation returned a different UUID"}
    state = data.get("state") if isinstance(data.get("state"), dict) else {}
    annotations = data.get("annotations") if isinstance(data.get("annotations"), dict) else {}
    metadata = data.get("metadata") if isinstance(data.get("metadata"), dict) else {}
    return {
        "ok": True,
        "conversation_id": data.get("id") or conversation_id,
        "confirmed_conversation_id": confirmed or None,
        "run_state": state.get("runState"),
        "update_time": state.get("updateTime"),
        "archived": bool(annotations.get("archived")),
        "title": annotations.get("title") or state.get("summary") or "",
        "project_id": metadata.get("projectId"),
        "ls_address": ls_address,
    }


def resolve_daemon_dir(daemon_dir: str | Path | None = None) -> Path | None:
    """Resolve Antigravity's primary local daemon discovery directory, or None if disabled."""
    dirs = resolve_daemon_dirs(daemon_dir)
    return dirs[0] if dirs else None


def resolve_daemon_dirs(daemon_dir: str | Path | None = None) -> list[Path]:
    """Resolve daemon discovery directories, Desktop first and CLI shared server second."""
    if daemon_dir is not None:
        raw = str(daemon_dir).strip()
        return [Path(raw).expanduser()] if raw else []
    if "AGENT_BUS_ANTIGRAVITY_DAEMON_DIR" in os.environ:
        raw = os.environ["AGENT_BUS_ANTIGRAVITY_DAEMON_DIR"].strip()
        return [Path(raw).expanduser()] if raw else []
    app_data = (os.environ.get("ANTIGRAVITY_APP_DATA_DIR") or "").strip()
    if app_data:
        return [Path(app_data).expanduser() / "daemon"]
    home = Path.home() / ".gemini"
    return [home / "antigravity" / "daemon", home / "antigravity-cli" / "daemon"]


def env_antigravity_rediscover() -> bool | None:
    """Parse AGENT_BUS_ANTIGRAVITY_REDISCOVER if set."""
    raw = os.environ.get("AGENT_BUS_ANTIGRAVITY_REDISCOVER")
    if raw is None or not raw.strip():
        return None
    val = raw.strip().lower()
    if val in _TRUTHY_VALUES:
        return True
    if val in _FALSY_VALUES:
        return False
    raise SystemExit("error: AGENT_BUS_ANTIGRAVITY_REDISCOVER must be 1/0, true/false, yes/no, or on/off")


def resolve_antigravity_rediscover(explicit: bool | None = None, *, pinned_ls_address: bool = False) -> bool:
    """Determine whether unreachable/401 recovery from daemon/*.json is active."""
    if explicit is not None:
        return bool(explicit)
    env_val = env_antigravity_rediscover()
    if env_val is not None:
        return env_val
    return not pinned_ls_address


def _pid_exists(pid: int) -> bool:
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except (OSError, OverflowError, ValueError):
        return False
    return True


def _daemon_http_port(data: dict[str, Any]) -> int | None:
    """Accept Desktop `httpPort` and CLI shared-server `port`."""
    for key in ("httpPort", "port"):
        port = data.get(key)
        if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
            continue
        return port
    return None


def _is_cli_shared_server(path: Path, data: dict[str, Any]) -> bool:
    return path.name == "cli-server.json" or ("port" in data and "httpPort" not in data)


def _darwin_flock_holder_pids(path: Path, info: os.stat_result) -> set[int] | None:
    """Darwin reports PID -1 for flock. Only trust a single other opener."""
    import ctypes
    import fcntl
    import struct

    # Darwin struct flock: start, length, pid, type, whence. F_GETLK only
    # queries the lock, so discovery never acquires a conversation's lock.
    flock = struct.Struct("@qqihh")
    query = flock.pack(0, 0, 0, fcntl.F_WRLCK, os.SEEK_SET)

    def lock_state(fd: int) -> bool | None:
        _, _, pid, kind, _ = flock.unpack(fcntl.fcntl(fd, fcntl.F_GETLK, query))
        if kind == fcntl.F_UNLCK:
            return False
        if pid == -1 and kind in (fcntl.F_RDLCK, fcntl.F_WRLCK):
            return True
        return None

    # Exclude our own descriptor from libproc's path scan. Two slots suffice
    # to distinguish a single possible holder from ambiguous ownership.
    proc_all_pids = 1
    exclude_evtonly = 2
    fd = os.open(path, os.O_EVTONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        if not os.path.samestat(info, os.fstat(fd)):
            return None
        locked = lock_state(fd)
        if locked is None:
            return None
        if not locked:
            return set()
        list_pids = ctypes.CDLL("/usr/lib/libproc.dylib").proc_listpidspath
        pids = (ctypes.c_int * 2)()
        size = list_pids(proc_all_pids, 0, os.fsencode(path), exclude_evtonly, pids, ctypes.sizeof(pids))
        if size != ctypes.sizeof(ctypes.c_int) or pids[0] <= 0:
            return None
        if not lock_state(fd):
            return None
        return {pids[0]}
    finally:
        os.close(fd)


def _linux_flock_holder_pids(info: os.stat_result) -> set[int] | None:
    lines = Path("/proc/locks").read_text(encoding="utf-8", errors="replace").splitlines()
    # /proc/locks uses hex major:minor and a decimal inode. Inodes alone
    # are not unique across filesystems.
    identity = (os.major(info.st_dev), os.minor(info.st_dev), info.st_ino)
    holders: set[int] = set()
    for line in lines:
        parts = line.split()
        if len(parts) < 6 or parts[1] != "FLOCK" or parts[3] not in {"READ", "WRITE"}:
            continue
        try:
            pid = int(parts[4])
            major, minor, inode = parts[5].split(":")
            lock_identity = (int(major, 16), int(minor, 16), int(inode))
        except ValueError:
            continue
        if lock_identity == identity:
            if not _pid_exists(pid):
                return None
            holders.add(pid)
    return holders


def _flock_holder_pids(path: Path) -> set[int] | None:
    """An empty set means detached. Never treat an indeterminate lock as free."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return set()
    except OSError:
        return None
    try:
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
            return None
        if sys.platform == "darwin":
            holders = _darwin_flock_holder_pids(path, info)
        elif sys.platform.startswith("linux"):
            holders = _linux_flock_holder_pids(info)
        else:
            return None
        return holders if os.path.samestat(info, path.lstat()) else None
    except (OSError, AttributeError):
        return None


def _address_port(address: str | None) -> int | None:
    if not address:
        return None
    try:
        norm = normalize_ls_address(address)
    except SystemExit:
        return None
    if not norm or ":" not in norm:
        return None
    return int(norm.rsplit(":", 1)[1])


@dataclass(frozen=True)
class _Daemon:
    path: Path
    port: int
    token: str = field(repr=False)
    pid: int | None
    cli: bool
    remote_control: bool

    @property
    def address(self) -> str:
        return f"127.0.0.1:{self.port}"

    def permits(self, session_id: str | None) -> bool:
        if self.pid is not None and not _pid_exists(self.pid):
            return False
        if not self.cli:
            return True
        if not isinstance(session_id, str) or not self.pid:
            return False
        try:
            if str(uuid.UUID(session_id)) != session_id:
                return False
        except ValueError:
            return False
        holders = _flock_holder_pids(self.path.parent.parent / "presence" / f"{session_id}.lock")
        # A port-only JSON file is not enough authority for a detached chat.
        return holders == {self.pid} or (holders == set() and self.path.name == "cli-server.json")

    def still_permits(self, session_id: str) -> bool:
        return _read_daemon(self.path) == self and self.permits(session_id)


def _read_daemon(path: Path) -> _Daemon | None:
    try:
        st = path.lstat()
        if not stat.S_ISREG(st.st_mode) or (hasattr(os, "getuid") and st.st_uid != os.getuid()):
            return None
        if not 0 < st.st_size <= _DAEMON_JSON_MAX_BYTES:
            return None
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError):
        return None
    if not isinstance(data, dict):
        return None
    port, token, pid = _daemon_http_port(data), data.get("csrfToken"), data.get("pid")
    if port is None or not isinstance(token, str) or not token.strip():
        return None
    if pid is not None and (isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0):
        return None
    return _Daemon(path, port, token.strip(), pid, _is_cli_shared_server(path, data), data.get("mode") == "remote-control")


def _matching_cli_file(daemon_dir: str | Path | None, address: str, token: str) -> Path | None:
    # Also protect bindings passed by `up` or a terminal as an address/token
    # pair. Other explicit endpoints and Desktop have no shared CLI database.
    port = _address_port(address)
    for directory in resolve_daemon_dirs(daemon_dir):
        server = _read_daemon(directory / "cli-server.json")
        if server and (server.port, server.token) == (port, token):
            return server.path
    return None


def _ranked_daemon_candidates(daemon_dir: Path) -> list[tuple[tuple[float, str], _Daemon]]:
    try:
        entries = list(daemon_dir.iterdir())
    except OSError:
        return []
    ranked = []
    for path in entries:
        if path.suffix == ".json":
            try:
                ranked.append(((path.lstat().st_mtime, path.name), path))
            except OSError:
                continue
    candidates = []
    for rank, path in sorted(ranked, reverse=True):
        server = _read_daemon(path)
        if server is None or (server.cli and server.pid is None):
            continue
        if server.pid is not None and not _pid_exists(server.pid):
            continue
        candidates.append((rank, server))
        if len(candidates) >= _DAEMON_DISCOVERY_CAP:
            break
    return candidates


def _agentapi_owns_conversation(stdout: str, session_id: str) -> bool:
    raw = (stdout or "").strip()
    if not raw or _json_error(raw):
        return False
    try:
        data = json.loads(raw)
    except (ValueError, RecursionError):
        return False
    if not isinstance(data, dict):
        return False
    resp = data.get("response") if isinstance(data.get("response"), dict) else data
    conv_meta = resp.get("conversationMetadata")
    if not isinstance(conv_meta, dict):
        return False
    meta = conv_meta.get("metadata") if isinstance(conv_meta.get("metadata"), dict) else {}
    explicit_id = (
        conv_meta.get("conversationId")
        or conv_meta.get("id")
        or meta.get("conversationId")
        or meta.get("id")
    )
    if isinstance(explicit_id, str) and explicit_id.strip():
        return explicit_id.strip() == session_id
    root_id = meta.get("rootConversationId")
    return isinstance(root_id, str) and root_id.strip() == session_id


def _confirmed_probe(
    session_id: str, address: str, token: str, *, timeout: float, cli_path: str | None = None,
    cli_prefix: list[str] | None = None,
) -> dict[str, Any] | None:
    """Require an explicit native ID, including on the legacy metadata fallback."""
    probe = get_conversation(session_id, ls_address=address, csrf_token=token, timeout=timeout)
    if probe.get("ok") and probe.get("confirmed_conversation_id") == session_id:
        return probe
    if probe.get("code") != "unimplemented":
        return None
    prefix = cli_prefix or resolve_antigravity_cli(cli_path)
    if not prefix:
        return None
    try:
        res = subprocess.run(
            [*prefix, "get-conversation-metadata", session_id],
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=timeout,
            env=_agentapi_env(address, token),
        )
    except (OSError, subprocess.SubprocessError, ValueError):
        return None
    if res.returncode or not _agentapi_owns_conversation(res.stdout, session_id):
        return None
    return {
        "ok": True, "conversation_id": session_id, "confirmed_conversation_id": session_id,
        "run_state": None, "update_time": None, "archived": False,
        "ls_address": address, "source": "agentapi",
    }


def discover_antigravity_daemon(
    session_id: str,
    *,
    daemon_dir: str | Path | None = None,
    exclude_address: str | None = None,
    exclude_csrf_token: str | None = None,
    cli_path: str | None = None,
    cli_prefix: list[str] | None = None,
    timeout: float = 5.0,
) -> dict[str, Any] | None:
    """Find a running local Antigravity language server that owns session_id."""
    excluded_port = _address_port(exclude_address)
    excluded_tok = resolve_csrf_token(exclude_csrf_token) if exclude_csrf_token is not None else ""
    ranked = []
    for directory in resolve_daemon_dirs(daemon_dir):
        ranked.extend(_ranked_daemon_candidates(directory))
    # A Desktop alias for the same endpoint must not bypass the CLI checks.
    ranked.sort(key=lambda item: (item[1].cli, item[0]), reverse=True)

    seen = set()
    match = None
    for _, server in ranked:
        key = (server.port, server.token)
        if key == (excluded_port, excluded_tok) or key in seen:
            continue
        if server.cli and not server.permits(session_id):
            if server.path.name == "cli-server.json":
                return None
            continue
        if len(seen) >= _DAEMON_DISCOVERY_CAP:
            break
        seen.add(key)
        probe = _confirmed_probe(
            session_id, server.address, server.token, timeout=timeout, cli_path=cli_path, cli_prefix=cli_prefix,
        )
        if probe is None:
            continue
        # Two different writers confirming the same CLI UUID are ambiguous.
        # Desktop-only discovery retains its newest-first behavior.
        if match is not None:
            return None
        match = (server, probe)
        if not server.cli:
            break
    if match is not None:
        server, probe = match
        if server.cli and not server.still_permits(session_id):
            return None
        return {
            "ls_address": server.address,
            "csrf_token": server.token,
            "cli_server_file": str(server.path.absolute()) if server.cli else None,
            "probe": {**probe, "rediscovered": True},
        }
    return None


def probe_antigravity_session(
    session_id: str,
    *,
    ls_address: str | None = None,
    csrf_token: str | None = None,
    cli_path: str | None = None,
    timeout: float = 10.0,
    allow_rediscover: bool = False,
    daemon_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Best-effort Antigravity conversation probe (never exposes CSRF token)."""
    if not session_id:
        return {"ok": False, "code": "missing_session", "probe_error": "no conversation UUID registered"}
    try:
        addr = normalize_ls_address(ls_address)
    except SystemExit as exc:
        return {"ok": False, "code": "invalid_address", "probe_error": str(exc)}
    token = resolve_csrf_token(csrf_token)
    if not addr or not token:
        if allow_rediscover:
            found = discover_antigravity_daemon(
                session_id,
                daemon_dir=daemon_dir,
                cli_path=cli_path,
                timeout=min(timeout, 5.0),
            )
            if found is not None:
                return found["probe"]
        if not addr:
            return {"ok": False, "code": "missing_address", "probe_error": "ANTIGRAVITY_LS_ADDRESS is not set"}
        return {"ok": False, "code": "missing_token", "probe_error": "ANTIGRAVITY_CSRF_TOKEN is not set"}

    cli_file = _matching_cli_file(daemon_dir, addr, token)
    if cli_file is not None:
        server = _read_daemon(cli_file)
        if server and server.token == token and server.port == _address_port(addr) and server.permits(session_id):
            confirmed = _confirmed_probe(session_id, addr, token, timeout=timeout, cli_path=cli_path)
            if confirmed and server.still_permits(session_id):
                return {**confirmed, "cli_server_file": str(server.path.absolute())}
        return {"ok": False, "code": "unverified", "probe_error": "Cannot verify shared CLI conversation ownership"}

    probe = get_conversation(session_id, ls_address=addr, csrf_token=token, timeout=timeout)
    if probe.get("ok") or probe.get("code") in {"not_found", "redirect", "wrong_conversation"}:
        return probe
    code = probe.get("code")
    if code in {"unauthenticated", "unreachable"}:
        if allow_rediscover:
            found = discover_antigravity_daemon(
                session_id,
                daemon_dir=daemon_dir,
                exclude_address=addr,
                exclude_csrf_token=token,
                cli_path=cli_path,
                timeout=min(timeout, 5.0),
            )
            if found is not None:
                return found["probe"]
        if code == "unauthenticated":
            return probe

    # Fall back to `agentapi get-conversation-metadata` if ConversationService
    # is unimplemented or unavailable on this server build.
    cli_prefix = resolve_antigravity_cli(cli_path)
    if cli_prefix is None:
        return probe
    try:
        res = subprocess.run(
            [*cli_prefix, "get-conversation-metadata", session_id],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            env=_agentapi_env(addr, token),
        )
    except (OSError, subprocess.SubprocessError):
        return probe
    err = _json_error(res.stdout)
    if res.returncode == 0 and not err:
        return {
            "ok": True,
            "conversation_id": session_id,
            "run_state": None,
            "update_time": None,
            "archived": False,
            "ls_address": addr,
            "source": "agentapi",
        }
    return {
        "ok": False,
        "code": "not_found" if err and "not_found" in err.lower() else probe.get("code", "probe_failed"),
        "probe_error": _redact((err or res.stderr or res.stdout or probe.get("probe_error") or "probe failed").strip(), token)[:300],
        "ls_address": addr,
        "conversation_id": session_id,
    }


def _cli_disk_steps(server: _Daemon, session_id: str) -> int | None:
    db = server.path.parent.parent / "conversations" / f"{session_id}.db"
    try:
        info = db.lstat()
    except FileNotFoundError:
        return None  # A new, in-memory conversation may not have a database yet.
    except OSError as exc:
        raise TransientAdapterError(f"Cannot inspect Antigravity CLI history for {session_id}") from exc
    try:
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
            raise TransientAdapterError(f"Unsafe Antigravity CLI database for {session_id}")
        with closing(sqlite3.connect(db.absolute().as_uri() + "?mode=ro", uri=True, timeout=0.5)) as conn:
            return conn.execute("SELECT COUNT(*) FROM steps").fetchone()[0]
    except (sqlite3.Error, OSError) as exc:
        raise TransientAdapterError(
            f"Cannot read Antigravity CLI steps for {session_id}. Check the conversation database."
        ) from exc


def _check_cli_cache(server: _Daemon, session_id: str, address: str) -> None:
    """Compare committed steps with a fresh summary from this exact writer."""
    disk_steps = _cli_disk_steps(server, session_id)
    if not disk_steps:
        return
    method = "exa.language_server_pb.LanguageServerService/GetAllCascadeTrajectories"
    try:
        result = json.loads(_read_rpc(address, server.token, method, {}, 5.0))
    except (OSError, http.client.HTTPException, ValueError, RecursionError):
        result = None
    summaries = result.get("trajectorySummaries") if isinstance(result, dict) else None
    entry = summaries.get(session_id) if isinstance(summaries, dict) else None
    count = entry.get("stepCount") if isinstance(entry, dict) else None
    if type(count) is not int or count < 0:
        raise TransientAdapterError(
            f"Cannot verify Antigravity CLI step count for {session_id}. Check `agy server status` and attach with `agy --server`."
        )
    if count < disk_steps:
        recovery = (
            "restart the remote-control service (Linux: systemctl --user restart antigravity-cli-daemon.service)"
            if server.remote_control else "run `agy server restart --wait`"
        )
        raise TransientAdapterError(
            f"Stale Antigravity CLI cache for {session_id} (steps in memory {count}, on disk {disk_steps}). "
            f"After active turns finish, {recovery}. Bus will retry automatically."
        )
    # A concurrent commit during the RPC is not evidence of a stale server.
    # Retry with a new snapshot if the reply no longer covers the history.
    latest = _cli_disk_steps(server, session_id)
    if latest is None or latest < disk_steps or latest > count:
        raise TransientAdapterError("Antigravity CLI history changed during verification. Bus will retry.")


class AntigravityAdapter:
    def __init__(
        self,
        session_id: str,
        cli_path: str | None,
        cwd: str,
        ls_address: str | None = None,
        *,
        allow_rediscover: bool | None = None,
        daemon_dir: str | Path | None = None,
        cli_server_file: str | None = None,
    ):
        self.session_id = antigravity_conversation_id(session_id)
        self.cwd = cwd
        pinned = ls_address is not None or bool((os.environ.get("AGENT_BUS_ANTIGRAVITY_LS_ADDRESS") or "").strip())
        explicit_rediscover = allow_rediscover is True or (
            allow_rediscover is None and env_antigravity_rediscover() is True
        )
        self.allow_rediscover = resolve_antigravity_rediscover(allow_rediscover, pinned_ls_address=pinned)
        self.daemon_dir = daemon_dir

        cli_prefix = resolve_antigravity_cli(cli_path)
        if cli_prefix is None:
            raise SystemExit(
                "error: Antigravity agentapi CLI not found; install Antigravity or pass --cli /path/to/agentapi"
            )
        self.cli_prefix = cli_prefix

        self.ls_address = normalize_ls_address(ls_address)
        self.csrf_token = resolve_csrf_token()
        if (not self.ls_address or not self.csrf_token) and explicit_rediscover:
            found = discover_antigravity_daemon(
                self.session_id,
                daemon_dir=self.daemon_dir,
                cli_prefix=self.cli_prefix,
            )
            if found is not None:
                # Replace address and CSRF token together so a stale value is never
                # paired with a newly discovered credential.
                self.ls_address = found["ls_address"]
                self.csrf_token = found["csrf_token"]
                cli_server_file = found["cli_server_file"]

        if not self.ls_address:
            raise SystemExit(
                "error: ANTIGRAVITY_LS_ADDRESS is required for the antigravity adapter "
                "(start from Antigravity or pass --antigravity-ls-address)"
            )
        if not self.csrf_token:
            raise SystemExit("error: ANTIGRAVITY_CSRF_TOKEN is required for the antigravity adapter")

        self._cli_file = Path(cli_server_file) if cli_server_file else _matching_cli_file(
            self.daemon_dir, self.ls_address, self.csrf_token,
        )

        try:
            help_result = self._run(["--help"])
        except (OSError, subprocess.SubprocessError) as exc:
            raise SystemExit(f"error: could not check Antigravity agentapi CLI: {exc}") from exc
        help_text = (help_result.stdout or "") + "\n" + (help_result.stderr or "")
        if help_result.returncode or "send-message" not in help_text:
            raise SystemExit("error: Antigravity CLI does not support `agentapi send-message`")

        # The target Antigravity conversation can have a different cwd, PATH,
        # or AGENT_BUS_HOME from the notifier.
        self.wake_bus = WakeBusCommand()

    @property
    def bus_command(self) -> list[str]:
        return self.wake_bus.command()

    def _run(self, args: list[str], *, timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [*self.cli_prefix, *args],
            cwd=self.cwd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            env=_agentapi_env(self.ls_address, self.csrf_token),
        )

    def _try_rediscover(self) -> dict[str, Any] | None:
        if not self.allow_rediscover:
            return None
        found = discover_antigravity_daemon(
            self.session_id,
            daemon_dir=self.daemon_dir,
            exclude_address=self.ls_address,
            exclude_csrf_token=self.csrf_token,
            cli_prefix=self.cli_prefix,
            timeout=5.0,
        )
        if found is None:
            return None
        if found["cli_server_file"]:
            self._cli_file = Path(found["cli_server_file"])
            return self._check_shared_target()
        self._switch_endpoint(found["ls_address"], found["csrf_token"])
        return found["probe"]

    def _switch_endpoint(self, address: str, token: str) -> None:
        old_addr = self.ls_address
        self.ls_address = address
        self.csrf_token = token
        print(
            f"[antigravity {self.session_id}] switched language server from {old_addr} to {self.ls_address}",
            flush=True,
        )

    def _check_shared_target(self) -> dict[str, Any]:
        # Keep following this publication through a restart. Never fall back
        # to a different process just because it can also read the UUID.
        assert self._cli_file is not None
        server = _read_daemon(self._cli_file)
        if not server or not server.cli or not server.permits(self.session_id):
            raise TransientAdapterError(
                "Antigravity CLI shared server missing or presence lock held by another or unknown process. "
                "Check `agy server status` and attach with `agy --server`."
            )
        changed = (server.port, server.token) != (_address_port(self.ls_address), self.csrf_token)
        if changed and not self.allow_rediscover:
            raise TransientAdapterError("Antigravity CLI shared endpoint changed. Rebind the pinned notifier.")
        # Preserve explicit loopback host selection for both checks and send.
        address = server.address if changed else self.ls_address
        probe = _confirmed_probe(self.session_id, address, server.token, timeout=10.0, cli_prefix=self.cli_prefix)
        if not probe:
            raise TransientAdapterError(f"Cannot verify Antigravity CLI conversation {self.session_id} on the shared server")
        if probe.get("run_state") != "RUN_STATE_CANCELLING":
            _check_cli_cache(server, self.session_id, address)
        if not server.still_permits(self.session_id):
            raise TransientAdapterError("Antigravity CLI server or conversation ownership changed during verification")
        if changed:
            self._switch_endpoint(server.address, server.token)
        return probe

    def _check_target(self) -> None:
        # `agentapi send-message` exits 0 even for deleted/unknown conversation
        # IDs. Verify target existence and runState before pushing so messages
        # are never silently acked into a nonexistent conversation.
        if self._cli_file is None:
            self._cli_file = _matching_cli_file(self.daemon_dir, self.ls_address, self.csrf_token)
        probe = self._check_shared_target() if self._cli_file else get_conversation(
            self.session_id,
            ls_address=self.ls_address,
            csrf_token=self.csrf_token,
            timeout=10.0,
        )
        if probe.get("ok"):
            if probe.get("run_state") == "RUN_STATE_CANCELLING":
                raise TransientAdapterError(
                    f"Antigravity conversation {self.session_id} busy (RUN_STATE_CANCELLING)"
                )
            return
        code = probe.get("code")
        if code in {"unreachable", "unauthenticated"} and self.allow_rediscover:
            recovered = self._try_rediscover()
            if recovered is not None:
                if recovered.get("run_state") == "RUN_STATE_CANCELLING":
                    raise TransientAdapterError(
                        f"Antigravity conversation {self.session_id} busy (RUN_STATE_CANCELLING)"
                    )
                return
            if code == "unreachable":
                raise TransientAdapterError(
                    f"Antigravity language server unreachable: {probe.get('probe_error') or 'unavailable'}"
                )
            raise TransientAdapterError(
                f"Antigravity authentication failed (waiting for rediscovery): "
                f"{probe.get('probe_error') or 'unauthenticated'}"
            )
        if code == "not_found":
            raise AdapterError(f"Antigravity conversation {self.session_id} not found")
        if code == "wrong_conversation":
            raise TransientAdapterError(probe["probe_error"])
        if code == "unauthenticated":
            raise AdapterError(
                "Antigravity authentication failed; restart the notifier with a current ANTIGRAVITY_CSRF_TOKEN"
            )
        if code == "redirect":
            raise AdapterError(probe["probe_error"])
        try:
            meta = self._run(["get-conversation-metadata", self.session_id], timeout=15.0)
        except subprocess.TimeoutExpired as exc:
            raise TransientAdapterError(f"Antigravity conversation check timed out: {exc}") from exc
        except (OSError, subprocess.SubprocessError) as exc:
            raise AdapterError(f"Antigravity conversation check failed: {exc}") from exc
        err = _json_error(meta.stdout)
        if meta.returncode != 0 or err:
            detail = _redact(
                err or (meta.stderr or meta.stdout or probe.get("probe_error") or "conversation check failed").strip(),
                self.csrf_token,
            )
            low = detail.lower()
            if code == "unreachable" and "not_found" not in low and "unauthenticated" not in low:
                raise TransientAdapterError(f"Antigravity language server unreachable: {detail}")
            exc_obj = AdapterError(f"Antigravity conversation check failed: {detail}")
            if is_transient_error(exc_obj):
                raise TransientAdapterError(str(exc_obj))
            raise exc_obj

    def _format_prompt(self, message: dict[str, Any]) -> str:
        return format_wake_prompt(self.wake_bus.command(), message)

    def inject(self, message: dict[str, Any]) -> None:
        self._check_target()
        prompt = self._format_prompt(message)
        title = f"agent-bus: {message['from_agent']}"
        try:
            result = self._run(["send-message", f"--title={title}", self.session_id, prompt])
        except subprocess.TimeoutExpired as exc:
            raise DeliveryUnknownError("Antigravity send-message timed out waiting for acknowledgement") from exc
        except (OSError, subprocess.SubprocessError) as exc:
            raise AdapterError(f"Antigravity send-message failed: {exc}") from exc
        err = _json_error(result.stdout)
        if result.returncode != 0 or err:
            detail = err or (result.stderr or result.stdout or "Antigravity send-message failed").strip()
            raise native_send_error(f"Antigravity send-message failed: {_redact(detail, self.csrf_token)}")


__all__ = [
    "AntigravityAdapter",
    "antigravity_conversation_id",
    "discover_antigravity_daemon",
    "env_antigravity_rediscover",
    "get_conversation",
    "normalize_ls_address",
    "probe_antigravity_session",
    "resolve_antigravity_cli",
    "resolve_antigravity_rediscover",
    "resolve_csrf_token",
    "resolve_daemon_dir",
    "resolve_daemon_dirs",
]
