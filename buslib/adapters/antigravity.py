"""Deliver message pointers to an existing Antigravity conversation."""

from __future__ import annotations

import ipaddress
import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

from ..config import BUS_HOME, TOKEN_DIR
from ..db import db_path
from .base import AdapterError, DeliveryUnknownError, TransientAdapterError, is_transient_error, native_send_error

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
        if Path(abs_path).name == "language_server":
            return [abs_path, "agentapi"]
        return [abs_path]

    found = shutil.which("agentapi")
    if found:
        return [os.path.abspath(found)]

    app_data = os.environ.get("ANTIGRAVITY_APP_DATA_DIR")
    candidates: list[Path] = []
    if app_data:
        candidates.append(Path(app_data).expanduser() / "bin" / "agentapi")
    candidates.append(Path.home() / ".gemini" / "antigravity" / "bin" / "agentapi")
    for cand in candidates:
        if cand.is_file() and os.access(cand, os.X_OK):
            return [str(cand.resolve())]

    ls_candidates: list[Path] = []
    if exe := os.environ.get("ANTIGRAVITY_AGENTAPI_EXE"):
        ls_candidates.append(Path(exe).expanduser())
    ls_candidates.append(Path("/Applications/Antigravity.app/Contents/Resources/bin/language_server"))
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


def get_conversation(
    conversation_id: str,
    *,
    ls_address: str,
    csrf_token: str,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """Read conversation state from Antigravity's ConversationService."""
    ls_address = normalize_ls_address(ls_address)
    url = f"http://{ls_address}/product.v1.ConversationService/GetConversation"
    body = json.dumps({"conversationId": conversation_id}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
        },
    )
    req.add_unredirected_header("x-antigravity-csrf-token", csrf_token)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
    try:
        with opener.open(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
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
    except (OSError, urllib.error.URLError, TimeoutError, ValueError) as exc:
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
    state = data.get("state") if isinstance(data.get("state"), dict) else {}
    annotations = data.get("annotations") if isinstance(data.get("annotations"), dict) else {}
    metadata = data.get("metadata") if isinstance(data.get("metadata"), dict) else {}
    return {
        "ok": True,
        "conversation_id": data.get("id") or conversation_id,
        "confirmed_conversation_id": data["id"].strip() if isinstance(data.get("id"), str) and data["id"].strip() else None,
        "run_state": state.get("runState"),
        "update_time": state.get("updateTime"),
        "archived": bool(annotations.get("archived")),
        "title": annotations.get("title") or state.get("summary") or "",
        "project_id": metadata.get("projectId"),
        "ls_address": ls_address,
    }


def resolve_daemon_dir(daemon_dir: str | Path | None = None) -> Path | None:
    """Resolve Antigravity's local daemon discovery directory, or None if disabled."""
    if daemon_dir is not None:
        raw = str(daemon_dir).strip()
        return Path(raw).expanduser() if raw else None
    if "AGENT_BUS_ANTIGRAVITY_DAEMON_DIR" in os.environ:
        raw = os.environ["AGENT_BUS_ANTIGRAVITY_DAEMON_DIR"].strip()
        return Path(raw).expanduser() if raw else None
    app_data = (os.environ.get("ANTIGRAVITY_APP_DATA_DIR") or "").strip()
    if app_data:
        return Path(app_data).expanduser() / "daemon"
    return Path.home() / ".gemini" / "antigravity" / "daemon"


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


def _iter_daemon_candidates(daemon_dir: Path) -> list[tuple[str, int, str]]:
    """Return validated (ls_address, http_port, csrf_token) daemon candidates newest-first."""
    if not daemon_dir.is_dir():
        return []
    try:
        entries = list(daemon_dir.iterdir())
    except OSError:
        return []

    uid = os.getuid() if hasattr(os, "getuid") else None
    ranked: list[tuple[tuple[float, str], Path]] = []
    for path in entries:
        if path.suffix != ".json":
            continue
        try:
            st = path.lstat()
        except OSError:
            continue
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            continue
        if uid is not None and st.st_uid != uid:
            continue
        if st.st_size <= 0 or st.st_size > _DAEMON_JSON_MAX_BYTES:
            continue
        ranked.append(((st.st_mtime, path.name), path))
    ranked.sort(key=lambda item: item[0], reverse=True)

    candidates: list[tuple[str, int, str]] = []
    seen: set[tuple[int, str]] = set()
    for _, path in ranked:
        if len(candidates) >= _DAEMON_DISCOVERY_CAP:
            break
        try:
            data = json.loads(path.read_text(encoding="utf-8", errors="replace"))
        except (OSError, ValueError, RecursionError):
            continue
        if not isinstance(data, dict):
            continue
        port = data.get("httpPort")
        if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
            continue
        raw_token = data.get("csrfToken")
        if not isinstance(raw_token, str) or not raw_token.strip():
            continue
        token = raw_token.strip()
        pid = data.get("pid")
        if pid is not None:
            if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0 or not _pid_exists(pid):
                continue
        key = (port, token)
        if key in seen:
            continue
        seen.add(key)
        candidates.append((f"127.0.0.1:{port}", port, token))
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
    resolved_dir = resolve_daemon_dir(daemon_dir)
    if resolved_dir is None:
        return None
    excluded_port = _address_port(exclude_address)
    excluded_tok = resolve_csrf_token(exclude_csrf_token) if exclude_csrf_token is not None else ""
    prefix = cli_prefix

    for candidate_addr, port, token in _iter_daemon_candidates(resolved_dir):
        if excluded_port == port and excluded_tok == token:
            continue
        probe = get_conversation(session_id, ls_address=candidate_addr, csrf_token=token, timeout=timeout)
        if probe.get("ok") and probe.get("confirmed_conversation_id") == session_id:
            return {
                "ls_address": candidate_addr,
                "csrf_token": token,
                "probe": {**probe, "rediscovered": True},
            }
        if probe.get("code") == "unimplemented":
            if prefix is None:
                prefix = resolve_antigravity_cli(cli_path)
            if prefix is None:
                continue
            try:
                res = subprocess.run(
                    [*prefix, "get-conversation-metadata", session_id],
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=timeout,
                    env=_agentapi_env(candidate_addr, token),
                )
            except (OSError, subprocess.SubprocessError):
                continue
            if res.returncode == 0 and _agentapi_owns_conversation(res.stdout, session_id):
                return {
                    "ls_address": candidate_addr,
                    "csrf_token": token,
                    "probe": {
                        "ok": True,
                        "conversation_id": session_id,
                        "confirmed_conversation_id": session_id,
                        "run_state": None,
                        "update_time": None,
                        "archived": False,
                        "ls_address": candidate_addr,
                        "source": "agentapi",
                        "rediscovered": True,
                    },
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

    probe = get_conversation(session_id, ls_address=addr, csrf_token=token, timeout=timeout)
    if probe.get("ok") or probe.get("code") in {"not_found", "redirect"}:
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

        if not self.ls_address:
            raise SystemExit(
                "error: ANTIGRAVITY_LS_ADDRESS is required for the antigravity adapter "
                "(start from Antigravity or pass --antigravity-ls-address)"
            )
        if not self.csrf_token:
            raise SystemExit("error: ANTIGRAVITY_CSRF_TOKEN is required for the antigravity adapter")

        try:
            help_result = self._run(["--help"])
        except (OSError, subprocess.SubprocessError) as exc:
            raise SystemExit(f"error: could not check Antigravity agentapi CLI: {exc}") from exc
        help_text = (help_result.stdout or "") + "\n" + (help_result.stderr or "")
        if help_result.returncode or "send-message" not in help_text:
            raise SystemExit("error: Antigravity CLI does not support `agentapi send-message`")

        # The target Antigravity conversation can have a different cwd, PATH,
        # or AGENT_BUS_HOME from the notifier.
        source_cli = Path(__file__).resolve().parents[2] / "bus.py"
        entrypoint = [str(source_cli)] if source_cli.is_file() else ["-m", "buslib.cli"]
        token_file = os.environ.get("AGENT_BUS_TOKEN_FILE")
        token_dir = Path(os.environ.get("AGENT_BUS_TOKEN_DIR") or TOKEN_DIR).expanduser().resolve()
        bus_env = ["env"]
        if not token_file:
            bus_env += ["-u", "AGENT_BUS_TOKEN_FILE"]
        bus_env += [f"AGENT_BUS_HOME={BUS_HOME}", f"AGENT_BUS_TOKEN_DIR={token_dir}"]
        if token_file:
            bus_env.append(f"AGENT_BUS_TOKEN_FILE={Path(token_file).expanduser().resolve()}")
        self.bus_command = [*bus_env, sys.executable, *entrypoint, "--db", str(db_path())]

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
        old_addr = self.ls_address
        self.ls_address = found["ls_address"]
        self.csrf_token = found["csrf_token"]
        print(
            f"[antigravity {self.session_id}] switched language server from {old_addr} to {self.ls_address}",
            flush=True,
        )
        return found["probe"]

    def _check_target(self) -> None:
        # `agentapi send-message` exits 0 even for deleted/unknown conversation
        # IDs. Verify target existence and runState before pushing so messages
        # are never silently acked into a nonexistent conversation.
        probe = get_conversation(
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
        message_id = message["message_id"]
        agent_id = message["to_agent"]
        thread_id = message["thread_id"]
        from_agent = message["from_agent"]
        message_type = message.get("message_type") or "text"

        read = shlex.join([*self.bus_command, "message", "show", "--agent-id", agent_id, "--message-id", message_id])
        prompt = (
            f"An agent-bus message arrived for {agent_id} from {from_agent} (thread {thread_id}). "
            f"Read message {message_id} with:\n{read}"
        )
        if message_id.startswith("group-digest-"):
            group = shlex.join([
                *self.bus_command, "group", "messages", "--group-id", thread_id, "--agent-id", agent_id,
            ])
            prompt += (
                f"\nRead the unread group messages with:\n{group}\n"
                f"Use the same bus command with `group read --group-id {shlex.quote(thread_id)} "
                f"--agent-id {shlex.quote(agent_id)} --seq <served_through_seq>` for each page you read "
                f"(or `group catch-up`), and `group send --from {shlex.quote(agent_id)} "
                f"--group-id {shlex.quote(thread_id)} --text '...'` if a reply is needed."
            )
        elif message_type == "system" or from_agent == "system":
            prompt += "\nHandle this agent-bus system notice once."
        elif message_type == "ask":
            reply_cmd = shlex.join([
                *self.bus_command, "answer",
                "--thread-id", thread_id,
                "--from", agent_id,
                "--to", from_agent,
                "--answer-to", message_id,
                "--idempotency-key", f"reply-{message_id}",
                "--text", "<your reply>",
            ])
            prompt += (
                "\nHandle this ask once. Do NOT reply only in chat; send your answer over agent-bus with:\n"
                f"{reply_cmd}"
            )
        else:
            reply_cmd = shlex.join([
                *self.bus_command, "send",
                "--thread-id", thread_id,
                "--from", agent_id,
                "--to", from_agent,
                "--idempotency-key", f"reply-{message_id}",
                "--text", "<your reply>",
            ])
            prompt += (
                "\nHandle this message once. If a reply is needed, reply over agent-bus (not only in chat) with:\n"
                f"{reply_cmd}\n"
                "Use `answer` instead of `send` if answering an ask."
            )
        return prompt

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
]
