#!/usr/bin/env python3
"""Exercise Antigravity wakes through the notifier, ConversationService, and a stubbed agentapi CLI."""

from __future__ import annotations

import hashlib
import json
import os
import shlex
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from buslib.adapters.antigravity import (
    AntigravityAdapter,
    _flock_holder_pids,
    discover_antigravity_daemon,
    env_antigravity_rediscover,
    normalize_ls_address,
    resolve_antigravity_cli,
    resolve_antigravity_rediscover,
    resolve_daemon_dir,
    resolve_daemon_dirs,
)
from buslib.adapters.base import AdapterError, DeliveryUnknownError, TransientAdapterError

HERE = Path(__file__).resolve().parent
CONVERSATION = "d943d26f-c0ac-40a7-af9a-75b59338a3c7"
SECOND_CONVERSATION = "11111111-1111-1111-1111-111111111111"
MISSING_CONVERSATION = "00000000-0000-0000-0000-000000000000"
CSRF_SECRET = "probe-csrf-secret-value"
PRIVATE_TEXT = "private payload with shell syntax: $(must-not-run)"

STUB = """
import hashlib
import json
import os
import sys
from pathlib import Path

args = sys.argv[1:]
if args == ['--help']:
    print('Usage: agentapi <command> [args]')
    print('  get-conversation-metadata <conversation_id>')
    print('  send-message [--title=<title>] <recipient_id> <content>')
    sys.exit(0)
if args[:1] == ['get-conversation-metadata']:
    conv = args[1] if len(args) > 1 else ''
    if conv == os.environ.get('AGY_PROBE_VALID_CONV'):
        print(json.dumps({'response': {'conversationMetadata': {'metadata': {'rootConversationId': conv}}}}))
        sys.exit(0)
    print(json.dumps({'response': {}, 'error': f'rpc error: code = NotFound desc = not_found: {conv}'}))
    sys.exit(1)
record = {
    'args': args,
    'ls_address': os.environ.get('ANTIGRAVITY_LS_ADDRESS'),
    'csrf_present': os.environ.get('ANTIGRAVITY_CSRF_TOKEN') == os.environ.get('AGY_PROBE_CSRF'),
    'csrf_sha256': hashlib.sha256((os.environ.get('ANTIGRAVITY_CSRF_TOKEN') or '').encode()).hexdigest(),
    'stripped_conv': 'ANTIGRAVITY_CONVERSATION_ID' not in os.environ,
    'stripped_traj': 'ANTIGRAVITY_TRAJECTORY_ID' not in os.environ,
    'stripped_meta': 'ANTIGRAVITY_SOURCE_METADATA' not in os.environ,
}
with open(os.environ['AGY_PROBE_CALLS'], 'a', encoding='utf-8') as log:
    log.write(json.dumps(record) + '\\n')
drop_ack_file = Path(os.environ['AGY_PROBE_DROP_ACK_FILE'])
if drop_ack_file.is_file() and drop_ack_file.read_text() in args[-1]:
    print('connection reset after send', file=sys.stderr)
    sys.exit(1)
print(json.dumps({'response': {'sendMessage': {'recipientId': args[-2] if len(args) >= 2 else ''}}}))
"""


class FakeConversationServer:
    def __init__(self, csrf_token: str = CSRF_SECRET, conversations: set[str] | None = None) -> None:
        self.mode = "idle"
        self.csrf_token = csrf_token
        self.conversations = set(conversations) if conversations is not None else {CONVERSATION, SECOND_CONVERSATION}
        self.requests: list[dict] = []
        self.summaries = {}
        self.before_summary = None
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_GET(self):
                outer.requests.append({"path": self.path})
                self._send(200, {})

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length).decode("utf-8", errors="replace")
                body = json.loads(raw) if raw else {}
                token = self.headers.get("x-antigravity-csrf-token", "")
                outer.requests.append({"path": self.path, "body": body, "csrf_ok": token == outer.csrf_token})
                if token != outer.csrf_token:
                    self._send(401, {"code": "unauthenticated", "message": "invalid CSRF token"})
                    return
                if self.path == "/exa.language_server_pb.LanguageServerService/GetAllCascadeTrajectories":
                    if outer.before_summary:
                        outer.before_summary()
                    self._send(200, {"trajectorySummaries": outer.summaries})
                    return
                if self.path != "/product.v1.ConversationService/GetConversation":
                    self._send(404, {"code": "unimplemented", "message": "unknown path"})
                    return
                if outer.mode == "redirect":
                    self.send_response(302)
                    self.send_header("Location", "/redirected")
                    self.end_headers()
                    return
                if outer.mode == "unimplemented":
                    self._send(404, {"code": "unimplemented", "message": "method not implemented"})
                    return
                if outer.mode == "empty_200":
                    self._send(200, {})
                    return
                conv_id = body.get("conversationId")
                if conv_id not in outer.conversations or outer.mode == "not_found":
                    self._send(404, {"code": "not_found", "message": f"conversation {conv_id} not found"})
                    return
                state_map = {
                    "idle": "RUN_STATE_IDLE",
                    "running": "RUN_STATE_RUNNING",
                    "cancelling": "RUN_STATE_CANCELLING",
                }
                self._send(
                    200,
                    {
                        "id": SECOND_CONVERSATION if outer.mode == "wrong_id" else conv_id,
                        "metadata": {"projectId": "proj-1", "rootConversationId": conv_id},
                        "annotations": {"title": "probe-conv", "archived": False},
                        "state": {
                            "summary": "probe",
                            "runState": state_map.get(outer.mode, "RUN_STATE_IDLE"),
                            "updateTime": "2026-11-28T00:00:00Z",
                        },
                    },
                )

            def _send(self, status: int, payload: dict) -> None:
                data = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.address = f"127.0.0.1:{self.httpd.server_address[1]}"
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    def __enter__(self) -> FakeConversationServer:
        self.thread.start()
        return self

    def __exit__(self, *_) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()


def probe_adapter_unit(server: FakeConversationServer) -> None:
    assert normalize_ls_address(f"http://{server.address}/") == server.address
    assert normalize_ls_address("LOCALHOST.:1234") == "localhost:1234"
    assert normalize_ls_address("[::1]:1234") == "[::1]:1234"
    try:
        normalize_ls_address("https://localhost:1234/evil")
    except SystemExit as exc:
        assert "invalid Antigravity language server address" in str(exc)
    else:
        raise AssertionError("expected invalid address rejection")
    for address in ("example.com:1234", "192.0.2.1:1234", "[2001:db8::1]:1234"):
        try:
            normalize_ls_address(address)
        except SystemExit as exc:
            assert "loopback" in str(exc), exc
        else:
            raise AssertionError(f"expected remote address rejection: {address}")

    cli_ok = subprocess.CompletedProcess([], 0, "send-message\nget-conversation-metadata", "")
    ask_msg = {
        "to_agent": "receiver",
        "from_agent": "sender",
        "thread_id": "thr-1",
        "message_id": "msg-ask-1",
        "message_type": "ask",
        "payload": json.dumps({"text": PRIVATE_TEXT}),
    }
    sys_msg = {
        "to_agent": "receiver",
        "from_agent": "system",
        "thread_id": "thr-1",
        "message_id": "msg-sys-1",
        "message_type": "system",
        "payload": json.dumps({"text": PRIVATE_TEXT}),
    }
    digest_msg = {
        "to_agent": "receiver",
        "from_agent": "team-room",
        "thread_id": "team-room",
        "message_id": "group-digest-team-room-5-receiver",
        "message_type": "system",
        "payload": json.dumps({"text": PRIVATE_TEXT}),
    }

    with tempfile.TemporaryDirectory(prefix="bus-agy-adapter-unit-") as unit_run:
        with patch.dict(
            os.environ,
            {"ANTIGRAVITY_CSRF_TOKEN": CSRF_SECRET, "AGENT_BUS_RUN_DIR": unit_run},
            clear=False,
        ):
            with patch.object(AntigravityAdapter, "_run", return_value=cli_ok) as cli:
                adapter = AntigravityAdapter(CONVERSATION, sys.executable, str(HERE), server.address)

                # Idle + running both deliver pointer prompts without leaking payload text.
                for mode, msg in (("idle", ask_msg), ("running", sys_msg), ("idle", digest_msg)):
                    cli.reset_mock()
                    server.mode = mode
                    adapter.inject(msg)
                    assert cli.call_count == 1, cli.call_args_list
                    call_args = cli.call_args[0][0]
                    assert call_args[0] == "send-message" and call_args[2] == CONVERSATION, call_args
                    prompt = call_args[3]
                    assert msg["message_id"] in prompt and PRIVATE_TEXT not in prompt, prompt
                    assert prompt.count(adapter.bus_command[0]) == 1, prompt
                    if msg is ask_msg:
                        assert "line-2 command prefix" in prompt and "answer" in prompt and "--answer-to msg-ask-1" in prompt, prompt
                    elif msg is sys_msg:
                        assert "--to system" not in prompt, prompt
                    else:
                        assert "line-2 command prefix" in prompt and "group messages" in prompt and "group read" in prompt and "message show" not in prompt, prompt

                # RUN_STATE_CANCELLING raises a busy AdapterError without calling send-message.
                cli.reset_mock()
                server.mode = "cancelling"
                try:
                    adapter.inject(ask_msg)
                except AdapterError as exc:
                    assert "busy" in str(exc).lower(), exc
                else:
                    raise AssertionError("expected busy error for RUN_STATE_CANCELLING")
                assert cli.call_count == 0

                # 404 not_found raises AdapterError without calling send-message.
                server.mode = "not_found"
                try:
                    adapter.inject(ask_msg)
                except AdapterError as exc:
                    assert "not found" in str(exc).lower(), exc
                else:
                    raise AssertionError("expected not found error")
                assert cli.call_count == 0

                # unimplemented falls back to `agentapi get-conversation-metadata` before send-message.
                server.mode = "unimplemented"
                adapter.inject(ask_msg)
                assert [c[0][0][0] for c in cli.call_args_list] == ["get-conversation-metadata", "send-message"]

                # Bad CSRF token fails auth before calling send-message.
                cli.reset_mock()
                server.mode = "idle"
                adapter.csrf_token = "wrong-token"
                try:
                    adapter.inject(ask_msg)
                except AdapterError as exc:
                    assert "authentication failed" in str(exc).lower(), exc
                else:
                    raise AssertionError("expected authentication error")
                assert cli.call_count == 0

                # Neither the HTTP client nor the agentapi fallback can follow a redirect.
                adapter.csrf_token = CSRF_SECRET
                server.mode = "redirect"
                before = len(server.requests)
                try:
                    adapter.inject(ask_msg)
                except AdapterError as exc:
                    assert "redirect" in str(exc), exc
                else:
                    raise AssertionError("expected redirect rejection")
                assert cli.call_count == 0 and len(server.requests) == before + 1, server.requests[before:]

                server.mode = "idle"
                cli.side_effect = subprocess.TimeoutExpired(["agentapi", "send-message"], 30)
                try:
                    adapter.inject(ask_msg)
                except DeliveryUnknownError:
                    pass
                else:
                    raise AssertionError("send-message timeout should leave an unknown outcome")


def run(root: Path, server: FakeConversationServer) -> None:
    server.mode = "idle"
    bus_home = root / "bus home"
    target_cwd = root / "target project"
    target_cwd.mkdir()
    relative_db = Path("custom bus db") / "messages.sqlite"
    calls_path = root / "calls.jsonl"
    drop_ack_file = root / "drop-ack"
    fake_cli = root / "fake agentapi"
    fake_cli.write_text(f"#!{sys.executable}\n" + STUB)
    fake_cli.chmod(0o700)
    env = {
        **{
            key: value
            for key, value in os.environ.items()
            if not key.startswith(("AGENT_BUS_", "ANTIGRAVITY_"))
        },
        "AGENT_BUS_HOME": str(bus_home),
        "AGENT_BUS_DB": str(relative_db),
        "AGENT_BUS_TOKEN_DIR": "custom tokens",
        "PYTHONPATH": str(HERE),
        "ANTIGRAVITY_LS_ADDRESS": server.address,
        "ANTIGRAVITY_CSRF_TOKEN": CSRF_SECRET,
        "ANTIGRAVITY_CONVERSATION_ID": "11111111-1111-1111-1111-111111111111",
        "ANTIGRAVITY_TRAJECTORY_ID": "22222222-2222-2222-2222-222222222222",
        "ANTIGRAVITY_SOURCE_METADATA": '{"tool":"caller"}',
        "AGY_PROBE_CALLS": str(calls_path),
        "AGY_PROBE_DROP_ACK_FILE": str(drop_ack_file),
        "AGY_PROBE_CSRF": CSRF_SECRET,
        "AGY_PROBE_VALID_CONV": CONVERSATION,
    }
    cli = [sys.executable, str(HERE / "bus.py")]

    def run_cli(*args: str, check: bool = True, extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
        merged = dict(env)
        if extra_env:
            for k, v in extra_env.items():
                if v is None:
                    merged.pop(k, None)
                else:
                    merged[k] = v
        return subprocess.run([*cli, *args], env=merged, cwd=root, capture_output=True, text=True, timeout=15, check=check)

    # Reject non-UUID session ID.
    bad = run_cli("up", "--agent-id", "receiver", "--adapter", "antigravity", "--session-id", "not-a-uuid", check=False)
    assert bad.returncode and "conversation UUID" in bad.stderr, bad.stderr

    # Reject missing CSRF token.
    no_csrf = run_cli(
        "up", "--agent-id", "receiver", "--adapter", "antigravity", "--session-id", CONVERSATION,
        "--cli", str(fake_cli), check=False, extra_env={"ANTIGRAVITY_CSRF_TOKEN": None},
    )
    assert no_csrf.returncode and "ANTIGRAVITY_CSRF_TOKEN" in no_csrf.stderr, no_csrf.stderr

    # Reject nonexistent conversation under --verify-session and leave no pid file.
    missing = run_cli(
        "up", "--agent-id", "receiver", "--adapter", "antigravity", "--session-id", MISSING_CONVERSATION,
        "--cli", str(fake_cli), "--verify-session", check=False,
    )
    assert missing.returncode and "not found" in missing.stderr.lower(), missing.stderr
    assert not (bus_home / "run" / "notifier-receiver.json").exists()

    run_cli("register", "--agent-id", "sender", "--agent-type", "command")
    start = [
        "up", "--agent-id", "receiver", "--agent-type", "antigravity", "--session-id", CONVERSATION,
        "--cli", str(fake_cli), "--antigravity-ls-address", server.address,
        "--cwd", target_cwd.name, "--verify-session", "--poll", "0.05", "--outbox-flush", "0",
    ]
    try:
        result = json.loads(run_cli(*start).stdout)
        assert result["ok"] and result["session_probe"]["run_state"] == "RUN_STATE_IDLE", result
        pid_file = Path(result["notifier"]["pid_file"])
        pid_text = pid_file.read_text()
        assert CSRF_SECRET not in pid_text, "CSRF token must never be written to pid file"
        notifier_log = Path(result["notifier"]["log"])

        # Idempotent up succeeds; mismatched session or LS address fails without --force.
        assert json.loads(run_cli(*start).stdout)["already_running"]
        diff_session = [SECOND_CONVERSATION if arg == CONVERSATION else arg for arg in start]
        mismatch = run_cli(*diff_session, check=False)
        assert mismatch.returncode and "different notifier binding" in mismatch.stderr, mismatch.stderr
        diff_addr = ["127.0.0.1:9" if arg == server.address else arg for arg in start if arg != "--verify-session"]
        mismatch_addr = run_cli(*diff_addr, check=False)
        assert mismatch_addr.returncode and "different notifier binding" in mismatch_addr.stderr, mismatch_addr.stderr

        invalid_cli = [str(root / "invalid agentapi") if arg == str(fake_cli) else arg for arg in start]
        replacement = run_cli(*invalid_cli, "--force", check=False)
        assert replacement.returncode and "existing notifier kept" in replacement.stderr, replacement.stderr
        assert pid_file.read_text() == pid_text

        # Duplicate notifier process is blocked by lock.
        duplicate = subprocess.run(
            [sys.executable, "-m", "buslib.notifier", "--agent-id", "receiver", "--adapter", "antigravity"],
            env=env, cwd=root, capture_output=True, text=True, timeout=5,
        )
        assert duplicate.returncode and "already running" in duplicate.stderr, duplicate.stderr

        # Liveness probe reports Antigravity runState without exposing CSRF token,
        # and can resolve antigravity_ls_address from the notifier pid file when env omits it.
        live = json.loads(
            run_cli("liveness", "--agent-id", "receiver", extra_env={"ANTIGRAVITY_LS_ADDRESS": None}).stdout
        )
        assert live["model_liveness"] == "idle" and live["run_state"] == "RUN_STATE_IDLE", live
        assert CSRF_SECRET not in json.dumps(live)
        server.mode = "running"
        live2 = json.loads(run_cli("liveness", "--agent-id", "receiver").stdout)
        assert live2["model_liveness"] == "running" and live2["run_state"] == "RUN_STATE_RUNNING", live2
        server.mode = "idle"

        # 1:1 ask delivery + idempotency + pointer-first verification.
        ask_args = ("ask", "--from", "sender", "--to", "receiver", "--text", PRIVATE_TEXT, "--idempotency-key", "agy-probe")
        first = json.loads(run_cli(*ask_args).stdout)["message_id"]
        again = json.loads(run_cli(*ask_args).stdout)["message_id"]
        assert first == again

        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(root / relative_db)) as conn:
                status = conn.execute("SELECT status FROM messages WHERE message_id=?", (first,)).fetchone()[0]
            if status == "acked":
                break
            time.sleep(0.02)
        else:
            raise AssertionError(notifier_log.read_text())

        calls = [json.loads(line) for line in calls_path.read_text().splitlines()]
        assert len(calls) == 1, calls
        call = calls[0]
        assert call["csrf_present"] is True and call["ls_address"] == server.address, call
        assert call["stripped_conv"] and call["stripped_traj"] and call["stripped_meta"], call
        args = call["args"]
        assert args[:3] == ["send-message", "--title=agent-bus: sender", CONVERSATION], args
        prompt = args[3]
        assert first in prompt and PRIVATE_TEXT not in prompt, prompt
        assert "line-2 command prefix" in prompt, prompt
        read_command = shlex.split(prompt.splitlines()[1])
        assert Path(read_command[0]).parent == (bus_home / "run").resolve(), read_command
        assert Path(read_command[0]).name.startswith("bus-"), read_command
        assert prompt.count(read_command[0]) == 1, prompt
        hostile_env = {
            **os.environ,
            "AGENT_BUS_HOME": "/nonexistent/home",
            "AGENT_BUS_DB": "/nonexistent/db.sqlite",
            "AGENT_BUS_TOKEN_DIR": "/nonexistent/tokens",
            "AGENT_BUS_TOKEN_FILE": "/nonexistent/agent.token",
        }
        msg = subprocess.run(read_command, cwd=target_cwd, env=hostile_env, capture_output=True, text=True, timeout=5, check=True)
        ask_data = json.loads(msg.stdout)["message"]
        assert json.loads(ask_data["payload"])["text"] == PRIVATE_TEXT
        aprefix = read_command[: read_command.index("message")]
        ans = subprocess.run(
            [
                *aprefix, "answer",
                "--thread-id", ask_data["thread_id"],
                "--from", "receiver",
                "--to", ask_data["from_agent"],
                "--answer-to", first,
                "--idempotency-key", f"reply-{first}",
                "--text", "pong via line-2 prefix",
            ],
            cwd=target_cwd, env=hostile_env, capture_output=True, text=True, timeout=5, check=True,
        )
        ans_data = json.loads(ans.stdout)
        assert ans_data["ok"] is True and ans_data["type"] == "answer", ans_data

        # Group digest delivery also works through AntigravityAdapter.
        run_cli("group", "create", "--from", "sender", "--group-id", "agy-room", "--topic", "demo", "--rate-seconds", "0")
        run_cli("group", "join", "--group-id", "agy-room", "--agent-id", "receiver")
        run_cli("group", "send", "--from", "sender", "--group-id", "agy-room", "--text", "hello antigravity group")
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            calls = [json.loads(line) for line in calls_path.read_text().splitlines()]
            if len(calls) >= 2:
                break
            time.sleep(0.02)
        else:
            raise AssertionError(notifier_log.read_text())
        digest_prompt = calls[1]["args"][3]
        assert "group-digest-agy-room-1-receiver" in digest_prompt and "group messages" in digest_prompt, digest_prompt
        assert "line-2 command prefix" in digest_prompt, digest_prompt
        assert "message show" not in digest_prompt and "hello antigravity group" not in digest_prompt, digest_prompt
        group_cmd = shlex.split(digest_prompt.splitlines()[1])
        assert group_cmd[0] == read_command[0] and digest_prompt.count(group_cmd[0]) == 1, digest_prompt
        grp = subprocess.run(group_cmd, cwd=target_cwd, env=hostile_env, capture_output=True, text=True, timeout=5, check=True)
        grp_data = json.loads(grp.stdout)
        assert json.loads(grp_data["messages"][0]["payload"])["text"] == "hello antigravity group"
        gprefix = group_cmd[: group_cmd.index("group")]
        gread = subprocess.run(
            [*gprefix, "group", "read", "--group-id", "agy-room", "--agent-id", "receiver", "--seq", str(grp_data["served_through_seq"])],
            cwd=target_cwd, env=hostile_env, capture_output=True, text=True, timeout=5, check=True,
        )
        gread_data = json.loads(gread.stdout)
        assert gread_data["ok"] is True and gread_data["last_read_seq"] == 1, gread_data

        # A lost receipt stores the synthetic digest in the DLQ once across restarts.
        uncertain_id = "group-digest-agy-uncertain-1-receiver"
        drop_ack_file.write_text(uncertain_id)
        run_cli("group", "create", "--from", "sender", "--group-id", "agy-uncertain", "--topic", "demo", "--rate-seconds", "0")
        run_cli("group", "join", "--group-id", "agy-uncertain", "--agent-id", "receiver")
        run_cli("group", "send", "--from", "sender", "--group-id", "agy-uncertain", "--text", "accepted before failure")
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(root / relative_db)) as conn:
                row = conn.execute(
                    "SELECT status,retry_count,last_error FROM messages WHERE message_id=?", (uncertain_id,)
                ).fetchone()
            if row is not None:
                break
            time.sleep(0.02)
        else:
            raise AssertionError(notifier_log.read_text())
        assert row[:2] == ("dead", 0) and "delivery outcome unknown" in row[2], row
        drop_ack_file.unlink()
        restarted = json.loads(run_cli(*start, "--force").stdout)
        assert restarted["notifier"]["pid"] != result["notifier"]["pid"]
        run_cli("group", "send", "--from", "sender", "--group-id", "agy-uncertain", "--text", "new digest after failure")
        new_id = "group-digest-agy-uncertain-2-receiver"
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            calls = [json.loads(line) for line in calls_path.read_text().splitlines()]
            if any(new_id in c["args"][-1] for c in calls):
                break
            time.sleep(0.02)
        else:
            raise AssertionError(notifier_log.read_text())
        assert sum(uncertain_id in c["args"][-1] for c in calls) == 1, calls
        assert CSRF_SECRET not in notifier_log.read_text()
    finally:
        run_cli("down", "--agent-id", "receiver", "--force")


def _write_daemon_json(path: Path, *, port: int, token: str, pid: int, mtime: float) -> None:
    path.write_text(json.dumps({"pid": pid, "httpPort": port, "csrfToken": token, "lsVersion": "2.37.0"}))
    os.utime(path, (mtime, mtime))


def probe_linux_lock_identity() -> None:
    with tempfile.TemporaryDirectory(prefix="bus-agy-lock-") as tmp:
        path = Path(tmp) / "presence.lock"
        path.touch()
        info = path.stat()
        major, minor = os.major(info.st_dev), os.minor(info.st_dev)
        pid = os.getpid()
        target = f"{major:02x}:{minor:02x}:{info.st_ino}"
        other_locks = (
            f"1: FLOCK ADVISORY WRITE {pid} {major + 1:02x}:{minor:02x}:{info.st_ino} 0 EOF\n"
            f"2: FLOCK ADVISORY READ {pid} {major:02x}:{minor + 1:02x}:{info.st_ino} 0 EOF\n"
            f"3: FLOCK ADVISORY WRITE {pid} {major:02x}:{minor:02x}:{info.st_ino + 1} 0 EOF\n"
            f"4: -> FLOCK ADVISORY WRITE {pid} {target} 0 EOF\n"
            f"5: POSIX ADVISORY WRITE {pid} {target} 0 EOF\n"
        )
        with patch.object(sys, "platform", "linux"), patch.object(Path, "read_text", return_value=other_locks) as locks:
            assert _flock_holder_pids(path) == set()
            locks.return_value += f"6: FLOCK ADVISORY WRITE {pid} {target} 0 EOF\n"
            assert _flock_holder_pids(path) == {pid}


def probe_rediscover_unit() -> None:
    dead_proc = subprocess.Popen([sys.executable, "-c", "pass"])
    dead_proc.wait()
    dead_pid = dead_proc.pid

    with patch.dict(os.environ, {"AGENT_BUS_ANTIGRAVITY_REDISCOVER": ""}, clear=False):
        assert env_antigravity_rediscover() is None
        assert resolve_antigravity_rediscover(None, pinned_ls_address=False) is True
        assert resolve_antigravity_rediscover(None, pinned_ls_address=True) is False
        assert resolve_antigravity_rediscover(True, pinned_ls_address=True) is True
        assert resolve_antigravity_rediscover(False, pinned_ls_address=False) is False
    with patch.dict(os.environ, {"AGENT_BUS_ANTIGRAVITY_REDISCOVER": "0"}, clear=False):
        assert env_antigravity_rediscover() is False
        assert resolve_antigravity_rediscover(None, pinned_ls_address=False) is False
        assert resolve_antigravity_rediscover(True, pinned_ls_address=False) is True
    with patch.dict(os.environ, {"AGENT_BUS_ANTIGRAVITY_REDISCOVER": "maybe"}, clear=False):
        try:
            env_antigravity_rediscover()
        except SystemExit as exc:
            assert "AGENT_BUS_ANTIGRAVITY_REDISCOVER" in str(exc)
        else:
            raise AssertionError("expected invalid AGENT_BUS_ANTIGRAVITY_REDISCOVER error")

    with tempfile.TemporaryDirectory(prefix="bus-agy-unit-") as tmp:
        root = Path(tmp)
        daemon_dir = root / "daemon"
        daemon_dir.mkdir()
        unit_run = root / "run"
        with patch.dict(os.environ, {"AGENT_BUS_ANTIGRAVITY_DAEMON_DIR": ""}, clear=False):
            assert resolve_daemon_dir() is None
        with patch.dict(os.environ, {"AGENT_BUS_ANTIGRAVITY_DAEMON_DIR": str(daemon_dir)}, clear=False):
            assert resolve_daemon_dir() == daemon_dir
            assert resolve_daemon_dirs() == [daemon_dir]
        with patch.dict(os.environ, {"AGENT_BUS_ANTIGRAVITY_DAEMON_DIR": "", "ANTIGRAVITY_APP_DATA_DIR": ""}, clear=False):
            os.environ.pop("AGENT_BUS_ANTIGRAVITY_DAEMON_DIR", None)
            os.environ.pop("ANTIGRAVITY_APP_DATA_DIR", None)
            assert resolve_daemon_dirs() == [
                Path.home() / ".gemini" / "antigravity" / "daemon",
                Path.home() / ".gemini" / "antigravity-cli" / "daemon",
            ]

        with (
            FakeConversationServer(csrf_token="tok-old", conversations={CONVERSATION}) as srv_old,
            FakeConversationServer(csrf_token="tok-new", conversations={CONVERSATION}) as srv_new,
            FakeConversationServer(csrf_token="tok-other", conversations={SECOND_CONVERSATION}) as srv_other,
            FakeConversationServer(csrf_token="tok-empty", conversations={CONVERSATION}) as srv_empty,
        ):
            srv_empty.mode = "empty_200"
            now_ts = time.time()
            # Valid older file owning CONVERSATION
            _write_daemon_json(
                daemon_dir / "hub_target.json",
                port=srv_new.httpd.server_address[1],
                token="tok-new",
                pid=os.getpid(),
                mtime=now_ts - 20,
            )
            # Newer server returning HTTP 200 {} without id must NOT be falsely accepted.
            _write_daemon_json(
                daemon_dir / "hub_empty_200.json",
                port=srv_empty.httpd.server_address[1],
                token="tok-empty",
                pid=os.getpid(),
                mtime=now_ts - 12,
            )
            # Newer file belonging to another workspace (only SECOND_CONVERSATION)
            _write_daemon_json(
                daemon_dir / "hub_other.json",
                port=srv_other.httpd.server_address[1],
                token="tok-other",
                pid=os.getpid(),
                mtime=now_ts - 10,
            )
            # Oversized int (ValueError), deep nesting (RecursionError), corrupt JSON,
            # overflow PID, dead PID, and symlink should all be skipped safely.
            huge_int_path = daemon_dir / "hub_huge_int.json"
            huge_int_path.write_text('{"httpPort": 1234, "csrfToken": "tok", "pid": ' + ("9" * 5000) + "}")
            os.utime(huge_int_path, (now_ts - 3, now_ts - 3))
            deep_nest_path = daemon_dir / "hub_deep_nest.json"
            deep_nest_path.write_text(("[" * 3000) + ("]" * 3000))
            os.utime(deep_nest_path, (now_ts - 2, now_ts - 2))
            _write_daemon_json(
                daemon_dir / "hub_overflow_pid.json",
                port=srv_old.httpd.server_address[1],
                token="tok-old",
                pid=1 << 80,
                mtime=now_ts - 6,
            )
            _write_daemon_json(
                daemon_dir / "hub_dead.json",
                port=srv_old.httpd.server_address[1],
                token="tok-old",
                pid=dead_pid,
                mtime=now_ts - 5,
            )
            (daemon_dir / "hub_corrupt.json").write_text("{corrupt")
            os.utime(daemon_dir / "hub_corrupt.json", (now_ts - 4, now_ts - 4))
            sym_target = root / "outside.json"
            sym_target.write_text(json.dumps({"pid": os.getpid(), "httpPort": srv_old.httpd.server_address[1], "csrfToken": "tok-old"}))
            os.symlink(sym_target, daemon_dir / "hub_symlink.json")

            found = discover_antigravity_daemon(CONVERSATION, daemon_dir=daemon_dir)
            assert found is not None
            assert found["ls_address"] == f"127.0.0.1:{srv_new.httpd.server_address[1]}", found
            assert found["csrf_token"] == "tok-new"
            assert found["probe"]["rediscovered"] is True
            assert found["probe"]["confirmed_conversation_id"] == CONVERSATION

            # Closing the TUI leaves the shared server available for the same UUID.
            import fcntl

            cli_home = root / "cli-home"
            cli_daemon = cli_home / "daemon"
            cli_presence = cli_home / "presence"
            cli_daemon.mkdir(parents=True)
            cli_presence.mkdir()
            lock_path = cli_presence / f"{CONVERSATION}.lock"
            lock_path.write_text("")
            (cli_daemon / "cli-server.json").write_text(
                json.dumps(
                    {
                        "pid": os.getpid(),
                        "port": srv_new.httpd.server_address[1],
                        "csrfToken": "tok-new",
                        "schemaVersion": 1,
                    }
                )
            )
            assert discover_antigravity_daemon(CONVERSATION, daemon_dir=cli_daemon) is not None
            holder_fd = os.open(lock_path, os.O_RDWR)
            try:
                assert discover_antigravity_daemon(CONVERSATION, daemon_dir=cli_daemon) is not None
                fcntl.flock(holder_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                found_cli = discover_antigravity_daemon(CONVERSATION, daemon_dir=cli_daemon)
                assert found_cli is not None
                assert found_cli["ls_address"] == f"127.0.0.1:{srv_new.httpd.server_address[1]}"
                assert found_cli["csrf_token"] == "tok-new"
                # A separate notifier must identify the server PID. Opening the file
                # from a second process must never make that process the owner.
                check_owner = """
import os
import sys
from pathlib import Path
from buslib.adapters.antigravity import _flock_holder_pids

path = Path(sys.argv[1])
assert _flock_holder_pids(path) == {os.getppid()}
with path.open("rb"):
    expected = None if sys.platform == "darwin" else {os.getppid()}
    assert _flock_holder_pids(path) == expected
"""
                subprocess.run([sys.executable, "-c", check_owner, str(lock_path)], cwd=HERE, check=True, timeout=10)
                assert _flock_holder_pids(lock_path) == {os.getpid()}
                fcntl.flock(holder_fd, fcntl.LOCK_UN)
                assert discover_antigravity_daemon(CONVERSATION, daemon_dir=cli_daemon) is not None
            finally:
                os.close(holder_fd)

            # unimplemented fallback via agentapi get-conversation-metadata must confirm UUID.
            unimpl_dir = root / "unimpl_daemon"
            unimpl_dir.mkdir()
            with FakeConversationServer(csrf_token="tok-unimpl", conversations={CONVERSATION}) as srv_unimpl:
                srv_unimpl.mode = "unimplemented"
                _write_daemon_json(
                    unimpl_dir / "hub_unimpl.json",
                    port=srv_unimpl.httpd.server_address[1],
                    token="tok-unimpl",
                    pid=os.getpid(),
                    mtime=now_ts,
                )
                for bad_stdout in (
                    "",
                    "{}",
                    json.dumps({"response": {}}),
                    json.dumps({"response": {"conversationMetadata": {}}}),
                    json.dumps({"response": {"conversationMetadata": {"metadata": {"rootConversationId": SECOND_CONVERSATION}}}}),
                ):
                    with patch(
                        "buslib.adapters.antigravity.subprocess.run",
                        return_value=subprocess.CompletedProcess([], 0, bad_stdout, ""),
                    ):
                        assert discover_antigravity_daemon(
                            CONVERSATION, daemon_dir=unimpl_dir, cli_prefix=["/fake/agentapi"]
                        ) is None, bad_stdout
                good_stdout = json.dumps(
                    {"response": {"conversationMetadata": {"metadata": {"rootConversationId": CONVERSATION}}}}
                )
                with patch(
                    "buslib.adapters.antigravity.subprocess.run",
                    return_value=subprocess.CompletedProcess([], 0, good_stdout, ""),
                ):
                    found_unimpl = discover_antigravity_daemon(
                        CONVERSATION, daemon_dir=unimpl_dir, cli_prefix=["/fake/agentapi"]
                    )
                    assert found_unimpl is not None and found_unimpl["ls_address"] == f"127.0.0.1:{srv_unimpl.httpd.server_address[1]}"

            cli_ok = subprocess.CompletedProcess([], 0, "send-message\nget-conversation-metadata", "")
            msg = {
                "to_agent": "receiver",
                "from_agent": "sender",
                "thread_id": "thr-1",
                "message_id": "msg-unit-recover",
                "message_type": "ask",
                "payload": json.dumps({"text": PRIVATE_TEXT}),
            }

            # 0) Startup explicit rediscovery replaces stale address + missing token as a pair.
            with patch.dict(
                os.environ,
                {"ANTIGRAVITY_LS_ADDRESS": srv_old.address, "AGENT_BUS_RUN_DIR": str(unit_run)},
                clear=False,
            ):
                os.environ.pop("ANTIGRAVITY_CSRF_TOKEN", None)
                os.environ.pop("AGENT_BUS_ANTIGRAVITY_LS_ADDRESS", None)
                with patch.object(AntigravityAdapter, "_run", return_value=cli_ok):
                    pair_adapter = AntigravityAdapter(
                        CONVERSATION, sys.executable, str(HERE), allow_rediscover=True, daemon_dir=daemon_dir
                    )
                    assert pair_adapter.ls_address == f"127.0.0.1:{srv_new.httpd.server_address[1]}"
                    assert pair_adapter.csrf_token == "tok-new"

            # 1) Unpinned adapter hot-switches on 401 unauthenticated and delivers with new token.
            with patch.dict(
                os.environ,
                {
                    "ANTIGRAVITY_LS_ADDRESS": srv_old.address,
                    "ANTIGRAVITY_CSRF_TOKEN": "tok-stale",
                    "AGENT_BUS_RUN_DIR": str(unit_run),
                },
                clear=False,
            ):
                os.environ.pop("AGENT_BUS_ANTIGRAVITY_LS_ADDRESS", None)
                with patch.object(AntigravityAdapter, "_run", return_value=cli_ok) as cli:
                    adapter = AntigravityAdapter(CONVERSATION, sys.executable, str(HERE), daemon_dir=daemon_dir)
                    cli.reset_mock()
                    assert adapter.allow_rediscover is True
                    adapter.inject(msg)
                    assert adapter.ls_address == f"127.0.0.1:{srv_new.httpd.server_address[1]}"
                    assert adapter.csrf_token == "tok-new"
                    assert cli.call_count == 1

            # 2) Explicit disable refuses recovery on 401.
            with patch.dict(
                os.environ,
                {
                    "ANTIGRAVITY_LS_ADDRESS": srv_old.address,
                    "ANTIGRAVITY_CSRF_TOKEN": "tok-stale",
                    "AGENT_BUS_RUN_DIR": str(unit_run),
                },
                clear=False,
            ):
                with patch.object(AntigravityAdapter, "_run", return_value=cli_ok) as cli:
                    pinned_adapter = AntigravityAdapter(
                        CONVERSATION, sys.executable, str(HERE), allow_rediscover=False, daemon_dir=daemon_dir
                    )
                    cli.reset_mock()
                    try:
                        pinned_adapter.inject(msg)
                    except AdapterError as exc:
                        assert "authentication failed" in str(exc).lower(), exc
                    else:
                        raise AssertionError("expected auth failure with allow_rediscover=False")
                    assert cli.call_count == 0

            # 3) Unreachable endpoint defers with TransientAdapterError, then hot-switches once healthy.
            dead_port = srv_old.httpd.server_address[1]
            srv_old.httpd.shutdown()
            srv_old.httpd.server_close()
            (daemon_dir / "hub_target.json").unlink()
            with patch.dict(
                os.environ,
                {
                    "ANTIGRAVITY_LS_ADDRESS": f"127.0.0.1:{dead_port}",
                    "ANTIGRAVITY_CSRF_TOKEN": "tok-stale",
                    "AGENT_BUS_RUN_DIR": str(unit_run),
                },
                clear=False,
            ):
                with patch.object(AntigravityAdapter, "_run", return_value=cli_ok) as cli:
                    adapter = AntigravityAdapter(CONVERSATION, sys.executable, str(HERE), daemon_dir=daemon_dir)
                    cli.reset_mock()
                    try:
                        adapter.inject(msg)
                    except TransientAdapterError as exc:
                        assert "unreachable" in str(exc).lower(), exc
                    else:
                        raise AssertionError("expected TransientAdapterError while no daemon owns conversation")
                    assert cli.call_count == 0

                    # Re-add daemon in RUN_STATE_CANCELLING -> hot-switches creds, still defers as busy.
                    srv_new.mode = "cancelling"
                    _write_daemon_json(
                        daemon_dir / "hub_target.json",
                        port=srv_new.httpd.server_address[1],
                        token="tok-new",
                        pid=os.getpid(),
                        mtime=time.time(),
                    )
                    try:
                        adapter.inject(msg)
                    except TransientAdapterError as exc:
                        assert "cancelling" in str(exc).lower(), exc
                    else:
                        raise AssertionError("expected busy error after hot-switch to cancelling server")
                    assert adapter.ls_address == f"127.0.0.1:{srv_new.httpd.server_address[1]}"
                    assert adapter.csrf_token == "tok-new"
                    assert cli.call_count == 0

                    srv_new.mode = "idle"
                    adapter.inject(msg)
                    assert cli.call_count == 1


def probe_rediscover_e2e(root: Path) -> None:
    bus_home = root / "bus home"
    daemon_dir = root / "daemon"
    daemon_dir.mkdir()
    calls_path = root / "calls.jsonl"
    drop_ack_file = root / "drop-ack"
    fake_cli = root / "fake agentapi"
    fake_cli.write_text(f"#!{sys.executable}\n" + STUB)
    fake_cli.chmod(0o700)

    secret_v1 = "secret-v1-live"
    secret_v2 = "secret-v2-live"
    secret_other = "secret-other-live"
    srv1 = FakeConversationServer(csrf_token=secret_v1, conversations={CONVERSATION})
    srv2 = FakeConversationServer(csrf_token=secret_v2, conversations={CONVERSATION})
    srv_other = FakeConversationServer(csrf_token=secret_other, conversations={SECOND_CONVERSATION})
    srv1.__enter__()
    srv2.__enter__()
    srv_other.__enter__()
    srv1_closed = False
    cli = [sys.executable, str(HERE / "bus.py")]
    env = {
        **{
            key: value
            for key, value in os.environ.items()
            if not key.startswith(("AGENT_BUS_", "ANTIGRAVITY_"))
        },
        "AGENT_BUS_HOME": str(bus_home),
        "AGENT_BUS_ANTIGRAVITY_DAEMON_DIR": str(daemon_dir),
        "PYTHONPATH": str(HERE),
        "ANTIGRAVITY_LS_ADDRESS": srv1.address,
        "ANTIGRAVITY_CSRF_TOKEN": secret_v1,
        "AGY_PROBE_CALLS": str(calls_path),
        "AGY_PROBE_DROP_ACK_FILE": str(drop_ack_file),
        "AGY_PROBE_CSRF": secret_v1,
        "AGY_PROBE_VALID_CONV": CONVERSATION,
    }

    def run_cli(*args: str, check: bool = True, extra_env: dict[str, str | None] | None = None) -> subprocess.CompletedProcess[str]:
        merged = dict(env)
        if extra_env:
            for k, v in extra_env.items():
                if v is None:
                    merged.pop(k, None)
                else:
                    merged[k] = v
        return subprocess.run([*cli, *args], env=merged, cwd=root, capture_output=True, text=True, timeout=15, check=check)

    try:
        run_cli("register", "--agent-id", "sender", "--agent-type", "command")
        up_res = json.loads(
            run_cli(
                "up", "--agent-id", "receiver", "--adapter", "antigravity", "--session-id", CONVERSATION,
                "--cli", str(fake_cli), "--verify-session", "--poll", "0.05", "--outbox-flush", "0",
            ).stdout
        )
        assert up_res["ok"] and up_res["notifier"]["antigravity_rediscover"] is True, up_res
        pid_file = Path(up_res["notifier"]["pid_file"])
        notifier_log = Path(up_res["notifier"]["log"])
        assert secret_v1 not in pid_file.read_text()

        # 1) Initial delivery hits srv1 with secret_v1.
        m1 = json.loads(run_cli("send", "--from", "sender", "--to", "receiver", "--text", "hello v1").stdout)["message_id"]
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(bus_home / "bus.db")) as conn:
                status = conn.execute("SELECT status FROM messages WHERE message_id=?", (m1,)).fetchone()[0]
            if status == "acked":
                break
            time.sleep(0.02)
        else:
            raise AssertionError(notifier_log.read_text())

        # 2) Stop srv1 -> m2 stays queued with retry_count=0 (no dead-lettering during restart).
        srv1.httpd.shutdown()
        srv1.httpd.server_close()
        srv1_closed = True
        m2 = json.loads(run_cli("send", "--from", "sender", "--to", "receiver", "--text", "hello v2").stdout)["message_id"]
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(bus_home / "bus.db")) as conn:
                row = conn.execute("SELECT status, retry_count, last_error FROM messages WHERE message_id=?", (m2,)).fetchone()
            if row and "unreachable" in (row[2] or "").lower():
                break
            time.sleep(0.02)
        else:
            raise AssertionError(notifier_log.read_text())
        assert row[:2] == ("queued", 0), row

        # 3) Write srv2 (older) and decoy srv_other (newer) into daemon_dir.
        now_ts = time.time()
        _write_daemon_json(
            daemon_dir / "hub_srv2.json",
            port=srv2.httpd.server_address[1],
            token=secret_v2,
            pid=os.getpid(),
            mtime=now_ts - 5,
        )
        _write_daemon_json(
            daemon_dir / "hub_other.json",
            port=srv_other.httpd.server_address[1],
            token=secret_other,
            pid=os.getpid(),
            mtime=now_ts,
        )
        huge_int_path = daemon_dir / "hub_huge_int.json"
        huge_int_path.write_text('{"httpPort": 1234, "csrfToken": "tok", "pid": ' + ("9" * 5000) + "}")
        os.utime(huge_int_path, (now_ts + 2, now_ts + 2))
        deep_nest_path = daemon_dir / "hub_deep_nest.json"
        deep_nest_path.write_text(("[" * 3000) + ("]" * 3000))
        os.utime(deep_nest_path, (now_ts + 3, now_ts + 3))

        # Without restarting notifier, m2 should hot-switch to srv2 and ack.
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(bus_home / "bus.db")) as conn:
                status = conn.execute("SELECT status FROM messages WHERE message_id=?", (m2,)).fetchone()[0]
            if status == "acked":
                break
            time.sleep(0.02)
        else:
            raise AssertionError(notifier_log.read_text())

        calls = [json.loads(line) for line in calls_path.read_text().splitlines()]
        assert len(calls) == 2, calls
        assert calls[0]["ls_address"] == srv1.address
        assert calls[0]["csrf_sha256"] == hashlib.sha256(secret_v1.encode()).hexdigest()
        assert calls[1]["ls_address"] == f"127.0.0.1:{srv2.httpd.server_address[1]}"
        assert calls[1]["csrf_sha256"] == hashlib.sha256(secret_v2.encode()).hexdigest()

        # 3b) Same unpinned `up` in the new session environment must be idempotent even
        # though the notifier PID file still holds srv1's initial port; pinning must reject.
        same_unpinned = json.loads(
            run_cli(
                "up", "--agent-id", "receiver", "--adapter", "antigravity", "--session-id", CONVERSATION,
                "--cli", str(fake_cli), "--verify-session", "--poll", "0.05", "--outbox-flush", "0",
                extra_env={"ANTIGRAVITY_LS_ADDRESS": srv2.address, "ANTIGRAVITY_CSRF_TOKEN": secret_v2},
            ).stdout
        )
        assert same_unpinned["already_running"] is True, same_unpinned
        pin_switch = run_cli(
            "up", "--agent-id", "receiver", "--adapter", "antigravity", "--session-id", CONVERSATION,
            "--cli", str(fake_cli), "--antigravity-ls-address", srv2.address, "--poll", "0.05",
            check=False,
            extra_env={"ANTIGRAVITY_LS_ADDRESS": srv2.address, "ANTIGRAVITY_CSRF_TOKEN": secret_v2},
        )
        assert pin_switch.returncode and "different notifier binding" in pin_switch.stderr, pin_switch.stderr

        # 3c) Token rotation returning 401 while new daemon JSON is temporarily absent must
        # defer with TransientAdapterError (retry_count=0), then deliver when JSON arrives.
        secret_v3 = "secret-v3-rotated"
        srv2.csrf_token = secret_v3
        before_401_reqs = len(srv2.requests)
        m3 = json.loads(run_cli("send", "--from", "sender", "--to", "receiver", "--text", "hello v3").stdout)["message_id"]
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(bus_home / "bus.db")) as conn:
                row3 = conn.execute("SELECT status, retry_count, last_error FROM messages WHERE message_id=?", (m3,)).fetchone()
            failed_401s = sum(1 for r in srv2.requests[before_401_reqs:] if r.get("csrf_ok") is False)
            if row3 and row3[2] and failed_401s >= 6:
                break
            time.sleep(0.03)
        else:
            raise AssertionError((row3, notifier_log.read_text()))
        assert row3[:2] == ("queued", 0) and "waiting for rediscovery" in (row3[2] or "").lower(), row3

        _write_daemon_json(
            daemon_dir / "hub_srv2_v3.json",
            port=srv2.httpd.server_address[1],
            token=secret_v3,
            pid=os.getpid(),
            mtime=time.time(),
        )
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(bus_home / "bus.db")) as conn:
                status3 = conn.execute("SELECT status FROM messages WHERE message_id=?", (m3,)).fetchone()[0]
            if status3 == "acked":
                break
            time.sleep(0.02)
        else:
            raise AssertionError(notifier_log.read_text())
        calls = [json.loads(line) for line in calls_path.read_text().splitlines()]
        assert len(calls) == 3 and calls[2]["csrf_sha256"] == hashlib.sha256(secret_v3.encode()).hexdigest(), calls

        # 4) liveness from external shell (env lacks LS_ADDRESS & CSRF_TOKEN) recovers via daemon_dir.
        live = json.loads(
            run_cli(
                "liveness", "--agent-id", "receiver",
                extra_env={"ANTIGRAVITY_LS_ADDRESS": None, "ANTIGRAVITY_CSRF_TOKEN": None},
            ).stdout
        )
        assert live["model_liveness"] == "idle" and live["run_state"] == "RUN_STATE_IDLE", live
        assert all(sec not in json.dumps(live) for sec in (secret_v1, secret_v2, secret_v3, secret_other))
        run_cli("down", "--agent-id", "receiver", "--force")

        # 5) Startup discovery with --antigravity-rediscover and empty LS_ADDRESS/CSRF_TOKEN.
        auto_up = json.loads(
            run_cli(
                "up", "--agent-id", "receiver-auto", "--adapter", "antigravity", "--session-id", CONVERSATION,
                "--cli", str(fake_cli), "--antigravity-rediscover", "--verify-session", "--poll", "0.05",
                extra_env={"ANTIGRAVITY_LS_ADDRESS": None, "ANTIGRAVITY_CSRF_TOKEN": None},
            ).stdout
        )
        assert auto_up["ok"] and auto_up["session_probe"]["rediscovered"] is True, auto_up
        assert auto_up["notifier"]["antigravity_ls_address"] == f"127.0.0.1:{srv2.httpd.server_address[1]}"
        assert all(sec not in json.dumps(auto_up) for sec in (secret_v1, secret_v2, secret_v3, secret_other))
        run_cli("down", "--agent-id", "receiver-auto", "--force")

        # 6) Pinned address + explicit --antigravity-rediscover preserves configured binding
        # separately from the discovered active address across up comparisons.
        srv2_addr = f"127.0.0.1:{srv2.httpd.server_address[1]}"
        pinned_up = json.loads(
            run_cli(
                "up", "--agent-id", "receiver-pinned", "--adapter", "antigravity", "--session-id", CONVERSATION,
                "--cli", str(fake_cli), "--antigravity-ls-address", "127.0.0.1:1", "--antigravity-rediscover",
                "--verify-session", "--poll", "0.05",
                extra_env={"ANTIGRAVITY_LS_ADDRESS": None, "ANTIGRAVITY_CSRF_TOKEN": None},
            ).stdout
        )
        assert pinned_up["ok"] and pinned_up["session_probe"]["rediscovered"] is True, pinned_up
        assert pinned_up["notifier"]["antigravity_configured_ls_address"] == "127.0.0.1:1", pinned_up
        assert pinned_up["notifier"]["antigravity_ls_address"] == srv2_addr, pinned_up
        assert pinned_up["notifier"]["antigravity_pinned"] is True, pinned_up
        assert pinned_up["notifier"]["antigravity_rediscover"] is True, pinned_up

        for retry_csrf in (None, "stale-tok"):
            same_pinned = json.loads(
                run_cli(
                    "up", "--agent-id", "receiver-pinned", "--adapter", "antigravity", "--session-id", CONVERSATION,
                    "--cli", str(fake_cli), "--antigravity-ls-address", "http://127.0.0.1:1/",
                    "--antigravity-rediscover", "--poll", "0.05",
                    extra_env={"ANTIGRAVITY_LS_ADDRESS": None, "ANTIGRAVITY_CSRF_TOKEN": retry_csrf},
                ).stdout
            )
            assert same_pinned["already_running"] is True, same_pinned

        for diff_addr, diff_csrf in (
            ("127.0.0.1:2", None),
            ("127.0.0.1:2", "stale-tok"),
            (srv2_addr, secret_v3),
        ):
            diff_pinned = run_cli(
                "up", "--agent-id", "receiver-pinned", "--adapter", "antigravity", "--session-id", CONVERSATION,
                "--cli", str(fake_cli), "--antigravity-ls-address", diff_addr, "--antigravity-rediscover",
                "--poll", "0.05", check=False,
                extra_env={"ANTIGRAVITY_LS_ADDRESS": None, "ANTIGRAVITY_CSRF_TOKEN": diff_csrf},
            )
            assert diff_pinned.returncode and "different notifier binding" in diff_pinned.stderr, diff_pinned.stderr
        run_cli("down", "--agent-id", "receiver-pinned", "--force")

        log_text = notifier_log.read_text()
        assert "switched language server" in log_text, log_text
        assert all(sec not in log_text for sec in (secret_v1, secret_v2, secret_v3, secret_other))
    finally:
        for ag in ("receiver", "receiver-auto", "receiver-pinned"):
            run_cli("down", "--agent-id", ag, "--force", check=False)
        if not srv1_closed:
            srv1.__exit__(None, None, None)
        srv2.__exit__(None, None, None)
        srv_other.__exit__(None, None, None)


def probe_resolve_cli() -> None:
    with tempfile.TemporaryDirectory(prefix="bus-agy-resolve-") as tmpdir:
        tmp = Path(tmpdir).resolve()
        fake_home = tmp / "home"
        bin_dir = tmp / "bin"
        bin_dir.mkdir(parents=True)
        local_bin = fake_home / ".local" / "bin"
        local_bin.mkdir(parents=True)
        agy_bin = bin_dir / "agy"
        agy_bin.write_text("#!/bin/sh\nexit 0\n")
        agy_bin.chmod(0o755)
        local_agy = local_bin / "agy"
        local_agy.write_text("#!/bin/sh\nexit 0\n")
        local_agy.chmod(0o755)
        agentapi_bin = bin_dir / "agentapi"
        agentapi_bin.write_text("#!/bin/sh\nexit 0\n")
        agentapi_bin.chmod(0o755)

        assert resolve_antigravity_cli(str(agy_bin)) == [str(agy_bin), "agentapi"]
        assert resolve_antigravity_cli(str(agentapi_bin)) == [str(agentapi_bin)]

        base_env = {
            k: v
            for k, v in os.environ.items()
            if k not in {"ANTIGRAVITY_APP_DATA_DIR", "ANTIGRAVITY_AGENTAPI_EXE"}
        }
        with patch.dict(os.environ, {**base_env, "PATH": str(bin_dir), "HOME": str(fake_home)}, clear=True):
            assert resolve_antigravity_cli("agy") == [str(agy_bin), "agentapi"]
            # `agentapi` on PATH keeps priority over `agy`.
            assert resolve_antigravity_cli() == [str(agentapi_bin)]

        empty_bin = tmp / "empty_bin"
        empty_bin.mkdir()
        path_only = {**base_env, "PATH": str(bin_dir), "HOME": str(tmp / "nohome")}
        agentapi_bin.unlink()
        app_ls = Path("/Applications/Antigravity.app/Contents/Resources/bin/language_server")
        real_is_file = Path.is_file

        def _hide_app_ls(self: Path) -> bool:
            return False if self == app_ls else real_is_file(self)

        with patch.object(Path, "is_file", _hide_app_ls):
            with patch.dict(os.environ, path_only, clear=True):
                assert resolve_antigravity_cli() == [str(agy_bin), "agentapi"]
            with patch.dict(os.environ, {**base_env, "PATH": str(empty_bin), "HOME": str(fake_home)}, clear=True):
                assert resolve_antigravity_cli() == [str(local_agy), "agentapi"]

            # Explicit host-injected ANTIGRAVITY_AGENTAPI_EXE wins over Desktop's ~/.gemini/antigravity/bin/agentapi.
            desktop_agentapi_dir = fake_home / ".gemini" / "antigravity" / "bin"
            desktop_agentapi_dir.mkdir(parents=True)
            desktop_agentapi = desktop_agentapi_dir / "agentapi"
            desktop_agentapi.write_text("#!/bin/sh\nexit 0\n")
            desktop_agentapi.chmod(0o755)
            with patch.dict(
                os.environ,
                {
                    **base_env,
                    "PATH": str(empty_bin),
                    "HOME": str(fake_home),
                    "ANTIGRAVITY_AGENTAPI_EXE": str(agy_bin),
                },
                clear=True,
            ):
                assert resolve_antigravity_cli() == [str(agy_bin), "agentapi"]


if __name__ == "__main__":
    probe_resolve_cli()
    probe_linux_lock_identity()
    with FakeConversationServer() as srv:
        probe_adapter_unit(srv)
        with tempfile.TemporaryDirectory(prefix="bus-antigravity-") as tmp:
            run(Path(tmp), srv)
    probe_rediscover_unit()
    with tempfile.TemporaryDirectory(prefix="bus-antigravity-rediscover-") as tmp:
        probe_rediscover_e2e(Path(tmp))
    print("ANTIGRAVITY_WAKE_OK")
