"""Shared agy CLI discovery and delivery, with no real language server or bus."""

import fcntl
import json
import os
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, contextmanager
from pathlib import Path

import pytest

from buslib.adapters.antigravity import AntigravityAdapter, discover_antigravity_daemon, probe_antigravity_session
from buslib.adapters.base import TransientAdapterError
from probe_antigravity_wake import CONVERSATION, HERE, SECOND_CONVERSATION, STUB, FakeConversationServer

MESSAGE = {"message_id": "test-1", "to_agent": "receiver", "from_agent": "sender", "message_type": "note"}


def publish(home, server, mode="remote-control"):
    record = {
        "pid": os.getpid(), "port": server.httpd.server_port,
        "csrfToken": server.csrf_token, "mode": mode,
    }
    path = home / "daemon" / "cli-server.json"
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(record))
    temp.replace(path)


def calls(home):
    path = home / "calls.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


@pytest.fixture
def shared(tmp_path, monkeypatch):
    for name in list(os.environ):
        if name.startswith(("AGENT_BUS_", "ANTIGRAVITY_")):
            monkeypatch.delenv(name)
    for directory in ("daemon", "presence", "conversations"):
        (tmp_path / directory).mkdir()
    cli = tmp_path / "agentapi"
    cli.write_text(f"#!{sys.executable}\n" + STUB)
    cli.chmod(0o700)
    for key, value in {
        "HOME": tmp_path,
        "PYTHONPATH": HERE,
        "AGENT_BUS_HOME": tmp_path / "bus",
        "AGENT_BUS_RUN_DIR": tmp_path / "bus" / "run",
        "AGENT_BUS_ANTIGRAVITY_DAEMON_DIR": tmp_path / "daemon",
        "AGENT_BUS_TRANSIENT_BACKOFF_MAX": "0.15",
        "AGY_PROBE_CALLS": tmp_path / "calls.jsonl",
        "AGY_PROBE_DROP_ACK_FILE": tmp_path / "drop-ack",
        "AGY_PROBE_VALID_CONV": CONVERSATION,
    }.items():
        monkeypatch.setenv(key, str(value))
    with closing(sqlite3.connect(tmp_path / "conversations" / f"{CONVERSATION}.db")) as db:
        db.execute("CREATE TABLE steps (id INTEGER PRIMARY KEY)")
        db.execute("INSERT INTO steps VALUES (1),(2),(3)")
        db.commit()
    with FakeConversationServer() as server:
        server.summaries = {CONVERSATION: {"stepCount": 3}}
        publish(tmp_path, server)
        yield server


def adapter(home, server=None, *, rediscover=True):
    return AntigravityAdapter(CONVERSATION, str(home / "agentapi"), str(home),
                              server.address if server else None, allow_rediscover=rediscover)


@contextmanager
def foreign_holder(path):
    code = """
import fcntl, sys
with open(sys.argv[1], 'a') as handle:
    fcntl.flock(handle, fcntl.LOCK_EX)
    print('ready', flush=True)
    sys.stdin.read()
"""
    with subprocess.Popen([sys.executable, "-c", code, str(path)], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            assert proc.stdout.readline() == b"ready\n"
            yield
        finally:
            proc.stdin.close()
            proc.wait(timeout=5)


def test_detached_and_foreign_owner(tmp_path, shared):
    path = tmp_path / "presence" / f"{CONVERSATION}.lock"
    assert discover_antigravity_daemon(CONVERSATION)["ls_address"] == shared.address
    with path.open("w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        client = adapter(tmp_path)
        client.inject(MESSAGE)
        fcntl.flock(handle, fcntl.LOCK_UN)
    assert probe_antigravity_session(CONVERSATION, allow_rediscover=True)["ok"]
    with foreign_holder(path):
        assert discover_antigravity_daemon(CONVERSATION) is None
        assert not probe_antigravity_session(CONVERSATION, ls_address=shared.address, csrf_token=shared.csrf_token)["ok"]
        with pytest.raises(TransientAdapterError):
            client.inject(dict(MESSAGE, message_id="test-2"))
    client.inject(dict(MESSAGE, message_id="test-2"))
    assert [call["args"][2] for call in calls(tmp_path)] == [CONVERSATION, CONVERSATION]


def test_unsafe_presence_and_wrong_id(tmp_path, shared):
    client = adapter(tmp_path)
    path = tmp_path / "presence" / f"{CONVERSATION}.lock"
    path.symlink_to(tmp_path / "missing")
    assert discover_antigravity_daemon(CONVERSATION) is None
    with pytest.raises(TransientAdapterError):
        client.inject(MESSAGE)
    path.unlink()
    for mode in ("empty_200", "wrong_id"):
        shared.mode = mode
        assert discover_antigravity_daemon(CONVERSATION) is None
        with pytest.raises(TransientAdapterError):
            client.inject(MESSAGE)
    assert not calls(tmp_path)


def test_ambiguous_discovery_but_explicit_desktop_is_independent(tmp_path, shared, monkeypatch):
    shared.summaries = {CONVERSATION: {"stepCount": 1}}
    with FakeConversationServer("desktop") as desktop:
        (tmp_path / "daemon" / "hub.json").write_text(json.dumps({
            "httpPort": desktop.httpd.server_port, "pid": os.getpid(), "csrfToken": desktop.csrf_token,
        }))
        assert discover_antigravity_daemon(CONVERSATION) is None
        with foreign_holder(tmp_path / "presence" / f"{CONVERSATION}.lock"):
            assert discover_antigravity_daemon(CONVERSATION) is None
            monkeypatch.setenv("ANTIGRAVITY_CSRF_TOKEN", desktop.csrf_token)
            adapter(tmp_path, desktop, rediscover=False).inject(MESSAGE)
        assert [call["ls_address"] for call in calls(tmp_path)] == [desktop.address]
        assert all(req["path"].endswith("/GetConversation") for req in desktop.requests)


def test_reconnect_to_stale_cli_rechecks_before_first_send(tmp_path, shared, monkeypatch):
    with FakeConversationServer("new-credential") as previous:
        monkeypatch.setenv("ANTIGRAVITY_CSRF_TOKEN", "expired-credential")
        client = adapter(tmp_path, previous)
        shared.summaries = {CONVERSATION: {"stepCount": 1}}
        with pytest.raises(TransientAdapterError, match="steps in memory 1, on disk 3"):
            client.inject(MESSAGE)
        assert not calls(tmp_path)
        shared.summaries[CONVERSATION]["stepCount"] = 3
        client.inject(MESSAGE)
        assert [call["ls_address"] for call in calls(tmp_path)] == [shared.address]


def test_cli_metadata_fallback_requires_uuid_and_checks_disk(tmp_path, shared, monkeypatch):
    shared.mode = "unimplemented"
    client = adapter(tmp_path)
    monkeypatch.setenv("AGY_PROBE_VALID_CONV", SECOND_CONVERSATION)
    with pytest.raises(TransientAdapterError):
        client.inject(MESSAGE)
    monkeypatch.setenv("AGY_PROBE_VALID_CONV", CONVERSATION)
    shared.summaries[CONVERSATION]["stepCount"] = 1
    with pytest.raises(TransientAdapterError, match="Stale"):
        client.inject(MESSAGE)
    assert not calls(tmp_path)


def test_invalid_db_and_ownership_change_defer_without_sending(tmp_path, shared):
    client = adapter(tmp_path)
    db = tmp_path / "conversations" / f"{CONVERSATION}.db"
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("ALTER TABLE steps RENAME TO unavailable")
        with pytest.raises(TransientAdapterError):
            client.inject(MESSAGE)
        conn.execute("ALTER TABLE unavailable RENAME TO steps")
    path = tmp_path / "presence" / f"{CONVERSATION}.lock"
    with foreign_holder(tmp_path / "presence" / "foreign.lock"):
        shared.before_summary = lambda: (path.parent / "foreign.lock").rename(path)
        with pytest.raises(TransientAdapterError, match="ownership changed"):
            client.inject(MESSAGE)
    assert not calls(tmp_path)


def test_direct_shared_binding_checks_disk_and_does_not_switch(tmp_path, shared, monkeypatch):
    monkeypatch.setenv("ANTIGRAVITY_CSRF_TOKEN", shared.csrf_token)
    client = adapter(tmp_path, shared, rediscover=False)
    for bad_entry in (None, {"stepCount": True}, {"stepCount": "4"}, {"stepCount": -1}):
        shared.summaries = {CONVERSATION: bad_entry, SECOND_CONVERSATION: {"stepCount": 5}}
        with pytest.raises(TransientAdapterError):
            client.inject(MESSAGE)
    shared.summaries = {CONVERSATION: {"stepCount": 1}}
    with pytest.raises(TransientAdapterError, match="remote-control") as exc:
        client.inject(MESSAGE)
    assert "1" in str(exc.value) and "3" in str(exc.value)
    with FakeConversationServer("replacement") as other:
        publish(tmp_path, other)
        with pytest.raises(TransientAdapterError):
            client.inject(MESSAGE)
        assert not other.requests
    assert not calls(tmp_path)


def test_recheck_publication_before_send(tmp_path, shared):
    client = adapter(tmp_path)
    with FakeConversationServer("rotated") as other:
        other.summaries = {CONVERSATION: {"stepCount": 4}}
        shared.before_summary = lambda: publish(tmp_path, other)
        with pytest.raises(TransientAdapterError):
            client.inject(MESSAGE)
        assert not calls(tmp_path) and not other.requests
        client.inject(MESSAGE)
        assert [call["ls_address"] for call in calls(tmp_path)] == [other.address]


def test_disk_advances_during_rpc(tmp_path, shared):
    client = adapter(tmp_path)

    def append_step():
        with closing(sqlite3.connect(tmp_path / "conversations" / f"{CONVERSATION}.db")) as db:
            db.execute("INSERT INTO steps VALUES (4)")
            db.commit()

    shared.before_summary = append_step
    with pytest.raises(TransientAdapterError, match="history changed"):
        client.inject(MESSAGE)
    assert not calls(tmp_path)
    shared.before_summary = None
    shared.summaries[CONVERSATION]["stepCount"] = 4
    client.inject(MESSAGE)
    assert len(calls(tmp_path)) == 1


def test_stale_cache_defers_then_recovers_once(tmp_path, shared):
    def bus(*args):
        result = subprocess.run([sys.executable, str(HERE / "bus.py"), *args],
                                cwd=tmp_path, capture_output=True, text=True, timeout=20)
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    def wait_for(message_id, expected):
        with closing(sqlite3.connect(tmp_path / "bus" / "bus.db")) as db:
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                row = db.execute("SELECT status, retry_count, acked_at, last_error FROM messages WHERE message_id=?",
                                 (message_id,)).fetchone()
                if expected in (row[3] or "") or row[0] == expected:
                    return row
                time.sleep(0.05)
            pytest.fail(f"Expected {expected}, got {row}")

    bus("register", "--agent-id", "sender", "--agent-type", "command")
    shared.summaries = {CONVERSATION: {"stepCount": 1}}
    publish(tmp_path, shared, mode="server")
    up = bus("up", "--agent-id", "receiver", "--adapter", "antigravity", "--session-id", CONVERSATION,
             "--antigravity-rediscover", "--verify-session", "--cli", str(tmp_path / "agentapi"),
             "--poll", "0.05", "--outbox-flush", "0")
    try:
        assert up["ok"] and shared.csrf_token not in json.dumps(up)
        assert "--antigravity-cli-server-file" in up["notifier"]["command"]
        mid = bus("send", "--from", "sender", "--to", "receiver", "--text", "probe")["message_id"]
        row = wait_for(mid, "agy server restart")
        assert row[:3] == ("queued", 0, None)
        assert not calls(tmp_path)
        # A second process advertising the same UUID must not inherit the pending send.
        with FakeConversationServer("decoy") as decoy, FakeConversationServer("next") as replacement:
            (tmp_path / "daemon" / "hub.json").write_text(json.dumps({
                "httpPort": decoy.httpd.server_port, "pid": os.getpid(), "csrfToken": decoy.csrf_token,
            }))
            (tmp_path / "daemon" / "cli-server.json").unlink()
            shared.httpd.shutdown()
            shared.httpd.server_close()
            time.sleep(0.45)
            assert not calls(tmp_path)
            replacement.summaries = {CONVERSATION: {"stepCount": 3}}
            publish(tmp_path, replacement)
            assert wait_for(mid, "acked")[:2] == ("acked", 0)
            time.sleep(0.45)
            log = calls(tmp_path)
            assert len(log) == 1 and log[0]["ls_address"] == replacement.address
            assert log[0]["args"][2] == CONVERSATION and mid in log[0]["args"][3]
            # A lost receipt after a send is a different outcome from a
            # preflight deferral. Preserve it for inspection, never replay it.
            (tmp_path / "drop-ack").write_text("receiver")
            unknown = bus("send", "--from", "sender", "--to", "receiver", "--text", "lost receipt")["message_id"]
            assert wait_for(unknown, "delivery outcome unknown")[:3] == ("dead", 0, None)
            (tmp_path / "drop-ack").unlink()
            time.sleep(0.45)
            assert len(calls(tmp_path)) == 2 and unknown in calls(tmp_path)[1]["args"][3]
            assert all(secret not in Path(up["notifier"]["log"]).read_text()
                       for secret in (shared.csrf_token, replacement.csrf_token))
    finally:
        bus("down", "--agent-id", "receiver", "--force")
