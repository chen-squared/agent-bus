"""Answer routing, peer identity, and correlation regressions."""

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

import pytest


ROOT = Path(__file__).resolve().parents[1]

# Exercise the real CLI and outbox, but never attempt an HTTP handoff. The
# socket guard also catches accidental network use added to these commands.
OFFLINE_CLI = """
import socket
import buslib.cli
import buslib.messaging

def blocked_network(*args, **kwargs):
    raise AssertionError("network access is forbidden in routing tests")

class OfflineSocket(socket.socket):
    connect = connect_ex = bind = send = sendall = sendto = blocked_network

socket.socket = OfflineSocket
socket.getaddrinfo = socket.gethostbyname = socket.gethostbyname_ex = blocked_network
socket.gethostbyaddr = socket.create_connection = blocked_network
buslib.messaging._handoff_peer = lambda *args, **kwargs: (True, "offline-receipt")
raise SystemExit(buslib.cli.main())
"""

OFFLINE_HANDOFF = """
import io
import json
import socket
import sys
from buslib.daemon import handoff

def blocked_network(*args, **kwargs):
    raise AssertionError("network access is forbidden in routing tests")

class OfflineSocket(socket.socket):
    connect = connect_ex = bind = send = sendall = sendto = blocked_network

socket.socket = OfflineSocket
socket.getaddrinfo = socket.gethostbyname = socket.gethostbyname_ex = blocked_network
socket.gethostbyaddr = socket.create_connection = blocked_network
body = sys.stdin.buffer.read()

class Handler:
    headers = {"Content-Length": str(len(body))}
    rfile = io.BytesIO(body)
    def _send(self, status, response):
        print(json.dumps({"status": status, "response": response}))

handoff.handle(Handler(), {"peer_name": sys.argv[1]})
"""


def world_env(tmp_path):
    env = {key: value for key, value in os.environ.items() if not key.startswith("AGENT_BUS_")}
    env.update(
        AGENT_BUS_HOME=str(tmp_path),
        AGENT_BUS_DB=str(tmp_path / "bus.db"),
        AGENT_BUS_TOKEN_DIR=str(tmp_path / "tokens"),
        AGENT_BUS_BLOB_DIR=str(tmp_path / "blobs"),
        AGENT_BUS_AUDIT_LOG=str(tmp_path / "audit.log"),
        PYTHONPATH=str(ROOT),
        PYTHONDONTWRITEBYTECODE="1",
    )
    return env


def make_world(tmp_path):
    env = world_env(tmp_path)
    def cli(*args, actor=None, expect_success=True, background=False):
        run_env = env.copy()
        if actor:
            run_env["AGENT_BUS_TOKEN_FILE"] = str(tmp_path / "tokens" / f"{actor}.token")
        command = [sys.executable, "-c", OFFLINE_CLI, *args]
        if background:
            return subprocess.Popen(
                command, cwd=ROOT, env=run_env, text=True,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
        result = subprocess.run(
            command, cwd=ROOT, env=run_env, text=True, capture_output=True, timeout=15,
        )
        if expect_success:
            assert result.returncode == 0, result.stderr
            return json.loads(result.stdout)
        return result

    for agent in ("alice", "bob", "charlie"):
        cli("register", "--agent-id", agent, "--agent-type", "command")
    return cli, tmp_path / "bus.db"


@pytest.fixture
def world(tmp_path):
    return make_world(tmp_path)


def insert_messages(db, thread, messages):
    with sqlite3.connect(db) as conn:
        timestamp = conn.execute(
            "SELECT COALESCE(MAX(created_at), 0) + 1 FROM messages WHERE thread_id=?",
            (thread,),
        ).fetchone()[0]
        for index, message in enumerate(messages):
            conn.execute(
                """INSERT INTO messages
                   (message_id, thread_id, from_agent, to_agent, message_type, urgency,
                    payload, attachments, status, answer_to_message_id, correlation_id, created_at)
                   VALUES (?, ?, ?, ?, ?, 'normal', '{}', '[]', 'queued', ?, ?, ?)""",
                (message["id"], thread, message["from"], message["to"], message["type"],
                 message.get("answer_to"), message.get("correlation"), timestamp + index / 1000),
            )


def insert_message(db, thread, message_id, sender, recipient, kind, correlation=None, answer_to=None):
    insert_messages(db, thread, [{
        "id": message_id, "from": sender, "to": recipient, "type": kind,
        "correlation": correlation, "answer_to": answer_to,
    }])


def answer_row(db, message_id):
    with sqlite3.connect(db) as conn:
        conn.row_factory = sqlite3.Row
        return dict(conn.execute(
            "SELECT * FROM messages WHERE message_id=?", (message_id,)
        ).fetchone())


def add_peer(cli, name="remote"):
    cli("peer", "add", "--peer", name, "--base-url", "http://offline.invalid",
        "--token", "test-token", "--agent-id", "bob", actor="bob")


def outbox_payload(db, message_id):
    with sqlite3.connect(db) as conn:
        return json.loads(conn.execute(
            "SELECT payload FROM outbox WHERE message_id=?", (message_id,)
        ).fetchone()[0])


def ingest_offline(db, message, peer):
    envelope = json.dumps({"schema_version": 1, "message": message})
    result = subprocess.run(
        [sys.executable, "-c", OFFLINE_HANDOFF, peer], input=envelope,
        cwd=ROOT, env=world_env(db.parent), text=True, capture_output=True, timeout=15,
    )
    assert result.returncode == 0, result.stderr
    response = json.loads(result.stdout)
    assert response["status"] == 202, response
    return response["response"]["receipt_id"]


def wait_for_ask(db, thread, process):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        with sqlite3.connect(db) as conn:
            row = conn.execute(
                "SELECT message_id FROM messages WHERE thread_id=? AND message_type='ask' "
                "ORDER BY created_at DESC LIMIT 1", (thread,),
            ).fetchone()
        if row:
            return row[0]
        assert process.poll() is None, process.communicate()
        time.sleep(0.01)
    raise AssertionError("ask was not inserted")


def finish_wait(process):
    try:
        stdout, stderr = process.communicate(timeout=10)
        assert process.returncode == 0, stderr
        return json.loads(stdout)
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()


def test_auto_answer_ignores_system_reminder(world):
    cli, db = world
    ask = cli("ask", "--from", "alice", "--to", "bob", "--text", "question", actor="alice")
    insert_message(db, ask["thread_id"], "system-reminder", "system", "bob", "system")
    insert_message(db, ask["thread_id"], "system-text", "system", "bob", "text")

    answer = cli("answer", "--thread-id", ask["thread_id"], "--from", "bob",
                 "--text", "answer", actor="bob")
    row = answer_row(db, answer["message_id"])
    assert answer["to"] == "alice"
    assert row["answer_to_message_id"] == ask["message_id"]
    assert row["correlation_id"] == ask["message_id"]


def test_answer_to_routes_to_the_specific_asker(world):
    cli, db = world
    first = cli("ask", "--from", "alice", "--to", "bob", "--text", "first",
                "--thread-id", "shared", actor="alice")
    cli("ask", "--from", "charlie", "--to", "bob", "--text", "second",
        "--thread-id", "shared", actor="charlie")
    insert_message(db, "shared", "system-reminder", "system", "bob", "system")

    answer = cli("answer", "--thread-id", "shared", "--from", "bob",
                 "--answer-to", first["message_id"], "--text", "answer", actor="bob")
    row = answer_row(db, answer["message_id"])
    assert answer["to"] == "alice"
    assert row["answer_to_message_id"] == first["message_id"]
    assert row["correlation_id"] == first["message_id"]


def test_auto_answer_uses_ask_addressed_to_the_answerer(world):
    cli, db = world
    first = cli("ask", "--from", "alice", "--to", "bob", "--text", "first",
                "--thread-id", "shared", actor="alice")
    cli("ask", "--from", "charlie", "--to", "alice", "--text", "unrelated",
        "--thread-id", "shared", actor="charlie")
    insert_message(db, "shared", "system-reminder", "system", "bob", "system")

    answer = cli("answer", "--thread-id", "shared", "--from", "bob",
                 "--text", "answer", actor="bob")
    row = answer_row(db, answer["message_id"])
    assert answer["to"] == "alice"
    assert row["answer_to_message_id"] == first["message_id"]


def test_explicit_recipient_remains_authoritative(world):
    cli, db = world
    ask = cli("ask", "--from", "alice", "--to", "bob", "--text", "question", actor="alice")
    insert_message(db, ask["thread_id"], "system-reminder", "system", "bob", "system")
    answer = cli("answer", "--thread-id", ask["thread_id"], "--from", "bob",
                 "--to", "charlie", "--text", "forward", actor="bob")
    assert answer["to"] == "charlie"
    row = answer_row(db, answer["message_id"])
    assert row["answer_to_message_id"] is None
    assert row["correlation_id"] is None


def test_text_only_thread_can_still_be_answered(world):
    cli, db = world
    message = cli("send", "--from", "alice", "--to", "bob", "--text", "question", actor="alice")
    answer = cli("answer", "--thread-id", message["thread_id"], "--from", "bob",
                 "--text", "answer", actor="bob")
    assert answer["to"] == "alice"
    row = answer_row(db, answer["message_id"])
    assert row["answer_to_message_id"] is None
    assert row["correlation_id"] is None


def test_default_answer_still_links_the_latest_matching_ask_after_plain_text(world):
    cli, db = world
    ask = cli("ask", "--from", "alice", "--to", "bob", "--text", "question",
              "--thread-id", "shared", actor="alice")
    cli("send", "--from", "alice", "--to", "bob", "--text", "more context",
        "--thread-id", "shared", actor="alice")
    answer = cli("answer", "--thread-id", "shared", "--from", "bob", "--text", "reply", actor="bob")
    row = answer_row(db, answer["message_id"])
    assert row["to_agent"] == "alice"
    assert row["answer_to_message_id"] == ask["message_id"]
    assert row["correlation_id"] == ask["message_id"]


def test_only_system_sender_requires_an_explicit_recipient(world):
    cli, db = world
    message = cli("send", "--from", "bob", "--to", "bob", "--text", "own",
                  "--thread-id", "only-system", actor="bob")
    insert_message(db, message["thread_id"], "system-reminder", "system", "bob", "system")
    result = cli("answer", "--thread-id", "only-system", "--from", "bob",
                 "--text", "answer", actor="bob", expect_success=False)
    assert result.returncode != 0
    assert "--to" in result.stderr


def test_remote_ask_routes_to_peer_and_preserves_correlation(world):
    cli, db = world
    add_peer(cli)
    cli("send", "--from", "bob", "--to", "bob", "--text", "seed",
        "--thread-id", "remote-thread", actor="bob")
    insert_message(db, "remote-thread", "local-ask", "alice@remote", "bob", "ask",
                   "origin-ask")
    insert_message(db, "remote-thread", "system-reminder", "system", "bob", "system")

    answer = cli("answer", "--thread-id", "remote-thread", "--from", "bob",
                 "--text", "answer", actor="bob")
    row = answer_row(db, answer["message_id"])
    assert row["to_agent"] == "alice@remote"
    assert row["answer_to_message_id"] == "local-ask"
    assert row["correlation_id"] == "origin-ask"


@pytest.mark.parametrize("case", [
    "unknown", "empty", "wrong-thread", "wrong-recipient", "outgoing",
    "system-type", "system-sender", "conflicting-to",
])
def test_explicit_answer_to_rejects_unsafe_references_even_with_to(world, case):
    cli, db = world
    ask = cli("ask", "--from", "alice", "--to", "bob", "--text", "question",
              "--thread-id", "main", actor="alice")
    other = cli("ask", "--from", "alice", "--to", "bob", "--text", "other",
                "--thread-id", "other", actor="alice")
    wrong_recipient = cli("ask", "--from", "alice", "--to", "charlie", "--text", "private",
                          "--thread-id", "main", actor="alice")
    outgoing = cli("send", "--from", "bob", "--to", "alice", "--text", "outgoing",
                   "--thread-id", "main", actor="bob")
    insert_message(db, "main", "system-type", "alice", "bob", "system")
    insert_message(db, "main", "system-sender", "system", "bob", "text")
    reference = {
        "unknown": "missing",
        "empty": "",
        "wrong-thread": other["message_id"],
        "wrong-recipient": wrong_recipient["message_id"],
        "outgoing": outgoing["message_id"],
        "system-type": "system-type",
        "system-sender": "system-sender",
        "conflicting-to": ask["message_id"],
    }[case]
    recipient = "charlie" if case == "conflicting-to" else "alice"
    with sqlite3.connect(db) as conn:
        before = conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
    result = cli("answer", "--thread-id", "main", "--from", "bob", "--to", recipient,
                 "--answer-to", reference, "--text", "not a valid reply",
                 actor="bob", expect_success=False)
    assert result.returncode != 0, result.stdout
    assert "--answer-to" in result.stderr or "--to" in result.stderr
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == before


@pytest.mark.parametrize("explicit_to", [False, True])
def test_answer_to_plain_text_is_valid_and_correlates_to_that_message(world, explicit_to):
    cli, db = world
    message = cli("send", "--from", "alice", "--to", "bob", "--text", "text", actor="alice")
    args = ["answer", "--thread-id", message["thread_id"], "--from", "bob",
            "--answer-to", message["message_id"], "--text", "reply"]
    if explicit_to:
        args += ["--to", "alice"]
    answer = cli(*args, actor="bob")
    row = answer_row(db, answer["message_id"])
    assert row["to_agent"] == "alice"
    assert row["answer_to_message_id"] == message["message_id"]
    assert row["correlation_id"] == message["message_id"]


def test_idempotent_retry_does_not_bypass_explicit_reference_validation(world):
    cli, db = world
    ask = cli("ask", "--from", "alice", "--to", "bob", "--text", "question", actor="alice")
    args = ["answer", "--thread-id", ask["thread_id"], "--from", "bob", "--to", "alice",
            "--answer-to", ask["message_id"], "--idempotency-key", "reply-once", "--text", "reply"]
    first = cli(*args, actor="bob")
    retry = cli(*args, actor="bob")
    assert retry["duplicate"] and retry["message_id"] == first["message_id"]
    bad = cli(*args, "--answer-to", "missing", actor="bob", expect_success=False)
    assert bad.returncode != 0 and "--answer-to" in bad.stderr
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM messages WHERE message_type='answer'").fetchone()[0] == 1


@pytest.mark.parametrize("explicit_to", ["alice", "alice@other"])
def test_explicit_to_must_preserve_remote_sender_identity(world, explicit_to):
    cli, db = world
    add_peer(cli)
    add_peer(cli, "other")
    cli("send", "--from", "bob", "--to", "bob", "--text", "seed",
        "--thread-id", "remote-thread", actor="bob")
    insert_message(db, "remote-thread", "remote-ask", "alice@remote", "bob", "ask",
                   "origin-ask")
    result = cli("answer", "--thread-id", "remote-thread", "--from", "bob",
                 "--to", explicit_to, "--answer-to", "remote-ask", "--text", "reply",
                 actor="bob", expect_success=False)
    assert result.returncode != 0, result.stdout
    assert "--to" in result.stderr


@pytest.mark.parametrize("explicit_to", [False, True])
def test_explicit_remote_reference_preserves_original_correlation_and_envelope(world, explicit_to):
    cli, db = world
    add_peer(cli)
    cli("send", "--from", "bob", "--to", "bob", "--text", "seed",
        "--thread-id", "remote-thread", actor="bob")
    insert_message(db, "remote-thread", "local-ask", "alice@remote", "bob", "ask",
                   "original-correlation")
    args = ["answer", "--thread-id", "remote-thread", "--from", "bob",
            "--answer-to", "local-ask", "--text", "reply"]
    if explicit_to:
        args += ["--to", "alice@remote"]
    answer = cli(*args, actor="bob")
    row = answer_row(db, answer["message_id"])
    with sqlite3.connect(db) as conn:
        envelope = json.loads(conn.execute(
            "SELECT payload FROM outbox WHERE message_id=?", (answer["message_id"],)
        ).fetchone()[0])
    assert row["to_agent"] == "alice@remote"
    assert row["answer_to_message_id"] == "local-ask"
    assert row["correlation_id"] == "original-correlation"
    assert envelope["to_agent"] == "alice"
    assert envelope["correlation_id"] == "original-correlation"


@pytest.mark.parametrize("explicit_to", [False, True])
@pytest.mark.parametrize("kind", ["ask", "text"])
def test_remote_original_correlation_can_resolve_to_the_incoming_local_message(world, explicit_to, kind):
    cli, db = world
    add_peer(cli)
    cli("send", "--from", "bob", "--to", "bob", "--text", "seed",
        "--thread-id", "remote-thread", actor="bob")
    insert_message(db, "remote-thread", "local-ask", "alice@remote", "bob", kind,
                   "original-correlation")
    args = ["answer", "--thread-id", "remote-thread", "--from", "bob",
            "--answer-to", "original-correlation", "--text", "reply"]
    if explicit_to:
        args += ["--to", "alice@remote"]
    answer = cli(*args, actor="bob")
    row = answer_row(db, answer["message_id"])
    assert row["to_agent"] == "alice@remote"
    assert row["answer_to_message_id"] == "local-ask"
    assert row["correlation_id"] == "original-correlation"
    assert outbox_payload(db, answer["message_id"])["correlation_id"] == "original-correlation"


def test_remote_correlation_alias_must_resolve_unambiguously(world):
    cli, db = world
    add_peer(cli)
    add_peer(cli, "other")
    cli("send", "--from", "bob", "--to", "bob", "--text", "seed",
        "--thread-id", "remote-thread", actor="bob")
    insert_message(db, "remote-thread", "ask-one", "alice@remote", "bob", "ask", "same-origin")
    insert_message(db, "remote-thread", "ask-two", "alice@other", "bob", "ask", "same-origin")
    result = cli("answer", "--thread-id", "remote-thread", "--from", "bob",
                 "--answer-to", "same-origin", "--text", "ambiguous",
                 actor="bob", expect_success=False)
    assert result.returncode != 0 and "ambiguous" in result.stderr

    answer = cli("answer", "--thread-id", "remote-thread", "--from", "bob",
                 "--to", "alice@other", "--answer-to", "same-origin", "--text", "resolved",
                 actor="bob")
    row = answer_row(db, answer["message_id"])
    assert row["to_agent"] == "alice@other"
    assert row["answer_to_message_id"] == "ask-two"
    assert row["correlation_id"] == "same-origin"

    insert_message(db, "remote-thread", "ask-three", "alice@other", "bob", "ask", "same-origin")
    result = cli("answer", "--thread-id", "remote-thread", "--from", "bob",
                 "--to", "alice@other", "--answer-to", "same-origin", "--text", "ambiguous again",
                 actor="bob", expect_success=False)
    assert result.returncode != 0 and "ambiguous" in result.stderr


def test_exact_local_message_id_takes_precedence_over_a_remote_correlation_alias(world):
    cli, db = world
    add_peer(cli)
    local = cli("ask", "--from", "alice", "--to", "bob", "--text", "local",
                "--thread-id", "shared", actor="alice")
    insert_message(db, "shared", "remote-ask", "alice@remote", "bob", "ask", local["message_id"])
    answer = cli("answer", "--thread-id", "shared", "--from", "bob",
                 "--answer-to", local["message_id"], "--text", "local reply", actor="bob")
    row = answer_row(db, answer["message_id"])
    assert row["to_agent"] == "alice"
    assert row["answer_to_message_id"] == local["message_id"]


@pytest.mark.parametrize("case", ["wrong-thread", "wrong-recipient", "wrong-peer", "local-id-collision"])
def test_remote_correlation_alias_cannot_bypass_reference_validation(world, case):
    cli, db = world
    add_peer(cli)
    cli("send", "--from", "bob", "--to", "bob", "--text", "seed",
        "--thread-id", "main", actor="bob")
    cli("send", "--from", "bob", "--to", "bob", "--text", "seed",
        "--thread-id", "other", actor="bob")
    alias = "original-correlation"
    if case == "local-id-collision":
        local = cli("send", "--from", "alice", "--to", "charlie", "--text", "private",
                    "--thread-id", "main", actor="alice")
        alias = local["message_id"]
    insert_message(
        db, "other" if case == "wrong-thread" else "main", "remote-ask", "alice@remote",
        "charlie" if case == "wrong-recipient" else "bob", "ask", alias,
    )
    target = "alice" if case == "wrong-peer" else "alice@remote"
    result = cli("answer", "--thread-id", "main", "--from", "bob", "--to", target,
                 "--answer-to", alias, "--text", "invalid",
                 actor="bob", expect_success=False)
    assert result.returncode != 0 and "--answer-to" in result.stderr
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM messages WHERE message_type='answer'").fetchone()[0] == 0


def test_explicit_remote_to_selects_the_ask_from_that_peer(world):
    cli, db = world
    add_peer(cli)
    local = cli("ask", "--from", "alice", "--to", "bob", "--text", "local",
                "--thread-id", "shared", actor="alice")
    insert_message(db, "shared", "remote-ask", "alice@remote", "bob", "ask", "remote-original")
    answer = cli("answer", "--thread-id", "shared", "--from", "bob",
                 "--to", "alice@remote", "--text", "remote answer", actor="bob")
    row = answer_row(db, answer["message_id"])
    assert row["to_agent"] == "alice@remote"
    assert row["answer_to_message_id"] == "remote-ask"
    assert row["answer_to_message_id"] != local["message_id"]
    assert row["correlation_id"] == "remote-original"


@pytest.mark.parametrize("explicit_reference", [False, True])
def test_remote_ask_without_original_correlation_does_not_send_a_foreign_local_id(world, explicit_reference):
    cli, db = world
    add_peer(cli)
    cli("send", "--from", "bob", "--to", "bob", "--text", "seed",
        "--thread-id", "remote-thread", actor="bob")
    insert_message(db, "remote-thread", "locally-remapped-ask", "alice@remote", "bob", "ask")
    args = ["answer", "--thread-id", "remote-thread", "--from", "bob", "--text", "reply"]
    if explicit_reference:
        args += ["--answer-to", "locally-remapped-ask", "--to", "alice@remote"]
    answer = cli(*args, actor="bob")
    row = answer_row(db, answer["message_id"])
    with sqlite3.connect(db) as conn:
        envelope = json.loads(conn.execute(
            "SELECT payload FROM outbox WHERE message_id=?", (answer["message_id"],)
        ).fetchone()[0])
    assert row["answer_to_message_id"] == "locally-remapped-ask"
    assert row["correlation_id"] is None
    assert envelope["correlation_id"] is None
    assert "no original correlation" in answer["warning"]


@pytest.mark.parametrize(("target", "wrong_sender", "wrong_recipient"), [
    ("bob", "bob", "charlie"),
    ("bob@remote", "bob", "alice"),
    ("bob@remote", "bob@other", "alice"),
    ("bob", "bob@remote", "alice"),
])
def test_wait_requires_exact_recipient_and_peer_identity(world, target, wrong_sender, wrong_recipient):
    cli, db = world
    add_peer(cli)
    process = cli("ask", "--from", "alice", "--to", target, "--text", "question",
                  "--thread-id", "wait-thread", "--wait", "--timeout", "4",
                  actor="alice", background=True)
    try:
        ask_id = wait_for_ask(db, "wait-thread", process)
        # Commit both candidates together so the waiter cannot observe just one.
        insert_messages(db, "wait-thread", [
            {"id": "wrong", "from": wrong_sender, "to": wrong_recipient, "type": "answer",
             "correlation": ask_id},
            {"id": "right", "from": target, "to": "alice", "type": "answer",
             "correlation": ask_id},
        ])
        result = finish_wait(process)
        assert result["answer"]["message_id"] == "right", result
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()


@pytest.mark.parametrize(("target", "sender", "recipient"), [
    ("bob", "bob", "charlie"),
    ("bob@remote", "bob", "alice"),
])
def test_wait_times_out_when_only_an_improper_answer_exists(world, target, sender, recipient):
    cli, db = world
    add_peer(cli)
    process = cli("ask", "--from", "alice", "--to", target, "--text", "question",
                  "--thread-id", "wait-thread", "--wait", "--timeout", "1",
                  actor="alice", background=True)
    try:
        ask_id = wait_for_ask(db, "wait-thread", process)
        insert_message(db, "wait-thread", "wrong", sender, recipient, "answer", ask_id)
        result = finish_wait(process)
        assert result["timeout"] is True
        assert "answer" not in result
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()


def test_wait_warns_about_an_unmatched_remote_correlation(world):
    cli, db = world
    add_peer(cli)
    process = cli("ask", "--from", "alice", "--to", "bob@remote", "--text", "question",
                  "--thread-id", "wait-thread", "--wait", "--timeout", "1",
                  actor="alice", background=True)
    try:
        wait_for_ask(db, "wait-thread", process)
        # Older peers could use their remapped local ID as the correlation. It
        # cannot safely identify this ask, but should not be silently ignored.
        insert_message(db, "wait-thread", "legacy-answer", "bob@remote", "alice",
                       "answer", "peer-local-ask-id")
        result = finish_wait(process)
        assert result["timeout"] is True
        assert "different correlation" in result["warning"]
        assert "answer" not in result
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()


def test_wait_prefers_a_linked_answer_over_an_earlier_unlinked_one(world):
    cli, db = world
    process = cli("ask", "--from", "alice", "--to", "bob", "--text", "question",
                  "--thread-id", "wait-thread", "--wait", "--timeout", "4",
                  actor="alice", background=True)
    try:
        ask_id = wait_for_ask(db, "wait-thread", process)
        insert_messages(db, "wait-thread", [
            {"id": "unlinked", "from": "bob", "to": "alice", "type": "answer"},
            {"id": "linked", "from": "bob", "to": "alice", "type": "answer",
             "answer_to": ask_id, "correlation": ask_id},
        ])
        result = finish_wait(process)
        assert result["answer"]["message_id"] == "linked"
        assert "warning" not in result
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()


def test_wait_rejects_conflicting_local_answer_reference(world):
    cli, db = world
    old = cli("ask", "--from", "alice", "--to", "bob", "--text", "old",
              "--thread-id", "wait-thread", actor="alice")
    process = cli("ask", "--from", "alice", "--to", "bob", "--text", "new",
                  "--thread-id", "wait-thread", "--wait", "--timeout", "4",
                  actor="alice", background=True)
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with sqlite3.connect(db) as conn:
                row = conn.execute(
                    "SELECT message_id FROM messages WHERE thread_id='wait-thread' "
                    "AND message_type='ask' AND message_id<>?", (old["message_id"],)
                ).fetchone()
            if row:
                break
            assert process.poll() is None, process.communicate()
            time.sleep(0.01)
        assert row
        ask_id = row[0]
        insert_messages(db, "wait-thread", [
            {"id": "wrong", "from": "bob", "to": "alice", "type": "answer",
             "answer_to": old["message_id"], "correlation": ask_id},
            {"id": "right", "from": "bob", "to": "alice", "type": "answer",
             "answer_to": ask_id, "correlation": ask_id},
        ])
        result = finish_wait(process)
        assert result["answer"]["message_id"] == "right", result
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()


@pytest.mark.parametrize(("target", "answer_to"), [
    ("bob", None),
    ("bob@remote", None),
    ("bob@remote", "foreign-local-id"),
])
def test_wait_keeps_legacy_and_remote_correlation_compatibility(world, target, answer_to):
    cli, db = world
    add_peer(cli)
    process = cli("ask", "--from", "alice", "--to", target, "--text", "question",
                  "--thread-id", "wait-thread", "--wait", "--timeout", "4",
                  actor="alice", background=True)
    try:
        ask_id = wait_for_ask(db, "wait-thread", process)
        correlation = ask_id if answer_to else None
        insert_message(db, "wait-thread", "valid", target, "alice", "answer",
                       correlation, answer_to)
        result = finish_wait(process)
        assert result["answer"]["message_id"] == "valid", result
        assert bool(result.get("warning")) is (answer_to is None)
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()


def test_remote_foreign_reference_may_collide_with_a_local_id(world):
    cli, db = world
    add_peer(cli)
    local = cli("send", "--from", "alice", "--to", "charlie", "--text", "local message",
                "--thread-id", "wait-thread", actor="alice")
    process = cli("ask", "--from", "alice", "--to", "bob@remote", "--text", "question",
                  "--thread-id", "wait-thread", "--wait", "--timeout", "4",
                  actor="alice", background=True)
    try:
        ask_id = wait_for_ask(db, "wait-thread", process)
        # A foreign message ID has an independent namespace: even if its
        # spelling collides with another local row, correlation identifies
        # the original ask.
        insert_message(db, "wait-thread", "remote-answer", "bob@remote", "alice", "answer",
                       ask_id, local["message_id"])
        result = finish_wait(process)
        assert result["answer"]["message_id"] == "remote-answer"
        with sqlite3.connect(db) as conn:
            conn.execute("UPDATE messages SET response_deadline=0 WHERE message_id=?", (ask_id,))
        cli("sweep")
        assert answer_row(db, ask_id)["expects_response"] == 0
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()


@pytest.mark.parametrize("case", ["wrong-thread", "wrong-sender", "wrong-recipient",
                                  "local-not-remote", "other-peer"])
def test_sweep_ignores_answers_from_the_wrong_thread_or_parties(world, case):
    cli, db = world
    add_peer(cli)
    target = "bob@remote" if case in {"local-not-remote", "other-peer"} else "bob"
    ask = cli("ask", "--from", "alice", "--to", target, "--text", "question",
              "--thread-id", "ask-thread", actor="alice")
    cli("send", "--from", "alice", "--to", "bob", "--text", "seed",
        "--thread-id", "other-thread", actor="alice")
    thread = "other-thread" if case == "wrong-thread" else "ask-thread"
    sender = {
        "wrong-sender": "charlie",
        "local-not-remote": "bob",
        "other-peer": "bob@other",
    }.get(case, target)
    recipient = "charlie" if case == "wrong-recipient" else "alice"
    insert_message(db, thread, "unrelated-answer", sender, recipient, "answer",
                   ask["message_id"], ask["message_id"])
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE messages SET response_deadline=0 WHERE message_id=?", (ask["message_id"],))
    cli("sweep")
    row = answer_row(db, ask["message_id"])
    assert row["expects_response"] == 1
    assert row["nudge_count"] == 1


@pytest.mark.parametrize("target", ["bob", "bob@remote"])
def test_sweep_accepts_correlated_answers_from_the_actual_parties(world, target):
    cli, db = world
    add_peer(cli)
    ask = cli("ask", "--from", "alice", "--to", target, "--text", "question",
              "--thread-id", "ask-thread", actor="alice")
    # A peer's local ask ID may be different; its original correlation survives.
    answer_to = "foreign-local-id" if "@" in target else ask["message_id"]
    insert_message(db, "ask-thread", "valid-answer", target, "alice", "answer",
                   ask["message_id"], answer_to)
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE messages SET response_deadline=0 WHERE message_id=?", (ask["message_id"],))
    cli("sweep")
    row = answer_row(db, ask["message_id"])
    assert row["expects_response"] == 0
    assert row["nudge_count"] == 0


def test_sweep_does_not_close_either_ask_for_conflicting_local_references(world):
    cli, db = world
    first = cli("ask", "--from", "alice", "--to", "bob", "--text", "first",
                "--thread-id", "shared", actor="alice")
    second = cli("ask", "--from", "alice", "--to", "bob", "--text", "second",
                 "--thread-id", "shared", actor="alice")
    insert_message(db, "shared", "conflict", "bob", "alice", "answer",
                   second["message_id"], first["message_id"])
    with sqlite3.connect(db) as conn:
        conn.execute(
            "UPDATE messages SET response_deadline=0 WHERE message_id IN (?,?)",
            (first["message_id"], second["message_id"]),
        )
    cli("sweep")
    for ask in (first, second):
        row = answer_row(db, ask["message_id"])
        assert row["expects_response"] == 1
        assert row["nudge_count"] == 1


@pytest.mark.parametrize("legacy", [False, True])
def test_offline_handoff_round_trip_preserves_correlation_or_legacy_fallback(world, tmp_path, legacy):
    source_cli, source_db = world
    remote_cli, remote_db = make_world(tmp_path / "remote-world")
    add_peer(source_cli, "remote")
    add_peer(remote_cli, "source")
    process = source_cli(
        "ask", "--from", "alice", "--to", "bob@remote", "--text", "question",
        "--thread-id", "round-trip", "--wait", "--timeout", "8",
        actor="alice", background=True,
    )
    try:
        source_ask_id = wait_for_ask(source_db, "round-trip", process)
        ask_envelope = outbox_payload(source_db, source_ask_id)
        if legacy:
            # Simulate an older sender which did not include a correlation.
            ask_envelope["correlation_id"] = None
        remote_ask_id = ingest_offline(remote_db, ask_envelope, "source")
        remote_ask = answer_row(remote_db, remote_ask_id)
        assert remote_ask_id != source_ask_id
        assert remote_ask["from_agent"] == "alice@source"
        assert remote_ask["to_agent"] == "bob"
        assert remote_ask["correlation_id"] == (None if legacy else source_ask_id)

        answer = remote_cli(
            "answer", "--thread-id", "round-trip", "--from", "bob",
            "--to", "alice@source", "--answer-to", remote_ask_id, "--text", "answer",
            actor="bob",
        )
        assert bool(answer.get("warning")) is legacy
        answer_envelope = outbox_payload(remote_db, answer["message_id"])
        assert answer_envelope["correlation_id"] == (None if legacy else source_ask_id)
        source_answer_id = ingest_offline(source_db, answer_envelope, "remote")
        result = finish_wait(process)
        assert result["answer"]["message_id"] == source_answer_id
        assert result["answer"]["from_agent"] == "bob@remote"
        assert result["answer"]["to_agent"] == "alice"
        assert bool(result.get("warning")) is legacy

        for db, ask_id in ((source_db, source_ask_id), (remote_db, remote_ask_id)):
            with sqlite3.connect(db) as conn:
                conn.execute("UPDATE messages SET response_deadline=0 WHERE message_id=?", (ask_id,))
        source_cli("sweep")
        remote_cli("sweep")
        assert answer_row(remote_db, remote_ask_id)["expects_response"] == 0
        # Without the original correlation, the sender cannot prove which ask
        # an unlinked legacy reply answered; it warns instead of suppressing it.
        assert answer_row(source_db, source_ask_id)["expects_response"] == int(legacy)
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()
