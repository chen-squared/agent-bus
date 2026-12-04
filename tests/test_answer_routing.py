"""Answer routing must ignore synthetic thread messages."""

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def world(tmp_path):
    env = os.environ.copy()
    env.update(
        AGENT_BUS_HOME=str(tmp_path),
        AGENT_BUS_DB=str(tmp_path / "bus.db"),
        AGENT_BUS_TOKEN_DIR=str(tmp_path / "tokens"),
        AGENT_BUS_BLOB_DIR=str(tmp_path / "blobs"),
        AGENT_BUS_AUDIT_LOG=str(tmp_path / "audit.log"),
        PYTHONPATH=str(ROOT),
    )
    env.pop("AGENT_BUS_TOKEN_FILE", None)

    def cli(*args, actor=None, expect_success=True):
        run_env = env.copy()
        if actor:
            run_env["AGENT_BUS_TOKEN_FILE"] = str(tmp_path / "tokens" / f"{actor}.token")
        result = subprocess.run(
            [sys.executable, "-m", "buslib.cli", *args],
            cwd=ROOT, env=run_env, text=True, capture_output=True,
        )
        if expect_success:
            assert result.returncode == 0, result.stderr
            return json.loads(result.stdout)
        return result

    for agent in ("alice", "bob", "charlie"):
        cli("register", "--agent-id", agent, "--agent-type", "command")
    return cli, tmp_path / "bus.db"


def insert_message(db, thread, message_id, sender, recipient, kind, correlation=None):
    with sqlite3.connect(db) as conn:
        timestamp = conn.execute(
            "SELECT COALESCE(MAX(created_at), 0) + 1 FROM messages WHERE thread_id=?",
            (thread,),
        ).fetchone()[0]
        conn.execute(
            """INSERT INTO messages
               (message_id, thread_id, from_agent, to_agent, message_type, urgency,
                payload, attachments, status, correlation_id, created_at)
               VALUES (?, ?, ?, ?, ?, 'normal', '{}', '[]', 'queued', ?, ?)""",
            (message_id, thread, sender, recipient, kind, correlation, timestamp),
        )


def answer_row(db, message_id):
    with sqlite3.connect(db) as conn:
        conn.row_factory = sqlite3.Row
        return dict(conn.execute(
            "SELECT * FROM messages WHERE message_id=?", (message_id,)
        ).fetchone())


def test_auto_answer_ignores_system_reminder(world):
    cli, db = world
    ask = cli("ask", "--from", "alice", "--to", "bob", "--text", "question", actor="alice")
    insert_message(db, ask["thread_id"], "system-reminder", "system", "bob", "system")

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


def test_text_only_thread_can_still_be_answered(world):
    cli, _ = world
    message = cli("send", "--from", "alice", "--to", "bob", "--text", "question", actor="alice")
    answer = cli("answer", "--thread-id", message["thread_id"], "--from", "bob",
                 "--text", "answer", actor="bob")
    assert answer["to"] == "alice"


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
    cli("peer", "add", "--peer", "remote", "--base-url", "http://127.0.0.1:9",
        "--token", "test-token", "--agent-id", "bob", actor="bob")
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
