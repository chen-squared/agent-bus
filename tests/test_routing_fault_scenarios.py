"""Answer correlation must respect the sender, recipient, and thread."""

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

import pytest

from buslib.maintenance import _find_answer_for_ask, sweep_nudges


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
    command = [sys.executable, "-m", "buslib.cli"]

    def cli(*args):
        return subprocess.run(command + list(args), cwd=ROOT, env=env,
                              capture_output=True, text=True, timeout=15)

    for who in ("alice", "bob", "charlie"):
        result = cli("register", "--agent-id", who, "--agent-type", "command")
        assert result.returncode == 0, result.stderr
    return env, cli, tmp_path / "bus.db"


def test_explicit_recipient_cannot_conflict_with_referenced_ask(world):
    _, cli, db = world
    ask = cli("ask", "--from", "alice", "--to", "bob", "--text", "question")
    assert ask.returncode == 0, ask.stderr
    body = json.loads(ask.stdout)
    answer = cli("answer", "--thread-id", body["thread_id"], "--from", "bob",
                 "--to", "charlie", "--answer-to", body["message_id"], "--text", "answer")
    assert answer.returncode != 0
    with sqlite3.connect(db) as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM messages WHERE message_type='answer'"
        ).fetchone()[0] == 0


def test_explicit_reference_from_another_thread_is_rejected(world):
    _, cli, db = world
    first = cli("ask", "--from", "alice", "--to", "bob", "--thread-id", "one", "--text", "one")
    second = cli("ask", "--from", "charlie", "--to", "bob", "--thread-id", "two", "--text", "two")
    assert first.returncode == second.returncode == 0
    foreign_id = json.loads(second.stdout)["message_id"]
    answer = cli("answer", "--thread-id", "one", "--from", "bob", "--to", "alice",
                 "--answer-to", foreign_id, "--text", "mismatched")
    assert answer.returncode != 0
    with sqlite3.connect(db) as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM messages WHERE message_type='answer'"
        ).fetchone()[0] == 0


@pytest.mark.parametrize(
    ("thread_id", "sender", "recipient"),
    [("other", "bob", "alice"), ("one", "bob", "charlie"), ("one", "bob@remote", "alice")],
)
def test_wrong_thread_or_parties_cannot_close_a_pending_ask(world, thread_id, sender, recipient):
    _, cli, db = world
    asked = cli("ask", "--from", "alice", "--to", "bob", "--thread-id", "one", "--text", "one")
    assert asked.returncode == 0, asked.stderr
    ask_id = json.loads(asked.stdout)["message_id"]
    assert cli("send", "--from", "alice", "--to", "bob", "--thread-id", "other",
               "--text", "other thread").returncode == 0
    with sqlite3.connect(db, isolation_level=None) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute(
            """INSERT INTO messages
               (message_id,thread_id,from_agent,to_agent,message_type,urgency,payload,attachments,
                status,answer_to_message_id,correlation_id,created_at)
               VALUES ('bad-answer',?,?,?,'answer','normal','{}','[]','queued',?,?,?)""",
            (thread_id, sender, recipient, ask_id, ask_id, time.time()),
        )
        conn.execute("UPDATE messages SET response_deadline=? WHERE message_id=?", (time.time() - 1, ask_id))
        nudges, _ = sweep_nudges(conn)
        ask = conn.execute(
            "SELECT expects_response,nudge_count FROM messages WHERE message_id=?", (ask_id,)
        ).fetchone()
    assert nudges == 1
    assert (ask["expects_response"], ask["nudge_count"]) == (1, 1)


@pytest.mark.parametrize(
    ("target", "bad_sender", "bad_recipient", "good_sender"),
    [
        ("bob", "bob", "charlie", "bob"),
        ("bob@remote", "bob", "alice", "bob@remote"),
    ],
)
def test_ask_wait_ignores_wrong_recipient_or_wrong_peer(world, target, bad_sender, bad_recipient, good_sender):
    env, cli, db = world
    if "@" in target:
        result = cli("peer", "add", "--peer", "remote", "--base-url", "http://127.0.0.1:9",
                     "--token", "test-token", "--agent-id", "alice")
        assert result.returncode == 0, result.stderr
    process = subprocess.Popen(
        [sys.executable, "-m", "buslib.cli", "ask", "--from", "alice", "--to", target,
         "--thread-id", "wait-thread", "--text", "question", "--wait", "--timeout", "8"],
        cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        deadline = time.monotonic() + 5
        ask_id = None
        while ask_id is None:
            with sqlite3.connect(db) as conn:
                row = conn.execute(
                    "SELECT message_id FROM messages WHERE thread_id='wait-thread' AND message_type='ask'"
                ).fetchone()
            ask_id = row[0] if row else None
            if ask_id is None:
                assert process.poll() is None and time.monotonic() < deadline
                time.sleep(0.05)

        def insert_answer(message_id, sender, recipient):
            with sqlite3.connect(db) as conn:
                conn.execute(
                    """INSERT INTO messages
                       (message_id,thread_id,from_agent,to_agent,message_type,urgency,payload,
                        attachments,status,correlation_id,created_at)
                       VALUES (?,?,?,?,?,'normal','{}','[]','queued',?,?)""",
                    (message_id, "wait-thread", sender, recipient, "answer", ask_id, time.time()),
                )

        insert_answer("bad-answer", bad_sender, bad_recipient)
        time.sleep(0.8)  # Longer than the waiter's 0.5-second poll.
        assert process.poll() is None, "wait returned a mismatched answer"
        insert_answer("good-answer", good_sender, "alice")
        out, err = process.communicate(timeout=10)
        assert process.returncode == 0, err
        assert json.loads(out)["answer"]["message_id"] == "good-answer"
    finally:
        if process.poll() is None:
            process.terminate()
            process.communicate(timeout=5)


def test_unlinked_legacy_reply_does_not_match_two_outstanding_asks(world):
    env, cli, db = world
    first = cli("ask", "--from", "alice", "--to", "bob", "--thread-id", "shared", "--text", "first")
    assert first.returncode == 0, first.stderr
    first_id = json.loads(first.stdout)["message_id"]
    process = subprocess.Popen(
        [sys.executable, "-m", "buslib.cli", "ask", "--from", "alice", "--to", "bob",
         "--thread-id", "shared", "--text", "second", "--wait", "--timeout", "8"],
        cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        deadline = time.monotonic() + 5
        second_id = None
        while second_id is None:
            with sqlite3.connect(db) as conn:
                row = conn.execute(
                    "SELECT message_id FROM messages WHERE thread_id='shared' "
                    "AND message_type='ask' AND message_id<>?", (first_id,),
                ).fetchone()
            second_id = row[0] if row else None
            if second_id is None:
                assert process.poll() is None and time.monotonic() < deadline
                time.sleep(0.05)

        with sqlite3.connect(db) as conn:
            conn.execute(
                """INSERT INTO messages
                   (message_id,thread_id,from_agent,to_agent,message_type,urgency,payload,
                    attachments,status,created_at)
                   VALUES ('ambiguous','shared','bob','alice','answer','normal','{}','[]','queued',?)""",
                (time.time(),),
            )
        time.sleep(0.8)
        assert process.poll() is None, "one unlinked answer matched multiple outstanding asks"
        with sqlite3.connect(db) as conn:
            conn.execute(
                """INSERT INTO messages
                   (message_id,thread_id,from_agent,to_agent,message_type,urgency,payload,
                    attachments,status,answer_to_message_id,correlation_id,created_at)
                   VALUES ('matched','shared','bob','alice','answer','normal','{}','[]','queued',?,?,?)""",
                (second_id, second_id, time.time()),
            )
        out, err = process.communicate(timeout=10)
        assert process.returncode == 0, err
        assert json.loads(out)["answer"]["message_id"] == "matched"
    finally:
        if process.poll() is None:
            process.terminate()
            process.communicate(timeout=5)


@pytest.mark.parametrize(
    ("other_state", "matches"),
    [("pending", False), ("resolved", True), ("expired", True),
     ("later", True), ("different-recipient", True)],
)
def test_unlinked_reply_only_considers_competing_outstanding_asks(world, other_state, matches):
    _, cli, db = world
    requested = cli("ask", "--from", "alice", "--to", "bob", "--thread-id", "shared", "--text", "one")
    other_target = "charlie" if other_state == "different-recipient" else "bob"
    other = cli("ask", "--from", "alice", "--to", other_target, "--thread-id", "shared", "--text", "two")
    assert requested.returncode == other.returncode == 0
    ask_id = json.loads(requested.stdout)["message_id"]
    other_id = json.loads(other.stdout)["message_id"]
    created = time.time()
    with sqlite3.connect(db) as conn:
        conn.row_factory = sqlite3.Row
        if other_state == "resolved":
            conn.execute("UPDATE messages SET expects_response=0 WHERE message_id=?", (other_id,))
        elif other_state == "expired":
            conn.execute("UPDATE messages SET expires_at=? WHERE message_id=?", (created - 1, other_id))
        elif other_state == "later":
            conn.execute("UPDATE messages SET created_at=? WHERE message_id=?", (created + 1, other_id))
        conn.execute(
            """INSERT INTO messages
               (message_id,thread_id,from_agent,to_agent,message_type,urgency,payload,
                attachments,status,created_at)
               VALUES ('legacy','shared','bob','alice','answer','normal','{}','[]','queued',?)""",
            (created,),
        )
        ask = conn.execute("SELECT * FROM messages WHERE message_id=?", (ask_id,)).fetchone()
        answer = _find_answer_for_ask(conn, ask, allow_unlinked=True)
    assert (answer is not None) is matches
