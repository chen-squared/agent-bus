"""Remote handoff must preserve an explicit no-reply request."""

import io
import json
import os
from contextlib import closing
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request

import pytest

from buslib import maintenance
from buslib.daemon import handoff
from buslib.db import connect


ROOT = Path(__file__).resolve().parents[1]


class Handler:
    def __init__(self, message):
        body = json.dumps({"schema_version": 1, "message": message}).encode()
        self.headers = {"Content-Length": str(len(body))}
        self.rfile = io.BytesIO(body)
        self.status = None
        self.response = None

    def _send(self, status, response):
        self.status, self.response = status, response


def ingest(monkeypatch, tmp_path, message):
    monkeypatch.setenv("AGENT_BUS_DB", str(tmp_path / "receiver.db"))
    monkeypatch.setattr(handoff, "now", lambda: 1000.0)
    handler = Handler(message)
    handoff.handle(handler, {"peer_name": "sender"})
    assert handler.status == 202, handler.response
    with closing(connect()) as conn:
        row = dict(conn.execute(
            "SELECT * FROM messages WHERE message_id=?", (handler.response["receipt_id"],)
        ).fetchone())
    return row


@pytest.mark.parametrize(
    ("kind", "value", "expected"),
    [
        ("ask", 0, 0),
        ("ask", False, 0),
        ("ask", 1, 1),
        ("ask", True, 1),
        ("ask", None, 1),  # Old peers omitted the field.
        ("text", None, 0),
    ],
)
def test_handoff_respects_explicit_expect_response(monkeypatch, tmp_path, kind, value, expected):
    message = {
        "message_type": kind,
        "from_agent": "alice",
        "to_agent": "bob",
        "thread_id": "thread",
        "payload": {"text": "test"},
    }
    if value is not None:
        message["expects_response"] = value
    row = ingest(monkeypatch, tmp_path, message)
    assert row["expects_response"] == expected
    assert (row["response_deadline"] is not None) is bool(expected)

    monkeypatch.setattr(maintenance, "now", lambda: 2000.0)
    with closing(connect()) as conn:
        nudges, _ = maintenance.sweep_nudges(conn)
    assert nudges == expected


def test_cross_machine_no_reply_outbox_round_trip(monkeypatch, tmp_path):
    sender = tmp_path / "sender"
    env = os.environ.copy()
    env.update(
        AGENT_BUS_HOME=str(sender),
        AGENT_BUS_DB=str(sender / "bus.db"),
        AGENT_BUS_TOKEN_DIR=str(sender / "tokens"),
        AGENT_BUS_BLOB_DIR=str(sender / "blobs"),
        AGENT_BUS_AUDIT_LOG=str(sender / "audit.log"),
        PYTHONPATH=str(ROOT),
    )
    env.pop("AGENT_BUS_TOKEN_FILE", None)

    def cli(*args):
        result = subprocess.run(
            [sys.executable, "-m", "buslib.cli", *args],
            cwd=ROOT, env=env, text=True, capture_output=True, timeout=15,
        )
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    cli("register", "--agent-id", "alice", "--agent-type", "command")
    cli("peer", "add", "--peer", "receiver", "--base-url", "http://127.0.0.1:9",
        "--token", "test-token", "--agent-id", "alice")
    sent = cli("ask", "--from", "alice", "--to", "bob@receiver", "--text", "no reply",
               "--no-expect-reply")
    with sqlite3.connect(sender / "bus.db") as conn:
        payload = json.loads(conn.execute(
            "SELECT payload FROM outbox WHERE message_id=?", (sent["message_id"],)
        ).fetchone()[0])
    assert payload["expects_response"] == 0
    received = ingest(monkeypatch, tmp_path, payload)
    assert received["expects_response"] == 0
    assert received["response_deadline"] is None


def test_two_isolated_daemons_preserve_no_reply_and_route_ask_wait(tmp_path):
    def environment(name):
        home = tmp_path / name
        env = os.environ.copy()
        env.update(
            AGENT_BUS_HOME=str(home),
            AGENT_BUS_DB=str(home / "bus.db"),
            AGENT_BUS_TOKEN_DIR=str(home / "tokens"),
            AGENT_BUS_BLOB_DIR=str(home / "blobs"),
            AGENT_BUS_AUDIT_LOG=str(home / "audit.log"),
            AGENT_BUS_RUN_DIR=str(home / "run"),
            AGENT_BUS_LOG_DIR=str(home / "logs"),
            AGENT_BUS_MACHINE=name,
            PYTHONPATH=str(ROOT),
        )
        env.pop("AGENT_BUS_TOKEN_FILE", None)
        return env

    def port():
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]

    def cli(env, *args):
        result = subprocess.run(
            [sys.executable, "-m", "buslib.cli", *args],
            cwd=ROOT, env=env, text=True, capture_output=True, timeout=15,
        )
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    sender_env, receiver_env = environment("sender"), environment("receiver")
    sender_port, receiver_port = port(), port()
    while receiver_port == sender_port:
        receiver_port = port()
    cli(sender_env, "register", "--agent-id", "alice", "--agent-type", "command")
    cli(receiver_env, "register", "--agent-id", "bob", "--agent-type", "command")
    cli(sender_env, "peer", "add", "--peer", "receiver",
        "--base-url", f"http://127.0.0.1:{receiver_port}", "--token", "shared-test-token",
        "--agent-id", "alice")
    cli(receiver_env, "peer", "add", "--peer", "sender",
        "--base-url", f"http://127.0.0.1:{sender_port}", "--token", "shared-test-token",
        "--agent-id", "bob")
    daemons = [
        subprocess.Popen(
            [sys.executable, str(ROOT / "bus_daemon.py"), "--port", str(p), "--bind", "127.0.0.1"],
            cwd=ROOT, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        for env, p in ((sender_env, sender_port), (receiver_env, receiver_port))
    ]
    waiting_ask = None
    try:
        for daemon, p in zip(daemons, (sender_port, receiver_port)):
            deadline = time.monotonic() + 5
            while True:
                assert daemon.poll() is None, "isolated daemon exited during startup"
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{p}/health", timeout=0.2):
                        break
                except (OSError, urllib.error.URLError):
                    assert time.monotonic() < deadline, "isolated daemon did not start"
                    time.sleep(0.05)

        one_way = cli(sender_env, "ask", "--from", "alice", "--to", "bob@receiver",
                      "--thread-id", "one-way", "--text", "no reply", "--no-expect-reply")
        assert one_way["remote"]["handoff"] == "ok"
        with sqlite3.connect(receiver_env["AGENT_BUS_DB"]) as conn:
            row = conn.execute(
                "SELECT expects_response,response_deadline FROM messages WHERE thread_id='one-way'"
            ).fetchone()
        assert row == (0, None)

        waiting_ask = subprocess.Popen(
            [sys.executable, "-m", "buslib.cli", "ask", "--from", "alice",
             "--to", "bob@receiver", "--thread-id", "round-trip", "--text", "question",
             "--wait", "--timeout", "8"],
            cwd=ROOT, env=sender_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        deadline = time.monotonic() + 5
        local_id = None
        while local_id is None:
            with sqlite3.connect(receiver_env["AGENT_BUS_DB"]) as conn:
                row = conn.execute(
                    "SELECT message_id FROM messages WHERE thread_id='round-trip' AND message_type='ask'"
                ).fetchone()
            local_id = row[0] if row else None
            if local_id is None:
                assert waiting_ask.poll() is None and time.monotonic() < deadline
                time.sleep(0.05)
        response = cli(receiver_env, "answer", "--thread-id", "round-trip", "--from", "bob",
                       "--answer-to", local_id, "--text", "answer")
        assert response["remote"]["handoff"] == "ok"
        stdout, stderr = waiting_ask.communicate(timeout=10)
        assert waiting_ask.returncode == 0, stderr
        answer = json.loads(stdout)
        assert answer["answer"]["from_agent"] == "bob@receiver"
        assert answer["answer"]["to_agent"] == "alice"
        assert answer["answer"]["correlation_id"] == answer["message_id"]
    finally:
        if waiting_ask is not None and waiting_ask.poll() is None:
            waiting_ask.terminate()
            waiting_ask.communicate(timeout=5)
        for daemon in daemons:
            daemon.terminate()
            daemon.wait(timeout=5)
