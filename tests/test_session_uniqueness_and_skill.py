from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SID_1 = "79d4d886-f9fa-4d2f-9d22-e57e692818a0"
SID_2 = "6f560de9-815c-462c-bef4-45bc07bc511b"


def _cli(
    *argv: str,
    bus_home: Path | None = None,
    home: Path | None = None,
    extra_env: dict[str, str | None] | None = None,
    timeout: float = 20,
) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO)
    if bus_home is not None:
        env["AGENT_BUS_HOME"] = str(bus_home)
    if home is not None:
        env["HOME"] = str(home)
    for key in (
        "AGENT_BUS_SKILL_DIR",
        "CODEX_HOME",
        "AGENT_BUS_GROK_SOCKET",
        "GROK_AGENT_HOST_SOCKET",
        "AGENT_BUS_AGENT",
        "AGENT_BUS_SESSION",
        "AGENT_BUS_ADAPTER",
        "AGENT_BUS_CWD",
        "AGENT_BUS_TOKEN_DIR",
        "AGENT_BUS_TOKEN_FILE",
    ):
        env.pop(key, None)
    if extra_env:
        for k, v in extra_env.items():
            if v is None:
                env.pop(k, None)
            else:
                env[k] = v
    return subprocess.run(
        [sys.executable, "-m", "buslib.cli", *argv],
        cwd=REPO,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def test_register_and_heartbeat_reject_duplicate_session_id(tmp_path):
    bus_home = tmp_path / "bus"
    r1 = _cli("register", "--agent-id", "grok-a", "--agent-type", "grok", "--session-id", SID_1, bus_home=bus_home)
    assert r1.returncode == 0, r1.stderr

    # Same UUID in uppercase must still collide and not create a token file for grok-b.
    r2 = _cli(
        "register", "--agent-id", "grok-b", "--agent-type", "grok", "--session-id", SID_1.upper(),
        bus_home=bus_home,
    )
    assert r2.returncode != 0
    assert "already bound to agent 'grok-a'" in r2.stderr
    assert not (bus_home / "tokens" / "grok-b.token").exists()

    # Distinct session succeeds.
    r3 = _cli("register", "--agent-id", "grok-b", "--agent-type", "grok", "--session-id", SID_2, bus_home=bus_home)
    assert r3.returncode == 0, r3.stderr

    # Heartbeat attempting to rebind grok-b onto grok-a's session fails.
    hb = _cli("heartbeat", "--agent-id", "grok-b", "--session-id", SID_1, bus_home=bus_home)
    assert hb.returncode != 0
    assert "already bound to agent 'grok-a'" in hb.stderr

    # Command agents are not session-scoped and may still share dummy session IDs.
    c1 = _cli("register", "--agent-id", "cmd-a", "--agent-type", "command", "--session-id", "shared", bus_home=bus_home)
    c2 = _cli("register", "--agent-id", "cmd-b", "--agent-type", "command", "--session-id", "shared", bus_home=bus_home)
    assert c1.returncode == 0 and c2.returncode == 0


def test_up_rejects_duplicate_session_and_down_releases_for_handoff(tmp_path):
    bus_home = tmp_path / "bus"
    fake_sock = tmp_path / "missing.sock"
    try:
        up_a = _cli(
            "up", "--agent-id", "grok-a", "--adapter", "grok", "--session-id", SID_1,
            "--grok-socket", str(fake_sock), "--cwd", str(tmp_path),
            "--poll", "0.2", "--heartbeat", "1", "--sweep", "60", "--outbox-flush", "0",
            bus_home=bus_home,
        )
        assert up_a.returncode == 0, up_a.stderr
        pid_a = json.loads(up_a.stdout)["notifier"]["pid"]

        # Second agent attempting to bind the same session fails fast.
        up_b_conflict = _cli(
            "up", "--agent-id", "grok-b", "--adapter", "grok", "--session-id", SID_1,
            "--grok-socket", str(fake_sock), "--cwd", str(tmp_path),
            "--poll", "0.2", "--heartbeat", "1", "--sweep", "60", "--outbox-flush", "0",
            bus_home=bus_home,
        )
        assert up_b_conflict.returncode != 0
        assert "already bound to agent 'grok-a'" in up_b_conflict.stderr

        # Start grok-b cleanly on SID_2, then verify `up --force` toward SID_1
        # rejects the conflict WITHOUT killing grok-b's existing notifier.
        up_b = _cli(
            "up", "--agent-id", "grok-b", "--adapter", "grok", "--session-id", SID_2,
            "--grok-socket", str(fake_sock), "--cwd", str(tmp_path),
            "--poll", "0.2", "--heartbeat", "1", "--sweep", "60", "--outbox-flush", "0",
            bus_home=bus_home,
        )
        assert up_b.returncode == 0, up_b.stderr
        pid_b = json.loads(up_b.stdout)["notifier"]["pid"]

        up_b_force = _cli(
            "up", "--agent-id", "grok-b", "--adapter", "grok", "--session-id", SID_1,
            "--grok-socket", str(fake_sock), "--cwd", str(tmp_path), "--force",
            "--poll", "0.2", "--heartbeat", "1", "--sweep", "60", "--outbox-flush", "0",
            bus_home=bus_home,
        )
        assert up_b_force.returncode != 0
        assert "already bound to agent 'grok-a'" in up_b_force.stderr
        os.kill(pid_a, 0)
        os.kill(pid_b, 0)

        # Stopping grok-a marks it stopped and releases SID_1 for handoff.
        down_a = _cli("down", "--agent-id", "grok-a", bus_home=bus_home)
        assert down_a.returncode == 0, down_a.stderr

        up_c = _cli(
            "up", "--agent-id", "grok-c", "--adapter", "grok", "--session-id", SID_1,
            "--grok-socket", str(fake_sock), "--cwd", str(tmp_path),
            "--poll", "0.2", "--heartbeat", "1", "--sweep", "60", "--outbox-flush", "0",
            bus_home=bus_home,
        )
        assert up_c.returncode == 0, up_c.stderr

        # Now grok-a attempting to restart without --session-id (falling back to old SID_1)
        # is rejected because grok-c owns SID_1.
        restart_a = _cli(
            "up", "--agent-id", "grok-a", "--adapter", "grok",
            "--grok-socket", str(fake_sock), "--cwd", str(tmp_path),
            bus_home=bus_home,
        )
        assert restart_a.returncode != 0
        assert "already bound to agent 'grok-c'" in restart_a.stderr
    finally:
        for aid in ("grok-a", "grok-b", "grok-c"):
            _cli("down", "--agent-id", aid, "--force", bus_home=bus_home)


def test_legacy_db_with_duplicate_sessions_opens_cleanly(tmp_path):
    bus_home = tmp_path / "bus"
    init = _cli("init", bus_home=bus_home)
    assert init.returncode == 0, init.stderr

    db = bus_home / "bus.db"
    conn = sqlite3.connect(str(db))
    conn.execute("DROP INDEX IF EXISTS idx_agents_active_session_id")
    now_ts = time.time()
    for aid in ("legacy-1", "legacy-2"):
        conn.execute(
            """
            INSERT INTO agents (agent_id,agent_type,capabilities,schema_version,token_hash,
                current_session_id,endpoint,machine_id,status,metadata,created_at,updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (aid, "grok", "[]", 1, "hash-" + aid, SID_1, SID_1, "host", "active", "{}", now_ts, now_ts),
        )
    conn.commit()
    conn.close()

    # Opening a legacy DB with pre-existing duplicates must not crash.
    agents = _cli("agents", bus_home=bus_home)
    assert agents.returncode == 0, agents.stderr

    # New registrations against that duplicated session are still rejected.
    r3 = _cli("register", "--agent-id", "legacy-3", "--agent-type", "grok", "--session-id", SID_1, bus_home=bus_home)
    assert r3.returncode != 0
    assert "already bound" in r3.stderr


def test_skill_harness_selection_autodetect_and_managed_dir_guard(tmp_path):
    home = tmp_path / "home"
    home.mkdir()

    # Empty HOME preserves ~/.claude/skills default.
    p = _cli("skill", "path", home=home)
    assert p.returncode == 0, p.stderr
    assert json.loads(p.stdout)["skills_root"] == str(home / ".claude" / "skills")

    # Presence of ~/.grok without ~/.claude auto-detects ~/.cursor/skills.
    (home / ".grok").mkdir()
    p = _cli("skill", "path", home=home)
    assert p.returncode == 0, p.stderr
    assert json.loads(p.stdout)["skills_root"] == str(home / ".cursor" / "skills")

    # Explicit --harness overrides auto-detection and AGENT_BUS_SKILL_DIR.
    p_claude = _cli("skill", "path", "--harness", "claude", home=home, extra_env={"AGENT_BUS_SKILL_DIR": str(tmp_path / "env")})
    assert p_claude.returncode == 0 and json.loads(p_claude.stdout)["skills_root"] == str(home / ".claude" / "skills")

    p_grok = _cli("skill", "path", "--harness", "grok", home=home)
    assert p_grok.returncode == 0 and json.loads(p_grok.stdout)["skills_root"] == str(home / ".cursor" / "skills")

    codex_home = tmp_path / "my-codex"
    p_codex = _cli("skill", "path", "--harness", "codex", home=home, extra_env={"CODEX_HOME": str(codex_home)})
    assert p_codex.returncode == 0 and json.loads(p_codex.stdout)["skills_root"] == str(codex_home / "skills")

    # --dir and --harness cannot be combined.
    bad = _cli("skill", "install", "--dir", str(tmp_path / "x"), "--harness", "grok", home=home)
    assert bad.returncode != 0 and "cannot be combined" in bad.stderr

    # Managed ~/.cursor/skills-cursor is refused unless --force is passed.
    managed = home / ".cursor" / "skills-cursor"
    refused = _cli("skill", "install", "--dir", str(managed), home=home)
    assert refused.returncode != 0 and "managed by Cursor/Grok Build" in refused.stderr

    # Installing with --harness grok writes SKILL.md + executable launcher into ~/.cursor/skills/agent-bus.
    inst = _cli("skill", "install", "--harness", "grok", home=home)
    assert inst.returncode == 0, inst.stderr
    info = json.loads(inst.stdout)
    assert info["path"] == str(home / ".cursor" / "skills" / "agent-bus" / "SKILL.md")
    launcher = Path(info["launcher"])
    assert launcher.is_file() and os.access(launcher, os.X_OK)
    ver = subprocess.run([str(launcher), "--version"], capture_output=True, text=True, timeout=20)
    assert ver.returncode == 0 and ver.stdout.startswith("agent-bus ")


def test_up_preserves_registered_agent_type_and_rejects_mismatched_adapter(tmp_path):
    bus_home = tmp_path / "bus"
    fake_sock = tmp_path / "missing.sock"
    try:
        reg = _cli("register", "--agent-id", "grok-x", "--agent-type", "grok", "--session-id", SID_1, bus_home=bus_home)
        assert reg.returncode == 0, reg.stderr

        # Omitting --adapter / --agent-type must reuse the registered grok type,
        # never silently fall back to opencode or overwrite agents.agent_type.
        up_default = _cli(
            "up", "--agent-id", "grok-x", "--grok-socket", str(fake_sock), "--cwd", str(tmp_path),
            "--poll", "0.2", "--heartbeat", "1", "--sweep", "60", "--outbox-flush", "0",
            bus_home=bus_home,
        )
        assert up_default.returncode == 0, up_default.stderr
        payload = json.loads(up_default.stdout)
        assert payload["notifier"]["adapter"] == "grok"

        agents = {a["agent_id"]: a for a in json.loads(_cli("agents", bus_home=bus_home).stdout)["agents"]}
        assert agents["grok-x"]["agent_type"] == "grok"

        _cli("down", "--agent-id", "grok-x", bus_home=bus_home)

        # Passing a conflicting --adapter without explicit --agent-type must fail fast.
        bad_switch = _cli(
            "up", "--agent-id", "grok-x", "--adapter", "opencode", "--session-id", "ses_123",
            bus_home=bus_home,
        )
        assert bad_switch.returncode != 0
        assert "already registered with agent_type='grok'" in bad_switch.stderr
        agents = {a["agent_id"]: a for a in json.loads(_cli("agents", bus_home=bus_home).stdout)["agents"]}
        assert agents["grok-x"]["agent_type"] == "grok"

        # Custom agent_type (cursor) without --adapter fails loudly rather than becoming opencode;
        # restarting with --adapter command preserves agent_type='cursor'.
        reg_cur = _cli("register", "--agent-id", "cur-x", "--agent-type", "cursor", bus_home=bus_home)
        assert reg_cur.returncode == 0, reg_cur.stderr
        no_adapter = _cli("up", "--agent-id", "cur-x", bus_home=bus_home)
        assert no_adapter.returncode != 0
        assert "registered with agent_type='cursor'" in no_adapter.stderr

        up_cur = _cli(
            "up", "--agent-id", "cur-x", "--adapter", "command", "--notify-cmd", "true",
            "--poll", "0.2", "--heartbeat", "1", "--sweep", "60", "--outbox-flush", "0",
            bus_home=bus_home,
        )
        assert up_cur.returncode == 0, up_cur.stderr
        agents = {a["agent_id"]: a for a in json.loads(_cli("agents", bus_home=bus_home).stdout)["agents"]}
        assert agents["cur-x"]["agent_type"] == "cursor"

        # Switching a cursor agent to grok requires explicit --agent-type grok.
        _cli("down", "--agent-id", "cur-x", bus_home=bus_home)
        bad_migrate = _cli(
            "up", "--agent-id", "cur-x", "--adapter", "grok", "--session-id", SID_2,
            "--grok-socket", str(fake_sock), "--cwd", str(tmp_path),
            bus_home=bus_home,
        )
        assert bad_migrate.returncode != 0
        assert "already registered with agent_type='cursor'" in bad_migrate.stderr

        ok_migrate = _cli(
            "up", "--agent-id", "cur-x", "--adapter", "grok", "--agent-type", "grok",
            "--session-id", SID_2, "--grok-socket", str(fake_sock), "--cwd", str(tmp_path),
            "--poll", "0.2", "--heartbeat", "1", "--sweep", "60", "--outbox-flush", "0",
            bus_home=bus_home,
        )
        assert ok_migrate.returncode == 0, ok_migrate.stderr
        agents = {a["agent_id"]: a for a in json.loads(_cli("agents", bus_home=bus_home).stdout)["agents"]}
        assert agents["cur-x"]["agent_type"] == "grok"

        # Brand-new non-adapter --agent-type without --adapter must also fail loudly.
        bad_new = _cli("up", "--agent-id", "cur-new", "--agent-type", "cursor", bus_home=bus_home)
        assert bad_new.returncode != 0
        assert "does not name a built-in adapter" in bad_new.stderr
    finally:
        for aid in ("grok-x", "cur-x", "cur-new"):
            _cli("down", "--agent-id", aid, "--force", bus_home=bus_home)


def test_remote_handoff_marks_local_mirror_acked_and_avoids_false_dlq_expiry(tmp_path):
    class _PeerHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            body = json.dumps({"ok": True, "receipt_id": "remote-rcpt-1"}).encode()
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    srv = HTTPServer(("127.0.0.1", 0), _PeerHandler)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    bus_home = tmp_path / "bus"
    try:
        assert _cli("register", "--agent-id", "alice", "--agent-type", "command", bus_home=bus_home).returncode == 0
        assert _cli(
            "peer", "add", "--agent-id", "alice", "--peer", "remote-ok",
            "--base-url", f"http://127.0.0.1:{srv.server_address[1]}", "--token", "secret",
            bus_home=bus_home,
        ).returncode == 0
        assert _cli(
            "peer", "add", "--agent-id", "alice", "--peer", "remote-dead",
            "--base-url", "http://127.0.0.1:1", "--token", "secret",
            bus_home=bus_home,
        ).returncode == 0

        # Immediate handoff with --ttl 0 must mark local mirror acked so sweep does NOT file it in DLQ.
        sent = _cli(
            "send", "--from", "alice", "--to", "bob@remote-ok", "--text", "hello remote", "--ttl", "0",
            bus_home=bus_home,
        )
        assert sent.returncode == 0, sent.stderr
        sent_data = json.loads(sent.stdout)
        assert sent_data["remote"]["handoff"] == "ok"
        mid_ok = sent_data["message_id"]

        # Legacy queued row whose outbox is already sent must also be skipped by sweep_expired.
        conn = sqlite3.connect(str(bus_home / "bus.db"))
        row_ok = conn.execute("SELECT status, delivered_at, acked_at FROM messages WHERE message_id=?", (mid_ok,)).fetchone()
        assert row_ok[0] == "acked" and row_ok[1] is not None and row_ok[2] is not None, row_ok
        conn.execute("UPDATE messages SET status='queued', acked_at=NULL WHERE message_id=?", (mid_ok,))
        conn.commit()
        conn.close()

        sw1 = json.loads(_cli("sweep", bus_home=bus_home).stdout)
        assert sw1["expired"] == 0, sw1
        dlq1 = json.loads(_cli("dlq", "list", "--agent-id", "alice", bus_home=bus_home).stdout)
        assert dlq1["count"] == 0, dlq1

        # A genuinely failed handoff with expired TTL still expires into DLQ.
        failed = _cli(
            "send", "--from", "alice", "--to", "bob@remote-dead", "--text", "unreachable", "--ttl", "0",
            bus_home=bus_home,
        )
        assert failed.returncode == 0, failed.stderr
        mid_fail = json.loads(failed.stdout)["message_id"]
        sw2 = json.loads(_cli("sweep", bus_home=bus_home).stdout)
        assert sw2["expired"] == 1, sw2
        dlq2 = json.loads(_cli("dlq", "list", "--agent-id", "alice", bus_home=bus_home).stdout)
        assert [m["message_id"] for m in dlq2["messages"]] == [mid_fail]
    finally:
        srv.shutdown()
        srv.server_close()

