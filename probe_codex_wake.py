#!/usr/bin/env python3
"""Exercise Codex wakes through the notifier and a stubbed App Server."""

from __future__ import annotations

import argparse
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
from pathlib import Path
from unittest.mock import patch

from websockets.sync.server import unix_serve

from buslib.adapters.base import AdapterError, DeliveryUnknownError, TransientAdapterError
from buslib.adapters.codex import CodexAdapter
from buslib.adapters.wake import WAKE_LAUNCHER_MARKER, WakeBusCommand, format_wake_prompt
from buslib.codex_desktop import cmd_codex_desktop

HERE = Path(__file__).resolve().parent
THREAD = "d943d26f-c0ac-40a7-af9a-75b59338a3c7"
REMOTE = "unix:///tmp/codex-probe.sock"
PRIVATE_TEXT = "private payload with shell syntax: $(must-not-run)"


class Server:
    def __init__(self, steps):
        self.requests = []
        self.replies = iter([("initialize", {"result": {}}), *steps])

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def send(self, line):
        self.requests.append(json.loads(line))

    def recv(self, *, timeout):
        assert timeout > 0
        method, reply = next(self.replies)
        request = self.requests[-1]
        assert request["method"] == method, self.requests
        if reply is None:
            raise ConnectionResetError("response lost")
        return json.dumps({"id": request["id"], **reply})


def thread_state(status):
    return {"thread": {"id": THREAD, "status": {"type": status}}}


def probe_delivery() -> None:
    active = {"id": "turn-active", "status": "inProgress"}
    read_active = ("thread/read", {"result": thread_state("active")})
    read_idle = ("thread/read", {"result": thread_state("idle")})
    read_unloaded = ("thread/read", {"result": thread_state("notLoaded")})
    active_history = ("thread/turns/list", {"result": {"data": [active]}})
    start = ("turn/start", {"result": {"turn": {"id": "turn-started"}}})
    steer = ("turn/steer", {"result": {"turnId": active["id"]}})
    no_active = {"error": {"code": -32600, "message": "no active turn to steer"}}
    changed = {"error": {"code": -32600, "message": "expected active turn id `turn-active` but found `new`"}}
    review = {"error": {
        "code": -32600, "message": "cannot steer a review turn",
        "data": {"codexErrorInfo": {"activeTurnNotSteerable": {"turnKind": "review"}}},
    }}
    missing_thread = {"error": {"code": -32602, "message": f"thread not found: {THREAD}"}}
    start_error = {"error": {"code": -32603, "message": "turn admission failed"}}
    message = {"to_agent": "receiver", "message_id": "probe-steer", "payload": PRIVATE_TEXT}
    cases = [
        ([read_active, active_history, steer], None),
        ([read_idle, start], None),
        ([read_unloaded, ("thread/resume", {"result": thread_state("idle")}), start], None),
        ([read_unloaded, ("thread/resume", {"error": {
            "code": -32600, "message": f"thread {THREAD} already has an active writer",
        }})], TransientAdapterError),
        ([read_unloaded, ("thread/resume", {"result": thread_state("active")}), active_history, steer], None),
        ([read_active, ("thread/turns/list", {"result": {"data": []}})], TransientAdapterError),
        ([("thread/read", missing_thread)], AdapterError),
        ([read_active, active_history, ("turn/steer", no_active)], TransientAdapterError),
        ([read_active, active_history, ("turn/steer", changed)], TransientAdapterError),
        ([read_active, active_history, ("turn/steer", review)], TransientAdapterError),
        ([read_active, active_history, ("turn/steer", None)], DeliveryUnknownError),
        ([read_idle, ("turn/start", None)], DeliveryUnknownError),
        ([read_idle, ("turn/start", start_error)], DeliveryUnknownError),
    ]
    with tempfile.TemporaryDirectory(prefix="bus-codex-unit-") as unit_dir:
        with patch.dict(os.environ, {"AGENT_BUS_RUN_DIR": unit_dir}, clear=False):
            adapter = CodexAdapter(THREAD, str(HERE), REMOTE)
            client_message_ids = set()
            for steps, failure in cases:
                server = Server(steps)
                with patch("buslib.adapters.codex_rpc._connect", return_value=server):
                    try:
                        adapter.inject(message)
                    except AdapterError as exc:
                        assert type(exc) is failure, exc
                    else:
                        assert failure is None
                assert [request["method"] for request in server.requests] == [
                    "initialize", "initialized", *(method for method, _ in steps),
                ]
                request = server.requests[-1]
                if request["method"] in ("turn/start", "turn/steer"):
                    params = request["params"]
                    assert params["threadId"] == THREAD and params["clientUserMessageId"]
                    client_message_ids.add(params["clientUserMessageId"])
                    assert params.get("expectedTurnId") == (active["id"] if request["method"] == "turn/steer" else None)
                    prompt = params["input"][0]["text"]
                    assert message["message_id"] in prompt and PRIVATE_TEXT not in prompt, prompt
            assert len(client_message_ids) == 1, client_message_ids


def probe_wake_launcher_unit(root: Path) -> None:
    root = root.resolve()
    bus_home = root / "launcher home"
    bus_home.mkdir()
    clean_base = {
        key: value for key, value in os.environ.items()
        if not key.startswith("AGENT_BUS_")
    }
    clean_base["AGENT_BUS_HOME"] = str(bus_home)
    clean_base["PYTHONPATH"] = str(HERE)

    with patch.dict(os.environ, clean_base, clear=True):
        wake_a = WakeBusCommand()
        cmd = wake_a.command()
        launcher_a = Path(cmd[0])
        assert launcher_a == wake_a.launcher_path(), cmd
        assert launcher_a.parent == bus_home / "run", cmd
        assert launcher_a.name.startswith("bus-") and len(launcher_a.name) == 12, cmd
        assert (launcher_a.stat().st_mode & 0o777) == 0o700
        assert WAKE_LAUNCHER_MARKER in launcher_a.read_text()

        # Generated launcher remains runnable even when inherited AGENT_BUS_* vars are hostile.
        hostile = {
            "PATH": os.environ.get("PATH", ""),
            "AGENT_BUS_HOME": "/nonexistent/home",
            "AGENT_BUS_DB": "/nonexistent/db.sqlite",
            "AGENT_BUS_TOKEN_DIR": "/nonexistent/tokens",
            "AGENT_BUS_TOKEN_FILE": "/nonexistent/tok",
        }
        ver = subprocess.run([str(launcher_a), "--version"], env=hostile, cwd="/tmp", capture_output=True, text=True, timeout=5, check=True)
        assert ver.stdout.strip().startswith("agent-bus "), ver.stdout

        # Different Python interpreters keep distinct launchers cleanly across alternating calls.
        other_py = root / "other-python"
        other_py.write_text(f"#!/bin/sh\nexec {shlex.quote(sys.executable)} \"$@\"\n")
        other_py.chmod(0o700)
        wake_b = WakeBusCommand(executable=str(other_py))
        cmd_b1 = wake_b.command()
        launcher_b = Path(cmd_b1[0])
        assert launcher_b != launcher_a and launcher_b.name.startswith("bus-") and len(launcher_b.name) == 12
        assert wake_a.command() == [str(launcher_a)] and wake_b.command() == [str(launcher_b)]
        assert str(sys.executable) in launcher_a.read_text() and str(other_py) in launcher_b.read_text()
        ver_a = subprocess.run([str(launcher_a), "--version"], env=hostile, cwd="/tmp", capture_output=True, text=True, timeout=5, check=True)
        ver_b = subprocess.run([str(launcher_b), "--version"], env=hostile, cwd="/tmp", capture_output=True, text=True, timeout=5, check=True)
        assert ver_a.stdout.strip().startswith("agent-bus ") and ver_b.stdout.strip().startswith("agent-bus ")

        # Different entrypoints also get distinct launchers without overwriting prior pointers.
        alt_cli = root / "bus-alt.py"
        alt_cli.write_text(
            f"import sys\nsys.path.insert(0, {str(HERE)!r})\nfrom buslib.cli import main\nraise SystemExit(main())\n"
        )
        wake_alt = WakeBusCommand(entrypoint=[str(alt_cli)])
        launcher_alt = Path(wake_alt.command()[0])
        assert launcher_alt not in {launcher_a, launcher_b}
        assert wake_a.command() == [str(launcher_a)] and wake_alt.command() == [str(launcher_alt)]
        ver_alt = subprocess.run([str(launcher_alt), "--version"], env=hostile, cwd="/tmp", capture_output=True, text=True, timeout=5, check=True)
        assert ver_alt.stdout.strip().startswith("agent-bus ") and launcher_a.is_file()

        wake_mod = WakeBusCommand(entrypoint=["-m", "buslib.cli"])
        launcher_mod = Path(wake_mod.command()[0])
        assert launcher_mod not in {launcher_a, launcher_b, launcher_alt}
        ver_mod = subprocess.run(
            [str(launcher_mod), "--version"],
            env={**hostile, "PYTHONPATH": str(HERE)},
            cwd="/tmp",
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        )
        assert ver_mod.stdout.strip().startswith("agent-bus ")

        # Existing file with matching marker but differing content is neither reused nor overwritten.
        tampered_b = launcher_b.read_text().replace(shlex.quote(str(other_py)), "/nonexistent/python", 1)
        launcher_b.write_text(tampered_b)
        assert wake_b.command()[0] == "env"
        assert "/nonexistent/python" in launcher_b.read_text()

        # Deleting the launcher recreates it identically on next wake.
        launcher_a.unlink()
        assert WakeBusCommand().command() == [str(launcher_a)]
        assert launcher_a.is_file() and str(sys.executable) in launcher_a.read_text()

        # Compact 3-line prompt checks without repeating launcher prefix.
        digest_prompt = format_wake_prompt(
            cmd,
            {
                "to_agent": "receiver",
                "from_agent": "team-room",
                "thread_id": "team-room",
                "_group_id": "team-room",
                "message_id": "group-digest-team-room-5-receiver",
                "message_type": "system",
                "payload": PRIVATE_TEXT,
            },
        )
        assert "message show" not in digest_prompt, digest_prompt
        assert "group-digest-team-room-5-receiver" in digest_prompt, digest_prompt
        assert "line-2 command prefix" in digest_prompt and "group read" in digest_prompt, digest_prompt
        assert PRIVATE_TEXT not in digest_prompt, digest_prompt
        assert digest_prompt.count(str(launcher_a)) == 1, digest_prompt
        assert len(digest_prompt.splitlines()) == 3, digest_prompt
        assert shlex.split(digest_prompt.splitlines()[1]) == [
            str(launcher_a), "group", "messages", "--group-id", "team-room", "--agent-id", "receiver",
        ]

        ask_prompt = format_wake_prompt(
            cmd,
            {
                "to_agent": "receiver",
                "from_agent": "sender",
                "thread_id": "thr-1",
                "message_id": "m-ask-1",
                "message_type": "ask",
                "payload": PRIVATE_TEXT,
            },
        )
        assert ask_prompt.splitlines()[0] == "[bus] sender -> receiver (ask)", ask_prompt
        assert PRIVATE_TEXT not in ask_prompt and ask_prompt.count(str(launcher_a)) == 1, ask_prompt
        assert "line-2 command prefix" in ask_prompt and "answer --thread-id <thread_id> --answer-to m-ask-1" in ask_prompt, ask_prompt
        assert "reply-m-ask-1" in ask_prompt, ask_prompt
        assert shlex.split(ask_prompt.splitlines()[1]) == [
            str(launcher_a), "message", "show", "--agent-id", "receiver", "--message-id", "m-ask-1",
        ]

        text_prompt = format_wake_prompt(
            cmd,
            {
                "to_agent": "receiver",
                "from_agent": "sender@peer",
                "thread_id": "thr-1",
                "message_id": "m-text-1",
                "message_type": "text",
                "payload": PRIVATE_TEXT,
            },
        )
        assert text_prompt.splitlines()[0] == "[bus] sender@peer -> receiver", text_prompt
        assert PRIVATE_TEXT not in text_prompt and text_prompt.count(str(launcher_a)) == 1, text_prompt
        assert "line-2 command prefix" in text_prompt and "send" in text_prompt and "reply-m-text-1" in text_prompt, text_prompt

        ans_prompt = format_wake_prompt(
            cmd,
            {
                "to_agent": "receiver",
                "from_agent": "sender",
                "thread_id": "thr-1",
                "message_id": "m-ans-1",
                "message_type": "answer",
                "payload": PRIVATE_TEXT,
            },
        )
        assert ans_prompt.splitlines()[0] == "[bus] sender -> receiver (answer)", ans_prompt
        assert len(ans_prompt.splitlines()) == 3, ans_prompt

        anon_prompt = format_wake_prompt(
            cmd,
            {
                "to_agent": "receiver",
                "from_agent": "",
                "thread_id": "thr-1",
                "message_id": "m-anon-1",
                "message_type": "text",
                "payload": PRIVATE_TEXT,
            },
        )
        assert anon_prompt.splitlines()[0] == "[bus] msg -> receiver", anon_prompt

        sys_prompt = format_wake_prompt(
            cmd,
            {
                "to_agent": "receiver",
                "from_agent": "system",
                "thread_id": "thr-1",
                "message_id": "m-sys-1",
                "message_type": "system",
                "payload": PRIVATE_TEXT,
            },
        )
        assert sys_prompt.splitlines()[0] == "[bus] system -> receiver", sys_prompt
        assert PRIVATE_TEXT not in sys_prompt and sys_prompt.count(str(launcher_a)) == 1, sys_prompt
        assert "--to system" not in sys_prompt, sys_prompt

    # Custom overrides get distinct bus-<8hex> without clobbering default interpreter launcher.
    custom_env = {
        **clean_base,
        "AGENT_BUS_DB": str(root / "alt.db"),
        "AGENT_BUS_TOKEN_DIR": str(root / "alt-tokens"),
        "AGENT_BUS_TOKEN_FILE": str(root / "alt.tok"),
    }
    with patch.dict(os.environ, custom_env, clear=True):
        cmd_custom = WakeBusCommand().command()
        custom_path = Path(cmd_custom[0])
        assert custom_path.parent == bus_home / "run", cmd_custom
        assert custom_path.name.startswith("bus-") and len(custom_path.name) == 12, cmd_custom
        assert custom_path != launcher_a and launcher_a.is_file()

    # Inline fallback when disabled: omits default --db / token-dir while unsetting stale vars.
    with patch.dict(os.environ, {**clean_base, "AGENT_BUS_WAKE_LAUNCHER": "0"}, clear=True):
        inline_cmd = WakeBusCommand().command()
        assert inline_cmd[0] == "env" and "--db" not in inline_cmd, inline_cmd
        assert "-u" in inline_cmd and "AGENT_BUS_TOKEN_DIR" in inline_cmd, inline_cmd

    # Security fallbacks: symlink target, foreign launcher file, writable run_dir, symlinked run_dir.
    sym_home = root / "sym-home"
    (sym_home / "run").mkdir(parents=True, mode=0o700)
    sym_target = root / "outside.txt"
    sym_target.write_text("keepme")
    with patch.dict(os.environ, {**clean_base, "AGENT_BUS_HOME": str(sym_home)}, clear=True):
        os.symlink(sym_target, WakeBusCommand().launcher_path())
        assert WakeBusCommand().command()[0] == "env"
        assert sym_target.read_text() == "keepme"

    foreign_home = root / "foreign-home"
    (foreign_home / "run").mkdir(parents=True, mode=0o700)
    with patch.dict(os.environ, {**clean_base, "AGENT_BUS_HOME": str(foreign_home)}, clear=True):
        foreign_path = WakeBusCommand().launcher_path()
        foreign_path.write_text("#!/bin/sh\necho foreign\n")
        assert WakeBusCommand().command()[0] == "env"
        assert "echo foreign" in foreign_path.read_text()

    writable_home = root / "writable-home"
    (writable_home / "run").mkdir(parents=True)
    (writable_home / "run").chmod(0o777)
    with patch.dict(os.environ, {**clean_base, "AGENT_BUS_HOME": str(writable_home)}, clear=True):
        assert WakeBusCommand().command()[0] == "env"
        assert list((writable_home / "run").iterdir()) == []

    link_home = root / "link-home"
    link_home.mkdir()
    real_run = root / "real-run"
    real_run.mkdir(mode=0o700)
    os.symlink(real_run, link_home / "run")
    with patch.dict(os.environ, {**clean_base, "AGENT_BUS_HOME": str(link_home)}, clear=True):
        assert WakeBusCommand().command()[0] == "env"
        assert list(real_run.iterdir()) == []

    link_run = root / "link-run"
    real_run2 = root / "real-run-2"
    real_run2.mkdir(mode=0o700)
    os.symlink(real_run2, link_run)
    with patch.dict(os.environ, {**clean_base, "AGENT_BUS_RUN_DIR": str(link_run)}, clear=True):
        assert WakeBusCommand().command()[0] == "env"
        assert list(real_run2.iterdir()) == []

    # CRLF bytes must NOT match desired LF bytes and must fall back to working inline cmd.
    crlf_home = root / "crlf-home"
    (crlf_home / "run").mkdir(parents=True, mode=0o700)
    with patch.dict(os.environ, {**clean_base, "AGENT_BUS_HOME": str(crlf_home)}, clear=True):
        wake_crlf = WakeBusCommand()
        crlf_path = wake_crlf.launcher_path()
        crlf_bytes = wake_crlf.launcher_text().encode("utf-8").replace(b"\n", b"\r\n")
        crlf_path.write_bytes(crlf_bytes)
        crlf_path.chmod(0o700)
        fallback_cmd = wake_crlf.command()
        assert fallback_cmd[0] == "env", fallback_cmd
        assert crlf_path.read_bytes() == crlf_bytes
        crlf_ver = subprocess.run(
            [*fallback_cmd, "--version"], env=hostile, cwd="/tmp",
            capture_output=True, text=True, timeout=5, check=True,
        )
        assert crlf_ver.stdout.strip().startswith("agent-bus "), crlf_ver.stdout

    # Concurrent target creation between lstat() and publish must never clobber target.
    real_link = os.link
    race_home = root / "race-home"
    with patch.dict(os.environ, {**clean_base, "AGENT_BUS_HOME": str(race_home)}, clear=True):
        wake_race = WakeBusCommand()
        target_race = wake_race.launcher_path()

        def create_different_before_link(src, dst):
            Path(dst).write_bytes(b"concurrent-foreign\n")
            real_link(src, dst)

        with patch("buslib.adapters.wake.os.link", side_effect=create_different_before_link):
            assert wake_race.command()[0] == "env"
        assert target_race.read_bytes() == b"concurrent-foreign\n"
        assert list((race_home / "run").iterdir()) == [target_race]

    race_same_home = root / "race-same-home"
    with patch.dict(os.environ, {**clean_base, "AGENT_BUS_HOME": str(race_same_home)}, clear=True):
        wake_same = WakeBusCommand()
        target_same = wake_same.launcher_path()
        desired_same = wake_same.launcher_text().encode("utf-8")

        def create_identical_before_link(src, dst):
            Path(dst).write_bytes(desired_same)
            Path(dst).chmod(0o700)
            real_link(src, dst)

        with patch("buslib.adapters.wake.os.link", side_effect=create_identical_before_link):
            assert wake_same.command() == [str(target_same)]
        assert target_same.read_bytes() == desired_same
        assert list((race_same_home / "run").iterdir()) == [target_same]


def probe_desktop(root: Path) -> None:
    thread_read = ("thread/read", {"result": thread_state("notLoaded")})
    not_found = ("thread/read", {"error": {"code": -32602, "message": f"thread not found: {THREAD}"}})
    codex_home = root / "codex"
    socket_path = codex_home / "app-server-control/app-server-control.sock"
    check = ["/usr/bin/osascript", "-e", 'application id "com.openai.codex" is running']
    start = ["/opt/codex", "app-server", "daemon", "start"]
    launch = [
        "/usr/bin/open", "-b", "com.openai.codex",
        "--env", f"CODEX_APP_SERVER_WS_URL=ws+unix://localhost{socket_path}:/rpc",
        "--env", f"CODEX_HOME={codex_home}", "-u", f"codex://threads/{THREAD}",
    ]
    cases = [
        (["false", "", "false", ""], [check, start, check, launch], thread_read, None),
        (["true"], [check], thread_read, "is already running"),
        (["false", "", "true"], [check, start, check], thread_read, "is already running"),
        (["false", ""], [check, start], not_found, "Check the UUID and CODEX_HOME"),
    ]
    args = argparse.Namespace(session_id=None, cli=None, agent_viewer=None)
    env = {"CODEX_HOME": str(codex_home), "CODEX_THREAD_ID": THREAD}
    for results, commands, reply, error in cases:
        server = Server([reply])
        with (
            patch("buslib.codex_desktop.sys.platform", "darwin"),
            patch.dict(os.environ, env),
            patch("buslib.codex_desktop.shutil.which", return_value="/opt/codex"),
            patch("buslib.codex_desktop._run", side_effect=results) as run,
            patch("buslib.adapters.codex_rpc._connect", side_effect=[ConnectionRefusedError(), server]) as connect,
        ):
            try:
                assert cmd_codex_desktop(args) == 0
            except SystemExit as exc:
                assert error is not None and error in str(exc), exc
            else:
                assert error is None
        assert [call.args[0] for call in run.call_args_list] == commands
        if start in commands:
            assert connect.call_count == 2
            assert [request["method"] for request in server.requests] == ["initialize", "initialized", "thread/read"]
            assert server.requests[-1]["params"] == {"threadId": THREAD, "includeTurns": False}
        else:
            connect.assert_not_called()

    checkout = root / "agent viewer"
    module = checkout / "agent_viewer"
    module.mkdir(parents=True)
    (module / "codex_desktop.py").touch()
    args.agent_viewer = str(checkout)
    shared = codex_home / "agent-viewer" / "desktop.sock"
    server = Server([thread_read, ("thread/resume", {"result": thread_state("idle")})])
    with (
        patch("buslib.codex_desktop.sys.platform", "darwin"),
        patch.dict(os.environ, env),
        patch("buslib.codex_desktop._run") as run_cmd,
        patch("buslib.adapters.codex_rpc._connect", return_value=server) as connect,
    ):
        assert cmd_codex_desktop(args) == 0
    launch_viewer, open_thread = run_cmd.call_args_list
    assert launch_viewer.args[0] == [sys.executable, "-B", "-m", "agent_viewer", "codex-desktop"]
    assert launch_viewer.kwargs["cwd"] == checkout.resolve()
    assert launch_viewer.kwargs["env"]["CODEX_HOME"] == str(codex_home)
    connect.assert_called_once_with(f"unix://{shared}", str(shared.parent))
    assert [r["method"] for r in server.requests] == ["initialize", "initialized", "thread/read", "thread/resume"]
    assert server.requests[-1]["params"] == {"threadId": THREAD, "excludeTurns": True}
    assert open_thread.args[0] == ["/usr/bin/open", "-b", "com.openai.codex", "-u", f"codex://threads/{THREAD}"]


def probe_verified_desktop(root: Path) -> None:
    home = root / "codex home"
    remote = f"unix://{home}/agent-viewer/desktop.sock"
    with patch.dict(os.environ, {"CODEX_HOME": str(home)}):
        adapter = CodexAdapter(THREAD, str(root), "desktop")
        assert adapter.remote == remote
        for state in ("notLoaded", "idle", "active"):
            server = Server([("thread/read", {"result": thread_state(state)})])
            with patch("buslib.adapters.codex_rpc._connect", return_value=server) as connect:
                try:
                    result = adapter.probe()
                except AdapterError as exc:
                    assert state == "notLoaded" and "not loaded" in str(exc), exc
                else:
                    assert state != "notLoaded"
                    assert result == {"ok": True, "session_id": THREAD, "status": state}
            connect.assert_called_once_with(remote, str(root))
            assert [r["method"] for r in server.requests] == ["initialize", "initialized", "thread/read"]
            assert server.requests[-1]["params"] == {"threadId": THREAD, "includeTurns": False}


def run(root: Path) -> None:
    bus_home = root / "bus home"
    target_cwd = root / "target project"
    target_cwd.mkdir()
    relative_db = Path("custom bus db") / "messages.sqlite"
    codex_home = root / "codex"
    socket_path = codex_home / "agent-viewer" / "desktop.sock"
    socket_path.parent.mkdir(parents=True, exist_ok=True)
    remote = f"unix://{socket_path}"
    starts = []
    env = {
        **{key: value for key, value in os.environ.items() if not key.startswith("AGENT_BUS_")},
        "AGENT_BUS_HOME": str(bus_home),
        "CODEX_HOME": str(codex_home),
        "AGENT_BUS_DB": str(relative_db),
        "AGENT_BUS_TOKEN_DIR": "custom tokens",
        "PYTHONPATH": str(HERE),
    }
    cli = [sys.executable, str(HERE / "bus.py")]

    def run_cli(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        return subprocess.run([*cli, *args], env=env, cwd=root, capture_output=True, text=True, timeout=12, check=check)

    def idle_app_server(socket):
        responses = {
            "initialize": {},
            "thread/read": thread_state("idle"),
            "turn/start": {"turn": {"id": "fresh-turn"}},
        }
        for raw in socket:
            request = json.loads(raw)
            if "id" in request:
                method = request["method"]
                if method == "turn/start":
                    starts.append(request["params"])
                socket.send(json.dumps({"id": request["id"], "result": responses[method]}))

    bad = run_cli("up", "--agent-id", "receiver", "--adapter", "codex", "--session-id", "thread name", check=False)
    assert bad.returncode and "thread UUID" in bad.stderr, bad.stderr
    run_cli("register", "--agent-id", "sender", "--agent-type", "command")
    start = [
        "up", "--agent-id", "receiver", "--agent-type", "codex", "--session-id", THREAD,
        "--codex-remote", "desktop", "--cwd", target_cwd.name, "--poll", "0.05", "--outbox-flush", "0",
    ]
    try:
        result = json.loads(run_cli(*start).stdout)
        notifier_log = Path(result["notifier"]["log"])
        assert result["notifier"]["codex_remote"] == remote
        explicit = [remote if arg == "desktop" else arg for arg in start]
        assert json.loads(run_cli(*explicit).stdout)["already_running"]
        failed = run_cli(*start, "--verify-session", "--force", check=False)
        assert failed.returncode and "Codex session verification failed" in failed.stderr
        kept = json.loads(run_cli(*start).stdout)
        assert kept["already_running"] and kept["notifier"]["pid"] == result["notifier"]["pid"]
        different = ["11111111-1111-1111-1111-111111111111" if arg == THREAD else arg for arg in start]
        mismatch = run_cli(*different, check=False)
        assert mismatch.returncode and "different notifier binding" in mismatch.stderr, mismatch.stderr

        duplicate = subprocess.run(
            [sys.executable, "-m", "buslib.notifier", "--agent-id", "receiver"],
            env=env, cwd=root, capture_output=True, text=True, timeout=5,
        )
        assert duplicate.returncode and "already running" in duplicate.stderr, duplicate.stderr

        args = ("send", "--from", "sender", "--to", "receiver", "--text", PRIVATE_TEXT, "--idempotency-key", "wake-probe")
        first = json.loads(run_cli(*args).stdout)["message_id"]
        again = json.loads(run_cli(*args).stdout)["message_id"]
        assert first == again

        def wait_for_message(predicate):
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                with closing(sqlite3.connect(root / relative_db)) as conn:
                    row = conn.execute("SELECT status,retry_count,last_error FROM messages WHERE message_id=?", (first,)).fetchone()
                if row is not None and predicate(row):
                    return row
                time.sleep(0.02)
            raise AssertionError(notifier_log.read_text())

        # No reachable server means the bus keeps the input pending without queueing it in Codex.
        row = wait_for_message(lambda row: "Codex app server unavailable" in (row[2] or ""))
        assert row[:2] == ("queued", 0) and not starts, row

        with unix_serve(idle_app_server, str(socket_path)) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                wait_for_message(lambda row: row[0] == "acked")
                env["AGENT_BUS_CODEX_REMOTE"] = "desktop"
                verified = json.loads(run_cli(
                    "up", "--agent-id", "receiver", "--adapter", "codex", "--verify-session", "--quiet",
                ).stdout)
                assert verified["already_running"] and verified["session_probe"]["status"] == "idle", verified
            finally:
                server.shutdown()
                worker.join(timeout=3)

        assert len(starts) == 1 and starts[0]["threadId"] == THREAD, starts
        prompt = starts[0]["input"][0]["text"]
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
        assert json.loads(json.loads(msg.stdout)["message"]["payload"])["text"] == PRIVATE_TEXT
        assert f"accepted {first} via turn/start (fresh-turn)" in notifier_log.read_text()

        # Group digest wake omits redundant `message show` and works under hostile env.
        run_cli("group", "create", "--from", "sender", "--group-id", "codex-room", "--topic", "demo", "--rate-seconds", "0")
        run_cli("group", "join", "--group-id", "codex-room", "--agent-id", "receiver")
        run_cli("group", "send", "--from", "sender", "--group-id", "codex-room", "--text", "hello codex group")
        socket_path.unlink(missing_ok=True)
        with unix_serve(idle_app_server, str(socket_path)) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    if len(starts) >= 2:
                        break
                    time.sleep(0.02)
                else:
                    raise AssertionError(notifier_log.read_text())
            finally:
                server.shutdown()
                worker.join(timeout=3)
        digest_prompt = starts[1]["input"][0]["text"]
        assert "group-digest-codex-room-1-receiver" in digest_prompt, digest_prompt
        assert "line-2 command prefix" in digest_prompt, digest_prompt
        assert "message show" not in digest_prompt and "hello codex group" not in digest_prompt, digest_prompt
        group_cmd = shlex.split(digest_prompt.splitlines()[1])
        assert group_cmd[0] == read_command[0] and digest_prompt.count(group_cmd[0]) == 1, digest_prompt
        grp = subprocess.run(group_cmd, cwd=target_cwd, env=hostile_env, capture_output=True, text=True, timeout=5, check=True)
        grp_data = json.loads(grp.stdout)
        assert json.loads(grp_data["messages"][0]["payload"])["text"] == "hello codex group"
        gprefix = group_cmd[: group_cmd.index("group")]
        gread = subprocess.run(
            [*gprefix, "group", "read", "--group-id", "codex-room", "--agent-id", "receiver", "--seq", str(grp_data["served_through_seq"])],
            cwd=target_cwd, env=hostile_env, capture_output=True, text=True, timeout=5, check=True,
        )
        gread_data = json.loads(gread.stdout)
        assert gread_data["ok"] is True and gread_data["last_read_seq"] == 1, gread_data
    finally:
        run_cli("down", "--agent-id", "receiver", "--force")


if __name__ == "__main__":
    probe_delivery()
    with tempfile.TemporaryDirectory(prefix="bus-codex-", dir="/tmp") as tmp:
        root = Path(tmp)
        probe_wake_launcher_unit(root)
        probe_desktop(root)
        probe_verified_desktop(root)
        run(root)
    print("CODEX_WAKE_OK")
