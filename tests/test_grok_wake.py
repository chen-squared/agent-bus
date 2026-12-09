from __future__ import annotations

import json
import os
import socket
import subprocess
import uuid
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import Mock

import pytest

from buslib.adapters.base import AdapterError, DeliveryUnknownError, TransientAdapterError
from buslib.adapters.grok import (
    GrokAdapter,
    _is_live_user_socket,
    grok_socket_is_pinned,
    grok_socket_path,
)

SESSION = "79d4d886-f9fa-4d2f-9d22-e57e692818a0"
ACTIVE = "6f560de9-815c-462c-bef4-45bc07bc511b"
NEW = "12da58ae-def5-4ca3-aa11-71a95cf9a383"
HOST = (1, 2)
INFO = {"apiSchemaRevision": "1", "localLoopEnabled": True}
MESSAGE = {"message_id": "message-1", "to_agent": "demo", "from_agent": "sender", "payload": "body stays in bus"}


@pytest.fixture
def adapter(tmp_path, monkeypatch):
    monkeypatch.setenv("GROK_HOME", str(tmp_path / ".grok"))
    monkeypatch.setattr("buslib.adapters.grok.shutil.which", lambda _: "/usr/bin/curl")
    grok = GrokAdapter(SESSION, str(tmp_path), str(tmp_path / "daemon.sock"))
    monkeypatch.setattr(grok, "_socket_identity", lambda: HOST)
    monkeypatch.setattr(grok.wake_bus, "command", lambda: ["/tmp/test-bus"])
    return grok


def session(adapter, status="IDLE", **fields):
    return {"sessions": [{
        "sessionId": SESSION,
        "status": "AGENT_HOST_SESSION_STATUS_" + status,
        "workspace": {"workspacePaths": [adapter.cwd]},
        **fields,
    }]}


def receipt(mode, turn_id):
    return {"turnId": turn_id, "deliveredAs": "AGENT_HOST_SEND_DELIVERY_" + mode}


def connect_response(data, status=200):
    return subprocess.CompletedProcess([], 0, stdout=f"{json.dumps(data)}\n{status}".encode())


def test_idle_send_and_workspace_scope(adapter, monkeypatch, capsys):
    rpc = Mock(side_effect=[
        INFO, session(adapter, requestedModel={"modelId": "grok-4.7"}),
        receipt("QUEUE", NEW), session(adapter, "RUNNING", runningTurnId=NEW),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)

    assert [call.args[0] for call in rpc.call_args_list] == ["GetDaemonInfo", "ListSessions", "SendMessage", "ListSessions"]
    assert rpc.call_args_list[1].args[1]["workspacePathsFilter"] == [adapter.cwd]
    body = rpc.call_args_list[2].args[1]
    assert rpc.call_args_list[2].kwargs == {"write": True}
    assert body["sessionId"] == SESSION
    assert body["requestedModel"] == {"modelId": "grok-4.7"}
    assert body["text"].splitlines()[0] == "[bus] sender -> demo"
    assert "/tmp/test-bus message show --agent-id demo --message-id message-1" in body["text"]
    assert "body stays in bus" not in body["text"]
    assert str(uuid.UUID(body["messageId"])) == body["messageId"]
    assert f"accepted message-1 into turn {NEW}" in capsys.readouterr().out


def test_running_steers_group_digest_into_active_turn(adapter, monkeypatch, capsys):
    rpc = Mock(side_effect=[INFO, session(adapter, "RUNNING", runningTurnId=ACTIVE), receipt("STEERED", ACTIVE)])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(dict(MESSAGE, message_id="group-digest-team-5-demo", _group_id="team"))

    assert [call.args[0] for call in rpc.call_args_list] == ["GetDaemonInfo", "ListSessions", "SendAction"]
    body = rpc.call_args.args[1]
    action = body["action"]["injectContextAction"]
    assert action["expectedRunId"] == ACTIVE
    user = action["userContext"]["userMessage"]
    assert user["messageId"] == action["injectionId"]
    assert "/tmp/test-bus group messages --group-id team --agent-id demo" in user["text"]
    assert f"steered group-digest-team-5-demo into turn {ACTIVE}" in capsys.readouterr().out


@pytest.mark.parametrize("fields", [
    {"status": "AWAITING_INPUT", "runningTurnId": ACTIVE},
    {"status": "RUNNING"},
    {"queuedTurnIds": [ACTIVE]},
    {"workspace": {"workspacePaths": ["/another-project"]}},
    {"sessionId": NEW},
])
def test_defer_without_sending_when_target_cannot_take_a_message(adapter, monkeypatch, fields):
    rpc = Mock(side_effect=[INFO, session(adapter, **fields)])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    with pytest.raises(TransientAdapterError):
        adapter.inject(MESSAGE)
    assert rpc.call_count == 2


def test_stale_steer_can_retry_only_after_cancelling_its_own_queued_turn(adapter, monkeypatch):
    rpc = Mock(side_effect=[INFO, session(adapter, "RUNNING", runningTurnId=ACTIVE), receipt("QUEUE", NEW), {"cancelled": True}])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    with pytest.raises(TransientAdapterError, match="cancelled the queued copy"):
        adapter.inject(MESSAGE)
    rpc.assert_called_with("CancelQueuedTurn", {"sessionId": SESSION, "turnId": NEW}, HOST, write=True)


def test_when_a_new_turn_races_with_idle_send_cancel_only_our_queued_turn(adapter, monkeypatch):
    rpc = Mock(side_effect=[
        INFO, session(adapter, requestedModel={"modelId": "grok-4.7"}), receipt("QUEUE", NEW),
        session(adapter, "RUNNING", runningTurnId=ACTIVE, queuedTurnIds=[NEW]), {"cancelled": True},
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    with pytest.raises(TransientAdapterError, match="cancelled the queued copy"):
        adapter.inject(MESSAGE)
    rpc.assert_called_with("CancelQueuedTurn", {"sessionId": SESSION, "turnId": NEW}, HOST, write=True)


def test_no_resend_when_fallback_is_no_longer_queued(adapter, monkeypatch, capsys):
    rpc = Mock(side_effect=[INFO, session(adapter, "RUNNING", runningTurnId=ACTIVE), receipt("QUEUE", NEW), {}])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)
    assert f"accepted after turn changed message-1 into turn {NEW}" in capsys.readouterr().out


def test_no_resend_when_fallback_cancellation_is_uncertain(adapter, monkeypatch):
    rpc = Mock(side_effect=[
        INFO, session(adapter, "RUNNING", runningTurnId=ACTIVE), receipt("QUEUE", NEW),
        TransientAdapterError("Grok Agent Host socket changed during delivery"),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    with pytest.raises(DeliveryUnknownError, match="cancellation could not be verified"):
        adapter.inject(MESSAGE)


@pytest.mark.parametrize(("exit_code", "body", "error"), [
    (7, b"\n000", TransientAdapterError),
    (28, b"\n000", DeliveryUnknownError),
    (0, b"invalid\n200", DeliveryUnknownError),
    (0, b'{"code":"permission_denied"}\n403', AdapterError),
    (0, b'{"code":"unauthenticated"}\n401', AdapterError),
])
def test_native_write_error_preserves_retry_safety(adapter, monkeypatch, exit_code, body, error):
    run = Mock(return_value=subprocess.CompletedProcess([], exit_code, stdout=body))
    monkeypatch.setattr("buslib.adapters.grok.subprocess.run", run)
    with pytest.raises(error) as raised:
        adapter._rpc("SendMessage", {"text": "test pointer"}, HOST, write=True)
    assert type(raised.value) is error
    argv = run.call_args.args[0]
    assert argv[1] == "--disable"
    assert argv[argv.index("--unix-socket") + 1] == str(adapter.socket)
    assert "--http2-prior-knowledge" in argv
    assert "test pointer" not in argv


def test_session_model_id_resolves_to_requested_model(adapter, monkeypatch):
    resolved = {"modelId": "grok-4.7", "parameters": [{"id": "fast", "value": "false"}]}
    rpc = Mock(side_effect=[
        INFO,
        session(adapter, modelId="grok-4.7"),
        {"requestedModel": resolved},
        receipt("QUEUE", NEW),
        session(adapter, "RUNNING", runningTurnId=NEW),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)

    assert [c.args[0] for c in rpc.call_args_list] == ["GetDaemonInfo", "ListSessions", "ResolveModel", "SendMessage", "ListSessions"]
    assert rpc.call_args_list[2].args[1] == {"modelId": "grok-4.7"}
    assert rpc.call_args_list[3].args[1]["requestedModel"] == resolved
    assert "modelId" not in rpc.call_args_list[3].args[1]


@pytest.mark.parametrize("resolve_error", [
    TransientAdapterError("Grok ResolveModel could not find the target on this Agent Host (not_found)"),
    AdapterError("Grok ResolveModel refused the request (unimplemented)"),
])
def test_session_model_id_falls_back_when_resolve_unavailable(adapter, monkeypatch, resolve_error):
    rpc = Mock(side_effect=[
        INFO,
        session(adapter, modelId="grok-4.7"),
        resolve_error,
        receipt("QUEUE", NEW),
        session(adapter, "RUNNING", runningTurnId=NEW),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)

    assert rpc.call_args_list[3].args[1]["modelId"] == "grok-4.7"
    assert "requestedModel" not in rpc.call_args_list[3].args[1]


def test_list_models_resolves_default_model_when_session_has_none(adapter, monkeypatch):
    resolved = {"modelId": "grok-4.7", "parameters": [{"id": "context", "value": "256k"}]}
    rpc = Mock(side_effect=[
        INFO,
        session(adapter),
        {"defaultModelId": "grok-4.7", "models": [{"modelId": "grok-4.6"}]},
        {"requestedModel": resolved},
        receipt("QUEUE", NEW),
        session(adapter, "RUNNING", runningTurnId=NEW),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)

    assert [c.args[0] for c in rpc.call_args_list] == ["GetDaemonInfo", "ListSessions", "ListModels", "ResolveModel", "SendMessage", "ListSessions"]
    assert rpc.call_args_list[3].args[1] == {"modelId": "grok-4.7"}
    assert rpc.call_args_list[4].args[1]["requestedModel"] == resolved


def test_list_models_unimplemented_sends_without_model_fields(adapter, monkeypatch):
    rpc = Mock(side_effect=[
        INFO,
        session(adapter),
        AdapterError("Grok ListModels refused the request (unimplemented)"),
        receipt("QUEUE", NEW),
        session(adapter, "RUNNING", runningTurnId=NEW),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)

    body = rpc.call_args_list[3].args[1]
    assert "requestedModel" not in body
    assert "modelId" not in body


@pytest.mark.parametrize(("model_fields", "lookups", "auth_error", "status"), [
    ({}, ["ListModels", "ResolveModel"],
     {"code": "failed_precondition", "message": "listing models needs an access token"}, 400),
    ({"modelId": "grok-4.7"}, ["ResolveModel"],
     {"code": "failed_precondition", "message": "listing models needs an access token"}, 400),
    ({}, ["ListModels", "ResolveModel"], {"code": "unauthenticated"}, 401),
])
def test_model_lookup_defers_until_sign_in_then_sends_once(adapter, monkeypatch, model_fields, lookups, auth_error, status):
    target = session(adapter, **model_fields)
    resolved = {"requestedModel": {"modelId": "grok-4.7"}}
    models = {"defaultModelId": "grok-4.7"}
    run = Mock(side_effect=[
        connect_response(INFO), connect_response(target), connect_response(auth_error, status),
        connect_response(INFO), connect_response(target),
        *(connect_response(models) for method in lookups if method == "ListModels"),
        connect_response(resolved), connect_response(receipt("QUEUE", NEW)),
        connect_response(session(adapter, "RUNNING", runningTurnId=NEW)),
    ])
    monkeypatch.setattr("buslib.adapters.grok.subprocess.run", run)

    with pytest.raises(TransientAdapterError, match="sign-in"):
        adapter.inject(MESSAGE)
    adapter.inject(MESSAGE)
    assert [call.args[0][-1].rsplit("/", 1)[-1] for call in run.call_args_list] == [
        "GetDaemonInfo", "ListSessions", lookups[0],
        "GetDaemonInfo", "ListSessions", *lookups, "SendMessage", "ListSessions",
    ]


def test_unrelated_model_lookup_precondition_is_permanent(adapter, monkeypatch):
    run = Mock(return_value=connect_response({"code": "failed_precondition", "message": "model catalog disabled"}, 400))
    monkeypatch.setattr("buslib.adapters.grok.subprocess.run", run)
    with pytest.raises(AdapterError, match="failed_precondition") as raised:
        adapter._rpc("ListModels", {}, HOST)
    assert type(raised.value) is AdapterError


@contextmanager
def _listening_unix_socket(path: Path, mode: int = 0o600):
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.unlink()
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        srv.bind(str(path))
        os.chmod(path, mode)
        srv.listen(32)
        yield path
    finally:
        srv.close()


def test_grok_socket_path_precedence_and_unix_prefix(tmp_path, monkeypatch):
    grok_home = tmp_path / ".grok"
    monkeypatch.setenv("GROK_HOME", str(grok_home))
    monkeypatch.delenv("AGENT_BUS_GROK_SOCKET", raising=False)
    monkeypatch.delenv("GROK_AGENT_HOST_SOCKET", raising=False)
    monkeypatch.setattr("buslib.adapters.grok._probe_grok_agent_host_status", lambda _: None)

    assert not grok_socket_is_pinned(None)
    assert grok_socket_path(None) == str((grok_home / "leader.sock.daemon").resolve())

    vendor_sock = tmp_path / "vendor.sock"
    monkeypatch.setenv("GROK_AGENT_HOST_SOCKET", f"unix://{vendor_sock}")
    assert grok_socket_is_pinned(None)
    assert grok_socket_path(None) == str(vendor_sock.resolve())

    bus_sock = tmp_path / "bus.sock"
    monkeypatch.setenv("AGENT_BUS_GROK_SOCKET", str(bus_sock))
    assert grok_socket_path(None) == str(bus_sock.resolve())

    explicit_sock = tmp_path / "explicit.sock"
    assert grok_socket_path(f"unix://{explicit_sock}") == str(explicit_sock.resolve())


def test_grok_socket_discovery_rejects_stale_and_group_writable_sockets(tmp_path, monkeypatch):
    grok_home = tmp_path / "g"
    monkeypatch.setenv("GROK_HOME", str(grok_home))
    monkeypatch.delenv("AGENT_BUS_GROK_SOCKET", raising=False)
    monkeypatch.delenv("GROK_AGENT_HOST_SOCKET", raising=False)
    monkeypatch.setattr("buslib.adapters.grok._probe_grok_agent_host_status", lambda _: None)

    stale_leader = grok_home / "leader.sock.daemon"
    stale_leader.parent.mkdir(parents=True, exist_ok=True)
    dead = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    dead.bind(str(stale_leader))
    os.chmod(stale_leader, 0o600)
    dead.close()  # Leave stale socket file on disk with no listener.
    assert not _is_live_user_socket(stale_leader)

    daemon_sock = grok_home / "agent-host" / "daemon.sock"
    with _listening_unix_socket(daemon_sock, mode=0o660):
        # Group-writable sockets must still be rejected.
        assert not _is_live_user_socket(daemon_sock)
        assert grok_socket_path(None) == str(stale_leader.resolve())

    with _listening_unix_socket(daemon_sock, mode=0o600):
        assert _is_live_user_socket(daemon_sock)
        assert grok_socket_path(None) == str(daemon_sock.resolve())


def test_grok_socket_discovery_uses_leases_active_sessions_and_status(tmp_path, monkeypatch):
    grok_home = tmp_path / "g"
    monkeypatch.setenv("GROK_HOME", str(grok_home))
    monkeypatch.delenv("AGENT_BUS_GROK_SOCKET", raising=False)
    monkeypatch.delenv("GROK_AGENT_HOST_SOCKET", raising=False)

    sock_111 = grok_home / "agent-host" / "daemon-111.sock"
    sock_222 = grok_home / "agent-host" / "daemon-222.sock"
    status_sock = grok_home / "custom-status.sock"

    with (
        _listening_unix_socket(sock_111),
        _listening_unix_socket(sock_222),
        _listening_unix_socket(status_sock),
    ):
        os.utime(sock_111, (1000, 1000))
        os.utime(sock_222, (2000, 2000))
        (grok_home / "active_sessions.json").write_text(json.dumps([
            {"session_id": SESSION, "pid": 111, "cwd": str(tmp_path)},
        ]))

        # Session-owned socket (active_sessions.json) wins over generic status output,
        # while an unleased session falls back to status output and avoids foreign per-PID daemons.
        monkeypatch.setattr("buslib.adapters.grok._probe_grok_agent_host_status", lambda _: [status_sock])
        assert grok_socket_path(None, session_id=SESSION) == str(sock_111.resolve())
        assert grok_socket_path(None, session_id=NEW) == str(status_sock.resolve())

        # session-leases/<session_id>.lock beats active_sessions.json (e.g. leader mode).
        lease_dir = grok_home / "agent-host" / "session-leases"
        lease_dir.mkdir(parents=True, exist_ok=True)
        (lease_dir / f"{SESSION}.lock").write_text(f"111\n{status_sock}\n")
        assert grok_socket_path(None, session_id=SESSION) == str(status_sock.resolve())

        # Dead lease falls back cleanly to live active_sessions.json / unclaimed daemon-*.sock.
        (lease_dir / f"{SESSION}.lock").write_text(f"999\n{grok_home / 'missing.sock'}\n")
        monkeypatch.setattr("buslib.adapters.grok._probe_grok_agent_host_status", lambda _: [])
        assert grok_socket_path(None, session_id=SESSION) == str(sock_111.resolve())
        assert grok_socket_path(None, session_id=NEW) == str(sock_222.resolve())


def test_grok_concurrent_pid_daemons_stay_isolated_and_follow_lease_switch(tmp_path, monkeypatch, capsys):
    grok_home = tmp_path / "g"
    monkeypatch.setenv("GROK_HOME", str(grok_home))
    monkeypatch.delenv("AGENT_BUS_GROK_SOCKET", raising=False)
    monkeypatch.delenv("GROK_AGENT_HOST_SOCKET", raising=False)
    monkeypatch.setattr("buslib.adapters.grok.shutil.which", lambda _: "/usr/bin/curl")

    sock_a = grok_home / "agent-host" / "daemon-101.sock"
    sock_b = grok_home / "agent-host" / "daemon-202.sock"
    sock_b2 = grok_home / "agent-host" / "daemon-303.sock"
    lease_dir = grok_home / "agent-host" / "session-leases"
    lease_dir.mkdir(parents=True, exist_ok=True)

    with (
        _listening_unix_socket(sock_a),
        _listening_unix_socket(sock_b),
        _listening_unix_socket(sock_b2),
    ):
        # Status reports sock_a first, and BOTH daemons answer ListSessions for BOTH sessions
        # because per-PID daemons share ~/.grok/agent-host/sessions/ on disk.
        monkeypatch.setattr("buslib.adapters.grok._probe_grok_agent_host_status", lambda _: [sock_a, sock_b, sock_b2])
        (lease_dir / f"{SESSION}.lock").write_text(f"101\n{sock_a}\n")
        (lease_dir / f"{NEW}.lock").write_text(f"202\n{sock_b}\n")
        (grok_home / "active_sessions.json").write_text(json.dumps([
            {"session_id": SESSION, "pid": 101, "cwd": str(tmp_path)},
            {"session_id": NEW, "pid": 202, "cwd": str(tmp_path)},
        ]))

        queried: list[Path] = []

        def make_rpc(grok_obj, sid):
            def fake_rpc(method, body, host, *, write=False):
                queried.append(grok_obj.socket)
                if not _is_live_user_socket(grok_obj.socket):
                    raise TransientAdapterError(f"socket not listening: {grok_obj.socket}")
                if method == "GetDaemonInfo":
                    return INFO
                if method == "ListSessions":
                    return {"sessions": [{
                        "sessionId": sid,
                        "status": "AGENT_HOST_SESSION_STATUS_IDLE",
                        "workspace": {"workspacePaths": [grok_obj.cwd]},
                    }]}
                raise AssertionError(method)
            return fake_rpc

        grok_a = GrokAdapter(SESSION, str(tmp_path), None)
        grok_b = GrokAdapter(NEW, str(tmp_path), None)
        monkeypatch.setattr(grok_a, "_rpc", make_rpc(grok_a, SESSION))
        monkeypatch.setattr(grok_b, "_rpc", make_rpc(grok_b, NEW))

        assert grok_a.probe()["socket"] == str(sock_a.resolve())
        assert grok_b.probe()["socket"] == str(sock_b.resolve())

        # If NEW restarts under a new PID daemon (sock_b2) while sock_b is still alive,
        # updating its lease must immediately redirect grok_b to sock_b2.
        (lease_dir / f"{NEW}.lock").write_text(f"303\n{sock_b2}\n")
        (grok_home / "active_sessions.json").write_text(json.dumps([
            {"session_id": SESSION, "pid": 101, "cwd": str(tmp_path)},
            {"session_id": NEW, "pid": 303, "cwd": str(tmp_path)},
        ]))
        assert grok_b.probe()["socket"] == str(sock_b2.resolve())
        assert "switched Agent Host socket" in capsys.readouterr().out

    # When NEW's own daemon is stopped while SESSION's private daemon remains live,
    # grok_b must NOT hijack SESSION's private per-PID daemon.
    queried.clear()
    with _listening_unix_socket(sock_a):
        monkeypatch.setattr("buslib.adapters.grok._probe_grok_agent_host_status", lambda _: [sock_a])
        (lease_dir / f"{NEW}.lock").write_text(f"303\n{sock_b2}\n")
        (grok_home / "active_sessions.json").write_text(json.dumps([
            {"session_id": SESSION, "pid": 101, "cwd": str(tmp_path)},
        ]))
        with pytest.raises(TransientAdapterError):
            grok_b.probe()
        assert sock_a.resolve() not in queried


def test_grok_unpinned_adapter_rediscovers_live_socket_owning_session(tmp_path, monkeypatch, capsys):
    grok_home = tmp_path / "g"
    monkeypatch.setenv("GROK_HOME", str(grok_home))
    monkeypatch.delenv("AGENT_BUS_GROK_SOCKET", raising=False)
    monkeypatch.delenv("GROK_AGENT_HOST_SOCKET", raising=False)
    monkeypatch.setattr("buslib.adapters.grok._probe_grok_agent_host_status", lambda _: None)
    monkeypatch.setattr("buslib.adapters.grok.shutil.which", lambda _: "/usr/bin/curl")

    leader_sock = grok_home / "leader.sock.daemon"
    daemon_sock = grok_home / "agent-host" / "daemon.sock"
    with _listening_unix_socket(leader_sock), _listening_unix_socket(daemon_sock):
        grok = GrokAdapter(SESSION, str(tmp_path), None)
        assert grok.socket == leader_sock.resolve()
        assert not grok._pinned_socket

        def fake_rpc(method, body, host, *, write=False):
            if method == "GetDaemonInfo":
                return INFO
            if method == "ListSessions":
                if grok.socket == leader_sock.resolve():
                    return {"sessions": []}
                return session(grok, status="IDLE")
            raise AssertionError(method)

        monkeypatch.setattr(grok, "_rpc", fake_rpc)
        result = grok.probe()
        assert result["ok"] is True
        assert result["socket"] == str(daemon_sock.resolve())
        assert grok.socket == daemon_sock.resolve()
        assert "switched Agent Host socket" in capsys.readouterr().out


def test_grok_pinned_adapter_does_not_switch_sockets(tmp_path, monkeypatch):
    grok_home = tmp_path / "g"
    monkeypatch.setenv("GROK_HOME", str(grok_home))
    monkeypatch.delenv("AGENT_BUS_GROK_SOCKET", raising=False)
    monkeypatch.delenv("GROK_AGENT_HOST_SOCKET", raising=False)
    monkeypatch.setattr("buslib.adapters.grok._probe_grok_agent_host_status", lambda _: None)
    monkeypatch.setattr("buslib.adapters.grok.shutil.which", lambda _: "/usr/bin/curl")

    leader_sock = grok_home / "leader.sock.daemon"
    daemon_sock = grok_home / "agent-host" / "daemon.sock"
    with _listening_unix_socket(leader_sock), _listening_unix_socket(daemon_sock):
        grok = GrokAdapter(SESSION, str(tmp_path), str(leader_sock))
        assert grok._pinned_socket
        monkeypatch.setattr(grok, "_rpc", lambda method, body, host, *, write=False: INFO if method == "GetDaemonInfo" else {"sessions": []})
        with pytest.raises(TransientAdapterError, match="not found"):
            grok.probe()
        assert grok.socket == leader_sock.resolve()


def _session_dir(tmp_path: Path, session_id: str = SESSION) -> Path:
    d = tmp_path / ".grok" / "agent-host" / "sessions" / session_id
    d.mkdir(parents=True, exist_ok=True)
    return d


def test_tui_session_model_and_effort_used_when_daemon_model_missing_or_polluted(adapter, tmp_path, monkeypatch):
    sdir = _session_dir(tmp_path)
    (sdir / "grok-session-model").write_text("gpt-6.2-sol\n")
    (sdir / "grok-session-effort").write_text("gpt-6.2-sol\nmax\n")
    (tmp_path / ".grok" / "config.toml").write_text(
        '[models]\ndefault = "gpt-6.2-sol[fast=false]"\ndefault_reasoning_effort = "max"\n'
    )

    base = {
        "modelId": "gpt-6.2-sol",
        "parameters": [
            {"id": "context", "value": "272k"},
            {"id": "reasoning", "value": "high"},
            {"id": "fast", "value": "false"},
        ],
    }
    resolved_max = {
        "modelId": "gpt-6.2-sol",
        "parameters": [
            {"id": "context", "value": "272k"},
            {"id": "reasoning", "value": "max"},
            {"id": "fast", "value": "false"},
        ],
    }
    # Daemon has polluted auto-smart (or missing requestedModel); TUI session files must win.
    rpc = Mock(side_effect=[
        INFO,
        session(adapter, requestedModel={"modelId": "auto-smart", "parameters": [{"id": "optimize_for", "value": "balanced"}]}),
        {"requestedModel": base},
        {"requestedModel": resolved_max},
        receipt("QUEUE", NEW),
        session(adapter, "RUNNING", runningTurnId=NEW),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)

    assert [c.args[0] for c in rpc.call_args_list] == [
        "GetDaemonInfo", "ListSessions", "ResolveModel", "ResolveModel", "SendMessage", "ListSessions",
    ]
    assert rpc.call_args_list[2].args[1] == {"modelId": "gpt-6.2-sol"}
    assert rpc.call_args_list[3].args[1] == {
        "modelId": "gpt-6.2-sol",
        "currentParameters": base["parameters"],
        "changedParameters": [{"id": "reasoning", "value": "max"}],
    }
    assert rpc.call_args_list[4].args[1]["requestedModel"] == resolved_max


def test_tui_asked_model_overrides_stale_daemon_model(adapter, tmp_path, monkeypatch):
    sdir = _session_dir(tmp_path)
    (sdir / "grok-asked-model").write_text("grok-4.7[context=256k,reasoning_effort=xhigh,fast=true]\n")
    (sdir / "grok-session-model").write_text("grok-4.7\n")
    (sdir / "grok-session-effort").write_text("grok-4.7\nxhigh\n")

    base = {
        "modelId": "grok-4.7",
        "parameters": [
            {"id": "context", "value": "256k"},
            {"id": "reasoning_effort", "value": "high"},
            {"id": "fast", "value": "true"},
        ],
    }
    resolved = {
        "modelId": "grok-4.7",
        "parameters": [
            {"id": "context", "value": "256k"},
            {"id": "reasoning_effort", "value": "xhigh"},
            {"id": "fast", "value": "true"},
        ],
    }
    rpc = Mock(side_effect=[
        INFO,
        session(adapter, requestedModel={"modelId": "deepseek-v41-flash-1017", "parameters": [{"id": "reasoning_effort", "value": "max"}]}),
        {"requestedModel": base},
        {"requestedModel": resolved},
        receipt("QUEUE", NEW),
        session(adapter, "RUNNING", runningTurnId=NEW),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)

    assert [c.args[0] for c in rpc.call_args_list] == [
        "GetDaemonInfo", "ListSessions", "ResolveModel", "ResolveModel", "SendMessage", "ListSessions",
    ]
    assert rpc.call_args_list[3].args[1]["changedParameters"] == [{"id": "reasoning_effort", "value": "xhigh"}]
    assert rpc.call_args_list[4].args[1]["requestedModel"] == resolved


def test_matching_daemon_model_and_effort_reused_without_extra_resolve(adapter, tmp_path, monkeypatch):
    sdir = _session_dir(tmp_path)
    (sdir / "grok-session-model").write_text("grok-4.7\n")
    (sdir / "grok-session-effort").write_text("grok-4.7\nxhigh\n")

    current = {
        "modelId": "grok-4.7",
        "parameters": [
            {"id": "context", "value": "500k"},
            {"id": "reasoning_effort", "value": "xhigh"},
            {"id": "fast", "value": "true"},
        ],
    }
    rpc = Mock(side_effect=[
        INFO,
        session(adapter, requestedModel=current),
        receipt("QUEUE", NEW),
        session(adapter, "RUNNING", runningTurnId=NEW),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)

    assert [c.args[0] for c in rpc.call_args_list] == ["GetDaemonInfo", "ListSessions", "SendMessage", "ListSessions"]
    assert rpc.call_args_list[2].args[1]["requestedModel"] == current


def test_matching_daemon_model_applies_changed_tui_effort_preserving_other_params(adapter, tmp_path, monkeypatch):
    sdir = _session_dir(tmp_path)
    (sdir / "grok-session-model").write_text("grok-4.7\n")
    (sdir / "grok-session-effort").write_text("grok-4.7\nxhigh\n")

    current = {
        "modelId": "grok-4.7",
        "parameters": [
            {"id": "context", "value": "500k"},
            {"id": "reasoning_effort", "value": "high"},
            {"id": "fast", "value": "true"},
        ],
    }
    updated = {
        "modelId": "grok-4.7",
        "parameters": [
            {"id": "context", "value": "500k"},
            {"id": "reasoning_effort", "value": "xhigh"},
            {"id": "fast", "value": "true"},
        ],
    }
    rpc = Mock(side_effect=[
        INFO,
        session(adapter, requestedModel=current),
        {"requestedModel": updated},
        receipt("QUEUE", NEW),
        session(adapter, "RUNNING", runningTurnId=NEW),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)

    assert [c.args[0] for c in rpc.call_args_list] == ["GetDaemonInfo", "ListSessions", "ResolveModel", "SendMessage", "ListSessions"]
    assert rpc.call_args_list[2].args[1] == {
        "modelId": "grok-4.7",
        "currentParameters": current["parameters"],
        "changedParameters": [{"id": "reasoning_effort", "value": "xhigh"}],
    }
    assert rpc.call_args_list[3].args[1]["requestedModel"] == updated


def test_config_toml_default_used_before_list_models_and_survives_invalid_effort(adapter, tmp_path, monkeypatch):
    grok_home = tmp_path / ".grok"
    grok_home.mkdir(parents=True, exist_ok=True)
    (grok_home / "config.toml").write_text(
        '[models]\ndefault = "grok-4.7[fast=true]"\ndefault_reasoning_effort = "max"\n'
    )

    base = {
        "modelId": "grok-4.7",
        "parameters": [
            {"id": "context", "value": "256k"},
            {"id": "reasoning_effort", "value": "high"},
            {"id": "fast", "value": "true"},
        ],
    }
    rpc = Mock(side_effect=[
        INFO,
        session(adapter),
        {"requestedModel": base},
        AdapterError("Grok ResolveModel refused the request (invalid_argument)"),
        receipt("QUEUE", NEW),
        session(adapter, "RUNNING", runningTurnId=NEW),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)

    # Never fell back to ListModels / auto-smart, and gracefully kept base grok-4.7 when effort=max was invalid.
    assert [c.args[0] for c in rpc.call_args_list] == [
        "GetDaemonInfo", "ListSessions", "ResolveModel", "ResolveModel", "SendMessage", "ListSessions",
    ]
    assert rpc.call_args_list[4].args[1]["requestedModel"] == base


def test_imported_session_model_used_when_tui_and_daemon_have_none(adapter, tmp_path, monkeypatch):
    sdir = _session_dir(tmp_path)
    (sdir / "grok-imported-model").write_text(json.dumps({"model_id": "gemini-4-neon", "effort": "xhigh", "context_window": None}))

    base = {
        "modelId": "gemini-4-neon",
        "parameters": [
            {"id": "context", "value": "300k"},
            {"id": "reasoning_effort", "value": "high"},
        ],
    }
    resolved = {
        "modelId": "gemini-4-neon",
        "parameters": [
            {"id": "context", "value": "300k"},
            {"id": "reasoning_effort", "value": "xhigh"},
        ],
    }
    rpc = Mock(side_effect=[
        INFO,
        session(adapter),
        {"requestedModel": base},
        {"requestedModel": resolved},
        receipt("QUEUE", NEW),
        session(adapter, "RUNNING", runningTurnId=NEW),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)

    assert [c.args[0] for c in rpc.call_args_list] == [
        "GetDaemonInfo", "ListSessions", "ResolveModel", "ResolveModel", "SendMessage", "ListSessions",
    ]
    assert rpc.call_args_list[4].args[1]["requestedModel"] == resolved


def test_tui_effort_newer_than_asked_model_overrides_asked_effort(adapter, tmp_path, monkeypatch):
    sdir = _session_dir(tmp_path)
    asked = sdir / "grok-asked-model"
    saved = sdir / "grok-session-model"
    eff = sdir / "grok-session-effort"
    asked.write_text("grok-4.7[context=256k,reasoning_effort=medium,fast=true]\n")
    saved.write_text("grok-4.7\n")
    eff.write_text("grok-4.7\nxhigh\n")
    os.utime(asked, (1000, 1000))
    os.utime(saved, (1000, 1000))
    os.utime(eff, (2000, 2000))

    base = {
        "modelId": "grok-4.7",
        "parameters": [
            {"id": "context", "value": "256k"},
            {"id": "reasoning_effort", "value": "high"},
            {"id": "fast", "value": "true"},
        ],
    }
    resolved = {
        "modelId": "grok-4.7",
        "parameters": [
            {"id": "context", "value": "256k"},
            {"id": "reasoning_effort", "value": "xhigh"},
            {"id": "fast", "value": "true"},
        ],
    }
    rpc = Mock(side_effect=[
        INFO,
        session(adapter),
        {"requestedModel": base},
        {"requestedModel": resolved},
        receipt("QUEUE", NEW),
        session(adapter, "RUNNING", runningTurnId=NEW),
    ])
    monkeypatch.setattr(adapter, "_rpc", rpc)
    adapter.inject(MESSAGE)

    assert rpc.call_args_list[3].args[1]["changedParameters"] == [{"id": "reasoning_effort", "value": "xhigh"}]
    assert rpc.call_args_list[4].args[1]["requestedModel"] == resolved



