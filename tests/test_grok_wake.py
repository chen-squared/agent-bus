from __future__ import annotations

import json
import subprocess
import uuid
from unittest.mock import Mock

import pytest

from buslib.adapters.base import AdapterError, DeliveryUnknownError, TransientAdapterError
from buslib.adapters.grok import GrokAdapter

SESSION = "79d4d886-f9fa-4d2f-9d22-e57e692818a0"
ACTIVE = "6f560de9-815c-462c-bef4-45bc07bc511b"
NEW = "12da58ae-def5-4ca3-aa11-71a95cf9a383"
HOST = (1, 2)
INFO = {"apiSchemaRevision": "1", "localLoopEnabled": True}
MESSAGE = {"message_id": "message-1", "to_agent": "demo", "from_agent": "sender", "payload": "body stays in bus"}


@pytest.fixture
def adapter(tmp_path, monkeypatch):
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
