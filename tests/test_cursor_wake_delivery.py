"""Regression tests for Cursor's watcher and post-tool delivery paths."""

from concurrent.futures import ThreadPoolExecutor
from io import StringIO
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from threading import Event
import time
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from buslib import cursor_wake as wake


CONVERSATION = "test-conversation"


def message_ids(count):
    return [f"message-{i:03d}" for i in range(count)]


def inbox(store, ids):
    store.inbox.write_text("".join(f"{message} thread sender@peer\n" for message in ids))


def event(store, timestamp, name="postToolUse", conversation=CONVERSATION, command=None):
    clock = SimpleNamespace(time=lambda: timestamp, strftime=time.strftime)
    payload = {"hook_event_name": name, "conversation_id": conversation}
    if command is not None:
        payload["tool_input"] = {"command": command}
    with patch.object(wake, "time", clock):
        return wake.hook(store, payload)


def noticed(result):
    return re.findall(r"^- (\S+) thread ", result.get("additional_context", ""), re.MULTILINE)


def legacy_wake(store, now, mark_hook=False):
    """Run an old watcher's state transition, optionally including 25134de's mark."""
    with store.lock():
        state = store.read_state()
        if state["phase"] == "running" and now - state["phase_at"] < wake.HOLD_S:
            return []
        rows = [
            row for row in store.pending(state)
            if row["id"] not in state["wake_at"]
            or now - state["wake_at"][row["id"]] >= wake.HOLD_S
        ][:wake.NOTICE_LIMIT]
        state["wake_at"].update({row["id"]: now for row in rows})
        # Older watchers rewrite only fields they know, dropping newer keys.
        state = {
            key: state[key] for key in
            ("seeded", "conversation_id", "phase", "phase_at", "consumed", "wake_at")
        }
        store.write_state(state)
        if mark_hook and state["phase"] == "stopped":
            try:
                legacy_marks = json.loads(store.hook_state_path.read_text())
            except (OSError, json.JSONDecodeError):
                legacy_marks = {}
            legacy_marks.update({row["id"]: now for row in rows})
            store.hook_state_path.write_text(json.dumps(legacy_marks))
        return [row["id"] for row in rows]


@pytest.fixture
def store(tmp_path):
    result = wake.Store("test-agent", tmp_path)
    result.initialize()
    state = result.read_state()
    state.update(conversation_id=CONVERSATION, phase="running", phase_at=1000.0)
    result.write_state(state)
    return result


def test_long_tool_watcher_does_not_hide_message_from_hook(store):
    ids = message_ids(1)
    inbox(store, ids)
    assert [row["id"] for row in wake.drain_once(store, now=1061.0)] == ids

    assert noticed(event(store, 1062.0)) == ids
    assert noticed(event(store, 1063.0)) == []
    event(store, 1064.0, "stop")
    assert wake.drain_once(store, now=1065.0) == []


def test_old_running_watcher_can_coexist_with_new_hook(store):
    ids = message_ids(1)
    inbox(store, ids)
    assert legacy_wake(store, 1061.0) == ids
    assert noticed(event(store, 1062.0)) == ids
    assert noticed(event(store, 1063.0)) == []


def test_watcher_still_retries_until_explicit_consume(store):
    ids = message_ids(1)
    inbox(store, ids)
    assert noticed(event(store, 1001.0)) == ids
    assert wake.drain_once(store, now=1030.0) == []
    assert [row["id"] for row in wake.drain_once(store, now=1062.0)] == ids
    assert noticed(event(store, 1063.0)) == ids
    assert [row["id"] for row in wake.drain_once(store, now=1123.0)] == ids
    assert wake.drain_once(store, now=1182.0) == []
    wake.consume(store, ids)
    assert wake.drain_once(store, now=1423.0) == []
    assert noticed(event(store, 1424.0)) == []


def test_unconsumed_wake_retries_back_off_and_survive_restart(store):
    ids = message_ids(1)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    assert [row["id"] for row in wake.drain_once(store, now=1002.0)] == ids
    assert [row["id"] for row in wake.drain_once(store, now=1062.0)] == ids

    restarted = wake.Store(store.agent_id, Path(store.state_dir))
    restarted.initialize()
    assert wake.drain_once(restarted, now=1122.0) == []
    assert [row["id"] for row in wake.drain_once(restarted, now=1182.0)] == ids
    assert wake.drain_once(restarted, now=1302.0) == []
    assert [row["id"] for row in wake.drain_once(restarted, now=1422.0)] == ids
    assert [row["id"] for row in wake.drain_once(restarted, now=1902.0)] == ids
    assert [row["id"] for row in wake.drain_once(restarted, now=2802.0)] == ids
    assert [row["id"] for row in wake.drain_once(restarted, now=3702.0)] == ids
    wake.consume(restarted, ids)
    assert wake.drain_once(restarted, now=4602.0) == []


def test_new_message_is_not_delayed_by_an_old_message_in_backoff(store):
    old, new = message_ids(2)
    inbox(store, [old])
    event(store, 1001.0, "stop")
    assert [row["id"] for row in wake.drain_once(store, now=1002.0)] == [old]
    assert [row["id"] for row in wake.drain_once(store, now=1062.0)] == [old]
    inbox(store, [old, new])
    assert [row["id"] for row in wake.drain_once(store, now=1063.0)] == [new]


def test_new_message_takes_priority_over_large_due_backlog(store):
    old = message_ids(80)
    inbox(store, old)
    event(store, 1001.0, "stop")
    for now in range(1002, 1006):
        wake.drain_once(store, now=now)
    inbox(store, [*old, "fresh-message"])
    rows = wake.drain_once(store, now=1066.0)
    assert rows[0]["id"] == "fresh-message"
    assert len(rows) == wake.NOTICE_LIMIT


def test_fresh_messages_do_not_starve_due_retries(store):
    inbox(store, ["old"])
    event(store, 1001.0, "stop")
    wake.drain_once(store, now=1002.0)
    inbox(store, ["old", *message_ids(50)])
    rows = wake.drain_once(store, now=1062.0)
    assert len(rows) == wake.NOTICE_LIMIT
    assert rows[-1]["id"] == "old"


def test_wake_notice_mentions_unlisted_pending_messages(store, capsys):
    inbox(store, message_ids(40))
    event(store, 1001.0, "stop")
    assert len(wake.drain_once(store, now=1002.0)) == wake.NOTICE_LIMIT
    output = capsys.readouterr().out
    assert "15 more pending" in output
    assert "cursor_wake pending" in output


def test_stopped_watcher_never_suppresses_hook_attempt(store):
    ids = message_ids(2)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    assert [row["id"] for row in wake.drain_once(store, now=1002.0)] == ids
    assert not store.hook_attempts_path.exists()
    assert noticed(event(store, 1003.0)) == ids
    assert noticed(event(store, 1004.0)) == []


def test_legacy_idle_watcher_does_not_suppress_hook_attempt(store):
    ids = message_ids(2)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    assert legacy_wake(store, 1002.0, mark_hook=True) == ids
    assert noticed(event(store, 1003.0)) == ids


def test_legacy_idle_backlog_remains_available_to_hook_batches(store):
    ids = message_ids(60)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    assert legacy_wake(store, 1002.0) == ids[:25]
    assert legacy_wake(store, 1003.0) == ids[25:50]

    assert noticed(event(store, 1004.0)) == ids[:25]
    assert noticed(event(store, 1005.0)) == ids[25:50]
    assert noticed(event(store, 1006.0)) == ids[50:]
    assert noticed(event(store, 1007.0)) == []


def test_long_tool_backlog_above_notice_limit_is_fully_delivered(store):
    ids = message_ids(60)
    inbox(store, ids)
    assert [row["id"] for row in wake.drain_once(store, now=1061.0)] == ids[:25]
    assert [row["id"] for row in wake.drain_once(store, now=1062.0)] == ids[25:50]
    assert [row["id"] for row in wake.drain_once(store, now=1063.0)] == ids[50:]
    assert noticed(event(store, 1064.0)) == ids[:25]
    assert noticed(event(store, 1065.0)) == ids[25:50]
    assert noticed(event(store, 1066.0)) == ids[50:]
    assert noticed(event(store, 1067.0)) == []


def test_legacy_watcher_state_rewrite_keeps_hook_deduplication(store):
    ids = message_ids(1)
    inbox(store, ids)
    assert noticed(event(store, 1001.0)) == ids
    event(store, 1002.0, "stop")
    assert legacy_wake(store, 1003.0, mark_hook=True) == ids
    assert noticed(event(store, 1004.0)) == []
    assert noticed(event(store, 1061.0)) == ids


def test_legacy_watcher_rewrites_cannot_postpone_new_watcher_retries(store):
    ids = message_ids(40)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    assert legacy_wake(store, 1002.0, mark_hook=True) == ids[:25]
    # Import the old attempt timestamps once; attempt the remaining fresh IDs.
    assert [row["id"] for row in wake.drain_once(store, 1002.5)] == ids[25:]
    assert legacy_wake(store, 1003.0, mark_hook=True) == ids[25:]
    assert legacy_wake(store, 1062.0, mark_hook=True) == ids[:25]
    assert [row["id"] for row in wake.drain_once(store, 1062.0)] == ids[:25]


def test_empty_watcher_migration_is_not_reseeded_by_legacy_output(store):
    ids = message_ids(1)
    event(store, 1001.0, "stop")
    assert wake.drain_once(store, 1002.0) == []
    inbox(store, ids)
    assert legacy_wake(store, 1003.0, mark_hook=True) == ids
    assert [row["id"] for row in wake.drain_once(store, 1004.0)] == ids


def test_hook_and_watcher_are_serialized_for_the_same_message(store):
    ids = message_ids(1)
    inbox(store, ids)
    clock = SimpleNamespace(time=lambda: 1062.0, strftime=time.strftime)
    with patch.object(wake, "time", clock), ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: noticed(wake.hook(store, {
            "hook_event_name": "postToolUse", "conversation_id": CONVERSATION,
        })), range(32)))
    assert sum(result == ids for result in results) == 1
    assert all(result in ([], ids) for result in results)


def test_pending_message_is_delivered_after_watcher_restart(store):
    ids = message_ids(1)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    restarted = wake.Store(store.agent_id, Path(store.state_dir))
    restarted.initialize()
    assert [row["id"] for row in wake.drain_once(restarted, now=1002.0)] == ids
    wake.consume(restarted, ids)
    assert restarted.pending(restarted.read_state()) == []


def test_watcher_state_write_failure_does_not_emit_or_lose_message(store, capsys):
    ids = message_ids(1)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    with patch.object(store, "write_watch_state", side_effect=OSError("interrupted")):
        with pytest.raises(OSError):
            wake.drain_once(store, now=1002.0)
    assert capsys.readouterr().out == ""
    assert [row["id"] for row in wake.drain_once(store, now=1003.0)] == ids


def test_hook_state_write_failure_does_not_hide_message_from_next_hook(store):
    ids = message_ids(1)
    inbox(store, ids)
    with patch.object(store, "write_hook_state", side_effect=OSError("interrupted")):
        with pytest.raises(OSError):
            event(store, 1001.0)
    assert noticed(event(store, 1002.0)) == ids


def test_other_conversations_do_not_claim_messages(store):
    ids = message_ids(1)
    inbox(store, ids)
    assert event(store, 1001.0, conversation="some-other-conversation") == {}
    assert noticed(event(store, 1002.0)) == ids


def test_stale_stopped_phase_during_long_first_tool(store):
    ids = message_ids(1)
    event(store, 1001.0, "stop")
    inbox(store, ids)
    # The next turn can already be in its first tool, without a postToolUse
    # heartbeat yet. A watcher notice is not evidence that turn received it.
    assert [row["id"] for row in wake.drain_once(store, now=1020.0)] == ids
    assert noticed(event(store, 1080.0)) == ids


def test_stop_between_running_fallback_and_hook_keeps_hook_attempt(store):
    ids = message_ids(1)
    inbox(store, ids)
    assert [row["id"] for row in wake.drain_once(store, now=1061.0)] == ids
    event(store, 1061.5, "stop")
    assert noticed(event(store, 1062.0)) == ids


def test_watcher_cannot_change_existing_hook_attempts(store):
    first, second = message_ids(2)
    inbox(store, [first])
    assert noticed(event(store, 1001.0)) == [first]
    original = store.hook_attempts_path.read_bytes()
    event(store, 1002.0, "stop")
    inbox(store, [first, second])
    assert [row["id"] for row in wake.drain_once(store, now=1003.0)] == [first, second]
    assert store.hook_attempts_path.read_bytes() == original
    assert noticed(event(store, 1004.0)) == [second]


def test_lost_hook_output_retries_throughout_active_turn_with_capped_backoff(store):
    ids = message_ids(1)
    inbox(store, ids)
    # Treat every returned context as lost, not as confirmation.
    assert noticed(event(store, 1001.0)) == ids
    for due_at in (1061.0, 1181.0, 1421.0, 1901.0, 2801.0, 3701.0):
        assert noticed(event(store, due_at - 0.001)) == []
        assert noticed(event(store, due_at)) == ids
    assert store.read_hook_state()["hook_retries"][ids[0]] == wake.MAX_RETRY_EXP
    wake.consume(store, ids)
    assert noticed(event(store, 4601.0)) == []
    assert ids[0] not in store.read_hook_state()["hook_at"]


def test_sparse_polls_serve_oldest_due_retries_beyond_fifty_ids(store):
    ids = message_ids(75)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    for i in range(3):
        assert [row["id"] for row in wake.drain_once(store, 1002.0 + i)] == ids[25 * i:25 * (i + 1)]
    batches = [
        [row["id"] for row in wake.drain_once(store, now)]
        for now in (2000.0, 3000.0, 4000.0)
    ]
    assert batches == [ids[:25], ids[25:50], ids[50:]]


def test_retry_order_uses_due_time_not_inbox_order_or_last_attempt(store):
    early_attempt, early_due = message_ids(2)
    inbox(store, [early_attempt, early_due])
    event(store, 1001.0, "stop")
    store.write_watch_state({
        "version": 2, "wake_at": {early_attempt: 1000.0, early_due: 1200.0},
        "wake_retries": {early_attempt: 4, early_due: 0}, "wake_last_at": 1200.0,
    })
    assert [row["id"] for row in wake.drain_once(store, 2000.0)] == [early_due, early_attempt]


@pytest.mark.parametrize("channel", ["watch", "hook"])
def test_unseen_priority_and_oldest_retries_progress_under_sustained_arrivals(store, channel):
    old = [f"old-{i:03d}" for i in range(80)]
    all_ids = list(old)
    old_set = set(old)
    inbox(store, all_ids)
    if channel == "watch":
        event(store, 1001.0, "stop")

    def attempt(now):
        if channel == "watch":
            return [row["id"] for row in wake.drain_once(store, now)]
        return noticed(event(store, now))

    for batch in range(4):
        assert attempt(1002.0 + batch) == old[25 * batch:25 * (batch + 1)]
    retried = set()
    for batch in range(14):
        all_ids.extend(f"incoming-{batch:03d}-{i:03d}" for i in range(30))
        inbox(store, all_ids)
        result = attempt(1065.0 + 6 * batch)
        assert len(result) == wake.NOTICE_LIMIT
        assert result[0].startswith("incoming-")
        retried.update(set(result) & old_set)
    assert retried == old_set


def test_debounced_back_to_back_batches_eventually_become_visible(store):
    ids = message_ids(60)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    seen = set()
    last_visible = None

    def monitor(now):
        nonlocal last_visible
        batch = [row["id"] for row in wake.drain_once(store, now)]
        if batch and (last_visible is None or now - last_visible >= 5.0):
            last_visible = now
            seen.update(batch)
        return batch

    assert monitor(1002.0) == ids[:25]
    assert monitor(1002.5) == ids[25:50]
    assert monitor(1003.0) == ids[50:]
    assert seen == set(ids[:25])  # Cursor dropped the next two notifications.
    assert monitor(1062.0) == ids[:25]
    assert monitor(1062.5) == []
    assert monitor(1067.2) == ids[25:50]
    assert monitor(1072.4) == ids[50:]
    assert seen == set(ids)
    assert set(row["id"] for row in store.pending(store.read_state())) == set(ids)
    wake.consume(store, ids)
    assert monitor(2000.0) == []


def test_configured_longer_debounce_spaces_retries(store, monkeypatch):
    monkeypatch.setenv("AGENT_BUS_CURSOR_DEBOUNCE_S", "12")
    ids = message_ids(50)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    assert len(wake.drain_once(store, 1002.0)) == 25
    assert len(wake.drain_once(store, 1002.5)) == 25
    assert len(wake.drain_once(store, 1062.0)) == 25
    assert wake.drain_once(store, 1073.0) == []
    assert [row["id"] for row in wake.drain_once(store, 1074.2)] == ids[25:]


def test_debounced_retries_progress_amid_back_to_back_fresh_arrivals(store):
    old = message_ids(80)
    all_ids = list(old)
    inbox(store, all_ids)
    event(store, 1001.0, "stop")
    seen = set()
    last_visible = None

    def monitor(now):
        nonlocal last_visible
        batch = [row["id"] for row in wake.drain_once(store, now)]
        if batch and (last_visible is None or now - last_visible >= 5.0):
            last_visible = now
            seen.update(batch)

    for batch in range(4):
        monitor(1002.0 + 0.5 * batch)
    assert seen == set(old[:25])
    for tick in range(220):
        all_ids.extend(f"stream-{tick:03d}-{i}" for i in range(5))
        inbox(store, all_ids)
        monitor(1065.0 + 0.5 * tick)
    assert set(old) <= seen


def test_rebind_replays_only_unconsumed_ids_into_new_conversation(store):
    first, second = message_ids(2)
    inbox(store, [first, second])
    assert noticed(event(store, 1001.0)) == [first, second]
    wake.consume(store, [first])
    command = (
        "python -m buslib.cursor_wake watch "
        f"--agent-id {store.agent_id} --state-dir {store.state_dir}"
    )
    assert noticed(event(store, 1002.0, conversation="replacement", command=command)) == [second]
    assert event(store, 1003.0, conversation=CONVERSATION) == {}
    assert noticed(event(store, 1004.0, conversation="replacement")) == []
    assert store.read_hook_state()["conversation_id"] == "replacement"
    assert noticed(event(store, 1005.0, conversation=CONVERSATION, command=command)) == [second]


def test_empty_rebind_invalidates_prior_conversation_attempts(store):
    ids = message_ids(1)
    inbox(store, ids)
    assert noticed(event(store, 1001.0)) == ids
    command = (
        "python -m buslib.cursor_wake watch "
        f"--agent-id {store.agent_id} --state-dir {store.state_dir}"
    )
    inbox(store, [])
    assert event(store, 1002.0, conversation="replacement", command=command) == {}
    assert store.read_hook_state()["conversation_id"] == "replacement"
    inbox(store, ids)
    assert noticed(event(store, 1003.0, conversation=CONVERSATION, command=command)) == ids


def test_legacy_flat_hook_marks_and_noticed_generation_are_not_confirmation(store):
    first, consumed_id = message_ids(2)
    inbox(store, [first, consumed_id])
    store.state_path.write_text(json.dumps({
        "seeded": True, "conversation_id": CONVERSATION, "phase": "stopped",
        "phase_at": 1000.0, "consumed": [consumed_id],
        "noticed_generation": f"legacy-turn|{first},{consumed_id}",
    }))
    legacy = json.dumps({first: 1000.0, consumed_id: 1000.0})
    store.hook_state_path.write_text(legacy)
    assert noticed(event(store, 1001.0)) == [first]
    assert store.hook_state_path.read_text() == legacy
    assert store.pending(store.read_state()) == [{"id": first, "thread": "thread", "from": "sender@peer"}]


def test_corrupt_legacy_timestamps_do_not_hide_pending_ids(store):
    ids = message_ids(3)
    inbox(store, ids)
    store.state_path.write_text(json.dumps({
        "seeded": True, "conversation_id": CONVERSATION, "phase": ["bad"],
        "phase_at": float("inf"), "consumed": [],
        "wake_at": {ids[0]: float("nan"), ids[1]: True, ids[2]: -1},
        "wake_retries": {ids[0]: True, ids[1]: -5},
    }))
    store.hook_state_path.write_text(json.dumps({message_id: 9999 for message_id in ids}))
    assert [row["id"] for row in wake.drain_once(store, 1001.0)] == ids
    assert noticed(event(store, 1002.0)) == ids


def test_future_attempt_and_heartbeat_timestamps_recover_from_clock_rollback(store):
    ids = message_ids(1)
    inbox(store, ids)
    state = store.read_state()
    state.update(phase="running", phase_at=9000.0, wake_last_at=9000.0)
    state["wake_at"][ids[0]] = 9000.0
    state["wake_retries"][ids[0]] = wake.MAX_RETRY_EXP
    store.write_state(state)
    store.write_hook_state({
        "version": 2, "conversation_id": CONVERSATION,
        "hook_at": {ids[0]: 9000.0}, "hook_retries": {ids[0]: wake.MAX_RETRY_EXP},
    })
    assert [row["id"] for row in wake.drain_once(store, 1000.0)] == ids
    assert noticed(event(store, 1001.0)) == ids


@pytest.mark.parametrize("fail_at", ["write", "flush"])
def test_stdout_failure_leaves_attempt_pending_and_retries(store, fail_at):
    ids = message_ids(1)
    inbox(store, ids)
    event(store, 1001.0, "stop")

    class BrokenOutput:
        written = ""

        def write(self, text):
            self.written += text
            if fail_at == "write":
                raise OSError("write failed")
            return len(text)

        def flush(self):
            if fail_at == "flush":
                raise OSError("flush failed")

    output = BrokenOutput()
    with patch.object(wake.sys, "stdout", output), pytest.raises(OSError):
        wake.drain_once(store, 1002.0)
    assert ids[0] in output.written
    assert store.read_watch_state()["wake_at"][ids[0]] == 1002.0
    assert store.pending(store.read_state())
    assert wake.drain_once(store, 1061.999) == []
    assert [row["id"] for row in wake.drain_once(store, 1062.0)] == ids


def test_state_write_failure_after_atomic_replace_is_recoverable(store):
    ids = message_ids(1)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    write_state = store.write_watch_state

    def replaced_then_failed(data):
        write_state(data)
        raise OSError("failed after replace")

    with patch.object(store, "write_watch_state", side_effect=replaced_then_failed), \
            patch.object(wake, "_emit") as emit:
        with pytest.raises(OSError):
            wake.drain_once(store, 1002.0)
    emit.assert_not_called()
    assert store.pending(store.read_state())
    assert wake.drain_once(store, 1061.999) == []
    assert [row["id"] for row in wake.drain_once(store, 1062.0)] == ids


def test_process_crash_after_claim_is_recovered_by_restarted_watcher(store):
    ids = message_ids(1)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    script = """
import os
import sys
from pathlib import Path
from buslib import cursor_wake as wake
store = wake.Store("test-agent", Path(sys.argv[1]))
def crash(*args):
    os._exit(73)
wake._emit = crash
wake.drain_once(store, 1002.0)
"""
    proc = subprocess.run(
        [sys.executable, "-c", script, str(store.state_dir)],
        env=os.environ.copy(), capture_output=True, timeout=10, check=False,
    )
    assert proc.returncode == 73, proc.stderr.decode()
    restarted = wake.Store(store.agent_id, store.state_dir)
    assert restarted.read_watch_state()["wake_at"][ids[0]] == 1002.0
    assert restarted.pending(restarted.read_state())
    assert wake.drain_once(restarted, 1061.999) == []
    assert [row["id"] for row in wake.drain_once(restarted, 1062.0)] == ids


def test_hook_output_failure_is_retried_without_claiming_delivery(store):
    ids = message_ids(1)
    inbox(store, ids)

    class BrokenFirstWrite:
        calls = 0
        fallback = ""

        def write(self, text):
            self.calls += 1
            if self.calls == 1:
                raise OSError("hook output lost")
            self.fallback += text
            return len(text)

    output = BrokenFirstWrite()
    payload = json.dumps({"hook_event_name": "postToolUse", "conversation_id": CONVERSATION})
    clock = SimpleNamespace(time=lambda: 1001.0, strftime=time.strftime)
    with patch.object(wake, "time", clock), patch.object(wake.sys, "stdin", StringIO(payload)), \
            patch.object(wake.sys, "stdout", output):
        wake.hook_main(store)
    assert output.fallback == "{}"
    assert store.pending(store.read_state())
    assert noticed(event(store, 1061.0)) == ids


def test_concurrent_watchers_claim_each_id_once_per_attempt(store):
    ids = message_ids(60)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    with patch.object(wake, "_emit") as emit, ThreadPoolExecutor(max_workers=8) as pool:
        batches = list(pool.map(lambda _: wake.drain_once(store, 1002.0), range(8)))
    claimed = [row["id"] for batch in batches for row in batch]
    assert len(claimed) == len(set(claimed)) == len(ids)
    assert set(claimed) == set(ids)
    assert sorted(len(batch) for batch in batches if batch) == [10, 25, 25]
    assert emit.call_count == 3


def test_blocked_stdout_does_not_hold_lock_or_undo_concurrent_consume(store):
    ids = message_ids(1)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    entered, release = Event(), Event()

    def blocked_emit(_store, _rows):
        entered.set()
        assert release.wait(5)

    with patch.object(wake, "_emit", side_effect=blocked_emit), ThreadPoolExecutor(max_workers=3) as pool:
        first = pool.submit(wake.drain_once, store, 1002.0)
        try:
            assert entered.wait(1)
            assert pool.submit(wake.drain_once, store, 1002.0).result(timeout=1) == []
            pool.submit(wake.consume, store, ids).result(timeout=1)
        finally:
            release.set()
        assert [row["id"] for row in first.result(timeout=2)] == ids
    assert store.pending(store.read_state()) == []
    assert wake.drain_once(store, 2000.0) == []


def test_consume_is_authoritative_even_if_attempt_cleanup_fails(store):
    ids = message_ids(1)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    assert [row["id"] for row in wake.drain_once(store, 1002.0)] == ids
    with patch.object(store, "write_watch_state", side_effect=OSError("cleanup failed")):
        with pytest.raises(OSError):
            wake.consume(store, ids)
    assert ids[0] in store.read_state()["consumed"]
    assert wake.drain_once(store, 2000.0) == []
    wake.consume(store, ids)
    assert ids[0] not in store.read_watch_state()["wake_at"]
