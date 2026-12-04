"""Regression tests for Cursor's watcher and post-tool delivery paths."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import re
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


def event(store, timestamp, name="postToolUse", conversation=CONVERSATION):
    clock = SimpleNamespace(time=lambda: timestamp, strftime=time.strftime)
    with patch.object(wake, "time", clock):
        return wake.hook(store, {"hook_event_name": name, "conversation_id": conversation})


def noticed(result):
    return re.findall(r"^- (\S+) thread ", result.get("additional_context", ""), re.MULTILINE)


def legacy_wake(store, now):
    """Run the pre-upgrade watcher's state transition, without printing."""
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
        state.pop("wake_retries", None)
        store.write_state(state)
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
    assert noticed(event(store, 1063.0)) == []
    assert wake.drain_once(store, now=1123.0) == []
    assert [row["id"] for row in wake.drain_once(store, now=1182.0)] == ids
    wake.consume(store, ids)
    assert wake.drain_once(store, now=1423.0) == []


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


def test_new_idle_watcher_and_hook_do_not_repeat(store):
    ids = message_ids(2)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    assert [row["id"] for row in wake.drain_once(store, now=1002.0)] == ids
    assert noticed(event(store, 1003.0)) == []


def test_legacy_idle_watcher_and_hook_do_not_repeat(store):
    ids = message_ids(2)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    assert legacy_wake(store, 1002.0) == ids
    assert noticed(event(store, 1003.0)) == []


def test_legacy_idle_backlog_is_seeded_across_multiple_hook_batches(store):
    ids = message_ids(60)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    assert legacy_wake(store, 1002.0) == ids[:25]
    assert legacy_wake(store, 1003.0) == ids[25:50]

    assert noticed(event(store, 1004.0)) == ids[50:]
    assert noticed(event(store, 1005.0)) == []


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
    assert legacy_wake(store, 1062.0) == ids
    assert noticed(event(store, 1063.0)) == []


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


def test_watcher_state_write_failure_can_repeat_but_not_lose_message(store, capsys):
    ids = message_ids(1)
    inbox(store, ids)
    event(store, 1001.0, "stop")
    with patch.object(store, "write_state", side_effect=OSError("interrupted")):
        with pytest.raises(OSError):
            wake.drain_once(store, now=1002.0)
    assert ids[0] in capsys.readouterr().out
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
