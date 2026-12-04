"""Failures that must not permanently hide pending Cursor notifications."""

import re
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from buslib import cursor_wake as wake


@pytest.fixture
def store(tmp_path):
    store = wake.Store("test-agent", tmp_path)
    store.initialize()
    state = store.read_state()
    state.update(conversation_id="conversation", phase="running", phase_at=1000.0)
    store.write_state(state)
    return store


def insert(store, ids):
    store.inbox.write_text("".join(f"{message_id} thread sender@peer\n" for message_id in ids))


def post(store, timestamp, name="postToolUse"):
    clock = SimpleNamespace(time=lambda: timestamp, strftime=time.strftime)
    with patch.object(wake, "time", clock):
        return wake.hook(store, {"hook_event_name": name, "conversation_id": "conversation"})


def delivered(output):
    return re.findall(r"^- (\S+) thread ", output.get("additional_context", ""), re.MULTILINE)


def test_stopped_state_does_not_prove_a_long_first_tool_received_idle_wake(store):
    state = store.read_state()
    state["phase"] = "stopped"
    store.write_state(state)
    insert(store, ["message-1"])
    assert [row["id"] for row in wake.drain_once(store, now=1001)] == ["message-1"]
    assert delivered(post(store, 1062)) == ["message-1"]


def test_stop_between_fallback_and_hook_cannot_suppress_insertion(store):
    insert(store, ["message-1"])
    assert [row["id"] for row in wake.drain_once(store, now=1061)] == ["message-1"]
    post(store, 1061.5, "stop")
    assert delivered(post(store, 1062)) == ["message-1"]


def test_lost_hook_output_retries_even_during_an_active_turn(store):
    insert(store, ["message-1"])
    assert delivered(post(store, 1001)) == ["message-1"]
    for now in range(1011, 1061, 10):
        assert delivered(post(store, now)) == []
    assert delivered(post(store, 1061)) == ["message-1"]


def test_dropped_idle_batch_does_not_hide_unattempted_hook_messages(store):
    state = store.read_state()
    state["phase"] = "stopped"
    store.write_state(state)
    ids = [f"message-{i:03d}" for i in range(40)]
    insert(store, ids)
    assert len(wake.drain_once(store, now=1001)) == 25
    assert len(wake.drain_once(store, now=1001.5)) == 15
    # Pretend the terminal monitor debounced the second wake.
    seen = delivered(post(store, 1002)) + delivered(post(store, 1003))
    assert set(seen) == set(ids)


def test_oldest_due_retries_make_progress_under_sparse_polling(store):
    state = store.read_state()
    state["phase"] = "stopped"
    store.write_state(state)
    ids = [f"message-{i:03d}" for i in range(50)]
    insert(store, ids)
    assert len(wake.drain_once(store, now=1001)) == 25
    assert len(wake.drain_once(store, now=1002)) == 25
    first = wake.drain_once(store, now=2000)
    second = wake.drain_once(store, now=3000)
    assert {row["id"] for row in first + second} == set(ids)


def test_sustained_new_arrivals_do_not_starve_any_old_watcher_retry(store):
    state = store.read_state()
    state["phase"] = "stopped"
    store.write_state(state)
    old = [f"old-{i:03d}" for i in range(50)]
    fresh = []
    seen = set()
    insert(store, old)
    with patch.object(wake, "_emit"):
        wake.drain_once(store, now=1001)
        wake.drain_once(store, now=1002)
        for i in range(50):
            fresh.extend(f"fresh-{i:03d}-{j:02d}" for j in range(24))
            insert(store, old + fresh)
            rows = wake.drain_once(store, now=2000 + i * 1000)
            seen.update(row["id"] for row in rows if row["id"] in old)
    assert seen == set(old)


def test_sustained_new_arrivals_do_not_starve_any_old_hook_retry(store):
    old = [f"old-{i:03d}" for i in range(50)]
    fresh = []
    seen = set()
    insert(store, old)
    post(store, 1001)
    post(store, 1002)
    for i in range(50):
        fresh.extend(f"fresh-{i:03d}-{j:02d}" for j in range(24))
        insert(store, old + fresh)
        rows = delivered(post(store, 2000 + i * 1000))
        seen.update(message_id for message_id in rows if message_id in old)
    assert seen == set(old)


def test_debounced_watcher_eventually_exposes_every_batch(store):
    state = store.read_state()
    state["phase"] = "stopped"
    store.write_state(state)
    ids = [f"message-{i:03d}" for i in range(50)]
    insert(store, ids)

    class EndSimulation(BaseException):
        pass

    class Clock:
        current = 1000.0
        strftime = staticmethod(time.strftime)

        def time(self):
            return self.current

        def monotonic(self):
            return self.current

        def sleep(self, interval):
            self.current += interval
            if self.current > 2000:
                raise EndSimulation()

    clock = Clock()
    visible = set()
    last_notice = float("-inf")

    def monitored_emit(_store, rows):
        nonlocal last_notice
        # Cursor's monitored-output notification has a five-second debounce.
        if clock.current - last_notice >= 5:
            visible.update(row["id"] for row in rows)
            last_notice = clock.current

    with patch.object(wake, "time", clock), patch.object(wake, "_emit", monitored_emit):
        with pytest.raises(EndSimulation):
            wake.watch(store)
    assert visible == set(ids)


def test_legacy_watcher_marks_cannot_suppress_first_hook_after_upgrade(store):
    insert(store, ["message-1"])
    state = store.read_state()
    state["phase"] = "stopped"
    state["wake_at"]["message-1"] = 1001.0
    store.write_state(state)
    # 25134de wrote both real hook attempts and watcher wakes in this format.
    store.hook_state_path.write_text('{"message-1": 1001.0}')
    assert delivered(post(store, 1002)) == ["message-1"]


def test_rebinding_a_conversation_replays_unconsumed_message(store):
    insert(store, ["message-1"])
    assert delivered(post(store, 1001)) == ["message-1"]
    clock = SimpleNamespace(time=lambda: 1002.0, strftime=time.strftime)
    with patch.object(wake, "time", clock):
        result = wake.hook(store, {
            "hook_event_name": "postToolUse",
            "conversation_id": "replacement-conversation",
            "tool_input": {
                "command": (
                    "python -m buslib.cursor_wake watch "
                    f"--agent-id {store.agent_id} --state-dir {store.state_dir}"
                )
            },
        })
    assert delivered(result) == ["message-1"]


def test_blocked_watcher_output_does_not_block_consume(store):
    insert(store, ["message-1"])
    entered, release = Event(), Event()

    def blocked_emit(_store, _rows):
        entered.set()
        assert release.wait(5)

    with patch.object(wake, "_emit", side_effect=blocked_emit):
        with ThreadPoolExecutor(max_workers=2) as pool:
            watch = pool.submit(wake.drain_once, store, 1061)
            assert entered.wait(1)
            consume = pool.submit(wake.consume, store, ["message-1"])
            try:
                consume.result(timeout=1)
            finally:
                release.set()
            watch.result(timeout=2)
    assert store.pending(store.read_state()) == []
