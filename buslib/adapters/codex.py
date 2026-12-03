"""Deliver message pointers to an existing Codex thread."""

from __future__ import annotations

import uuid
from typing import Any

from .wake import WakeBusCommand, format_wake_prompt


def codex_thread_id(value: str) -> str:
    try:
        return str(uuid.UUID(value))
    except ValueError:
        raise SystemExit("error: Codex --session-id must be a thread UUID") from None


class CodexAdapter:
    def __init__(self, session_id: str, cwd: str, remote: str | None = None):
        self.session_id = codex_thread_id(session_id)
        self.cwd = cwd
        self.remote = remote
        try:
            from .codex_rpc import deliver
        except ModuleNotFoundError as exc:
            if not exc.name or exc.name.split(".")[0] != "websockets":
                raise
            raise SystemExit("error: install the agent-bus dependencies to enable Codex delivery") from exc
        self.deliver = deliver

        # Codex's server can have a different cwd and environment from the notifier.
        self.wake_bus = WakeBusCommand()

    @property
    def bus_command(self) -> list[str]:
        return self.wake_bus.command()

    def inject(self, message: dict[str, Any]) -> None:
        message_id = message["message_id"]
        agent_id = message["to_agent"]
        prompt = format_wake_prompt(self.wake_bus.command(), message)
        method, turn_id = self.deliver(self.session_id, message_id, prompt, remote=self.remote, cwd=self.cwd)
        if method == "turn/steer":
            print(f"[codex {agent_id}] steered {message_id} into turn {turn_id}", flush=True)
        else:
            print(f"[codex {agent_id}] accepted {message_id} via turn/start ({turn_id})", flush=True)
