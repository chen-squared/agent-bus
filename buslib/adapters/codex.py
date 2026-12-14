"""Deliver message pointers to an existing Codex thread."""

from __future__ import annotations

import os
import uuid
from pathlib import Path
from typing import Any

from .wake import WakeBusCommand, format_wake_prompt


def desktop_socket_path() -> Path:
    home = Path(os.environ.get("CODEX_HOME") or "~/.codex").expanduser().absolute()
    return home / "agent-viewer" / "desktop.sock"


def codex_remote(value: str | None) -> str | None:
    # Keep the stable path in the binding. Codex may retarget the symlink on restart.
    return f"unix://{desktop_socket_path()}" if value == "desktop" else value


def codex_thread_id(value: str) -> str:
    try:
        return str(uuid.UUID(value))
    except ValueError:
        raise SystemExit("error: Codex --session-id must be a thread UUID") from None


class CodexAdapter:
    def __init__(self, session_id: str, cwd: str, remote: str | None = None):
        self.session_id = codex_thread_id(session_id)
        self.cwd = cwd
        self.remote = codex_remote(remote)
        try:
            from .codex_rpc import deliver, verify_thread
        except ModuleNotFoundError as exc:
            if not exc.name or exc.name.split(".")[0] != "websockets":
                raise
            raise SystemExit("error: install the agent-bus dependencies to enable Codex delivery") from exc
        self.deliver = deliver
        self.verify_thread = verify_thread

        # Codex's server can have a different cwd and environment from the notifier.
        self.wake_bus = WakeBusCommand()

    def probe(self) -> dict[str, Any]:
        status = self.verify_thread(self.session_id, remote=self.remote, cwd=self.cwd)
        return {"ok": True, "session_id": self.session_id, "status": status}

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
