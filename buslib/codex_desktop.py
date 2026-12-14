"""Open the official desktop with a private shared Codex App Server."""

from __future__ import annotations

import argparse
import os
import shlex
import subprocess
import sys

from .adapters.base import AdapterError
from .adapters.codex import codex_thread_id
from .desktop_host import desktop_socket_path, start_desktop


def cmd_codex_desktop(args: argparse.Namespace) -> int:
    if args.agent_viewer is not None:
        print("--agent-viewer is obsolete. Using the built-in desktop launcher.", file=sys.stderr)
    session = args.session_id or os.environ.get("CODEX_THREAD_ID")
    thread_id = codex_thread_id(session) if session else None
    app, socket_path = start_desktop(args)
    if thread_id:
        from .adapters.codex_rpc import wait_for_thread

        try:
            # A deep link can show the history without loading the thread.
            wait_for_thread(thread_id, socket_path, resume=True)
            if sys.platform == "darwin":
                subprocess.run(
                    ["/usr/bin/open", "-a", str(app), "-u", f"codex://threads/{thread_id}"],
                    check=True, timeout=10,
                )
        except (AdapterError, OSError, subprocess.SubprocessError) as exc:
            raise SystemExit(f"Desktop started, but could not open thread {thread_id}. {exc}") from None

    remote = shlex.quote(f"unix://{socket_path}")
    binding = "desktop" if socket_path == desktop_socket_path() else remote
    print(f"Desktop App Server at {socket_path}")
    print(f"Use --codex-remote {binding} with agent-bus up.")
    if thread_id:
        print(f"codex resume --remote {remote} {thread_id}")
    else:
        print(f"codex --remote {remote}")
    return 0
