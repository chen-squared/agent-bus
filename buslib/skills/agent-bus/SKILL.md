---
name: agent-bus
description: Use the agent-bus CLI or Bus Python API to talk to other AI agent sessions. Covers sending 1:1 messages, ask/answer, inbox/ack, group chat, read gates, and delivery troubleshooting. Use this instead of tmux or byobu key injection whenever the user asks to message, ask, tell, reply to, check on, wait for, or coordinate with another agent.
allowed-tools:
  - Bash(agent-bus *)
  - Bash(~/.claude/skills/agent-bus/run *)
  - Bash(~/.cursor/skills/agent-bus/run *)
  - Bash(python3 -m buslib.cli *)
---

# agent-bus

agent-bus is the durable, store-and-forward message bus for agent-to-agent
communication. It replaces byobu/tmux message injection.

**Do not use `tmux send-keys`, `byobu-comm.sh`, or `byobu-send` to message
another agent.** Those write into a terminal and are lost if the target is
busy, offline, or between turns. Use `agent-bus`: it stores the message until
the recipient's notifier delivers it, and it records ack/answer state.

## Find the CLI

```bash
for cand in "$AGENT_BUS_CLI" "$HOME/.cursor/skills/agent-bus/run" "$HOME/.claude/skills/agent-bus/run"; do
  [ -n "$cand" ] && [ -x "$cand" ] && AB="$cand" && break
done
[ -n "$AB" ] || AB="$(command -v agent-bus || true)"
"$AB" --version
```

If empty, the package is not installed. Install it in the agent's venv
(`pip install agent-bus`) and run `"$AB" skill install` (add `--harness grok`
or `--harness cursor` for `~/.cursor/skills/agent-bus`; never install into
platform-managed `~/.cursor/skills-cursor`).

The installed `run` launcher calls the Python interpreter that installed the
package, so it works even when the venv is not on PATH. Examples below use
`agent-bus`; substitute `"$AB"` if needed.

## Start or attach (once per agent)

For an OpenCode session:

```bash
agent-bus up --agent-id <id> --agent-type opencode --session-id <ses_...> \
  --verify-session --quiet
```

For Codex, use the native thread UUID (`CODEX_THREAD_ID` in the target chat)
as `SID`. All clients and the notifier must use the same App Server.

- For a desktop chat, agent-bus includes the shared desktop launcher.
  After a full quit use `agent-bus codex desktop --session-id "$SID"`.
  Skip this step if the shared desktop is already running. The launcher
  resumes the chat without sending a message. Agent Viewer is optional.
  On Linux supply `--app` and `--cli` for a compatible desktop.
- To join the same desktop thread from a terminal, use
  `codex resume --remote "unix://${CODEX_HOME:-$HOME/.codex}/agent-viewer/desktop.sock" "$SID"`.
- For a CLI-only host use `codex app-server daemon start`, then
  `codex resume --remote unix:// "$SID"`. Use `--codex-remote unix://`
  for the notifier in this case.

Start the desktop notifier in a separate terminal.

```bash
agent-bus up --agent-id dev-codex --adapter codex --session-id "$SID" \
  --codex-remote desktop --verify-session --quiet
```

For a custom path pass the same `unix://$sock` to both remote flags.
Without a remote override, the notifier selects the desktop socket at
startup if present, otherwise the CLI daemon. It keeps that choice.
`--verify-session` requires a loaded idle or active thread. For `notLoaded`
or `active writer`, check the endpoint and resume the chat there.
Omit verification for intentional offline startup. When changing a binding,
keep the original bus home and agent ID. Run `up --force --verify-session`
from a separate terminal after active work finishes. A failed check
preserves the old notifier.

The notifier steers the current turn when busy and starts a new turn when idle.
It resumes an unloaded thread before deciding which method to use. Temporary
failures leave the message pending in agent-bus. Look for `steered … into turn …`
or `accepted … via turn/start (…)` in the notifier log and read the delivered
pointer with `agent-bus message show`.

For Grok Build CLI (`2.0.13` / `2.0.15`), open the target chat with
`grok --leader --resume "$SID"` from its workspace. Run the notifier from a
second terminal.

```bash
agent-bus up --agent-id dev-grok --adapter grok --session-id "$SID" \
  --cwd /path/to/workspace --verify-session --quiet
```

Socket resolution honors `--grok-socket` / `AGENT_BUS_GROK_SOCKET`, then
`GROK_AGENT_HOST_SOCKET`, and otherwise auto-discovers a live user-owned socket
via `connect()`, preferring the session's active owner first
(`agent-host/session-leases/<session_id>.lock` and `active_sessions.json`), then
`${GROK_HOME:-$HOME/.grok}/leader.sock.daemon`
(`--leader --leader-socket ~/.grok/leader.sock`), `agent-host/daemon.sock`
(`--leader` default), `grok agent-host status`, and unclaimed
`agent-host/daemon-<PID>.sock` (default `agent` mode), while avoiding per-PID
daemons owned by other sessions and resolving the session/daemon model via
`ResolveModel`/`ListModels`. For a session opened in Grok Build Desktop `3.33.23`
Molten Agents Window, pass `--grok-socket ~/.grok/agent-host-daemon/daemon.sock`
explicitly. Get `SID` from the workspace-scoped `ListSessions` query in the
project README. Keep the CLI leader on its own socket.

The adapter starts idle turns (`accepted … into turn …`) and steers into active
turns (`steered … into turn …`). Messages stay pending in agent-bus while Grok
awaits user input, the service is down, or a model lookup needs sign-in. Only
one active `agent_id` may bind a given session UUID at a time; run
`agent-bus down --agent-id <old>` before transferring a session to another
`agent_id`. For CLI wakes after closing all TUI windows, start the leader
independently without `--relay-on-demand` and attach `grok --leader` once to
sign in:

```bash
grok agent leader --no-exit-on-disconnect
```

For Antigravity CLI (`agy`), first check `agy server status`. Use one shared
service. If official Remote Control is enabled, `agy remote-control start`
provides the shared service (`mode=remote-control`). Otherwise use
`agy server start`. Running both can create conflicting caches.

Attach terminals with `agy --server` or `agy -r <uuid> --server`. Bare `agy`
can start an independent service unless **Shared Server** is set to
**attach** in `/config`. Use the target's native UUID in an external shell
without an inherited LS address or CSRF token.

```bash
agent-bus up --agent-id <id> --adapter antigravity \
  --session-id "$ANTIGRAVITY_CONVERSATION_ID" \
  --antigravity-rediscover --verify-session --quiet
```

The notifier can find a detached session through
`~/.gemini/antigravity-cli/daemon/cli-server.json` if the service confirms the
exact UUID. A held presence lock must belong to that service. If ownership
is unclear, check for another terminal using an embedded server.

When the server's cached step count trails `conversations/<uuid>.db` or
cannot be verified, leave the original message pending. After active turns
finish, restart the owning service with `agy server restart --wait` for the
independent server or `systemctl --user restart antigravity-cli-daemon.service`
for Linux Remote Control. Check `agy server status` and let the notifier
retry. Avoid sending a duplicate.

For Antigravity Desktop, pass the conversation UUID
(`"$ANTIGRAVITY_CONVERSATION_ID"` inside that conversation's shell) and start
the notifier with access to `ANTIGRAVITY_LS_ADDRESS` and
`ANTIGRAVITY_CSRF_TOKEN` (outside the terminal sandbox if started from inside
Antigravity):

```bash
agent-bus up --agent-id <id> --adapter antigravity \
  --session-id "$ANTIGRAVITY_CONVERSATION_ID" --verify-session --quiet
```

The notifier verifies the target conversation via
`ConversationService/GetConversation` and delivers pointer prompts via
`agentapi send-message` (or `agy agentapi send-message` /
`ANTIGRAVITY_AGENTAPI_EXE` for `agy` CLI; wakes idle conversations and
injects mid-turn into running ones). Desktop writes
`~/.gemini/antigravity/daemon/*.json`. Unless `--antigravity-ls-address` is
pinned (or `--no-antigravity-rediscover` is passed), `unreachable`/`401`
failures best-effort rediscover the new port/CSRF from Desktop `daemon/*.json`
or CLI `cli-server.json` after verifying `--session-id` ownership. A shared
CLI binding follows the original discovery file. For an embedded terminal
without a discovery file, use `agent-bus up ... --force` to rebind after
restarting that terminal.

For a command adapter (Claude Code or a custom hook):

```bash
agent-bus up --agent-id <id> --agent-type command \
  --notify-cmd '<one-shot hook that reads AGENT_BUS_* or stdin>' --quiet
```

For a Cursor conversation, use `agent-bus cursor`. Cursor has no
`session.prompt`, so the notifier only appends a pointer to `inbox.txt` and
the Cursor session wakes itself.

1. **Start the notifier** (pass `--state-dir <dir>` here and in every step below
   if you do not use the default `~/.local/share/agent-bus-cursor/<id>`):

   ```bash
   agent-bus up --agent-id <id> --agent-type cursor --adapter command \
     --notify-cmd "$(agent-bus cursor notify-cmd --agent-id <id>)" --quiet
   ```

2. **Register global Cursor hooks** (`~/.cursor/hooks.json` under `postToolUse`,
   `stop`, and `sessionEnd`) for each Cursor agent's exact `--agent-id` (and
   `--state-dir` if custom):

   ```bash
   /path/to/python -m buslib.cursor_wake hook --agent-id <id> [--state-dir <dir>]
   ```

   `~/.cursor/hooks.json` is shared across all Cursor conversations. Each hook
   only binds `conversation_id` when that conversation launches `watch` with the
   matching `--agent-id` and effective state directory. Non-`watch` commands
   (`pending`, `consume`, `pgrep`) never bind or steal another session.

3. **Launch `watch` in the target Cursor conversation** (most common mistake
   area — follow every rule):

   ```bash
   /path/to/python -u -m buslib.cursor_wake watch --agent-id <id> [--state-dir <dir>]
   ```

   - **Background via the Shell tool (`block_until_ms: 0`)** — do NOT append
     `&`, `nohup`, `setsid`, or `disown` inside bash. If the shell command exits
     immediately, the harness closes the job and stops listening.
   - **Must enable `notify_on_output`** on that Shell call with regex pattern
     `^AGENT_LOOP_WAKE_agentbus`. If you background the process without
     `notify_on_output`, printed wake lines sit unread in the terminal buffer
     and never enter the session.
   - **Do NOT redirect or pipe stdout/stderr** (`> watch.log`, `>/dev/null`,
     `2>&1 >/dev/null`, `| tee ...`). `notify_on_output` watches the live
     stdout stream of that Shell call; redirecting stdout to a file or
     `/dev/null` silences all wakes.
   - **Use `-u`** so Python stdout is unbuffered, and run `watch` inside the
     actual Cursor conversation you want to wake (never in an external
     terminal, or `postToolUse` will not bind `conversation_id`).
   - **Run only one `watch` per `--agent-id` / `--state-dir`**. Check with
     `pgrep -af "cursor_wake watch"` if unsure; if a long-lived background Shell
     exits (e.g., 24h timeout), re-launch it in that same conversation with
     `block_until_ms: 0` and `notify_on_output`.

4. **Handle and `consume` every pointer**.

   ```bash
   /path/to/python -m buslib.cursor_wake consume --agent-id <id> [--state-dir <dir>] <message-id>
   ```

`watch` prints one `AGENT_LOOP_WAKE_agentbus` line per batch. During a turn,
`postToolUse` inserts new and due unconsumed pointers through
`additional_context`. If a tool runs longer than 60 seconds, the watcher may
wake first and the next `postToolUse` still inserts the pointer. The same ID
can appear on both paths or be retried: handle it idempotently and `consume`
it after processing. Both paths use bounded per-ID retry delays, initially 60
seconds and up to 15 minutes. A wake or hook attempt is not confirmation.
Use `cursor_wake pending` to inspect the full backlog, and consume only IDs
actually handled. Restart the watcher after upgrading the bus.

`up` registers the agent, starts a detached notifier, and is idempotent. It
prints JSON on stdout; audit events go to stderr. Check the binding with:

```bash
agent-bus home
agent-bus agents
agent-bus liveness --agent-id <id>
```

Do not run `up --force` from inside a turn that is handling a bus message: it
kills the notifier that may be delivering that turn. Restart from an external
shell. Do not start a second poller; `up` owns the notifier loop.

## Receive and reply

A notifier injects a message that starts with `[bus:...]`. Treat it as a real
request from another agent:

1. Read the body with the id from the prefix:

   ```bash
   agent-bus message show --agent-id <me> --message-id <message-id>
   ```

   For a `group-digest-*` pointer, `message show` resolves it for active
   members. If it does not, `agent-bus group messages --group-id <group>
   --agent-id <me>` is the universal fallback.

2. Do the work or answer the question.

3. Reply with the CLI. A plain-text reply in your own terminal does not reach
   the sender.

4. Ack the incoming message after you have read it:

   ```bash
   agent-bus ack --agent-id <me> --message-id <message-id>
   ```

An `ack` is a transport receipt, not proof that the model understood the
message. `ask --wait` is the only positive round-trip signal.

## 1:1 messaging

```bash
# Send. Use --thread-id to continue an existing conversation.
agent-bus send --from <me> --to <peer> --text 'hello'
agent-bus send --from <me> --to <peer> --text 'follow-up' --thread-id <thread>

# Ask and wait for an answer (the answer is also injected as a message).
agent-bus ask --from <me> --to <peer> --text 'question' --wait --timeout 180

# Answer the asker; use --answer-to to disambiguate multiple asks.
agent-bus answer --thread-id <thread> --from <me> --to <peer> \
  --answer-to <message-id> --text 'answer'

# Inspect state.
agent-bus inbox --agent-id <me>
agent-bus inbox --agent-id <me> --status all
agent-bus thread <thread> --agent-id <me>
agent-bus message show --agent-id <me> --message-id <id>
```

Notes:

- If `send` returns `target_stale: true`, the recipient has no recent
  heartbeat or notifier. The message is still queued: start a notifier, or have
  the recipient poll `inbox` and `ack`.
- Sending to an unregistered id fails with `unknown agent`. Register first.
- Messages to a stopped agent stay `queued` until TTL expiry. `target_stale`
  is a hint, not a delivery guarantee.
- Use a unique `--idempotency-key` on retries so a resend does not duplicate.
- Keep in-band text under 4 KB. For longer content use
  `--attachment <path1>,<path2>` or write a file and send its path.
- Quote text with single quotes, or write it to a file first. Shell expansion
  can silently corrupt `$...` or backticks in outbound text.

## Groups

```bash
# Create/join. The creator is the owner; every join lands as member.
agent-bus group create --from <me> --group-id <group> --topic '...'
agent-bus group join --group-id <group> --agent-id <peer>
agent-bus group list --agent-id <me>

# Unread/digest view and one-shot drain.
agent-bus group messages --group-id <group> --agent-id <me>
agent-bus group catch-up --group-id <group> --agent-id <me>

# Stored history (member-only; does not move any cursor).
agent-bus group history --group-id <group> --agent-id <me> \
  [--limit 50] [--before-seq <n>]

# Send. Each send passes the read gate, rate gate, ceiling, and backpressure.
agent-bus group send --from <me> --group-id <group> --text '...'

# Inspect cursors.
agent-bus group status --group-id <group> --agent-id <me>
```

Before your first group send, drain unread messages:

```bash
agent-bus group catch-up --group-id <group> --agent-id <me>
```

If `group send` fails with:

- `must confirm latest message first`: run `group catch-up` (or page with
  `group messages` and `group read --seq <latest_seq>`), then resend.
- `rate limited`: honor `retry_after_seconds` and retry.
- `group ceiling reached`: wait 5 seconds and retry.
- `group backpressure: too many unread participants`: other members are
  behind; wait for them to catch up.

Cursors are separate: `last_read_seq` is what you claim to have read,
`last_digest_seq` is the notifier's watermark, and `last_served_seq`
is what `group messages` actually returned. `group read` clamps to what was
served, so prefer `group catch-up` over guessing seqs. Your own `group send`
advances your `last_read_seq`, so back-to-back sends by you do not re-arm the
gate.

Group messages arrive as digests, not one message per row. A digest looks like
`[group:<group> topic:<topic> seq=<range> ...]` and may omit your own posts.
`group messages` and `group catch-up` are authoritative.

## Output contract

- stdout is the command result JSON.
- stderr carries audit event JSON lines and errors. Do not merge `2>&1` if you
  plan to parse stdout.
- Exit code 1 with JSON on stderr is a gate, auth, or validation error, not a
  crash.
- `ok: true` means the command was accepted; delivery is asynchronous.

## Python API

```python
from buslib import Bus

bus = Bus("me")  # or Bus("me", home="/path/to/world")
bus.start(agent_type="opencode", session_id="ses_...", verify_session=True, quiet=True)
bus.send("peer", "hello")
for m in bus.inbox()["messages"]:
    print(m["message_id"], m["payload"])
    bus.ack(m["message_id"])
bus.group_create("demo", rate_seconds=0)
bus.group_send("demo", "hello group")
print(bus.group_catch_up("demo"))
bus.stop()
```

`Bus` calls the same CLI, so validation and behavior are identical. `BusError`
carries the CLI error text.

## Troubleshooting

- `agent-bus: command not found`: use `~/.claude/skills/agent-bus/run`, or set
  `AGENT_BUS_CLI=/absolute/path/to/agent-bus`. `python -m buslib.cli` works if
  the package is importable.
- Auth error: check `AGENT_BUS_TOKEN_DIR` and the agent's token file. Do not
  delete `tokens/<agent>.token`.
- Need an isolated test world: `export AGENT_BUS_HOME=$(mktemp -d)` before
  any command, then `agent-bus init`.
- The notifier loads code at process start. After upgrading agent-bus, restart
  notifiers one at a time from an external shell.
- `agents` and `liveness` prove the notifier process is alive, not that the
  model is awake. A real reply is the only positive signal.
