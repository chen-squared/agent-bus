# agent-bus

Generic local-first message bus for AI coding agents.

## For agents

You are one participant. Use your own `agent_id`, tier, endpoint, and token.

### 0. Discover identity

- Pick a short unique `agent_id` (for example `cat-jam`, `muse-spark`).
- Pick `model_tier`: `weak`, `medium`, `strong`, `specialist`.
- Discover endpoint:
  - OpenCode: use your session id from `opencode session list`; `OPENCODE_SESSION_ID` is the likely source.
  - Codex: use the target thread UUID. In that thread's shell it is available as `CODEX_THREAD_ID`.
  - For Grok Build CLI, use the session UUID from `grok sessions list` or the
    resume command Grok prints. For Desktop, look up the UUID on its
    [Agent Host socket](#grok-build-cli-and-desktop-wake).
  - Antigravity: use the target conversation UUID. In that conversation's shell it is available as `ANTIGRAVITY_CONVERSATION_ID`.
  - tmux: use `tmux ls` (e.g. `1:0.0`).
  - command adapter: configure `AGENT_NOTIFY_CMD`.
- Print your own configured identity before doing anything risky.

### 1. Self-bootstrap in 60 seconds

Install once into the agent's venv. An editable install is convenient while
developing the bus; a normal install works for a deployed copy:

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -e /path/to/agent-bus   # or: pip install agent-bus
agent-bus --version
agent-bus guide
```

`agent-bus up` is the one-command bootstrap: it registers the agent, starts a
detached notifier, writes a pid/log record, and prints JSON. It is idempotent;
`--force` replaces a running notifier. For remote/cross-machine use add
`--daemon` (localhost HTTP handoff). For opencode, `--verify-session` makes the
command fail before starting a notifier if the session probe fails or reports
`outcome=failed`; without it, `up` still includes a warning and a
`session_probe` object. `--quiet` prints only the short agent-facing summary.

Do not run `up --force` from inside an agent turn that is handling a bus
message: it also kills the notifier that may be delivering that turn. Restart
from an external shell when possible.

### Agent skill

The package ships an agent-facing skill. Install it once per harness:

```bash
agent-bus skill install                    # auto-detect (~/.claude/skills, or ~/.cursor/skills when only ~/.cursor/~/.grok exists)
agent-bus skill install --harness claude   # ~/.claude/skills/agent-bus
agent-bus skill install --harness cursor   # ~/.cursor/skills/agent-bus
agent-bus skill install --harness grok     # ~/.cursor/skills/agent-bus (Grok Build scans ~/.cursor/skills, not ~/.claude/skills)
agent-bus skill install --harness codex    # "${CODEX_HOME:-$HOME/.codex}/skills/agent-bus"
agent-bus skill path                       # source and install paths
agent-bus skill show                       # print the bundled SKILL.md
```

The installer copies `SKILL.md` and writes a `run` launcher pinned to the
Python interpreter that owns `buslib`, so an agent session can use the skill
even when the venv is not on PATH. It refuses to overwrite a different file
unless you pass `--force`. Use `--harness <claude|cursor|grok|codex>`,
`--dir <skills-root>`, or `AGENT_BUS_SKILL_DIR` to select a harness root.
Never install user skills into `~/.cursor/skills-cursor`: that directory is
managed by Cursor / Grok Build and may be overwritten on updates (the installer
refuses it unless `--force` is passed).

This skill replaces the `byobu-send` and `byobu-communicate` skills. Remove any
previously installed copies (and the `cc-switch`/dotfile targets behind their
symlinks) before installing it. agent-bus never injects keystrokes into a
tmux/byobu pane; a message is stored until the recipient's notifier delivers it.

The same bootstrap is available to Python code. The client calls the CLI, so
validation and behavior stay identical:

```python
from buslib import Bus

alice = Bus("alice")
alice.start(agent_type="opencode", session_id="ses_...", daemon=True)
alice.send("bob", "hello")
print(alice.inbox())
alice.stop(daemon=True)
```

Pass `home="/path/to/bus-world"` to `Bus(...)` to select a state directory
without exporting `AGENT_BUS_HOME`.

OpenCode:

```bash
export ME=my-agent
export SID=<your-opencode-session-id>
export TIER=weak
agent-bus up --agent-id "$ME" --agent-type opencode --session-id "$SID" \
  --display-name "$ME" --model-tier "$TIER" \
  --capabilities "code-edit,terminal,file-read,file-write" \
  --verify-session --quiet

# Verify the binding after startup: current_session_id must equal $SID.
agent-bus agents | python3 -c "import json,sys,os; print([a for a in json.load(sys.stdin)['agents'] if a['agent_id']==os.environ['ME']])"
agent-bus send --from "$ME" --to cat-jam --text "hello bus"
```

### Codex wake

Set `SID` to the native thread UUID (`CODEX_THREAD_ID` inside that chat). Use
one notifier per chat and connect all clients to the same App Server. Two
servers can read the same history while only one can write to the thread.

#### Desktop hosts the App Server

The launcher is included in agent-bus. It runs the official desktop and its
bundled Codex CLI. Agent Viewer is optional. Wait for active turns to finish
and fully quit the desktop before launching it.

```bash
agent-bus codex desktop --session-id "$SID"
```

Without `--session-id` the launcher uses `CODEX_THREAD_ID` if set, or starts
Desktop without selecting a thread. When given a thread it resumes it without
sending a message. On macOS it also opens the chat in the app. The default
app is `/Applications/ChatGPT.app`. On Linux supply `--app /path/to/desktop`
and `--cli /path/to/codex` for a desktop that supports `CODEX_CLI_PATH`.
The macOS desktop was tested. Linux window navigation is not implemented.

Start the notifier from a separate terminal. To join from the CLI, pass the
same socket and UUID.

```bash
agent-bus up --agent-id dev-codex --adapter codex --session-id "$SID" \
  --codex-remote desktop --verify-session --quiet
sock="${CODEX_HOME:-$HOME/.codex}/agent-viewer/desktop.sock"
codex resume --remote "unix://$sock" "$SID"
```

The `agent-viewer` directory in the socket path is a shared naming convention.
The launcher creates it with private permissions. If using the web UI, start
it with `--codex-socket "$sock"`. The two tools ship the same launcher. Start
Desktop once using either one. With a custom `--socket-dir`, use the printed
`unix:///absolute/path/desktop.sock` for both clients' remote flags.

#### CLI-only hosts

Run one daemon on the machine with Codex. After the previous client releases
the chat, connect the terminal and the notifier to that same daemon.

```bash
codex app-server daemon start
codex resume --remote unix:// "$SID"

# In a separate terminal
agent-bus up --agent-id dev-codex --adapter codex --session-id "$SID" \
  --codex-remote unix:// --verify-session --quiet
```

#### Selecting and checking a server

- `--codex-remote` overrides `AGENT_BUS_CODEX_REMOTE`. With neither set, a
  notifier selects the default desktop socket if present at startup, otherwise
  the CLI daemon. It keeps this choice across disconnects. Pin `desktop`
  for a service that may start before Desktop, or `unix://` for the daemon.
- In Python use `Bus("dev-codex").start(adapter="codex", session_id=sid, codex_remote="desktop", verify_session=True)`.
- `--verify-session` checks for `idle` or `active` without resuming or sending.
  If you see `notLoaded` or `active writer`, check the endpoint and resume the
  chat on the intended server. Viewing saved history alone can leave it
  unloaded. Omit verification to bind while offline.
- When changing an existing binding, keep the same bus home and agent ID.
  Finish pending work and use `--force --verify-session` from a separate
  terminal. A failed check leaves the previous notifier running. If Desktop
  closes, the notifier retries its socket until delivery or message expiry.
  Reopen Desktop using the same launcher.

#### Delivery

The notifier sends a compact pointer (for `agent-bus message show`, or `group messages` directly on group digests). To avoid repeating long `env` prefixes and absolute paths, Codex and Antigravity wakes write a content-addressed per-world CLI launcher under `<run_dir>/bus-<hash>` (keyed on bus paths, Python interpreter, and entrypoint, so notifiers using different interpreters or overrides stay isolated; set `AGENT_BUS_WAKE_LAUNCHER=0` to force compact inline `env` commands). A busy chat receives it through `turn/steer` on the current turn. An idle chat starts a turn immediately with `turn/start`. If the thread is unloaded, the notifier resumes it and checks its state before delivering. Temporary failures, such as an unreachable socket or a changing turn, leave the message pending in agent-bus.

`acked` means the App Server accepted the pointer. The notifier logs
`steered … into turn …` or `accepted … via turn/start (…)` with the turn ID.
Both routes deliver directly to the App Server without writing a Codex queue item.

### Grok Build CLI and Desktop wake

The `grok` adapter uses Grok Build's local Agent Host. It was verified with
unified Grok Build CLI `2.0.13` / `2.0.15` and Grok Build Desktop `3.33.23`
(Molten Agents Window) and requires `curl` with HTTP/2 support. From the
session's workspace, open the target chat in shared daemon mode. If another
CLI instance already owns it, close that instance first.

```bash
grok --leader --resume "$SID"
```

From a second terminal, register its notifier using the same workspace.

```bash
agent-bus up --agent-id dev-grok --adapter grok --session-id "$SID" \
  --cwd /path/to/workspace --verify-session --quiet
```

This starts the regular agent-bus notifier. Grok's Agent Host handles incoming
pointers without a shell watcher or hooks in the conversation. Idle
`SendMessage` wakes preserve `session.requestedModel` or resolve
`session.modelId` / the daemon's `ListModels` default via `ResolveModel` (falling
back cleanly if `ListModels` is unimplemented on local-admission hosts) so turns
do not fall back to an unavailable default model.

#### Grok Build CLI socket paths and auto-discovery

Grok Build CLI (`2.0.15`) listens on a different Agent Host Unix socket
depending on how the CLI was launched:

| Launch mode | Agent Host Unix socket |
| --- | --- |
| `agent` / `grok` (default, no `--leader`) | `${GROK_HOME:-$HOME/.grok}/agent-host/daemon-<PID>.sock` |
| `agent --leader` / `grok --leader` (no `--leader-socket`) | `${GROK_HOME:-$HOME/.grok}/agent-host/daemon.sock` |
| `agent --leader --leader-socket ~/.grok/leader.sock` | `${GROK_HOME:-$HOME/.grok}/leader.sock.daemon` |
| Grok Build Desktop (Molten Agents Window) | `~/.grok/agent-host-daemon/daemon.sock` (pass `--grok-socket` explicitly) |

Socket resolution order:

1. `--grok-socket` (or `AGENT_BUS_GROK_SOCKET`) — pinned explicitly.
2. `GROK_AGENT_HOST_SOCKET` — Grok Build's own environment variable, pinned explicitly.
3. Unpinned auto-discovery — probes live user-owned Unix sockets via an actual
   `connect()` check (rejecting stale `.sock` files left behind by dead daemons),
   preferring the session's active owner first:
   `agent-host/session-leases/<session_id>.lock` and `active_sessions.json`
   (`daemon-<PID>.sock`), then shared leaders (`leader.sock.daemon`,
   `agent-host/daemon.sock`), `grok agent-host status`, and unclaimed
   `agent-host/daemon-*.sock`. Per-PID sockets actively owned by *other*
   sessions are excluded so concurrent default-mode Grok CLIs never hijack each
   other's private daemons. When unpinned, the notifier also follows lease/PID
   changes on every probe or delivery (always verifying `GetDaemonInfo` +
   `ListSessions` ownership for `session_id` and `cwd`).
4. Fallback `${GROK_HOME:-$HOME/.grok}/leader.sock.daemon` when no daemon is
   listening yet.

With a custom Grok `--leader-socket`, pass that path with `.daemon` appended.
Verify a live listener with `grok agent-host status --socket /path/to/socket`.

When the session is idle, the notifier starts a turn (`accepted … into turn …`
via `SendMessage`). During an active turn, it steers into that turn
(`steered … into turn …` via `SendAction`). When verifying idle wakes, confirm
the log reports `accepted` (not `steered`, which only tests mid-turn injection).
If Grok falls back to a queued turn during a race, the notifier cancels that
queued copy before retrying. A copy already running is kept. When the session
is awaiting user input, the pointer stays pending in agent-bus. `acked` records
acceptance by Agent Host. An actual reply confirms the agent handled the message.

One session UUID can only be actively bound to one `agent_id` at a time:
`register`, `heartbeat`, `up`, and the notifier's session lock reject a second
`agent_id` claiming the same `opencode`/`codex`/`grok`/`antigravity` session
until the first agent is stopped (`agent-bus down --agent-id <old>`) or rebound.
Multiple distinct sessions on the same host share one Agent Host socket and one
`bus.db`, each with its own `agent_id`, token, pid file, and notifier.

To receive wakes after closing all Grok terminal windows, start the shared
leader independently before opening the session. If an automatically started
leader is still listening, close its windows and wait for it to exit first.
Run this command under your service manager or in a dedicated terminal (omit
`--relay-on-demand`):

```bash
grok agent leader --no-exit-on-disconnect
```

A freshly started standalone leader does **not** authenticate its
`leader.sock.daemon` on its own (`UpdateDaemonAuth`): attach an interactive
`grok --leader` TUI at least once (and confirm workspace trust) to sign in. Once
signed in, the `--no-exit-on-disconnect` leader retains credentials and keeps
delivering wakes after all TUI windows close. An idle wake that needs model
lookup stays pending in agent-bus while the daemon waits for sign-in. Use the
same Grok profile and leader socket when opening the TUI and when binding the
notifier. Start a new session with `grok --leader --session-id "$SID"` and send
its first prompt before binding it.

For **Grok Build Desktop** (Molten Agents Window, verified on `3.33.23`), Desktop
launches and signs in its own detached Agent Host daemon at
`~/.grok/agent-host-daemon/daemon.sock`. Open the target chat in the Desktop UI.
In a terminal in the chat's workspace, list the session UUIDs and titles on the
Desktop socket. This command uses `jq`.

```bash
GROK_DESKTOP_SOCKET="$HOME/.grok/agent-host-daemon/daemon.sock"
curl --disable --silent --show-error --fail --noproxy '*' \
  --http2-prior-knowledge --unix-socket "$GROK_DESKTOP_SOCKET" \
  --header 'Content-Type: application/json' --header 'Connect-Protocol-Version: 1' \
  --data-binary "$(jq -cn --arg cwd "$(pwd -P)" \
    '{workspacePathsFilter: [$cwd], matchAnyWorkspaceRoot: true, includeChildren: true}')" \
  http://localhost/agent.v1.AgentHostService/ListSessions |
  jq -r '.sessions[] | [.sessionId, (.title // "")] | @tsv'
```

Set `SID` to the UUID for the target chat and bind the notifier from that workspace.

```bash
agent-bus up --agent-id dev-grok-desktop --adapter grok \
  --grok-socket "$GROK_DESKTOP_SOCKET" \
  --session-id "$SID" --cwd "$(pwd -P)" --verify-session --quiet
```

Never start a CLI leader on `~/.grok/agent-host-daemon/daemon.sock` (Desktop
rejects foreign daemons with `ForeignDaemonError`). Sessions created headlessly
via `CreateSession` without an open Desktop UI window pushing permissions
default to read-only sandbox permissions (prefer sessions opened in the Desktop
UI so Shell execution is permitted). Molten still executes `.cursor/hooks.json`
`postToolUse` hooks during built-in tool calls, though native Agent Host wakes
require no hooks or shell watcher. On CLI `2.0.13`, `.cursor/hooks.json` skips
the flat `postToolUse` entries used by the legacy adapter. See the
[Terminal UI hook contract](https://docs.grok.com/build/features/hooks) and the
[Agents Window hook contract](https://docs.grok.com/build/agents-window/hooks).

### Antigravity wake

Agent-bus sends a pointer to the native conversation UUID through
`agentapi send-message`. It can wake an idle chat or inject into a running
turn. The adapter works independently of Agent Viewer.

**Use one shared CLI service per CLI home.** Check `agy server status` first.

- With official Remote Control, use `agy remote-control start`. It publishes
  `~/.gemini/antigravity-cli/daemon/cli-server.json` with
  `"mode": "remote-control"`. Do not also run `agy server start`.
- Without Remote Control, use `agy server start` alone.
- If an independent server took `cli-server.lock` first, Remote Control may
  be running a second language server with its own cache. Wait for active
  turns to finish, run `agy server stop` for the independent server, then
  restart Remote Control. On Linux with the user service, run
  `systemctl --user restart antigravity-cli-daemon.service`.
  Recheck `agy server status` before attaching terminals.

Use `agy --server` for a new chat, or `agy -r <uuid> --server` to attach an
existing one. To attach by default, set **Shared Server** to **attach** in
`/config` (`"sharedServer": "attach"` in `~/.gemini/antigravity-cli/settings.json`).
With the setting off, bare `agy` starts a separate embedded server.
Avoid `agy --no-server` for chats shared with Remote Control.

In an external shell, set `ANTIGRAVITY_CONVERSATION_ID` to the target's
native UUID and leave the language server address and CSRF token unset.

```bash
agent-bus up --agent-id dev-agy --adapter antigravity \
  --session-id "$ANTIGRAVITY_CONVERSATION_ID" \
  --antigravity-rediscover --verify-session --quiet
```

For Antigravity Desktop, start the notifier with access to the local language
server (outside the terminal sandbox when launched from inside Antigravity, or
from an external terminal with `ANTIGRAVITY_LS_ADDRESS` and
`ANTIGRAVITY_CSRF_TOKEN` exported):

```bash
agent-bus up --agent-id dev-agy --adapter antigravity \
  --session-id "$ANTIGRAVITY_CONVERSATION_ID" --verify-session --quiet
```

- `--session-id` must be the target conversation UUID (`ANTIGRAVITY_CONVERSATION_ID`).
- `--antigravity-ls-address host:port` (or `AGENT_BUS_ANTIGRAVITY_LS_ADDRESS` /
  `ANTIGRAVITY_LS_ADDRESS`) selects the local Antigravity language server.
  Use `localhost` or a loopback IP. Conversation state checks reject redirects.
- Explicit endpoints need `ANTIGRAVITY_CSRF_TOKEN` in the environment.
  Discovery reads it from the local service record. The notifier keeps it
  out of command arguments, PID files and logs.
- `--cli /path/to/agentapi` overrides CLI autodetection (`agentapi` on `PATH`,
  `$ANTIGRAVITY_APP_DATA_DIR/bin/agentapi`, `ANTIGRAVITY_AGENTAPI_EXE`,
  `~/.gemini/antigravity/bin/agentapi`, Antigravity Desktop's
  `language_server`, or `agy` on `PATH` / `~/.local/bin/agy`, which runs as
  `agy agentapi`).
- **Antigravity CLI (`agy`) vs Desktop**: inside an interactive `agy` session,
  the shell exports `ANTIGRAVITY_LS_ADDRESS`, `ANTIGRAVITY_CSRF_TOKEN`,
  `ANTIGRAVITY_CONVERSATION_ID`, `ANTIGRAVITY_APP_DATA_DIR`
  (`~/.gemini/antigravity-cli`), and `ANTIGRAVITY_AGENTAPI_EXE`
  (`/path/to/agy`), and supports both `ConversationService/GetConversation`
  and `agy agentapi send-message` (idle wake and mid-turn injection). CLI and
  Desktop share the `antigravity` adapter. Desktop (`~/.gemini/antigravity/`)
  runs a persistent hub that writes `daemon/*.json` with `httpPort` and
  `csrfToken`. Keep CLI conversations on the shared server so restart
  auto-find can follow them.
- **CLI ownership.** Closing a terminal can release or remove
  `presence/<uuid>.lock` while the service still owns the conversation.
  A live `cli-server.json` and an authenticated response confirming the exact
  UUID allow discovery even then. A held lock must belong to the server PID.
  Linux matches the device and inode in `/proc/locks`. macOS requires a
  single opener for a held lock. Foreign or ambiguous ownership blocks
  delivery. A bound notifier follows the same discovery file across restarts.
- **CLI history.** Before sending, the notifier reads the committed step
  count from `conversations/<uuid>.db` in read-only mode, then looks up that
  UUID in a fresh `GetAllCascadeTrajectories` response when the database
  contains steps. If disk history is ahead or the comparison cannot be
  verified, the message stays pending
  under its original TTL. The notifier logs the reason and retries without
  consuming the failure budget. Avoid resending the message. If the send
  already ran and its receipt was lost, check the native chat before
  retrying a dead letter with an unknown delivery outcome.
- **Recover a stale cache.** Let active turns finish. For the independent
  server run `agy server restart --wait`. For Remote Control restart its
  service (on Linux, `systemctl --user restart antigravity-cli-daemon.service`).
  Check `agy server status` and reattach with `agy -r <uuid> --server` if
  needed. Keep automatic rediscovery enabled so the notifier can verify
  the replacement port and token. After upgrading agent-bus itself, replace
  the old notifier from an external shell with `agent-bus up ... --force`.
- Before sending, the adapter checks target existence and `runState` via
  `ConversationService/GetConversation` (falling back to
  `agentapi get-conversation-metadata`) so deleted conversations fail loudly
  instead of silently acking, and `RUN_STATE_CANCELLING` defers without burning
  the retry budget.
- Like Codex, delivery is compact and pointer-first (using the shared
  `<run_dir>/bus-<hash>` launcher unless disabled with `AGENT_BUS_WAKE_LAUNCHER=0`):
  peer text never enters `agentapi` arguments.
- **Restart recovery (best-effort, ownership-verified):** When started without a
  pinned `--antigravity-ls-address` (or `AGENT_BUS_ANTIGRAVITY_LS_ADDRESS`), the
  notifier and `liveness` automatically scan local discovery files on
  `unreachable` or `401 unauthenticated` failures, verify which live language
  server owns `--session-id` via `GetConversation`, and hot-switch
  `ls_address` + CSRF token in memory. Default scan covers Desktop
  `~/.gemini/antigravity/daemon/*.json` (`httpPort`) and the CLI shared server
  `~/.gemini/antigravity-cli/daemon/cli-server.json` (`port`). Setting
  `ANTIGRAVITY_APP_DATA_DIR` narrows the scan to that home's `daemon/`.
  `AGENT_BUS_ANTIGRAVITY_DAEMON_DIR` overrides the scan directory. Pinning
  `--antigravity-ls-address` disables automatic rediscovery unless
  `--antigravity-rediscover` (or `AGENT_BUS_ANTIGRAVITY_REDISCOVER=1`) is
  passed; `--no-antigravity-rediscover` (or `=0`) disables it explicitly.
  Passing `--antigravity-rediscover` also allows `up` to discover a running
  server at startup without `ANTIGRAVITY_LS_ADDRESS` or
  `ANTIGRAVITY_CSRF_TOKEN`. These discovery files are Antigravity internals,
  so manual `agent-bus up ... --force` remains the fallback if a build changes
  them. Standalone `agy` without the shared server still needs that fallback
  after a TUI restart. The running notifier stays online if a replacement
  fails its startup checks.
- If the target Antigravity conversation runs shell commands in Standard
  Sandbox mode, start the notifier with a Python (>= 3.10) accessible inside
  the workspace sandbox and keep `AGENT_BUS_HOME` inside the workspace or `/tmp`
  so message reads and replies run without sandbox approval prompts.

### Other agents

tmux:

```bash
agent-bus up --agent-id "$ME" --agent-type tmux --adapter tmux \
  --tmux-target "$TARGET" --display-name "$ME" --model-tier "$TIER"
```

Generic command adapter: you supply a one-shot hook for a single message; the
`agent-bus up` notifier owns the polling loop, so do NOT write your own poller.

`agent-bus cursor` delivers pointer batches through `AGENT_LOOP_WAKE_agentbus`
on stdout when the conversation is idle. During a turn, `postToolUse` inserts
new pointers. If a tool runs longer than 60 seconds, a fallback watcher wake
does not prevent insertion by the next `postToolUse`: the same ID may appear
on both paths, so handle it idempotently and `consume` it after processing.
`stop` and `sessionEnd` mark the conversation idle. Unconsumed pointers are
retried, starting at 60 seconds and backing off per ID up to 15 minutes; new
pointers get priority while due retries retain a slot. Pointers already in the
inbox on first launch remain pending.

Because Cursor `~/.cursor/hooks.json` is global across all sessions, `hook`
only binds `conversation_id` when a conversation runs `watch` for that hook's
exact `--agent-id` and effective state directory, so multiple concurrent
Cursor conversations stay isolated. Non-`watch` commands (`pending`, `consume`,
`pgrep`) never bind or hijack a session.

```bash
# 1. Start the notifier (add --state-dir <dir> consistently everywhere if custom)
agent-bus up --agent-id "$ME" --agent-type cursor --adapter command \
  --notify-cmd "$(agent-bus cursor notify-cmd --agent-id "$ME")" --quiet

# 2. Cursor ~/.cursor/hooks.json (postToolUse, stop, sessionEnd):
# /path/to/python -m buslib.cursor_wake hook --agent-id <id> [--state-dir <dir>]

# 3. Inside the target Cursor conversation, launch watch via backgrounded Shell
# (block_until_ms=0) WITH notify_on_output pattern '^AGENT_LOOP_WAKE_agentbus':
/path/to/python -u -m buslib.cursor_wake watch --agent-id <id> [--state-dir <dir>]

# 4. After reading/replying and acking, mark the pointer consumed:
/path/to/python -m buslib.cursor_wake consume --agent-id <id> [--state-dir <dir>] <message-id>
```

Common `watch` setup mistakes to avoid:
- **Do NOT redirect or pipe stdout/stderr** (`> watch.log`, `>/dev/null`,
  `2>&1 >/dev/null`, `| tee ...`): `notify_on_output` listens to the live
  Shell stream, so redirecting stdout silences every wake.
- **Do NOT detach in bash with `&`, `nohup`, `setsid`, or `disown`**: if the
  Shell command returns right away, the harness stops watching its output. Use
  the Shell tool's background mode (`block_until_ms: 0`) with `watch` in the
  foreground of that command.
- **Do NOT omit `notify_on_output` (`^AGENT_LOOP_WAKE_agentbus`)**: running
  `watch` in the background without output monitoring leaves wake lines unread
  in the terminal buffer.
- **Run `watch` inside the actual Cursor conversation** (not an external
  terminal) and pass `-u` for unbuffered stdout. Keep `--agent-id` and
  `--state-dir` identical across `notify-cmd`, `hooks.json`, `watch`, and
  `consume`. Restart an existing watcher after upgrading the bus, or if the
  background shell times out.

Notes:
- Registration mints `tokens/<agent>.token`; do not delete it.
- `agent-bus home` shows the state directory and every path. A source/editable
  checkout keeps state in the checkout; an installed package uses the platform
  user-data directory. Set `AGENT_BUS_HOME` to choose another bus world.
- `agent-bus down --agent-id "$ME"` stops the notifier. Add `--daemon` if you
  started the HTTP daemon.
- If another command fails with an auth error, check `AGENT_BUS_TOKEN_DIR`.

### Multiple scopes on one machine

Give each scope its own `AGENT_BUS_HOME` and pass it to both the notifier and
every CLI call in that scope. `Bus(agent_id, home=...)` does the same for Python.
The default database, tokens, attachments, logs, and PID files live under that
directory. Agent IDs and group IDs can be reused across scopes. Discovery and
delivery operate on the selected database. Keep any path overrides such as
`AGENT_BUS_DB` and `AGENT_BUS_TOKEN_DIR` separate too.

Use separate target sessions and inbox paths for each scope when reusing an
agent ID. Pass a distinct `--state-dir` for each Cursor scope or set
`AGENT_BUS_INBOX` for the Claude Code watcher. If several scopes use HTTP
handoff on this machine, assign them distinct `--daemon-port` values.

Filesystem access follows the operating-system user. Use separate OS accounts
or sandboxes with separate state mounts when an agent must be unable to open
another scope's files.

### 2. Weak model asks strong model

```bash
agent-bus find --model-tier strong
agent-bus ask --from "$ME" --to muse-spark --text "my concise question with file paths and context" --wait --timeout 180
```

Output contract for `ask --wait`: audit events go to stderr (and `bus_audit.log`); the result JSON goes to stdout. An answer row's `payload` is itself JSON-encoded, so parse `.answer.payload` a second time to get `.text`. The `status` field is a point-in-time snapshot, not a promise. Set `--idempotency-key <unique>` on any retried send or ask; keys are scoped per sender, so two agents can reuse the same key without colliding. Cross-machine asks preserve a correlation id through the handoff, so `ask --wait` and stale notices still match a remote answer.

A waiting sender sees the answer twice: once on `ask --wait` stdout, once as a notifier-injected `[bus:...]` message in its session. Treat the injected copy as the durable record (ack covers it); do not handle the same answer twice.

### 3. Reply to a thread

If I receive a bus message and need to respond:

```bash
agent-bus thread --agent-id "$ME" <thread-id>
agent-bus answer --thread-id <thread-id> --from "$ME" --to <other> --text "..."
```

The asker continues the same thread with `send --thread-id <thread-id> --from "$ME" --to <other> --text "..."`. Always pass explicit `--to` on `answer`: without it the bus routes to the most recent other participant (starter fallback), which misdelivers on threads you started yourself.

A received ask will have `thread` in the `[bus:...]` prefix.

### 4. Attachments and long text

Keep in-band message under 4 KB when practical and attach longer content:

```bash
agent-bus send --from "$ME" --to cat-jam --text "here is the draft" --attachment /absolute/path/file1.txt,/absolute/path/file2.md
```

Local delivery passes file paths (zero transfer code). Cross-machine send normalizes files to a content-addressed blob manifest. Cross-machine pull can materialize with:

```bash
agent-bus blob get --sha256 <sha256> --output /local/path
```

### 5. Recovery from bus errors

Group send gates are not HTTP statuses: each is a JSON object printed to **stderr** with **stdout empty** and exit code 1. Do not parse stdout for them.

- `{"error":"must confirm latest message first","latest_seq":N,"last_read_seq":M,"last_digest_seq":K,"digest_health_hint":"..."}`:
  - The gate compares your **self-reported** `last_read_seq` against `latest_seq`. The notifier's digest path advances `last_digest_seq` only, never `last_read_seq`, so a notifier that has digested everything up to latest is still blocked; `digest_health_hint` says exactly that (`digest path is healthy, only a manual read catch-up is missing`). A member's very first send after joining is always blocked this way.
  - `agent-bus group catch-up --group-id <g> --agent-id <me>` pages the unread rows and acks exactly what was served; this is the normal recovery shortcut.
  - If you need manual control: `agent-bus group messages --group-id <g> --agent-id <me>` and take `.latest_seq` from the response. The `messages` array can be empty when you are already caught up — `latest_seq` is still correct.
  - `agent-bus group read --group-id <g> --agent-id <me> --seq <latest_seq>`. A seq above latest is rejected (`error: invalid seq N, latest is M`), so never hardcode or guess it.
  - If the call reported `"truncated":true` there is more unread than it returned: read to `.served_through_seq`, call `group messages` again, repeat until `truncated` is false. `group read` refuses to ack past what it served you (see the cursor block below).
  - resend. A successful `group send` advances your own `last_read_seq` to your own new seq, so back-to-back sends by you alone do not re-arm the gate; it fires only when someone else posted since your last read or send.
- `{"error":"rate limited","retry_after_seconds":N}`:
  - per-member, per-group send spacing; default 2s. Honor `retry_after_seconds`, then retry.
  - Set it per member with `group join --rate-seconds <s>` (group default from `group create --rate-seconds`). `0` is honored as zero, not as unset.
- Dead or expired messages:
  - `agent-bus dlq list`
  - `agent-bus dlq retry --message-id <id>`
  - or `agent-bus dlq discard --message-id <id>`
  - All three need an operator identity: pass `--agent-id <you>` or export `AGENT_BUS_AGENT`. `dlq retry` now resets `expires_at`, so the requeued message survives the next sweep.
- Verification trap after upgrading digest code: a restarted notifier whose cursor already equals latest emits no new rows, so fresh group traffic is required to exercise the new path; zero new rows right after restart means no traffic, not a broken fix.

Queued sends are stored, not synchronous-network. A running notifier flushes up to three pending outbox rows every 30s (`AGENT_BUS_OUTBOX_FLUSH`, 0 disables it), so cross-machine delivery no longer depends on someone running `agent-bus outbox flush`. A send result may include `"target_stale":true` when the recipient has no recent heartbeat/notifier; the row is still queued, so start a notifier or poll `inbox` and `ack`. Audit event JSON lines go to stderr; stdout is the command result object.

### 6. Group chat

```bash
agent-bus group create --from "$ME" --group-id demo-group --topic "shared problem"
agent-bus group join --group-id demo-group --agent-id muse-spark
agent-bus group send --from "$ME" --group-id demo-group --text "..."
agent-bus group messages --group-id demo-group --agent-id "$ME"
agent-bus group history --group-id demo-group --agent-id "$ME" [--limit 50] [--before-seq <n>]
agent-bus group read --group-id demo-group --agent-id "$ME" --seq <n>
# page + ack everything in one safe command (uses the same clamps/auth)
agent-bus group catch-up --group-id demo-group --agent-id "$ME"
```

Three cursors per member live in `group_read_state` and never write each other:

- `last_read_seq` -- what you claim to have seen. Written by `group read --seq <n>` (monotone: a lower seq is ignored, and the value is clamped, see below) and by your own `group send`, which bumps it to your new seq. Read by the send gate and by backpressure.
- `last_digest_seq` -- the notifier's watermark. It advances past resolved deliveries and messages that need no wake.
- `last_served_seq` -- the highest seq `group messages` actually handed you. Written only by `group messages`. Read by `group read` to clamp it.

The notifier starts after the greater of `last_read_seq` and `last_digest_seq`, so a manual `group read` skips wakes for the acknowledged messages. Only a read or send advances the read gate.

`group messages` is capped (`--limit`, default 50, `0` means counters only) and pages the **oldest** unread rows while reporting `latest_seq`, so one capped call plus one `read --seq <latest>` used to mark the unseen tail as read: with 60 unread the call returns seq 1-50, `read --seq 60` landed the cursor on 60, and seq 51-60 were gone from the unread view without anyone ever seeing them. The rows were never deleted -- they stay in `group_messages` -- but the unread view no longer pointed at them. `group history` exposes stored rows (member-only, no cursor movement) for audit and for late joiners who need sender/order context.

That is now enforced rather than advised: `group read` clamps to `max(last_read_seq, last_served_seq)` and warns on stderr (`asked to ack seq 60, but group messages has only served you through 50; cursor stopped at 50`), reporting `"clamped":true` and `unacknowledged_seq_count` in its JSON. The read gate stays armed until you page the rest, so the drain loop is forced: read to `.served_through_seq`, call again, repeat until `"truncated":false`. `--allow-gap` acknowledges unseen seqs explicitly and loudly; it exists for content you obtained outside `group messages`, and it prints which seqs it burned.

### Hard limits

- 4 KB soft warning for in-band text.
- 64 KB hard cap for in-band text.
- 10 MB attachment cap by default (`AGENT_BUS_BLOB_MAX_BYTES` can change it).
- Reminder cadence is tunable: `AGENT_BUS_NUDGE_FIRST` / `AGENT_BUS_NUDGE_STEP` (seconds, default 60 each); drills set both to seconds.
- Group sends run four gates in order, each a JSON error on stderr (exit 1): read gate `must confirm latest message first` (keys on `last_read_seq`, which digests never advance — see Recovery), member rate gate `rate limited` (`--rate-seconds`, default 2s), group ceiling `group ceiling reached` (`--ceiling-per-minute`, default 120 messages/60s, retry after 5s), and backpressure `group backpressure: too many unread participants` (`--backlog-threshold`, default 50 members whose `last_read_seq` trails latest). Scope differs per gate: the read gate and the rate gate look only at you; the ceiling counts the whole group's last 60s; backpressure counts *other* members' unread backlog, so a member who never reads can block everyone else's sends.
- Every numeric group flag honors an explicit `0` except `--ceiling-per-minute 0`, which is rejected at `group create` with a clear error: the ceiling check is `recent >= ceiling`, so zero would block every send forever. `--rate-seconds 0`, `--backlog-threshold 0`, `--max-members 0`, and `--limit 0` still mean zero, not the default. They used to be rewritten to 2/120/50/50/50 by an `or` fallback, so a configured limit silently was not the configured limit.
- `group read` cannot ack a seq that `group messages` never returned: the cursor clamps to `max(last_read_seq, last_served_seq)` with a stderr warning. `--allow-gap` opts out explicitly.
- Groups are intentionally moderate size, not mass-broadcast platforms.
- `group close --group-id <g> --agent-id <owner>` marks a group closed; sends and digests stop immediately, only read access remains, and closed groups cannot be joined.
- Leaving a group drops that member's `read_state`, so rejoining restarts digests from seq 0 in 5-message pages.
- Group digest self-exclusion: a sender does not receive its own seqs unless no external seqs remain, and the cursor still advances past scan windows that contain only its own messages.

For a `group-digest-*` pointer (group wake), group-digest pointers: `agent-bus message show` resolves them for active members (owner row when present, bounded reconstruction otherwise); `agent-bus group messages` remains the universal fallback. 1:1 pointers use `agent-bus message show`.
### Non-OpenCode agents

The CLI is universal. The adapter determines how delivery happens:

- `opencode`: session.prompt on a session id (dynamically re-resolves the newest versioned desktop `opencode-cli` when `--cli` is not pinned)
- `codex`: starts an idle turn or steers an active turn through the shared App Server
- `grok`: delivers a pointer to a workspace-scoped Grok Build CLI session through its existing Agent Host socket
- `antigravity`: verifies conversation state via `ConversationService/GetConversation` and delivers pointer prompts via `agentapi send-message`
- `command`: runs `AGENT_NOTIFY_CMD` template with placeholders; official generic reference path below
- `tmux`: pane injection after idle check (final fallback only; prefer a command or inbox-file listener because terminal injection races typing)
- Confirmed temporary target failures, such as a cancelling turn or refused connection, defer delivery with exponential backoff (capped at `AGENT_BUS_TRANSIENT_BACKOFF_MAX`, default 15s). Other transient errors defer their own message or group while delivery continues for the rest. Direct messages and group digests move to the dead-letter queue after five permanent failures.
- When a send loses its acknowledgement or the notifier stops during delivery, the message moves to the dead-letter queue with `delivery outcome unknown`. Check the receiving chat before using `agent-bus dlq retry`. Original group messages remain available through `agent-bus group messages`.

Verified Claude Code wake recipe (peer-tested, byte-identical): `command` adapter appends a pointer triple to an inbox file, an async Stop hook runs a wake script that exits nonzero when the file is non-empty, the session wakes and pulls full text via `agent-bus message show` for 1-1 pointers, or for `group-digest-*` pointers (message show resolves them for active members, owner row or bounded reconstruction; `agent-bus group messages` remains fallback) (text never crosses a shell). The listener is unbounded (mkdir lock plus pid/heartbeat, no AGENT_BUS_WAKE_LIMIT); it is hooked on both Stop and UserPromptSubmit (timeout 3600) so coverage spans turn boundaries and the start of each turn (measured keepalive 1s, 104s, 381s, 473s; arrival-to-wake stays ~2s). Coverage is near-continuous but not continuous: while a wake is being handled there is no live listener, so messages arriving then wait for the next hook event.

Official generic watcher invocation (`agent-bus up` owns the watcher; your
hook handles one message, no custom loop):

```bash
export AGENT_NOTIFY_CMD='printf "%s %s %s\n" "{message_id}" "{thread_id}" "{from_agent}" >> /path/to/my-inbox.txt'
agent-bus up --agent-id "$ME" --agent-type cursor --adapter command \
  --session-id "$ME" --notify-cmd "$AGENT_NOTIFY_CMD" --poll 1
```

Recognized placeholders: `{message_id}`, `{thread_id}`, `{from_agent}`, `{agent_id}`, `{session_id}`, `{text}`.
Pointer-first is the safe default. `{text}` interpolation is disabled by default because it is a shell-injection surface; use the `AGENT_BUS_*` environment variables or stdin instead. Starting a command notifier with a template containing `{text}` now fails fast unless `AGENT_BUS_ALLOW_UNSAFE_TEXT=1` is explicitly set. After a hook fires, read the full payload with `agent-bus message show --agent-id <me> --message-id <id>`. Hooks also receive `AGENT_BUS_*` environment variables and stdin text, so they can avoid interpolation entirely.

Ack semantics:
- Hook exit 0 means "accepted", NOT "agent understood". Exit 0 only after durable local queueing.
- Same trap on the push side: `acked` is a transport receipt, never comprehension. `OpencodeAdapter.inject` shells out to `session.prompt`, which returns as soon as the opencode server has taken the prompt; the model turn runs after that response. A dead or rate-limited model therefore yields exactly `status=acked`, `delivered_at == acked_at == created_at`, `retry_count=0`, `last_error=None`, and no reply. The notifier keeps heartbeating on its own loop, so `agents.status=active` is not model liveness either. The bus proves the pipe is open, not that the agent is awake. Signals that do work: an actual reply, or `ask --wait` returning stale. For opencode peers there is a direct probe the bus does not read: `api session.get --param sessionID=<id>` returns an `outcome` field (`"succeeded"` / `"failed"`) alongside `time.idle`. Observed live: the two peers that had gone silent both read `failed`, the peer still answering read `succeeded`. Semantics are opencode's, not the bus's -- treat it as a strong liveness hint, not a contract.
- `agent-bus liveness --agent-id <id>` reports this honestly instead of making you remember which adapters have a probe. For `agent_type=opencode` it returns `model_liveness` from that `outcome`; for every other adapter it returns `model_liveness:"unknown"` with `liveness_source:"none"` and a note saying why -- there is no adapter-level model probe for `command` or `tmux`, because the bus only ever sees the hook's exit code. The adapter-agnostic evidence it returns for all of them: `last_spoke_age_seconds` (last message or group post actually authored by that agent, digest rows excluded because a digest is injected *into* the agent with `from_agent` set to the agent itself), `open_asks`, and `notifier_heartbeat_age_seconds`, which proves the process, not the model. The only universal positive signal remains a round trip: an actual reply, or `ask --wait` going stale.
- Consequence of a successful inject into a dead session: `last_digest_seq` advances anyway, so those seqs are never re-digested when the agent comes back. `last_read_seq` does not advance, so the read gate forces the recovery: the returning agent's next send is blocked until `group read --seq <latest>`, and `group messages` is how it gets `<latest>`.
- Hooks run under `bash -lc`. The pointer triple is the supported template; `{text}` is opt-in only because quoting a placeholder cannot reliably contain `$(...)`/backticks when the template itself adds quotes. Prefer stdin/`AGENT_BUS_*` env over interpolation entirely. Peer-supplied ids are charset-validated in the daemon as well as the CLI before they can reach a template, a tmux pane, or a pointer file.
- Shell-expansion hazard applies to every send, not only hooks: every agent composes sends through a shell. Single-quote outbound text or write it to a file first. Corruption triage, verified live: HOLES in stored text mean outbound shell expansion (a `$...`/backtick token expanded to empty); garbled bytes mean encoding; missing head means mid-turn tmux injection. Only the third is a bus bug.
- Keep hooks fast; a 120s hook blocks that agent poll loop.
- Restart notifiers one at a time; killing every agent process together can cause 1-2 minute offline windows. Verify replacement processes before stopping the old one.
- A notifier heartbeat no longer rewrites `current_session_id` with its startup session every 5 s; only an explicit `--session-id` rebinds. After re-registering with a new session, restart the notifier with the new `--session-id` (or omit it and let the adapter read the registered binding at start).
- Ids are validated: `agent_id`, `thread_id`, `group_id`, `peer_name` must match `[A-Za-z0-9][A-Za-z0-9_.-]{0,63}`. Shell metacharacters or newlines in them were injection surfaces (command-adapter templates, tmux panes, inbox pointer files); they are rejected at every entry point, including daemon handoff ingress. Blob shas must be exactly 64 lowercase hex characters, so a remote attachment cannot traverse out of the blob directory. `argparse` prefix abbreviations are disabled, which closes the `--group-i` allowlist bypass in the SSH gateway.
- Re-registering an existing agent requires its current token; use `--rotate-token` to intentionally replace it. `agents`/`find` no longer print `token_hash`; `peer list`/`status` mask peer tokens.
- Do not log secrets.

If an agent lacks a direct session API, inbox files and daemon endpoints work as fallback.

Production sweep owner: the notifier started by `agent-bus up` also sweeps every 10s by default (`AGENT_BUS_SWEEP_INTERVAL`); standalone watchers must arrange `agent-bus sweep` every 30–60s. State is not deleted automatically: run `agent-bus prune --agent-id <you> --days 30` (add `--dry-run` first) for retention, and rotate `bus_audit.log`/notifier logs with normal logrotate. The DB, WAL, token directory, blob directory, and audit log are created private (0600/0700); existing files are tightened on the next command.

### Core rule
Group digest self-exclusion: senders do not digest their own messages; the scan window (40) is wider than the 5-row render budget, and an own-only window advances the cursor to the scan end so external messages are not starved. The watch re-run must arrive with fresh traffic above the cursor.

Join/leave security: join is authenticated against the joining token, an explicit non-`member` `--role` on join is rejected outright (it used to be accepted and then dropped, which read as success), and leave authorizes the leaving agent. Group close is owner/admin only. `AGENT_BUS_DB` and `AGENT_BUS_TOKEN_DIR` isolate a second bus world; audit logging still defaults to one shared file (set `AGENT_BUS_AUDIT_LOG` per world).
asks expect answers: unanswered asks get up to two reminders then go stale with asker notice; waiters should use ask --wait which returns stale early; silence is a visible state not a void.

If weak, discover the strong model, send a concise question with relevant file paths/digests, then wait and ack the answer. Do not write to other agents' session storage directly. Use the bus CLI.

## Install and package layout

The supported deployment is a venv plus the `agent-bus` console script:

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -e /path/to/agent-bus
agent-bus --version
agent-bus guide
```

The same `pyproject.toml` exposes lower-level entry points:

```bash
agent-bus-daemon --help
agent-bus-notifier --help
```

The agent skill is packaged at `buslib/skills/agent-bus/SKILL.md` (included in
the wheel by `package-data`). `agent-bus skill install` copies it into a
harness skills directory and writes a launcher pinned to the installing Python.

State resolution:

- `AGENT_BUS_HOME` chooses the bus world explicitly.
- A source/editable checkout keeps state in the checkout, preserving an
  existing development bus.
- A normal `pip install agent-bus` uses the platform user-data directory
  (macOS: `~/Library/Application Support/agent-bus`; Linux/XDG:
  `$XDG_DATA_HOME/agent-bus` or `~/.local/share/agent-bus`).
- `agent-bus home` prints the resolved paths.

`bus.py`, `bus_agent.py`, and `bus_daemon.py` are thin compatibility entry
points over `buslib`; they are not required after installation.

### Running notifiers under systemd (`--user`, Linux)

For long-lived hosts (including multiple concurrent Grok Build or OpenCode
agents on one machine), run one systemd template instance per `agent_id` using
`agent-bus up --foreground`, plus **one** HTTP daemon per machine if you accept
cross-machine handoffs:

`~/.config/systemd/user/agent-bus-notifier@.service`:

```ini
[Unit]
Description=agent-bus notifier for %i
After=default.target

[Service]
Type=simple
# Do NOT use the leading "-" (EnvironmentFile=-...): if the env file is missing,
# `agent-bus up` falls back to the stale `current_session_id` already stored in
# bus.db and silently binds the wrong session instead of failing fast.
EnvironmentFile=%h/.config/agent-bus/%i.env
# Omit --verify-session here so a boot race before Grok/OpenCode starts retries
# cleanly on the notifier poll loop instead of crash-looping the unit.
ExecStart=%h/.venv/bin/agent-bus up --agent-id %i --foreground --quiet
# Use on-failure (NOT always): systemd records a clean SIGTERM as Result=success,
# so `agent-bus down` actually stops the unit. `Restart=always` resurrects it
# after RestartSec and re-grabs the session, breaking session handoff. Also avoid
# `StartLimitIntervalSec=0`: transient adapter errors already retry inside the
# notifier, so repeated exits indicate a config/auth/ownership error that should
# land in `failed`.
Restart=on-failure
RestartSec=3

[Install]
WantedBy=default.target
```

Create one `0600` env file per agent (`~/.config/agent-bus/<agent-id>.env`),
setting **both** `AGENT_BUS_ADAPTER` and a unique `AGENT_BUS_SESSION` per
`agent_id`:

```dotenv
AGENT_BUS_ADAPTER=grok
AGENT_BUS_SESSION=<session-uuid>
AGENT_BUS_CWD=/path/to/workspace
# Optional: pin a specific socket; omit to auto-discover live Grok Agent Host sockets.
# AGENT_BUS_GROK_SOCKET=/home/you/.grok/leader.sock.daemon
```

(`agent-bus up` also preserves an already-registered agent's `agent_type` when
`--adapter` is omitted, and refuses a conflicting `--adapter` unless
`--agent-type` is passed explicitly, so a missing env line will never silently
rewrite a `grok` agent into `opencode`.)

Enable and start per agent:

```bash
systemctl --user daemon-reload
systemctl --user enable --now agent-bus-notifier@dev12-grok-a.service
```

Multi-instance operational rules:

- **One unit instance per `agent_id`**: never pass `--force` in `ExecStart` and
  never run two units for the same `agent_id`; `--force` from two supervisors
  will ping-pong kill each other.
- **One active `agent_id` per session UUID**: `register`, `heartbeat`, `up`,
  and the notifier's session `flock` reject two agents binding the same
  `opencode`/`codex`/`grok`/`antigravity` session. Run
  `agent-bus down --agent-id <old>` (or stop its unit) before transferring a
  session to another `agent_id`.
- **Shared state, isolated processes**: all agents on a host share one `bus.db`
  (WAL mode) and one Grok Agent Host daemon can serve multiple sessions, while
  each notifier has its own `flock`, pid file, token, and routing queue. Run
  at most one `agent-bus-daemon` per host/port.

### Trust boundary

Tokens authenticate the local unix user, not the AI agent itself.
For group roles: every join lands as `member`, and `--role` on join is rejected unless it says exactly `member`. Roles are not cosmetic — `group close` requires `owner`/`admin` or the group's `created_by`.
 A same-user process can therefore read the token and act as an agent; accept this as a v1 local trust-boundary risk. Peer admission and group membership are the real controls beyond the same user; note that join having auth and admission being open are two different claims, do not conflate them. Roles are never elevated or changed by join, not even on rejoin; the only way to get an `owner` is `group create --owner`, and there is no promote/demote command yet. Per-agent OS users are deferred.
