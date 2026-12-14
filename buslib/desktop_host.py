"""Let the desktop's own Codex App Server accept other local clients.

Shipped verbatim with both agent-bus and agent-viewer, alongside desktop_cli.
Keep this module independent of either package.
"""
from __future__ import annotations

import os
from pathlib import Path
import shutil
import signal
import socket
import stat
import subprocess
import sys
import threading
import time


APP = Path("/Applications/ChatGPT.app")
BUNDLED_CLI = Path("Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex")
SHIM = Path(__file__).resolve().with_name("desktop_cli")
MAX_FRAME = 64 * 1024 * 1024


def desktop_socket_path(home: Path | None = None) -> Path:
    if home is None:
        home = Path(os.environ.get("CODEX_HOME") or "~/.codex").expanduser()
    return home.absolute() / "agent-viewer" / "desktop.sock"


def desktop_env(cli: Path, directory: Path) -> dict[str, str]:
    """These variables are scoped to a single launch."""
    return {
        "CODEX_CLI_PATH": str(SHIM),
        "SHARED_CODEX_PYTHON": sys.executable,
        "SHARED_CODEX_BIN": str(cli),
        "SHARED_CODEX_DIR": str(directory),
    }


def add_desktop_arguments(parser):
    parser.add_argument("--app", type=Path, help="Desktop .app on macOS or a desktop executable on Linux")
    parser.add_argument("--cli", type=Path, help="Real Codex CLI (defaults to the macOS app's bundled CLI)")
    parser.add_argument("--socket-dir", type=Path, help="Private directory for desktop.sock (default: CODEX_HOME/agent-viewer)")


def start_desktop(opts) -> tuple[Path, Path]:
    """Return the application and its stable socket path after the handshake."""
    if sys.platform not in {"darwin", "linux"}:
        raise SystemExit("Desktop sharing requires macOS or Linux.")
    mac = sys.platform == "darwin"
    if not mac and not (opts.app and opts.cli):
        raise SystemExit("On Linux supply --app and --cli for a desktop that supports CODEX_CLI_PATH.")
    app = (opts.app or APP).expanduser().absolute()
    cli = app / BUNDLED_CLI
    if opts.cli:
        requested = opts.cli.expanduser()
        cli = Path(shutil.which(str(requested)) or requested).absolute()
    for path in (app, cli, SHIM):
        if not os.access(path, os.X_OK):
            raise SystemExit(f"Missing or not executable: {path}")
    if cli.samefile(SHIM):
        raise SystemExit("--cli must select the actual Codex binary.")
    if os.environ.get("CODEX_APP_SERVER_WS_URL"):
        raise SystemExit("Remove the existing CODEX_APP_SERVER_WS_URL override first.")
    try:
        from websockets.sync.client import unix_connect
        from websockets.exceptions import WebSocketException
    except ImportError:
        raise SystemExit("Install websockets (>=14) in this Python environment.") from None
    home = Path(os.environ.get("CODEX_HOME") or "~/.codex").expanduser().absolute()
    directory = opts.socket_dir.expanduser().absolute() if opts.socket_dir else desktop_socket_path(home).parent
    endpoint = directory / "desktop.sock"
    env = desktop_env(cli, directory)
    if os.environ.get("CODEX_HOME"):
        env["CODEX_HOME"] = str(home)
    try:
        if mac and _is_open(app):
            raise SystemExit("Fully quit the desktop app first. An existing process cannot adopt a new connection.")
        _check_directory(directory)
        _check_available(endpoint)
        if mac:
            flags = [arg for key, value in env.items() for arg in ("--env", f"{key}={value}")]
            subprocess.run(["/usr/bin/open", *flags, str(app)], check=True)
        else:
            subprocess.Popen([str(app)], env={**os.environ, **env}, start_new_session=True)
        for _ in range(300):
            if endpoint.is_socket():
                try:
                    with unix_connect(os.path.realpath(endpoint), open_timeout=2, close_timeout=1):
                        return app, endpoint
                except (ConnectionRefusedError, FileNotFoundError):
                    pass
            time.sleep(0.1)
        raise SystemExit("The desktop did not open its socket. Check the CLI override and app startup.")
    except (OSError, subprocess.SubprocessError, WebSocketException) as exc:
        raise SystemExit(f"Could not start desktop sharing: {exc}") from None


def _is_open(app):
    import plistlib
    with (app / "Contents/Info.plist").open("rb") as f:
        bundle_id = plistlib.load(f)["CFBundleIdentifier"]
    script = 'on run argv\nreturn application id (item 1 of argv) is running\nend run'
    check = subprocess.run(["/usr/bin/osascript", "-e", script, bundle_id],
                           capture_output=True, text=True, timeout=8, check=True)
    return check.stdout.strip() != "false"


def _check_directory(path):
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise PermissionError(f"Use a private directory owned by this user (mode 0700): {path}")


def _check_available(path):
    if path.is_socket():
        with socket.socket(socket.AF_UNIX) as s:
            s.settimeout(1)
            try:
                s.connect(os.path.realpath(path))
            except (ConnectionRefusedError, FileNotFoundError):
                return  # Codex handles its own stale socket.
        raise FileExistsError(f"A desktop server is already listening at {path}")
    if path.exists():
        raise FileExistsError(f"Unexpected file at {path}")


def _serve_request(args):
    # Desktop also calls the CLI for OAuth, startup policy, version and daemon
    # commands. They require the original protocol and must never take the socket.
    if "app-server" not in args:
        return False
    tail = args[args.index("app-server") + 1:]
    if tail and not tail[0].startswith("-"):
        return False
    return not any(arg.startswith(("--startup-", "--print-", "--listen", "--stdio"))
                   or arg in {"-V", "--version", "-h", "--help"} for arg in args)


def _as_cli(args):
    import fcntl
    cli = os.environ.pop("SHARED_CODEX_BIN")
    directory = Path(os.environ.pop("SHARED_CODEX_DIR"))
    os.environ.pop("SHARED_CODEX_PYTHON", None)
    os.environ.pop("CODEX_CLI_PATH", None)
    if not _serve_request(args):
        os.execv(cli, [cli, *args])

    _check_directory(directory)
    endpoint = directory / "desktop.sock"
    with (directory / "desktop.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        _check_available(endpoint)
        # Leave the signed CLI as the desktop's direct child. The helper only
        # needs the two pipes and a socket path, never the desktop's tool env.
        subprocess.Popen([sys.executable, "-B", __file__, "--relay", str(os.getpid()), str(endpoint), str(lock.fileno())],
                         pass_fds=(lock.fileno(),),
                         env={k: os.environ[k] for k in ("HOME", "PATH", "LANG", "TMPDIR") if k in os.environ})
        with open(os.devnull, "rb+") as null:
            os.dup2(null.fileno(), 0)
            os.dup2(null.fileno(), 1)
        os.execv(cli, [cli, *args, "--listen", f"unix://{endpoint}"])


def _relay(parent, endpoint):
    from websockets.exceptions import ConnectionClosed
    from websockets.sync.client import unix_connect

    for _ in range(300):
        if os.getppid() != parent:
            return
        try:
            info = endpoint.stat()
            if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
                raise PermissionError("Unexpected desktop socket ownership or permissions")
            ws = unix_connect(os.path.realpath(endpoint), uri="ws://localhost/rpc", compression=None,
                              max_size=MAX_FRAME, open_timeout=4, close_timeout=1)
            break
        except (FileNotFoundError, ConnectionRefusedError):
            time.sleep(0.05)
    else:
        raise TimeoutError("The desktop App Server did not open its socket")

    eof = threading.Event()

    def upload():
        try:
            # An independent file object allows the daemon thread to block
            # on stdin even when the server exits before the desktop.
            with os.fdopen(os.dup(0), "rb") as src:
                for line in src:
                    if line.strip():
                        ws.send(line.decode().rstrip("\r\n"))
        except ConnectionClosed:
            return  # The receiving loop handles the server's disconnect.
        finally:
            eof.set()
            ws.close()

    with ws:
        threading.Thread(target=upload, daemon=True).start()
        # Preserve both directions of JSON-RPC, including server requests,
        # approvals and notifications. Only the desktop initializes this link.
        try:
            for message in ws:
                data = message if isinstance(message, bytes) else message.encode()
                sys.stdout.buffer.write(data + b"\n")
                sys.stdout.buffer.flush()
        except ConnectionClosed:
            # Codex can drop the socket without echoing our close frame.
            if not eof.is_set() and os.getppid() == parent:
                raise


if __name__ == "__main__":
    if sys.argv[1:2] == ["--as-cli"]:
        _as_cli(sys.argv[2:])
    elif sys.argv[1:2] == ["--relay"] and len(sys.argv) == 5:
        pid = int(sys.argv[2])
        path = Path(sys.argv[3])
        if pid <= 1 or os.getppid() != pid or not os.path.samefile(int(sys.argv[4]), path.with_name("desktop.lock")):
            sys.exit("Desktop launcher has exited or the socket lock is missing.")
        try:
            _relay(pid, path)
        finally:
            # Unlike a stdio server, a listening server won't notice EOF.
            if os.getppid() == pid:
                os.kill(pid, signal.SIGTERM)
