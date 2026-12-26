"""Track the Copilot agent state and show it as a word on the iPixel display."""

import argparse
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time

from session_observer import SessionObserver

ADDRESS = "63:76:4F:28:4D:98"
HOST = "0.0.0.0"
PORT = 4444
URL = f"ws://127.0.0.1:{PORT}"
DAEMON_PORT = 45679

COLOR_BY_STATE = {
    "waiting": "ff8000",
    "running": "0080ff",
    "completed": "00ff00",
    "idle": "ffffff",
}

POLL_INTERVAL = 0.1
RETRY_INTERVAL = 5
SERVER_START_INTERVAL = 30
TOOL_WAITING_DEBOUNCE = 1.5
MAX_REQUEST_SIZE = 16384

HOOK_DIR = Path(__file__).resolve().parent
SERVER_LOG = HOOK_DIR / "ipixel-server.log"
DAEMON_LOG = HOOK_DIR / "ipixel-daemon.log"
LOCK = Path(tempfile.gettempdir()) / f"ipixel-websocket-{PORT}.lock"
WATCHED_FILES = [Path(__file__).resolve(), HOOK_DIR / "session_observer.py"]


def spawn_detached(arguments, log_path):
    with log_path.open("a", encoding="utf-8") as log:
        return subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), *arguments],
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            close_fds=True,
            creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP,
        )


def run_server():
    # Keep one server starter alive for the lifetime of the server.
    import msvcrt

    with LOCK.open("a+b") as lock:
        lock.seek(0)
        try:
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            return
        with SERVER_LOG.open("a", encoding="utf-8") as log:
            subprocess.run(
                [sys.executable, "-m", "pypixelcolor.websocket", "-a", ADDRESS,
                 "--host", HOST, "--port", str(PORT)],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                creationflags=subprocess.CREATE_NO_WINDOW,
                check=False,
            )


class Display:
    """Show the latest state, retrying until the display has accepted it."""

    def __init__(self):
        self.wanted = None
        self.shown = None
        self.error = None
        self._changed = asyncio.Event()
        self._server = None
        self._server_started = None

    def show(self, state):
        self.wanted = state
        self._changed.set()

    async def run(self):
        while True:
            await self._changed.wait()
            self._changed.clear()
            while self.wanted != self.shown:
                state = self.wanted
                try:
                    await self._send(state)
                    self.shown = state
                    self.error = None
                except Exception as error:
                    # The display may hold either word after a failed send.
                    self.shown = None
                    message = str(error) or type(error).__name__
                    if message != self.error:
                        print(f"Could not show {state}; retrying: {message}", file=sys.stderr)
                    self.error = message
                    try:
                        await asyncio.wait_for(self._changed.wait(), RETRY_INTERVAL)
                    except TimeoutError:
                        pass
                    self._changed.clear()

    async def _send(self, state):
        from websockets.asyncio.client import connect

        try:
            websocket = await connect(URL, open_timeout=3, close_timeout=1, proxy=None)
        except (OSError, TimeoutError):
            self._start_server()
            raise
        async with websocket:
            await websocket.send(json.dumps({
                "command": "send_text",
                "params": [f"text={'ready' if state == 'completed' else state}",
                           f"animation={0 if state in ('completed', 'idle') else 1}", "speed=80",
                           f"color={COLOR_BY_STATE[state]}"],
            }))
            response = json.loads(await asyncio.wait_for(websocket.recv(), 10))
        if response.get("status") != "success":
            raise RuntimeError(f"server rejected text: {response.get('message', response)}")

    def _start_server(self):
        if self._server is not None and self._server.poll() is None:
            return
        now = time.monotonic()
        if self._server_started is None or now - self._server_started >= SERVER_START_INTERVAL:
            self._server_started = now
            self._server = spawn_detached(["--server"], SERVER_LOG)


class Controller:
    """Combine hook notifications and the session observer into one state."""

    def __init__(self, display):
        self.display = display
        self.observer = None
        self._pending_tools = 0
        self._tool_timer = None

    def attach(self, session_log):
        # Hooks can report the same log with a different drive letter case.
        path = os.path.normcase(os.path.abspath(session_log))
        if self.observer is not None and self.observer.path == path:
            return
        observer = SessionObserver(path, self.display.show)
        if self.observer is not None:
            self.observer.stop()
        self.observer = observer
        self._clear_tools()

    def handle(self, state):
        if state in ("running", "completed", "idle"):
            self._clear_tools()
            self.display.show(state)
        elif state not in ("tool-start", "tool-end"):
            raise ValueError(f"unknown state: {state}")
        elif self.observer is None:
            self._handle_tool(state)

    def status(self):
        return {
            "state": self.display.wanted,
            "shown": self.display.shown,
            "displayError": self.display.error,
            "sessionLog": self.observer.path if self.observer else None,
            "observer": self.observer.status() if self.observer else None,
        }

    def _handle_tool(self, state):
        # Without a session log, a tool that stays busy may need approval.
        if state == "tool-start":
            self._pending_tools += 1
            if self._pending_tools == 1:
                self._tool_timer = asyncio.get_running_loop().call_later(
                    TOOL_WAITING_DEBOUNCE, self.display.show, "waiting")
        elif self._pending_tools > 0:
            self._pending_tools -= 1
            if self._pending_tools == 0:
                self._clear_tools()
                self.display.show("running")

    def _clear_tools(self):
        self._pending_tools = 0
        if self._tool_timer is not None:
            self._tool_timer.cancel()
            self._tool_timer = None


class DaemonServer(ThreadingHTTPServer):
    # On Windows, address reuse would let a second daemon share the port.
    allow_reuse_address = False
    daemon_threads = True

    def handle_error(self, request, client_address):
        # A hook that gives up and disconnects is not a daemon error.
        if not isinstance(sys.exception(), ConnectionError):
            super().handle_error(request, client_address)


def create_http_server(controller, loop, port=DAEMON_PORT):
    def on_loop(function, *arguments):
        async def call():
            return function(*arguments)
        return asyncio.run_coroutine_threadsafe(call(), loop).result(timeout=10)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/status":
                self._reply(200, on_loop(controller.status))
            else:
                self._reply(404, {"error": "not found"})

        def do_POST(self):
            try:
                length = int(self.headers.get("Content-Length", 0))
                if length > MAX_REQUEST_SIZE:
                    raise ValueError("hook request is too large")
                if length < 0:
                    raise ValueError("invalid Content-Length")
                body = json.loads(self.rfile.read(length) or b"{}")
                if not isinstance(body, dict):
                    raise TypeError("hook request body must be a JSON object")
                if body.get("sessionLog"):
                    on_loop(controller.attach, body["sessionLog"])
                on_loop(controller.handle, self.path.lstrip("/"))
            except (AttributeError, OSError, TypeError, ValueError) as error:
                self._reply(400, {"error": str(error)})
                return
            error = controller.display.error
            self._reply(503 if error else 200, {"error": error})

        def _reply(self, status, content):
            body = json.dumps(content).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    return DaemonServer(("127.0.0.1", port), Handler)


def file_versions():
    versions = []
    for path in WATCHED_FILES:
        try:
            stat = path.stat()
            versions.append((stat.st_mtime_ns, stat.st_size))
        except OSError:
            versions.append(None)
    return versions


def code_compiles():
    try:
        for path in WATCHED_FILES:
            compile(path.read_bytes(), str(path), "exec")
        return True
    except (OSError, SyntaxError, ValueError) as error:
        print(f"Not restarting with changed code: {error}", file=sys.stderr)
        return False


async def observe_until_code_changes(controller):
    versions = file_versions()
    next_check = time.monotonic() + 1
    while True:
        await asyncio.sleep(POLL_INTERVAL)
        if controller.observer is not None:
            controller.observer.poll()
        if time.monotonic() >= next_check:
            next_check = time.monotonic() + 1
            current = file_versions()
            if current != versions:
                versions = current
                if code_compiles():
                    return


async def run_daemon(session_log=None, state=None):
    display = Display()
    controller = Controller(display)
    try:
        server = create_http_server(controller, asyncio.get_running_loop())
    except OSError:
        # Another hook started the daemon first.
        return
    if state:
        display.show(state)
    if session_log:
        try:
            controller.attach(session_log)
        except OSError as error:
            print(f"Could not attach session log: {error}", file=sys.stderr)

    threading.Thread(target=server.serve_forever, daemon=True).start()
    display_task = asyncio.create_task(display.run())
    try:
        await observe_until_code_changes(controller)
    finally:
        display_task.cancel()
        await asyncio.to_thread(server.shutdown)
        server.server_close()

    print("Daemon code changed; restarting.", file=sys.stderr)
    arguments = ["--daemon"]
    if controller.observer is not None:
        arguments += ["--session-log", controller.observer.path]
    if display.wanted:
        arguments += ["--state", display.wanted]
    spawn_detached(arguments, DAEMON_LOG)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--daemon", action="store_true", help="track the agent state")
    mode.add_argument("--server", action="store_true", help="run the iPixel WebSocket server")
    parser.add_argument("--session-log")
    parser.add_argument("--state", choices=COLOR_BY_STATE)
    arguments = parser.parse_args()
    if arguments.server:
        run_server()
    else:
        asyncio.run(run_daemon(arguments.session_log, arguments.state))


if __name__ == "__main__":
    main()
