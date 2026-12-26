"""Forward one Copilot hook event to the iPixel daemon."""

import http.client
import json
import os
from pathlib import Path
import re
import sys
import time

from ipixel_daemon import DAEMON_LOG, DAEMON_PORT, spawn_detached

START_TIMEOUT = 5


def find_session_log(event):
    path = event.get("transcriptPath") or event.get("transcript_path")
    if not path:
        session_id = event.get("sessionId") or event.get("session_id")
        if not isinstance(session_id, str) or not re.fullmatch(r"[a-zA-Z0-9-]+", session_id):
            return None
        home = Path(os.environ.get("COPILOT_HOME") or Path.home() / ".copilot")
        path = home / "session-state" / session_id / "events.jsonl"
    return str(path) if Path(path).is_file() else None


def connect_to_daemon():
    deadline = time.monotonic() + START_TIMEOUT
    started = False
    while True:
        connection = http.client.HTTPConnection("127.0.0.1", DAEMON_PORT, timeout=1)
        try:
            connection.connect()
            return connection
        except OSError as error:
            if not started:
                spawn_detached(["--daemon"], DAEMON_LOG)
                started = True
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    f"could not reach the daemon; check {DAEMON_LOG}: {error}"
                ) from error
            time.sleep(0.1)


def notify_daemon(state, session_log):
    connection = connect_to_daemon()
    try:
        connection.sock.settimeout(5)
        connection.request("POST", f"/{state}", json.dumps({"sessionLog": session_log}))
        response = connection.getresponse()
        raw_body = response.read()
        try:
            body = json.loads(raw_body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            body = {}
        if not isinstance(body, dict):
            body = {}
        if response.status != 200:
            detail = body.get("error") or f"daemon returned HTTP {response.status}"
            raise RuntimeError(f"state may not be shown yet: {detail}")
    finally:
        connection.close()


def main():
    try:
        if len(sys.argv) != 2:
            raise ValueError("expected one state")
        text = "" if sys.stdin.isatty() else sys.stdin.buffer.read().decode("utf-8-sig")
        event = json.loads(text) if text.strip() else {}
        if event.get("agentId") or event.get("parentAgentId"):
            return
        notify_daemon(sys.argv[1], find_session_log(event))
    except Exception as error:
        print(f"iPixel hook: {error}", file=sys.stderr)
    finally:
        # Copilot expects valid JSON on stdout, also after a failure.
        print("{}")


if __name__ == "__main__":
    main()
