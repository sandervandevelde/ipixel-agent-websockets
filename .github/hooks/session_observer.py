"""Derive the agent state from a Copilot session log (events.jsonl)."""

import asyncio
import json
import os
import sys

WAITING_DEBOUNCE = 0.15
REPLAY_LIMIT = 16 * 1024 * 1024


class SessionObserver:
    """Tail one session log and publish waiting, running, completed or idle.

    Must be created and polled on a running asyncio event loop.
    """

    def __init__(self, path, publish):
        self.path = path
        self.state = "completed"
        self.last_error = None
        self._publish = publish
        self._offset = max(0, os.path.getsize(path) - REPLAY_LIMIT)
        self._skip_partial_line = self._offset > 0
        self._remainder = b""
        self._permissions = set()
        self._questions = set()
        self._waiting_timer = None

        # Replay the existing log silently, so attaching halfway through a
        # session still knows about questions that are already outstanding.
        self._live = False
        self._read()
        self._live = True
        self._set("waiting" if self._pending() else self.state)

    def poll(self):
        try:
            self._read()
            self.last_error = None
        except OSError as error:
            if str(error) != self.last_error:
                print(f"Could not read session log; retrying: {error}", file=sys.stderr)
            self.last_error = str(error)

    def stop(self):
        self._cancel_waiting()

    def status(self):
        return {
            "offset": self._offset,
            "pendingPermissions": len(self._permissions),
            "pendingQuestions": len(self._questions),
            "lastError": self.last_error,
        }

    def _read(self):
        with open(self.path, "rb") as log:
            if os.fstat(log.fileno()).st_size < self._offset:
                self._offset = 0
                self._remainder = b""
                self._reset("idle")
            log.seek(self._offset)
            data = log.read()
        if not data:
            return
        self._offset += len(data)
        *lines, self._remainder = (self._remainder + data).split(b"\n")
        if self._skip_partial_line and lines:
            del lines[0]
            self._skip_partial_line = False
        for line in lines:
            if not line.strip():
                continue
            try:
                self._handle(json.loads(line))
            except (ValueError, AttributeError) as error:
                print(f"Could not parse session event: {error}", file=sys.stderr)

    def _handle(self, event):
        kind = event.get("type")
        data = event.get("data") or {}

        # Questions and permissions of subagents also need the user, so these
        # are handled before subagent events are filtered out.
        if kind == "tool.execution_start" and data.get("toolName") == "ask_user":
            self._questions.add(data.get("toolCallId"))
            self._schedule_waiting()
            return
        if kind == "tool.execution_complete":
            self._resolve(self._questions, data.get("toolCallId"))
            return
        if kind == "permission.requested":
            self._permissions.add(data.get("requestId"))
            self._schedule_waiting()
            return
        if kind == "permission.completed":
            result = data.get("result") or {}
            if not event.get("agentId") and result.get("kind") == "cancelled":
                self._reset("idle")
            else:
                self._resolve(self._permissions, data.get("requestId"))
            return

        hook_input = data.get("input")
        if not isinstance(hook_input, dict):
            hook_input = {}
        if event.get("agentId") or hook_input.get("agentId") or hook_input.get("parentAgentId"):
            return

        hook = data.get("hookType") if kind == "hook.start" else None
        if kind in ("session.start", "session.resume") or hook in ("sessionStart", "agentStop"):
            self._reset("completed")
        elif kind in ("abort", "session.shutdown") or hook == "sessionEnd":
            self._reset("idle")
        elif kind == "user.message":
            self._reset("running")

    def _pending(self):
        return bool(self._permissions or self._questions)

    def _resolve(self, pending, key):
        if key not in pending:
            return
        pending.remove(key)
        if not self._pending():
            self._cancel_waiting()
            self._set("running")

    def _reset(self, state):
        self._cancel_waiting()
        self._permissions.clear()
        self._questions.clear()
        self._set(state)

    def _set(self, state):
        self.state = state
        if self._live:
            self._publish(state)

    def _schedule_waiting(self):
        # Automatically approved permissions resolve within the debounce time.
        if self._live and self._waiting_timer is None:
            self._waiting_timer = asyncio.get_running_loop().call_later(
                WAITING_DEBOUNCE, self._show_waiting)

    def _show_waiting(self):
        self._waiting_timer = None
        if self._pending():
            self._set("waiting")

    def _cancel_waiting(self):
        if self._waiting_timer is not None:
            self._waiting_timer.cancel()
            self._waiting_timer = None
