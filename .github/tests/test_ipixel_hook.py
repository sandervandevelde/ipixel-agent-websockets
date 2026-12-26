import asyncio
import http.client
import io
import json
import msvcrt
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from websockets.asyncio.server import serve

HOOK_DIR = Path(__file__).resolve().parents[1] / "hooks"
sys.path.insert(0, str(HOOK_DIR))

import ipixel_daemon as daemon
import ipixel_hook as hook
import session_observer
from session_observer import SessionObserver


def question(call_id, **extra):
    return {"type": "tool.execution_start",
            "data": {"toolName": "ask_user", "toolCallId": call_id}, **extra}


def answer(call_id):
    return {"type": "tool.execution_complete", "data": {"toolCallId": call_id}}


def permission(request_id, **extra):
    return {"type": "permission.requested", "data": {"requestId": request_id}, **extra}


def permission_result(request_id, kind="approved"):
    return {"type": "permission.completed",
            "data": {"requestId": request_id, "result": {"kind": kind}}}


def hook_start(name, **hook_input):
    return {"type": "hook.start", "data": {"hookType": name, "input": hook_input}}


PROMPT = {"type": "user.message", "data": {}}


class ObserverTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.log = Path(directory.name) / "events.jsonl"
        self.log.touch()
        self.states = []

    def write(self, *events):
        with self.log.open("a", encoding="utf-8") as log:
            for event in events:
                log.write(json.dumps(event) + "\n")

    def observe(self):
        observer = SessionObserver(str(self.log), self.states.append)
        self.addCleanup(observer.stop)
        return observer

    async def feed(self, observer, *events):
        self.write(*events)
        observer.poll()
        await asyncio.sleep(session_observer.WAITING_DEBOUNCE + 0.1)

    async def test_waits_until_all_questions_and_permissions_are_resolved(self):
        observer = self.observe()
        await self.feed(observer, PROMPT, question("q"), permission("p", agentId="subagent"))
        self.assertEqual(self.states, ["completed", "running", "waiting"])
        await self.feed(observer, answer("q"))
        self.assertEqual(observer.state, "waiting")
        await self.feed(observer, permission_result("p"))
        self.assertEqual(observer.state, "running")

    async def test_automatic_approval_does_not_show_waiting(self):
        observer = self.observe()
        await self.feed(observer, PROMPT, permission("p"), permission_result("p"))
        self.assertNotIn("waiting", self.states)

    async def test_lifecycle_states(self):
        observer = self.observe()
        for event, state in (
            (PROMPT, "running"),
            (hook_start("agentStop"), "completed"),
            (PROMPT, "running"),
            ({"type": "abort"}, "idle"),
            ({"type": "session.resume"}, "completed"),
            (hook_start("sessionEnd"), "idle"),
        ):
            await self.feed(observer, event)
            self.assertEqual(observer.state, state, event)
        await self.feed(observer, PROMPT, permission("p"), permission_result("p", "cancelled"))
        self.assertEqual(observer.state, "idle")

    async def test_subagent_stop_keeps_running(self):
        observer = self.observe()
        await self.feed(observer, PROMPT, hook_start("agentStop", agentId="subagent"),
                        {**hook_start("agentStop"), "agentId": "subagent"})
        self.assertEqual(observer.state, "running")

    async def test_attaching_finds_outstanding_question(self):
        self.write(PROMPT, question("q"))
        observer = self.observe()
        self.assertEqual(self.states, ["waiting"])
        await self.feed(observer, answer("q"))
        self.assertEqual(self.states, ["waiting", "running"])

    async def test_replay_of_large_log_skips_partial_first_line(self):
        self.write({"type": "session.start", "padding": "x" * 500}, PROMPT)
        with patch.object(session_observer, "REPLAY_LIMIT", 100), \
             patch("sys.stderr", new_callable=io.StringIO) as stderr:
            self.observe()
        self.assertEqual(self.states, ["running"])
        self.assertEqual(stderr.getvalue(), "")

    async def test_partially_written_event_is_handled_once_complete(self):
        observer = self.observe()
        line = json.dumps(PROMPT) + "\n"
        with self.log.open("a", encoding="utf-8", newline="\n") as log:
            log.write(line[:10])
            log.flush()
            observer.poll()
            self.assertEqual(observer.state, "completed")
            log.write(line[10:])
        observer.poll()
        self.assertEqual(observer.state, "running")


class DisplayTests(unittest.IsolatedAsyncioTestCase):
    async def run_display(self, responses, states):
        received = []
        replies = iter(responses)

        async def handler(connection):
            received.append(json.loads(await connection.recv()))
            await connection.send(json.dumps(next(replies)))

        async with serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            with patch.object(daemon, "URL", f"ws://127.0.0.1:{port}"), \
                 patch.object(daemon, "RETRY_INTERVAL", 0.05), \
                 patch.object(daemon, "spawn_detached") as spawn, \
                 patch("sys.stderr", new_callable=io.StringIO):
                display = daemon.Display()
                task = asyncio.create_task(display.run())
                for state in states:
                    display.show(state)
                    async with asyncio.timeout(5):
                        while display.shown != state:
                            await asyncio.sleep(0.01)
                task.cancel()
                spawn.assert_not_called()
        return received

    async def test_sends_colored_word_once(self):
        received = await self.run_display([{"status": "success"}] * 3,
                                          ["waiting", "waiting", "running"])
        self.assertEqual(received, [
            {"command": "send_text", "params": [
                "text=waiting", "animation=1", "speed=80", "color=ff8000"]},
            {"command": "send_text", "params": [
                "text=running", "animation=1", "speed=80", "color=0080ff"]},
        ])

    async def test_retries_rejected_word(self):
        received = await self.run_display(
            [{"status": "error", "message": "Device disconnected"}, {"status": "success"}],
            ["waiting"])
        self.assertEqual(len(received), 2)

    async def test_completed_and_idle_use_static_animation(self):
        received = await self.run_display(
            [{"status": "success"}] * 2, ["completed", "idle"])
        self.assertEqual(received, [
            {"command": "send_text", "params": [
                "text=ready", "animation=0", "speed=80", "color=00ff00"]},
            {"command": "send_text", "params": [
                "text=idle", "animation=0", "speed=80", "color=ffffff"]},
        ])

    async def test_starts_server_once_while_it_is_starting(self):
        with patch("websockets.asyncio.client.connect", side_effect=ConnectionRefusedError), \
             patch.object(daemon, "spawn_detached") as spawn:
            spawn.return_value.poll.return_value = None
            display = daemon.Display()
            for _ in range(2):
                with self.assertRaises(ConnectionRefusedError):
                    await display._send("running")
            spawn.assert_called_once_with(["--server"], daemon.SERVER_LOG)


class DaemonTests(unittest.IsolatedAsyncioTestCase):
    async def test_fallback_shows_waiting_for_slow_tool(self):
        controller = daemon.Controller(daemon.Display())
        with patch.object(daemon, "TOOL_WAITING_DEBOUNCE", 0.05):
            controller.handle("running")
            controller.handle("tool-start")
            self.assertEqual(controller.display.wanted, "running")
            await asyncio.sleep(0.15)
            self.assertEqual(controller.display.wanted, "waiting")
            controller.handle("tool-end")
            self.assertEqual(controller.display.wanted, "running")

    async def test_http_requests(self):
        controller = daemon.Controller(daemon.Display())
        server = daemon.create_http_server(controller, asyncio.get_running_loop(), port=0)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()

        def request(method, path, body=None):
            connection = http.client.HTTPConnection(*server.server_address, timeout=5)
            connection.request(method, path, json.dumps(body) if body is not None else None)
            response = connection.getresponse()
            result = response.status, json.loads(response.read())
            connection.close()
            return result

        try:
            with tempfile.TemporaryDirectory() as directory:
                log = Path(directory) / "events.jsonl"
                log.write_text(json.dumps(PROMPT) + "\n", encoding="utf-8")
                status, _ = await asyncio.to_thread(
                    request, "POST", "/tool-start", {"sessionLog": str(log)})
                self.assertEqual(status, 200)
                _, state = await asyncio.to_thread(request, "GET", "/status")
                self.assertEqual(state["state"], "running")
                observer = controller.observer
                await asyncio.to_thread(
                    request, "POST", "/tool-end", {"sessionLog": str(log).upper()})
                self.assertIs(controller.observer, observer)
            status, _ = await asyncio.to_thread(request, "POST", "/unknown")
            self.assertEqual(status, 400)
            status, body = await asyncio.to_thread(
                request, "POST", "/running", [])
            self.assertEqual(status, 400)
            self.assertIn("JSON object", body["error"])
            with self.assertRaises(OSError):
                daemon.create_http_server(controller, None, port=server.server_port)
        finally:
            await asyncio.to_thread(server.shutdown)
            server.server_close()
            thread.join()

    def test_server_starter_obeys_windows_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            lock_path = Path(directory) / "server.lock"
            with patch.object(daemon, "LOCK", lock_path), \
                 patch.object(daemon, "SERVER_LOG", Path(directory) / "server.log"), \
                 patch.object(daemon.subprocess, "run") as run:
                with lock_path.open("a+b") as lock:
                    msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
                    daemon.run_server()
                    run.assert_not_called()
                daemon.run_server()
                args = run.call_args.args[0]
                self.assertEqual(args[1:], [
                    "-m", "pypixelcolor.websocket", "-a", daemon.ADDRESS,
                    "--host", "0.0.0.0", "--port", "4444",
                ])
                self.assertEqual(
                    run.call_args.kwargs["creationflags"], subprocess.CREATE_NO_WINDOW
                )


class HookTests(unittest.TestCase):
    def test_config_maps_events_to_states(self):
        config = json.loads((HOOK_DIR / "ipixel.json").read_text(encoding="utf-8"))
        self.assertEqual(
            {event: commands[0]["args"][-1] for event, commands in config["hooks"].items()},
            {
                "sessionStart": "completed",
                "userPromptSubmitted": "running",
                "preToolUse": "tool-start",
                "postToolUse": "tool-end",
                "postToolUseFailure": "tool-end",
                "agentStop": "completed",
                "sessionEnd": "idle",
            })

    def run_hook(self, event):
        stdin = io.TextIOWrapper(io.BytesIO(json.dumps(event, ensure_ascii=False).encode()))
        with patch.object(sys, "argv", ["ipixel_hook.py", "running"]), \
             patch.object(sys, "stdin", stdin), \
             patch.object(sys, "stdout", new_callable=io.StringIO) as stdout, \
             patch.object(hook, "notify_daemon") as notify:
            hook.main()
        self.assertEqual(stdout.getvalue(), "{}\n")
        return notify

    def test_subagent_is_ignored(self):
        self.run_hook({"agentId": "subagent"}).assert_not_called()

    def test_session_log_is_derived_from_session_id(self):
        with tempfile.TemporaryDirectory() as home, \
             patch.dict("os.environ", {"COPILOT_HOME": home}):
            event = {"sessionId": "abc-123", "prompt": "\u00c1 \u2192"}
            self.run_hook(event).assert_called_once_with("running", None)
            log = Path(home) / "session-state" / "abc-123" / "events.jsonl"
            log.parent.mkdir(parents=True)
            log.touch()
            self.run_hook(event).assert_called_once_with("running", str(log))


if __name__ == "__main__":
    unittest.main()
