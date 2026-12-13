"""Installed native Claude Wake acceptance; scripted provider, loopback only.

Opt in with AIVENGERS_WIRE_CLAUDE_WAKE_E2E=1 inside a new network namespace.
This tests transport and lifecycle, not model judgment or live Desktop state.
"""
from pathlib import Path
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import unittest
import uuid

from test_claude_code_adapter import AdapterTestCase, PLUGIN, SRC
from fake_messages_api import FakeMessagesApi
from aivengers_wire.client import WireClient

sys.path.insert(0, str(PLUGIN / "server"))
from wire_sessions import enroll


def events(path):
    try:
        return [json.loads(line) for line in path.read_text().splitlines() if line.startswith("{")]
    except (OSError, ValueError):
        return []


@unittest.skipUnless(sys.platform == "linux" and os.environ.get("AIVENGERS_WIRE_CLAUDE_WAKE_E2E") == "1" and shutil.which("claude"), "opt in to isolated Linux native Claude Wake acceptance")
class NativeClaudeWakeAcceptance(AdapterTestCase):
    seats = ("emperor", "tech", "fixture-sender")

    def test_same_folder_distinct_enrolled_sessions_repeat_wake_and_finish(self):
        self.assertEqual({name for _, name in socket.if_nameindex()}, {"lo"}, "run in a loopback-only network namespace")
        evidence = Path(os.environ.get("WIRE_WAKE_EVIDENCE_DIR", self.root / "evidence"))
        evidence.mkdir(parents=True, exist_ok=True)
        work = self.root / "shared-work"
        work.mkdir(); (work / ".claude").mkdir()
        (work / ".claude/settings.local.json").write_text(json.dumps({"env": {"AIVENGERS_WIRE_SEAT": "emperor"}}))
        records = []
        for seat in ("emperor", "tech"):
            native = str(uuid.uuid4())
            enroll(self.state_dir, native, seat, wake=True)
            home = self.root / (seat + "-home"); home.mkdir()
            config = self.root / (seat + "-cfg"); config.mkdir()
            stdout = evidence / (seat + ".stdout.jsonl")
            stderr = evidence / (seat + ".stderr.txt")
            record = {"seat": seat, "native_session": native, "cwd": str(work), "pings": []}
            with FakeMessagesApi() as api, stdout.open("w") as out, stderr.open("w") as err:
                api.run([lambda previous: ("whoami", {})])
                env = {"PATH": os.environ["PATH"], "HOME": str(home), "CLAUDE_CONFIG_DIR": str(config),
                       "XDG_STATE_HOME": str(home / "state"), "TMPDIR": str(self.root),
                       "PYTHONPATH": str(SRC), "PYTHONDONTWRITEBYTECODE": "1",
                       "ANTHROPIC_BASE_URL": api.url, "ANTHROPIC_API_KEY": "sk-ant-local-fake-test-key",
                       "DISABLE_TELEMETRY": "1", "DISABLE_ERROR_REPORTING": "1",
                       "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1", "DISABLE_AUTOUPDATER": "1",
                       "ENABLE_TOOL_SEARCH": "false", "LANG": "C.UTF-8",
                       "AIVENGERS_WIRE_STATE_DIR": str(self.state_dir), "AIVENGERS_WIRE_PYTHON": sys.executable,
                       "AIVENGERS_WIRE_REQUIRE_ENROLLMENT": "1"}
                cmd = [shutil.which("claude"), "-p", "--session-id", native, "--input-format", "stream-json",
                       "--output-format", "stream-json", "--verbose", "--no-session-persistence",
                       "--model", "claude-sonnet-5-5", "--tools", "", "--plugin-dir", str(PLUGIN),
                       "--allowedTools", ",".join("mcp__plugin_aivengers-wire_wire__" + name for name in ("whoami", "wake_pending", "reply"))]
                process = subprocess.Popen(cmd, env=env, cwd=work, stdin=subprocess.PIPE, stdout=out, stderr=err, text=True, start_new_session=True)
                def wait_results(count):
                    deadline = time.monotonic() + 20
                    while time.monotonic() < deadline and process.poll() is None:
                        results = [event for event in events(stdout) if event.get("type") == "result"]
                        if len(results) >= count:
                            self.assertFalse(any(event.get("is_error") for event in results))
                            return
                        time.sleep(.05)
                    self.fail("native result missing: " + stderr.read_text()[-1000:])
                try:
                    process.stdin.write(json.dumps({"type": "user", "message": {"role": "user", "content": "Synthetic setup: check your Wire identity only."}}) + "\n")
                    process.stdin.flush(); wait_results(1)
                    if seat == "emperor":
                        # Outlast the Phase 0 diagnostic hook's 20-second wait.
                        requests = len(api.requests)
                        for _ in range(6):
                            time.sleep(5)
                            print("native Wake quiet-period progress: " + str(len(api.requests)), flush=True)
                        self.assertEqual(len(api.requests), requests, "idle listening must not run inference")
                    for index in (1, 2):
                        api.script.extend([
                            lambda previous: ("wake_pending", {}),
                            lambda previous, i=index: ("reply", {"channel": previous["message"]["channel"], "reply_to": previous["message"]["id"], "body": "fixture reply " + str(i)}),
                        ])
                        # Qualify both owner and peer envelopes through the real hook.
                        self.store.set_seat_role("fixture-sender", "owner" if index == 1 else "peer")
                        started = time.monotonic()
                        trigger = WireClient(self.store, seat="fixture-sender", owner_messages=True).request({"op": "post", "channel": "dm." + seat, "body": "Synthetic request " + str(index), "client_id": "native-trigger-" + seat + str(index)})["message"]
                        wait_results(index + 1)
                        rows = WireClient(self.store, seat=seat, owner_messages=True).attention_list()["attention"]
                        event = next(row for row in rows if row["message_id"] == trigger["id"])
                        self.assertEqual(event["state"], "completed", event)
                        self.assertEqual(event["message"]["owner"], index == 1)
                        reply = WireClient(self.store, seat=seat, owner_messages=True).read_messages(
                            channel="dm." + seat, after=event["response_message_id"] - 1, limit=1)["messages"][0]
                        self.assertEqual((reply["sender"], reply["authority"], reply["owner"]), (seat, "peer", False))
                        self.assertIsInstance(event["response_message_id"], int)
                        record["pings"].append({"trigger": trigger["id"], "reply": event["response_message_id"], "seconds": round(time.monotonic() - started, 3), "state": event["state"]})
                    self.assertEqual({event["session_id"] for event in events(stdout) if event.get("type") == "result"}, {native})
                    record["provider_requests"] = len(api.requests)
                    self.assertEqual(api.unhandled, [])
                finally:
                    process.stdin.close()
                    try:
                        process.wait(timeout=4)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGINT); process.wait(timeout=5)
                    record["native_exit"] = process.returncode
                    (evidence / (seat + ".requests.json")).write_text(json.dumps(api.requests, indent=2))
                    records.append(record)
                    (evidence / "native-results.json").write_text(json.dumps(records, indent=2))
                self.assertEqual(process.returncode, 0)
