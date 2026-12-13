from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from unittest.mock import patch

from codex_support import ADAPTER_SRC, Relay

sys.path.insert(0, str(ADAPTER_SRC))
from wire_codex.native_wake import Bridge, NativeApp, WakeError, atomic_json, enroll, identity


class Desktop:
    """Only the measured bundled pipe contract; no inference or real host."""

    def __init__(self, path):
        self.path = path
        self.status = "idle"
        self.calls = []
        self.mode = "normal"
        self.stop = threading.Event()
        self.socket = socket.socket(socket.AF_UNIX)
        self.socket.bind(str(path))
        os.chmod(path, 0o600)
        self.socket.listen(8)
        self.socket.settimeout(.05)
        self.thread = threading.Thread(target=self.run)
        self.thread.start()

    def close(self):
        self.stop.set()
        self.thread.join(2)
        self.socket.close()
        if self.thread.is_alive():
            raise RuntimeError("owned fake Desktop did not stop")

    def run(self):
        while not self.stop.is_set():
            try:
                connection, _ = self.socket.accept()
            except socket.timeout:
                continue
            with connection:
                connection.settimeout(2)
                try:
                    header = connection.recv(4)
                    if len(header) != 4:
                        continue
                    size = struct.unpack("<I", header)[0]
                    raw = b""
                    while len(raw) < size:
                        raw += connection.recv(size - len(raw))
                    request = json.loads(raw)
                    params = request["params"]
                    self.calls.append(params)
                    if params["tool"] == "read_thread":
                        result = {"thread": {"id": params["arguments"]["threadId"], "kind": "codex",
                                             "hostId": "local", "status": {"type": self.status}}}
                        if self.mode == "wrong_thread":
                            result["thread"]["id"] = str(uuid.uuid4())
                    else:
                        result = {"threadId": params["arguments"]["threadId"]}
                    response = {"id": request["id"], "jsonrpc": "2.0", "result": {
                        "success": True, "contentItems": [{"type": "inputText", "text": json.dumps(result)}]}}
                    if self.mode == "error":
                        response = {"id": request["id"], "jsonrpc": "2.0", "error": {"code": -32000, "message": "token required"}}
                    if self.mode == "wrong_id":
                        response["id"] = 99
                    if self.mode == "boolean_id":
                        response["id"] = True
                    if self.mode == "tool_failure":
                        response["result"]["success"] = False
                    if self.mode == "two_texts":
                        response["result"]["contentItems"] *= 2
                    raw = json.dumps(response).encode()
                    frame = struct.pack("<I", len(raw)) + raw
                    if self.mode == "oversize":
                        connection.sendall(struct.pack("<I", 8 * 1024 * 1024 + 1))
                        self.stop.wait(2)  # Keep open: rejection must precede body/EOF.
                        continue
                    if self.mode == "eof":
                        frame = frame[:8]
                    if self.mode == "duplicate":
                        frame += frame
                    if self.mode == "partial":
                        for offset in range(0, len(frame), 3):
                            connection.sendall(frame[offset:offset + 3])
                    else:
                        connection.sendall(frame)
                except (OSError, ValueError, KeyError):
                    continue


@unittest.skipUnless(sys.platform == "linux" and importlib.util.find_spec("pydantic"), "native Linux optional Codex environment")
class NativeWakeTests(unittest.TestCase):
    def setUp(self):
        self.relay = Relay().__enter__()
        self.addCleanup(self.relay.__exit__, None, None, None)
        self.desktop = Desktop(self.relay.path / "app.sock")
        self.addCleanup(self.desktop.close)
        self.thread = str(uuid.uuid4())
        self.config = self.relay.path / "wake.binding.json"
        info = self.desktop.path.stat()
        self.binding = {
            "version": 1, "binding_id": uuid.uuid4().hex, "thread_id": self.thread,
            "seat": "codex-a", "state_dir": str(self.relay.store.state_dir),
            "app_pipe": str(self.desktop.path), "host_owner": identity(os.getpid()),
            "pipe_identity": {"device": info.st_dev, "inode": info.st_ino},
            "wake": True, "wake_after_message_id": 0,
            "command": [sys.executable, "-m", "wire_codex.native_wake"], "config_path": str(self.config),
        }
        atomic_json(self.config, self.binding)
        self.bridge = Bridge(self.config)
        self.context = patch.dict(os.environ, {"CODEX_THREAD_ID": self.thread})
        self.context.start()
        self.addCleanup(self.context.stop)

    def post(self, body="hello", owner=False):
        from aivengers_wire.client import WireClient
        if owner:
            self.relay.store.set_seat_role("ordinary", "owner")
        client = WireClient(self.relay.store, seat="ordinary", owner_messages=True)
        return client.request({"op": "post", "channel": "dm.codex-a", "body": body,
                               "client_id": uuid.uuid4().hex})["message"]

    def event(self):
        from aivengers_wire.client import WireClient
        client = WireClient(self.relay.store, seat="codex-a", owner_messages=True)
        return client.attention_list(limit=50)["attention"][0]

    def notifications(self):
        return [p for p in self.desktop.calls if p["tool"] == "send_message_to_thread"]

    def native_host(self):
        if not hasattr(self, "host"):
            # A cooperative process label fixture, not model authentication.
            self.host = subprocess.Popen(["codex", "-c", "import time; time.sleep(60)", "app-server"], executable=sys.executable)
            def close():
                if self.host.poll() is None:
                    self.host.terminate()
                self.host.wait(timeout=3)
            self.addCleanup(close)
        return self.host.pid

    def enroll_native(self, thread=None, seat="codex-a"):
        return enroll(self.relay.store.state_dir, thread or self.thread, seat,
                      self.desktop.path, self.native_host(), cutoff=0,
                      command=[sys.executable, "-m", "wire_codex.native_wake"])

    def test_idle_delivery_canonical_peer_reply_and_receipt(self):
        message = self.post("peer nonce")
        self.bridge.tick()
        self.assertEqual(len(self.notifications()), 1)
        pending = self.bridge.pending()
        self.assertEqual(pending["attention"]["message"]["body"], "peer nonce")
        self.assertFalse(pending["attention"]["message"]["owner"])
        reply = self.bridge.reply("ack nonce")["message"]
        event = self.event()
        self.assertEqual(event["state"], "completed")
        self.assertEqual(reply["reply_to"], message["id"])
        self.assertEqual(reply["client_id"], "codex-attn-" + event["attention_id"])
        self.assertFalse(reply["owner"])
        self.assertIsNone(self.bridge.status()["active"])
        self.bridge.tick()
        self.assertEqual(len(self.notifications()), 1)

    def test_owner_protocol_preserved_only_in_tool_result(self):
        self.post("OWNER_PRIVATE_BODY @ordinary", owner=True)
        self.bridge.tick()
        prompt = self.notifications()[0]["arguments"]["prompt"]
        self.assertNotIn("OWNER_PRIVATE_BODY", prompt)
        self.assertNotIn("ordinary", prompt)
        self.assertNotIn("dm.codex-a", prompt)
        result = self.bridge.pending()["attention"]["message"]
        self.assertEqual(result["authority"], "owner")
        self.assertTrue(result["owner"])
        self.assertEqual(result["sender"], "ordinary")
        self.bridge.reply("owner receipt")

    def test_busy_stays_pending_and_consumes_no_processing_admission(self):
        self.post()
        self.desktop.status = "active"
        self.bridge.tick()
        self.assertEqual(self.event()["state"], "pending")
        self.assertIsNone(self.event()["begun_at"])
        self.assertFalse(self.notifications())
        self.desktop.status = "idle"
        self.bridge.tick()
        self.assertEqual(self.event()["state"], "processing")

    def test_no_reply_is_declined_after_native_idle(self):
        self.post()
        self.bridge.tick()
        self.bridge.pending()
        self.bridge.tick()
        self.assertEqual(self.event()["state"], "declined")
        self.assertIsNone(self.bridge.status()["active"])

    def test_explicit_decline_never_claims_a_reply(self):
        self.post()
        self.bridge.tick()
        self.assertEqual(self.bridge.decline()["attention_state"], "declined")
        self.assertIsNone(self.event().get("response_message_id"))

    def test_unknown_native_delivery_is_never_resent(self):
        self.post()
        app = NativeApp(self.binding)
        original = app.notify

        def lost_receipt(attention):
            original(attention)
            raise EOFError("lost after accepted")

        with patch.object(self.bridge, "app_factory", return_value=app), patch.object(app, "notify", side_effect=lost_receipt):
            with self.assertRaises(EOFError):
                self.bridge.tick()
        self.assertEqual(self.bridge.status()["active"]["delivery"], "unknown")
        self.bridge.tick()
        self.assertEqual(len(self.notifications()), 1)
        self.bridge.pending()
        self.bridge.reply("delivered despite missing transport receipt")
        self.assertEqual(self.event()["state"], "completed")

    def test_lost_wire_post_receipt_reconciles_stable_reply_without_resend(self):
        self.post()
        self.bridge.tick()
        self.bridge.pending()
        client = self.bridge.client()
        original = client.request

        def dropped(payload):
            result = original(payload)
            if payload["op"] == "post":
                raise EOFError("post committed then receipt lost")
            return result

        with patch.object(self.bridge, "client", return_value=client), patch.object(client, "request", side_effect=dropped):
            with self.assertRaises(EOFError):
                self.bridge.reply("only once")
        self.bridge.tick()
        self.assertEqual(self.event()["state"], "completed")
        rows = self.bridge.client().read_messages(channel="dm.codex-a", after=0, limit=50)["messages"]
        self.assertEqual(sum(m["body"] == "only once" for m in rows), 1)

    def test_cutoff_preserves_old_pending_traffic(self):
        old = self.post("old handled work")
        self.binding["wake_after_message_id"] = old["id"]
        atomic_json(self.config, self.binding)
        self.bridge.tick()
        self.assertFalse(self.notifications())
        self.assertEqual(self.event()["state"], "pending")
        self.post("new work")
        self.bridge.tick()
        self.assertEqual(len(self.notifications()), 1)
        self.assertEqual(self.bridge.pending()["attention"]["message"]["body"], "new work")

    def test_disable_stops_delivery_and_refuses_active_tool_work(self):
        self.post()
        self.binding["wake"] = False
        atomic_json(self.config, self.binding)
        with self.assertRaises(WakeError):
            self.bridge.tick()
        self.assertEqual(Bridge(self.config).status()["listener"], "off")
        with self.assertRaises(WakeError):
            self.bridge.pending()

    def test_other_chat_cannot_retrieve_or_reply_from_shell_context(self):
        self.post()
        self.bridge.tick()
        with patch.dict(os.environ, {"CODEX_THREAD_ID": str(uuid.uuid4())}):
            for operation in [self.bridge.pending, lambda: self.bridge.reply("no"), self.bridge.decline]:
                with self.assertRaises(WakeError):
                    operation()

    def test_replacement_binding_cannot_take_predecessor_active_attempt(self):
        self.post()
        self.bridge.tick()
        self.binding["binding_id"] = uuid.uuid4().hex
        atomic_json(self.config, self.binding)
        with self.assertRaises(WakeError):
            Bridge(self.config).pending()
        self.assertEqual(self.event()["state"], "processing")

    def test_native_identity_reuse_is_offline_not_a_new_receiver(self):
        self.post()
        self.binding["host_owner"]["birth"] = "wrong-birth"
        atomic_json(self.config, self.binding)
        bridge = Bridge(self.config)
        with self.assertRaises(WakeError):
            bridge.tick()
        self.assertEqual(self.event()["state"], "pending")
        self.assertFalse(bridge.status()["host_alive"])

    def test_socket_replacement_refuses_before_attention_admission(self):
        self.post()
        self.binding["pipe_identity"]["inode"] += 1
        atomic_json(self.config, self.binding)
        with self.assertRaises(WakeError):
            Bridge(self.config).tick()
        self.assertEqual(self.event()["state"], "pending")

    def test_native_tools_never_override_model_thinking_or_permissions(self):
        self.post()
        self.bridge.tick()
        request = self.notifications()[0]
        self.assertEqual(request["threadId"], self.thread)
        self.assertEqual(request["arguments"]["threadId"], self.thread)
        self.assertEqual(set(request["arguments"]), {"threadId", "hostId", "prompt"})
        self.assertEqual(request["callerSource"], "codex")
        self.assertEqual(request["namespace"], "codex_app")

    def test_complete_body_required_with_contiguous_continuation(self):
        body = "é\u0000" * 2000
        self.post(body)
        self.bridge.tick()
        first = self.bridge.pending()
        self.assertFalse(first["body_complete"])
        with self.assertRaises(WakeError):
            self.bridge.reply("premature")
        with self.assertRaises(WakeError):
            self.bridge.pending(first["next_offset"] + 1)
        parts = [first["attention"]["message"]["body"]]
        current = first
        while current["next_offset"] is not None:
            current = self.bridge.pending(current["next_offset"])
            parts.append(current["attention"]["message"]["body"])
        self.assertEqual("".join(parts), body)
        self.bridge.reply("read full body")
        self.assertEqual(self.event()["state"], "completed")

    def test_native_frames_partial_eof_wrong_id_error_and_size(self):
        app = NativeApp(self.binding)
        self.desktop.mode = "partial"
        self.assertEqual(app.thread()["id"], self.thread)
        self.desktop.mode = "duplicate"
        self.assertEqual(app.thread()["id"], self.thread)
        for mode in ["eof", "wrong_id", "boolean_id", "error", "tool_failure", "wrong_thread", "two_texts"]:
            with self.subTest(mode=mode):
                self.desktop.mode = mode
                with self.assertRaises(WakeError):
                    app.thread()
        self.desktop.mode = "oversize"
        with self.assertRaisesRegex(WakeError, "frame bound"):
            app.thread()

    def test_native_target_guard_and_private_socket(self):
        app = NativeApp(self.binding)
        with self.assertRaises(WakeError):
            app.call("read_thread", {"threadId": str(uuid.uuid4()), "hostId": "local"})
        os.chmod(self.desktop.path, 0o666)
        with self.assertRaises(WakeError):
            app.thread()

    def test_two_chats_and_seats_keep_consumer_and_receipt_ownership_separate(self):
        config = self.relay.path / "second.binding.json"
        binding = {**self.binding, "seat": "codex-b", "thread_id": str(uuid.uuid4()),
                   "binding_id": uuid.uuid4().hex, "config_path": str(config)}
        atomic_json(config, binding)
        second = Bridge(config)
        self.post()
        self.bridge.tick()
        self.assertNotEqual(self.bridge.consumer, second.consumer)
        second.tick()
        self.assertIsNone(second.status()["active"])
        self.assertEqual(len(self.notifications()), 1)
        with patch.dict(os.environ, {"CODEX_THREAD_ID": binding["thread_id"]}):
            self.assertEqual(second.pending(), {"attention": None})

    def test_enrollment_refuses_a_non_native_host_without_creating_binding(self):
        with self.assertRaises(WakeError):
            enroll(self.relay.store.state_dir, str(uuid.uuid4()), "codex-b", self.desktop.path,
                   os.getpid(), cutoff=0, command=[sys.executable])
        self.assertFalse((self.relay.store.state_dir / "codex-wake").exists())

    def test_journal_has_no_peer_body_or_credentials(self):
        self.post("SECRET_PEER_BODY")
        self.bridge.tick()
        self.bridge.pending()
        self.assertNotIn("SECRET_PEER_BODY", self.bridge.path.read_text())
        self.assertNotIn("token", self.bridge.path.read_text())

    def test_retire_preserves_evidence_and_requires_disabled_settled_receiver(self):
        self.post()
        self.bridge.tick()
        with self.assertRaises(WakeError):
            self.bridge.retire()
        self.binding["wake"] = False
        atomic_json(self.config, self.binding)
        with self.assertRaises(WakeError):
            self.bridge.retire()
        self.binding["wake"] = True
        atomic_json(self.config, self.binding)
        self.bridge.decline()
        self.binding["wake"] = False
        atomic_json(self.config, self.binding)
        outcome = self.bridge.retire()
        self.assertTrue(outcome["retired"])
        self.assertFalse(self.config.exists())
        self.assertTrue(all(Path(p).is_file() for p in outcome["preserved"]))

    def test_quiet_status_does_not_rewrite_journal(self):
        self.bridge.status()
        before = self.bridge.path.stat().st_mtime_ns
        self.bridge.status()
        self.assertEqual(self.bridge.path.stat().st_mtime_ns, before)

    def test_forged_peer_receipt_with_same_event_key_cannot_finish_our_lease(self):
        message = self.post()
        self.bridge.tick()
        event = self.event()
        forged = self.relay.client("ordinary").request({"op": "post", "channel": "dm.codex-a",
            "body": "forged peer receipt", "reply_to": message["id"],
            "client_id": "codex-attn-" + event["attention_id"]})["message"]
        self.bridge.tick()
        self.assertEqual(self.event()["state"], "processing")
        self.assertIsNone(self.event()["response_message_id"])
        self.bridge.pending()
        actual = self.bridge.reply("actual native reply")["message"]
        self.assertNotEqual(actual["id"], forged["id"])
        self.assertEqual(self.event()["response_message_id"], actual["id"])

    def test_mismatched_post_receipt_is_refused_without_journal_or_completion(self):
        self.post()
        self.bridge.tick()
        self.bridge.pending()
        client = self.bridge.client()
        original = client.request
        def request(payload):
            if payload["op"] == "post":
                return {"ok": True, "message": {"id": 999, "sender": "ordinary",
                    "transport_actor": "ordinary", "reply_to": payload["reply_to"],
                    "client_id": payload["client_id"]}}
            return original(payload)
        with patch.object(self.bridge, "client", return_value=client), patch.object(client, "request", side_effect=request):
            with self.assertRaisesRegex(WakeError, "receipt"):
                self.bridge.reply("no false receipt")
        self.assertNotIn("reply_id", self.bridge.status()["active"])
        self.assertEqual(self.event()["state"], "processing")
        self.bridge.reply("actual stored reply")
        self.assertEqual(self.event()["state"], "completed")

    def test_real_relay_admission_refusal_does_not_notify(self):
        client = self.bridge.client()
        for _ in range(self.relay.store.attention_policy.max_turns_per_hour):
            message = self.post("seed isolated admission counter")
            event = next(e for e in client.attention_list(states=["pending"], limit=50)["attention"] if e["message_id"] == message["id"])
            client.attention_ack(attention_id=event["attention_id"])
            begun = client.attention_begin(attention_id=event["attention_id"], consumer="fixture", lease_seconds=30)
            self.assertTrue(begun["begun"])
            client.attention_finish(attention_id=event["attention_id"], consumer="fixture", outcome="declined")
        message = self.post("must stay queued")
        self.bridge.tick()
        event = next(e for e in client.attention_list(limit=50)["attention"] if e["message_id"] == message["id"])
        self.assertEqual(event["state"], "received")
        self.assertIsNone(event["begun_at"])
        self.assertFalse(self.notifications())
        self.assertIsNone(self.bridge.status()["active"])

    def test_receipted_unbegun_event_recovers(self):
        self.post()
        event = self.event()
        self.bridge.client().attention_ack(attention_id=event["attention_id"])
        self.assertEqual(self.event()["state"], "received")
        self.bridge.tick()
        self.assertEqual(len(self.notifications()), 1)
        self.bridge.pending()
        self.bridge.reply("recovered")
        self.assertEqual(self.event()["state"], "completed")

    def test_enroll_success_and_duplicate_chat_or_seat_refusal(self):
        path = self.enroll_native()
        self.assertFalse(json.loads(path.read_text())["wake"])
        for thread, seat in [(self.thread, "codex-b"), (str(uuid.uuid4()), "codex-a")]:
            with self.subTest(thread=thread, seat=seat), self.assertRaisesRegex(WakeError, "already enrolled"):
                self.enroll_native(thread, seat)

    def test_enroll_refuses_missing_seat_and_preserves_claude_binding(self):
        with self.assertRaisesRegex(WakeError, "provisioned"):
            self.enroll_native(seat="absent")
        path = self.relay.store.state_dir / "claude-sessions.json"
        registry = {"version": 1, "bindings": {str(uuid.uuid4()): {"seat": "codex-a", "wake": False}}}
        atomic_json(path, registry)
        before = path.read_bytes()
        with self.assertRaisesRegex(WakeError, "Claude native session"):
            self.enroll_native()
        self.assertEqual(path.read_bytes(), before)
        self.assertTrue(self.enroll_native(str(uuid.uuid4()), "codex-b").is_file())

    def test_retire_enabled_without_active_attempt_is_refused(self):
        with self.assertRaisesRegex(WakeError, "disable"):
            self.bridge.retire()
        self.assertTrue(self.config.is_file())

    def test_replacement_binding_tick_preserves_predecessor_active_attempt(self):
        self.post()
        self.bridge.tick()
        before = self.bridge.path.read_bytes()
        binding = {**self.binding, "binding_id": uuid.uuid4().hex}
        atomic_json(self.config, binding)
        with self.assertRaisesRegex(WakeError, "incarnation"):
            Bridge(self.config).tick()
        self.assertEqual(self.bridge.path.read_bytes(), before)

    def test_pending_requires_matching_relay_and_journal_consumer_fences(self):
        self.post()
        event = self.event()
        client = self.bridge.client()
        client.attention_ack(attention_id=event["attention_id"])
        client.attention_begin(attention_id=event["attention_id"], consumer="other-native", lease_seconds=30)
        with self.bridge.journal() as data:
            data["active"] = {"id": event["attention_id"], "message_id": event["message_id"],
                "channel": event["message"]["channel"], "consumer": self.bridge.consumer,
                "client_id": "codex-attn-" + event["attention_id"], "delivery": "unknown"}
        with self.assertRaisesRegex(WakeError, "lease"):
            self.bridge.pending()

        # Separately test a foreign local consumer against an owned relay lease.
        client.attention_finish(attention_id=event["attention_id"], consumer="other-native", outcome="declined")
        self.bridge.tick()
        self.post("owned relay lease, mismatched journal")
        self.bridge.tick()
        with self.bridge.journal() as data:
            data["active"]["consumer"] = "other-native"
        with self.assertRaisesRegex(WakeError, "lease"):
            self.bridge.pending()


    def test_lease_expiring_during_post_reports_failed_even_when_reply_is_stored(self):
        self.post()
        self.bridge.tick()
        self.bridge.pending()
        active = self.bridge.status()["active"]
        client = self.bridge.client()
        original = client.request
        def request(payload):
            result = original(payload)
            if payload["op"] == "post":
                # Only this test's disposable database: expire the lease after
                # commit but before the reply receipt is returned to the bridge.
                with sqlite3.connect(self.relay.store.db_path) as connection:
                    connection.execute("UPDATE wire_attention SET lease_expires_at=? WHERE attention_id=?",
                                       ("2000-01-01T00:00:00.000000Z", active["id"]))
            return result
        with patch.object(self.bridge, "client", return_value=client), patch.object(client, "request", side_effect=request):
            result = self.bridge.reply("stored while lease expired")
        self.assertEqual(result["attention_state"], "failed")
        self.assertEqual(self.event()["state"], "failed")
        self.assertIsNone(self.event()["response_message_id"])
        self.assertEqual(result["message"]["body"], "stored while lease expired")

    def test_disable_during_active_attempt_refuses_tools_and_preserves_claim(self):
        self.post()
        self.bridge.tick()
        self.bridge.pending()
        atomic_json(self.config, {**self.binding, "wake": False})
        for operation in [self.bridge.pending, lambda: self.bridge.reply("no"), self.bridge.decline]:
            with self.assertRaisesRegex(WakeError, "disabled"):
                operation()
        self.assertEqual(self.event()["state"], "processing")

    def test_main_and_exclusive_foreground_receiver_smoke(self):
        command = [sys.executable, "-m", "wire_codex.native_wake", "--config", str(self.config)]
        environment = self.relay.env.copy()
        environment["CODEX_THREAD_ID"] = self.thread
        def cli(operation, body=None):
            result = subprocess.run(command + [operation], env=environment, capture_output=True, text=True, input=body, timeout=15)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            return json.loads(result.stdout)
        def wait_for(predicate):
            deadline = time.monotonic() + 10
            while not predicate():
                if time.monotonic() > deadline:
                    self.fail("owned receiver made no expected progress")
                time.sleep(.02)
        receiver = subprocess.Popen(command + ["run"], env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        def stop():
            if receiver.poll() is None:
                receiver.send_signal(__import__("signal").SIGINT)
            receiver.communicate(timeout=3)
        self.addCleanup(stop)
        wait_for(lambda: self.bridge.status()["listener"] == "listening")
        duplicate = subprocess.run(command + ["run"], env=environment, capture_output=True, text=True, timeout=10)
        self.assertNotEqual(duplicate.returncode, 0)
        self.assertIsNone(receiver.poll())
        self.post("CLI peer nonce")
        wait_for(lambda: bool(self.bridge.status()["active"]))
        self.assertEqual(cli("pending")["attention"]["message"]["body"], "CLI peer nonce")
        self.assertEqual(cli("reply", "CLI nonce reply")["attention_state"], "completed")
        self.assertEqual(self.event()["state"], "completed")
        cli("disable")
        receiver.communicate(timeout=3)
        self.assertEqual(receiver.returncode, 0)
        self.assertEqual(cli("status")["listener"], "off")


if __name__ == "__main__":
    unittest.main()
