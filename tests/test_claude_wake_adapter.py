"""Native enrollment and Wake receipts against disposable real relays."""
from pathlib import Path
import json
import os
import sys
import threading
import time
import unittest
from unittest.mock import Mock, patch

from test_claude_code_adapter import AdapterTestCase, PLUGIN, ToolFailed

sys.path.insert(0, str(PLUGIN / "server"))
from wire_sessions import BindingError, enroll, read_registry, resolve
from wake_bridge import Bridge, process_identity
from aivengers_wire.client import WireClient


class NativeEnrollmentTests(AdapterTestCase):
    def test_two_sessions_same_environment_use_distinct_enrollments(self):
        enroll(self.state_dir, "native-a", "alice")
        enroll(self.state_dir, "native-b", "bob")
        a = self.adapter("alice", "native-a", AIVENGERS_WIRE_REQUIRE_ENROLLMENT="1")
        b = self.adapter("alice", "native-b", AIVENGERS_WIRE_REQUIRE_ENROLLMENT="1")
        self.assertEqual(a.call("whoami")["seat"], "alice")
        identity = b.call("whoami")
        self.assertEqual(identity["seat"], "bob")
        self.assertEqual(identity["binding_source"], "native_session")
        self.assertFalse(identity["wake_enabled"])
        notice = self.hook("alice", {"hook_event_name": "SessionStart", "session_id": "native-b"})
        self.assertIn("Connected as seat bob", notice.stdout)

    def test_required_unbound_session_never_falls_back_to_folder_seat(self):
        adapter = self.adapter("alice", "unbound", AIVENGERS_WIRE_REQUIRE_ENROLLMENT="1")
        with self.assertRaises(ToolFailed) as caught:
            adapter.call("whoami")
        self.assertEqual(caught.exception.payload["kind"], "not_configured")
        self.assertEqual(self.count("messages"), 0)

    def test_enrollment_conflict_requires_explicit_transfer_and_fences_old_adapter(self):
        enroll(self.state_dir, "old", "alice")
        a = self.adapter("alice", "old")
        self.assertEqual(a.call("whoami")["seat"], "alice")
        with self.assertRaises(BindingError):
            enroll(self.state_dir, "new", "alice")
        enroll(self.state_dir, "new", "alice", replace=True)
        with self.assertRaises(ToolFailed):
            a.call("post", {"channel": "general", "body": "stale"})
        self.assertEqual(self.count("messages"), 0)
        self.assertEqual(set(read_registry(self.state_dir)["bindings"]), {"new"})

    def test_explicit_binding_does_not_inherit_wrong_folder_token(self):
        enroll(self.state_dir, "native-b", "bob")
        a = self.adapter("alice", "native-b", AIVENGERS_WIRE_TOKEN_FILE=str(self.store.seat_dir / "alice.token"))
        self.assertEqual(a.call("whoami")["seat"], "bob")

    def test_binding_change_inside_same_session_cannot_relabel_a_retry(self):
        enroll(self.state_dir, "native-a", "alice")
        a = self.adapter("alice", "native-a")
        a.call("whoami")
        enroll(self.state_dir, "native-a", "bob", replace=True)
        with self.assertRaises(ToolFailed):
            a.call("reply", {"channel": "general", "reply_to": 1, "body": "changed"})
        self.assertEqual(self.count("messages"), 0)

    def test_malformed_registry_never_selects_legacy_identity(self):
        (self.state_dir / "claude-sessions.json").write_text('{"broken": true}')
        with self.assertRaises(BindingError):
            resolve(self.state_dir, "native-a")

    def test_enrollment_cannot_create_state_or_credentials(self):
        with self.assertRaises(BindingError):
            enroll(self.root / "missing", "native-a", "alice")
        self.assertFalse((self.root / "missing").exists())
        with self.assertRaises(BindingError):
            enroll(self.state_dir, "native-a", "absent")
        self.assertEqual(self.count("seats"), 2)


class NativeWakeTests(AdapterTestCase):
    def setUp(self):
        super().setUp()
        enroll(self.state_dir, "native-a", "alice", wake=True)
        self.bridge = Bridge(self.state_dir, "native-a", process_identity(os.getpid()))
        self.target = WireClient(self.store, seat="alice")
        self.peer = WireClient(self.store, seat="bob")

    def ping(self, key="one"):
        return self.peer.request({"op": "post", "channel": "dm.alice", "body": "fixture", "client_id": key})["message"]

    def idle(self):
        self.bridge.lifecycle("Stop")

    def test_busy_queues_then_idle_claims_once(self):
        self.bridge.lifecycle("UserPromptSubmit")
        message = self.ping()
        self.assertIsNone(self.bridge.poll())
        self.assertEqual(self.target.attention_list()["attention"][0]["state"], "pending")
        self.idle()
        event = self.bridge.poll()
        self.assertIsNotNone(event)
        self.assertIsNone(self.bridge.poll())
        row = self.target.attention_ack(attention_id=event)
        self.assertEqual(row["state"], "processing")
        self.assertEqual(row["message_id"], message["id"])

    def test_real_reply_settles_existing_relay_event(self):
        self.idle(); trigger = self.ping(); event = self.bridge.poll()
        key = self.bridge.reply_key("dm.alice", trigger["id"])
        reply = self.target.request({"op": "post", "channel": "dm.alice", "body": "reply", "reply_to": trigger["id"], "client_id": key})["message"]
        self.bridge.replied("dm.alice", trigger["id"], reply["id"])
        row = self.target.attention_ack(attention_id=event)
        self.assertEqual(row["state"], "completed")
        self.assertEqual(row["response_message_id"], reply["id"])
        self.assertIsNone(self.bridge.reply_key("dm.alice", trigger["id"]))

    def test_lost_post_receipt_is_reconciled_without_reposting(self):
        self.idle(); trigger = self.ping(); event = self.bridge.poll()
        key = self.bridge.reply_key("dm.alice", trigger["id"])
        self.target.request({"op": "post", "channel": "dm.alice", "body": "reply", "reply_to": trigger["id"], "client_id": key})
        before = self.count("messages")
        self.idle()
        self.assertEqual(self.count("messages"), before)
        self.assertEqual(self.target.attention_ack(attention_id=event)["state"], "completed")

    def test_new_incarnation_does_not_steal_old_processing_lease(self):
        self.idle(); self.ping(); event = self.bridge.poll()
        other = Bridge(self.state_dir, "native-a", {"pid": os.getpid(), "birth": "replacement"})
        with self.assertRaises(BindingError):
            other.lifecycle("Stop")
        self.assertEqual(self.target.attention_ack(attention_id=event)["consumer"], self.bridge.consumer)

    def test_expired_claim_cannot_send_through_wake_reply_path(self):
        self.idle(); trigger = self.ping(); event = self.bridge.poll()
        with self.store.connect() as db:
            db.execute("UPDATE wire_attention SET lease_expires_at='2000-01-01T00:00:00Z' WHERE attention_id=?", (event,))
        with self.assertRaises(BindingError):
            self.bridge.reply_key("dm.alice", trigger["id"])
        self.assertEqual(self.target.attention_ack(attention_id=event)["state"], "failed")
        self.assertEqual(self.count("messages"), 1)

    def test_listener_survives_quiet_period_and_returns_only_an_id(self):
        self.idle(); got = []
        worker = threading.Thread(target=lambda: got.append(self.bridge.watch(lifetime=3, interval=.02)))
        worker.start(); time.sleep(.15)
        self.assertTrue(worker.is_alive())
        self.ping(); worker.join(timeout=3)
        self.assertFalse(worker.is_alive()); self.assertEqual(len(got), 1)
        self.assertRegex(got[0], r"^[a-f0-9]+$")

    def test_wake_disable_stops_listener_without_consuming_event(self):
        self.idle(); self.ping()
        enroll(self.state_dir, "native-a", "alice", wake=False)
        self.assertIsNone(self.bridge.watch(lifetime=.2, interval=.01))
        self.assertEqual(self.target.attention_list()["attention"][0]["state"], "pending")

    def test_rate_refusal_does_not_signal_or_retry_model_turn(self):
        self.idle()
        client = Mock()
        client.attention_list.return_value = {"attention": [{"attention_id": "test"}]}
        client.attention_begin.return_value = {"begun": False, "retry_after_seconds": 60}
        with patch.object(self.bridge, "client", return_value=client):
            self.assertIsNone(self.bridge.poll()); self.assertIsNone(self.bridge.poll())
        self.assertEqual(client.attention_begin.call_count, 1)

    def test_retrieved_message_without_reply_is_declined_at_native_stop(self):
        self.idle(); self.ping(); event = self.bridge.poll()
        self.assertEqual(self.bridge.pending()["attention_id"], event)
        self.idle()
        self.assertEqual(self.target.attention_ack(attention_id=event)["state"], "declined")

    def test_native_stop_persists_idle_while_relay_is_unavailable(self):
        self.idle(); self.ping(); event = self.bridge.poll()
        self.bridge.lifecycle("UserPromptSubmit")
        self.stop_relay()
        with self.assertRaises(Exception):
            self.idle()
        with self.bridge.journal() as data:
            self.assertFalse(data["busy"])
        self.start_relay()
        self.assertEqual(self.target.attention_ack(attention_id=event)["state"], "processing")
        self.assertIsNone(self.bridge.poll())  # no replay of an unknown in-flight turn

    def test_dead_receiver_is_not_reported_as_listening(self):
        with self.bridge.journal() as data:
            data["listener"] = "listening"
            data["listener_owner"] = {"pid": os.getpid(), "birth": "wrong-incarnation"}
        self.assertEqual(self.bridge.status()["listener"], "off")
