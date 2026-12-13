"""Native enrollment and Wake receipts against disposable real relays."""
from pathlib import Path
import json
import os
import subprocess
import sys
import threading
import time
import unittest
from unittest.mock import Mock, patch

from test_claude_code_adapter import AdapterTestCase, PLUGIN, ToolFailed, load_server_module

sys.path.insert(0, str(PLUGIN / "server"))
from wire_sessions import BindingError, enroll, read_registry, resolve
from wake_bridge import Bridge, process_identity
import wake_bridge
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

    def test_wake_cutoff_is_explicit_preserved_and_visible_in_whoami(self):
        enroll(self.state_dir, "native-a", "alice", wake_after_message_id=7)
        self.assertEqual(resolve(self.state_dir, "native-a").wake_after_message_id, 7)
        identity = self.adapter("alice", "native-a").call("whoami")
        self.assertEqual(identity["wake_after_message_id"], 7)
        enroll(self.state_dir, "native-a", "alice", wake=True)
        self.assertEqual(resolve(self.state_dir, "native-a").wake_after_message_id, 7)
        enroll(self.state_dir, "native-a", "alice", wake_after_message_id=0)
        self.assertEqual(resolve(self.state_dir, "native-a").wake_after_message_id, 0)

    def test_wake_cutoff_cli_preserves_watermark_when_disabling(self):
        command = [sys.executable, str(PLUGIN / "server" / "wire_sessions.py"),
                   "--state-dir", str(self.state_dir), "enroll", "--session", "native-a", "--seat", "alice"]
        enabled = subprocess.run(command + ["--wake", "--wake-after-message-id", "7"],
                                 capture_output=True, text=True)
        self.assertEqual(enabled.returncode, 0, enabled.stderr)
        self.assertEqual(json.loads(enabled.stdout)["bindings"]["native-a"]["wake_after_message_id"], 7)
        disabled = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual(disabled.returncode, 0, disabled.stderr)
        binding = resolve(self.state_dir, "native-a")
        self.assertFalse(binding.wake)
        self.assertEqual(binding.wake_after_message_id, 7)

    def test_invalid_wake_cutoff_never_changes_enrollment(self):
        enroll(self.state_dir, "native-a", "alice")
        registry = self.state_dir / "claude-sessions.json"
        before = registry.read_bytes()
        for invalid in (-1, True, "7", 2 ** 63):
            with self.subTest(invalid=invalid), self.assertRaises(BindingError):
                enroll(self.state_dir, "native-a", "alice", wake_after_message_id=invalid)
            self.assertEqual(registry.read_bytes(), before)
        data = json.loads(before)
        data["bindings"]["native-a"]["wake_after_message_id"] = True
        registry.write_text(json.dumps(data))
        with self.assertRaises(BindingError):
            read_registry(self.state_dir)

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


class WakeLifecycleTests(AdapterTestCase):
    """Portable lease/receipt behavior with a deterministic host identity.

    Real Linux process identity is checked separately below. These tests still
    use real isolated relays on every platform; only host process discovery is
    substituted, so macOS keeps the delivery and reconciliation coverage.
    """

    def setUp(self):
        super().setUp()
        enroll(self.state_dir, "native-a", "alice", wake=True)
        self.owner = {"pid": os.getpid(), "birth": "fixture-incarnation"}

        def identity(pid):
            if pid != self.owner["pid"]:
                raise ProcessLookupError(pid)
            return dict(self.owner)

        patcher = patch("wake_bridge.process_identity", side_effect=identity)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.bridge = Bridge(self.state_dir, "native-a", self.owner)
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

    def test_owner_attention_wakes_peer_and_preserves_canonical_provenance(self):
        self.store.add_seat("human", role="owner")
        human = WireClient(self.store, seat="human", owner_messages=True)
        self.bridge.lifecycle("UserPromptSubmit")
        trigger = human.request({"op": "post", "channel": "dm.alice",
                                 "body": "Owner instruction for the enrolled peer"})["message"]
        self.assertIsNone(self.bridge.poll())
        self.idle()
        event = self.bridge.poll()
        self.assertIsNotNone(event)
        pending = self.bridge.pending()
        self.assertEqual(pending["attention_id"], event)
        canonical = human.request({"op": "read", "channel": "dm.alice", "after": 0, "limit": 1})["messages"][0]
        self.assertEqual(pending["message"], canonical)
        self.assertEqual((pending["message"]["authority"], pending["message"]["owner"]),
                         ("owner", True))
        key = self.bridge.reply_key("dm.alice", trigger["id"])
        reply = self.target.request({"op": "post", "channel": "dm.alice",
                                     "body": "Peer reply", "reply_to": trigger["id"],
                                     "client_id": key})["message"]
        self.assertEqual((reply["sender"], reply["transport_actor"],
                          reply["authority"], reply["owner"]),
                         ("alice", "alice", "peer", False))
        self.bridge.replied("dm.alice", trigger["id"], reply["id"])
        settled = self.bridge.client().attention_ack(attention_id=event)
        self.assertEqual(settled["state"], "completed")
        self.assertEqual(settled["response_message_id"], reply["id"])
        self.assertIsNone(self.bridge.poll())
        with self.store.connect() as db:
            self.assertEqual(db.execute("SELECT role FROM seats WHERE name='alice'").fetchone()[0], "peer")
        self.assertEqual(self.store.get_cursor(seat=self.store.authenticate(
            "alice", (self.store.seat_dir / "alice.token").read_text().strip()), channel="dm.alice"), 0)

    def test_owner_history_lost_reply_receipt_reconciles_without_reposting(self):
        self.store.add_seat("human", role="owner")
        human = WireClient(self.store, seat="human", owner_messages=True)
        self.idle()
        trigger = human.request({"op": "post", "channel": "dm.alice",
                                 "body": "Owner trigger"})["message"]
        event = self.bridge.poll()
        key = self.bridge.reply_key("dm.alice", trigger["id"])
        reply = self.target.request({"op": "post", "channel": "dm.alice",
                                     "body": "Reply whose receipt was lost",
                                     "reply_to": trigger["id"], "client_id": key})["message"]
        human.request({"op": "post", "channel": "dm.alice", "body": "Later owner message"})
        before = self.count("messages")
        self.idle()
        self.assertEqual(self.count("messages"), before)
        settled = self.bridge.client().attention_ack(attention_id=event)
        self.assertEqual(settled["state"], "completed")
        self.assertEqual(settled["response_message_id"], reply["id"])
        with self.bridge.journal() as data:
            self.assertIsNone(data["active"])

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

    def test_activation_cutoff_leaves_old_receipts_and_wakes_fresh_owner_input(self):
        self.idle()
        old = self.ping("already-handled")
        enroll(self.state_dir, "native-a", "alice", wake=True,
               wake_after_message_id=old["id"])
        self.assertIsNone(self.bridge.poll())
        self.store.add_seat("human", role="owner")
        fresh = WireClient(self.store, seat="human", owner_messages=True).request(
            {"op": "post", "channel": "dm.alice", "body": "Fresh owner instruction"})["message"]
        event = self.bridge.poll()
        self.assertEqual(self.bridge.pending()["message_id"], fresh["id"])
        rows = self.bridge.client().attention_list()["attention"]
        previous = next(row for row in rows if row["message_id"] == old["id"])
        self.assertEqual(previous["state"], "pending")
        self.assertIsNone(previous["begun_at"])
        self.assertIsNone(previous["received_at"])
        self.assertEqual(next(row for row in rows if row["attention_id"] == event)["state"], "processing")

    def test_activation_cutoff_does_not_discard_existing_active_attempt(self):
        self.idle()
        trigger = self.ping()
        event = self.bridge.poll()
        enroll(self.state_dir, "native-a", "alice", wake=True,
               wake_after_message_id=trigger["id"])
        self.assertEqual(self.bridge.pending()["attention_id"], event)
        self.assertIsNone(self.bridge.poll())
        self.assertEqual(self.bridge.reply_key("dm.alice", trigger["id"]),
                         "claude-attn-" + event)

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


class PlatformBoundaryTests(unittest.TestCase):
    def test_non_linux_process_probe_refuses_without_reading_proc(self):
        with patch.object(sys, "platform", "darwin"), patch.object(
            Path, "read_text", side_effect=AssertionError("unsupported /proc read")
        ) as read:
            with self.assertRaisesRegex(BindingError, "Linux"):
                process_identity(os.getpid())
            with self.assertRaisesRegex(BindingError, "Linux"):
                wake_bridge.native_owner()
        read.assert_not_called()

    def test_capability_names_linux_only(self):
        for platform in ("linux", "darwin", "freebsd"):
            with self.subTest(platform=platform), patch.object(sys, "platform", platform):
                self.assertEqual(wake_bridge.native_wake_supported(), platform == "linux")


@unittest.skipUnless(sys.platform == "linux", "real /proc birth identity is Linux-only")
class LinuxProcessIdentityTests(unittest.TestCase):
    def test_current_process_is_live_but_another_birth_is_not(self):
        owner = process_identity(os.getpid())
        self.assertEqual(owner["pid"], os.getpid())
        self.assertTrue(owner["birth"].isdigit())
        self.assertTrue(wake_bridge.owner_alive(owner))
        self.assertFalse(wake_bridge.owner_alive({**owner, "birth": "another-incarnation"}))


class UnsupportedWakeTests(AdapterTestCase):
    def test_unsupported_wake_is_visible_and_messaging_still_works(self):
        enroll(self.state_dir, "native-a", "alice", wake=True)
        module = load_server_module()
        env = {"AIVENGERS_WIRE_SEAT": "alice", "CLAUDE_CODE_SESSION_ID": "native-a",
               "AIVENGERS_WIRE_STATE_DIR": str(self.state_dir)}
        with patch.dict(os.environ, env), patch.object(module, "native_wake_supported", return_value=False), patch.object(
            module, "native_owner", side_effect=AssertionError("unsupported native owner probe")
        ) as probe:
            tools = module.Tools(module.WireAdapter())
            status = tools.call("whoami", {})
            self.assertTrue(status["wake_enabled"])
            self.assertFalse(status["wake_status"]["supported"])
            self.assertEqual(status["wake_status"]["listener"], "off")
            self.assertIn("Linux", status["wake_status"]["reason"])
            peer = WireClient(self.store, seat="bob")
            trigger = peer.request({"op": "post", "channel": "dm.alice", "body": "pending"})["message"]
            pending = tools.call("wake_pending", {})
            self.assertFalse(pending["enabled"])
            self.assertFalse(pending["supported"])
            self.assertIsNone(pending["attention_id"])
            posted = tools.call("post", {"channel": "general", "body": "ordinary post"})
            self.assertEqual(posted["sender"], "alice")
            canonical = peer.request({"op": "read", "channel": "general", "after": posted["id"] - 1, "limit": 1})["messages"][0]
            self.assertEqual(canonical["transport_actor"], "alice")
            self.assertFalse(canonical["owner"])
            self.assertEqual(canonical["authority"], "peer")
            reply = tools.call("reply", {"channel": "dm.alice", "body": "ordinary reply", "reply_to": trigger["id"]})
            self.assertEqual(reply["reply_to"], trigger["id"])
            self.assertEqual(WireClient(self.store, seat="alice").attention_list()["attention"][0]["state"], "pending")
            self.assertFalse((self.state_dir / "claude-wake").exists())
            probe.assert_not_called()
