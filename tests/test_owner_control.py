"""Trusted human messages and grants; all state is disposable and synthetic."""
from contextlib import closing
from pathlib import Path
import hashlib
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from aivengers_wire.errors import WireError
from aivengers_wire.storage import WireStore

FIXTURE = Path(__file__).parent / "fixtures" / "wire_v1_owner_migration.sql"


def snapshot(path):
    with closing(sqlite3.connect(path)) as db:
        tables = [row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        return {name: ([row[1] for row in db.execute(f'PRAGMA table_info("{name}")')],
                       db.execute(f'SELECT * FROM "{name}" ORDER BY rowid').fetchall())
                for name in tables}


class OwnerMigrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="wom-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.state = self.root / "state"
        self.state.mkdir()
        (self.state / "seats").mkdir()
        self.store = WireStore(self.state)
        with closing(sqlite3.connect(self.store.db_path)) as db:
            db.executescript(FIXTURE.read_text())
        for seat in ("bino", "tech", "gateway"):
            (self.store.seat_dir / (seat + ".token")).write_text("fixture-" + seat + "-token\n")
        self.backup = self.root / "before-owner.db"

    def test_initialize_does_not_implicitly_migrate_existing_state(self):
        before = hashlib.sha256(self.store.db_path.read_bytes()).hexdigest()
        with self.assertRaisesRegex(WireError, "migrat"):
            self.store.initialize()
        self.assertEqual(hashlib.sha256(self.store.db_path.read_bytes()).hexdigest(), before)
        with closing(sqlite3.connect(self.store.db_path)) as db:
            self.assertEqual(db.execute("SELECT value FROM metadata WHERE key='schema_version'").fetchone()[0], "1")

    def test_migration_preserves_history_relations_leases_and_sequence(self):
        before = snapshot(self.store.db_path)
        tokens = {p.name: p.read_bytes() for p in self.store.seat_dir.iterdir()}
        result = self.store.migrate_owner_schema(backup_path=self.backup)
        self.assertEqual(result["status"], "migrated")
        self.assertEqual(snapshot(self.backup), before)
        with closing(sqlite3.connect(self.store.db_path)) as db:
            for table, (columns, rows) in before.items():
                if table == "metadata":
                    continue
                names = ",".join('"' + name + '"' for name in columns)
                self.assertEqual(db.execute(f'SELECT {names} FROM "{table}" ORDER BY rowid').fetchall(), rows, table)
            self.assertEqual(db.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(db.execute("SELECT value FROM metadata WHERE key='schema_version'").fetchone()[0], "2")
            self.assertEqual(db.execute("SELECT seq FROM sqlite_sequence WHERE name='messages'").fetchone()[0], 777)
            self.assertEqual(db.execute("SELECT DISTINCT role FROM seats").fetchall(), [("peer",)])
            self.assertEqual(db.execute("SELECT owner_source_message_id,assigned_to,reviewer FROM wire_tasks").fetchall(), [(None, None, None)])
            names = {x[0] for x in db.execute("SELECT name FROM sqlite_master")}
            self.assertTrue({"fixture_message_body", "fixture_message_marker"} <= names)
        self.assertEqual({p.name: p.read_bytes() for p in self.store.seat_dir.iterdir()}, tokens)
        self.store.initialize()
        self.assertEqual(self.store.migrate_owner_schema(backup_path=self.backup)["status"], "already_current")

    def test_failed_validation_rolls_back_the_whole_migration(self):
        before = snapshot(self.store.db_path)
        with patch.object(self.store, "_verify_owner_migration", side_effect=WireError("fixture failure")):
            with self.assertRaisesRegex(WireError, "fixture failure"):
                self.store.migrate_owner_schema(backup_path=self.backup)
        self.assertEqual(snapshot(self.store.db_path), before)
        self.assertEqual(snapshot(self.backup), before)

    def test_existing_backup_is_never_overwritten(self):
        self.backup.write_bytes(b"keep me")
        before = snapshot(self.store.db_path)
        with self.assertRaises(WireError):
            self.store.migrate_owner_schema(backup_path=self.backup)
        self.assertEqual(self.backup.read_bytes(), b"keep me")
        self.assertEqual(snapshot(self.store.db_path), before)

    def test_migration_refuses_a_present_relay_socket_path(self):
        self.store.socket_path.touch()
        before = snapshot(self.store.db_path)
        with self.assertRaisesRegex(WireError, "stop|offline"):
            self.store.migrate_owner_schema(backup_path=self.backup)
        self.assertFalse(self.backup.exists())
        self.assertEqual(snapshot(self.store.db_path), before)


class OwnerStoreTests(unittest.TestCase):
    def setUp(self):
        from aivengers_wire.storage import PeerCredentials
        self.temp = tempfile.TemporaryDirectory(prefix="wos-")
        self.addCleanup(self.temp.cleanup)
        self.store = WireStore(Path(self.temp.name) / "state")
        self.store.initialize()
        self.store.add_seat("bino", can_forward=True, role="owner")
        self.store.add_seat("tech")
        self.store.add_seat("rookie")
        self.bino = self.store.authenticate("bino", (self.store.seat_dir / "bino.token").read_text().strip())
        self.tech = self.store.authenticate("tech", (self.store.seat_dir / "tech.token").read_text().strip())
        self.peer = PeerCredentials(123, 1000, 1000)

    def post(self, **kwargs):
        fields = dict(seat=self.bino, peer=self.peer, channel="project", body="instruction",
                      reply_to=None, forwarded_for=None, client_id=None)
        fields.update(kwargs)
        return self.store.post_message(**fields)

    def issue(self, **kwargs):
        fields = dict(seat=self.bino, peer=self.peer, task_id="owner-work", channel="project",
                      title="Fix it", body="Implement the useful thing", assigned_to="tech",
                      reviewer="rookie", scope={"paths": ["src/"]})
        fields.update(kwargs)
        return self.store.issue_task(**fields)

    def test_direct_owner_forwarded_peer_and_fresh_role(self):
        direct = self.post()
        self.assertEqual((direct["authority"], direct["owner"]), ("owner", True))
        forwarded = self.post(forwarded_for="bino")
        self.assertEqual((forwarded["authority"], forwarded["owner"], forwarded["provenance"]), ("peer", False, "forwarded"))
        self.store.set_seat_role("bino", "peer")
        self.assertFalse(self.post()["owner"])  # cached authenticated Seat still says owner
        self.store.set_seat_role("tech", "owner")
        self.assertTrue(self.post(seat=self.tech)["owner"])  # cached Seat still says peer
        self.assertTrue(self.store.read_messages(channel="project", after=0, limit=100)[0]["owner"])

    def test_retry_preserves_original_authority_across_role_changes(self):
        old = self.post(client_id="stable")
        self.store.set_seat_role("bino", "peer")
        retry = self.post(client_id="stable")
        self.assertTrue(retry["duplicate"])
        self.assertEqual(retry["id"], old["id"])
        self.assertTrue(retry["owner"])
        peer = self.post(client_id="peer-stable")
        self.store.set_seat_role("bino", "owner")
        self.assertFalse(self.post(client_id="peer-stable")["owner"])
        self.assertFalse(peer["owner"])

    def test_atomic_issue_is_addressed_idempotent_and_has_source(self):
        first = self.issue()
        task = first["task"]
        self.assertEqual(task["owner_source_message_id"], first["message"]["id"])
        self.assertEqual((task["assigned_to"], task["reviewer"], task["created_by"]), ("tech", "rookie", "bino"))
        events = self.store.attention_for_message(first["message"]["id"])
        self.assertEqual([e["target_seat"] for e in events], ["tech"])
        self.assertTrue(events[0]["message"]["owner"])
        self.store.set_seat_role("bino", "peer")
        retry = self.issue()
        self.assertEqual(retry["task"], task)
        self.assertTrue(retry["message"]["duplicate"])
        self.assertEqual(len(self.store.read_messages(channel=None, after=0, limit=100)), 1)
        with self.assertRaisesRegex(WireError, "different task"):
            self.issue(body="changed")

    def test_peer_cannot_issue_and_rollback_leaves_no_partial_grant(self):
        with self.assertRaisesRegex(WireError, "owner seat"):
            self.issue(seat=self.tech)
        with self.store.connect() as db:
            db.execute("CREATE TRIGGER fail_task BEFORE INSERT ON wire_tasks BEGIN SELECT RAISE(ABORT, 'fixture'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            self.issue()
        self.assertEqual(self.store.list_tasks(), [])
        self.assertEqual(self.store.read_messages(channel=None, after=0, limit=100), [])
        with self.store.connect() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM wire_attention").fetchone()[0], 0)

    def test_scope_has_no_new_small_quota_and_unknown_assignee_refuses(self):
        result = self.issue(scope={"instructions": "x" * 6000})
        self.assertEqual(len(result["task"]["scope"]["instructions"]), 6000)
        with self.assertRaisesRegex(WireError, "missing"):
            self.issue(task_id="other", assigned_to="unknown")
        self.assertEqual(len(self.store.list_tasks()), 1)

    def test_assigned_grant_blocks_wrong_wake_and_peer_cancellation(self):
        self.issue()
        with self.assertRaisesRegex(WireError, "different seat"):
            self.store.request_wake(requester=self.tech, target_seat="rookie", task_ref="owner-work")
        with self.assertRaisesRegex(WireError, "owner seat"):
            self.store.cancel_task(task_id="owner-work", owner_seat=self.tech)
        wake, _, _ = self.store.request_wake(requester=self.tech, target_seat="tech", task_ref="owner-work")
        self.store.cancel_task(task_id="owner-work", owner_seat=self.bino)
        self.assertEqual(self.store.get_wake(wake["wake_id"])["state"], "cancelled")

    def test_existing_add_does_not_silently_promote(self):
        with self.assertRaises(WireError):
            self.store.add_seat("tech", role="owner")
        self.assertFalse(self.post(seat=self.tech)["owner"])


from test_wire import RelayFixture
from aivengers_wire.client import WireClient


class OwnerRelayTests(RelayFixture):
    def setUp(self):
        super().setUp()
        self.store.set_seat_role("bino", "owner")
        self.owner = WireClient(self.store, seat="bino", owner_messages=True)
        self.reader = WireClient(self.store, seat="tech", owner_messages=True)

    def issue(self, **kwargs):
        payload = dict(op="task_issue", task_id="relay-work", channel="project", title="Build",
                       body="Do the work", assigned_to="tech", scope={"paths": ["src/"]})
        payload.update(kwargs)
        return self.owner.request(payload)

    def test_owner_aware_client_keeps_entire_legal_request_budget(self):
        from aivengers_wire.protocol import MAX_FRAME_BYTES, encode_frame
        payload = {"op":"post", "channel":"project", "body":"", "client_id":"boundary"}
        budget = MAX_FRAME_BYTES - len(encode_frame(payload))
        payload["body"] = "é" * (budget // 2) + "x" * (budget % 2)
        self.assertEqual(len(encode_frame(payload)), MAX_FRAME_BYTES)
        posted = self.owner.request(payload)["message"]
        self.assertTrue(posted["owner"])
        self.assertEqual(posted["body"], payload["body"])
        self.assertTrue(self.owner.request(payload)["message"]["duplicate"])
        read = self.reader.read_messages(channel="project", after=0, limit=1)
        self.assertEqual(read["messages"][0]["body"], payload["body"])

    def test_issue_read_retry_and_owner_revoke_over_socket(self):
        first = self.issue()
        retry = self.issue()
        self.assertTrue(retry["message"]["duplicate"])
        self.assertEqual(retry["message"]["id"], first["message"]["id"])
        read = self.reader.read_messages(channel="project", after=0, limit=100)
        self.assertTrue(read["messages"][0]["owner"])
        task = self.reader.request({"op": "task_get", "task_id": "relay-work"})["task"]
        self.assertEqual(task["owner_source_message_id"], first["message"]["id"])
        with self.assertRaisesRegex(WireError, "owner seat"):
            self.reader.request({"op": "task_cancel", "task_id": "relay-work"})
        self.assertEqual(self.owner.request({"op": "task_cancel", "task_id": "relay-work"})["task"]["state"], "cancelled")

    def test_legacy_cannot_post_owner_or_read_or_claim_its_attention(self):
        with self.assertRaisesRegex(WireError, "message_authority_version"):
            self.client("bino").request({"op": "post", "channel": "project", "body": "hello"})
        self.assertEqual(self.store.max_message_id(), 0)
        issued = self.issue()
        with self.assertRaisesRegex(WireError, "message_authority_version"):
            self.client("tech").read_messages(channel="project", after=0, limit=100)
        event = self.store.attention_for_message(issued["message"]["id"])[0]
        with self.assertRaisesRegex(WireError, "message_authority_version"):
            self.client("tech").request({"op": "attention_begin", "attention_id": event["attention_id"], "consumer": "legacy"})
        self.assertEqual(self.store.attention_for_message(issued["message"]["id"])[0]["state"], "pending")

    def test_client_cannot_spoof_header_and_peer_cannot_issue(self):
        with self.assertRaisesRegex(WireError, "unknown fields"):
            self.owner.request({"op": "post", "channel": "project", "body": "text", "owner": True})
        with self.assertRaisesRegex(WireError, "owner seat"):
            self.reader.request({"op": "task_issue", "channel": "project", "task_id": "forged", "body": "work", "title": "forged"})
        self.assertEqual(self.store.max_message_id(), 0)

    def test_cli_one_step_issue_and_service_direct_only(self):
        result = self.wire("--json", "task", "issue", "cli-work", "--seat", "bino", "--title", "CLI",
                           "--body", "Do it", "--assigned-to", "tech")
        self.assertEqual(result.returncode, 0, result.stderr)
        import json
        self.assertTrue(json.loads(result.stdout)["message"]["owner"])
        from aivengers_wire.clubhouse import ClubhouseService, build_identity_routes
        service = ClubhouseService(self.store, seat="bino", routes=build_identity_routes("bino", forward_seat="bino-gateway", forward_for="remote"))
        with self.assertRaisesRegex(WireError, "directly"):
            service.issue_task(route_key="remote", task_id="forged", channel="project", title="X", body="Y")
        result = service.issue_task(route_key="bino", task_id="gui-work", channel="project", title="GUI", body="Do it")
        self.assertTrue(result["message"]["owner"])

    def test_owner_watch_and_legacy_watch_keep_pending_attention(self):
        import json
        import socket
        from aivengers_wire.protocol import encode_frame
        token = (self.store.seat_dir / "tech.token").read_text().strip()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as legacy, socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as modern:
            for sock in (legacy, modern):
                sock.settimeout(3)
                sock.connect(str(self.store.socket_path))
            with legacy.makefile("rwb", buffering=0) as old, modern.makefile("rwb", buffering=0) as new:
                for stream, marker in ((old, {}), (new, {"message_authority_version": 2})):
                    stream.write(encode_frame({"op": "auth", "seat": "tech", "token": token}))
                    self.assertTrue(json.loads(stream.readline())["ok"])
                    stream.write(encode_frame({"op": "watch", "channels": ["unrelated"], "attention": True, **marker}))
                    self.assertEqual(json.loads(stream.readline())["event"], "subscribed")
                issued = self.issue()
                refusal = json.loads(old.readline())
                self.assertEqual((refusal["event"], refusal["reason"]), ("overflow", "owner_protocol_required"))
                received = json.loads(new.readline())
                self.assertEqual(received["event"], "attention")
                self.assertTrue(received["attention"]["message"]["owner"])
                self.assertEqual(received["attention"]["message"]["id"], issued["message"]["id"])
                self.assertEqual(self.store.attention_for_message(issued["message"]["id"])[0]["state"], "pending")

    def test_message_watch_delivers_canonical_owner_header(self):
        import json
        import socket
        from aivengers_wire.protocol import encode_frame
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(3)
            sock.connect(str(self.store.socket_path))
            with sock.makefile("rwb", buffering=0) as stream:
                stream.write(encode_frame({"op": "auth", "seat": "tech", "token": (self.store.seat_dir / "tech.token").read_text().strip()}))
                self.assertTrue(json.loads(stream.readline())["ok"])
                stream.write(encode_frame({"op": "watch", "channels": ["project"], "message_authority_version": 2}))
                self.assertEqual(json.loads(stream.readline())["event"], "subscribed")
                issued = self.issue()
                message = json.loads(stream.readline())["message"]
                self.assertTrue(message["owner"])
                self.assertEqual(message, {k:v for k,v in issued["message"].items() if k != "duplicate"})


class OwnerClaimTests(unittest.TestCase):
    setUp = OwnerStoreTests.setUp
    issue = OwnerStoreTests.issue
    def test_assignee_claim_and_completion_use_existing_ledger(self):
        self.issue()
        session = self.store.register_session(seat=self.tech, adapter="fixture")
        wake, _, _ = self.store.request_wake(requester=self.tech, target_seat="tech", task_ref="owner-work",
                                           target_session_id=session["session_id"])
        claim = self.store.claim_wake(seat=self.tech, wake_id=wake["wake_id"], session_id=session["session_id"])
        self.assertEqual(claim["wake"]["state"], "claimed")
        task = self.store.get_task("owner-work")
        self.assertEqual(task["state"], "claimed")
        self.assertEqual(task["owner_source_message_id"], self.store.max_message_id())
        done = self.store.complete_task(seat=self.tech, task_ref="owner-work", session_id=session["session_id"], outcome="completed")
        self.assertEqual(done["task"]["state"], "completed")

    def test_wrong_assignee_cannot_claim_even_with_misdirected_wake(self):
        from aivengers_wire.storage import Seat
        self.issue()
        session = self.store.register_session(seat=Seat("rookie", False), adapter="fixture")
        wake, _, _ = self.store.request_wake(requester=self.tech, target_seat="tech", task_ref="owner-work")
        with self.store.connect() as db:
            db.execute("UPDATE wire_wakes SET target_seat='rookie', target_session_id=? WHERE wake_id=?",
                       (session["session_id"], wake["wake_id"]))
        with self.assertRaisesRegex(WireError, "different seat"):
            self.store.claim_wake(seat=Seat("rookie", False), wake_id=wake["wake_id"], session_id=session["session_id"])
        self.assertEqual(self.store.get_task("owner-work")["state"], "open")


import os


@unittest.skipUnless(os.environ.get("DISPLAY"), "requires a private graphical display")
class OwnerGuiTests(RelayFixture):
    def test_composer_issues_task_without_copying_instruction(self):
        import time
        import tkinter as tk
        from tkinter import ttk
        from aivengers_wire.clubhouse import ClubhouseApp, ClubhouseService
        self.store.set_seat_role("bino", "owner")
        root = tk.Tk()
        app = ClubhouseApp(root, ClubhouseService(self.store, seat="bino"), refresh_ms=60000)
        try:
            app.body_text.insert("1.0", "Use the actual composer instruction")
            app.issue_button.invoke()
            dialog = next(child for child in root.winfo_children() if isinstance(child, tk.Toplevel))
            entries = {int(child.grid_info()["row"]):child for child in dialog.winfo_children() if isinstance(child, ttk.Entry)}
            task_id = entries[0].get()
            entries[1].insert(0, "Useful task")
            entries[2].insert(0, "tech")
            button = next(child for child in dialog.winfo_children() if isinstance(child, ttk.Button))
            button.invoke()
            deadline = time.monotonic() + 5
            while dialog.winfo_exists() and time.monotonic() < deadline:
                root.update()
                time.sleep(.01)
            self.assertFalse(dialog.winfo_exists())
            task = self.store.get_task(task_id)
            self.assertEqual(task["assigned_to"], "tech")
            source = self.store.read_messages(channel="general", after=0, limit=100)[0]
            self.assertTrue(source["owner"])
            self.assertIn("Use the actual composer instruction", source["body"])
            self.assertEqual(app.body_text.get("1.0", "end").strip(), "")
            self.assertIn("OWNER", app.history_text.get("1.0", "end"))
        finally:
            app.close()
