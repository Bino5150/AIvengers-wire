"""The human console shares the actual socket protocol, without either toolkit."""
from pathlib import Path
import os
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from contextlib import closing
import sqlite3
from concurrent.futures import ThreadPoolExecutor

from aivengers_wire.console_service import ClubhouseService, build_identity_routes
from aivengers_wire.errors import WireError, WireResponseTooLargeError
from aivengers_wire.storage import WireStore
from test_wire import RelayFixture


class ConsoleServiceTests(unittest.TestCase):
    def test_toolkit_independent_import_and_help(self):
        script = '''
import importlib.abc, sys
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, *args):
        if fullname.split('.')[0] in {'core', 'ui', 'lumina', 'tkinter', 'PySide6'}:
            raise AssertionError('Unexpected dependency: ' + fullname)
sys.meta_path.insert(0, Block())
from aivengers_wire.console_service import ClubhouseService
from aivengers_wire.console import main
main(['--help'])
'''
        with tempfile.TemporaryDirectory() as directory:
            env = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")}
            result = subprocess.run([sys.executable, "-c", script], cwd=directory, env=env,
                                    capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Standalone AIvengers Wire", result.stdout)

    def test_adaptive_read_keeps_cursor_and_only_retries_frame_overflow(self):
        service = ClubhouseService(Mock())
        client = Mock()
        attempts = []

        def read(payload):
            attempts.append(payload.copy())
            if payload["limit"] > 1:
                raise WireResponseTooLargeError("synthetic")
            return {"messages": [{"id": 90}], "has_more": True}

        client.request.side_effect = read
        with patch.object(service, "_client", return_value=client):
            self.assertTrue(service.read_page("project.a", after=89)["has_more"])
            self.assertEqual([p["limit"] for p in attempts], [200, 100, 50, 25, 12, 6, 3, 1])
            self.assertEqual({p["after"] for p in attempts}, {89})
            client.request.side_effect = WireError("authentication failed")
            client.request.reset_mock()
            with self.assertRaisesRegex(WireError, "authentication"):
                service.read_page("project.a")
            client.request.assert_called_once()

    def test_nonadvancing_continuation_is_an_error(self):
        service = ClubhouseService(Mock())
        client = Mock()
        client.request.return_value = {"messages": [], "has_more": True}
        with patch.object(service, "_client", return_value=client):
            with self.assertRaisesRegex(WireError, "no progress"):
                service.read_page("general")


class HumanSetupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="whs-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.store = WireStore(self.root / "state")
        self.store.initialize()

    def test_invalid_missing_and_old_state_do_not_initialize_or_migrate(self):
        from aivengers_wire.console_service import configure_human_seat
        missing = WireStore(self.root / "missing")
        for name in ("", "../tech", "not a seat"):
            with self.subTest(name=name), self.assertRaises(WireError):
                configure_human_seat(self.store, name)
        self.assertFalse((self.root / "tech.token").exists())
        with self.assertRaises(WireError):
            configure_human_seat(missing, "chosen-name")
        self.assertFalse(missing.state_dir.exists())
        with closing(sqlite3.connect(self.store.db_path)) as db:
            db.execute("UPDATE metadata SET value='1' WHERE key='schema_version'")
            db.commit()
        before = self.store.db_path.read_bytes()
        with self.assertRaises(WireError):
            configure_human_seat(self.store, "chosen-name")
        self.assertEqual(self.store.db_path.read_bytes(), before)
        self.assertFalse((self.store.seat_dir / "chosen-name.token").exists())

    def test_missing_seat_directory_does_not_rebuild_state(self):
        from aivengers_wire.console_service import configure_human_seat
        self.store.seat_dir.rmdir()
        with self.assertRaisesRegex(WireError, "seat directory"):
            configure_human_seat(self.store, "chosen-name")
        self.assertFalse(self.store.seat_dir.exists())

    def test_insert_failure_leaves_no_new_credential_or_seat(self):
        from aivengers_wire.console_service import configure_human_seat
        with self.store.connect() as db:
            db.execute("CREATE TRIGGER reject_seat BEFORE INSERT ON seats BEGIN SELECT RAISE(ABORT, 'synthetic refusal'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            configure_human_seat(self.store, "chosen-name")
        self.assertFalse((self.store.seat_dir / "chosen-name.token").exists())
        with self.store.connect() as db:
            self.assertIsNone(db.execute("SELECT name FROM seats WHERE name='chosen-name'").fetchone())

    def test_bad_existing_credential_and_disabled_seat_are_not_promoted(self):
        from aivengers_wire.console_service import configure_human_seat
        self.store.add_seat("chosen-name", role="owner")
        path = self.store.seat_dir / "chosen-name.token"
        token = path.read_bytes()
        path.write_bytes(b"wrong-existing-credential\n")
        with self.assertRaises(WireError):
            configure_human_seat(self.store, "chosen-name")
        self.assertEqual(path.read_bytes(), b"wrong-existing-credential\n")
        with self.store.connect() as db:
            self.assertEqual(db.execute("SELECT role FROM seats WHERE name='chosen-name'").fetchone()[0], "owner")
            db.execute("UPDATE seats SET enabled=0 WHERE name='chosen-name'")
        path.write_bytes(token)
        with self.assertRaises(WireError):
            configure_human_seat(self.store, "chosen-name")
        with self.store.connect() as db:
            self.assertEqual(tuple(db.execute("SELECT role,enabled FROM seats WHERE name='chosen-name'").fetchone()), ("owner", 0))

    def test_missing_or_orphaned_credentials_are_not_replaced(self):
        from aivengers_wire.console_service import configure_human_seat
        self.store.add_seat("existing", role="owner")
        token = self.store.seat_dir / "existing.token"
        token.unlink()
        with self.assertRaises(WireError):
            configure_human_seat(self.store, "existing")
        self.assertFalse(token.exists())
        orphan = self.store.seat_dir / "orphan.token"
        orphan.write_text("preserve me\n")
        with self.assertRaises(WireError):
            configure_human_seat(self.store, "orphan")
        self.assertEqual(orphan.read_text(), "preserve me\n")

    def test_two_consoles_share_one_new_owner_credential(self):
        from aivengers_wire.console_service import configure_human_seat
        with ThreadPoolExecutor(max_workers=2) as pool:
            names = list(pool.map(lambda _: configure_human_seat(self.store, "chosen-name"), range(2)))
        self.assertEqual(names, ["chosen-name", "chosen-name"])
        token = (self.store.seat_dir / "chosen-name.token").read_text().strip()
        self.assertEqual(self.store.authenticate("chosen-name", token).role, "owner")

    def test_peer_name_and_peer_counterpart_get_separate_owner_credential(self):
        from aivengers_wire.console_service import configure_human_seat
        self.store.add_seat("tech", can_forward=True)
        self.store.add_seat("human.tech")
        originals = {p.name: p.read_bytes() for p in self.store.seat_dir.iterdir()}
        owner = configure_human_seat(self.store, "tech")
        self.assertNotIn(owner, ("tech", "human.tech"))
        self.assertEqual(configure_human_seat(self.store, "tech"), owner)
        self.assertEqual(self.store.authenticate(owner, (self.store.seat_dir / (owner + ".token")).read_text().strip()).role, "owner")
        for name, data in originals.items():
            self.assertEqual((self.store.seat_dir / name).read_bytes(), data)
        with self.store.connect() as db:
            self.assertEqual([row[0] for row in db.execute("SELECT role FROM seats WHERE name IN ('tech','human.tech')")], ["peer", "peer"])

    def test_long_peer_names_resolve_to_addressable_stable_owner_accounts(self):
        from aivengers_wire.console_service import configure_human_seat
        from aivengers_wire.protocol import validate_name
        for length in (59, 64):
            with self.subTest(length=length):
                peer = "p" * length
                self.store.add_seat(peer)
                owner = configure_human_seat(self.store, peer)
                validate_name(owner, field="owner account")
                self.assertLessEqual(len(owner), 64)
                self.assertEqual(configure_human_seat(self.store, peer), owner)
                token = (self.store.seat_dir / (owner + ".token")).read_text().strip()
                self.assertEqual(self.store.authenticate(owner, token).role, "owner")
                peer_token = (self.store.seat_dir / (peer + ".token")).read_text().strip()
                self.assertEqual(self.store.authenticate(peer, peer_token).role, "peer")


class ConsoleRelayTests(RelayFixture):
    def test_human_names_configure_owner_without_changing_agents_or_tokens(self):
        from aivengers_wire.console_service import configure_human_seat
        self.store.set_seat_role("bino", "owner")
        self.store.add_seat("alex")
        for name in ("bino", "alex", "my-human-seat"):
            with self.subTest(name=name):
                token = self.store.seat_dir / f"{name}.token"
                previous = token.read_bytes() if token.exists() else None
                owner = configure_human_seat(self.store, name)
                owner_token = self.store.seat_dir / f"{owner}.token"
                credential = owner_token.read_bytes()
                self.assertEqual(configure_human_seat(self.store, owner), owner)
                self.assertEqual(owner_token.read_bytes(), credential)
                if previous is not None:
                    self.assertEqual(previous, token.read_bytes())
                service = ClubhouseService(self.store, seat=owner)
                message = service.post(route_key=owner, channel="human-names", body="owner input", reply_to=None)
                self.assertEqual((message["sender"], message["authority"], message["owner"]), (owner, "owner", True))
                if name == "alex":
                    self.assertEqual(owner, "human.alex")
        with self.store.connect() as db:
            self.assertEqual(db.execute("SELECT role FROM seats WHERE name='tech'").fetchone()[0], "peer")

    def test_same_human_and_forwarded_name_keep_distinct_authority_routes(self):
        from aivengers_wire.console_service import configure_human_seat
        configure_human_seat(self.store, "remote")
        routes = build_identity_routes("remote", forward_seat="bino-gateway", forward_for="remote")
        self.assertEqual(len(routes), 2)
        service = ClubhouseService(self.store, seat="remote", routes=routes)
        direct = service.post(route_key="remote", channel="same-name", body="human", reply_to=None)
        forwarded = service.post(route_key="remote:forwarded", channel="same-name", body="carried", reply_to=None)
        self.assertTrue(direct["owner"])
        self.assertEqual((forwarded["sender"], forwarded["transport_actor"], forwarded["authority"], forwarded["owner"]),
                         ("remote", "bino-gateway", "peer", False))

    def test_posts_task_and_wake_are_canonical_and_retryable(self):
        self.store.set_seat_role("bino", "owner")
        service = ClubhouseService(self.store, seat="bino", routes=build_identity_routes(
            "bino", forward_seat="bino-gateway", forward_for="remote"))
        fields = dict(route_key="bino", channel="project.synth", body="Owner instruction",
                      reply_to=None, client_id="fixed-console-intent")
        first = service.post(**fields)
        second = service.post(**fields)
        self.assertTrue(first["owner"])
        self.assertEqual(first["id"], second["id"])
        self.assertTrue(second["duplicate"])
        forwarded = service.post(route_key="remote", channel="project.synth", body="Peer text",
                                 reply_to=first["id"], client_id="forward")
        self.assertEqual((forwarded["authority"], forwarded["owner"]), ("peer", False))
        self.assertIn("project.synth", service.channels())
        issued = service.issue_task(route_key="bino", task_id="console-task", channel="project.synth",
                                    title="Build", body="Do the work", assigned_to="tech")
        retry = service.issue_task(route_key="bino", task_id="console-task", channel="project.synth",
                                   title="Build", body="Do the work", assigned_to="tech")
        self.assertEqual(issued["message"]["id"], retry["message"]["id"])
        self.assertEqual(service.task("console-task")["owner_source_message_id"], issued["message"]["id"])
        wake = dict(target_seat="tech", task_ref="console-task", idempotency_key="console-wake")
        receipt = service.wake(**wake)
        repeated = service.wake(**wake)
        self.assertEqual(receipt["wake"]["wake_id"], repeated["wake"]["wake_id"])
        self.assertEqual(repeated["resolution"], "duplicate")
        self.assertEqual(service.cancel_task("console-task")["state"], "cancelled")

    def test_peer_and_forward_routes_cannot_issue_owner_work(self):
        service = ClubhouseService(self.store, seat="tech")
        with self.assertRaises(WireError):
            service.issue_task(route_key="tech", task_id="peer-task", channel="general", title="No", body="No")
        routes = build_identity_routes("bino", forward_seat="bino-gateway", forward_for="remote")
        service = ClubhouseService(self.store, seat="bino", routes=routes)
        with self.assertRaisesRegex(WireError, "directly"):
            service.issue_task(route_key="remote", task_id="peer-task", channel="general", title="No", body="No")
