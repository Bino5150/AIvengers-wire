"""The human console shares the actual socket protocol, without either toolkit."""
from pathlib import Path
import os
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from aivengers_wire.console_service import ClubhouseService, build_identity_routes
from aivengers_wire.errors import WireError, WireResponseTooLargeError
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


class ConsoleRelayTests(RelayFixture):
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
