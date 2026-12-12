"""Actual standalone Qt widget; synthetic service and disposable state only."""
from copy import deepcopy
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
try:
    from PySide6.QtCore import Qt, QUrl, QTimer
    from PySide6.QtWidgets import QApplication, QMessageBox, QLineEdit
    from aivengers_wire.qt_console import WireConsoleWidget
except ModuleNotFoundError as exc:
    if os.environ.get("WIRE_REQUIRE_QT") == "1" or not (exc.name or "").startswith("PySide6"):
        raise
    WireConsoleWidget = None

from aivengers_wire.console_service import build_identity_routes
from aivengers_wire.errors import WireError
from aivengers_wire.storage import WireStore
from test_wire import RelayFixture


def row(message_id, body="hello", channel="general"):
    return dict(id=message_id, body=body, sender="demo", transport_actor="demo", channel=channel,
                authority="peer", owner=False, provenance="direct", created_at="today", reply_to=None)


class FakeService:
    seat = "demo"
    routes = build_identity_routes("demo", forward_seat="gateway", forward_for="remote")

    def __init__(self, directory):
        self.store = WireStore(Path(directory))
        self.rows = {"general": [], "project.a": []}
        self.calls = []
        self.posts = []
        self.error = None
        self.block = None
        self.worker_ids = []
        self.mutations = []

    def channels(self):
        self.worker_ids.append(threading.get_ident())
        return list(self.rows)

    def read_page(self, channel, *, after=0):
        self.calls.append((channel, after))
        if self.block:
            self.block.wait(3)
        remaining = [r for r in self.rows.get(channel, []) if r["id"] > after]
        return {"messages": remaining[:200], "has_more": len(remaining) > 200}

    def post(self, **fields):
        self.posts.append(deepcopy(fields))
        if self.block:
            self.block.wait(3)
        if self.error:
            raise self.error
        return row(9999, fields["body"], fields["channel"])

    def task(self, task_id):
        if self.block:
            self.block.wait(3)
        return dict(task_id=task_id, title="Task " + task_id, assigned_to="tech", state="open")

    def issue_task(self, **fields):
        self.mutations.append(("issue", fields.copy()))
        return {"task": self.task(fields["task_id"]), "message": row(9999, fields["body"], fields["channel"])}

    def wake(self, **fields):
        self.mutations.append(("wake", fields.copy()))
        return {"resolution": "queued_offline", "wake": {"wake_id": "synthetic", "state": "pending"}}

    def cancel_task(self, task_id, reason=""):
        self.mutations.append(("cancel", {"task_id": task_id, "reason": reason}))
        return dict(task_id=task_id, title="Cancelled", state="cancelled")


@unittest.skipIf(WireConsoleWidget is None, "optional Qt console extra not installed")
class QtConsoleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.application = QApplication.instance() or QApplication([])

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.service = FakeService(self.temp.name)
        self.view = WireConsoleWidget(self.service, refresh_ms=60_000)
        self.view.resize(1240, 800)
        self.view.show()
        self.until(lambda: len(self.service.calls) > 0 and not self.view.busy)

    def tearDown(self):
        if self.service.block:
            self.service.block.set()
        self.view.shutdown()
        self.view.hide()
        self.view.deleteLater()
        self.application.processEvents()
        self.temp.cleanup()

    def until(self, predicate, timeout=4):
        deadline = time.monotonic() + timeout
        while not predicate() and time.monotonic() < deadline:
            self.application.processEvents()
            time.sleep(0.005)
        self.assertTrue(predicate(), "Qt condition did not complete")

    def select(self, channel):
        for i in range(self.view.channels.count()):
            if self.view.channels.item(i).data(Qt.ItemDataRole.UserRole) == channel:
                self.view.channels.setCurrentRow(i)
                return
        self.fail("missing channel")

    def test_all_history_is_reachable_without_total_cap_and_text_is_inert(self):
        self.service.rows["general"] = [row(i, f"message {i}") for i in range(1, 2056)]
        self.service.rows["general"][0]["body"] = '<img src="file:///sensitive"> <a href="https://example.org">peer HTML</a>'
        self.view.refresh()
        self.until(lambda: self.view.cursors.get("general") == 2055 and not self.view.busy)
        self.assertEqual(len(self.view.messages["general"]), 2055)
        self.assertIn("message 2055", self.view.timeline.toPlainText())
        self.assertIn('<img src="file:///sensitive">', self.view.timeline.toPlainText())
        self.assertTrue(all(identity != threading.get_ident() for identity in self.service.worker_ids))

    def test_channel_drafts_replies_and_forwarding_control(self):
        self.view._append("general", [row(1)])
        self.view._reply_link(QUrl("reply:1"))
        self.view.composer.setPlainText("general draft")
        self.select("project.a")
        self.view.composer.setPlainText("project draft")
        self.select("general")
        self.assertEqual(self.view.composer.toPlainText(), "general draft")
        self.assertEqual(self.view.reply_to, 1)
        self.view.routes.setCurrentIndex(1)
        self.assertFalse(self.view.issue_button.isEnabled())
        self.view._reply_link(QUrl("https://example.org"))
        self.assertEqual(self.view.reply_to, 1)

    def test_scrolling_history_does_not_jump_on_refresh(self):
        self.view._append("general", [row(i, "line\n" * 12) for i in range(1, 100)])
        scrollbar = self.view.timeline.verticalScrollBar()
        scrollbar.setValue(scrollbar.maximum() // 3)
        position = scrollbar.value()
        self.view._append("general", [row(101, "new message")])
        self.assertEqual(scrollbar.value(), position)

    def test_ambiguous_retry_uses_identical_payload_and_preserves_edited_draft(self):
        self.view.composer.setPlainText("send once")
        self.service.error = WireError("synthetic lost response")
        self.view.send()
        self.until(lambda: not self.view.busy)
        pending = deepcopy(self.view.pending)
        self.assertIsNotNone(pending)
        self.view.composer.setPlainText("next draft")
        self.service.error = None
        self.view.retry_pending()
        self.until(lambda: not self.view.busy)
        self.assertEqual(self.service.posts[0], self.service.posts[1])
        self.assertEqual(self.service.posts[0], pending["fields"])
        self.assertIsNone(self.view.pending)
        self.assertEqual(self.view.composer.toPlainText(), "next draft")

    def test_explicit_refusal_unlocks_and_cannot_silently_discard_unknown(self):
        error = WireError("synthetic relay refusal")
        error.code = "operation_failed"
        self.service.error = error
        self.view.composer.setPlainText("draft")
        self.view.send()
        self.until(lambda: not self.view.busy)
        self.assertIsNone(self.view.pending)
        self.assertEqual(self.view.composer.toPlainText(), "draft")
        self.service.error = WireError("unknown")
        self.view.send()
        self.until(lambda: not self.view.busy)
        with patch.object(QMessageBox, "warning", return_value=QMessageBox.StandardButton.Cancel):
            self.view.discard_pending()
            self.assertIsNotNone(self.view.pending)
            self.assertFalse(self.view.close())
            self.assertFalse(self.view.closed.is_set())

    def test_switch_during_read_does_not_put_old_messages_in_new_channel(self):
        self.service.rows["general"] = [row(1, "general only")]
        self.service.rows["project.a"] = [row(2, "project only", "project.a")]
        self.service.block = threading.Event()
        self.view.refresh()
        self.until(lambda: len(self.service.calls) >= 2)
        self.select("project.a")
        self.service.block.set()
        self.until(lambda: self.view.cursors.get("project.a") == 2 and not self.view.busy)
        self.assertNotIn("general only", self.view.timeline.toPlainText())
        self.assertIn("project only", self.view.timeline.toPlainText())

    def test_hide_pauses_polling_and_shutdown_ignores_inflight_result(self):
        self.service.block = threading.Event()
        self.view.composer.setPlainText("pending draft")
        self.view.send()
        self.until(lambda: bool(self.service.posts))
        before = time.monotonic()
        self.view.shutdown()
        self.assertLess(time.monotonic() - before, 0.1)
        self.view.hide()
        self.assertFalse(self.view.timer.isActive())
        self.service.block.set()
        for _ in range(10):
            self.application.processEvents()
            time.sleep(0.005)
        self.assertEqual(self.view.composer.toPlainText(), "pending draft")
        self.assertEqual(self.view.messages.get("general", []), [])
        self.view.refresh()
        self.assertEqual(len(self.service.posts), 1)

    def test_standalone_import_has_no_lumina_or_tk_dependency(self):
        script = '''
import importlib.abc, sys
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, *args):
        if fullname.split('.')[0] in {'core', 'ui', 'lumina', 'tkinter'}:
            raise AssertionError('Unexpected dependency: ' + fullname)
sys.meta_path.insert(0, Block())
from PySide6.QtWidgets import QApplication
from aivengers_wire.qt_console import WireConsoleWidget
from aivengers_wire.console_service import ClubhouseService
from aivengers_wire.storage import WireStore
from pathlib import Path
app = QApplication([])
view = WireConsoleWidget(ClubhouseService(WireStore(Path('never-created'))))
view.shutdown()
assert not Path('never-created').exists()
'''
        env = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")}
        result = subprocess.run([sys.executable, "-c", script], cwd=self.temp.name, env=env,
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_real_modal_forms_reserve_submission_slot_from_refresh(self):
        for kind in ("issue", "wake", "cancel"):
            with self.subTest(kind=kind):
                self.view.task_ref.setText("task-a")
                self.view.composer.setPlainText("task instruction")
                self.service.block = threading.Event()
                observations = []

                def interact():
                    dialog = self.application.activeModalWidget()
                    self.view.refresh()  # The actual nested event loop is running.
                    observations.append((dialog is not None, self.view.busy))
                    if kind == "issue":
                        dialog.findChild(QLineEdit, "task_id").setText("task-a")
                        dialog.findChild(QLineEdit, "title").setText("Build")
                    elif kind == "wake":
                        dialog.findChild(QLineEdit, "target_seat").setText("tech")
                    else:
                        dialog.setTextValue("Owner revoked")
                    dialog.accept()

                QTimer.singleShot(0, interact)
                getattr(self.view, {"issue": "issue_task", "wake": "request_wake", "cancel": "cancel_task"}[kind])()
                self.service.block.set()
                self.until(lambda: not self.view.busy)
                self.assertEqual(observations, [(True, False)])
                self.assertEqual(self.service.mutations[-1][0], kind)
                self.assertIsNone(self.view.pending)

    def test_stale_lookup_issue_cancel_receipts_preserve_new_inspector_input(self):
        self.view._show_task(self.service.task("task-a"))
        self.service.block = threading.Event()
        self.view.inspect_task()
        self.view.task_ref.setText("task-b")
        self.assertIsNone(self.view.selected_task)
        self.service.block.set()
        self.until(lambda: not self.view.busy)
        self.assertEqual(self.view.task_ref.text(), "task-b")
        self.assertNotIn("Task task-a", self.view.task_details.toPlainText())
        captured = []

        def capture_form(_title, fields):
            captured.extend(fields)
            return None

        with patch.object(self.view, "_form", side_effect=capture_form):
            self.view.request_wake()
        self.assertEqual(next(value for key, _, value in captured if key == "target_seat"), "")

        for kind in ("issue", "cancel"):
            with self.subTest(kind=kind):
                self.view.task_ref.setText("task-a")
                entered, release = threading.Event(), threading.Event()

                def result(**fields):
                    entered.set()
                    release.wait(3)
                    task = dict(task_id="task-a", title="old task", state="cancelled")
                    return {"task": task, "message": row(9999)} if kind == "issue" else task

                name = "issue_task" if kind == "issue" else "cancel_task"
                fields = dict(route_key="demo", channel="general", body="hello", task_id="task-a") if kind == "issue" else {"task_id": "task-a"}
                with patch.object(self.service, name, side_effect=result):
                    self.view._mutate(kind, fields)
                    self.until(entered.is_set)
                    self.view.task_ref.setText("task-b")
                    release.set()
                    self.until(lambda: not self.view.busy)
                self.assertEqual(self.view.task_ref.text(), "task-b")
                self.assertIsNone(self.view.selected_task)


@unittest.skipIf(WireConsoleWidget is None, "optional Qt console extra not installed")
class QtRelayConsoleTests(RelayFixture):
    def test_standalone_launcher_configures_the_chosen_human_name(self):
        script = '''
import sys
from PySide6.QtCore import QTimer
from PySide6 import QtWidgets
class BriefApplication(QtWidgets.QApplication):
    def exec(self):
        window = next(w for w in self.topLevelWidgets() if hasattr(w, 'service'))
        expected = sys.argv[3]
        assert window.service.seat == expected, (window.service.seat, expected)
        message = window.service.post(route_key=expected, channel='launcher',
                                      body='owner input', reply_to=None)
        assert message['owner'] is True and message['sender'] == expected
        print('launcher posted as ' + message['sender'], flush=True)
        QTimer.singleShot(100, self.quit)
        return super().exec()
QtWidgets.QApplication = BriefApplication
from aivengers_wire.console import main
raise SystemExit(main(['--state-dir', sys.argv[1], '--seat', sys.argv[2]]))
'''
        for name, existing_peer in (("fresh-human", False), ("chosen-human", True)):
            with self.subTest(name=name):
                if existing_peer:
                    self.store.add_seat(name)
                owner = "human." + name if existing_peer else name
                result = subprocess.run([sys.executable, "-c", script, str(self.store.state_dir), name, owner],
                                        capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("launcher posted as " + owner, result.stdout)

    def test_actual_owner_gui_lost_response_retry_reply_task_and_wake(self):
        from aivengers_wire.console_service import ClubhouseService
        application = QApplication.instance() or QApplication([])
        self.store.set_seat_role("bino", "owner")
        service = ClubhouseService(self.store, seat="bino")
        view = WireConsoleWidget(service, refresh_ms=60_000)
        self.addCleanup(view.deleteLater)
        self.addCleanup(view.shutdown)
        view.show()

        def until(predicate):
            deadline = time.monotonic() + 4
            while not predicate() and time.monotonic() < deadline:
                application.processEvents()
                time.sleep(0.005)
            self.assertTrue(predicate())

        until(lambda: view.cursors.get("general") is not None or not view.busy)
        application.processEvents()
        until(lambda: not view.busy)
        original = service.post

        def accepted_without_receipt(**fields):
            original(**fields)
            raise WireError("synthetic response loss after actual relay commit")

        view.composer.setPlainText("One actual owner message")
        with patch.object(service, "post", side_effect=accepted_without_receipt):
            view.send()
            until(lambda: not view.busy)
        self.assertIsNotNone(view.pending)
        view.retry_pending()
        until(lambda: not view.busy)
        history = service.read_page("general")["messages"]
        self.assertEqual(len(history), 1)
        self.assertTrue(history[0]["owner"])
        view.set_reply(history[0]["id"])
        view.composer.setPlainText("Actual reply")
        view.send()
        until(lambda: not view.busy)
        self.assertEqual(service.read_page("general")["messages"][-1]["reply_to"], history[0]["id"])
        view.composer.setPlainText("Implement this task")
        with patch.object(view, "_form", return_value={"task_id": "gui-task", "title": "Build", "assigned_to": "tech"}):
            view.issue_task()
        until(lambda: not view.busy)
        self.assertEqual(service.task("gui-task")["assigned_to"], "tech")
        self.assertEqual(view.task_ref.text(), "gui-task")
        with patch.object(view, "_form", return_value={"task_ref": "gui-task", "target_seat": "tech"}):
            view.request_wake()
        until(lambda: not view.busy)
        self.assertIn("delivery is not execution", view.status.text())
        view.refresh()
        until(lambda: not view.busy)
        cursor = service._client("bino").request({"op": "cursor", "channel": "general"})
        self.assertEqual(cursor["last_message_id"], 0)
        view.shutdown()
        view.hide()
