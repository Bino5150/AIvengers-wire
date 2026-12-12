"""Wire-owned Qt console, reusable by optional hosts without a second server.

No QApplication, relay, seat, execution session or database is created here.
Hosts own QApplication and call shutdown() when permanently removing the widget.
"""
from __future__ import annotations

from html import escape
from contextlib import contextmanager
import json
import threading
from typing import Any, Callable
import uuid

from PySide6.QtCore import QObject, Qt, QTimer, Signal
from PySide6.QtGui import QCloseEvent, QKeyEvent
from PySide6.QtWidgets import (
    QComboBox, QDialog, QDialogButtonBox, QFormLayout, QHBoxLayout,
    QInputDialog, QLabel, QLineEdit, QListWidget, QListWidgetItem,
    QMessageBox, QPushButton, QSplitter, QTextBrowser, QTextEdit,
    QVBoxLayout, QWidget,
)

from .console_service import ClubhouseService

CONSOLE_API_VERSION = 1


class _Delivery(QObject):
    ready = Signal(object, object, object)


class Composer(QTextEdit):
    submitted = Signal()

    def keyPressEvent(self, event: QKeyEvent) -> None:
        if event.key() in (Qt.Key.Key_Return, Qt.Key.Key_Enter) and not (
            event.modifiers() & Qt.KeyboardModifier.ShiftModifier
        ):
            self.submitted.emit()
            event.accept()
        else:
            super().keyPressEvent(event)


class WireConsoleWidget(QWidget):
    """Socket-only human console; construction does not require a running relay.

    One daemon worker runs one RPC job at a time. Each history continuation is
    a new job, allowing input between pages. No model work runs in this widget.
    Hidden views pause polling; showing them catches up from local view cursors.
    """

    def __init__(self, service: ClubhouseService, parent: QWidget | None = None,
                 *, refresh_ms: int = 1500):
        super().__init__(parent)
        if refresh_ms <= 0:
            raise ValueError("refresh_ms must be positive")
        self.service = service
        self.current_channel = "general"
        self.messages: dict[str, list[dict[str, Any]]] = {}
        self.cursors: dict[str, int] = {}
        self.drafts: dict[str, tuple[str, int | None]] = {}
        self.reply_to: int | None = None
        self.pending: dict[str, Any] | None = None
        self.selected_task: dict[str, Any] | None = None
        self.task_revision = 0
        self.collecting_form = 0
        self.busy = False
        self.closed = threading.Event()
        self.delivery = _Delivery(self)
        self.delivery.ready.connect(self._delivered)
        self.timer = QTimer(self)
        self.timer.setInterval(refresh_ms)
        self.timer.timeout.connect(self.refresh)
        self._build_ui()

    def _build_ui(self) -> None:
        layout = QVBoxLayout(self)
        brand = QLabel("AIvengers Wire")
        brand.setObjectName("brand")
        layout.addWidget(brand)
        self.status = QLabel("Connecting when this view opens…")
        self.status.setWordWrap(True)
        self.status.setTextFormat(Qt.TextFormat.PlainText)
        layout.addWidget(self.status)
        split = QSplitter()
        layout.addWidget(split, 1)

        sidebar = QWidget()
        left = QVBoxLayout(sidebar)
        left.addWidget(QLabel("CHANNELS"))
        self.channels = QListWidget()
        self.channels.currentItemChanged.connect(self._channel_selected)
        left.addWidget(self.channels, 1)
        new_channel = QPushButton("+ New channel")
        new_channel.clicked.connect(self.new_channel)
        left.addWidget(new_channel)
        self.connection = QLabel(f"Seat: {self.service.seat}\n{self.service.store.socket_path}")
        self.connection.setTextFormat(Qt.TextFormat.PlainText)
        self.connection.setWordWrap(True)
        left.addWidget(self.connection)
        split.addWidget(sidebar)

        middle = QWidget()
        chat = QVBoxLayout(middle)
        self.heading = QLabel("#general")
        self.heading.setTextFormat(Qt.TextFormat.PlainText)
        chat.addWidget(self.heading)
        self.timeline = QTextBrowser()
        self.timeline.setOpenLinks(False)
        self.timeline.setOpenExternalLinks(False)
        self.timeline.anchorClicked.connect(self._reply_link)
        chat.addWidget(self.timeline, 1)
        self.reply_label = QLabel("")
        self.reply_label.setTextFormat(Qt.TextFormat.PlainText)
        reply_row = QHBoxLayout()
        reply_row.addWidget(self.reply_label, 1)
        clear_reply = QPushButton("Clear reply")
        clear_reply.clicked.connect(lambda: self.set_reply(None))
        reply_row.addWidget(clear_reply)
        chat.addLayout(reply_row)
        self.composer = Composer()
        self.composer.setAcceptRichText(False)
        self.composer.setPlaceholderText("Message this channel · Enter sends · Shift+Enter adds a line")
        # Keep room for a short multiline draft; give remaining height to history.
        self.composer.setFixedHeight(self.composer.fontMetrics().lineSpacing() * 3 + 12)
        self.composer.submitted.connect(self.send)
        chat.addWidget(self.composer)
        actions = QHBoxLayout()
        actions.addWidget(QLabel("Post as"))
        self.routes = QComboBox()
        for key, route in self.service.routes.items():
            self.routes.addItem(route.label, key)
        self.routes.currentIndexChanged.connect(self._buttons)
        actions.addWidget(self.routes, 1)
        self.send_button = QPushButton("Send")
        self.send_button.clicked.connect(self.send)
        actions.addWidget(self.send_button)
        self.issue_button = QPushButton("Issue task")
        self.issue_button.clicked.connect(self.issue_task)
        actions.addWidget(self.issue_button)
        chat.addLayout(actions)
        self.retry_button = QPushButton("Retry exact pending request")
        self.retry_button.clicked.connect(self.retry_pending)
        chat.addWidget(self.retry_button)
        self.pending_button = QPushButton("Pending request details…")
        self.pending_button.clicked.connect(self.pending_details)
        chat.addWidget(self.pending_button)
        self.discard_button = QPushButton("Dismiss pending request…")
        self.discard_button.clicked.connect(self.discard_pending)
        chat.addWidget(self.discard_button)
        split.addWidget(middle)

        inspector = QWidget()
        right = QVBoxLayout(inspector)
        right.addWidget(QLabel("TASKS & WAKE"))
        self.task_ref = QLineEdit()
        self.task_ref.textChanged.connect(self._task_input_changed)
        self.task_ref.setPlaceholderText("Task ID")
        right.addWidget(self.task_ref)
        self.inspect_button = QPushButton("Look up task")
        self.inspect_button.clicked.connect(self.inspect_task)
        right.addWidget(self.inspect_button)
        self.task_details = QTextBrowser()
        self.task_details.setOpenExternalLinks(False)
        self.task_details.setOpenLinks(False)
        right.addWidget(self.task_details, 1)
        self.wake_button = QPushButton("Request Wake…")
        self.wake_button.clicked.connect(self.request_wake)
        right.addWidget(self.wake_button)
        self.cancel_button = QPushButton("Revoke task…")
        self.cancel_button.clicked.connect(self.cancel_task)
        right.addWidget(self.cancel_button)
        note = QLabel("@mentions, replies and DMs notify. Wake requests runtime attention for an existing task. Delivery is not execution.")
        note.setWordWrap(True)
        right.addWidget(note)
        split.addWidget(inspector)
        split.setSizes([200, 750, 290])
        self.setStyleSheet("""
            QWidget { background: #161922; color: #e4e8f0; font-size: 14px; }
            QLabel#brand { font-size: 23px; font-weight: bold; padding: 9px; }
            QListWidget, QTextBrowser, QTextEdit, QLineEdit, QComboBox {
                background: #202532; border: 1px solid #343c50;
                border-radius: 6px; padding: 8px; selection-background-color: #445c91; }
            QPushButton { background: #303c56; border: 1px solid #465571;
                border-radius: 5px; padding: 8px; }
            QPushButton:hover { background: #405374; }
            QPushButton:disabled { color: #818895; background: #242936; }
            QSplitter::handle { background: #282f3e; width: 3px; }
        """)
        self._add_channel("general")
        self.channels.setCurrentRow(0)
        self._buttons()

    def _buttons(self, *_args: Any) -> None:
        available = not self.busy and not self.closed.is_set() and not self.collecting_form
        can_mutate = available and self.pending is None
        route = self.service.routes.get(self.routes.currentData())
        self.send_button.setEnabled(can_mutate)
        self.issue_button.setEnabled(can_mutate and route is not None and route.forwarded_for is None)
        self.inspect_button.setEnabled(available)
        self.wake_button.setEnabled(can_mutate)
        self.cancel_button.setEnabled(can_mutate)
        self.retry_button.setVisible(self.pending is not None)
        self.retry_button.setEnabled(available)
        self.pending_button.setVisible(self.pending is not None)
        self.discard_button.setVisible(self.pending is not None)
        self.discard_button.setEnabled(available)

    def _job(self, work: Callable[[], Any], done: Callable[[Any], None],
             failed: Callable[[Exception], None] | None = None) -> bool:
        if self.busy or self.closed.is_set():
            return False
        self.busy = True
        self._buttons()

        def run() -> None:
            if self.closed.is_set():
                return
            try:
                value, error = work(), None
            except Exception as exc:
                value, error = None, exc
            if not self.closed.is_set():
                try:
                    self.delivery.ready.emit((done, failed), value, error)
                except RuntimeError:  # Host destroyed the QObject during an RPC.
                    pass

        threading.Thread(target=run, name="wire-console-rpc", daemon=True).start()
        return True

    def _delivered(self, callbacks: tuple, value: Any, error: Exception | None) -> None:
        if self.closed.is_set():
            return
        self.busy = False
        done, failed = callbacks
        if error is None:
            done(value)
        elif failed is not None:
            failed(error)
        else:
            self.status.setText(str(error))
        self._buttons()

    def _add_channel(self, channel: str) -> None:
        if any(self.channels.item(i).data(Qt.ItemDataRole.UserRole) == channel
               for i in range(self.channels.count())):
            return
        item = QListWidgetItem("#" + channel)
        item.setData(Qt.ItemDataRole.UserRole, channel)
        self.channels.addItem(item)

    def _channel_selected(self, item: QListWidgetItem | None, _old: Any) -> None:
        if item is None:
            return
        self.drafts[self.current_channel] = (self.composer.toPlainText(), self.reply_to)
        self.current_channel = item.data(Qt.ItemDataRole.UserRole)
        body, reply = self.drafts.get(self.current_channel, ("", None))
        self.composer.setPlainText(body)
        self.set_reply(reply)
        self.heading.setText("#" + self.current_channel)
        self._render()
        self.refresh()

    def new_channel(self) -> None:
        with self._collect_form():
            channel, ok = QInputDialog.getText(self, "New channel", "Channel name (created on the first post):")
        if ok and channel.strip().lstrip("#"):
            channel = channel.strip().lstrip("#")
            self._add_channel(channel)
            for i in range(self.channels.count()):
                if self.channels.item(i).data(Qt.ItemDataRole.UserRole) == channel:
                    self.channels.setCurrentRow(i)
            self.status.setText(f"Draft channel #{channel}; it appears for everyone after its first post.")

    def set_reply(self, message_id: int | None) -> None:
        self.reply_to = message_id
        self.reply_label.setText(f"Replying to #{message_id}" if message_id is not None else "")

    def _reply_link(self, url: Any) -> None:
        if url.scheme() == "reply" and url.path().isdigit():
            message_id = int(url.path())
            if any(row["id"] == message_id for row in self.messages.get(self.current_channel, [])):
                self.set_reply(message_id)
                self.composer.setFocus()

    def _append(self, channel: str, rows: list[dict[str, Any]]) -> None:
        cached = self.messages.setdefault(channel, [])
        known = {row["id"] for row in cached}
        added = [row for row in rows if row["id"] not in known]
        if added:
            cached.extend(added)
            cached.sort(key=lambda row: row["id"])
            if channel == self.current_channel:
                self._render()

    def _render(self) -> None:
        scrollbar = self.timeline.verticalScrollBar()
        position = scrollbar.value()
        bottom = position >= scrollbar.maximum() - 5
        blocks = []
        for row in self.messages.get(self.current_channel, []):
            author = escape(str(row.get("sender", row.get("logical_sender", "?"))))
            stamp = escape(str(row.get("created_at", "")))
            provenance = escape(str(row.get("provenance", "?")))
            actor = escape(str(row.get("transport_actor", "?")))
            authority = escape(str(row.get("authority", "?")))
            owner = "true" if row.get("owner") is True else "false"
            reply = f' · reply to #{row["reply_to"]}' if row.get("reply_to") is not None else ""
            body = escape(str(row["body"])).replace("\n", "<br>")
            blocks.append(f'<p><b>{author}</b> · #{row["id"]} · {stamp}{reply}<br>'
                          f'<span style="color:#a6b4cd">{provenance} · via {actor} · '
                          f'{authority} · owner={owner}</span><br>{body}<br>'
                          f'<a href="reply:{row["id"]}" style="color:#9bbcff">Reply</a></p>')
        self.timeline.setHtml("".join(blocks))
        scrollbar.setValue(scrollbar.maximum() if bottom else position)

    def refresh(self) -> None:
        if not self.isVisible() or self.busy or self.closed.is_set() or self.collecting_form:
            return
        channel = self.current_channel
        after = self.cursors.get(channel, 0)

        def work() -> Any:
            channels = self.service.channels()
            if self.closed.is_set():
                return None
            page = self.service.read_page(channel, after=after)
            return channels, page

        def done(result: Any) -> None:
            if result is None:
                return
            channels, page = result
            for name in channels:
                self._add_channel(name)
            self._append(channel, page["messages"])
            if page["messages"]:
                self.cursors[channel] = page["messages"][-1]["id"]
            if channel == self.current_channel:
                self.status.setText(f"Connected as {self.service.seat} · #{channel} · " +
                                    ("syncing history…" if page["has_more"] else "up to date"))
            # A page is a scheduling unit, not a history cap. A changed view
            # also gets its first page without waiting for the next timer tick.
            if self.isVisible() and (page["has_more"] or channel != self.current_channel):
                QTimer.singleShot(0, self.refresh)

        self._job(work, done)

    def send(self) -> None:
        if self.busy or self.pending is not None or not self.composer.toPlainText().strip():
            return
        self._mutate("post", dict(route_key=self.routes.currentData(), channel=self.current_channel,
                                 body=self.composer.toPlainText(), reply_to=self.reply_to,
                                 client_id="console:" + uuid.uuid4().hex))

    def _mutate(self, kind: str, fields: dict[str, Any]) -> None:
        if self.busy or self.pending is not None or self.closed.is_set():
            return
        self.pending = {"kind": kind, "fields": fields, "inspector_revision": self.task_revision}
        self.retry_pending()

    def retry_pending(self) -> None:
        if self.pending is None or self.busy or self.closed.is_set():
            return
        intent = self.pending
        kind, fields = intent["kind"], intent["fields"]

        def work() -> Any:
            if kind == "post":
                return self.service.post(**fields)
            if kind == "issue":
                return self.service.issue_task(**fields)
            if kind == "wake":
                return self.service.wake(**fields)
            if kind == "cancel":
                return self.service.cancel_task(**fields)
            raise ValueError("unknown console mutation")

        def done(result: dict[str, Any]) -> None:
            self.pending = None
            if kind in ("post", "issue"):
                message = result if kind == "post" else result["message"]
                self._append(fields["channel"], [message])
                sent_draft = (fields["body"], fields.get("reply_to"))
                if fields["channel"] == self.current_channel:
                    if (self.composer.toPlainText(), self.reply_to) == sent_draft:
                        self.composer.clear()
                        self.set_reply(None)
                elif self.drafts.get(fields["channel"]) == sent_draft:
                    self.drafts[fields["channel"]] = ("", None)
                if kind == "issue":
                    self._show_task(result["task"], expected_revision=intent["inspector_revision"])
                self.status.setText(f"{'Issued task' if kind == 'issue' else 'Posted'} · message #{message['id']}")
            elif kind == "wake":
                self.status.setText(f"Wake: {result.get('resolution', 'receipt received')} · delivery is not execution")
                wake = result.get("wake", {})
                lines = ["Wake receipt", f"Resolution: {result.get('resolution', '?')}"]
                for key, label in (("wake_id", "Wake ID"), ("task_ref", "Task"),
                                   ("target_seat", "Target"), ("target_session_id", "Session"),
                                   ("state", "Relay state")):
                    if wake.get(key) is not None:
                        lines.append(f"{label}: {wake[key]}")
                if result.get("candidates"):
                    lines.append("Candidate sessions:\n" + json.dumps(result["candidates"], indent=2))
                lines.append("\nDelivery is not proof of execution.")
                if self.task_revision == intent["inspector_revision"]:
                    self.task_details.setPlainText("\n".join(lines))
            else:
                self._show_task(result, expected_revision=intent["inspector_revision"])
                self.status.setText(f"Task {fields['task_id']} revoked")

        def failed(exc: Exception) -> None:
            if getattr(exc, "code", None) in {"invalid_request", "operation_failed"}:
                self.pending = None  # An explicit relay refusal, no ambiguous transport result.
                self.status.setText(str(exc))
            else:
                self.status.setText("Result unknown: " + str(exc) +
                                    " · Retry sends the exact same request; see Pending request details.")

        self._job(work, done, failed)

    def issue_task(self) -> None:
        if self.busy or self.pending is not None or self.reply_to is not None:
            self.status.setText("Finish the pending request or clear the reply before issuing a task.")
            return
        route = self.service.routes.get(self.routes.currentData())
        if route is None or route.forwarded_for is not None:
            return
        if not self.composer.toPlainText().strip():
            self.status.setText("Write the task instruction in the composer first.")
            return
        fields = self._form("Issue owner task", [
            ("task_id", "Task ID", "task-" + uuid.uuid4().hex),
            ("title", "Title", ""), ("assigned_to", "Assign to seat (optional)", ""),
            ("reviewer", "Reviewer (optional)", ""), ("scope", "Scope JSON object (optional)", ""),
        ])
        if fields is None:
            return
        if not fields.get("task_id") or not fields.get("title"):
            self.status.setText("Task ID and title are required; the instruction draft is preserved.")
            return
        if fields.get("scope"):
            try:
                fields["scope"] = json.loads(fields["scope"])
                if not isinstance(fields["scope"], dict):
                    raise ValueError("Scope must be a JSON object")
            except ValueError as exc:
                self.status.setText(str(exc))
                return
        fields.update(route_key=self.routes.currentData(), channel=self.current_channel,
                      body=self.composer.toPlainText())
        self._mutate("issue", fields)

    def discard_pending(self) -> None:
        if self.pending is None or self.busy:
            return
        choice = QMessageBox.warning(
            self, "Dismiss unresolved request?",
            "The relay may already have accepted it. Check history/task state before submitting "
            "the work again. Dismissing loses the exact retry identity. "
            "Copy Pending request details first if needed.",
            QMessageBox.StandardButton.Discard | QMessageBox.StandardButton.Cancel,
            QMessageBox.StandardButton.Cancel,
        )
        if choice == QMessageBox.StandardButton.Discard:
            self.pending = None
            self.status.setText("Pending request dismissed; its relay outcome has not been established.")
            self._buttons()

    def pending_details(self) -> None:
        dialog = QDialog(self)
        dialog.setWindowTitle("Pending Wire request · select and copy to save")
        layout = QVBoxLayout(dialog)
        text = QTextEdit()
        text.setReadOnly(True)
        text.setPlainText(json.dumps(self.pending, ensure_ascii=False, indent=2))
        layout.addWidget(text)
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Close)
        buttons.rejected.connect(dialog.reject)
        layout.addWidget(buttons)
        dialog.resize(640, 450)
        dialog.exec()

    def _form(self, title: str, fields: list[tuple[str, str, str]]) -> dict[str, Any] | None:
        dialog = QDialog(self)
        dialog.setWindowTitle(title)
        layout = QFormLayout(dialog)
        entries = {}
        for key, label, value in fields:
            entry = QLineEdit(value)
            entry.setObjectName(key)
            entries[key] = entry
            layout.addRow(label, entry)
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(dialog.accept)
        buttons.rejected.connect(dialog.reject)
        layout.addRow(buttons)
        with self._collect_form():
            accepted = dialog.exec() == QDialog.DialogCode.Accepted
        if not accepted:
            return None
        return {key: entry.text().strip() for key, entry in entries.items() if entry.text().strip()}

    @contextmanager
    def _collect_form(self):
        # Modal dialogs run a nested Qt event loop. Timer refresh must not take
        # the RPC slot between opening the form and submitting its intent.
        self.collecting_form += 1
        self._buttons()
        try:
            yield
        finally:
            self.collecting_form -= 1
            self._buttons()

    def _task_input_changed(self, _text: str) -> None:
        self.task_revision += 1
        self.selected_task = None
        self.task_details.clear()

    def _show_task(self, task: dict[str, Any] | None, *, expected_revision: int | None = None) -> None:
        if expected_revision is not None and expected_revision != self.task_revision:
            return
        if task is None:
            self.selected_task = None
            self.task_details.setPlainText("Task not found")
            return
        self.task_ref.setText(task["task_id"])
        self.selected_task = task
        lines = [str(task.get("title", "Task")), "", f"Task: {task['task_id']}",
                 f"Status: {task.get('state', '?')}",
                 f"Assigned to: {task.get('assigned_to') or 'Unassigned'}",
                 f"Reviewer: {task.get('reviewer') or 'None'}"]
        if task.get("owner_source_message_id") is not None:
            lines.append(f"Owner instruction: #{task['owner_source_message_id']}")
        if task.get("scope") is not None:
            lines.append("\nScope:\n" + json.dumps(task["scope"], indent=2, ensure_ascii=False))
        if task.get("outcome_note"):
            lines.append("\nOutcome note:\n" + str(task["outcome_note"]))
        self.task_details.setPlainText("\n".join(lines))

    def inspect_task(self) -> None:
        task_id = self.task_ref.text().strip()
        revision = self.task_revision
        if task_id:
            self._job(lambda: self.service.task(task_id),
                      lambda task: self._show_task(task, expected_revision=revision))

    def request_wake(self) -> None:
        if self.busy or self.pending is not None:
            return
        task_id = self.task_ref.text().strip()
        selected = self.selected_task or {}
        assignee = selected.get("assigned_to") if selected.get("task_id") == task_id else ""
        fields = self._form("Wake for an existing task", [
            ("task_ref", "Task ID", task_id),
            ("target_seat", "Target seat", str(assignee or "")),
            ("target_session_id", "Session ID (optional)", ""),
            ("note", "Note (optional; grants no authority)", ""),
        ])
        if fields is not None:
            if not fields.get("task_ref") or not fields.get("target_seat"):
                self.status.setText("Wake needs an existing task ID and a target seat.")
                return
            fields["idempotency_key"] = "console:" + uuid.uuid4().hex
            self._mutate("wake", fields)

    def cancel_task(self) -> None:
        task_id = self.task_ref.text().strip()
        if not task_id or self.busy or self.pending is not None:
            return
        with self._collect_form():
            reason, ok = QInputDialog.getText(self, "Revoke task", f"Reason for revoking {task_id}:")
        if ok:
            self._mutate("cancel", {"task_id": task_id, "reason": reason})

    def showEvent(self, event: Any) -> None:
        super().showEvent(event)
        if not self.closed.is_set():
            self.timer.start()
            QTimer.singleShot(0, self.refresh)

    def hideEvent(self, event: Any) -> None:
        self.timer.stop()
        super().hideEvent(event)

    def shutdown(self) -> None:
        """Stop scheduling work without blocking on an in-flight socket call."""
        self.closed.set()
        self.timer.stop()
        self._buttons()

    def closeEvent(self, event: QCloseEvent) -> None:
        if self.pending is not None:
            choice = QMessageBox.warning(
                self, "Request still unresolved",
                "The relay may have accepted this request. Retry it before closing, or save "
                "Pending request details and check the relay before posting again. "
                "Closing loses the retry state.",
                QMessageBox.StandardButton.Close | QMessageBox.StandardButton.Cancel,
                QMessageBox.StandardButton.Cancel,
            )
            if choice != QMessageBox.StandardButton.Close:
                event.ignore()
                return
        self.shutdown()
        event.accept()
