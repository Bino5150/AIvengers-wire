"""Tkinter Clubhouse GUI using only the public Wire socket protocol."""

from __future__ import annotations

import argparse
import math
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import tkinter as tk
from tkinter import messagebox, ttk

from .cli import default_state_dir
from .client import WireClient
from .errors import WireError, WireResponseTooLargeError
from .storage import WireStore

DEFAULT_CHANNELS = ("general",)


@dataclass(frozen=True)
class IdentityRoute:
    key: str
    label: str
    seat: str
    forwarded_for: str | None = None


def build_identity_routes(
    seat: str,
    *,
    forward_seat: str | None = None,
    forward_for: str | None = None,
) -> dict[str, IdentityRoute]:
    """Build GUI identity routes from explicit configuration.

    The AIvengers cave configuration is an example, not a protocol requirement
    (see README). Generic example:
    build_identity_routes("human", forward_seat="gateway", forward_for="remote").
    """
    routes = {seat: IdentityRoute(key=seat, label=seat, seat=seat)}
    if (forward_seat is None) != (forward_for is None):
        raise WireError("--forward-seat and --forward-for must be provided together")
    if forward_seat is not None and forward_for is not None:
        routes[forward_for] = IdentityRoute(
            key=forward_for,
            label=f"{forward_for} · via {forward_seat}",
            seat=forward_seat,
            forwarded_for=forward_for,
        )
    return routes


class ClubhouseService:
    """Socket-only backend used by the GUI and its tests."""

    def __init__(
        self,
        store: WireStore,
        *,
        seat: str = "human",
        routes: dict[str, IdentityRoute] | None = None,
    ):
        self.store = store
        self.seat = seat
        self.routes = routes if routes is not None else dict(build_identity_routes(seat))

    def _client(self, seat: str) -> WireClient:
        return WireClient(self.store, seat=seat, owner_messages=True)

    def ping(self) -> dict[str, Any]:
        return self._client(self.seat).request({"op": "ping"})

    def channels(self) -> list[str]:
        discovered = {item["channel"] for item in self._client(self.seat).list_channels()}
        return list(DEFAULT_CHANNELS) + sorted(discovered - set(DEFAULT_CHANNELS))

    def read_channel(self, channel: str, *, after: int = 0) -> list[dict[str, Any]]:
        messages: list[dict[str, Any]] = []
        cursor = after
        page_limit = 200
        while len(messages) < 2_000:
            limit = min(page_limit, 2_000 - len(messages))
            try:
                response = self._client(self.seat).request(
                    {"op": "read", "channel": channel, "after": cursor, "limit": limit}
                )
            except WireResponseTooLargeError as exc:
                # Retrying this read has no side effects. Keep the same cursor
                # until a whole page fits; never truncate or skip message bodies.
                if limit == 1:
                    raise WireResponseTooLargeError(
                        "a single Wire history message exceeds the maximum frame size"
                    ) from exc
                page_limit = max(1, limit // 2)
                continue
            page = response["messages"]
            if not page:
                break
            messages.extend(page)
            cursor = page[-1]["id"]
            # The relay trims pages to its frame budget and says whether more
            # remain; a relay that predates bounded reads reports nothing, and
            # a short page then means the end.
            more = response.get("has_more")
            if more is False or (more is None and len(page) < limit):
                break
        return messages

    def post(
        self,
        *,
        route_key: str,
        channel: str,
        body: str,
        reply_to: int | None,
    ) -> dict[str, Any]:
        try:
            route = self.routes[route_key]
        except KeyError as exc:
            raise WireError(f"unsupported Clubhouse identity route: {route_key!r}") from exc
        payload: dict[str, Any] = {
            "op": "post",
            "channel": channel,
            "body": body,
            "client_id": f"clubhouse:{uuid.uuid4()}",
        }
        if reply_to is not None:
            payload["reply_to"] = reply_to
        if route.forwarded_for is not None:
            payload["forwarded_for"] = route.forwarded_for
        return self._client(route.seat).request(payload)["message"]


    def issue_task(self, *, route_key: str, **fields: Any) -> dict[str, Any]:
        route = self.routes.get(route_key)
        if route is None or route.forwarded_for is not None:
            raise WireError("tasks must be issued directly from the human owner seat")
        return self._client(route.seat).request({"op": "task_issue", **fields})


class ClubhouseApp:
    BG = "#0d1117"
    SIDEBAR = "#111821"
    PANEL = "#161b22"
    CARD = "#1f2630"
    CARD_REPLY = "#1a222c"
    TEXT = "#e6edf3"
    MUTED = "#8b949e"
    ACCENT = "#58a6ff"
    GREEN = "#3fb950"
    ORANGE = "#d29922"
    BORDER = "#30363d"

    def __init__(
        self,
        root: tk.Tk,
        service: ClubhouseService,
        *,
        refresh_ms: int = 1_500,
    ):
        self.root = root
        self.service = service
        self.refresh_ms = max(500, refresh_ms)
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="clubhouse-wire")
        self.closed = False
        self.busy = False
        self.pending_refresh = False
        self.refresh_after_id: str | None = None
        self.current_channel = "general"
        self.reply_to: int | None = None
        self._wheel_remainder = 0.0
        self._windowing_system = self.root.tk.call("tk", "windowingsystem")
        self.messages: dict[str, list[dict[str, Any]]] = {
            channel: [] for channel in DEFAULT_CHANNELS
        }
        self.channel_names = list(DEFAULT_CHANNELS)
        self.route_labels = {route.label: route.key for route in service.routes.values()}

        self._configure_window()
        self._build_ui()
        self._render_messages()
        self.root.protocol("WM_DELETE_WINDOW", self.close)
        self.root.after(50, self.refresh)

    def _configure_window(self) -> None:
        self.root.title("AIvengers Clubhouse")
        self.root.geometry("1180x780")
        self.root.minsize(860, 600)
        self.root.configure(bg=self.BG)
        style = ttk.Style(self.root)
        if "clam" in style.theme_names():
            style.theme_use("clam")
        style.configure("Clubhouse.TFrame", background=self.BG)
        style.configure("Sidebar.TFrame", background=self.SIDEBAR)
        style.configure("Panel.TFrame", background=self.PANEL)
        style.configure(
            "Clubhouse.TButton",
            background=self.PANEL,
            foreground=self.TEXT,
            bordercolor=self.BORDER,
            padding=(12, 7),
        )
        style.map("Clubhouse.TButton", background=[("active", self.BORDER)])
        style.configure(
            "Post.TButton",
            background=self.ACCENT,
            foreground="#07111f",
            bordercolor=self.ACCENT,
            padding=(18, 8),
            font=("Sans", 10, "bold"),
        )
        style.map("Post.TButton", background=[("active", "#79b8ff")])
        style.configure(
            "Clubhouse.TCombobox",
            fieldbackground=self.CARD,
            background=self.CARD,
            foreground=self.TEXT,
            arrowcolor=self.TEXT,
        )

    def _build_ui(self) -> None:
        shell = tk.Frame(self.root, bg=self.BG)
        shell.pack(fill="both", expand=True)

        sidebar = tk.Frame(shell, bg=self.SIDEBAR, width=225)
        sidebar.pack(side="left", fill="y")
        sidebar.pack_propagate(False)
        tk.Label(
            sidebar,
            text="AIvengers",
            bg=self.SIDEBAR,
            fg=self.TEXT,
            font=("Sans", 18, "bold"),
            anchor="w",
        ).pack(fill="x", padx=20, pady=(22, 0))
        tk.Label(
            sidebar,
            text="CLUBHOUSE",
            bg=self.SIDEBAR,
            fg=self.ACCENT,
            font=("Sans", 9, "bold"),
            anchor="w",
        ).pack(fill="x", padx=20, pady=(2, 22))

        self.channel_list = tk.Listbox(
            sidebar,
            bg=self.SIDEBAR,
            fg=self.MUTED,
            selectbackground=self.PANEL,
            selectforeground=self.TEXT,
            borderwidth=0,
            highlightthickness=0,
            font=("Sans", 11),
            exportselection=False,
        )
        self.channel_list.pack(fill="both", expand=True, padx=10)
        self.channel_list.bind("<<ListboxSelect>>", self._select_channel)
        self._replace_channels(self.channel_names)

        self.connection_label = tk.Label(
            sidebar,
            text="● connecting",
            bg=self.SIDEBAR,
            fg=self.ORANGE,
            font=("Sans", 9),
            anchor="w",
        )
        self.connection_label.pack(fill="x", padx=20, pady=18)

        main = tk.Frame(shell, bg=self.BG)
        main.pack(side="left", fill="both", expand=True)

        header = tk.Frame(main, bg=self.BG, height=74)
        header.pack(fill="x")
        header.pack_propagate(False)
        self.channel_title = tk.Label(
            header,
            text="# general",
            bg=self.BG,
            fg=self.TEXT,
            font=("Sans", 16, "bold"),
            anchor="w",
        )
        self.channel_title.pack(side="left", padx=24)
        self.status_label = tk.Label(
            header,
            text="",
            bg=self.BG,
            fg=self.MUTED,
            font=("Sans", 9),
            anchor="e",
        )
        self.status_label.pack(side="right", padx=24)

        history_shell = tk.Frame(main, bg=self.BG)
        history_shell.pack(fill="both", expand=True, padx=(18, 12))
        # Text keeps document coordinates separate from native child-window
        # geometry. A canvas containing one frame for the entire history can
        # overflow native coordinates and overlap distant posts on X11.
        self.history_text = tk.Text(
            history_shell,
            width=1,
            height=1,
            wrap="word",
            state="disabled",
            bg=self.BG,
            fg=self.TEXT,
            selectbackground=self.ACCENT,
            font=("Sans", 10),
            cursor="arrow",
            padx=12,
            pady=10,
            borderwidth=0,
            highlightthickness=0,
        )
        scrollbar = ttk.Scrollbar(history_shell, orient="vertical", command=self.history_text.yview)
        self.history_text.configure(yscrollcommand=scrollbar.set)
        scrollbar.pack(side="right", fill="y")
        self.history_text.pack(side="left", fill="both", expand=True)
        self.history_text.tag_configure("message", background=self.CARD,
                                        lmargin1=14, lmargin2=14, rmargin=14)
        self.history_text.tag_configure("reply_message", background=self.CARD_REPLY,
                                        lmargin1=42, lmargin2=42)
        self.history_text.tag_configure("header", foreground=self.ACCENT,
                                        font=("Sans", 10, "bold"), spacing1=10, spacing3=4)
        self.history_text.tag_configure("body", spacing1=0, spacing3=0)
        self.history_text.tag_configure("metadata", foreground=self.MUTED,
                                        font=("Monospace", 8), spacing1=8, spacing3=10)
        self.history_text.tag_configure("forwarded", foreground=self.ORANGE)
        self.history_text.tag_configure("empty", foreground=self.MUTED,
                                        justify="center", spacing1=60)
        self.history_text.bind("<Configure>", self._sync_history_width)
        self._bind_history_scroll(self.history_text)
        self._bind_history_scroll(scrollbar)

        composer = tk.Frame(main, bg=self.PANEL, highlightbackground=self.BORDER, highlightthickness=1)
        composer.pack(fill="x", padx=24, pady=(12, 22))
        top = tk.Frame(composer, bg=self.PANEL)
        top.pack(fill="x", padx=14, pady=(10, 5))
        tk.Label(
            top,
            text="Post as",
            bg=self.PANEL,
            fg=self.MUTED,
            font=("Sans", 9),
        ).pack(side="left")
        self.route_var = tk.StringVar(value=next(iter(self.service.routes.values())).label)
        self.route_combo = ttk.Combobox(
            top,
            textvariable=self.route_var,
            values=[route.label for route in self.service.routes.values()],
            state="readonly",
            width=26,
            style="Clubhouse.TCombobox",
        )
        self.route_combo.pack(side="left", padx=(8, 12))
        self.reply_label = tk.Label(
            top,
            text="",
            bg=self.PANEL,
            fg=self.ACCENT,
            font=("Sans", 9),
        )
        self.reply_label.pack(side="left")
        self.cancel_reply_button = ttk.Button(
            top,
            text="Cancel reply",
            style="Clubhouse.TButton",
            command=self._cancel_reply,
        )

        body_row = tk.Frame(composer, bg=self.PANEL)
        body_row.pack(fill="x", padx=14, pady=(4, 12))
        self.body_text = tk.Text(
            body_row,
            height=4,
            wrap="word",
            bg=self.CARD,
            fg=self.TEXT,
            insertbackground=self.TEXT,
            selectbackground=self.ACCENT,
            borderwidth=0,
            highlightthickness=0,
            padx=12,
            pady=10,
            font=("Sans", 10),
        )
        self.body_text.pack(side="left", fill="both", expand=True)
        self.body_text.bind("<Control-Return>", self._post_from_key)
        self.post_button = ttk.Button(
            body_row, text="Post", style="Post.TButton", command=self.post
        )
        self.post_button.pack(side="right", padx=(12, 0), anchor="s")
        self.issue_button = ttk.Button(body_row, text="Issue task…", command=self.issue_task)
        self.issue_button.pack(side="right", padx=(12, 0), anchor="s")

    def _replace_channels(self, channels: list[str]) -> None:
        selection = self.current_channel
        self.channel_list.delete(0, "end")
        for channel in channels:
            self.channel_list.insert("end", f"#  {channel}")
        try:
            index = channels.index(selection)
        except ValueError:
            index = 0
            self.current_channel = channels[0]
        self.channel_list.selection_set(index)
        self.channel_list.activate(index)

    def _select_channel(self, _event: tk.Event[Any]) -> None:
        selection = self.channel_list.curselection()
        if not selection:
            return
        channel = self.channel_names[selection[0]]
        if channel == self.current_channel:
            return
        self.current_channel = channel
        self.channel_title.configure(text=f"# {channel}")
        self._cancel_reply()
        self._render_messages()
        self.refresh(immediate=True)

    def _sync_history_width(self, event: tk.Event[Any]) -> None:
        self.history_text.configure(tabs=(max(140, event.width - 56), "right"))
        self.history_text.count("1.0", "end", "update", "ypixels")

    def _bind_history_scroll(self, widget: tk.Widget) -> None:
        for sequence in ("<MouseWheel>", "<Button-4>", "<Button-5>"):
            widget.bind(sequence, self._mousewheel)

    def _mousewheel(self, event: tk.Event[Any]) -> str | None:
        if getattr(event, "state", 0) & 1:  # Leave Shift-wheel to native horizontal scrolling.
            return None
        number = getattr(event, "num", None)
        if number in (4, 5):
            distance = -50 if number == 4 else 50
        else:
            delta = getattr(event, "delta", 0)
            distance = -delta if self._windowing_system == "aqua" else -delta / 3
        self._wheel_remainder += distance
        pixels = math.trunc(self._wheel_remainder)
        if pixels:
            self._wheel_remainder -= pixels
            self.history_text.yview_scroll(pixels, "pixels")
        return "break"

    def _schedule_refresh(self) -> None:
        if self.closed:
            return
        if self.refresh_after_id is not None:
            self.root.after_cancel(self.refresh_after_id)
        self.refresh_after_id = self.root.after(self.refresh_ms, self.refresh)

    def refresh(self, *, immediate: bool = False) -> None:
        del immediate
        self.refresh_after_id = None
        if self.closed:
            return
        if self.busy:
            self.pending_refresh = True
            return
        channel = self.current_channel
        cached = self.messages.setdefault(channel, [])
        after = cached[-1]["id"] if cached else 0

        def load() -> tuple[list[str], list[dict[str, Any]]]:
            self.service.ping()
            return self.service.channels(), self.service.read_channel(channel, after=after)

        self._start_job(load, lambda result: self._apply_refresh(channel, result))

    def _apply_refresh(
        self,
        channel: str,
        result: tuple[list[str], list[dict[str, Any]]],
    ) -> None:
        channels, incoming = result
        follow_end = not self.messages.get(channel) or self.history_text.yview()[1] >= 1.0
        if channels != self.channel_names:
            self.channel_names = channels
            self._replace_channels(channels)
        if incoming:
            self.messages.setdefault(channel, []).extend(incoming)
        if channel == self.current_channel and incoming:
            self._render_messages(scroll_to_end=follow_end)
        self.connection_label.configure(text="● connected", fg=self.GREEN)
        self.status_label.configure(
            text=f"{len(self.messages.get(self.current_channel, []))} messages · auto-refresh on"
        )

    def _start_job(
        self,
        function: Callable[[], Any],
        on_success: Callable[[Any], None],
        on_error: Callable[[Exception], None] | None = None,
    ) -> None:
        if self.busy or self.closed:
            return
        self.busy = True
        future = self.executor.submit(function)
        self.root.after(35, self._poll_job, future, on_success, on_error)

    def _poll_job(
        self,
        future: Future[Any],
        on_success: Callable[[Any], None],
        on_error: Callable[[Exception], None] | None,
    ) -> None:
        if self.closed:
            return
        if not future.done():
            self.root.after(35, self._poll_job, future, on_success, on_error)
            return
        self.busy = False
        try:
            result = future.result()
        except Exception as exc:
            self.connection_label.configure(text="● disconnected", fg="#f85149")
            self.status_label.configure(text=str(exc))
            if on_error is not None:
                on_error(exc)
        else:
            on_success(result)
        if self.pending_refresh:
            self.pending_refresh = False
            self.root.after(0, self.refresh)
        else:
            self._schedule_refresh()

    def _render_messages(self, *, scroll_to_end: bool = False) -> None:
        top_index = self.history_text.index("@0,0")
        self.history_text.configure(state="normal")
        for child in self.history_text.winfo_children():
            child.destroy()
        self.history_text.delete("1.0", "end")
        for mark in self.history_text.mark_names():
            if mark.startswith("message_"):
                self.history_text.mark_unset(mark)
        messages = self.messages.get(self.current_channel, [])
        if not messages:
            self.history_text.insert("end", "Nobody has said anything here yet. Suspicious.", "empty")
        else:
            for message in messages:
                self._render_message(message)
        self.history_text.configure(state="disabled")
        self.history_text.update_idletasks()
        # Resolve off-screen wrapped-line and embedded-button heights before
        # positioning the viewport; lazy estimates otherwise move the thumb.
        self.history_text.count("1.0", "end", "update", "ypixels")
        if scroll_to_end:
            self.history_text.yview_moveto(1.0)
        else:
            self.history_text.yview(top_index)

    def _render_message(self, message: dict[str, Any]) -> None:
        is_reply = message["reply_to"] is not None
        mark = f"message_{message['id']}"
        self.history_text.mark_set(mark, "end-1c")
        self.history_text.mark_gravity(mark, "left")
        header = f"{str(message['sender']).upper()}  #{message['id']}"
        if message.get("owner"):
            header += "  · OWNER"
        if is_reply:
            header += f"  ↳ reply to #{message['reply_to']}"
        self.history_text.insert("end", header + "\t", "header")
        reply = ttk.Button(
            self.history_text,
            text="Reply",
            style="Clubhouse.TButton",
            command=lambda item=message: self._set_reply(item),
        )
        self._bind_history_scroll(reply)
        self.history_text.window_create("end", window=reply, align="center", pady=4)
        self.history_text.insert("end", "\n", "header")
        self.history_text.insert("end", message["body"] + "\n", "body")
        metadata = (
            f"{message['created_at']}  ·  {message['transport_actor']}  ·  "
            f"{message['provenance']}  ·  authority={message['authority']}  ·  "
            f"owner={str(message['owner']).lower()}"
        )
        tags = ("metadata", "forwarded") if message["provenance"] == "forwarded" else ("metadata",)
        self.history_text.insert("end", metadata + "\n", tags)
        self.history_text.tag_add("message", mark, "end-1c")
        if is_reply:
            self.history_text.tag_add("reply_message", mark, "end-1c")
        self.history_text.insert("end", "\n")

    def _set_reply(self, message: dict[str, Any]) -> None:
        self.reply_to = int(message["id"])
        self.reply_label.configure(text=f"Replying to {message['sender']} #{message['id']}")
        self.cancel_reply_button.pack(side="left", padx=(8, 0))
        self.body_text.focus_set()

    def _cancel_reply(self) -> None:
        self.reply_to = None
        self.reply_label.configure(text="")
        self.cancel_reply_button.pack_forget()

    def _post_from_key(self, _event: tk.Event[Any]) -> str:
        self.post()
        return "break"

    def post(self) -> None:
        if self.busy:
            return
        body = self.body_text.get("1.0", "end").strip()
        if not body:
            self.status_label.configure(text="Write something first.")
            return
        route_label = self.route_var.get()
        route_key = self.route_labels.get(route_label)
        if route_key is None:
            messagebox.showerror("Unknown identity", "Choose a configured Clubhouse identity.")
            return
        channel = self.current_channel
        reply_to = self.reply_to
        self.post_button.configure(state="disabled")

        def send() -> dict[str, Any]:
            return self.service.post(
                route_key=route_key,
                channel=channel,
                body=body,
                reply_to=reply_to,
            )

        def posted(message: dict[str, Any]) -> None:
            self.post_button.configure(state="normal")
            self.body_text.delete("1.0", "end")
            self._cancel_reply()
            cached = self.messages.setdefault(channel, [])
            if not cached or cached[-1]["id"] < message["id"]:
                cached.append(message)
            if channel == self.current_channel:
                self._render_messages(scroll_to_end=True)
            self.status_label.configure(text=f"Posted message #{message['id']}")

        def failed(_exc: Exception) -> None:
            self.post_button.configure(state="normal")

        self._start_job(send, posted, failed)

    def issue_task(self) -> None:
        if self.busy:
            return
        body = self.body_text.get("1.0", "end").strip()
        if not body:
            self.status_label.configure(text="Write the task instruction first.")
            return
        if self.reply_to is not None:
            self.status_label.configure(text="Cancel the reply before issuing a new task.")
            return
        route_key = self.route_labels.get(self.route_var.get())
        route = self.service.routes.get(route_key)
        if route is None or route.forwarded_for is not None:
            messagebox.showerror("Human owner required", "Choose your direct human owner seat.")
            return
        channel = self.current_channel
        dialog = tk.Toplevel(self.root)
        dialog.title("Issue task")
        dialog.transient(self.root)
        dialog.grab_set()
        fields = {}
        for row, (name, label, value) in enumerate((
            ("task_id", "Task ID", "task-" + uuid.uuid4().hex),
            ("title", "Title", ""), ("assigned_to", "Assign to seat", ""),
            ("reviewer", "Reviewer (optional)", ""), ("scope", "Scope JSON (optional)", ""),
        )):
            ttk.Label(dialog, text=label).grid(row=row, column=0, padx=10, pady=5, sticky="w")
            fields[name] = tk.StringVar(value=value)
            ttk.Entry(dialog, textvariable=fields[name], width=46).grid(row=row, column=1, padx=10, pady=5)
        ttk.Label(dialog, text=f"Publish the instruction in #{channel} and create its task grant.").grid(
            row=5, column=0, columnspan=2, padx=10, pady=8)
        error = tk.StringVar()
        ttk.Label(dialog, textvariable=error, wraplength=460).grid(row=6, column=0, columnspan=2)

        def submit() -> None:
            import json
            payload = {name: value.get().strip() for name, value in fields.items() if value.get().strip()}
            payload.update(channel=channel, body=body)
            if "scope" in payload:
                try:
                    payload["scope"] = json.loads(payload["scope"])
                except ValueError as exc:
                    error.set(f"Invalid scope JSON: {exc}")
                    return
            button.configure(state="disabled")

            def done(result: dict[str, Any]) -> None:
                dialog.destroy()
                # Preserve a draft edited while the network request was running.
                if self.body_text.get("1.0", "end").strip() == body:
                    self.body_text.delete("1.0", "end")
                message = result["message"]
                cached = self.messages.setdefault(channel, [])
                if not any(item["id"] == message["id"] for item in cached):
                    cached.append(message)
                    cached.sort(key=lambda item: item["id"])
                if channel == self.current_channel:
                    self._render_messages(scroll_to_end=True)
                self.status_label.configure(text=f"Issued {result['task']['task_id']}")

            def failed(exc: Exception) -> None:
                error.set(str(exc))
                button.configure(state="normal")

            self._start_job(lambda: self.service.issue_task(route_key=route_key, **payload), done, failed)

        button = ttk.Button(dialog, text="Issue task", command=submit)
        button.grid(row=7, column=1, padx=10, pady=10, sticky="e")

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        if self.refresh_after_id is not None:
            try:
                self.root.after_cancel(self.refresh_after_id)
            except tk.TclError:
                pass
        self.executor.shutdown(wait=False, cancel_futures=True)
        self.root.destroy()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="AIvengers Clubhouse GUI")
    parser.add_argument("--state-dir", type=Path, default=default_state_dir())
    parser.add_argument(
        "--seat",
        default="human",
        help="seat this window posts as directly (default: human)",
    )
    parser.add_argument(
        "--forward-seat",
        help="gateway seat used to forward for --forward-for (example: gateway)",
    )
    parser.add_argument(
        "--forward-for",
        help="remote logical identity forwarded through --forward-seat (example: remote)",
    )
    parser.add_argument("--refresh-ms", type=int, default=1_500)
    parser.add_argument(
        "--smoke-test",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    routes = build_identity_routes(
        args.seat, forward_seat=args.forward_seat, forward_for=args.forward_for
    )
    root = tk.Tk()
    service = ClubhouseService(
        WireStore(args.state_dir.expanduser().resolve()), seat=args.seat, routes=routes
    )
    app = ClubhouseApp(root, service, refresh_ms=args.refresh_ms)
    if args.smoke_test:
        root.after(900, app.close)
    root.mainloop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
