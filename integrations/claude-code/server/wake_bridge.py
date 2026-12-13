"""Native-session Wake transport, using Wire's existing attention leases.

The journal contains delivery/receipt references, never peer message bodies.
It is not a second task queue: relay state decides whether an event is live.
"""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sys
import time

from wire_sessions import BindingError, atomic_json, resolve, validate_session


NATIVE_WAKE_UNSUPPORTED = "Native Wire Wake currently requires Linux; messaging remains available."


def native_wake_supported() -> bool:
    return sys.platform == "linux"


def process_identity(pid: int) -> dict:
    if not native_wake_supported():
        raise BindingError(NATIVE_WAKE_UNSUPPORTED)
    raw = Path(f"/proc/{pid}/stat").read_text()
    return {"pid": pid, "birth": raw[raw.rfind(")") + 2:].split()[19]}


def native_owner() -> dict:
    if not native_wake_supported():
        raise BindingError(NATIVE_WAKE_UNSUPPORTED)
    pid = os.getppid()
    for _ in range(12):
        root = Path(f"/proc/{pid}")
        args = root.joinpath("cmdline").read_bytes().split(b"\0")
        exe = str(root.joinpath("exe").resolve())
        if args and (Path(os.fsdecode(args[0])).name == "claude" or "/claude/versions/" in exe):
            return process_identity(pid)
        raw = root.joinpath("stat").read_text()
        parent = int(raw[raw.rfind(")") + 2:].split()[1])
        if parent <= 1 or parent == pid:
            break
        pid = parent
    raise BindingError("Wake requires an identifiable native Claude parent session")


def owner_alive(owner: dict) -> bool:
    try:
        return process_identity(owner["pid"]) == owner
    except (OSError, KeyError, ValueError, TypeError):
        return False


class Bridge:
    def __init__(self, root: Path, session: str, owner: dict):
        self.root, self.session, self.owner = root, validate_session(session), owner
        digest = hashlib.sha256(session.encode()).hexdigest()
        self.directory = root / "claude-wake"
        self.directory.mkdir(mode=0o700, exist_ok=True)
        self.path = self.directory / (digest + ".json")
        self.consumer = "claude-" + hashlib.sha256((session + str(owner)).encode()).hexdigest()[:40]

    @contextmanager
    def journal(self):
        fd = os.open(self.path.with_suffix(".lock"), os.O_CREAT | os.O_RDWR, 0o600)
        with os.fdopen(fd, "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            data = json.loads(self.path.read_text()) if self.path.exists() else {}
            if not isinstance(data, dict):
                raise BindingError("invalid native Wake journal")
            before = json.dumps(data, sort_keys=True)
            # Preserve an orphaned active attempt for reconciliation. A new
            # incarnation must never claim its consumer or automatically replay it.
            if data.get("owner") != self.owner:
                if data.get("owner") and owner_alive(data["owner"]):
                    raise BindingError("this native session is already attached to another live runtime")
                data = {"owner": self.owner, "busy": True, "active": data.get("active"), "listener": "off"}
            yield data
            if not self.path.exists() or json.dumps(data, sort_keys=True) != before:
                atomic_json(self.path, data)

    def binding(self):
        binding = resolve(self.root, self.session)
        if binding.source != "native_session" or not binding.wake:
            raise BindingError("Wake is not enabled for this enrolled native session")
        return binding

    def client(self):
        from aivengers_wire.client import WireClient
        from aivengers_wire.storage import WireStore
        binding = self.binding()
        return WireClient(WireStore(self.root), seat=binding.seat,
                          token_path=binding.token_file, owner_messages=True)

    def reconcile(self, data: dict, client) -> None:
        active = data.get("active")
        if not active:
            return
        event = client.attention_ack(attention_id=active["id"])
        if event["state"] != "processing":
            data["last_outcome"] = event["state"]
            data["active"] = None
            return
        # Neither a fresh process nor a different session may finish an old
        # incarnation's lease. Let the relay expire it truthfully.
        if event.get("consumer") != self.consumer or active.get("consumer") != self.consumer:
            return
        reply_id = active.get("reply_id")
        if reply_id is None:
            # Reconcile a lost post response by looking for its stable key.
            cursor = active["message_id"]
            while True:
                page = client.request({"op": "read", "channel": active["channel"], "after": cursor, "limit": 200})
                for row in page["messages"]:
                    if row.get("client_id") == active["client_id"] and row.get("transport_actor") == self.binding().seat and row.get("reply_to") == active["message_id"]:
                        reply_id = row["id"]
                        break
                if reply_id is not None or not page.get("has_more") or not page["messages"]:
                    break
                cursor = page["messages"][-1]["id"]
        if reply_id is not None:
            finished = client.attention_finish(attention_id=active["id"], consumer=self.consumer, outcome="completed", response_message_id=reply_id)
            data["last_outcome"] = finished["state"]
            data["active"] = None

    def lifecycle(self, event: str) -> None:
        # Persist host busy/stop state even when the relay is unavailable.
        with self.journal() as data:
            data["busy"] = event != "Stop"
            if event == "SessionEnd":
                data["ended"] = True
                data["listener"] = "off"
            elif event == "SessionStart":
                data["ended"] = False
        client = self.client()
        with self.journal() as data:
            self.reconcile(data, client)
            active = data.get("active")
            if event == "Stop" and active and active.get("retrieved") and active.get("consumer") == self.consumer:
                ended = client.attention_finish(attention_id=active["id"], consumer=self.consumer, outcome="declined", note="native turn ended without a Wire reply")
                data["last_outcome"] = ended["state"]
                data["active"] = None

    def poll(self) -> str | None:
        client = self.client()
        with self.journal() as data:
            self.reconcile(data, client)
            if data.get("busy", True) or data.get("ended") or data.get("active"):
                return None
            page = client.attention_list(states=["pending", "received"], limit=1,
                                         after_message_id=self.binding().wake_after_message_id)
            if not page["attention"]:
                return None
            event = page["attention"][0]
            # Rate-limit refusals remain queued and back off locally without
            # starting a native/model turn. No new allowance is introduced.
            if data.get("retry_at", 0) > time.time():
                return None
            client.attention_ack(attention_id=event["attention_id"])
            begun = client.attention_begin(attention_id=event["attention_id"], consumer=self.consumer, lease_seconds=3600)
            if not begun["begun"]:
                data["retry_at"] = time.time() + (begun.get("retry_after_seconds") or 1)
                return None
            event = begun["attention"]
            data["active"] = {"id": event["attention_id"], "message_id": event["message_id"], "channel": event["message"]["channel"], "consumer": self.consumer, "client_id": "claude-attn-" + event["attention_id"]}
            data["listener"] = "signaled"
            return event["attention_id"]

    def pending(self) -> dict | None:
        client = self.client()
        with self.journal() as data:
            self.reconcile(data, client)
            active = data.get("active")
            if not active:
                return None
            event = client.attention_ack(attention_id=active["id"])
            if event["state"] != "processing" or event.get("consumer") != self.consumer:
                return None
            active["retrieved"] = True
            return event

    def status(self) -> dict:
        with self.journal() as data:
            listener = data.get("listener", "off")
            expires = data.get("listener_expires_at")
            if listener in ("listening", "reconnecting"):
                if (expires and expires <= time.time()) or not owner_alive(data.get("listener_owner", {})):
                    listener = "off"
            return {"listener": listener, "listener_expires_at": expires,
                    "busy": data.get("busy", True),
                    "attention_id": (data.get("active") or {}).get("id")}

    def reply_key(self, channel: str, reply_to: int | None) -> str | None:
        self.binding()
        with self.journal() as data:
            active = data.get("active")
            if active and active["channel"] == channel and active["message_id"] == reply_to:
                event = self.client().attention_ack(attention_id=active["id"])
                if event["state"] != "processing" or event.get("consumer") != self.consumer:
                    raise BindingError("Wake processing lease is no longer held; reconcile the event before replying")
                return active["client_id"]
        return None

    def replied(self, channel: str, reply_to: int | None, message_id: int) -> None:
        with self.journal() as data:
            active = data.get("active")
            if active and active["channel"] == channel and active["message_id"] == reply_to:
                active["reply_id"] = message_id
        with self.journal() as data:
            self.reconcile(data, self.client())

    def watch(self, *, lifetime: float | None = None, interval: float = 1) -> str | None:
        # One long-lived hook per native session; competing SessionStart/Stop
        # hooks leave immediately. The native host also owns/cancels this hook.
        fd = os.open(self.path.with_suffix(".watch-lock"), os.O_CREAT | os.O_RDWR, 0o600)
        with os.fdopen(fd, "a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return None
            deadline = time.monotonic() + lifetime if lifetime is not None else float("inf")
            try:
                with self.journal() as data:
                    data["listener"] = "listening"
                    data["listener_expires_at"] = time.time() + lifetime if lifetime is not None else None
                    data["listener_owner"] = process_identity(os.getpid())
                pause = interval
                while time.monotonic() < deadline and owner_alive(self.owner):
                    try:
                        with self.journal() as data:
                            if data.get("ended"):
                                return None
                        event = self.poll()
                        if event:
                            return event
                        pause = interval
                        with self.journal() as data:
                            data["listener"] = "listening"
                            data.pop("last_error", None)
                    except BindingError:
                        return None
                    except Exception as exc:
                        # No exception body enters a prompt or a peer message.
                        with self.journal() as data:
                            data["listener"] = "reconnecting"
                            data["last_error"] = type(exc).__name__
                        pause = min(30, max(interval, pause * 2))
                    time.sleep(pause)
                return None
            finally:
                with self.journal() as data:
                    if data.get("listener") != "signaled":
                        data["listener"] = "off"
