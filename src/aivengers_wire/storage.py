"""SQLite storage and seat credential management."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from .attention import AttentionPolicy, AttentionStoreMixin
from .errors import AuthenticationError, WireError
from .wake import WakeStoreMixin
from .owner import OwnerStoreMixin, message_table_sql

SCHEMA_VERSION = 2

#: Names Wire itself creates directly inside a state directory. A pre-existing
#: directory is adopted (and locked down to 0700) only if it holds a
#: ``wire.db`` or nothing but these names; anything else is treated as
#: someone else's folder and refused rather than silently chmod-ed.
WIRE_STATE_ENTRIES = frozenset(
    {"wire.db", "wire.db-wal", "wire.db-shm", "wire.db-journal", "seats", "wire.sock"}
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def token_digest(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class PeerCredentials:
    pid: int
    uid: int
    gid: int


@dataclass(frozen=True)
class Seat:
    name: str
    can_forward: bool
    role: str = "peer"


class WireStore(OwnerStoreMixin, WakeStoreMixin, AttentionStoreMixin):
    """SQLite storage and seat credential management.

    W0 task/session/claim history and attention events are retained by the
    explicit schema-2 migration. Owner provenance changes the v1 message
    constraint, so old relays cannot safely use owner-capable state.
    """

    def __init__(self, state_dir: Path, *, attention_policy: AttentionPolicy | None = None):
        self.attention_policy = attention_policy or AttentionPolicy()
        self.state_dir = state_dir
        self.db_path = state_dir / "wire.db"
        self.seat_dir = state_dir / "seats"
        self.socket_path = state_dir / "wire.sock"

    def _check_state_dir_is_ours(self) -> None:
        """Refuse to adopt a pre-existing directory that is not a Wire state dir.

        ``initialize`` locks the state directory down to 0700. Pointing
        ``--state-dir`` / ``AIVENGERS_WIRE_STATE_DIR`` at an existing shared
        folder (a home directory, a project checkout) must not silently
        revoke everyone else's access to it, so a directory that already
        exists is accepted only when it is empty, holds a ``wire.db``, or
        holds nothing but entries Wire itself creates.
        """
        path = self.state_dir
        if not path.exists() and not path.is_symlink():
            return
        if not path.is_dir():
            raise WireError(f"state dir {path} exists and is not a directory")
        try:
            entries = {entry.name for entry in path.iterdir()}
        except OSError as exc:
            raise WireError(f"cannot inspect state dir {path}: {exc}") from exc
        if "wire.db" in entries or entries <= WIRE_STATE_ENTRIES:
            return
        raise WireError(
            f"refusing to initialize Wire state in {path}: the directory already "
            "exists, is not empty and has no wire.db, so it does not look like a "
            "Wire state dir (initializing would chmod it to 0700); point "
            "--state-dir or AIVENGERS_WIRE_STATE_DIR at an empty or dedicated directory"
        )

    def initialize(self) -> None:
        version = self._state_schema_version()
        if version not in (None, SCHEMA_VERSION):
            raise WireError(f"schema {version} requires explicit offline migration to schema {SCHEMA_VERSION}")
        self._check_state_dir_is_ours()
        self.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(self.state_dir, 0o700)
        self.seat_dir.mkdir(mode=0o700, exist_ok=True)
        os.chmod(self.seat_dir, 0o700)
        with self.connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS metadata (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS seats (
                    name TEXT PRIMARY KEY,
                    token_digest TEXT NOT NULL,
                    can_forward INTEGER NOT NULL DEFAULT 0 CHECK (can_forward IN (0, 1)),
                    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
                    created_at TEXT NOT NULL,
                    role TEXT NOT NULL DEFAULT 'peer' CHECK (role IN ('peer', 'owner'))
                );

                CREATE TABLE IF NOT EXISTS cursors (
                    seat TEXT NOT NULL REFERENCES seats(name),
                    channel TEXT NOT NULL,
                    last_message_id INTEGER NOT NULL CHECK (last_message_id >= 0),
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (seat, channel)
                );
                """
            )
            conn.execute(message_table_sql("messages"))
            conn.executescript("""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_actor_client_id ON messages(transport_actor, client_id) WHERE client_id IS NOT NULL;
                CREATE INDEX IF NOT EXISTS idx_messages_channel_id ON messages(channel, id);
                CREATE INDEX IF NOT EXISTS idx_messages_reply_to ON messages(reply_to);
            """)
            # W0 wake/task rows are retained by the explicit schema migration.
            self.initialize_wake_tables(conn)
            # WIRE-AUTONOMY-01: additive attention-event table, same policy.
            self.initialize_attention_tables(conn)
            existing = conn.execute(
                "SELECT value FROM metadata WHERE key = 'schema_version'"
            ).fetchone()
            if existing is None:
                conn.execute(
                    "INSERT INTO metadata(key, value) VALUES ('schema_version', ?)",
                    (str(SCHEMA_VERSION),),
                )
            elif int(existing[0]) != SCHEMA_VERSION:
                raise WireError(
                    f"unsupported database schema {existing[0]}; expected {SCHEMA_VERSION}"
                )
        os.chmod(self.db_path, 0o600)

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=5.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = FULL")
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def add_seat(self, name: str, *, can_forward: bool = False, role: str = "peer") -> Path:
        if role not in ("peer", "owner"):
            raise WireError("seat role must be peer or owner")
        token_path = self.seat_dir / f"{name}.token"
        with self.connect() as conn:
            # Serialize the credential-file/seat-row pair, including two human
            # consoles configuring the same new account at the same time.
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT name, can_forward, role FROM seats WHERE name = ?", (name,)
            ).fetchone()
            if row is not None:
                if not token_path.is_file():
                    raise WireError(
                        f"seat {name!r} exists but its token file is missing; rotate it explicitly"
                    )
                if row["role"] != role:
                    raise WireError("refusing an implicit seat role change; set the role explicitly")
                if bool(row["can_forward"]) != can_forward:
                    raise WireError(
                        f"seat {name!r} already exists with can_forward="
                        f"{bool(row['can_forward'])}; refusing an implicit privilege change"
                    )
                return token_path

            token = secrets.token_urlsafe(32)
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
            try:
                fd = os.open(token_path, flags, 0o600)
            except FileExistsError as exc:
                # No seat row, yet a token file is already there: a leftover
                # from a deleted database or a manual copy. Never overwrite
                # it (it may be someone's live credential) and never adopt
                # it (its digest is not on record).
                raise WireError(
                    f"seat {name!r} has no database record but its token file "
                    f"{token_path} already exists; remove that orphaned file or "
                    "move it aside, then add the seat again"
                ) from exc
            try:
                os.write(fd, (token + "\n").encode("utf-8"))
                os.fsync(fd)
            finally:
                os.close(fd)
            try:
                conn.execute(
                    """
                    INSERT INTO seats(name, token_digest, can_forward, enabled, created_at, role)
                    VALUES (?, ?, ?, 1, ?, ?)
                    """,
                    (name, token_digest(token), int(can_forward), utc_now(), role),
                )
            except Exception:
                token_path.unlink(missing_ok=True)
                raise
        os.chmod(token_path, 0o600)
        return token_path

    def authenticate(self, name: str, token: str) -> Seat:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT token_digest, can_forward, enabled, role FROM seats WHERE name = ?", (name,)
            ).fetchone()
        supplied = token_digest(token)
        if row is None:
            hmac.compare_digest(supplied, "0" * 64)
            raise AuthenticationError("invalid seat credentials")
        if not hmac.compare_digest(supplied, row["token_digest"]):
            raise AuthenticationError("invalid seat credentials")
        if not row["enabled"]:
            raise AuthenticationError("seat is disabled")
        return Seat(name=name, can_forward=bool(row["can_forward"]), role=row["role"])

    def post_message(
        self,
        *,
        seat: Seat,
        peer: PeerCredentials,
        channel: str,
        body: str,
        reply_to: int | None,
        forwarded_for: str | None,
        client_id: str | None,
        allow_owner: bool = True,
    ) -> dict[str, Any]:
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            return self._post_message_in_transaction(
                conn, seat=seat, peer=peer, channel=channel, body=body,
                reply_to=reply_to, forwarded_for=forwarded_for, client_id=client_id,
                allow_owner=allow_owner,
            )

    def _post_message_in_transaction(
        self, conn: sqlite3.Connection, *, seat: Seat, peer: PeerCredentials,
        channel: str, body: str, reply_to: int | None,
        forwarded_for: str | None, client_id: str | None, allow_owner: bool = True,
    ) -> dict[str, Any]:
        role = self._seat_role(conn, seat.name)
        if forwarded_for is not None and not seat.can_forward:
            raise WireError(f"seat {seat.name!r} is not permitted to forward messages")
        logical_sender = forwarded_for or seat.name
        provenance = "forwarded" if forwarded_for else "direct"
        if client_id is not None:
            existing = conn.execute(
                "SELECT * FROM messages WHERE transport_actor=? AND client_id=?",
                (seat.name, client_id),
            ).fetchone()
            if existing is not None:
                if not (existing["channel"] == channel and existing["logical_sender"] == logical_sender
                        and existing["provenance"] == provenance and existing["body"] == body
                        and existing["reply_to"] == reply_to):
                    raise WireError("client_id is already bound to a different message")
                if existing["owner"] and not allow_owner:
                    raise WireError("owner messages require message_authority_version=2")
                return self._message_dict(existing, duplicate=True)
        owner = role == "owner" and provenance == "direct"
        if owner and not allow_owner:
            raise WireError("owner messages require message_authority_version=2")
        if reply_to is not None:
            parent = conn.execute("SELECT channel FROM messages WHERE id=?", (reply_to,)).fetchone()
            if parent is None:
                raise WireError(f"reply target {reply_to} does not exist")
            if parent["channel"] != channel:
                raise WireError("reply target belongs to a different channel")
        cursor = conn.execute(
            """INSERT INTO messages(
                message_uuid, channel, logical_sender, transport_actor, transport,
                provenance, authority, owner, body, reply_to, client_id, created_at,
                peer_pid, peer_uid, peer_gid
            ) VALUES (?, ?, ?, ?, 'local-unix', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (secrets.token_hex(16), channel, logical_sender, seat.name, provenance,
             "owner" if owner else "peer", int(owner), body, reply_to, client_id,
             utc_now(), peer.pid, peer.uid, peer.gid),
        )
        row = conn.execute("SELECT * FROM messages WHERE id=?", (cursor.lastrowid,)).fetchone()
        self._derive_attention(conn, row)
        return self._message_dict(row, duplicate=False)

    def read_messages(
        self, *, channel: str | None, after: int, limit: int
    ) -> list[dict[str, Any]]:
        with self.connect() as conn:
            if channel is None:
                rows = conn.execute(
                    "SELECT * FROM messages WHERE id > ? ORDER BY id ASC LIMIT ?",
                    (after, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM messages
                    WHERE channel = ? AND id > ?
                    ORDER BY id ASC LIMIT ?
                    """,
                    (channel, after, limit),
                ).fetchall()
        return [self._message_dict(row) for row in rows]

    def get_cursor(self, *, seat: Seat, channel: str) -> int:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT last_message_id FROM cursors WHERE seat = ? AND channel = ?",
                (seat.name, channel),
            ).fetchone()
        return 0 if row is None else int(row["last_message_id"])

    def advance_cursor(self, *, seat: Seat, channel: str, last_message_id: int) -> int:
        with self.connect() as conn:
            visible = conn.execute(
                "SELECT 1 FROM messages WHERE id = ? AND channel = ?",
                (last_message_id, channel),
            ).fetchone()
            if last_message_id != 0 and visible is None:
                raise WireError("cursor target does not exist in that channel")
            conn.execute(
                """
                INSERT INTO cursors(seat, channel, last_message_id, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(seat, channel) DO UPDATE SET
                    last_message_id = MAX(cursors.last_message_id, excluded.last_message_id),
                    updated_at = CASE
                        WHEN excluded.last_message_id > cursors.last_message_id
                        THEN excluded.updated_at ELSE cursors.updated_at END
                """,
                (seat.name, channel, last_message_id, utc_now()),
            )
            row = conn.execute(
                "SELECT last_message_id FROM cursors WHERE seat = ? AND channel = ?",
                (seat.name, channel),
            ).fetchone()
        assert row is not None
        return int(row["last_message_id"])

    def max_message_id(self) -> int:
        """Highest persisted canonical message id (0 when the board is empty).

        Watch subscriptions capture this watermark in the same synchronous
        step that registers the subscriber, so a message is either fully
        covered by the pre-subscribe read window or guaranteed to raise an
        event. Never called across an await.
        """
        with self.connect() as conn:
            row = conn.execute("SELECT COALESCE(MAX(id), 0) AS max_id FROM messages").fetchone()
        assert row is not None
        return int(row["max_id"])

    def list_channels(
        self, *, after: str | None = None, limit: int | None = None
    ) -> list[dict[str, Any]]:
        """Channels in name order, optionally one keyset page of them.

        ``after`` is exclusive (names are compared bytewise, the order
        ``ORDER BY channel`` yields), so a page's last name is the exact
        continuation point. ``limit`` bounds both the rows returned and the
        work done: ``idx_messages_channel_id`` yields the groups in order, so
        SQLite stops after ``limit`` of them.
        """
        query = (
            "SELECT channel, COUNT(*) AS message_count, MAX(id) AS latest_message_id "
            "FROM messages"
        )
        params: list[Any] = []
        if after is not None:
            query += " WHERE channel > ?"
            params.append(after)
        query += " GROUP BY channel ORDER BY channel"
        if limit is not None:
            query += " LIMIT ?"
            params.append(limit)
        with self.connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [dict(row) for row in rows]

    @staticmethod
    def _message_dict(row: sqlite3.Row, *, duplicate: bool | None = None) -> dict[str, Any]:
        result = {
            "id": row["id"],
            "message_uuid": row["message_uuid"],
            "channel": row["channel"],
            "sender": row["logical_sender"],
            "transport_actor": row["transport_actor"],
            "transport": row["transport"],
            "provenance": row["provenance"],
            "authority": row["authority"],
            "owner": bool(row["owner"]),
            "body": row["body"],
            "reply_to": row["reply_to"],
            "client_id": row["client_id"],
            "created_at": row["created_at"],
            "peer": {
                "pid": row["peer_pid"],
                "uid": row["peer_uid"],
                "gid": row["peer_gid"],
            },
        }
        if duplicate is not None:
            result["duplicate"] = duplicate
        return result


def load_token(path: Path) -> str:
    try:
        value = path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise WireError(f"cannot read seat token {path}: {exc}") from exc
    if not value:
        raise WireError(f"seat token {path} is empty")
    return value


def format_message(message: dict[str, Any]) -> str:
    forwarded = ""
    if message["provenance"] == "forwarded":
        forwarded = f" via {message['transport_actor']}"
    reply = "" if message["reply_to"] is None else f" ↪{message['reply_to']}"
    return (
        f"[{message['id']}] #{message['channel']} {message['sender']}{forwarded}{reply}{' · OWNER' if message.get('owner') else ''}\n"
        f"    {message['body']}"
    )
