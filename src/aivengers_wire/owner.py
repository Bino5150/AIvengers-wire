"""Locally configured human authority and explicit, offline schema migration."""
from __future__ import annotations

import os
from contextlib import closing
from pathlib import Path
import sqlite3
from typing import Any

from .errors import WireError

OWNER_SCHEMA_VERSION = 2
SEAT_ROLES = ("peer", "owner")


def message_table_sql(name: str) -> str:
    # Both names are internal constants, never SQL supplied by a client.
    assert name in ("messages", "messages_owner_new")
    return f"""CREATE TABLE IF NOT EXISTS {name} (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        message_uuid TEXT NOT NULL UNIQUE,
        channel TEXT NOT NULL,
        logical_sender TEXT NOT NULL,
        transport_actor TEXT NOT NULL,
        transport TEXT NOT NULL CHECK (transport = 'local-unix'),
        provenance TEXT NOT NULL CHECK (provenance IN ('direct', 'forwarded')),
        authority TEXT NOT NULL CHECK (authority IN ('peer', 'owner')),
        owner INTEGER NOT NULL CHECK (owner IN (0, 1)),
        body TEXT NOT NULL,
        reply_to INTEGER REFERENCES messages(id),
        client_id TEXT,
        created_at TEXT NOT NULL,
        peer_pid INTEGER NOT NULL,
        peer_uid INTEGER NOT NULL,
        peer_gid INTEGER NOT NULL,
        CHECK ((authority = 'peer' AND owner = 0) OR
               (authority = 'owner' AND owner = 1 AND provenance = 'direct'
                AND logical_sender = transport_actor))
    )"""


class OwnerStoreMixin:
    def _state_schema_version(self) -> int | None:
        if not self.db_path.exists() or self.db_path.stat().st_size == 0:
            return None
        try:
            with closing(sqlite3.connect(self.db_path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
                row = db.execute("SELECT value FROM metadata WHERE key='schema_version'").fetchone()
            if row is None:
                raise WireError("Wire schema metadata is missing")
            return int(row[0])
        except (sqlite3.Error, ValueError) as exc:
            raise WireError("cannot read Wire schema metadata") from exc

    def migrate_owner_schema(self, *, backup_path: Path) -> dict[str, Any]:
        """Rehearsable v1→v2 migration; never called implicitly by startup.

        The caller must stop the relay. A separate read connection takes the
        SQLite backup while our write reservation excludes concurrent writers.
        All schema/data edits then commit together; the backup is kept on error.
        """
        version = self._state_schema_version()
        if version == OWNER_SCHEMA_VERSION:
            return {"status": "already_current", "schema_version": version}
        if version != 1:
            raise WireError(f"cannot migrate schema {version!r}; expected version 1")
        if self.socket_path.exists() or self.socket_path.is_symlink():
            raise WireError("stop the relay before offline owner-schema migration")
        backup_path = Path(backup_path)
        db = sqlite3.connect(self.db_path, timeout=5, isolation_level=None)
        try:
            db.execute("PRAGMA foreign_keys=OFF")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            actual = db.execute("SELECT value FROM metadata WHERE key='schema_version'").fetchone()
            if actual is None or actual[0] != "1":
                raise WireError("schema changed before migration; inspect the current state")
            try:
                fd = os.open(backup_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except OSError as exc:
                raise WireError(f"cannot create a new migration backup at {backup_path}: {exc}") from exc
            os.close(fd)
            with closing(sqlite3.connect(self.db_path.resolve().as_uri() + "?mode=ro", uri=True)) as source:
                with closing(sqlite3.connect(backup_path)) as destination:
                    source.backup(destination)
            columns = [row[1] for row in db.execute("PRAGMA table_info(messages)")]
            expected = ["id", "message_uuid", "channel", "logical_sender", "transport_actor",
                        "transport", "provenance", "authority", "owner", "body", "reply_to",
                        "client_id", "created_at", "peer_pid", "peer_uid", "peer_gid"]
            if columns != expected:
                raise WireError("unexpected v1 message columns; migration left state unchanged")
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='messages_owner_new'").fetchone():
                raise WireError("migration scratch table already exists; inspect state before proceeding")
            objects = db.execute("SELECT sql FROM sqlite_master WHERE tbl_name='messages' "
                                 "AND type IN ('index','trigger') AND sql IS NOT NULL").fetchall()
            sequence = db.execute("SELECT seq FROM sqlite_sequence WHERE name='messages'").fetchone()
            db.execute(message_table_sql("messages_owner_new"))
            names = ",".join(columns)
            db.execute(f"INSERT INTO messages_owner_new({names}) SELECT {names} FROM messages")
            # Do not rename the old parent: child FK names must remain messages.
            db.execute("DROP TABLE messages")
            db.execute("ALTER TABLE messages_owner_new RENAME TO messages")
            for (sql,) in objects:
                db.execute(sql)
            db.execute("DELETE FROM sqlite_sequence WHERE name='messages'")
            if sequence is not None:
                db.execute("INSERT INTO sqlite_sequence(name,seq) VALUES ('messages',?)", sequence)
            db.execute("ALTER TABLE seats ADD COLUMN role TEXT NOT NULL DEFAULT 'peer' "
                       "CHECK (role IN ('peer','owner'))")
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='wire_tasks'").fetchone():
                db.execute("ALTER TABLE wire_tasks ADD COLUMN owner_source_message_id INTEGER REFERENCES messages(id)")
                db.execute("ALTER TABLE wire_tasks ADD COLUMN assigned_to TEXT REFERENCES seats(name)")
                db.execute("ALTER TABLE wire_tasks ADD COLUMN reviewer TEXT REFERENCES seats(name)")
            else:
                # Earlier v1 relays predate the additive W0 tables. Execute
                # statements individually: executescript would commit our txn.
                from .wake import WAKE_SCHEMA_SQL
                for statement in WAKE_SCHEMA_SQL.split(";"):
                    if statement.strip():
                        db.execute(statement)
            db.execute("UPDATE metadata SET value='2' WHERE key='schema_version'")
            self._verify_owner_migration(db)
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()
        return {"status": "migrated", "schema_version": 2, "backup": str(backup_path)}

    @staticmethod
    def _verify_owner_migration(db: sqlite3.Connection) -> None:
        if db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise WireError("migration integrity check failed")
        if db.execute("PRAGMA foreign_key_check").fetchall():
            raise WireError("migration foreign-key check failed")

    @staticmethod
    def _seat_role(db: sqlite3.Connection, name: str) -> str:
        row = db.execute("SELECT role,enabled FROM seats WHERE name=?", (name,)).fetchone()
        if row is None or not row[1]:
            raise WireError("seat is missing or disabled")
        return row[0]

    def set_seat_role(self, name: str, role: str) -> dict[str, Any]:
        if role not in SEAT_ROLES:
            raise WireError("seat role must be peer or owner")
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            self._seat_role(db, name)
            db.execute("UPDATE seats SET role=? WHERE name=?", (role, name))
        return {"seat": name, "role": role}

    def issue_task(self, *, seat, peer, task_id: str, channel: str, title: str,
                   body: str, scope: dict | None = None, assigned_to: str | None = None,
                   reviewer: str | None = None) -> dict[str, Any]:
        """Publish the owner's instruction and durable grant in one transaction.

        task_id is the retry key. Assignment routes the existing addressed
        attention ping; no second queue, spending guard or scheduler is added.
        """
        import hashlib
        import json
        from .protocol import validate_body, validate_name
        from .wake import _task_dict, _validated_task_ref, _utc_now

        task_id = _validated_task_ref(task_id)
        channel = validate_name(channel, field="channel")
        if not isinstance(title, str) or not title.strip():
            raise WireError("title must be a non-empty string")
        validate_body(body)
        if scope is not None and not isinstance(scope, dict):
            raise WireError("scope must be a JSON object")
        try:
            scope_text = None if scope is None else json.dumps(scope, ensure_ascii=False, sort_keys=True, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise WireError("scope must contain finite JSON values") from exc
        for value, field in ((assigned_to, "assigned_to"), (reviewer, "reviewer")):
            if value is not None:
                validate_name(value, field=field)
        card = f"Task {task_id}: {title}\n\n{body}"
        if assigned_to is not None:
            card += f"\n\nAssigned: @{assigned_to}"
        if reviewer is not None:
            card += f"\nReviewer: {reviewer}"
        validate_body(card)
        key = "owner-task-" + hashlib.sha256((seat.name + "\0" + task_id).encode()).hexdigest()
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            role = self._seat_role(db, seat.name)
            old = db.execute("SELECT * FROM wire_tasks WHERE task_id=?", (task_id,)).fetchone()
            if old is not None:
                source = db.execute("SELECT * FROM messages WHERE id=?", (old["owner_source_message_id"],)).fetchone()
                matches = (source is not None and source["owner"] == 1
                           and source["transport_actor"] == seat.name and source["provenance"] == "direct"
                           and source["channel"] == channel and source["body"] == card
                           and old["title"] == title and old["scope"] == scope_text
                           and old["assigned_to"] == assigned_to and old["reviewer"] == reviewer)
                if not matches:
                    raise WireError("task_id is already bound to a different task")
                return {"task": _task_dict(old), "message": self._message_dict(source, duplicate=True)}
            if role != "owner":
                raise WireError("only a locally configured owner seat can issue tasks")
            for value in (assigned_to, reviewer):
                if value is not None:
                    self._seat_role(db, value)
            message = self._post_message_in_transaction(
                db, seat=seat, peer=peer, channel=channel, body=card,
                reply_to=None, forwarded_for=None, client_id=key,
            )
            if not message["owner"] or message["provenance"] != "direct":
                raise WireError("task source must be a direct owner instruction")
            db.execute(
                """INSERT INTO wire_tasks(task_id,title,scope,owner_granted,created_by,created_at,
                   state,owner_source_message_id,assigned_to,reviewer)
                   VALUES (?,?,?,1,?,?,'open',?,?,?)""",
                (task_id,title,scope_text,seat.name,_utc_now(),message["id"],assigned_to,reviewer),
            )
            row = db.execute("SELECT * FROM wire_tasks WHERE task_id=?", (task_id,)).fetchone()
            return {"task": _task_dict(row), "message": message}
