"""Attention events: the "second ping" for AIvengers Wire (WIRE-AUTONOMY-01).

Wire has two tiers of notification:

1. **Ordinary message** - stored, visible on the reader's next ordinary turn,
   wakes nothing and costs no inference. This module does not touch it.
2. **Attention** - a message that is addressed to a specific seat creates ONE
   durable attention event for that seat. Addressing is derived by the relay
   from authenticated, relay-stamped facts only; a post cannot request it:

   - ``direct``  - posted in the channel ``dm.<seat>`` by another seat;
   - ``reply``   - a reply to a message that ``<seat>`` authored directly;
   - ``mention`` - an ``@<seat>`` token naming an enabled seat in the body.

   The event is created inside the same transaction as the message, so a
   committed message can never lose its ping, and ``UNIQUE(target_seat,
   message_id)`` is the deduplication key. An idempotent post retry persists
   nothing new and therefore creates nothing new.

State-machine honesty contract (mirrors ``wake.py`` and SECURITY.md)::

    pending -> received -> processing -> completed | declined | failed
    pending | received -> expired        processing -> failed (lease lapsed)

- ``pending``    a durable event exists; no consumer has receipted it.
- ``received``   the target seat's consumer acknowledged the frame. This is a
                 TRANSPORT receipt, sent automatically, and proves nothing about
                 any model. It is never reported as processing.
- ``processing`` exactly one consumer atomically won the event and holds a
                 lease while it works. Nothing more is claimed.
- ``completed``  the consumer finished AND named a response message that the
                 relay verified exists, was authored by the target seat, sits
                 in the trigger's channel, is newer than the trigger and is a
                 direct reply to it (``reply_to`` = the trigger). It proves
                 that reply exists, not which model wrote it.
- ``declined``   the work was deliberately not done (policy cap, or the turn
                 produced no reply). Not a success.
- ``failed``     the turn errored, or the lease lapsed without an outcome (the
                 turn may or may not have posted). Unknown stays unknown.
- ``expired``    nobody began it before its TTL. A late consumer never answers
                 a stale ping.

Events are seat-scoped: a seat can only receipt, begin and finish events
addressed to itself, and can list (read-only) events its own messages caused.
No operation creates an event and no operation can set ``sender``,
``authority`` or ``owner``; the embedded message is the same canonical peer
envelope ``read`` returns (``authority=peer``, ``owner=false``).

Schema policy: one additive table, ``CREATE TABLE IF NOT EXISTS``,
``SCHEMA_VERSION`` unchanged, exactly like the wake tables - an older relay
ignores the table, so rolling the daemon back needs no restore.
"""

from __future__ import annotations

import math
import re
import secrets
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from .errors import WireError
from .wake import _begin_immediate, _iso_now, _parse_iso, _utc_now

if TYPE_CHECKING:  # pragma: no cover - annotations only, avoids a circular import
    from .storage import Seat

ATTENTION_REASONS = ("direct", "reply", "mention")
ATTENTION_STATES = (
    "pending",
    "received",
    "processing",
    "completed",
    "declined",
    "failed",
    "expired",
)
QUEUED_STATES = ("pending", "received")
FINISH_OUTCOMES = ("completed", "declined", "failed")

#: Channel prefix that makes every post by another seat a direct message.
DM_CHANNEL_PREFIX = "dm."

#: Most distinct seats one message can ping by mention (fan-out bound).
MAX_MENTIONS = 8

DEFAULT_LEASE_SECONDS = 600
MIN_LEASE_SECONDS = 30
MAX_LEASE_SECONDS = 3_600
MAX_ATTENTION_LIST_LIMIT = 50
#: SQLite INTEGER is signed 64-bit; a larger id cannot name any row.
MAX_SQLITE_INT = 2**63 - 1
MAX_NOTE_CHARS = 512
MAX_CONSUMER_CHARS = 64

_MENTION_RE = re.compile(
    r"(?<![A-Za-z0-9._%+@-])@([A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?)"
)
_CONSUMER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]*$")


@dataclass(frozen=True)
class AttentionPolicy:
    """Relay-enforced bounds. Durable: counters live in the table, so they
    survive restarts. They count BEGUN turns, whatever their outcome; they do not
    stop a seat's token holder from posting directly, which the seat token
    already authorizes.

    Replying to a reply is the normal shape of a conversation, so there is no
    ban on it. The bounds are conversation-length and rate: at most
    ``max_thread_replies`` begun turns by one seat inside a single reply chain
    (the ``max_chain_walk`` most recent ancestors of the trigger; a fresh
    top-level ping or any human-started thread starts a new chain), and
    ``max_turns_per_hour`` / ``max_turns_per_day`` begun turns per seat. Spend
    is therefore bounded by turns x the consumer's per-turn cap.
    """

    ttl_seconds: int = 86_400
    max_turns_per_hour: int = 12
    max_turns_per_day: int = 60
    max_thread_replies: int = 8
    max_chain_walk: int = 64


ATTENTION_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS wire_attention (
    attention_id TEXT PRIMARY KEY,
    target_seat TEXT NOT NULL REFERENCES seats(name),
    message_id INTEGER NOT NULL REFERENCES messages(id),
    reason TEXT NOT NULL CHECK (reason IN ('direct', 'reply', 'mention')),
    state TEXT NOT NULL CHECK (state IN (
        'pending', 'received', 'processing',
        'completed', 'declined', 'failed', 'expired')),
    created_at TEXT NOT NULL,
    ttl_expires_at TEXT NOT NULL,
    received_at TEXT,
    begun_at TEXT,
    consumer TEXT,
    lease_expires_at TEXT,
    finished_at TEXT,
    response_message_id INTEGER REFERENCES messages(id),
    outcome_note TEXT,
    UNIQUE (target_seat, message_id)
);

CREATE INDEX IF NOT EXISTS idx_wire_attention_queue
    ON wire_attention(target_seat, state, message_id);
CREATE INDEX IF NOT EXISTS idx_wire_attention_begun
    ON wire_attention(target_seat, begun_at);
CREATE INDEX IF NOT EXISTS idx_wire_attention_response
    ON wire_attention(target_seat, response_message_id);
CREATE INDEX IF NOT EXISTS idx_wire_attention_ttl
    ON wire_attention(state, ttl_expires_at);
CREATE INDEX IF NOT EXISTS idx_wire_attention_lease
    ON wire_attention(state, lease_expires_at);
"""


def _stamp(moment: datetime) -> str:
    return moment.isoformat(timespec="microseconds").replace("+00:00", "Z")


def find_mentions(body: str) -> list[str]:
    """Distinct lowercase ``@name`` tokens in ``body``, in order of appearance.

    A token must not be glued to a preceding word character, dot, ``%``, ``+``,
    ``-`` or ``@`` (so addresses like ``me@alice.example`` name no seat), and
    trailing punctuation is not part of the name (``@alice.`` -> ``alice``).
    Candidates still have to match an enabled seat before they ping anyone.
    """
    seen: dict[str, None] = {}
    for match in _MENTION_RE.finditer(body):
        seen.setdefault(match.group(1).lower())
    return list(seen)


def _attention_dict(row: sqlite3.Row, message: dict[str, Any] | None) -> dict[str, Any]:
    result = {
        "attention_id": row["attention_id"],
        "target_seat": row["target_seat"],
        "message_id": row["message_id"],
        "reason": row["reason"],
        "state": row["state"],
        "created_at": row["created_at"],
        "ttl_expires_at": row["ttl_expires_at"],
        "received_at": row["received_at"],
        "begun_at": row["begun_at"],
        "consumer": row["consumer"],
        "lease_expires_at": row["lease_expires_at"],
        "finished_at": row["finished_at"],
        "response_message_id": row["response_message_id"],
        "outcome_note": row["outcome_note"],
    }
    result["message"] = message
    return result


def _validated_note(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise WireError("note must be a string")
    value = value.strip()
    if not value:
        return None
    return value[:MAX_NOTE_CHARS]


def _validated_consumer(value: Any) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > MAX_CONSUMER_CHARS
        or not _CONSUMER_RE.fullmatch(value)
    ):
        raise WireError(
            f"consumer must be 1-{MAX_CONSUMER_CHARS} letters, digits, dots, dashes, "
            "colons or underscores"
        )
    return value


def _validated_attention_id(value: Any) -> str:
    if not isinstance(value, str) or not value or len(value) > 64:
        raise WireError("attention_id must be a non-empty string up to 64 characters")
    return value


class AttentionStoreMixin:
    """Attention storage for :class:`~aivengers_wire.storage.WireStore`.

    ``self.attention_policy`` is set by ``WireStore.__init__``. Every mutating
    method runs its read-check-write sequence inside ``BEGIN IMMEDIATE`` so two
    consumers racing for one event are serialized and exactly one wins.
    """

    attention_policy: AttentionPolicy

    def initialize_attention_tables(self, conn: sqlite3.Connection) -> None:
        conn.executescript(ATTENTION_SCHEMA_SQL)

    # ── creation: called by post_message inside its own transaction ───────

    def _derive_attention(self, conn: sqlite3.Connection, message: sqlite3.Row) -> None:
        """Create at most one attention event per addressed seat (deduplicated).

        Only relay-stamped columns decide who is addressed: the channel, the
        authenticated ``reply_to`` parent's direct author, and ``@seat`` tokens
        that name an enabled seat. The author never pings themselves.
        """
        authors = {message["transport_actor"], message["logical_sender"]}
        targets: dict[str, str] = {}

        channel = message["channel"]
        if channel.startswith(DM_CHANNEL_PREFIX):
            targets[channel[len(DM_CHANNEL_PREFIX):]] = "direct"

        if message["reply_to"] is not None:
            parent = conn.execute(
                "SELECT transport_actor, provenance FROM messages WHERE id = ?",
                (message["reply_to"],),
            ).fetchone()
            # A forwarded parent's transport_actor is the gateway, not the
            # party being answered, so it is never pinged by a reply.
            if parent is not None and parent["provenance"] == "direct":
                targets.setdefault(parent["transport_actor"], "reply")

        mentioned = find_mentions(message["body"])
        if not targets and not mentioned:
            return
        enabled = {
            row["name"] for row in conn.execute("SELECT name FROM seats WHERE enabled = 1")
        }
        counted = 0
        for name in mentioned:
            # A name that adds no target (not a seat, the author, or already
            # addressed by the channel or the reply) does not use the bound up.
            if name not in enabled or name in authors or name in targets:
                continue
            targets[name] = "mention"
            counted += 1
            if counted >= MAX_MENTIONS:
                break

        created = _iso_now()
        ttl = _stamp(created + timedelta(seconds=self.attention_policy.ttl_seconds))
        for target, reason in targets.items():
            if target in authors or target not in enabled:
                continue
            conn.execute(
                """
                INSERT OR IGNORE INTO wire_attention(
                    attention_id, target_seat, message_id, reason, state,
                    created_at, ttl_expires_at
                ) VALUES (?, ?, ?, ?, 'pending', ?, ?)
                """,
                (
                    secrets.token_hex(12),
                    target,
                    message["id"],
                    reason,
                    _stamp(created),
                    ttl,
                ),
            )

    # ── reads ─────────────────────────────────────────────────────────────

    def _expire_attention(self, conn: sqlite3.Connection, now: str) -> None:
        conn.execute(
            """
            UPDATE wire_attention
            SET state = 'expired', finished_at = ?,
                outcome_note = 'ttl elapsed before any consumer began it'
            WHERE state IN ('pending', 'received') AND ttl_expires_at <= ?
            """,
            (now, now),
        )
        conn.execute(
            """
            UPDATE wire_attention
            SET state = 'failed', finished_at = ?,
                outcome_note = 'lease lapsed without an outcome; the turn may or may not have posted'
            WHERE state = 'processing' AND lease_expires_at <= ?
            """,
            (now, now),
        )

    def _embed(self, conn: sqlite3.Connection, rows: list[sqlite3.Row]) -> list[dict[str, Any]]:
        if not rows:
            return []
        ids = sorted({row["message_id"] for row in rows})
        placeholders = ",".join("?" for _ in ids)
        messages = {
            row["id"]: self._message_dict(row)
            for row in conn.execute(
                f"SELECT * FROM messages WHERE id IN ({placeholders})", ids
            )
        }
        return [_attention_dict(row, messages.get(row["message_id"])) for row in rows]

    def attention_for_message(self, message_id: int) -> list[dict[str, Any]]:
        """Events created by one message (used to ring the live watchers)."""
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM wire_attention WHERE message_id = ? ORDER BY target_seat",
                (message_id,),
            ).fetchall()
            return self._embed(conn, rows)

    def list_attention(
        self,
        *,
        seat: str,
        states: list[str] | None = None,
        limit: int = MAX_ATTENTION_LIST_LIMIT,
        after_message_id: int = 0,
        scope: str = "target",
        include_sentinel: bool = False,
        after_target_seat: str | None = None,
    ) -> list[dict[str, Any]]:
        """Events addressed to ``seat`` (scope ``target``) or caused by ``seat``'s
        own messages (scope ``sent``), oldest message first.

        Pages are keyset pages over ``(message_id, target_seat)``: one message
        can address several seats, so ``after_message_id`` alone could land
        between two events of the same message. Pass ``after_target_seat`` with
        ``after_message_id`` (both come back in ``next_after``) to continue.
        """
        if scope not in ("target", "sent"):
            raise WireError("scope must be 'target' or 'sent'")
        if states is not None:
            if not isinstance(states, list) or not states:
                raise WireError("states must be a non-empty list when present")
            for state in states:
                if state not in ATTENTION_STATES:
                    raise WireError(f"unknown attention state: {state!r}")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise WireError("limit must be a positive integer")
        if limit > MAX_ATTENTION_LIST_LIMIT:
            raise WireError(f"limit must not exceed {MAX_ATTENTION_LIST_LIMIT}")
        if (
            isinstance(after_message_id, bool)
            or not isinstance(after_message_id, int)
            or not 0 <= after_message_id <= MAX_SQLITE_INT
        ):
            raise WireError("after_message_id must be a non-negative 64-bit integer")
        if after_target_seat is not None and not isinstance(after_target_seat, str):
            raise WireError("after_target_seat must be a string when present")
        with self.connect() as conn:
            _begin_immediate(conn)
            self._expire_attention(conn, _utc_now())
            if after_target_seat is None:
                clauses = ["a.message_id > ?"]
                params: list[Any] = [after_message_id]
            else:
                clauses = ["(a.message_id > ? OR (a.message_id = ? AND a.target_seat > ?))"]
                params = [after_message_id, after_message_id, after_target_seat]
            if scope == "target":
                clauses.append("a.target_seat = ?")
            else:
                clauses.append("m.transport_actor = ?")
            params.append(seat)
            if states is not None:
                clauses.append("a.state IN (" + ",".join("?" for _ in states) + ")")
                params.extend(states)
            params.append(limit + (1 if include_sentinel else 0))
            rows = conn.execute(
                f"""
                SELECT a.* FROM wire_attention a
                JOIN messages m ON m.id = a.message_id
                WHERE {' AND '.join(clauses)}
                ORDER BY a.message_id ASC, a.target_seat ASC
                LIMIT ?
                """,
                params,
            ).fetchall()
            events = self._embed(conn, rows)
            if scope == "sent":
                # A sender's receipt is about the outcome, not about the
                # consumer's identity or lease.
                for event in events:
                    event["consumer"] = None
                    event["lease_expires_at"] = None
            return events

    # ── transitions ───────────────────────────────────────────────────────

    def _owned_attention(
        self, conn: sqlite3.Connection, seat: "Seat", attention_id: Any
    ) -> sqlite3.Row:
        attention_id = _validated_attention_id(attention_id)
        row = conn.execute(
            "SELECT * FROM wire_attention WHERE attention_id = ?", (attention_id,)
        ).fetchone()
        # One message for "missing" and "someone else's", so ids cannot be probed.
        if row is None or row["target_seat"] != seat.name:
            raise WireError("unknown attention event")
        return row

    def _attention_view(self, conn: sqlite3.Connection, attention_id: str) -> dict[str, Any]:
        row = conn.execute(
            "SELECT * FROM wire_attention WHERE attention_id = ?", (attention_id,)
        ).fetchone()
        assert row is not None
        return self._embed(conn, [row])[0]

    def acknowledge_attention(self, *, seat: "Seat", attention_id: str) -> dict[str, Any]:
        """Record the consumer's TRANSPORT receipt: pending -> received.

        Idempotent. Any other state is returned unchanged and truthfully: an
        ack never resurrects an expired event and never implies processing.
        """
        with self.connect() as conn:
            _begin_immediate(conn)
            self._expire_attention(conn, _utc_now())
            row = self._owned_attention(conn, seat, attention_id)
            if row["state"] == "pending":
                conn.execute(
                    "UPDATE wire_attention SET state = 'received', received_at = ? "
                    "WHERE attention_id = ?",
                    (_utc_now(), row["attention_id"]),
                )
            return self._attention_view(conn, row["attention_id"])

    def _autonomous_depth(self, conn: sqlite3.Connection, seat: str, message_id: int) -> int:
        """Turns ``seat`` has begun on earlier messages of the trigger's reply chain.

        Counted whatever the outcome (completed, failed, declined): a turn
        whose reply was posted but whose finish was lost or refused still sits
        in the chain. The trigger being asked about is not yet begun, so it is
        not counted. The walk covers at most ``max_chain_walk`` ancestors.
        """
        depth = 0
        current: int | None = message_id
        for _ in range(self.attention_policy.max_chain_walk):
            if current is None:
                break
            if conn.execute(
                "SELECT 1 FROM wire_attention WHERE target_seat = ? "
                "AND message_id = ? AND begun_at IS NOT NULL",
                (seat, current),
            ).fetchone():
                depth += 1
            parent = conn.execute(
                "SELECT reply_to FROM messages WHERE id = ?", (current,)
            ).fetchone()
            current = None if parent is None else parent["reply_to"]
        return depth

    def begin_attention(
        self,
        *,
        seat: "Seat",
        attention_id: str,
        consumer: Any,
        lease_seconds: Any = None,
    ) -> dict[str, Any]:
        """Atomically win an event and start its lease.

        Returns ``{"attention", "begun", "refusal", "retry_after_seconds"}``.
        A refusal is data, not an exception, so a polling consumer can back off:
        ``rate_limited`` leaves the event queued, ``thread_cap`` declines it,
        and any non-queued state (``state_<name>``) means someone else, or time,
        already settled it.
        """
        consumer = _validated_consumer(consumer)
        if lease_seconds is None:
            lease = DEFAULT_LEASE_SECONDS
        elif (
            isinstance(lease_seconds, bool)
            or not isinstance(lease_seconds, int)
            or not MIN_LEASE_SECONDS <= lease_seconds <= MAX_LEASE_SECONDS
        ):
            raise WireError(
                f"lease_seconds must be an integer from {MIN_LEASE_SECONDS} "
                f"to {MAX_LEASE_SECONDS}"
            )
        else:
            lease = lease_seconds
        policy = self.attention_policy
        with self.connect() as conn:
            _begin_immediate(conn)
            now = _iso_now()
            self._expire_attention(conn, _stamp(now))
            row = self._owned_attention(conn, seat, attention_id)

            def outcome(
                begun: bool, refusal: str | None = None, retry: int | None = None
            ) -> dict[str, Any]:
                return {
                    "attention": self._attention_view(conn, row["attention_id"]),
                    "begun": begun,
                    "refusal": refusal,
                    "retry_after_seconds": retry,
                }

            if row["state"] not in QUEUED_STATES:
                return outcome(False, f"state_{row['state']}")

            if self._autonomous_depth(conn, seat.name, row["message_id"]) >= (
                policy.max_thread_replies
            ):
                conn.execute(
                    "UPDATE wire_attention SET state = 'declined', finished_at = ?, "
                    "outcome_note = ? WHERE attention_id = ?",
                    (
                        _stamp(now),
                        f"thread cap: {policy.max_thread_replies} turns "
                        "already began in this reply chain",
                        row["attention_id"],
                    ),
                )
                return outcome(False, "thread_cap")

            for window, cap in (
                (timedelta(hours=1), policy.max_turns_per_hour),
                (timedelta(days=1), policy.max_turns_per_day),
            ):
                begun_times = [
                    r["begun_at"]
                    for r in conn.execute(
                        "SELECT begun_at FROM wire_attention WHERE target_seat = ? "
                        "AND begun_at >= ? ORDER BY begun_at ASC",
                        (seat.name, _stamp(now - window)),
                    )
                ]
                if len(begun_times) >= cap:
                    frees_at = _parse_iso(begun_times[len(begun_times) - cap]) + window
                    wait = max(1, math.ceil((frees_at - now).total_seconds()))
                    return outcome(False, "rate_limited", wait)

            won = conn.execute(
                """
                UPDATE wire_attention
                SET state = 'processing', begun_at = ?, consumer = ?,
                    lease_expires_at = ?,
                    received_at = COALESCE(received_at, ?)
                WHERE attention_id = ? AND state IN ('pending', 'received')
                """,
                (
                    _stamp(now),
                    consumer,
                    _stamp(now + timedelta(seconds=lease)),
                    _stamp(now),
                    row["attention_id"],
                ),
            )
            if won.rowcount != 1:  # the transaction lock makes this unreachable; fail closed anyway
                raise WireError("attention event changed state while it was being begun")
            return outcome(True)

    def finish_attention(
        self,
        *,
        seat: "Seat",
        attention_id: str,
        consumer: Any,
        outcome: Any,
        response_message_id: Any = None,
        note: Any = None,
    ) -> dict[str, Any]:
        """Record the consumer's outcome for an event it is processing.

        Fenced twice: the event must still be ``processing`` (a lapsed lease
        has already made it ``failed``) and ``consumer`` must be the one that
        began it. ``completed`` needs a response message the relay can see.
        """
        consumer = _validated_consumer(consumer)
        if outcome not in FINISH_OUTCOMES:
            raise WireError(f"outcome must be one of {', '.join(FINISH_OUTCOMES)}")
        note = _validated_note(note)
        with self.connect() as conn:
            _begin_immediate(conn)
            self._expire_attention(conn, _utc_now())
            row = self._owned_attention(conn, seat, attention_id)
            if row["state"] != "processing":
                raise WireError(
                    f"attention event is {row['state']}, not processing; "
                    "an outcome can only be recorded while the lease is held"
                )
            if row["consumer"] != consumer:
                raise WireError("attention event is held by a different consumer")
            response_id: int | None = None
            if outcome == "completed":
                if (
                    isinstance(response_message_id, bool)
                    or not isinstance(response_message_id, int)
                    or not 0 < response_message_id <= MAX_SQLITE_INT
                ):
                    raise WireError("completed requires response_message_id")
                trigger = conn.execute(
                    "SELECT id, channel FROM messages WHERE id = ?", (row["message_id"],)
                ).fetchone()
                reply = conn.execute(
                    "SELECT id, channel, transport_actor, provenance, reply_to "
                    "FROM messages WHERE id = ?",
                    (response_message_id,),
                ).fetchone()
                if reply is None:
                    raise WireError("response message does not exist")
                if reply["transport_actor"] != seat.name or reply["provenance"] != "direct":
                    # A message this seat merely forwarded for someone else is
                    # not its own answer.
                    raise WireError("response message was not authored by this seat")
                if trigger is None or reply["channel"] != trigger["channel"]:
                    raise WireError("response message is not in the trigger's channel")
                if reply["id"] <= trigger["id"]:
                    raise WireError("response message predates the trigger")
                if reply["reply_to"] != trigger["id"]:
                    raise WireError("response message is not a reply to the trigger")
                response_id = response_message_id
            elif response_message_id is not None:
                raise WireError("response_message_id is only valid for a completed outcome")
            conn.execute(
                """
                UPDATE wire_attention
                SET state = ?, finished_at = ?, response_message_id = ?, outcome_note = ?
                WHERE attention_id = ?
                """,
                (outcome, _utc_now(), response_id, note, row["attention_id"]),
            )
            return self._attention_view(conn, row["attention_id"])
