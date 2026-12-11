"""Toolkit-independent socket service shared by Wire's human consoles."""
from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any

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
        client_id: str | None = None,
    ) -> dict[str, Any]:
        try:
            route = self.routes[route_key]
        except KeyError as exc:
            raise WireError(f"unsupported Clubhouse identity route: {route_key!r}") from exc
        payload: dict[str, Any] = {
            "op": "post",
            "channel": channel,
            "body": body,
            "client_id": client_id if client_id is not None else f"clubhouse:{uuid.uuid4()}",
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


    def read_page(self, channel: str, *, after: int = 0) -> dict[str, Any]:
        """One adaptive history page, without advancing the seat's cursor."""
        limit = 200
        while True:
            try:
                result = self._client(self.seat).request(
                    {"op": "read", "channel": channel, "after": after, "limit": limit}
                )
            except WireResponseTooLargeError:
                if limit == 1:
                    raise
                limit = max(1, limit // 2)
                continue
            rows = result["messages"]
            more = result.get("has_more", len(rows) == limit)
            if more and (not rows or rows[-1]["id"] <= after):
                raise WireError("history continuation made no progress")
            return {"messages": rows, "has_more": more}

    def task(self, task_id: str) -> dict[str, Any]:
        return self._client(self.seat).request({"op": "task_get", "task_id": task_id})["task"]

    def cancel_task(self, task_id: str, *, reason: str = "") -> dict[str, Any]:
        payload = {"op": "task_cancel", "task_id": task_id}
        if reason.strip():
            payload["reason"] = reason
        return self._client(self.seat).request(payload)["task"]

    def wake(self, **fields: Any) -> dict[str, Any]:
        return self._client(self.seat).wake(**fields)
