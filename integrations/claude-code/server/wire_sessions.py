"""Local operator enrollment of native Claude sessions; contains no credentials.

This is configuration, not a task queue. Enrollment never creates a seat or
changes its token. Legacy environment configuration stays messaging-only.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import json
import os
from pathlib import Path
import re
import sys
import tempfile

SESSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
SEAT = re.compile(r"[a-z0-9](?:[a-z0-9._-]{0,62}[a-z0-9])?\Z")


class BindingError(ValueError):
    pass


@dataclass(frozen=True)
class Binding:
    seat: str
    token_file: Path | None
    source: str
    wake: bool = False
    wake_after_message_id: int = 0


def state_dir() -> Path:
    explicit = os.environ.get("AIVENGERS_WIRE_STATE_DIR")
    return Path(explicit) if explicit else Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state") / "aivengers-wire"


def validate_session(session: str | None) -> str:
    if not isinstance(session, str) or SESSION.fullmatch(session) is None:
        raise BindingError("native Claude session identity is missing or invalid")
    return session


def validate_wake_cutoff(value: int) -> int:
    if type(value) is not int or not 0 <= value <= 2 ** 63 - 1:
        raise BindingError("Wake cutoff must be a non-negative 64-bit message id")
    return value


def read_registry(root: Path) -> dict:
    path = root / "claude-sessions.json"
    if not path.exists():
        return {"version": 1, "bindings": {}}
    try:
        data = json.loads(path.read_text())
        if set(data) != {"version", "bindings"} or type(data["version"]) is not int or data["version"] != 1 or not isinstance(data["bindings"], dict):
            raise ValueError()
        seats = set()
        for session, entry in data["bindings"].items():
            validate_session(session)
            if not isinstance(entry, dict) or set(entry) - {"seat", "wake", "token_file", "wake_after_message_id"} or not SEAT.fullmatch(entry.get("seat", "")) or type(entry.get("wake")) is not bool:
                raise ValueError()
            if entry["seat"] in seats:
                raise ValueError()
            seats.add(entry["seat"])
            validate_wake_cutoff(entry.get("wake_after_message_id", 0))
            if "token_file" in entry and (not isinstance(entry["token_file"], str) or not Path(entry["token_file"]).is_absolute()):
                raise ValueError()
        return data
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise BindingError("Claude session enrollment is unreadable or invalid; repair it with the local enrollment command") from exc


def resolve(root: Path, session: str | None) -> Binding:
    entry = read_registry(root)["bindings"].get(session or "")
    if entry is not None:
        token = entry.get("token_file")
        return Binding(entry["seat"], Path(token) if token else None, "native_session",
                       entry["wake"], entry.get("wake_after_message_id", 0))
    if os.environ.get("AIVENGERS_WIRE_REQUIRE_ENROLLMENT") == "1":
        validate_session(session)
        raise BindingError("this native Claude session is not enrolled; enroll it locally before using Wire")
    seat = os.environ.get("AIVENGERS_WIRE_SEAT", "")
    if not SEAT.fullmatch(seat):
        raise BindingError("set AIVENGERS_WIRE_SEAT or enroll this native Claude session")
    token = os.environ.get("AIVENGERS_WIRE_TOKEN_FILE")
    return Binding(seat, Path(token).expanduser().resolve() if token else None, "legacy_environment")


@contextmanager
def locked(root: Path):
    # The operator chooses an already initialized state directory. Never create
    # an accidental second Wire installation as an enrollment side effect.
    if not root.is_dir() or not (root / "wire.db").is_file():
        raise BindingError("use the absolute path of an initialized Wire state directory")
    fd = os.open(root / "claude-sessions.lock", os.O_CREAT | os.O_RDWR, 0o600)
    with os.fdopen(fd, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def atomic_json(path: Path, data: dict) -> None:
    fd, name = tempfile.mkstemp(prefix=".wire-", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(data, stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def enroll(root: Path, session: str, seat: str, *, wake: bool = False,
           replace: bool = False, token_file: str | None = None,
           wake_after_message_id: int | None = None) -> None:
    validate_session(session)
    if wake_after_message_id is not None:
        validate_wake_cutoff(wake_after_message_id)
    if not SEAT.fullmatch(seat) or type(wake) is not bool:
        raise BindingError("invalid seat or Wake setting")
    token = Path(token_file) if token_file else root / "seats" / (seat + ".token")
    if not token.is_absolute() or not token.is_file():
        raise BindingError("the selected seat credential file must already exist at an absolute path")
    with locked(root):
        data = read_registry(root)
        owners = [key for key, value in data["bindings"].items() if value["seat"] == seat and key != session]
        prior = data["bindings"].get(session)
        if (owners or (prior and prior["seat"] != seat)) and not replace:
            raise BindingError("seat or session is already enrolled; use --replace to explicitly transfer its binding")
        for key in owners:
            del data["bindings"][key]
        entry = {"seat": seat, "wake": wake}
        if wake_after_message_id is not None:
            entry["wake_after_message_id"] = wake_after_message_id
        elif prior and prior["seat"] == seat and "wake_after_message_id" in prior:
            entry["wake_after_message_id"] = prior["wake_after_message_id"]
        if token_file:
            entry["token_file"] = str(token)
        data["bindings"][session] = entry
        atomic_json(root / "claude-sessions.json", data)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", required=True, type=Path)
    subs = parser.add_subparsers(dest="command", required=True)
    add = subs.add_parser("enroll")
    add.add_argument("--session", required=True)
    add.add_argument("--seat", required=True)
    add.add_argument("--wake", action="store_true", help="allow addressed Wake turns for this session")
    add.add_argument("--wake-after-message-id", type=int,
                     help="wake only for messages newer than this reviewed activation watermark; preserves old receipts")
    add.add_argument("--replace", action="store_true")
    add.add_argument("--token-file")
    subs.add_parser("list")
    remove = subs.add_parser("remove")
    remove.add_argument("--session", required=True)
    args = parser.parse_args()
    try:
        if not args.state_dir.is_absolute():
            raise BindingError("--state-dir must be absolute")
        if args.command == "enroll":
            enroll(args.state_dir, args.session, args.seat, wake=args.wake, replace=args.replace, token_file=args.token_file,
                   wake_after_message_id=args.wake_after_message_id)
        elif args.command == "remove":
            validate_session(args.session)
            with locked(args.state_dir):
                data = read_registry(args.state_dir)
                data["bindings"].pop(args.session, None)
                atomic_json(args.state_dir / "claude-sessions.json", data)
        print(json.dumps(read_registry(args.state_dir)))
        return 0
    except (BindingError, OSError) as exc:
        print("wire enrollment: " + str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
