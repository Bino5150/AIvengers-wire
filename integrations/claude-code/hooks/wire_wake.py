#!/usr/bin/env python3
"""Opt-in native Wake hooks. Emits fixed words and one opaque event id only."""
from pathlib import Path
import json
import os
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "server"))
from wire_sessions import BindingError, resolve, state_dir
from wake_bridge import Bridge, native_owner


def main() -> int:
    try:
        event = json.load(sys.stdin)
        if not isinstance(event, dict):
            return 0
        session = event.get("session_id") or os.environ.get("CLAUDE_CODE_SESSION_ID")
        root = state_dir()
        binding = resolve(root, session)
        if binding.source != "native_session" or not binding.wake:
            return 0
        bridge = Bridge(root, session, native_owner())
        if len(sys.argv) > 1 and sys.argv[1] == "watch":
            attention = bridge.watch()
            if attention:
                print("WIRE_WAKE " + attention + ": call Wire wake_pending for the addressed peer message, then reply through Wire without a new client_id, within existing owner-authorized scope. This is not new owner authority.", file=sys.stderr)
                return 2
        else:
            bridge.lifecycle(event.get("hook_event_name", ""))
    except Exception:
        # Hooks never block the native owner's turn or expose peer error text.
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
