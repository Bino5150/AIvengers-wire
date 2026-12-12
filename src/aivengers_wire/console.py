"""Standalone Wire Qt launcher. Importing this module requires no GUI toolkit."""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

from .cli import default_state_dir
from .console_service import ClubhouseService, build_identity_routes, configure_human_seat
from .errors import WireError
from .storage import WireStore


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Standalone AIvengers Wire console")
    parser.add_argument("--state-dir", type=Path, default=default_state_dir())
    parser.add_argument("--seat", default="human", help="local human owner seat (configured on launch)")
    parser.add_argument("--forward-seat")
    parser.add_argument("--forward-for")
    parser.add_argument("--refresh-ms", type=int, default=1500)
    args = parser.parse_args(argv)
    if args.refresh_ms <= 0:
        parser.error("--refresh-ms must be positive")
    try:
        routes = build_identity_routes(args.seat, forward_seat=args.forward_seat,
                                       forward_for=args.forward_for)
    except WireError as exc:
        parser.error(str(exc))
    try:
        from PySide6.QtWidgets import QApplication
        from .qt_console import WireConsoleWidget
    except ModuleNotFoundError as exc:
        if exc.name and exc.name.startswith("PySide6"):
            print('Install the optional console: python -m pip install "aivengers-wire[gui]"',
                  file=sys.stderr)
            return 2
        raise
    store = WireStore(args.state_dir.expanduser().resolve())
    try:
        human_seat = configure_human_seat(store, args.seat)
    except (WireError, OSError) as exc:
        print(f"Human console could not configure its seat: {exc}", file=sys.stderr)
        return 2
    app = QApplication(sys.argv[:1])
    app.setApplicationName("AIvengers Wire")
    routes = build_identity_routes(human_seat, forward_seat=args.forward_seat,
                                   forward_for=args.forward_for)
    service = ClubhouseService(store, seat=human_seat, routes=routes)
    window = WireConsoleWidget(service, refresh_ms=args.refresh_ms)
    window.setWindowTitle("AIvengers Wire")
    window.resize(1240, 800)
    app.aboutToQuit.connect(window.shutdown)
    window.show()
    return app.exec()


if __name__ == "__main__":
    raise SystemExit(main())
