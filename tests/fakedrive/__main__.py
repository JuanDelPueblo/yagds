"""Run the fake Drive server standalone.

    python -m tests.fakedrive --port 8765 --user alice@example.test

Prints one JSON line with the base URL, OAuth client credentials and a
ready access/refresh token per user, then serves until interrupted.
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import threading

from .server import FakeDrive


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="python -m tests.fakedrive", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=0, help="0 picks a free port")
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--user", action="append", default=[], help="add a user (repeatable)")
    ap.add_argument("--shared-drive", action="append", default=[],
                    help="NAME:ORGANIZER_EMAIL, create a shared drive (repeatable)")
    args = ap.parse_args(argv)

    fake = FakeDrive(seed=args.seed, host=args.host, port=args.port)
    users = args.user or ["alice@example.test"]
    for u in users:
        fake.add_user(u)
    drives = {}
    for spec in args.shared_drive:
        name, _, org = spec.partition(":")
        drives[name] = fake.add_shared_drive(name, org or users[0])
    fake.start()
    info = {
        "base_url": fake.base_url,
        "urls": fake.urls,
        "client_id": fake.client_id,
        "client_secret": fake.client_secret,
        "users": {u: fake.issue_tokens(u) for u in users},
        "shared_drives": drives,
    }
    print(json.dumps(info), flush=True)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *a: stop.set())
    try:
        stop.wait()
    except KeyboardInterrupt:
        pass
    fake.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
