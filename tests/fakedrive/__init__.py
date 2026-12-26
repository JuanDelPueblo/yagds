"""A strict, stateful fake of the Google Drive v3 REST API and Google OAuth,
for end-to-end tests of yagds. Standard library only.

    from tests.fakedrive import FakeDrive

    with FakeDrive() as fake:
        fake.add_user("alice@example.test")
        token = fake.token_for("alice@example.test")
        # HTTP to fake.urls["drive_api"] with Authorization: Bearer <token>

Run standalone with `python -m tests.fakedrive --help`.
See docs/developer/fake-drive-assumptions.md for every behaviour that still needs a live check.
"""

from .actor import RemoteActor
from .errors import ApiError
from .faults import FaultRule
from .server import DEFAULT_CLIENT_ID, DEFAULT_CLIENT_SECRET, FakeDrive, LogEntry
from .state import DOC, FOLDER, SHEET, SHORTCUT, SLIDES, Options, parse_rfc3339, rfc3339

__all__ = [
    "ApiError",
    "DEFAULT_CLIENT_ID",
    "DEFAULT_CLIENT_SECRET",
    "DOC",
    "FOLDER",
    "FakeDrive",
    "FaultRule",
    "LogEntry",
    "Options",
    "RemoteActor",
    "SHEET",
    "SHORTCUT",
    "SLIDES",
    "parse_rfc3339",
    "rfc3339",
]
