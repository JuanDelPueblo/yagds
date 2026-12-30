"""Guard the read-only boundaries of a preview, including a token refresh."""
import asyncio
import os
import subprocess
import sys

import pytest

from yagds.app.dry_run import MetadataClient, Progress
from yagds.core.db import AccountSyncDB
from yagds.drive.auth import _sign_rs256


def test_snapshot_requires_checkpoint(tmp_path):
    path = tmp_path / "data.db"
    with AccountSyncDB("example", path) as active:
        active.set_sync_pref("baseline", "pending")
        with pytest.raises(ValueError, match="pending changes"):
            AccountSyncDB("example", path, in_memory=True)
    with AccountSyncDB("example", path, in_memory=True) as snapshot:
        assert snapshot.get_sync_pref("baseline") == "pending"
        snapshot.set_sync_pref("baseline", "preview")
    with AccountSyncDB("example", path) as saved:
        assert saved.get_sync_pref("baseline") == "pending"


def test_metadata_only():
    client = MetadataClient(transport=object())
    for method, options in [("POST", {}), ("PATCH", {}), ("DELETE", {}),
                            ("GET", {"params": {"alt": "media"}}), ("GET", {"stream": True})]:
        with pytest.raises(RuntimeError, match="refused"):
            asyncio.run(client._request(method, "/files", **options))


def test_service_account_refresh_passes_key_in_memory(monkeypatch):
    def openssl(args, *, pass_fds, input, **kwargs):
        fd, = pass_fds
        assert args[-1] == f"/proc/self/fd/{fd}"
        assert "memfd:" in os.readlink(args[-1])
        assert os.read(fd, 100) == b"key"
        return subprocess.CompletedProcess(args, 0, stdout=b"signature")

    monkeypatch.setitem(sys.modules, "cryptography.hazmat.primitives", None)
    monkeypatch.setattr(subprocess, "run", openssl)
    assert _sign_rs256(b"data", "key") == "c2lnbmF0dXJl"


def test_progress_shows_folder_before_first_checksum(monkeypatch, capsys):
    monkeypatch.setattr(sys.stderr, "isatty", lambda: True)
    progress = Progress()
    progress.listed(0)
    progress.show("Listed Drive (5 items)", finish=True)
    progress.comparing("Chosen", 0)
    output = capsys.readouterr()
    assert not output.out
    assert "Listing Drive (0 items)" in output.err
    assert output.err.endswith("Comparing Chosen (0 files checked)")
