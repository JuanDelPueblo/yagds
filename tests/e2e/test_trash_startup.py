"""A blocked trash must prevent both upload and download before first sync."""

from pathlib import Path

from tests.conftest import ALICE
from tests.e2e.daemon import add_account_headless
from tests.e2e.helpers import seed_remote, wait_until, write_config


def test_start_requires_writable_trash(isolated_env, fake_drive_e2e, daemon):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"Work/": None, "Work/cloud": b"remote", "Backup/": None})
    work, backup = isolated_env.sync_root, isolated_env.home / "Backup"
    backup.mkdir()
    (backup / "local").write_bytes(b"pending")
    write_config(isolated_env.yagds_config_dir, folders={
        "Work": work, "Backup": {"local": backup, "mode": "upload-only"},
    })
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    trash = Path(daemon.env["XDG_DATA_HOME"]) / "Trash"
    trash.mkdir(mode=0o700)
    (trash / "info").mkdir(mode=0o500)
    fake.clear_log()
    daemon.start()
    wait_until(lambda: daemon.account_status(ALICE)["state"] == "failed", timeout=10)
    assert str(trash) in daemon.account_status(ALICE)["startup_error"]
    assert not (work / "cloud").exists()
    assert not fake.tree(ALICE, top=ids["Backup"])
    assert not fake.requests(path="^/(upload/)?drive/")
    daemon.stop()
    (trash / "info").chmod(0o700)
    daemon.start()
    wait_until(lambda: (work / "cloud").exists() and "local" in fake.tree(ALICE, top=ids["Backup"]))
    assert (work / "cloud").read_bytes() == b"remote"
    assert "startup_error" not in daemon.account_status(ALICE)
