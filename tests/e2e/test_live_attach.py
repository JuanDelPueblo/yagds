"""A login before or after daemon startup must use the same folder rules."""

import pytest

from tests.conftest import ALICE
from tests.e2e.daemon import add_account_headless
from tests.e2e.helpers import seed_remote, wait_until, write_config


@pytest.mark.parametrize("live", [False, True])
def test_first_sync_applies_configuration(isolated_env, fake_drive_e2e, daemon, live):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {
        "Mirror/": None,
        "Mirror/cloud.txt": b"download",
        "Mirror/secret.skip": b"ignored",
        "Backup/": None,
        "Backup/cloud.txt": b"blocked",
    })
    mirror, backup = isolated_env.home / "Mirror", isolated_env.home / "Backup"
    for folder in (mirror, backup):
        folder.mkdir()
        (folder / "local.txt").write_bytes(b"upload")
        (folder / "local.skip").write_bytes(b"ignored")
    write_config(isolated_env.yagds_config_dir, folders={
        "Mirror": {"local": mirror, "mode": "download-only"},
        "Backup": {"local": backup, "mode": "upload-only"},
    }, ignore=["*.skip"])
    if live:
        daemon.start()
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    if not live:
        daemon.start()

    wait_until(lambda: (mirror / "cloud.txt").exists()
               and "local.txt" in fake.tree(ALICE, top=ids["Backup"]), timeout=20)
    daemon.wait_idle(ALICE, cycles=2)
    assert (mirror / "cloud.txt").read_bytes() == b"download"
    assert not (mirror / "secret.skip").exists()
    assert not (backup / "cloud.txt").exists()
    assert "local.txt" not in fake.tree(ALICE, top=ids["Mirror"])
    assert "local.skip" not in fake.tree(ALICE, top=ids["Backup"])
