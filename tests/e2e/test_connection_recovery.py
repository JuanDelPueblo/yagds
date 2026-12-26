"""Recover from loopback connections closed before any HTTP response."""

from tests.conftest import ALICE
from tests.e2e.daemon import add_account_headless
from tests.e2e.helpers import seed_remote, wait_for_convergence, wait_until, write_config


def test_connection_recovery(isolated_env, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    top = seed_remote(fake, ALICE, {"Sync/": None})["Sync"]
    ids = seed_remote(fake, ALICE, {"local.txt": b"local original",
                                    "remote.txt": b"remote original"}, top=top)
    write_config(isolated_env.yagds_config_dir, folders={"Sync": root})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    process = daemon.proc
    wait_for_convergence(root, fake, ALICE, top=top, timeout=30)
    daemon.wait_idle(ALICE, timeout=30)

    def drive_inventory():
        return {key: item.explicitly_trashed for key, item in fake.store.files.items()}

    original_inventory = drive_inventory()

    outage = fake.add_fault(action="drop", path=r"^/(upload/)?drive/", times=None)
    try:
        # A second attempt proves the client has already lost a connection.
        wait_until(lambda: sum(entry.fault == f"{outage.id}:drop" and entry.status is None
                               for entry in fake.requests("GET", "/drive/v3/changes")) >= 2,
                   timeout=15, message="Expected a dropped change poll and retry")
        (root / "local.txt").write_bytes(b"edited locally")
        fake.actor(ALICE).modify(ids["remote.txt"], b"edited remotely")
        attempts = outage.fired
        wait_until(lambda: outage.fired > attempts, timeout=15,
                   message="Expected another dropped request with both edits pending")
        assert fake.store.files[ids["local.txt"]].content == b"local original"
        assert (root / "remote.txt").read_bytes() == b"remote original"
    finally:
        fake.faults.remove(outage.id)

    def check_recovery(local_content):
        wait_for_convergence(root, fake, ALICE, top=top, timeout=30)
        status = daemon.wait_idle(ALICE, timeout=30)
        assert status["state"] == "syncing"
        assert status["pending_works"] == 0
        assert daemon.proc is process and process.poll() is None
        assert drive_inventory() == original_inventory
        assert {name: item["id"] for name, item in fake.tree(ALICE, top=top).items()} == ids
        assert set(root.iterdir()) == {root / name for name in ids}
        for name, expected in {"local.txt": local_content, "remote.txt": b"edited remotely"}.items():
            assert (root / name).read_bytes() == expected
            assert fake.store.files[ids[name]].content == expected

    check_recovery(b"edited locally")
    (root / "local.txt").write_bytes(b"after recovery")
    check_recovery(b"after recovery")
