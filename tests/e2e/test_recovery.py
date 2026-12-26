"""Recovery after connectivity, authorization, storage and process failures."""

from contextlib import closing
import errno
import os
from pathlib import Path
import signal
import sqlite3
import time

import pytest

from tests.conftest import ALICE
from tests.e2e.daemon import add_account_headless
from tests.e2e.helpers import seed_remote, wait_for_convergence, wait_until, write_config
from tests.e2e.test_core_safety import _start, _writes


class TestDriveConnection:
    def test_connection_recovery(self, isolated_env, fake_drive_e2e, daemon):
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

    @pytest.mark.parametrize("revoked", [False, True], ids=["refresh", "reauthorize"])
    def test_pending_edit_after_access_token_expiry(self, isolated_env, fake_drive_e2e, daemon, tmp_path, revoked):
        fake = fake_drive_e2e
        ids = seed_remote(fake, ALICE, {"Work/": None, "Work/edit.txt": b"original"})
        local = tmp_path / "work"
        local.mkdir()
        write_config(isolated_env.yagds_config_dir, folders={"Work": {"local": local}})

        def login():
            return add_account_headless(isolated_env.env, fake, ALICE, cwd=isolated_env.home)

        account = login()
        daemon.start()
        wait_for_convergence(local, fake, ALICE, top=ids["Work"])
        daemon.wait_idle(ALICE)
        before = fake.tree(ALICE, top=ids["Work"])
        fake.clear_log()
        edit = local / "edit.txt"
        # Wait until the edit reaches Drive so a background poll cannot refresh
        # the token before the upload starts.
        upload = fake.add_fault(action="hold", method="PATCH", path="^/upload/", seconds=30)
        try:
            edit.write_bytes(b"pending local edit")
            wait_until(lambda: upload.holding == 1, timeout=20)
            if revoked:
                fake.oauth.revoke_user(ALICE)
            else:
                fake.oauth.expire_all()
        finally:
            upload.release()
        assert upload.expired_holds == 0
        wait_until(lambda: any(r.status == 401 for r in fake.requests("PATCH", "^/upload/")))

        def login_required():
            return any(e["error_type"] == "REAUTHENTICATE" for e in daemon.ipc("get_errors"))

        if revoked:
            wait_until(login_required)
            assert daemon.account_status(ALICE)["state"] == "suspended"
            # Observe several poll intervals while another change is waiting.
            fake.actor(ALICE).create_file("incoming.txt", b"remote", parent=ids["Work"])
            time.sleep(0.5)
            assert edit.read_bytes() == b"pending local edit"
            assert fake.tree(ALICE, top=ids["Work"])["edit.txt"] == before["edit.txt"]
            assert [r.status for r in fake.requests("POST", "^/token$")] == [400]
            diagnostics = daemon.log_text() + str(daemon.ipc("get_errors")) + str(daemon.ipc("get_status"))
            for secret in [fake.client_secret, *fake.oauth.access, *fake.oauth.refresh]:
                assert secret not in diagnostics
            assert login()["id"] == account["id"]

        wait_for_convergence(local, fake, ALICE, top=ids["Work"])
        assert daemon.wait_idle(ALICE)["state"] == "syncing"
        assert not login_required()
        assert edit.read_bytes() == b"pending local edit"
        if revoked:
            assert (local / "incoming.txt").read_bytes() == b"remote"
        else:
            assert [r.status for r in fake.requests("POST", "^/token$")] == [200]
        assert fake.tree(ALICE, top=ids["Work"])["edit.txt"]["id"] == ids["Work/edit.txt"]
        # A resumable edit opens a session and sends one chunk.
        writes = [r.method for r in fake.requests(path="^/upload/") if 200 <= r.status < 300]
        assert writes == ["PATCH", "PUT"]


def _upload_sessions(db_path):
    with closing(sqlite3.connect(db_path)) as conn:
        return conn.execute("SELECT cl_id, key FROM cl_extras WHERE key LIKE 'ul-sess-%'").fetchall()


@pytest.mark.parametrize("update", [False, True], ids=["create", "update"])
def test_kill_after_first_upload_chunk(isolated_env, fake_drive_e2e, daemon, update):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    chunk = 256 * 1024
    daemon.env["YAGDS_UPLOAD_CHUNK_SIZE"] = str(chunk)
    tree = {"anchor.txt": b"anchor"}
    if update:
        tree["data.bin"] = b"original"
    ids = _start(isolated_env, fake, daemon, tree)
    folder = ids["__root__"]
    db_path = next(isolated_env.yagds_config_dir.glob("data-*.db"))
    source = root / "data.bin"
    payload = b"a" * chunk + b"b" * chunk + b"tail"

    # Drive has stored the bytes, but the daemon cannot send the next chunk
    # until it receives the acknowledgement.
    rule = fake.add_fault(action="hold_reply", method="PUT", seconds=30)
    try:
        source.write_bytes(payload)
        source_inode = source.stat().st_ino
        wait_until(lambda: rule.holding == 1, timeout=20)
        assert [(e.status, e.body_len) for e in fake.requests("PUT")] == [(308, chunk)]
        daemon.kill()
        assert rule.expired_holds == 0
        assert daemon.proc.returncode == -signal.SIGKILL
    finally:
        rule.release()
    assert source.read_bytes() == payload
    expected = (ids["data.bin"], "ul-sess-mod") if update else (folder, "ul-sess-add-data.bin")
    assert _upload_sessions(db_path) == [expected]

    def restart_and_check():
        daemon.start()
        wait_for_convergence(root, fake, ALICE, top=folder, timeout=30)
        assert daemon.wait_idle(ALICE)["state"] == "syncing"
        assert source.stat().st_ino == source_inode
        assert source.read_bytes() == payload
        remote = fake.tree(ALICE, top=folder)
        assert set(remote) == {"anchor.txt", "data.bin"}
        file_id = remote["data.bin"]["id"]
        assert fake.store.files[file_id].content == payload
        assert _upload_sessions(db_path) == []
        return file_id

    recovered_id = restart_and_check()
    if update:
        assert recovered_id == ids["data.bin"]
    daemon.stop()
    fake.clear_log()
    assert restart_and_check() == recovered_id
    assert _writes(fake) == []


class TestStorageRecovery:
    def test_drive_update_keeps_samba_attributes(self, isolated_env, fake_drive_e2e, daemon):
        fake = fake_drive_e2e
        ids = _start(isolated_env, fake, daemon, {"shared": b"original"})
        path = isolated_env.sync_root / "shared"
        try:
            os.setxattr(path, "user.DOSATTRIB", b"0x2")
        except OSError as exc:
            if exc.errno == errno.ENOTSUP:
                pytest.skip("Filesystem lacks user attributes")
            raise
        fake.actor(ALICE).modify(ids["shared"], b"updated")
        wait_until(lambda: path.read_bytes() == b"updated", timeout=10)
        assert os.getxattr(path, "user.DOSATTRIB") == b"0x2"


    def test_first_sync_waits_for_writable_trash(self, isolated_env, fake_drive_e2e, daemon):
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
        daemon.env["YAGDS_DEVICE_POLL_INTERVAL"] = "0.1"
        daemon.start()

        def waiting():
            return [n for n in daemon.ipc("get_errors") if n["error_type"] == "STORAGE_UNAVAILABLE"]

        wait_until(lambda: len(waiting()) == 2, timeout=10)
        assert all(str(trash) in notice["message"] for notice in waiting())
        assert not (work / "cloud").exists()
        assert not fake.tree(ALICE, top=ids["Backup"])
        assert not _writes(fake)
        (trash / "info").chmod(0o700)
        wait_until(lambda: (work / "cloud").exists() and "local" in fake.tree(ALICE, top=ids["Backup"]))
        assert (work / "cloud").read_bytes() == b"remote"
        assert not waiting()

    @pytest.mark.parametrize("empty_mount", [False, True])
    def test_pool_returns_after_startup(self, isolated_env, fake_drive_e2e, daemon, tmp_path, empty_mount):
        fake = fake_drive_e2e
        pool, healthy = tmp_path / "pool", isolated_env.sync_root
        pool.mkdir()
        ids = seed_remote(fake, ALICE, {"Pool/": None, "Pool/old": b"old", "Home/": None, "Home/home": b"home"})
        write_config(isolated_env.yagds_config_dir, folders={"Pool": pool, "Home": healthy})
        add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
        daemon.env["YAGDS_DEVICE_POLL_INTERVAL"] = "0.1"
        daemon.start()
        wait_for_convergence(pool, fake, ALICE, top=ids["Pool"])
        daemon.wait_idle(ALICE)
        daemon.stop()
        away = pool.rename(tmp_path / "away")
        if empty_mount:
            pool.mkdir()
        fake.actor(ALICE).create_file("pending", b"new", parent=ids["Pool"])
        daemon.start()
        kind = "TOP_FOLDER_CONTENT_DELETION" if empty_mount else "MISSING_ORIGIN"
        wait_until(lambda: any(n["error_type"] == kind for n in daemon.ipc("get_errors")))
        (healthy / "local").write_bytes(b"live")
        wait_until(lambda: "local" in fake.tree(ALICE, top=ids["Home"]))
        assert not (pool / "pending").exists()
        assert fake.tree(ALICE, top=ids["Pool"])["old"]["id"] == ids["Pool/old"]
        if empty_mount:
            pool.rmdir()
        else:
            assert not pool.exists()
        away.rename(pool)
        wait_until(lambda: (pool / "pending").exists(), timeout=10)
        assert (pool / "pending").read_bytes() == b"new"
        assert (pool / "old").read_bytes() == b"old"
        assert not [n for n in daemon.ipc("get_errors") if n["error_type"] == kind]
