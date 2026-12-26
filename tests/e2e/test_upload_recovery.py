"""Crash recovery after Drive accepts the first chunk of an upload."""

from contextlib import closing
import signal
import sqlite3

import pytest

from tests.conftest import ALICE
from tests.e2e.helpers import wait_for_convergence, wait_until
from tests.e2e.test_core_safety import _start, _writes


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
