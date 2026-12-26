import asyncio
from dataclasses import replace
import hashlib
import errno
import os
import shutil
import stat
import subprocess

import pytest

from yagds.core.models import CloudItemType, CloudModify, CloudResource, SyncFlag
from yagds.drive.client import GDClient, LocalFileModifiedError, MockTransport
from yagds.sync.context import AccountSyncContext
from yagds.sync.permissions import replace_preserving_access
from yagds.sync.tops import ACCESS_NOTICE

from .test_engine_and_conflicts import _works_done
from .test_oneway_modes import _add_synced_file


@pytest.fixture
def files(tmp_path):
    src, dst = tmp_path / "download", tmp_path / "existing"
    dst.write_bytes(b"old")
    mask = os.umask(0o077)
    try:
        src.write_bytes(b"new")
    finally:
        os.umask(mask)
    return src, dst


@pytest.mark.parametrize("mode", [0o660, 0o600, 0o755, 0o4755])
def test_replace(files, mode):
    src, dst = files
    if mode == 0o600:
        src.chmod(0o644)
    dst.chmod(mode)
    before = dst.stat()
    result = replace_preserving_access(src, dst, before)
    assert dst.read_bytes() == b"new"
    assert dst.stat().st_ino == result.st_ino
    assert (result.st_uid, result.st_gid) == (before.st_uid, before.st_gid)
    assert stat.S_IMODE(dst.stat().st_mode) == mode & 0o777


@pytest.mark.parametrize("extended", [True, False])
def test_named_access_and_mask(files, extended):
    src, dst = files
    if not shutil.which("setfacl") or not shutil.which("getfacl"):
        pytest.skip("Requires Linux ACL tools")
    try:
        os.getxattr(dst, "system.posix_acl_access")
    except OSError as exc:
        if exc.errno == errno.ENOTSUP:
            pytest.skip("Filesystem lacks access ACL support")
        assert exc.errno == errno.ENODATA

    def access():
        return subprocess.check_output(["getfacl", "-cne", dst])

    subprocess.run(["setfacl", "-m", "u:12345:rwx,g:12346:rw-,m::r--",
                    dst if extended else src], check=True)
    expected = access()
    replace_preserving_access(src, dst, dst.stat())
    assert dst.read_bytes() == b"new"
    assert access() == expected


@pytest.mark.parametrize("fail", [True, False])
def test_metadata_failure(files, monkeypatch, fail):
    src, dst = files
    dst.chmod(0o660)

    def chmod(fd, mode):
        if fail:
            raise PermissionError(errno.EPERM, "Operation not permitted")

    monkeypatch.setattr(os, "fchmod", chmod)
    with pytest.raises(OSError, match="Check owner"):
        replace_preserving_access(src, dst, dst.stat())
    assert dst.read_bytes() == b"old"
    assert stat.S_IMODE(dst.stat().st_mode) == 0o660


def test_permission_change(files):
    src, dst = files
    dst.chmod(0o660)
    before = dst.stat()
    dst.chmod(0o600)
    with pytest.raises(LocalFileModifiedError):
        replace_preserving_access(src, dst, before)
    assert dst.read_bytes() == b"old"
    assert stat.S_IMODE(dst.stat().st_mode) == 0o600


@pytest.mark.parametrize("index", [0, 1])
def test_symlink_substitution(files, index):
    src, dst = files
    before = dst.stat()
    target = dst.parent / "target"
    files[index].rename(target)
    files[index].symlink_to(target)
    original = target.stat()
    with pytest.raises((LocalFileModifiedError, OSError)):
        replace_preserving_access(src, dst, before)
    assert files[index].is_symlink()
    assert target.stat().st_ctime_ns == original.st_ctime_ns
    assert dst.read_bytes() == b"old"


def test_access_failure_pauses_only_affected_mapping(make_ctx, monkeypatch):
    ctx, db, folder, parent, top = make_ctx(SyncFlag.SYNCED)
    sibling = folder.parent / "sibling"
    sibling.mkdir()
    second = db.add_node(parent_id=parent, sync_flags=SyncFlag.SYNCED | SyncFlag.EXT)
    db.add_synced_item(second, fs_item=replace(db.get_fs_item(top), node_id=second, fs_name=str(sibling)),
                       cl_item=replace(db.get_cl_item(top), node_id=second, cl_id="second", cl_name="Sibling"))
    data = b"updated on Drive"
    checksum = hashlib.md5(data).hexdigest()

    def add_file(directory, mapping, name):
        nid = _add_synced_file(db, mapping, directory, name, b"original", name, SyncFlag.SYNCED)
        drive_parent = db.get_cl_item(mapping).cl_id
        db.save_cl_resource(CloudResource(
            cl_id=name, cl_name=name, cl_type=CloudItemType.BLOB.value,
            cl_mtime=1700000000.0, cl_size=len(data), cl_checksum=checksum,
            props={"id": name, "name": name, "md5Checksum": checksum, "parents": [drive_parent]},
        ), parent_ids=[drive_parent])
        return nid

    failed = add_file(folder, top, "private")
    other = add_file(folder, top, "other")
    healthy = add_file(sibling, second, "healthy")
    transport = MockTransport(handler=lambda *args: (200, {"content-length": str(len(data))}, data))
    ctx.client = GDClient(access_token="test", transport=transport)

    def denied(fd, mode):
        raise PermissionError(errno.EPERM, "Operation not permitted")

    async def exercise():
        assert ctx.mount_top(top, scan=False)
        assert ctx.mount_top(second, scan=False)
        queued = ctx.get_changer_work(other)
        started = asyncio.Event()
        download = ctx.client.download_file

        async def slow_download(**kwargs):
            if kwargs["dest_path"] == folder / "other":
                started.set()
                await asyncio.sleep(10)
            return await download(**kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(ctx.client, "download_file", slow_download)
            patch.setattr(os, "fchmod", denied)
            running = queued.new_op(CloudModify())
            await asyncio.wait_for(started.wait(), timeout=5)
            first = ctx.get_changer_work(failed).new_op(CloudModify())
            await _works_done(ctx, backstop=5)
            assert running.cancelled and not first.cancelled
        notice, = db.list_notices()
        assert notice.error_type == ACCESS_NOTICE and notice.node_id == top
        assert notice.path == str(folder / "private")
        assert "restart yagds" in notice.message
        await ctx.mount_tops()
        assert not ctx.mount_top(top, scan=False)
        assert not ctx.drive_write_ok(other)
        assert ctx.drive_write_ok(healthy)
        assert queued.new_op(CloudModify()) is None
        assert ctx.get_changer_work(other).new_op(CloudModify()) is None
        ctx.get_changer_work(healthy).new_op(CloudModify())
        await _works_done(ctx, backstop=5)
        assert (sibling / "healthy").read_bytes() == data
        assert {p.name: p.read_bytes() for p in folder.iterdir()} == {"private": b"original", "other": b"original"}
        assert db.list_notices() == [notice]

        ctx.fswatcher.remove_synced_root(sibling)
        restarted = AccountSyncContext(account=ctx.account, client=ctx.client, db=db, root_path=ctx.root_path)
        try:
            assert restarted.mount_top(top, scan=False)
            assert restarted.mount_top(second, scan=False)
            await restarted.mount_tops()
            restarted.get_changer_work(failed).new_op(CloudModify())
            await _works_done(restarted, backstop=5)
            assert (folder / "private").read_bytes() == data
            assert not db.list_notices()
        finally:
            restarted.fswatcher.binding.close()

    asyncio.run(exercise())
