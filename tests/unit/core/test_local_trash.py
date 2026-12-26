"""The local trash (yagds.sync.fsops.move_to_trash): a
rename into the FreeDesktop trash on the item's own filesystem, never a copy
or an unlink. The e2e side is in tests/e2e/test_deletes.py; these cover the
cases a daemon run cannot reach (another filesystem, a failing rename)."""

from __future__ import annotations

import errno
import os
from pathlib import Path

import pytest

from yagds.sync import fsops


@pytest.fixture
def trash_env(tmp_path, monkeypatch):
    data = tmp_path / "data"
    data.mkdir()
    monkeypatch.setenv("XDG_DATA_HOME", str(data))
    monkeypatch.setenv("YAGDS_TEST_MODE", "1")
    work = tmp_path / "work"
    work.mkdir()
    return data / "Trash", work


def test_file_is_renamed_into_the_trash_with_info(trash_env):
    trash, work = trash_env
    f = work / "a b%.txt"
    f.write_bytes(b"x")
    ino = f.stat().st_ino
    assert fsops.move_to_trash(f)
    assert not f.exists()
    assert (trash / "files" / "a b%.txt").stat().st_ino == ino
    info = (trash / "info" / "a b%.txt.trashinfo").read_text()
    assert info.splitlines()[0] == "[Trash Info]"
    assert "Path=" + str(work).replace(" ", "%20") + "/a%20b%25.txt" in info


def test_same_names_get_free_names(trash_env):
    trash, work = trash_env
    for content in (b"1", b"2", b"3"):
        f = work / "n.txt"
        f.write_bytes(content)
        assert fsops.move_to_trash(f)
    names = sorted(p.name for p in (trash / "files").iterdir())
    assert names == ["n.2.txt", "n.3.txt", "n.txt"]
    assert sorted(p.name for p in (trash / "info").iterdir()) == [n + ".trashinfo" for n in names]


def test_symlink_itself_is_trashed_not_its_target(trash_env):
    trash, work = trash_env
    target = work / "target.txt"
    target.write_bytes(b"keep me")
    link = work / "link.txt"
    link.symlink_to(target)
    assert fsops.move_to_trash(link)
    assert target.read_bytes() == b"keep me"
    assert (trash / "files" / "link.txt").is_symlink()


def test_other_filesystem_in_test_mode_is_refused(trash_env, monkeypatch):
    """Another device than the home trash: the per-volume trash would be
    outside the test's tree, so in test mode nothing is moved."""
    trash, work = trash_env
    f = work / "f.txt"
    f.write_bytes(b"x")
    real = os.lstat

    def fake_lstat(p, *a, **kw):
        st = real(p, *a, **kw)
        if Path(p) == f:
            return os.stat_result((st.st_mode, st.st_ino, st.st_dev + 1) + tuple(st)[3:])
        return st

    monkeypatch.setattr(fsops.os, "lstat", fake_lstat)
    assert not fsops.move_to_trash(f)
    assert f.read_bytes() == b"x"


def test_failed_rename_leaves_the_item_and_no_info(trash_env, monkeypatch):
    """A rename that fails (EXDEV, EACCES...) is never followed by a copy or
    a delete: the item stays, and the reserved .trashinfo is removed."""
    trash, work = trash_env
    d = work / "folder"
    d.mkdir()
    (d / "inner.txt").write_bytes(b"inner")

    def refuse(src, dst):
        raise OSError(errno.EXDEV, "cross-device")

    monkeypatch.setattr(fsops, "rename_no_replace", refuse)
    assert not fsops.move_to_trash(d)
    assert (d / "inner.txt").read_bytes() == b"inner"
    assert not list((trash / "info").iterdir())
    assert not list((trash / "files").iterdir())


def test_trash_path_not_a_directory_fails_safely(trash_env):
    trash, work = trash_env
    trash.write_bytes(b"not a dir")
    f = work / "f.txt"
    f.write_bytes(b"x")
    assert not fsops.move_to_trash(f)
    assert f.read_bytes() == b"x"


@pytest.fixture
def volume(tmp_path, monkeypatch):
    top = tmp_path / "disk"
    top.mkdir()
    share = top / "share"
    share.mkdir()
    monkeypatch.setattr(fsops, "_existing_dev", lambda p: -1)
    monkeypatch.setattr(fsops, "_mount_top", lambda p, dev: top)
    monkeypatch.setattr(fsops, "is_test_mode", lambda: False)
    top.chmod(0o555)
    try:
        yield top, share
    finally:
        top.chmod(0o755)


@pytest.mark.parametrize("shared", [False, True])
def test_admin_provisioned_volume_trash(volume, shared):
    top, share = volume
    item = share / "a folder"
    item.mkdir()
    (item / "data").write_bytes(b"data")
    assert not fsops.move_to_trash(item)
    top.chmod(0o755)
    if shared:
        admin = top / ".Trash"
        admin.mkdir()
        admin.chmod(0o1777)
        trash = admin / str(os.getuid())
    else:
        trash = top / f".Trash-{os.getuid()}"
        trash.mkdir(mode=0o700)
    top.chmod(0o555)
    assert fsops.move_to_trash(item)
    assert (trash / "files/a folder/data").read_bytes() == b"data"
    assert "Path=share/a%20folder" in (trash / "info/a folder.trashinfo").read_text().splitlines()


@pytest.mark.parametrize("unsafe", ["owner", "mode", "link", "info", "files"])
def test_reject_unsafe_volume_trash(volume, monkeypatch, unsafe):
    top, share = volume
    item = share / "data"
    item.write_bytes(b"private")
    top.chmod(0o755)
    trash = top / f".Trash-{os.getuid()}"
    if unsafe == "link":
        trash.symlink_to(share)
    else:
        trash.mkdir(mode=0o700)
        if unsafe == "mode":
            trash.chmod(0o777)
        elif unsafe == "owner":
            real = os.lstat

            def other_owner(path, *args, **kwargs):
                st = real(path, *args, **kwargs)
                if path == trash:
                    return os.stat_result((*st[:4], st.st_uid + 1, *st[5:]))
                return st

            monkeypatch.setattr(os, "lstat", other_owner)
        else:
            (trash / unsafe).symlink_to(share)
    top.chmod(0o555)
    assert not fsops.move_to_trash(item)
    assert item.read_bytes() == b"private"
    if unsafe == "owner":
        assert not list(trash.iterdir())


@pytest.mark.anyio
@pytest.mark.parametrize("edited", [False, True])
async def test_recheck_pending_deletion_after_provisioning(monkeypatch, edited):
    from tests.unit.sync.test_soak_regressions import TestSoakRegressions
    from yagds.core.models import ConflictCase
    from yagds.sync.cloud_to_local import RemoveLocalItem

    account = TestSoakRegressions()
    account.setUp()
    try:
        nid, path = account._add_synced_file(local_bytes=b"cloud")
        account.get_file_response = {"id": "cl_note.txt", "trashed": True}
        top = account.docs_dir.parent
        monkeypatch.setattr(fsops, "_existing_dev", lambda p: -1)
        monkeypatch.setattr(fsops, "_mount_top", lambda p, dev: top)
        monkeypatch.setattr(fsops, "is_test_mode", lambda: False)
        top.chmod(0o555)
        trash = top / f".Trash-{os.getuid()}"
        try:
            with pytest.raises(OSError, match="administrator") as error:
                fsops.require_trash(account.docs_dir)
            assert str(trash) in str(error.value)
            with pytest.raises(OSError, match="administrator"):
                await RemoveLocalItem("delete", nid, account.ctx).execute()
        finally:
            top.chmod(0o755)
        assert path.read_bytes() == b"cloud"
        assert account.db.get_fs_item(nid) and account.db.get_cl_item(nid)
        if edited:
            path.write_bytes(b"edits")
        trash.mkdir(mode=0o700)
        fsops.require_trash(account.docs_dir)
        await RemoveLocalItem("delete", nid, account.ctx).execute()
        if edited:
            assert path.read_bytes() == b"edits"
            assert account.db.get_conflict(nid).case == ConflictCase.LOCAL_EDIT_CLOUD_DELETE
            assert not list((trash / "files").iterdir())
        else:
            assert not path.exists()
            assert (trash / "files" / path.name).read_bytes() == b"cloud"
            assert account.db.get_fs_item(nid) is None
    finally:
        account.tearDown()


def test_read_only_shared_trash_uses_private_fallback(volume):
    top, share = volume
    top.chmod(0o755)
    admin = top / ".Trash"
    admin.mkdir()
    admin.chmod(0o1777)
    (admin / str(os.getuid())).mkdir(mode=0o500)
    trash = top / f".Trash-{os.getuid()}"
    trash.mkdir(mode=0o700)
    top.chmod(0o555)
    item = share / "data"
    item.write_bytes(b"private")
    fsops.require_trash(share)
    assert fsops.move_to_trash(item)
    assert (trash / "files/data").read_bytes() == b"private"
