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
