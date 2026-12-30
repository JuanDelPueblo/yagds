"""Local filesystem primitives: checksums, inode keys, change tests, presence
checks, renames that never replace an existing entry, and the local trash.
"""

from __future__ import annotations

import ctypes
from glob import escape as glob_escape
import errno
import hashlib
import os
import stat as statmod
import tempfile
import time
import urllib.parse
from pathlib import Path
from typing import Any, Optional, Tuple, Union

from ..core.config import LARGE_CHUNK_SIZE, is_test_mode
from ..core.models import FSItem


def md5_of(path: Union[str, Path]) -> str:
    h = hashlib.md5()
    with open(path, "rb") as f:
        while True:
            block = f.read(LARGE_CHUNK_SIZE)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def fs_ino(st: os.stat_result) -> str:
    return f"{st.st_dev}/{st.st_ino}"


def fs_state(path: Union[str, Path], st: os.stat_result) -> dict:
    """The fs_items columns that record the file `st` describes."""
    return {"fs_mtime": st.st_mtime, "fs_size": st.st_size, "fs_ino": fs_ino(st)}


def is_tracked_inode(path: Union[str, Path], st: os.stat_result, ino: Optional[str]) -> bool:
    """Is the entry at `path` (lstat `st`) still on the recorded inode `ino`?"""
    return bool(ino) and fs_ino(st) == ino


def fs_differs(st: os.stat_result, fs: FSItem, path: Optional[Union[str, Path]] = None) -> bool:
    """Whether a file on disk differs from the recorded row (mtime, size, or inode)."""
    if abs(st.st_mtime - fs.fs_mtime) > 0.0005 or st.st_size != fs.fs_size:
        return True
    if bool(fs.fs_ino) and fs.fs_ino != fs_ino(st):
        return True
    return False


def local_presence(path: Any) -> str:
    """'present', 'absent' (ENOENT/ENOTDIR) or 'unknown' (lstat failed for any
    other reason, such as EACCES on a parent without search permission).
    os.path.lexists cannot be used for delete decisions: it reports False for
    an entry that is there but cannot be stat'ed."""
    try:
        os.lstat(path)
        return "present"
    except (FileNotFoundError, NotADirectoryError):
        return "absent"
    except OSError:
        return "unknown"


def _remove_temps(folder: Path, cl_id: str) -> None:
    """Delete partial-download temp files of `cl_id` in `folder`."""
    try:
        for p in folder.glob(f".~{glob_escape(cl_id)}-*.yagdsdl"):
            p.unlink(missing_ok=True)
    except OSError:
        pass


_RENAME_NOREPLACE = 1
_AT_FDCWD = -100
try:
    _libc = ctypes.CDLL(None, use_errno=True)
    _renameat2 = _libc.renameat2
    _renameat2.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    _renameat2.restype = ctypes.c_int
except (OSError, AttributeError):  # pragma: no cover - non-glibc
    _renameat2 = None


def rename_no_replace(src: Union[str, Path], dst: Union[str, Path]) -> None:
    """rename(2) that never replaces an existing entry:
    renameat2(RENAME_NOREPLACE), raising FileExistsError if `dst` exists.
    Where the kernel or filesystem lacks it, files go through link+unlink and
    folders through a check then rename."""
    if _renameat2 is not None:
        res = _renameat2(_AT_FDCWD, os.fsencode(str(src)), _AT_FDCWD, os.fsencode(str(dst)), _RENAME_NOREPLACE)
        if res == 0:
            return
        err = ctypes.get_errno()
        if err == errno.EEXIST:
            raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), str(dst))
        if err not in (errno.EINVAL, errno.ENOSYS, errno.ENOTSUP):
            raise OSError(err, os.strerror(err), str(src))
    if not os.path.isdir(src) or os.path.islink(src):
        try:
            os.link(src, dst, follow_symlinks=False)
        except FileExistsError:
            raise
        except OSError:
            pass
        else:
            os.unlink(src)
            return
    if os.path.lexists(dst):
        raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), str(dst))
    os.rename(src, dst)


def fsync_dir(path: Union[str, Path]) -> None:
    """Make a directory entry change (create, rename) durable."""
    try:
        fd = os.open(str(path), os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def place_no_replace(src: Path, dst: Path) -> None:
    """Place a finished download without replacing anything,
    and make the new entry durable before the caller records it."""
    rename_no_replace(src, dst)
    fsync_dir(dst.parent)


# -- the local trash (FreeDesktop Trash specification 1.0) ---------------------------------

def _home_trash() -> Path:
    xdg = os.environ.get("XDG_DATA_HOME")
    return (Path(xdg) if xdg else Path.home() / ".local" / "share") / "Trash"


def _existing_dev(p: Path) -> Optional[int]:
    """st_dev of `p`, or of its nearest existing ancestor."""
    cur = p
    while True:
        try:
            return os.stat(cur).st_dev
        except OSError:
            if cur.parent == cur:
                return None
            cur = cur.parent


def _mount_top(p: Path, dev: int) -> Path:
    """The top directory of the filesystem holding `p` (its mount point)."""
    cur = p
    while cur.parent != cur:
        try:
            if os.lstat(cur.parent).st_dev != dev:
                return cur
        except OSError:
            return cur
        cur = cur.parent
    return cur


def _ensure_trash_dirs(trash: Path, dev: int, *, private: bool = False, preview: bool = False) -> bool:
    try:
        for d in (trash, trash / "files", trash / "info"):
            if not d.is_dir():
                if preview:
                    if os.path.lexists(d):
                        return False
                    parent = d.parent
                    while not os.path.lexists(parent):
                        parent = parent.parent
                    if not parent.is_dir() or not os.access(parent, os.W_OK | os.X_OK):
                        return False
                    continue
                os.makedirs(d, mode=0o700, exist_ok=True)
            st = os.lstat(d)
            if not statmod.S_ISDIR(st.st_mode) or st.st_dev != dev or st.st_uid != os.getuid():
                return False
            # Validate the parent before creating anything inside it.
            if st.st_mode & (0o077 if private else 0o022) or not os.access(d, os.W_OK | os.X_OK):
                return False
        return True
    except OSError:
        return False


def _trash_dir_for(item: Path, item_dev: int, *, preview: bool = False) -> Optional[Tuple[Path, Optional[Path]]]:
    """Where `item` can be trashed by a rename: (trash dir, top dir) where
    top dir is set for a per-volume trash (the info Path is then relative to
    it). None when no trash on the item's own filesystem can be used."""
    home = _home_trash()
    if _existing_dev(home) == item_dev:
        return (home, None) if _ensure_trash_dirs(home, item_dev, preview=preview) else None
    if is_test_mode():
        return None  # tests never write a trash outside their own XDG_DATA_HOME
    top = _mount_top(item, item_dev)
    uid = os.getuid()
    admin = top / ".Trash"
    try:
        st = os.lstat(admin)
        if statmod.S_ISDIR(st.st_mode) and not statmod.S_ISLNK(st.st_mode) and st.st_mode & statmod.S_ISVTX:
            cand = admin / str(uid)
            if _ensure_trash_dirs(cand, item_dev, private=True, preview=preview):
                return cand, top
    except OSError:
        pass
    cand = top / f".Trash-{uid}"
    return (cand, top) if _ensure_trash_dirs(cand, item_dev, private=True, preview=preview) else None


def trash_failure(path: Path) -> OSError:
    try:
        dev = path.lstat().st_dev
    except OSError as exc:
        return exc
    home = _home_trash()
    if _existing_dev(home) == dev:
        return OSError(f"Check write access and available space in {home} for {path}")
    top = _mount_top(path, dev)
    return OSError(f"Check trash on {top}. Ask the administrator to provide "
                   f"{top / f'.Trash-{os.getuid()}'} owned by UID {os.getuid()} with mode 0700")


def require_trash(folder: Path, *, preview: bool = False) -> None:
    """Check both directories before starting watches or applying pending work."""
    path = folder.resolve()
    while True:
        try:
            dev = path.stat().st_dev
            break
        except FileNotFoundError:
            # A new mapping may be created later. Never create a missing base here.
            if path == path.parent:
                raise
            path = path.parent
    found = _trash_dir_for(path, dev, preview=preview)
    if found is None:
        raise trash_failure(path)
    if preview:
        return  # Only a real sync can probe the trash with a write.
    trash, _ = found
    try:
        for name in ("info", "files"):
            with tempfile.NamedTemporaryFile(dir=trash / name) as probe:
                probe.write(b"trash check")
                probe.flush()
    except OSError as exc:
        raise trash_failure(path) from exc


def move_to_trash(path: Union[str, Path]) -> bool:
    """Move a file, folder or symlink to the FreeDesktop trash by rename only.
    The entry itself is moved: a
    symlink is never followed. The trash used is the home trash when it is on
    the item's filesystem, else that filesystem's own trash ($topdir/.Trash/$uid
    or $topdir/.Trash-$uid). The .trashinfo file is created first (O_EXCL, to
    reserve the name) and removed again if the move fails. Nothing is ever
    copied across filesystems or deleted: on any failure the item stays where
    it is and False is returned."""
    item = Path(os.path.abspath(str(path)))
    try:
        st = os.lstat(item)
    except OSError:
        return False
    found = _trash_dir_for(item, st.st_dev)
    if found is None:
        return False
    trash, top = found
    files_dir, info_dir = trash / "files", trash / "info"
    shown = str(item.relative_to(top)) if top is not None else str(item)
    now = time.strftime("%Y-%m-%dT%H:%M:%S")
    info_text = f"[Trash Info]\nPath={urllib.parse.quote(shown)}\nDeletionDate={now}\n".encode()
    stem, ext = os.path.splitext(item.name)
    if not stem:
        stem, ext = item.name, ""
    for n in range(1, 10000):
        name = item.name if n == 1 else f"{stem}.{n}{ext}"
        info = info_dir / f"{name}.trashinfo"
        try:
            fd = os.open(info, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            continue
        except OSError:
            return False
        try:
            os.write(fd, info_text)
            os.fsync(fd)
        except OSError:
            os.close(fd)
            _unlink_quiet(info)
            return False
        os.close(fd)
        try:
            rename_no_replace(item, files_dir / name)
        except FileExistsError:
            _unlink_quiet(info)
            continue
        except OSError:
            _unlink_quiet(info)
            return False
        fsync_dir(files_dir)
        fsync_dir(item.parent)
        return True
    return False


def _unlink_quiet(p: Path) -> None:
    try:
        os.unlink(p)
    except OSError:
        pass
