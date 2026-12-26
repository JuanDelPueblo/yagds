from __future__ import annotations

import asyncio
import ctypes
import errno
import hashlib
import logging
import os
import re
import stat as statmod
import struct
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from ..core.config import (
    MTIME_TOLERANCE,
    _env_float,
    get_timings,
    is_excluded_file,
    is_temp_download_file,
    is_test_mode,
)
from ..core.db import AccountSyncDB
from .fsops import is_tracked_inode
from ..core.ignore import IgnoreMatcher, index_rule_ignored_trees
from ..core.models import (
    ErrorNotice,
    FSItem,
    FSItemType,
    LocalAdd,
    LocalDelete,
    LocalIgnore,
    LocalModify,
    LocalMove,
    LocalRefresh,
    SpecialRootID,
    SyncNode,
)

logger = logging.getLogger(__name__)

# Linux inotify event flags
IN_ACCESS = 0x00000001
IN_MODIFY = 0x00000002
IN_ATTRIB = 0x00000004
IN_CLOSE_WRITE = 0x00000008
IN_CLOSE_NOWRITE = 0x00000010
IN_OPEN = 0x00000020
IN_MOVED_FROM = 0x00000040
IN_MOVED_TO = 0x00000080
IN_CREATE = 0x00000100
IN_DELETE = 0x00000200
IN_DELETE_SELF = 0x00000400
IN_MOVE_SELF = 0x00000800
IN_UNMOUNT = 0x00002000
IN_Q_OVERFLOW = 0x00004000
IN_IGNORED = 0x00008000
IN_ONLYDIR = 0x01000000
IN_DONT_FOLLOW = 0x02000000
IN_EXCL_UNLINK = 0x04000000
IN_MASK_ADD = 0x20000000
IN_ISDIR = 0x40000000
IN_ONESHOT = 0x80000000

# inotify_init1 flags
IN_CLOEXEC = 0o2000000
IN_NONBLOCK = 0o0004000

# No IN_MODIFY (content changes are acted on at IN_CLOSE_WRITE)
# and no IN_ATTRIB (nothing handles it). DELETE_SELF, MOVE_SELF and UNMOUNT
# matter for base folders; IN_Q_OVERFLOW and
# IN_IGNORED are always delivered.
DEFAULT_WATCH_MASK = (
    IN_CLOSE_WRITE
    | IN_CREATE
    | IN_DELETE
    | IN_MOVED_FROM
    | IN_MOVED_TO
    | IN_DELETE_SELF
    | IN_MOVE_SELF
    | IN_UNMOUNT
    | IN_ONLYDIR
)

# filesystems whose inotify does not
# report changes made elsewhere. These are afp, cifs and nfs; the
# names below are what /proc/self/mountinfo prints for those (NFSv4 is
# "nfs4", an SMB3 mount can be "smb3", AFP through FUSE "fuse.afpfs").
DEFAULT_POLLED_FS_TYPES = ("afp", "afpfs", "fuse.afpfs", "cifs", "smb3", "smbfs", "nfs", "nfs4")


@dataclass(frozen=True)
class WatchTimings:
    """Timers of the watcher (production defaults; env overrides for tests)."""
    add_settle: float  # a new file is added once unchanged this long (each CLOSE_WRITE starts it again)
    device_poll: float  # base folders re-checked (32 s)
    polling: float  # root scan of a network base folder (10 s)
    unwatched_poll: float  # root scan of a base folder with unwatched folders


def watch_timings() -> WatchTimings:
    return WatchTimings(
        add_settle=_env_float("YAGDS_ADD_SETTLE", 1.0),
        device_poll=_env_float("YAGDS_DEVICE_POLL_INTERVAL", _env_float("YAGDS_BASE_CHECK_INTERVAL", 32.0)),
        polling=_env_float("YAGDS_POLLING_INTERVAL", 10.0),
        unwatched_poll=_env_float("YAGDS_UNWATCHED_POLL_INTERVAL", 60.0),
    )


def polled_fs_types() -> Tuple[str, ...]:
    raw = os.environ.get("YAGDS_POLLED_FS_TYPES")
    if raw is None:
        return DEFAULT_POLLED_FS_TYPES
    return tuple(t.strip() for t in raw.split(",") if t.strip())


def _unescape_mount(field: str) -> str:
    return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), field)


def fs_type_of(path: Union[str, Path]) -> Optional[str]:
    """The filesystem type of the mount holding `path`, from
    /proc/self/mountinfo (the longest mount point that contains it)."""
    real = os.path.realpath(str(path))
    best: Tuple[int, Optional[str]] = (-1, None)
    try:
        with open("/proc/self/mountinfo", encoding="utf-8", errors="replace") as f:
            for line in f:
                left, sep, right = line.partition(" - ")
                if not sep:
                    continue
                fields, rfields = left.split(), right.split()
                if len(fields) < 5 or not rfields:
                    continue
                mnt = _unescape_mount(fields[4])
                if real == mnt or mnt == "/" or real.startswith(mnt.rstrip("/") + "/"):
                    if len(mnt) >= best[0]:
                        best = (len(mnt), rfields[0])
    except OSError:
        return None
    return best[1]


def requires_polling(path: Union[str, Path]) -> Optional[str]:
    """Why `path` must be scanned periodically as well as watched (a
    network filesystem, or a GVFS share), or None."""
    real = os.path.realpath(str(path))
    if real.startswith(f"/run/user/{os.getuid()}/gvfs/"):
        return "gvfs"
    t = fs_type_of(real)
    if t is not None and t in polled_fs_types():
        return t
    return None


# Base folders watched by any watcher in this process (realpath -> owner):
# two accounts never watch (and sync) the same folder, or one inside the
# other, even through a symlink.
_WATCHED_BASES: Dict[str, int] = {}

# ctypes binding for libc inotify calls
_libc = ctypes.CDLL("libc.so.6", use_errno=True)

_libc.inotify_init1.argtypes = [ctypes.c_int]
_libc.inotify_init1.restype = ctypes.c_int

_libc.inotify_add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
_libc.inotify_add_watch.restype = ctypes.c_int

_libc.inotify_rm_watch.argtypes = [ctypes.c_int, ctypes.c_int]
_libc.inotify_rm_watch.restype = ctypes.c_int


class FSWatcherError(Exception):
    """Base exception for filesystem watcher operations."""
    pass


class InotifyOverflowError(FSWatcherError):
    """Raised when the kernel inotify event queue overflows."""
    pass


class TopFolderContentDeletionNotice(FSWatcherError):
    """Raised when a synced root appears completely empty on disk while DB contains children."""
    pass


def are_mtimes_different(
    mtime1: float,
    mtime2: float,
    threshold: float = MTIME_TOLERANCE,
) -> bool:
    """Compare two filesystem modification times using standard 1.0s threshold."""
    return abs(mtime1 - mtime2) >= threshold


@dataclass
class RawINotifyEvent:
    """Raw parsed struct inotify_event from kernel."""
    wd: int
    mask: int
    cookie: int
    name: str

    @property
    def is_dir(self) -> bool:
        return bool(self.mask & IN_ISDIR)

    @property
    def is_close_write(self) -> bool:
        return bool(self.mask & IN_CLOSE_WRITE)

    @property
    def is_create(self) -> bool:
        return bool(self.mask & IN_CREATE)

    @property
    def is_delete(self) -> bool:
        return bool(self.mask & IN_DELETE)

    @property
    def is_moved_from(self) -> bool:
        return bool(self.mask & IN_MOVED_FROM)

    @property
    def is_moved_to(self) -> bool:
        return bool(self.mask & IN_MOVED_TO)

    @property
    def is_queue_overflow(self) -> bool:
        return bool(self.mask & IN_Q_OVERFLOW) or self.wd == -1


# Bytes of inotify events read and handled in one step of the event loop
# (about 500 events; 64 KiB, about 2,000, held the loop for 0.4 s each
# during an rm -r of 5,000 files). The kernel queue holds the rest.
READ_SIZE = 16384


class INotifyBinding:
    """Low-level binding to Linux inotify kernel facility."""

    def __init__(self) -> None:
        self.fd = _libc.inotify_init1(IN_NONBLOCK | IN_CLOEXEC)
        if self.fd < 0:
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err))

    def add_watch(self, path: Union[str, Path], mask: int = DEFAULT_WATCH_MASK) -> int:
        """Add or update an inotify watch on a directory path."""
        path_bytes = os.fsencode(str(path))
        wd = _libc.inotify_add_watch(self.fd, path_bytes, mask)
        if wd < 0:
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err))
        return wd

    def rm_watch(self, wd: int) -> None:
        """Remove an existing watch descriptor."""
        ret = _libc.inotify_rm_watch(self.fd, wd)
        if ret < 0:
            err = ctypes.get_errno()
            # Suppress EINVAL if watch already removed by kernel (e.g. unmounted/deleted)
            if err != errno.EINVAL:
                raise OSError(err, os.strerror(err))

    def read_events(self) -> List[RawINotifyEvent]:
        """Read and parse pending inotify events from the file descriptor, at
        most READ_SIZE bytes of them: the rest stay queued in the kernel for
        the next read, which the event loop calls as soon as it has run
        what is ready (the kernel hands out whole events only)."""
        events: List[RawINotifyEvent] = []
        try:
            data = os.read(self.fd, READ_SIZE)
        except BlockingIOError:
            return events
        except OSError as e:
            if e.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                return events
            raise

        offset = 0
        total = len(data)
        while offset + 16 <= total:
            wd, mask, cookie, length = struct.unpack_from("=iIII", data, offset)
            offset += 16
            name = ""
            if length > 0 and offset + length <= total:
                raw_name = data[offset : offset + length]
                name = raw_name.rstrip(b"\x00").decode("utf-8", errors="surrogateescape")
                offset += length
            events.append(RawINotifyEvent(wd=wd, mask=mask, cookie=cookie, name=name))

        return events

    def close(self) -> None:
        """Close the underlying inotify file descriptor."""
        if self.fd >= 0:
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = -1

    def __enter__(self) -> INotifyBinding:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()


def _dir_ino(p: Path) -> Optional[str]:
    try:
        st = os.lstat(p)
    except OSError:
        return None
    return f"{st.st_dev}/{st.st_ino}"


@dataclass
class DeletedItemRecord:
    node_id: int
    name: str
    fs_type: str
    size: int
    mtime: float
    ino: str
    expires_at: float
    missing_file: bool = False
    timer_handle: Optional[asyncio.TimerHandle] = None
    callback: Optional[Callable[[int], None]] = None
    moved_out: bool = False  # renamed away (unpaired MOVED_FROM), not deleted
    ino_alive: bool = False


# Expired delete records handed out per step of the event loop (DeletionTracker._on_timer).
EXPIRY_SLICE = 100


class DeletionTracker:
    """
    Buffers local delete events for a grace window (2.0s standard, 4.0s for missing files).
    If a corresponding CREATE or MOVED_TO arrives within the window and is
    that item, the deletion is reclaimed and converted to a LocalMove.

    Reclaimed regular files that moved outside the watch may have changed
    without a local event. Mark them for content verification on return.
    """

    def __init__(
        self,
        remove_delay: Optional[float] = None,
        remove_delay_missing: Optional[float] = None,
    ) -> None:
        t = get_timings()
        self.remove_delay = t.delete_delay if remove_delay is None else remove_delay
        self.remove_delay_missing = t.delete_delay_missing if remove_delay_missing is None else remove_delay_missing
        self._by_node_id: Dict[int, DeletedItemRecord] = {}
        # Each return gets a fresh token so a comparison already in progress
        # cannot clear a later return of the same file.
        self.content_unverified: Dict[int, object] = {}
        self._by_ino: Dict[str, int] = {}
        self._by_metadata: Dict[Tuple[str, str, int, float], int] = {}
        # Says whether a record still describes its item's row: the watcher
        # sets it. A record whose item was synced again since (a replacement
        # saved and uploaded, so the row records another inode, size or
        # mtime) is about a file that is long gone, and is ignored.
        self.validator: Optional[Callable[["DeletedItemRecord"], bool]] = None
        # Asked when a regular file's record expires, before its delete goes
        # out (the watcher sets it): a copy of the item still settling
        # elsewhere is that item moved. It returns the report of that move,
        # called once the record is gone, or None: the delete goes out.
        self.claim_on_expiry: Optional[Callable[["DeletedItemRecord"], Optional[Callable[[], None]]]] = None
        # Records whose window has ended, in the order their timers ran,
        # handed out EXPIRY_SLICE per step of the event loop (_drain_expired).
        self._expired: "deque[Tuple[int, DeletedItemRecord]]" = deque()
        self._draining = False
        self._drain_handle: Optional[asyncio.Handle] = None

    def mark_unverified(self, node_id: int) -> None:
        self.content_unverified[node_id] = object()

    def track(
        self,
        node_id: int,
        name: str,
        fs_type: str = FSItemType.REG.value,
        size: int = 0,
        mtime: float = 0.0,
        ino: str = "",
        missing_file: bool = False,
        callback: Optional[Callable[[int], None]] = None,
        moved_out: bool = False,
        ino_alive: bool = False,
    ) -> None:
        """Buffer a deletion event. `moved_out` and `ino_alive` say the item
        was renamed away, not deleted."""
        self.untrack(node_id)
        delay = self.remove_delay_missing if missing_file else self.remove_delay
        expires_at = time.time() + delay

        timer_handle: Optional[asyncio.TimerHandle] = None
        try:
            loop = asyncio.get_running_loop()
            timer_handle = loop.call_later(delay, self._on_timer, node_id)
        except RuntimeError:
            pass

        record = DeletedItemRecord(
            node_id=node_id,
            name=name,
            fs_type=fs_type,
            size=size,
            mtime=mtime,
            ino=str(ino),
            expires_at=expires_at,
            missing_file=missing_file,
            timer_handle=timer_handle,
            callback=callback,
            moved_out=moved_out,
            ino_alive=moved_out or ino_alive,
        )
        self._by_node_id[node_id] = record
        if ino:
            self._by_ino[str(ino)] = node_id
        meta_key = (name, fs_type, size, round(mtime, 1))
        self._by_metadata[meta_key] = node_id

    def reclaim(
        self,
        ino: Optional[str] = None,
        name: Optional[str] = None,
        fs_type: Optional[str] = None,
        size: Optional[int] = None,
        mtime: Optional[float] = None,
    ) -> Optional[int]:
        """Attempt to reclaim a deleted node by (inode, type, size, mtime)
        or (name, type, size, mtime) match."""
        # 1. Inode match (type, size, mtime).
        if ino and str(ino) in self._by_ino:
            node_id = self._by_ino[str(ino)]
            record = self._live(node_id)
            if record and self._same_file(record, fs_type, size, mtime):
                if record.moved_out and record.fs_type == FSItemType.REG.value:
                    self.mark_unverified(node_id)
                self.untrack(node_id)
                return node_id

        # 2. Metadata secondary match
        if name is not None and fs_type is not None and size is not None and mtime is not None:
            meta_key = (name, fs_type, size, round(mtime, 1))
            if meta_key in self._by_metadata:
                node_id = self._by_metadata[meta_key]
                record = self._live(node_id)
                if record:
                    self.untrack(node_id)
                    return node_id

        return None

    def _live(self, node_id: int) -> Optional[DeletedItemRecord]:
        """The record of `node_id` if it is unexpired and still describes the
        item's row. A record with a timer on the event loop is unexpired
        until its expiry has run (and untracked it), whatever the clock says:
        its timer may run late on a busy loop, and expiries that run out
        together wait in a queue for their slice (_on_timer). Until then its
        delete has not gone out, so a copy that settles meanwhile is still
        that item moved (before: it was taken for a new file, and the item
        was trashed in Drive when its turn came). Only a record without a
        loop timer goes by its expiry time."""
        record = self._by_node_id.get(node_id)
        if record is None or (record.timer_handle is None and record.expires_at < time.time()):
            return None
        if self.validator is not None and not self.validator(record):
            return None
        return record

    @staticmethod
    def _same_file(record: "DeletedItemRecord", fs_type: Optional[str], size: Optional[int],
                   mtime: Optional[float]) -> bool:
        if fs_type is not None and fs_type != record.fs_type:
            return False
        if record.fs_type == FSItemType.DIR.value:
            return True
        if size is not None and size != record.size:
            return False
        if mtime is not None and abs(mtime - record.mtime) >= MTIME_TOLERANCE:
            return False
        return True

    def _record_under(self, ino: str) -> Optional[DeletedItemRecord]:
        nid = self._by_ino.get(str(ino)) if ino else None
        return self._live(nid) if nid is not None else None

    def record_for_ino(self, ino: str) -> Optional[DeletedItemRecord]:
        """The unexpired record of an item renamed away (an unpaired
        MOVED_FROM) that had this inode: the inode is alive, so it is
        evidence that an entry with it is that item. An item that was
        deleted has none: its inode number is free for any new file."""
        rec = self._record_under(ino)
        return rec if rec is not None and rec.ino_alive else None

    def node_for_ino(self, ino: str) -> Optional[int]:
        rec = self._record_under(ino)
        return rec.node_id if rec is not None else None

    def was_deleted_under(self, ino: str) -> bool:
        """An unexpired record of an item that was deleted (not renamed away)
        is tracked under this inode: the number is free to be given to any new
        file, so an entry that has it is no more that item for it."""
        rec = self._record_under(ino)
        return rec is not None and not rec.ino_alive

    def has_record_for_ino(self, ino: str) -> bool:
        """An unexpired record, renamed away or deleted, is tracked under this
        inode (not evidence of anything: the watcher may still pair it)."""
        return self._record_under(ino) is not None

    def untrack(self, node_id: int) -> None:
        """Cancel timer and remove a node from all deletion tracker indexes."""
        record = self._by_node_id.pop(node_id, None)
        if record:
            if record.timer_handle:
                record.timer_handle.cancel()
            if record.ino in self._by_ino:
                self._by_ino.pop(record.ino, None)
            meta_key = (record.name, record.fs_type, record.size, round(record.mtime, 1))
            self._by_metadata.pop(meta_key, None)

    def _on_timer(self, node_id: int) -> None:
        """A record's window has ended. Its expiry (_on_expired: the claim,
        then the delete's callback, a lookup in the database each) is queued
        and run EXPIRY_SLICE at a time, one slice per step of the event
        loop: the records of an rm -r share one delay, so their timers all
        run out in the same step, and running every expiry there held the
        loop for seconds with 5,000 files (no IPC answered meanwhile)."""
        record = self._by_node_id.get(node_id)
        if record is None:
            return
        self._expired.append((node_id, record))
        if not self._draining:
            self._draining = True
            self._drain_handle = asyncio.get_running_loop().call_soon(self._drain_expired)

    def _drain_expired(self) -> None:
        """Run the next slice of queued expiries; a record reclaimed or
        tracked again since its timer ran is skipped (a new one has its own
        timer). The records still queued are tracked, so they still count as
        pending work."""
        for _ in range(EXPIRY_SLICE):
            if not self._expired:
                break
            node_id, record = self._expired.popleft()
            if self._by_node_id.get(node_id) is record:
                try:
                    self._on_expired(node_id)
                except Exception:  # as the loop does for a timer's callback: the others still run
                    logger.exception("Error while expiring the delete record of node %s", node_id)
        if self._expired:
            self._drain_handle = asyncio.get_running_loop().call_soon(self._drain_expired)
        else:
            self._draining = False
            self._drain_handle = None

    def _on_expired(self, node_id: int) -> None:
        record = self._by_node_id.get(node_id)
        if record:
            if self.claim_on_expiry is not None and record.fs_type == FSItemType.REG.value:
                try:
                    report = self.claim_on_expiry(record)
                except Exception:
                    logger.exception("Error while matching new files with deleted item %s", node_id)
                    report = None
                if report is not None:
                    self.untrack(node_id)
                    report()
                    return
            cb = record.callback
            self.untrack(node_id)
            if cb:
                cb(node_id)

    def clear(self) -> None:
        """Clear all buffered deletion records and cancel active timers."""
        for node_id in list(self._by_node_id.keys()):
            self.untrack(node_id)
        self._expired.clear()
        if self._drain_handle is not None:
            self._drain_handle.cancel()
            self._drain_handle = None
        self._draining = False


class MoveTracker:
    """Tracks in-flight cloud moves (node_id -> (new_parent_id, new_name)) during transfer."""

    def __init__(self) -> None:
        self._moves: Dict[int, Tuple[int, str]] = {}

    def track(self, node_id: int, new_parent_id: int, new_name: str) -> None:
        """Register an in-flight cloud move operation."""
        self._moves[node_id] = (new_parent_id, new_name)

    def untrack(self, node_id: int) -> None:
        """Unregister an in-flight cloud move."""
        self._moves.pop(node_id, None)

    def get_moved_location(self, node_id: int) -> Optional[Tuple[int, str]]:
        """Return (new_parent_id, new_name) if currently moving."""
        return self._moves.get(node_id)

    def is_moving(self, node_id: int) -> bool:
        """Check if node is currently moving."""
        return node_id in self._moves

    def clear(self) -> None:
        """Clear all move tracking entries."""
        self._moves.clear()


@dataclass
class FSEvent:
    """High-level filesystem event dispatched to changer work."""
    op: Any
    path: Path
    origin_root: Optional[Path] = None
    node_id: Optional[int] = None
    cookie: int = 0
    # For a paired move: where the item was (its node may be unknown yet).
    src_path: Optional[Path] = None


@dataclass
class PendingMove:
    cookie: int
    src_path: Path
    is_dir: bool
    timestamp: float
    timer: Optional[asyncio.TimerHandle | asyncio.Task[None]] = None
    seen: float = field(default_factory=time.monotonic)  # when the MOVED_FROM was read


def remove_local_item(
    path: Union[str, Path],
    db: Optional[AccountSyncDB] = None,
    node_id: Optional[int] = None,
    ignore_matcher: Optional[IgnoreMatcher] = None,
) -> bool:
    """
    Safely remove a local item from the filesystem.

    Moves it to the FreeDesktop Trash on its own filesystem (by rename; see
    yagds.sync.fsops.move_to_trash). If that is not possible the item stays
    where it is and False is returned: nothing is ever
    unlinked. Non-empty directories containing files are NEVER removed.
    """
    # The entry itself, never what a symlink at that path points to.
    target = Path(os.path.abspath(str(path)))
    if not os.path.lexists(target):
        if db is not None and node_id is not None:
            db.delete_synced_item_from_fs(node_id)
        return True

    # If directory, ensure it is completely empty of non-excluded files
    if target.is_dir() and not target.is_symlink():
        try:
            entries = list(target.iterdir())
        except OSError:
            return False

        if entries:
            non_excluded: List[Path] = []
            for e in entries:
                if is_excluded_file(e.name) or is_temp_download_file(e.name):
                    continue
                if ignore_matcher and ignore_matcher.is_ignored(e, is_dir=e.is_dir(), full_path=e):
                    continue
                non_excluded.append(e)

            if non_excluded:
                # Directory contains un-synced or ignored files; preserve it
                logger.info("Directory not empty while removing: %s", target)
                return False

    # 1-2. FreeDesktop Trash, by rename only (yagds.sync.fsops.move_to_trash):
    #    never a copy across filesystems, never a delete.
    from .fsops import move_to_trash

    trashed = move_to_trash(target)

    # 3. No permanent-delete fallback: if the item could
    #    not be trashed it stays where it is and the caller reports an error.
    if not trashed:
        logger.warning("Could not move %s to the trash; leaving it in place", target)
        return False

    if db is not None and node_id is not None:
        db.delete_synced_item_from_fs(node_id)

    return True


def scan_directory(
    dir_path: Union[str, Path],
    parent_node_id: int,
    db: AccountSyncDB,
    ignore_matcher: Optional[IgnoreMatcher] = None,
    is_root: bool = False,
    temp_is_stale: Optional[Callable[[str], bool]] = None,
) -> List[FSEvent]:
    """
    Compare local directory entries on disk against AccountSyncDB fs_items.
    Emits LocalAdd, LocalModify, LocalMove, and LocalDelete(missing_file=True).
    Guards empty roots from wiping remote data. A download temp file that
    `temp_is_stale(name)` says no download can resume is deleted.
    """
    resolved_dir = Path(dir_path).resolve()
    if not resolved_dir.exists() or not resolved_dir.is_dir():
        return []

    events: List[FSEvent] = []

    synced_children: Dict[int, FSItem] = db.get_fs_children(parent_node_id)
    by_name: Dict[str, FSItem] = {item.fs_name: item for item in synced_children.values()}

    try:
        entries = list(os.scandir(resolved_dir))
    except (PermissionError, OSError):
        return []

    disk_items: List[os.DirEntry] = []
    for entry in entries:
        if is_temp_download_file(entry.name):
            # Stale partial downloads (no download can resume them) are
            # deleted; without a judge, only those older than an hour.
            try:
                if temp_is_stale is not None:
                    stale = temp_is_stale(entry.name)
                else:
                    stale = time.time() - entry.stat().st_mtime > 3600
                if stale:
                    logger.info("Permanently deleting the stale download temp file %s", entry.path)
                    os.unlink(entry.path)
            except OSError:
                pass
            continue
        disk_items.append(entry)

    # Empty-Root Unmount Safety Guard: "empty" ignores excluded names.
    meaningful = [e for e in disk_items if not is_excluded_file(e.name)]
    if is_root and len(meaningful) == 0 and len(synced_children) > 0:
        msg = (
            f"All items in base folder {resolved_dir} are missing. "
            f"Pausing local refresh to protect cloud data."
        )
        logger.warning(msg)
        if not any(n.error_type == "TOP_FOLDER_CONTENT_DELETION" for n in db.list_notices()):
            db.add_notice(
                ErrorNotice(
                    node_id=parent_node_id,
                    error_type="TOP_FOLDER_CONTENT_DELETION",
                    message=msg,
                    path=str(resolved_dir),
                    options=["RETRY", "UNSYNC", "DISMISS"],
                )
            )
        raise TopFolderContentDeletionNotice(msg)

    # Compare entries on disk against database
    for entry in disk_items:
        entry_path = Path(entry.path)
        is_directory = entry.is_dir(follow_symlinks=False)

        if ignore_matcher and ignore_matcher.is_ignored(
            entry_path, is_dir=is_directory, full_path=entry_path
        ):
            if entry.name in by_name:
                matched_item = by_name.pop(entry.name)
                events.append(
                    FSEvent(
                        op=LocalIgnore(synced_id=matched_item.node_id),
                        path=entry_path,
                        node_id=matched_item.node_id,
                    )
                )
            continue

        try:
            stat_res = entry.stat(follow_symlinks=False)
        except OSError as exc:
            # an entry whose stat fails is skipped, never reported as
            # missing. Take it out of the tracked-name map first, or the loop
            # below would turn it into LocalDelete(missing_file=True).
            by_name.pop(entry.name, None)
            logger.warning("Cannot stat %s (%s); skipping it in this scan", entry_path, exc)
            continue

        if entry.name in by_name:
            matched_item = by_name.pop(entry.name)
            disk_type = FSItemType.DIR.value if is_directory else FSItemType.REG.value
            if matched_item.fs_type != disk_type:
                # warn, emit nothing for this entry.
                logger.warning("Type of the file changed from %s to %s: %s", matched_item.fs_type, disk_type,
                               entry_path)
                continue
            if not is_directory:
                diff_mtime = are_mtimes_different(stat_res.st_mtime, matched_item.fs_mtime)
                diff_size = (stat_res.st_size != matched_item.fs_size)
                if diff_mtime or diff_size:
                    events.append(
                        FSEvent(
                            op=LocalModify(file_info=matched_item),
                            path=entry_path,
                            node_id=matched_item.node_id,
                        )
                    )
            else:
                events.extend(
                    scan_directory(
                        entry_path,
                        parent_node_id=matched_item.node_id,
                        db=db,
                        ignore_matcher=ignore_matcher,
                        is_root=False,
                        temp_is_stale=temp_is_stale,
                    )
                )
        else:
            # Untracked entry. The scan itself compares no inodes;
            # the engine pairs it with a synced item
            # missing elsewhere (AccountSyncContext._pair_scan_moves).
            events.append(
                FSEvent(
                    op=LocalAdd(name=entry.name, from_refresh=True),
                    path=entry_path,
                )
            )

    # Any remaining entries in by_name are missing from disk
    for missing_name, missing_item in by_name.items():
        missing_path = resolved_dir / missing_name
        events.append(
            FSEvent(
                op=LocalDelete(file_info=missing_item, missing_file=True),
                path=missing_path,
                node_id=missing_item.node_id,
            )
        )

    return events


def scan_tree(
    root_path: Union[str, Path],
    top_node_id: int,
    db: AccountSyncDB,
    ignore_matcher: Optional[IgnoreMatcher] = None,
) -> List[FSEvent]:
    """Perform a full hierarchical directory scan starting at the synced root."""
    return scan_directory(
        dir_path=root_path,
        parent_node_id=top_node_id,
        db=db,
        ignore_matcher=ignore_matcher,
        is_root=True,
    )


# The largest file the watcher reads, in the inotify handler on the event
# loop, to compare it with a deleted item it may be (see _claim_settling_copy).
# An MD5 read of 1 MiB took 3 ms from the page cache and 10 ms from an ext4
# disk with the pages dropped (about one account-DB commit on a real disk);
# 4 MiB took 7 and 22 ms, 16 MiB 20 and 77 ms.
WATCHER_READ_LIMIT = 1 << 20


def hash_regular_file(path: Union[str, Path], st: os.stat_result) -> Tuple[str, Optional[str]]:
    """MD5 of the regular file `st` (an lstat of `path`) describes. Blocking.
    Returns (status, md5 hex digest):
    - "ok": read whole, and the file did not change while it was read;
    - "gone": the path is not there any more (ENOENT, ENOTDIR);
    - "changed": it is not the file `st` described (another inode, not a
      regular file now, another size or mtime), or it changed while read
      (it is read up to one byte past the size `st` gives, never further:
      a file that grew is not read to its new end);
    - "unknown": it cannot be read (EACCES, EPERM, EIO, ...). That is not
      "other content": the caller must not conclude anything from it.
    Nothing but a regular file is read: it is opened with O_NOFOLLOW and
    O_NONBLOCK (a named pipe, a device or a symlink never blocks or is
    followed) and confirmed by fstat to be the same device and inode as the
    lstat before the first byte is read."""
    if not statmod.S_ISREG(st.st_mode):
        return "changed", None
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(path, flags)
    except (FileNotFoundError, NotADirectoryError):
        return "gone", None
    except OSError:
        return "unknown", None
    try:
        before = os.fstat(fd)
        if (not statmod.S_ISREG(before.st_mode) or (before.st_dev, before.st_ino) != (st.st_dev, st.st_ino)
                or (before.st_size, before.st_mtime_ns) != (st.st_size, st.st_mtime_ns)):
            return "changed", None
        h = hashlib.md5()
        bound, done = st.st_size + 1, 0
        while done < bound:
            block = os.read(fd, min(1 << 20, bound - done))
            if not block:
                break
            h.update(block)
            done += len(block)
        after = os.fstat(fd)
        if done != st.st_size or (after.st_size, after.st_mtime_ns) != (before.st_size, before.st_mtime_ns):
            return "changed", None
        return "ok", h.hexdigest()
    except OSError:
        return "unknown", None
    finally:
        os.close(fd)


class LocalFSWatcher:
    """
    Real-time filesystem event monitor built on inotify with asyncio integration.

    Provides zero-polling event delivery, recursive directory watching, cookie-based
    move pairing, deletion buffering, and unmount safety protection.
    """

    def __init__(
        self,
        db: Optional[AccountSyncDB] = None,
        ignore_matcher: Optional[IgnoreMatcher] = None,
        deletion_tracker: Optional[DeletionTracker] = None,
        move_tracker: Optional[MoveTracker] = None,
        on_event: Optional[Callable[[FSEvent], None]] = None,
    ) -> None:
        self.db = db
        self.ignore_matcher = ignore_matcher or (IgnoreMatcher(db=db) if db else None)
        self.deletion_tracker = deletion_tracker or DeletionTracker()
        self.deletion_tracker.validator = self._record_current
        self.deletion_tracker.claim_on_expiry = self._claim_settling_copy
        self.move_tracker = move_tracker or MoveTracker()
        self.on_event = on_event

        self.binding = INotifyBinding()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._running = False

        self._wd_to_path: Dict[int, Path] = {}
        self._path_to_wd: Dict[Path, int] = {}
        # "dev/ino" of the directory each watch was added on: a watch follows
        # its inode, so a path whose directory was moved away and replaced
        # by a new one ("mv A archive/; mkdir A") must get a watch of its own.
        self._wd_ino: Dict[int, str] = {}
        self._base_paths: Dict[Path, int] = {}
        self._ignored_lock = asyncio.Lock()
        self._ignored_index = None
        self._pending_moves: Dict[int, PendingMove] = {}
        # Base folders: the "dev/ino" each was watched at (a base folder
        # moved away and replaced by another folder is not the same one),
        # the ones gone (moved, deleted, unmounted: their top is halted
        # until they are back), the ones with folders left unwatched at the
        # watch limit, and the ones on a network filesystem. The last two
        # are scanned periodically.
        self._base_ino: Dict[Path, str] = {}
        self._lost: Dict[Path, int] = {}
        # Base folders whose own watch reported them deleted or unmounted (or
        # whose watch the kernel removed with the report lost): the folder at
        # that path now is not the one that was watched, whatever its inode
        # number (a freed one is handed out again at once). The value is why:
        # "deleted" (also a watch found dead after lost events; the folder
        # can never come back as itself) or "unmounted".
        self._base_gone: Dict[Path, str] = {}
        self._limited: Dict[Path, int] = {}
        self._network: Dict[Path, str] = {}
        # New regular files waiting for their CLOSE_WRITE: path ->
        # ((size, mtime_ns, ino) last seen, settle timer).
        self._pending_creates: Dict[Path, Tuple[Optional[Tuple[int, int, int]], Optional[asyncio.TimerHandle]]] = {}
        self._enospc = False
        # Callbacks set by the account context (local_events.py): a base
        # folder's own event (moved, deleted, unmounted); events lost (queue
        # overflow); a folder that could not be watched (watch limit).
        self.on_base_change: Optional[Callable[[Path, int, str], None]] = None
        self.on_lost_events: Optional[Callable[[str], None]] = None
        self.on_watch_limit: Optional[Callable[[Path, int], None]] = None
        # Test mode only: behave as if fs.inotify.max_user_watches allowed
        # this many watches (the real limit is per user and needs root).
        self._test_watch_limit: Optional[int] = None
        lim = os.environ.get("YAGDS_TEST_WATCH_LIMIT")
        if lim and is_test_mode():
            try:
                self._test_watch_limit = int(lim)
            except ValueError:
                pass

    def _find_node_for_path(self, item_path: Path) -> Optional[SyncNode]:
        """Locate SyncNode for a given path using registered sync roots or DB traversal."""
        if not self.db:
            return None
        resolved = item_path.resolve()
        for base_root, top_node_id in self._base_paths.items():
            try:
                rel = resolved.relative_to(base_root)
                curr = self.db.get_node(top_node_id)
                if not curr:
                    continue
                found = True
                for part in rel.parts:
                    child = self.db.find_node_by_fs_name(curr.node_id, part)
                    if not child:
                        found = False
                        break
                    curr = child
                if found and curr.node_id != top_node_id:
                    return curr
            except ValueError:
                continue
        return self.db.find_node_by_path(item_path)

    def start(self, loop: Optional[asyncio.AbstractEventLoop] = None) -> None:
        """Register the inotify file descriptor with the running asyncio event loop."""
        if self._running:
            return
        self._loop = loop or asyncio.get_running_loop()
        self._loop.add_reader(self.binding.fd, self._on_readable)
        self._running = True

    def stop(self) -> None:
        """Unregister reader and close inotify binding."""
        if not self._running:
            return
        self._running = False
        if self._loop and not self._loop.is_closed():
            try:
                self._loop.remove_reader(self.binding.fd)
            except Exception:
                pass
        self.binding.close()
        self.deletion_tracker.clear()
        self.move_tracker.clear()
        for pending in self._pending_moves.values():
            if pending.timer:
                pending.timer.cancel()
        self._pending_moves.clear()
        for _sig, t in self._pending_creates.values():
            if t is not None:
                t.cancel()
        self._pending_creates.clear()
        for real, owner in list(_WATCHED_BASES.items()):
            if owner == id(self):
                del _WATCHED_BASES[real]

    def refusal_reason(self, root_path: Union[str, Path], top_node_id: int = SpecialRootID.MAIN.value
                       ) -> Optional[str]:
        """Why a base folder must not be watched: the root of the filesystem, or a folder (through any
        symlink) that another account already syncs, or that holds or lies
        inside one. None when it may be watched."""
        real = os.path.realpath(str(root_path))
        if real == "/":
            return "it is the root of the filesystem"
        for other, owner in _WATCHED_BASES.items():
            if owner == id(self):
                continue
            if real == other:
                return f"another account already syncs {other}"
            if real.startswith(other + "/"):
                # Nested inside another account's base folder: that account
                # skips this one (see ignore.py), so
                # each folder is synced by one account.
                continue
            if other.startswith(real + "/"):
                continue  # holds another account's base folder: skipped here (ignore.py)
        for p, t in self._base_paths.items():
            if t != top_node_id and str(p) == real:
                return "it is already watched as another base folder"
        return None

    def add_synced_root(
        self,
        root_path: Union[str, Path],
        top_node_id: int = SpecialRootID.MAIN.value,
    ) -> bool:
        """Register and recursively watch a sync root directory. Returns
        False, watching nothing, when the folder is refused (refusal_reason)."""
        resolved = Path(root_path).resolve()
        why = self.refusal_reason(resolved, top_node_id)
        if why is not None:
            logger.warning("Not watching %s: %s", resolved, why)
            return False
        self._base_paths[resolved] = top_node_id
        _WATCHED_BASES[str(resolved)] = id(self)
        self._lost.pop(resolved, None)
        self._base_gone.pop(resolved, None)
        ino = _dir_ino(resolved)
        if ino is not None:
            self._base_ino[resolved] = ino
        reason = requires_polling(resolved)
        if reason is not None:
            if resolved not in self._network:
                logger.info("Base folder %s is on a %s filesystem, whose watch may miss changes made elsewhere: "
                            "it is scanned every %g s as well", resolved, reason, watch_timings().polling)
            self._network[resolved] = reason
        else:
            self._network.pop(resolved, None)
        self.watch_tree(resolved)
        return True

    def remove_synced_root(self, root_path: Union[str, Path]) -> None:
        """Remove a sync root and unwatch all its subdirectories."""
        resolved = self._base_key(root_path)
        self._base_paths.pop(resolved, None)
        self._forget_base(resolved)
        self.unwatch_tree(resolved)

    def _forget_base(self, base: Path) -> None:
        if _WATCHED_BASES.get(str(base)) == id(self):
            del _WATCHED_BASES[str(base)]
        self._base_ino.pop(base, None)
        self._base_gone.pop(base, None)
        self._limited.pop(base, None)
        self._network.pop(base, None)

    # -- base folders: present, lost, polled ----------------------------------------------

    def base_present(self, base: Union[str, Path]) -> bool:
        """The base folder is there and is the folder that was watched (not
        moved away, deleted, unmounted, or replaced by another folder). A
        base folder whose own watch reported it deleted or unmounted is not:
        a folder made at its path since has the same inode number when the
        filesystem handed the freed one out again, and that is a new folder.
        """
        p = Path(base)
        if p in self._lost or p in self._base_gone:
            return False
        cur = _dir_ino(p)
        if cur is None or not p.is_dir():
            return False
        rec = self._base_ino.get(p)
        return rec is None or rec == cur

    def base_mounted(self, base: Union[str, Path]) -> bool:
        """The base folder is registered as a base (`add_synced_root`: watched,
        or left unwatched at the watch limit) and not lost or seen gone."""
        p = self._base_key(base)
        if p not in self._base_paths:
            p = Path(os.path.realpath(str(base)))
        return p in self._base_paths and p not in self._lost and p not in self._base_gone

    def base_deleted(self, base: Union[str, Path]) -> bool:
        """The base folder's own watch reported it deleted (or the kernel
        removed the watch and the report was lost): the folder is gone for
        good, and one at its path later is a new folder, whatever inode
        number it has. A moved or unmounted base folder can come back as
        itself, so those are not this."""
        return self._base_gone.get(Path(base)) == "deleted"

    def _watch_key(self, path: Union[str, Path]) -> Path:
        """The path a watch is recorded under, for a path given to unwatch:
        a path at or below a base folder is recorded as it is (made from the
        base's registered path), and is never followed through a symlink
        that is there now (a base folder or a folder in it replaced by a
        symlink to another watched folder: that folder's watches are not
        this path's). Any other path: the folders above it resolved, the
        last part not followed."""
        p = Path(os.path.abspath(str(path)))
        if p in self._path_to_wd or any(p == b or b in p.parents for b in (*self._base_paths, *self._lost)):
            return p
        return p.parent.resolve() / p.name

    def _base_key(self, base: Union[str, Path]) -> Path:
        """The path a base folder is registered under (`add_synced_root`
        resolves it) for a base path given as the account knows it: the
        folders above it resolved, the last part not followed (a symlink
        there is not the base folder)."""
        p = Path(base)
        if p in self._base_paths or p in self._lost:
            return p
        return p.parent.resolve() / p.name

    def drop_base(self, base: Union[str, Path]) -> Optional[int]:
        """A watched base folder is gone: stop watching everything below it
        (a moved folder's watches would go on reporting under its old
        paths) and remember it as lost until it is back. Only its own
        watches go (`unwatch_tree`), never those of a folder a symlink now
        at its path leads to. Returns its top."""
        p = self._base_key(base)
        top = self._base_paths.pop(p, None)
        if top is None:
            return self._lost.get(p)
        self._lost[p] = top
        self._forget_base(p)
        self.unwatch_tree(p)
        for cookie, pm in list(self._pending_moves.items()):
            if pm.src_path == p or p in pm.src_path.parents:
                del self._pending_moves[cookie]
                if pm.timer:
                    pm.timer.cancel()
        for q in [q for q in self._pending_creates if p in q.parents]:
            _sig, t = self._pending_creates.pop(q)
            if t is not None:
                t.cancel()
        return top

    def remember_missing(self, base: Path, top: int) -> None:
        """Include folders unavailable at startup in the regular device check."""
        self._lost[base] = top

    def lost_bases(self) -> Dict[Path, int]:
        return dict(self._lost)

    def forget_lost(self, base: Union[str, Path]) -> None:
        self._lost.pop(Path(base), None)

    def in_lost_base(self, path: Union[str, Path]) -> bool:
        p = Path(os.path.abspath(str(path)))
        return any(p == b or b in p.parents for b in self._lost)

    def polled_bases(self) -> Dict[Path, Tuple[int, str]]:
        """Base folders to scan periodically: path -> (top, reason), the
        reason being the network filesystem type (scanned at the polling
        interval) or "watch-limit" (at the unwatched-folders interval)."""
        out: Dict[Path, Tuple[int, str]] = {}
        for p, top in self._base_paths.items():
            if p in self._network:
                out[p] = (top, self._network[p])
            elif p in self._limited:
                out[p] = (top, "watch-limit")
        return out

    def is_limited(self, base: Path) -> bool:
        return base in self._limited

    def retry_limited(self, base: Path) -> bool:
        """Try again to watch what the watch limit left unwatched below
        `base`. True when everything is watched now."""
        if base not in self._base_paths:
            return False
        self._limited.pop(base, None)
        self.watch_tree(base)
        if base in self._limited:
            return False
        logger.info("Every folder in %s is watched again", base)
        return True

    def _base_of(self, path: Path) -> Optional[Path]:
        best: Optional[Path] = None
        for b in self._base_paths:
            if (path == b or b in path.parents) and (best is None or len(str(b)) > len(str(best))):
                best = b
        return best

    def _on_watch_limit(self, path: Path) -> None:
        self._enospc = True
        base = self._base_of(path)
        if base is None or base in self._limited:
            return
        top = self._base_paths[base]
        self._limited[base] = top
        logger.warning("inotify watch limit (fs.inotify.max_user_watches) reached at %s: not every folder in %s "
                       "is watched; it is scanned every %g s instead", path, base, watch_timings().unwatched_poll)
        if self.on_watch_limit is not None:
            try:
                self.on_watch_limit(base, top)
            except Exception:
                logger.exception("Error in watch-limit callback")

    def watch_directory(self, path: Union[str, Path]) -> Optional[int]:
        """Add an inotify watch on a single directory."""
        resolved = Path(path).resolve()
        cur = _dir_ino(resolved)
        if resolved in self._path_to_wd:
            wd = self._path_to_wd[resolved]
            if cur is None or self._wd_ino.get(wd) in (None, cur):
                return wd
            # The watched directory was moved away and another one now has
            # its name: forget the path of the old watch (it keeps watching
            # the moved directory and gets its new path when that is watched).
            self._forget_path(resolved)
        try:
            if self._test_watch_limit is not None and len(self._wd_to_path) >= self._test_watch_limit:
                raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))
            wd = self.binding.add_watch(resolved, DEFAULT_WATCH_MASK)
            old = self._wd_to_path.get(wd)
            if old is not None and old != resolved and self._path_to_wd.get(old) == wd:
                del self._path_to_wd[old]  # same inode seen again at a new path
            self._wd_to_path[wd] = resolved
            self._path_to_wd[resolved] = wd
            if cur is not None:
                self._wd_ino[wd] = cur
            return wd
        except OSError as e:
            if e.errno == errno.ENOSPC:
                # the folder stays unwatched; its base folder is
                # scanned periodically instead (never a scan from here).
                self._on_watch_limit(resolved)
                return None
            elif e.errno in (errno.ENOENT, errno.EACCES):
                return None
            raise

    def unwatch_directory(self, path: Union[str, Path]) -> None:
        """Unregister inotify watch for a single directory."""
        resolved = self._watch_key(path)
        wd = self._path_to_wd.pop(resolved, None)
        if wd is not None:
            if self._wd_to_path.get(wd) not in (None, resolved):
                return  # the same watch now stands for another path: keep it
            self._wd_to_path.pop(wd, None)
            self._wd_ino.pop(wd, None)
            try:
                self.binding.rm_watch(wd)
            except OSError:
                pass

    def _forget_path(self, p: Path) -> None:
        """Drop the path of a watch without removing the watch."""
        wd = self._path_to_wd.pop(p, None)
        if wd is not None and self._wd_to_path.get(wd) == p:
            del self._wd_to_path[wd]

    # How long an index of the ignored folders' content is reused (their
    # content is not watched, so nothing tells when it changes).
    IGNORED_INDEX_TTL = 2.0

    def find_in_ignored(self, ino: str) -> Optional[Tuple[Path, bool]]:
        """The (path, is_dir) of the item with inode key `ino` inside an
        ignored folder, if one is there."""
        if not ino:
            return None
        hit = self.cached_ignored_index().get(ino)
        if hit is None:
            return None
        try:
            st = os.lstat(hit[0])
        except OSError:
            return None
        if not is_tracked_inode(hit[0], st, ino) or statmod.S_ISDIR(st.st_mode) != hit[1]:
            return None
        return hit

    def cached_ignored_index(self) -> Dict[str, Tuple[Path, bool]]:
        """Read the snapshot prepared before the synchronous delete checks."""
        if self._ignored_index is None or not self.ignore_matcher or not self.ignore_matcher.rules:
            return {}
        return self._ignored_index[1]

    async def ignored_index(self, not_older_than: Optional[float] = None) -> Dict[str, Tuple[Path, bool]]:
        """'dev/ino' -> (path, is_dir) of what the folders the ignore rules
        match hold (index_rule_ignored_trees). Empty when there are no
        ignore rules. Their content is not watched, so nothing tells when it
        changes: the index is read again when it is older than
        IGNORED_INDEX_TTL and, with `not_older_than` (a time.monotonic()
        value), when it was not read after that time. A delete asks for an
        index read after the delete was observed (or after the start of
        this try of its work, or after the previous attempt of its request):
        a move into an ignored folder before that is in it, and deletes
        observed before one read share that read."""
        if self.ignore_matcher is None or not self.ignore_matcher.rules:
            return {}
        async with self._ignored_lock:
            # Recheck after waiting. A scan already running when a move
            # arrived may have passed its destination before the move.
            cached = self._ignored_index
            started = time.monotonic()
            if (cached is not None and started - cached[0] <= self._ignored_index_ttl()
                    and (not_older_than is None or cached[0] > not_older_than)):
                return cached[1]
            matcher = IgnoreMatcher(self.ignore_matcher.rules_text)
            if self.ignore_matcher.bases is not None:
                # Snapshot the mapping on the event loop before the worker reads it.
                bases = tuple(self.ignore_matcher.bases())
                matcher.bases = lambda: bases
            index, complete = await asyncio.to_thread(
                index_rule_ignored_trees, list(self._path_to_wd), matcher)
            if not complete:
                logger.debug("Ignored folders hold too many items to look for moved synced items in all of them")
            logger.debug("Read the ignored folders: %d entries", len(index))
            self._ignored_index = (started, index)
            return index

    def _ignored_index_ttl(self) -> float:
        """IGNORED_INDEX_TTL; in test mode YAGDS_TEST_IGNORED_INDEX_TTL can
        set it out of the way, so that only the read-after rule can make a
        delete see a fresh index."""
        return _env_float("YAGDS_TEST_IGNORED_INDEX_TTL", self.IGNORED_INDEX_TTL) if is_test_mode() \
            else self.IGNORED_INDEX_TTL

    def is_live_watch(self, p: Path) -> bool:
        """`p` is watched by a watch on the directory that is there now."""
        wd = self._path_to_wd.get(p)
        if wd is None:
            return False
        cur = _dir_ino(p)
        return cur is not None and self._wd_ino.get(wd) == cur

    def drop_stale_watches(self, root: Path) -> None:
        """Forget the paths at or below `root` whose watches stand for
        directories that are no longer there (moved away, with a new
        directory made at the old name)."""
        for p in [q for q in self._path_to_wd if q == root or root in q.parents]:
            if not self.is_live_watch(p):
                self._forget_path(p)

    def watch_tree(self, root_path: Union[str, Path]) -> None:
        """Recursively walk and add inotify watches to all non-ignored subdirectories."""
        resolved_root = Path(root_path).resolve()
        self._enospc = False
        for dirpath, dirnames, _ in os.walk(resolved_root, followlinks=False):
            dp = Path(dirpath)
            if self.ignore_matcher and self.ignore_matcher.is_ignored(
                dp, is_dir=True, full_path=dp, sync_root=resolved_root
            ):
                dirnames.clear()
                continue
            self.watch_directory(dp)
            if self._enospc:
                break  # no watch can be added now: the rest would fail the same way

    def remap_tree(self, old_root: Union[str, Path], new_root: Union[str, Path]) -> None:
        """A watched folder was renamed or moved inside the watched tree. An
        inotify watch follows the inode, so the watches of the folder and of
        everything below it stay valid: only the paths they stand for change.
        Rewriting them (instead of dropping and re-adding the watches) keeps
        the events already queued for those watches, which would otherwise
        be lost with every change made just before or after the move."""
        old, new = Path(old_root), Path(new_root)
        moved = [p for p in self._path_to_wd if p == old or old in p.parents]
        entries = [(p, self._path_to_wd.pop(p)) for p in moved]
        for p, wd in entries:
            np = new / p.relative_to(old)
            stale = self._path_to_wd.pop(np, None)
            if stale is not None and stale != wd:
                self._wd_to_path.pop(stale, None)
            self._path_to_wd[np] = wd
            self._wd_to_path[wd] = np

    def unwatch_tree(self, root_path: Union[str, Path]) -> None:
        """Recursively unwatch all subdirectories under root_path: the
        watches recorded at or below that path (`_watch_key`), not those of
        whatever folder a symlink at the path leads to now."""
        resolved_root = self._watch_key(root_path)
        to_remove = [
            p for p in self._path_to_wd if p == resolved_root or resolved_root in p.parents
        ]
        for p in to_remove:
            self.unwatch_directory(p)

    def _on_readable(self) -> None:
        """Callback invoked by the event loop when data is ready on the inotify fd."""
        raw_events = self.binding.read_events()
        for raw in raw_events:
            self._process_raw_event(raw)

    def process_pending_events(self) -> None:
        """Synchronously read and process pending events (for non-async usage or testing)."""
        self._on_readable()

    def _process_raw_event(self, raw: RawINotifyEvent) -> None:
        """Process a single raw inotify event and dispatch higher-level FSEvent."""
        # 1. Queue overflow: events were lost. Only a scan of every base
        #    folder (the scan pass, each top's guard first) decides what
        #    changed meanwhile (events are not dropped until the next start).
        if raw.is_queue_overflow:
            logger.warning("inotify event queue overflowed: events were lost; scanning every base folder")
            self._on_events_lost("overflow")
            return

        if raw.mask & IN_IGNORED:
            # The kernel removed this watch (its folder was deleted or its
            # filesystem unmounted, or we removed it): forget its wd, or a
            # later watch of a folder at that path would be taken for it.
            p = self._wd_to_path.pop(raw.wd, None)
            self._wd_ino.pop(raw.wd, None)
            if p is not None and self._path_to_wd.get(p) == raw.wd:
                del self._path_to_wd[p]
            return

        parent_path = self._wd_to_path.get(raw.wd)
        if not parent_path:
            return

        if not raw.name and raw.mask & (IN_DELETE_SELF | IN_MOVE_SELF | IN_UNMOUNT):
            # A watched folder's own event. For a base folder: it was moved
            # away, deleted or its filesystem unmounted.
            # Other folders are handled through their parent's events.
            if parent_path in self._base_paths:
                kind = ("unmounted" if raw.mask & IN_UNMOUNT else
                        "deleted" if raw.mask & IN_DELETE_SELF else "moved")
                self._on_base_self_event(parent_path, kind)
            elif raw.mask & IN_UNMOUNT:
                logger.warning("The filesystem mounted at %s (inside a base folder) was unmounted", parent_path)
            return

        item_path = parent_path / raw.name if raw.name else parent_path

        # 2. Rename / Move events
        if raw.is_moved_from:
            self._drop_pending_create(item_path)
            # Buffer MOVED_FROM with 0.2s grace timer for cookie pairing
            timer: Optional[asyncio.TimerHandle] = None
            if self._loop and not self._loop.is_closed():
                timer = self._loop.call_later(
                    get_timings().move_pair_delay, self._on_unpaired_moved_from, raw.cookie
                )
            self._pending_moves[raw.cookie] = PendingMove(
                cookie=raw.cookie,
                src_path=item_path,
                is_dir=raw.is_dir,
                timestamp=time.time(),
                timer=timer,
            )
            return

        if raw.is_moved_to:
            if raw.cookie in self._pending_moves:
                # Paired move within watched tree
                pending = self._pending_moves.pop(raw.cookie)
                if pending.timer:
                    pending.timer.cancel()

                if is_temp_download_file(pending.src_path.name):
                    # yagds's own placement of a finished download.
                    return

                if raw.is_dir:
                    self.remap_tree(pending.src_path, item_path)
                    self.watch_tree(item_path)  # adds only what was not watched yet

                node = self._find_node_for_path(pending.src_path)
                moved_id = node.node_id if node else 0
                if node and not raw.is_dir and self._is_left_out(item_path, raw.is_dir):
                    # A tracked item renamed to an excluded or ignored name
                    # (an editor's backup copy, "a.txt~"): a delete with the
                    # usual window, so a new file at the old name within it
                    # is an edit of the same cloud file.
                    self._track_delete(node, pending.src_path)
                    return
                self._dispatch_event(
                    FSEvent(
                        op=LocalMove(name=raw.name, moved_id=moved_id),
                        path=item_path,
                        node_id=moved_id,
                        cookie=raw.cookie,
                        src_path=pending.src_path,
                    )
                )
            else:
                # Check for in-place atomic editor save (temp file renamed over existing file)
                existing_node = self._find_node_for_path(item_path)
                if existing_node:
                    # A trip outside the watched tree uses two different cookies.
                    # Match only this path, since another name may be a hard link.
                    # After pairing expires the same move waits in the deletion tracker.
                    record = self.deletion_tracker._live(existing_node.node_id)
                    if not raw.is_dir and (self.has_pending_move_from(item_path) or (record and record.moved_out)):
                        try:
                            st = item_path.lstat()
                        except OSError:
                            st = None
                        fs = self.db.get_fs_item(existing_node.node_id)
                        if (fs and st and statmod.S_ISREG(st.st_mode)
                                and fs.fs_ino == f"{st.st_dev}/{st.st_ino}"):
                            self.deletion_tracker.mark_unverified(existing_node.node_id)
                            self.drop_pending_move_from(item_path)
                            self.deletion_tracker.untrack(existing_node.node_id)
                            self._dispatch_event(FSEvent(
                                op=LocalMove(name=raw.name, moved_id=existing_node.node_id),
                                path=item_path, node_id=existing_node.node_id))
                            return
                    self._dispatch_event(
                        FSEvent(
                            op=LocalModify(file_info=existing_node),
                            path=item_path,
                            node_id=existing_node.node_id,
                        )
                    )
                    return

                # Moved in from outside the watched tree. Only a regular file
                # or a folder is ever matched with a deleted item (a named
                # pipe, a socket, a device is never opened): the type is
                # lstat's, not the event's.
                reclaimed_id: Optional[int] = None
                try:
                    st: Optional[os.stat_result] = os.lstat(item_path)
                except OSError:
                    st = None
                if st is not None and statmod.S_ISDIR(st.st_mode) == raw.is_dir and (
                        raw.is_dir or statmod.S_ISREG(st.st_mode)):
                    fs_type = FSItemType.DIR.value if raw.is_dir else FSItemType.REG.value
                    reclaimed_id = self._reclaim_pending(f"{st.st_dev}/{st.st_ino}", fs_type, st, item_path)
                    if reclaimed_id is None:
                        reclaimed_id = self._reclaim_deleted(item_path, st, fs_type)
                if reclaimed_id is None and st is not None:
                    self._inode_is_not_the_deleted_items(f"{st.st_dev}/{st.st_ino}", item_path)

                if reclaimed_id is not None:
                    if raw.is_dir:
                        self.watch_tree(item_path)
                    self._dispatch_event(
                        FSEvent(
                            op=LocalMove(name=raw.name, moved_id=reclaimed_id),
                            path=item_path,
                            node_id=reclaimed_id,
                        )
                    )
                else:
                    if raw.is_dir:
                        self.watch_tree(item_path)
                    self._dispatch_event(
                        FSEvent(
                            op=LocalAdd(name=raw.name, consider_move=True),
                            path=item_path,
                        )
                    )
            return

        # 3. Create events
        if raw.is_create:
            if self.ignore_matcher and self.ignore_matcher.is_ignored(
                item_path, is_dir=raw.is_dir, full_path=item_path
            ):
                return
            if raw.is_dir:
                self.watch_tree(item_path)
                self._dispatch_event(
                    FSEvent(
                        op=LocalAdd(name=raw.name, consider_move=False),
                        path=item_path,
                    )
                )
            else:
                # a new regular file is added when its writer closes
                # it, or once it has stayed unchanged for the settle time
                # (a hard link, a file opened without writing): never while
                # it is still being written.
                if not self._hold_create(item_path):
                    self._dispatch_event(
                        FSEvent(
                            op=LocalAdd(name=raw.name, consider_move=True),
                            path=item_path,
                        )
                    )
            return

        # 4. Close Write events (regular file modify or atomic editor replace)
        if raw.is_close_write:
            if self.ignore_matcher and self.ignore_matcher.is_ignored(
                item_path, is_dir=False, full_path=item_path
            ):
                self._drop_pending_create(item_path)
                return
            if item_path in self._pending_creates:
                # Written and closed: added once it has settled (the delete
                # of a copied-then-deleted original arrives meanwhile).
                self._hold_create(item_path)
                return
            node = self._find_node_for_path(item_path)
            if node:
                self._dispatch_event(
                    FSEvent(
                        op=LocalModify(file_info=node),
                        path=item_path,
                        node_id=node.node_id,
                    )
                )
            else:
                self._dispatch_event(
                    FSEvent(
                        op=LocalAdd(name=raw.name, consider_move=True),
                        path=item_path,
                    )
                )
            return

        # 5. Delete events
        if raw.is_delete:
            self._drop_pending_create(item_path)
            if raw.is_dir:
                self.unwatch_directory(item_path)

            node = self._find_node_for_path(item_path)
            seen = time.monotonic()  # the delete is observed now, whenever its delay ends
            if node and self.db:
                fs_item = self.db.get_fs_item(node.node_id)
                if fs_item:
                    def on_delete_expired(nid: int) -> None:
                        self._dispatch_event(
                            FSEvent(
                                op=LocalDelete(file_info=fs_item, missing_file=False, seen_at=seen),
                                path=item_path,
                                node_id=nid,
                            )
                        )

                    self.deletion_tracker.track(
                        node_id=node.node_id,
                        name=fs_item.fs_name,
                        fs_type=fs_item.fs_type,
                        size=fs_item.fs_size,
                        mtime=fs_item.fs_mtime,
                        ino=fs_item.fs_ino,
                        missing_file=False,
                        callback=on_delete_expired,
                    )
                    return

            self._dispatch_event(
                FSEvent(
                    op=LocalDelete(file_info=None, missing_file=False),
                    path=item_path,
                    node_id=node.node_id if node else None,
                )
            )

    @staticmethod
    def _is_left_out(path: Path, is_dir: bool) -> bool:
        """A built-in excluded name (editor backups and temp files). A rename
        onto a path the user's ignore rules match is not this: it stays a move
        that becomes LocalIgnore, with the cloud copy kept."""
        return is_excluded_file(path.name) or is_temp_download_file(path.name)

    def _track_delete(self, node: SyncNode, src_path: Path) -> None:
        fs_item = self.db.get_fs_item(node.node_id) if self.db else None
        if fs_item is None:
            return

        seen = time.monotonic()

        def on_delete_expired(nid: int) -> None:
            self._dispatch_event(FSEvent(op=LocalDelete(file_info=fs_item, missing_file=False, seen_at=seen),
                                         path=src_path, node_id=nid))

        self.deletion_tracker.track(node_id=node.node_id, name=fs_item.fs_name, fs_type=fs_item.fs_type,
                                    size=fs_item.fs_size, mtime=fs_item.fs_mtime, ino=fs_item.fs_ino,
                                    missing_file=False, callback=on_delete_expired,
                                    ino_alive=True)  # a rename to a left-out name: the inode is alive

    def has_pending_move_from(self, src: Path) -> bool:
        """A MOVED_FROM of `src` is still waiting for its partner."""
        return any(pm.src_path == src for pm in self._pending_moves.values())

    def drop_pending_move_from(self, src: Path) -> None:
        """Forget the MOVED_FROM of `src` still waiting for a partner: the
        engine found where the item went."""
        for cookie, pm in list(self._pending_moves.items()):
            if pm.src_path == src:
                del self._pending_moves[cookie]
                if pm.timer:
                    pm.timer.cancel()

    def _reclaim_pending(self, ino: str, fs_type: str, st: os.stat_result,
                         item_path: Optional[Path] = None, inode_only: bool = False) -> Optional[int]:
        """A MOVED_TO without a partner whose item left the tree moments ago
        (its MOVED_FROM is still waiting for a partner): same inode, type,
        size and mtime means it is that item coming back. With inode_only
        (an entry found in place, whose inode a renamed-away item still
        holds) the type is enough."""
        if not self.db:
            return None
        for cookie, pending in list(self._pending_moves.items()):
            node = self._find_node_for_path(pending.src_path)
            if node is None:
                continue
            fs_item = self.db.get_fs_item(node.node_id)
            if fs_item is None or fs_item.fs_ino != ino or fs_item.fs_type != fs_type:
                continue
            if fs_type == FSItemType.REG.value and not inode_only and (
                    st.st_size != fs_item.fs_size or abs(st.st_mtime - fs_item.fs_mtime) >= MTIME_TOLERANCE):
                continue
            if fs_type == FSItemType.REG.value:
                self.deletion_tracker.mark_unverified(node.node_id)
            self._pending_moves.pop(cookie, None)
            if pending.timer:
                pending.timer.cancel()
            if pending.is_dir:
                if item_path is not None:
                    self.remap_tree(pending.src_path, item_path)
                else:
                    self.unwatch_tree(pending.src_path)
            return node.node_id
        return None

    def _on_unpaired_moved_from(self, cookie: int) -> None:
        """Handle MOVED_FROM event whose cookie was never paired (moved outside watched tree)."""
        pending = self._pending_moves.get(cookie)
        if pending:
            # A late matching event or shutdown can still cancel the lookup.
            pending.timer = asyncio.create_task(self._finish_unpaired_move(pending))

    async def _finish_unpaired_move(self, pending: PendingMove) -> None:
        if self._pending_moves.get(pending.cookie) is not pending:
            return
        src_path, is_dir = pending.src_path, pending.is_dir

        if is_dir:
            # Moved out of the watched tree: its watches (and those below it)
            # would keep reporting under paths that are no longer its own.
            # A new directory made at the same name meanwhile keeps its own.
            for p in [q for q in self._path_to_wd if q == src_path or src_path in q.parents]:
                if not self.is_live_watch(p):
                    self.unwatch_directory(p)

        node = self._find_node_for_path(src_path)
        if node and self.db and self.ignore_matcher and self.ignore_matcher.rules:
            try:
                await self.ignored_index(not_older_than=pending.seen)
            except Exception:
                logger.exception("Could not check ignored folders for %s", src_path)
                self._on_events_lost("Could not check ignored folders")
                return
            if self._pending_moves.get(pending.cookie) is not pending:
                return
            # The scan yielded to other events. Never apply this move to
            # a replacement that has since taken the old path.
            current = self._find_node_for_path(src_path)
            if current is None or current.node_id != node.node_id:
                del self._pending_moves[pending.cookie]
                return
        del self._pending_moves[pending.cookie]
        if node and self.db:
            fs_item = self.db.get_fs_item(node.node_id)
            in_ignored = (self.find_in_ignored(fs_item.fs_ino)
                          if fs_item else None)
            if fs_item and in_ignored is not None and in_ignored[1] == (fs_item.fs_type == FSItemType.DIR.value):
                # Moved into a folder the ignore rules match (not watched,
                # so its MOVED_TO is not seen): paired here by inode and
                # type. Not a delete: it is no longer synced, and its cloud
                # copy stays where it was (LocalIgnore).
                logger.info("%s was moved into the ignored folder %s: no longer synced; its cloud copy is kept",
                            src_path, in_ignored[0].parent)
                self._dispatch_event(FSEvent(op=LocalIgnore(), path=in_ignored[0], node_id=node.node_id))
                return
            if fs_item:
                def on_delete_expired(nid: int) -> None:
                    self._dispatch_event(
                        FSEvent(
                            op=LocalDelete(file_info=fs_item, missing_file=False, moved_out=True,
                                           seen_at=pending.seen),
                            path=src_path,
                            node_id=nid,
                        )
                    )

                self.deletion_tracker.track(
                    node_id=node.node_id,
                    name=fs_item.fs_name,
                    fs_type=fs_item.fs_type,
                    size=fs_item.fs_size,
                    mtime=fs_item.fs_mtime,
                    ino=fs_item.fs_ino,
                    missing_file=False,
                    callback=on_delete_expired,
                    moved_out=True,
                )
                return

        self._dispatch_event(
            FSEvent(
                op=LocalDelete(file_info=None, missing_file=False),
                path=src_path,
                node_id=node.node_id if node else None,
            )
        )

    def _dispatch_event(self, event: FSEvent) -> None:
        """Dispatch event to callback and event queue."""
        if isinstance(event.op, LocalDelete) and event.path in self._pending_creates:
            # A new file made at the name of the item being deleted (log
            # rotation: "mv log log.1; write log"): its add goes first, so
            # it is known as a new item when the delete looks at that name.
            self._drop_pending_create(event.path)
            self._add_or_reclaim(event.path)
        if self.on_event:
            try:
                self.on_event(event)
            except Exception:
                logger.exception("Error in filesystem event callback")

    def _on_events_lost(self, why: str) -> None:
        """Events were lost: what the watcher was still pairing (renames
        waiting for their other half) may have lost its partner, so it is
        dropped, and every base folder is scanned; the scan pass alone then
        decides what each item is (a rename found by its inode stays a
        rename). Without a context callback, a LocalRefresh of each base."""
        for pm in self._pending_moves.values():
            if pm.timer:
                pm.timer.cancel()
        self._pending_moves.clear()
        if self.on_lost_events is not None:
            try:
                self.on_lost_events(why)
            except Exception:
                logger.exception("Error in lost-events callback")
            return
        for root, top_node_id in list(self._base_paths.items()):
            self._dispatch_event(FSEvent(op=LocalRefresh(), path=root, node_id=top_node_id))

    def _on_base_self_event(self, base: Path, kind: str) -> None:
        logger.warning("Base folder %s was %s", base, kind)
        if kind in ("deleted", "unmounted"):
            self._base_gone[base] = kind
        if self.on_base_change is not None:
            try:
                self.on_base_change(base, self._base_paths.get(base, 0), kind)
            except Exception:
                logger.exception("Error in base-folder callback")
            return
        if not self.base_present(base):
            self.drop_base(base)

    # -- new files: added once written -------------------------------------------

    @staticmethod
    def _file_sig(p: Path) -> Optional[Tuple[int, int, int]]:
        try:
            st = os.lstat(p)
        except OSError:
            return None
        return (st.st_size, st.st_mtime_ns, st.st_ino)

    def _hold_create(self, path: Path) -> bool:
        """Hold the add of a new regular file until it has stayed unchanged
        for the settle time; each CLOSE_WRITE starts that time again (see
        _check_pending_create). False when it cannot be held (no loop)."""
        if self._loop is None or self._loop.is_closed():
            return False
        self._drop_pending_create(path)
        timer = self._loop.call_later(watch_timings().add_settle, self._check_pending_create, path)
        self._pending_creates[path] = (self._file_sig(path), timer)
        return True

    def _drop_pending_create(self, path: Path) -> bool:
        """Forget a held new file; True if it was held."""
        held = self._pending_creates.pop(path, None)
        if held is None:
            return False
        if held[1] is not None:
            held[1].cancel()
        return True

    def _check_pending_create(self, path: Path) -> None:
        held = self._pending_creates.get(path)
        if held is None:
            return
        sig = self._file_sig(path)
        if sig is None:
            del self._pending_creates[path]
            return
        if sig != held[0] and self._loop is not None and not self._loop.is_closed():
            # Still being written: look again after another settle time.
            timer = self._loop.call_later(watch_timings().add_settle, self._check_pending_create, path)
            self._pending_creates[path] = (sig, timer)
            return
        del self._pending_creates[path]
        self._add_or_reclaim(path)

    def _claim_settling_copy(self, record: DeletedItemRecord) -> Optional[Callable[[], None]]:
        """The delete window of a regular file ends while new files are still
        settling: a copy whose times are set after its close settles again,
        and a copy made just after the delete settles after the window. A
        settling file is that item moved only if it is at another path than
        the item's own, has its name, size and mtime, is at most
        WATCHER_READ_LIMIT bytes, and its MD5 is the checksum the item last
        synced with (an item with none is never claimed here). Never by
        inode. The first such file in the order the files were last held
        is the move: it is no longer held, and the returned call reports it.
        Otherwise None, and the delete goes out on time.
        This runs on the event loop, so the bytes read are bounded for the
        whole call, not only for each file: at most WATCHER_READ_LIMIT in
        all, however many files have that name; the files beyond that are
        not looked at and settle as new files. And the path must still hold
        the file that was read when the reading is done: a path replaced
        meanwhile is not that copy."""
        if not self._pending_creates or record.size > WATCHER_READ_LIMIT or not self._record_current(record):
            return None
        want = self._synced_checksum(record.node_id)
        if not want:
            return None
        budget = WATCHER_READ_LIMIT
        for path in [p for p in self._pending_creates if p.name == record.name]:
            try:
                st = os.lstat(path)
            except OSError:
                continue
            if (not statmod.S_ISREG(st.st_mode) or st.st_size != record.size
                    or abs(st.st_mtime - record.mtime) >= MTIME_TOLERANCE):
                continue
            here = self._find_node_for_path(path)
            if here is not None and here.node_id == record.node_id:
                continue  # its own place: decided as on main
            if st.st_size > budget:
                break
            budget -= st.st_size
            status, digest = hash_regular_file(path, st)
            if status != "ok" or digest != want:
                continue
            try:
                now = os.lstat(path)
            except OSError:
                continue
            if (now.st_dev, now.st_ino, now.st_size, now.st_mtime_ns) != (
                    st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns):
                continue  # replaced or changed while it was read
            self._drop_pending_create(path)
            logger.info("%s, still settling, is synced item %s, whose delete window just ended: a move",
                        path, record.node_id)
            event = FSEvent(op=LocalMove(name=path.name, moved_id=record.node_id), path=path,
                            node_id=record.node_id)
            return lambda: self._dispatch_event(event)
        return None

    def _record_current(self, record: DeletedItemRecord) -> bool:
        """The delete record still describes its item's row: the row records
        the inode, size and mtime the record was made from. An item synced
        again since (a replacement saved and uploaded) has another row, and
        the record is about a file that is gone for good."""
        if self.db is None:
            return True
        fs = self.db.get_fs_item(record.node_id)
        if fs is None:
            return False
        if record.ino and fs.fs_ino != record.ino:
            return False
        if record.fs_type == FSItemType.REG.value and (
                fs.fs_size != record.size or abs(fs.fs_mtime - record.mtime) > 0.0005):
            return False
        return True

    def _synced_checksum(self, node_id: int) -> str:
        """The MD5 node_id last synced with; "" for an item with none (a Google
        Docs link file, whose local content is not the cloud content: nothing
        to compare)."""
        cl = self.db.get_cl_item(node_id) if self.db else None
        return (cl.cl_checksum or "").lower().removeprefix("md5:") if cl is not None else ""

    def _reclaim_deleted(self, path: Path, st: os.stat_result, fs_type: str) -> Optional[int]:
        """Reclaim a recently deleted item by (inode, type, size, mtime) or
        (name, type, size, mtime) without hashing file bytes."""
        ino = f"{st.st_dev}/{st.st_ino}"
        return self.deletion_tracker.reclaim(
            ino=ino, name=path.name, fs_type=fs_type, size=st.st_size, mtime=st.st_mtime)

    def _inode_is_not_the_deleted_items(self, ino: str, path: Optional[Path] = None) -> None:
        """A new entry has the inode number of an item deleted moments ago
        and was not accepted as that item (its bytes are not the item's):
        the number was free and went to another file. The row still records
        it for the deleted item, and every match by inode would take the new
        entry for that item (the add's move matching, the create gate, a scan
        pass) and move its cloud file over the new content. The row no longer
        records an inode: the item is deleted, and found by name if at all.
        Only a row that records that very inode is changed: the delete record
        must still describe the row (an item synced again since has another
        inode, and a stale record is ignored). An item renamed away keeps its
        inode, and its row. Nor does the row change when the new file is at
        the item's own place: nothing can pair them there but the name, and
        the content is compared (ModifyCloudReg)."""
        if not ino or not self.deletion_tracker.was_deleted_under(ino):
            return
        node_id = self.deletion_tracker.node_for_ino(ino)
        if node_id is None or self.db is None:
            return
        fs = self.db.get_fs_item(node_id)
        if fs is None or fs.fs_ino != ino:
            return
        if path is not None:
            here = self._find_node_for_path(path)
            if here is not None and here.node_id == node_id:
                return
        logger.info("Inode %s, recorded for synced item %s deleted moments ago, now belongs to another file: "
                    "no longer recorded for it", ino, node_id)
        self.db.update_synced_item(node_id=node_id, fs={"fs_ino": ""})

    def _add_or_reclaim(self, path: Path) -> None:
        """Treat a settled file as a move when it matches a pending deletion.

        Matching by name and metadata also covers copies across filesystems.
        The watcher avoids blocking the event loop on a full file read here.
        """
        try:
            st = os.lstat(path)
        except OSError:
            return
        if not statmod.S_ISREG(st.st_mode):
            return  # a FIFO, socket or device made at this name: never opened or added
        reclaimed = self._reclaim_deleted(path, st, FSItemType.REG.value)
        if reclaimed is not None:
            logger.info("%s is synced item %s, deleted moments ago elsewhere: a move", path, reclaimed)
            self._dispatch_event(FSEvent(op=LocalMove(name=path.name, moved_id=reclaimed), path=path,
                                         node_id=reclaimed))
            return
        self._inode_is_not_the_deleted_items(f"{st.st_dev}/{st.st_ino}", path)
        self._dispatch_event(FSEvent(op=LocalAdd(name=path.name, consider_move=True), path=path))
