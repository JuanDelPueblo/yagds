"""Pause missing mapped folders and protect unmounted nested filesystems.

The watcher and the device poll both check the registered paths. Before a
Drive write, check the mapping again so a missing folder cannot look like
a local deletion. Remount returning folders through the normal guards.
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Any, Callable, Optional

from .fswatcher import watch_timings
from ..drive.client import WriteRefused
from ..core.models import CloudRefresh, SpecialRootID

from .base import logger


def _rec_dev(fs_ino_value: str) -> Optional[int]:
    """The device of a recorded "dev/ino" inode key (None if not recorded)."""
    dev, sep, _ino = (fs_ino_value or "").partition("/")
    if not sep:
        return None
    try:
        return int(dev)
    except ValueError:
        return None


class BaseWatchMixin:
    """Account context methods: base folders gone and back."""

    _base_watch_task: Optional[asyncio.Task] = None
    base_checks: int = 0  # check_base_paths runs (status field "base_checks", for tests)

    # -- state ------------------------------------------------------------------------------

    @property
    def base_missing(self) -> bool:
        """My Drive's root is virtual and DB-only, so it is never missing."""
        return False

    def top_base_gone(self, node_id: int) -> bool:
        """The base folder of the node's top is missing or lost: nothing
        found missing in it may be taken as deleted."""
        top = self.top_of(node_id)
        base = self.top_base_path(top)
        if base is None:
            return False
        if self.fswatcher.in_lost_base(base) or not base.is_dir():
            return True
        return self.unmounted_above(node_id) is not None

    def unmounted_above(self, node_id: int) -> Optional[Path]:
        """A folder at or above the node that was the mount point of another
        filesystem (its recorded device differs from its parent folder's,
        recorded and current) and whose filesystem is not mounted now (the
        folder is gone, or is on its parent's device again): that folder.
        Its content is not deleted, it is not there; the subtree waits with a notice."""
        seen = set()
        cur: Optional[int] = node_id
        while cur is not None and cur > 0 and cur not in seen:
            seen.add(cur)
            node = self.db.get_node(cur)
            if node is None or node.parent_id is None:
                return None
            fs = self.db.get_fs_item(cur)
            pfs = self.db.get_fs_item(node.parent_id)
            dev = _rec_dev(fs.fs_ino if fs is not None else "")
            pdev = _rec_dev(pfs.fs_ino if pfs is not None else "")
            if dev is not None and pdev is not None and dev != pdev and fs.fs_type == "D":
                path = self.get_fs_path(cur)
                parent = Path(path).parent if path else None
                try:
                    parent_now = os.stat(parent).st_dev if parent is not None else None
                except OSError:
                    parent_now = None
                if path and parent_now is not None and parent_now != dev:
                    try:
                        here = os.lstat(path).st_dev
                    except FileNotFoundError:
                        here = None
                    except OSError:
                        here = dev  # cannot tell: not taken as unmounted, nor as deleted
                    if here != dev:
                        self._note_unmounted(cur, Path(path))
                        return Path(path)
            cur = node.parent_id
        return None

    def _note_unmounted(self, node_id: int, path: Path) -> None:
        if not any(n.error_type == "MISSING_ORIGIN" and n.path == str(path) for n in self.db.list_notices()):
            logger.warning("%s was the mount point of another filesystem, which is not mounted now: nothing in it "
                           "is taken as deleted", path)
        self.add_notice_once("MISSING_ORIGIN",
                             f"The folder {path} held another filesystem, which is not mounted now. Nothing in it "
                             f"is synced or deleted until it is mounted again.", path, node_id, options=["DISMISS"])

    # -- the device poll and the base folders' own events --------------------------------------

    def ensure_base_watch(self) -> None:
        """Hook the watcher's base-folder callback and start the device poll
        (once per account). Runs also while the base folder is missing at
        start, so its return is noticed."""
        self.fswatcher.on_base_change = self._on_base_change
        task = self._base_watch_task
        if task is None or task.done():
            self._base_watch_task = asyncio.ensure_future(self._device_poll_loop())

    def stop_base_watch(self) -> None:
        task = self._base_watch_task
        if task is not None:
            task.cancel()
        self._base_watch_task = None

    async def _device_poll_loop(self) -> None:
        while True:
            await asyncio.sleep(watch_timings().device_poll)
            try:
                self.check_base_paths()
                if self.started and not self.is_paused and not self.suspended:
                    await self.retry_pending_mappings()
            except Exception:
                logger.warning("Checking the base folders of %s failed", self.account.email, exc_info=True)

    def _on_base_change(self, base: Path, top: int, kind: str) -> None:
        """A base folder's own inotify event (moved away, deleted,
        unmounted). What it means is read from the disk, now and again a
        moment later (a folder put back, or a new one made at its place)."""
        self.check_base_paths()
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        loop.call_later(min(1.0, watch_timings().device_poll), self.check_base_paths)

    def top_live(self, top: int) -> bool:
        """Check that the mapping is mounted and its guards allow sync."""
        if top == SpecialRootID.MAIN.value and (self.guarded or self.base_missing):
            return False
        if top in self.ext_halted:
            return False
        base = self.top_base_path(top)
        return base is not None and self.fswatcher.base_mounted(base)

    def drive_write_ok(self, *node_ids: Optional[int]) -> bool:
        """The gate asked immediately before every request that writes to
        Drive for a local change (a create, an upload's start and its
        final request, a rename or move, each trash), with no await in
        between: `base_folders_stand` for each node the request is about
        (None: skipped). False: nothing is sent; the work stops and the rows
        stay, so what it was for is decided again once the base folder is
        judged (a scan, a mount, RETRY)."""
        for n in node_ids:
            if n is None:
                continue
            if self.db.get_node(n) is None:
                # Gone from the DB (the folder a recorded move left, whose
                # drive or shared item was unsynced since): nothing says its
                # base folder is the synced one, so nothing is sent.
                logger.info("Not writing to Drive: node %s, which the change is about, is not synced any more", n)
                return False
            if not self.base_folders_stand(n):
                return False
        return True

    def base_folders_stand(self, node_id: int) -> bool:
        """Refuse a Drive write if the mapping is inactive, missing or a symlink."""
        top = self.top_of(node_id)
        base = self.top_base_path(top)
        if base is None or not self.top_live(top):
            logger.info("Not writing to Drive for node %s: its base folder is not synced now (halted or not "
                        "mounted)", node_id)
            return False
        if base.is_symlink() or not base.is_dir():
            logger.warning("Not writing to Drive for node %s: its base folder %s is missing or a symlink",
                           node_id, base)
            self.check_base_paths()
            return False
        return True

    def write_guard(self, *node_ids: Optional[int]) -> Callable[[], None]:
        """The guard a work passes to the Drive client's write methods for a
        local change (gdclient.py `_request`): called right before every
        attempt of every request that writes, it raises WriteRefused when
        `drive_write_ok` says no for any of `node_ids`. Work.run then stops
        the work quietly: the refusal posted its notice, or asked for the
        check that posts it, and the change is decided again once the base
        folder is judged."""
        def guard() -> None:
            if not self.drive_write_ok(*node_ids):
                raise WriteRefused(f"the base folder of node(s) {node_ids} is not the synced one now")
        return guard

    def note_base_missing(self) -> None:
        """Something found a base folder missing (a work about to run, a
        cloud change): check them all now."""
        self.check_base_paths()

    # -- gone and back --------------------------------------------------------------------------

    def check_base_paths(self) -> None:
        """A watched base folder that is gone (moved away, deleted,
        unmounted, replaced by another folder) halts its top; one that is
        back is mounted again (guard first). Never creates a base folder and
        never takes a gone one's content as deleted."""
        self.base_checks += 1
        w = self.fswatcher
        main = SpecialRootID.MAIN.value
        for base, top in list(w._base_paths.items()):
            if not base.is_dir():
                self._lose_base(top, base)
        if self.is_paused or self.suspended:
            return
        lost = w.lost_bases()
        for base, top in lost.items():
            if top != main and not base.is_symlink() and base.is_dir():
                if self.ext_needs_adoption(top):
                    if self.mount_top(top, scan=False):
                        self.start_ext_adoption(top)
                    continue
                if self.mount_top(top):
                    logger.info("Base folder %s is back; syncing it again", base)
                    # Cloud changes that could not be applied while it was
                    # gone: brought down now, not at the periodic re-apply.
                    self.get_changer_work(top, is_dir=True).new_op(CloudRefresh(recursive=True))
                    self.reapply_soon()

    def _lose_base(self, top: int, base: Path) -> None:
        main = SpecialRootID.MAIN.value
        self.fswatcher.drop_base(base)
        logger.warning("Base folder %s is gone (moved away, deleted or unmounted): syncing of it is halted until "
                       "it is back; nothing in it is taken as deleted", base)
        for nid in list(self.deletion_tracker._by_node_id):
            if self.top_of(nid) == top:
                self.deletion_tracker.untrack(nid)
        for nid, wk in list(self.changer_works.items()):
            if top == main or self.top_of(nid) == top:
                for sub in wk._subs.get_all():
                    sub.cancel()
        if top == main:
            self.guarded = True
            self.state = "missing_root"
            if not base.is_dir():
                self.post_missing_base_notice()
        else:
            self.top_halted(top)  # its notice: missing, or emptied

    def post_missing_base_notice(self) -> None:
        self.add_notice_once("MISSING_ORIGIN",
                             f"The base folder located at {self.root_path} is missing. Restore it (or re-add the "
                             f"account) to continue syncing.", self.root_path, SpecialRootID.MAIN.value,
                             options=["RETRY", "DISMISS"])

    def retry_missing_base(self) -> None:
        """RETRY on the My Drive missing-folder notice while running: resume
        if the synced folder is back (the same gate as the device poll), else
        post the notice again."""
        if not self.root_path.is_dir():
            self.post_missing_base_notice()
            return
        self.check_base_paths()

    async def _reconnect_main(self) -> None:
        try:
            logger.info("Base folder %s is there again; resuming %s", self.root_path, self.account.email)
            self._dismiss_notices("MISSING_ORIGIN", self.root_path)
            self.fswatcher.forget_lost(self.root_path)
            await self.start()
            if self.started and not self.guarded and not self.is_paused and not self.suspended:
                await self.handle_cloud_updates.replay_deferred()
        except Exception:
            logger.warning("Resuming %s after its base folder came back failed", self.account.email, exc_info=True)

    def _dismiss_notices(self, kind: str, path: Any) -> None:
        for n in self.db.list_notices():
            if n.error_type == kind and n.path == str(path):
                self.db.dismiss_notice(n.notice_id)
