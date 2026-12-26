"""Tops: the My Drive root and custom-location tops, and mounting them.
"""

from __future__ import annotations

import asyncio
import os
import stat as statmod
from pathlib import Path
from typing import List, Optional, Set, Tuple

from ..core.config import MIME_GOOGLE_FOLDER, is_excluded_file, is_temp_download_file
from ..core.models import (
    CloudItem,
    CloudItemType,
    CloudRefresh,
    FSFlag,
    LocalRefresh,
    SpecialRootID,
)
from ..drive.poller import MAIN_TOP, cloud_item_from_file, resource_from_file

from .base import HOLD_PREFIX, LMOVE_PREFIX, STATE_PREF_ROOT_ID, Work, logger
from .ext_tops import ExtTopsMixin
from .fsops import local_presence, require_trash


ACCESS_NOTICE = "ACCESS_PRESERVATION_FAILED"


class MountTopGDItem(Work):
    """TopMount: check a top's base folder (it must exist and must not be
    emptied while the DB tracks items in it), watch it, register its change
    feeds, then scan it and reconcile it with the cloud."""

    async def execute(self) -> None:
        ctx = self.context
        if self.node_id == SpecialRootID.MAIN.value:
            ctx.fswatcher.add_synced_root(ctx.root_path, top_node_id=SpecialRootID.MAIN.value)
            ctx.poller.polling_add(ctx.main_top_id())
            return
        if ctx.is_ext_top(self.node_id) and ctx.ext_needs_adoption(self.node_id):
            # Set up over a populated folder and not compared to the end yet
            # (a restart): compared again before anything in it goes live.
            if ctx.mount_top(self.node_id, scan=False):
                ctx.start_ext_adoption(self.node_id)
            return
        if ctx.is_ext_top(self.node_id):
            if ctx.mount_top(self.node_id, scan=False):
                if self.kwargs.get("scan", True):
                    await ctx.scan_and_wait(self.node_id)
                ctx.get_changer_work(self.node_id, is_dir=True).new_op(CloudRefresh(recursive=True))
                ctx.replay_ext_deferred()


# A folder yagds made: its path, device and inode number.
Made = Tuple[Path, int, int]


def make_dir(path: Path) -> Made:
    """mkdir, and remember which folder it made."""
    path.mkdir()
    st = os.lstat(path)
    return path, st.st_dev, st.st_ino


def make_parents(path: Path) -> List[Made]:
    """Make the missing parents of `path`; returns those it made, the
    outermost first, so a step that fails afterwards can take them back."""
    missing: List[Path] = []
    cur = path.parent
    while not os.path.lexists(cur) and cur != cur.parent:
        missing.append(cur)
        cur = cur.parent
    made: List[Made] = []
    for p in reversed(missing):
        try:
            made.append(make_dir(p))
        except FileExistsError:
            continue
        except OSError:
            remove_made(made)
            raise
    return made


def remove_made(made: List[Made]) -> None:
    """Take back the folders yagds made, the innermost first. A folder is
    removed only while the folder at its path is still the one made (the
    same device and inode number, checked right before the rmdir) and
    empty; any other stays."""
    for p, dev, ino in reversed(made):
        try:
            st = os.lstat(p)
            if st.st_dev != dev or st.st_ino != ino or not statmod.S_ISDIR(st.st_mode):
                continue
            p.rmdir()
        except OSError:
            pass


class TopsMixin(ExtTopsMixin):
    """Account context methods for My Drive and custom-location tops
    (custom locations: ext_tops.py)."""

    # -- lifecycle -------------------------------------------------------------------------

    async def setup_bases(self) -> None:
        """Store the real My Drive root id on node -1."""
        cl = self.db.get_cl_item(SpecialRootID.MAIN.value)
        if cl is not None and cl.cl_id and cl.cl_id != "root":
            if cl.cl_name != "My Drive":
                self.db.update_synced_item(node_id=SpecialRootID.MAIN.value, cl={"cl_name": "My Drive"})
            return
        root = await self.client.get_root()
        self.db.save_cl_resource(resource_from_file(root), parent_ids=[])
        self.db.add_synced_item(node_id=SpecialRootID.MAIN.value, cl_item=CloudItem(
            node_id=SpecialRootID.MAIN.value, cl_id=root["id"], cl_name="My Drive",
            cl_type=CloudItemType.FOLDER.value, cl_mtime=cloud_item_from_file(0, root).cl_mtime,
            cl_mime_type=MIME_GOOGLE_FOLDER))
        self.db.set_sync_pref(STATE_PREF_ROOT_ID, root["id"])

    def main_top_id(self) -> str:
        """The My Drive top: its change token is keyed by the real root id."""
        root_id = self.cloud_id_of(SpecialRootID.MAIN.value) or MAIN_TOP
        if root_id != MAIN_TOP:
            old = self.db.get_change_token(MAIN_TOP)
            if old and not self.db.get_change_token(root_id):
                self.db.set_change_token(root_id, old)
            if old:
                self.db.delete_change_token(MAIN_TOP)
        self.poller.main_tops.add(root_id)
        self.poller.polling_remove(MAIN_TOP)
        return root_id

    async def prepare_tops(self) -> None:
        """Start-up, before the first poll: guard custom locations and hold
        any whose adoption pass has not finished."""
        for ext in self.ext_tops():
            self.top_halted(ext)
            if self.ext_needs_adoption(ext):
                self.ext_adopting.add(ext)

    async def retry_top(self, top: int) -> None:
        """RETRY on a guard notice of a custom location."""
        if not self.is_ext_top(top):
            return
        await self._retry_top_accepted(top)

    async def _retry_top_accepted(self, top: int) -> None:
        if self.is_ext_top(top) and self.ext_needs_adoption(top):
            await MountTopGDItem(name="MountTopGDItem", node_id=top, context=self).execute()
            return
        if self.fswatcher_watches(top):
            if not await self.scan_and_wait(top):
                return
            self.get_changer_work(top, is_dir=True).new_op(CloudRefresh(recursive=True))
        else:
            await MountTopGDItem(name="MountTopGDItem", node_id=top, context=self).execute()
        if (self.is_ext_top(top) and top not in self.ext_halted and self.fswatcher_watches(top)
                and not self.guarded):
            self.apply_pending_choices()

    def refresh_tops(self) -> None:
        """LocalRefresh of every mounted top (each a root scan, guard first)."""
        for top in self.mounted_tops():
            self.get_changer_work(top, is_dir=True).new_op(LocalRefresh())

    async def mount_tops(self) -> None:
        """Start-up: mount every configured mapped folder not already mounted or adopting."""
        # A new daemon retries paused mappings. Reauthentication uses the
        # existing context and must leave the administrator's pause in place.
        for notice in self.db.list_notices():
            if notice.error_type == ACCESS_NOTICE and notice.node_id not in self.access_halted:
                self.db.dismiss_notice(notice.notice_id)
        for top in self.ext_tops():
            if top in self.ext_adopting:
                continue
            base = self.top_base_path(top)
            if base is not None and self.fswatcher.base_mounted(base):
                continue
            await MountTopGDItem(name="MountTopGDItem", node_id=top, context=self).execute()

    # -- base folders ----------------------------------------------------------------------

    def top_base_path(self, node_id: int) -> Optional[Path]:
        """The absolute base folder of a top, from its TOP row."""
        if node_id == SpecialRootID.MAIN.value:
            return None
        fs = self.db.get_fs_item(node_id)
        if fs is None or not (fs.fs_flags & FSFlag.TOP) or not os.path.isabs(fs.fs_name):
            return None
        return Path(fs.fs_name)

    def _top_guard_trips(self, node_id: int, base: Path) -> bool:
        """The empty-base-folder guard for a custom-location top."""
        try:
            with os.scandir(base) as it:
                for e in it:
                    if not is_excluded_file(e.name) and not is_temp_download_file(e.name):
                        return False
        except OSError:
            return False
        return bool(self.db.get_fs_children(node_id))

    def top_halted(self, top: int) -> bool:
        """The base-folder guards of a top, run before every root scan of it
        (and at its mount)."""
        if top == SpecialRootID.MAIN.value:
            return not self.root_path.is_dir() or self._root_guard_trips()
        if not self.is_ext_top(top):
            return True
        if top in self.access_halted:
            self.ext_halted.add(top)
            return True
        what = f"{self.ext_title(top)} (custom location)"
        base = self.top_base_path(top)
        if base is None:
            return True
        if not base.is_dir():
            self.add_notice_once("MISSING_ORIGIN", f"The base folder located at {base} is missing. Restore it "
                                 f"to continue syncing {what}.", base, top,
                                 options=["RETRY", "DISMISS"])
            logger.warning("Base folder of %s missing for %s: %s", what, self.account.email, base)
            self.ext_halted.add(top)
            return True
        if self._top_guard_trips(top, base):
            self.add_notice_once("TOP_FOLDER_CONTENT_DELETION",
                                 f"All items in base folder {base} are missing. Pausing {what} to "
                                 f"protect cloud data.", base, top, options=["RETRY", "DISMISS"])
            logger.warning("All items in base folder are missing, pausing: %s", base)
            self.ext_halted.add(top)
            return True
        self.ext_halted.discard(top)
        return False

    @property
    def access_halted(self) -> Set[int]:
        return self.__dict__.setdefault("_access_halted", set())

    def halt_for_access(self, node_id: int, path: Path, exc: OSError) -> None:
        """Stop this mapping until restart, including already queued transfers."""
        top = self.top_of(node_id)
        base = self.top_base_path(top)
        self.access_halted.add(top)
        self.ext_halted.add(top)
        message = (f"Sync paused for {base}. Couldn't preserve access to {path}. "
                   "Check the file owner, group and access control list, then restart yagds.")
        logger.error("%s %s", message, exc)
        if base is not None:
            self.fswatcher.drop_base(base)
            self.fswatcher.forget_lost(base)
        for nid in list(self.deletion_tracker._by_node_id):
            if self.top_of(nid) == top:
                self.deletion_tracker.untrack(nid)
        for nid, wk in list(self.changer_works.items()):
            if self.top_of(nid) == top:
                for sub in wk._subs.get_all():
                    if sub._task is not asyncio.current_task():
                        sub.cancel()
        self.cancel_downloads_under(top)
        self.add_notice_once(ACCESS_NOTICE, message, path, top)

    def mount_top(self, top: int, scan: bool = True) -> bool:
        """Mount a custom-location top: guard first, watch, scan, replay."""
        if not self.is_ext_top(top):
            return False
        base = self.top_base_path(top)
        if base is None or self.top_halted(top):
            return False
        # A restored mount may be on a different device than its parent at startup.
        try:
            require_trash(base)
        except OSError as exc:
            self.ext_halted.add(top)
            self.add_notice_once("TRASH_UNAVAILABLE", str(exc), base, top, options=["RETRY"])
            return False
        self._dismiss_notices("TRASH_UNAVAILABLE", base)
        if not self.fswatcher.add_synced_root(base, top_node_id=top):
            return False
        if scan:
            self.run_scan(top)
            self.replay_ext_deferred()
        if not self.guarded:
            self.requeue_local_moves()
        return True

    def fswatcher_watches(self, node_id: int) -> bool:
        base = self.top_base_path(node_id)
        return base is not None and self.fswatcher._base_key(base) in self.fswatcher._base_paths

    def gate_local_delete(self, node_id: int) -> bool:
        """Before a local delete becomes a cloud delete. Returns True when it
        was handled here (no cloud call):
        - a custom location's own folder, or an item in it while that folder
          is gone: never a cloud delete; its guard halts it;
        - a folder deleted locally whose cloud folder holds a custom location:
          unsynced (DB only) instead of trashing the custom location."""
        node = self.db.get_node(node_id)
        if node is None or self.db.get_fs_item(node_id) is None:
            return False
        ext = self.ext_top_of(node_id)
        if ext is not None:
            ext_base = self.top_base_path(ext)
            if node_id == ext or ext_base is None or not ext_base.is_dir():
                logger.info("Not removing node %s from the cloud: the custom location %s is gone", node_id,
                            ext_base)
                self.note_base_missing()
                return True
        path = self.get_fs_path(node_id)
        if not path or local_presence(path) != "absent":
            return False
        inner = [t for t in self.ext_tops_under(node_id) if t != node_id] if node_id > 0 else []
        if inner:
            cl = self.db.get_cl_item(node_id)
            name = cl.cl_name if cl else str(node_id)
            where = ", ".join(str(self.top_base_path(t)) for t in inner)
            self.oneway_unsync(node_id)
            self.add_notice_once("CUSTOM_LOCATION_KEPT",
                                 f"{name} was deleted locally. It holds the cloud folder of the custom location "
                                 f"{where}, so nothing was deleted in the cloud; {name} is now unsynced.",
                                 path, node_id)
            logger.info("Local folder %s deleted; it holds custom location(s) %s: unsynced, nothing deleted in "
                        "the cloud", path, where)
            return True
        return False


    @property
    def detached(self) -> Set[int]:
        s = self.__dict__.get("_detached")
        if s is None:
            s = self.__dict__["_detached"] = set()
        return s

    def detach_local_copy(self, node_id: int, download: bool = True) -> None:
        """Detach a synced item's local rows without touching the cloud, then
        re-download it at its cloud location."""
        self.detached.add(node_id)
        try:
            current = asyncio.current_task()
        except RuntimeError:
            current = None
        stack = [node_id]
        while stack:
            cur = stack.pop()
            stack.extend(n.node_id for n in self.db.get_node_children(cur))
            w = self.changer_works.get(cur)
            if w is not None:
                for sub in w._subs.get_all():
                    if getattr(sub, "_task", None) is not current:
                        sub.cancel()
            self.deletion_tracker.untrack(cur)
            self.db.delete_sync_pref(f"{LMOVE_PREFIX}{cur}")
            self.db.delete_sync_pref(f"{HOLD_PREFIX}{cur}")
            if cur != node_id and self.db.get_cl_item(cur) is None:
                self.db.delete_subtree(cur)
                continue
            self.db.delete_fs_item(cur)
        if self.db.get_cl_item(node_id) is None:
            self.db.delete_subtree(node_id)
            return
        if download:
            self.post_cloud_add(node_id)
