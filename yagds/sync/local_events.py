"""Local event handling: watcher events into operations on nodes, held
items (moves into folders not in the cloud yet) and adds in flight.
"""

from __future__ import annotations

import asyncio
import os
import stat as statmod
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, Optional, Set

from ..core.config import is_temp_download_file
from .fswatcher import FSEvent, watch_timings
from ..core.models import (
    FSItemType,
    LocalAdd,
    LocalDelete,
    LocalIgnore,
    LocalModify,
    LocalMove,
    LocalRefresh,
    SpecialRootID,
)

from .base import (
    HOLD_CHECK_INTERVAL,
    HOLD_PREFIX,
    LMOVE_PREFIX,
    VACATED_NAME_PREFIX,
    _is_dir_node,
    is_vacated_name,
    logger,
)
from .fsops import fs_differs, fs_ino, is_tracked_inode, local_presence

if TYPE_CHECKING:
    from .base import Work
    from .context import AccountSyncContext


class HandleFSEvents:
    """Routes local watcher/scan events to per-node changer works."""

    def __init__(self, context: "AccountSyncContext") -> None:
        self.context = context

    def dispatch_event(self, event: FSEvent) -> None:
        ctx = self.context
        if ctx.is_paused or ctx.suspended or ctx.guarded or not ctx.ready:
            # Dropped; resuming re-derives it (root scan).
            logger.debug("%s of %s dropped: the account is paused, suspended, guarded or not ready",
                         type(event.op).__name__, event.path)
            return
        p = event.path
        if is_temp_download_file(p.name):
            return
        if ctx.fswatcher.in_lost_base(p):
            return  # its base folder is gone: its top is halted
        if isinstance(event.op, LocalDelete):
            found = ctx.top_of_path(p)
            if found is not None and not ctx.fswatcher.base_present(found[1]):
                # The base folder itself went away (rm -r of it, a move or
                # an unmount whose own event is not processed yet): what
                # left with it is not deleted.
                ctx.check_base_paths()
                return
        is_directory = p.is_dir() if os.path.lexists(p) else isinstance(event.op, (LocalRefresh,))
        if ctx.ignore_matcher.is_ignored(p, is_dir=is_directory, full_path=p):
            if event.node_id:
                ctx.get_changer_work(event.node_id, is_dir=is_directory).new_op(LocalIgnore())
            return

        if isinstance(event.op, (LocalModify, LocalAdd)):
            # A new item at the name of a synced item that moved away (to a
            # folder not synced yet): added as new, never as an edit of it.
            nid = event.node_id or self._resolve_node_id(p)
            if nid and ctx.take_old_place(nid, p):
                parent_id = self._parent_node_id(p)
                if parent_id is not None:
                    ctx.get_changer_work(parent_id, is_dir=True).new_op(LocalAdd(name=p.name, consider_move=True))
                return

        if isinstance(event.op, (LocalModify, LocalAdd)) and p.is_file():
            node_id = event.node_id or self._resolve_node_id(p)
            if node_id:
                fs_item = ctx.db.get_fs_item(node_id)
                if fs_item:
                    try:
                        st = p.lstat()
                        # Directory watches report only the name used for the write.
                        if st.st_nlink > 1 and statmod.S_ISREG(st.st_mode):
                            for peer in ctx.db.find_fs_by_ino(fs_ino(st)):
                                if peer != node_id and ctx.second_name(peer, p, st):
                                    row = ctx.db.get_fs_item(peer)
                                    if row and fs_differs(st, row):
                                        ctx.get_changer_work(peer, is_dir=False).new_op(LocalModify())
                        if not fs_differs(st, fs_item, p):
                            return  # our own write, or nothing changed
                    except OSError:
                        pass

        op = event.op
        if isinstance(op, LocalAdd):
            parent_id = self._parent_node_id(p)
            if parent_id is not None:
                ctx.get_changer_work(parent_id, is_dir=True).new_op(op)
        elif isinstance(op, LocalModify):
            node_id = event.node_id or self._resolve_node_id(p)
            if node_id:
                if ctx.db.get_fs_item(node_id) is not None:
                    ctx.get_changer_work(node_id, is_dir=False).new_op(op)
            else:
                parent_id = self._parent_node_id(p)
                if parent_id is not None:
                    ctx.get_changer_work(parent_id, is_dir=True).new_op(LocalAdd(name=p.name))
        elif isinstance(op, LocalDelete):
            node_id = event.node_id or self._resolve_node_id(p)
            if node_id and ctx.db.get_node(node_id) is not None:
                ctx.get_changer_work(node_id, is_dir=_is_dir_node(ctx.db, node_id)).new_op(op)
        elif isinstance(op, LocalMove):
            if op.moved_id and event.src_path is not None and ctx.moved_from_old_place(
                    op.moved_id, event.src_path, p):
                # Renamed from the name the DB still records for a synced
                # item that lives on elsewhere: a new item made at that name
                # (fuzz seed 201), never a rename of the synced item.
                op = LocalMove(name=op.name, moved_id=0)
            parent_id = self._parent_node_id(p)
            src_add = (str(event.src_path) if not op.moved_id and event.src_path is not None
                       and str(event.src_path) in ctx.adds_in_flight else None)
            if parent_id is None:
                if op.moved_id and ctx.db.get_fs_item(op.moved_id) is not None:
                    # Moved into a folder yagds does not track yet (a new
                    # folder whose cloud copy is not made yet): hold it there.
                    # When the folder is created, its scan finds the item and
                    # the move is sent as a PATCH of the same cloud item.
                    ino = ctx.ino_at(p)
                    own = ctx.db.get_fs_item(op.moved_id).fs_ino
                    if ino is not None and own and ino != own and ctx._untracked_index().get(own) is not None:
                        # The path holds another file already, and the item's
                        # own inode (a rename keeps it) is on disk elsewhere in
                        # the untracked folders: renamed on and replaced before
                        # this event was handled (a load race). The hold names
                        # the item's inode, never the newcomer's (that would
                        # take the new file for the item and lose its bytes).
                        # A row whose inode is stale (an editor save not seen
                        # yet) keeps the inode found at the path.
                        ino = own
                    if ino is not None:
                        ctx.hold_moved(op.moved_id, p, ino)
                    else:
                        ctx.get_changer_work(op.moved_id, is_dir=_is_dir_node(ctx.db, op.moved_id)).new_op(
                            LocalDelete(missing_file=True))
                return
            dest = ctx.db.find_node_by_fs_name(parent_id, p.name)
            dest_fs = ctx.db.get_fs_item(dest.node_id) if dest is not None else None
            if (dest is not None and dest.node_id != op.moved_id and dest_fs is not None
                    and dest_fs.fs_type == FSItemType.REG.value and p.is_file() and not p.is_symlink()):
                # Moved onto a synced file (an editor's temp file renamed over
                # its target): an edit of the target's cloud
                # file; a tracked temp is a delete.
                if op.moved_id:
                    ctx.get_changer_work(op.moved_id, is_dir=False).new_op(LocalDelete())
                elif src_add is not None:
                    # The temp is still being uploaded: once it lands it is a
                    # tracked temp that is gone, so a delete like any other.
                    w = ctx.adds_in_flight.pop(src_add)
                    w.kwargs["superseded"] = True
                    ctx.readd_when_done(w, Path(src_add))
                ctx.get_changer_work(dest.node_id, is_dir=False).new_op(LocalModify())
                return
            if src_add is not None and ctx.redirect_add(event.src_path, p, parent_id):
                return  # an item still being uploaded or created moved on: that work follows it
            if not op.moved_id or ctx.db.get_fs_item(op.moved_id) is None:
                # Not a synced item (or not known yet): a new item here.
                ctx.get_changer_work(parent_id, is_dir=True).new_op(LocalAdd(name=p.name, consider_move=True))
                return
            ctx.record_local_move(op.moved_id, parent_id, p.name, p)
        elif isinstance(op, LocalRefresh):
            node_id = event.node_id
            if not node_id:
                # No node named: the top whose base folder holds the path.
                found = ctx.top_of_path(p)
                node_id = found[0] if found is not None else SpecialRootID.MAIN.value
            ctx.get_changer_work(node_id, is_dir=True).new_op(op)
        elif isinstance(op, LocalIgnore):
            if event.node_id and ctx.db.get_fs_item(event.node_id) is not None:
                ctx.get_changer_work(event.node_id, is_dir=_is_dir_node(ctx.db, event.node_id)).new_op(op)

    def _parent_node_id(self, p: Path) -> Optional[int]:
        ctx = self.context
        parent = p.parent
        try:
            resolved = parent.resolve()
        except OSError:
            return None
        if resolved == ctx.root_path:
            return SpecialRootID.MAIN.value
        top = ctx.fswatcher._base_paths.get(resolved)
        if top is not None and top != SpecialRootID.MAIN.value and ctx.db.get_fs_item(top) is not None:
            # The root of Shared drives or Shared with me: what lands there
            # meets the gates of tops.py.
            return top
        node = ctx.fswatcher._find_node_for_path(parent)
        if node is None or ctx.db.get_fs_item(node.node_id) is None:
            return None  # an untracked folder: its own upload scans its children
        return node.node_id

    def _resolve_node_id(self, path: Path) -> Optional[int]:
        node = self.context.fswatcher._find_node_for_path(path)
        return node.node_id if node else None


class LocalEventsMixin:
    """Account context methods for local events, held items and adds in flight."""

    def kept_in_ignored(self, node_id: int, inode_only: bool = False) -> bool:
        """Before a synced item whose local copy is missing is removed from
        the cloud (scan_identity.py keep_moved_copy): is it inside a folder
        the ignore rules match (moved there while yagds was stopped, or
        into a folder the watcher does not watch)? Found by its inode and
        type, plus its size and mtime unless `inode_only`
        (the watcher saw it renamed away). Then it is not a delete: it stops
        being synced and its cloud copy stays where it was (LocalIgnore)."""
        fs = self.db.get_fs_item(node_id)
        if fs is None or not fs.fs_ino:
            return False
        hit = self.fswatcher.find_in_ignored(fs.fs_ino)
        if hit is None or hit[1] != (fs.fs_type == FSItemType.DIR.value):
            return False
        if not inode_only and not hit[1]:
            try:
                st = os.lstat(hit[0])
            except OSError:
                return False
            if not self.same_item(fs, st, hit[0]):
                return False
        logger.info("%s is in the ignored folder %s: no longer synced; its cloud copy is kept", fs.fs_name,
                    hit[0].parent)
        self.get_changer_work(node_id, is_dir=hit[1]).new_op(LocalIgnore())
        return True

    def _holds(self) -> Dict[int, Dict[str, Any]]:
        out: Dict[int, Dict[str, Any]] = {}
        for key, h in self.db.list_sync_prefs(HOLD_PREFIX).items():
            try:
                nid = int(key[len(HOLD_PREFIX):])
            except ValueError:
                self.db.delete_sync_pref(key)
                continue
            if isinstance(h, dict):
                out[nid] = h
            else:
                self.db.delete_sync_pref(key)
        return out

    def is_held(self, node_id: int) -> bool:
        """The node, or a folder above it, is held (see hold_moved)."""
        cur: Optional[int] = node_id
        seen: Set[int] = set()
        while cur is not None and cur > 0 and cur not in seen:
            seen.add(cur)
            if isinstance(self.db.get_sync_pref(f"{HOLD_PREFIX}{cur}"), dict):
                return True
            n = self.db.get_node(cur)
            cur = n.parent_id if n is not None else None
        return False

    def hold_moved(self, node_id: int, path: Path, ino: str) -> None:
        key = f"{HOLD_PREFIX}{node_id}"
        prev = self.db.get_sync_pref(key)
        if isinstance(prev, dict) and prev.get("path") == str(path) and prev.get("ino") == ino:
            return
        logger.info("Synced item %s was moved to %s, which is not synced yet; holding it there until it is",
                    node_id, path)
        self.db.set_sync_pref(key, {"path": str(path), "ino": ino})

    def hold_stands(self, h: Dict[str, Any], path: Optional[Any] = None) -> Optional[os.stat_result]:
        """The lstat of the entry at the held path (or `path`) when it is
        still on the held inode."""
        p = path if path is not None else h.get("path", "")
        try:
            st = os.lstat(p)
        except OSError:
            return None
        return st if is_tracked_inode(p, st, h.get("ino")) else None

    def take_old_place(self, node_id: int, path: Path) -> bool:
        """Is the entry at `path`, the recorded place of synced item
        `node_id`, a new item while that synced item lives on somewhere
        else in the tree (held, or in a folder yagds does not track yet)?
        Then record the synced item as held there and take it out of its
        old name (vacate), so the new item is added as new. A different
        inode alone is not enough (editor saves replace the file); the
        synced item must be found elsewhere."""
        fs = self.db.get_fs_item(node_id)
        if fs is None or not fs.fs_ino or is_vacated_name(fs.fs_name):
            return False
        here = self.ino_at(path)
        if here is None or here == fs.fs_ino:
            return False
        is_dir = fs.fs_type == FSItemType.DIR.value
        found = self._lives_elsewhere(node_id, fs, path, path)
        if found is None:
            return False
        self.fswatcher.drop_pending_move_from(path)
        self.deletion_tracker.untrack(node_id)
        self.vacate(node_id)
        if is_dir:
            self.fswatcher.drop_stale_watches(path)
            self.fswatcher.watch_tree(path)
        logger.info("%s is a new item: synced item %s moved to %s, which is not synced yet", path, node_id, found)
        return True

    def _lives_elsewhere(self, node_id: int, fs: Any, old: Path, here: Path) -> Optional[Path]:
        """Where synced item `node_id` (local row `fs`, recorded at `old`)
        is found other than at `here`: held at a path that still has its
        inode, or by its inode in a folder yagds does not track yet (then
        held there). Its type is enough when it was seen renamed away from
        `old`; else its size and mtime must match too (an editor save gives
        the file at its place a new inode: that alone is no evidence)."""
        h = self._holds().get(node_id)
        if h is not None and h.get("path") != str(here) and self.hold_stands(h) is not None:
            return Path(h["path"])
        cand = self._untracked_index().get(fs.fs_ino)
        if cand is None or cand == here:
            return None
        try:
            st = os.lstat(cand)
        except OSError:
            return None
        is_dir = fs.fs_type == FSItemType.DIR.value
        rec = self.deletion_tracker.record_for_ino(fs.fs_ino)
        renamed_away = (self.fswatcher.has_pending_move_from(old)
                        or (rec is not None and rec.node_id == node_id and rec.moved_out))
        if self.second_name(node_id, cand, st):
            return None
        if fs_ino(st) == fs.fs_ino and (
                statmod.S_ISDIR(st.st_mode) == is_dir if renamed_away else self.same_item(fs, st, cand)):
            self.hold_moved(node_id, cand, fs.fs_ino)
            return cand
        return None

    def moved_from_old_place(self, node_id: int, src: Path, dst: Path) -> bool:
        """A rename from `src`, the place the DB still records for synced
        item `node_id`, to `dst`: is the renamed entry a new item made at
        that name while the synced item lives on elsewhere (held, or in a
        folder not synced yet)? "mv top.txt new1/; write top.txt; mv top.txt
        top.txt.2" with new1 not in the cloud yet: top.txt.2 is new. Taken
        for the synced item, it was renamed in the cloud, then moved into
        new1 by new1's scan, and top.txt.2 was never uploaded (fuzz seed
        201 under load). The decision rests on the synced item's own inode
        being found elsewhere, never on the inode at `dst` alone (the disk
        may be ahead of the events). Then the synced item is taken out of
        its old name (vacate) and True is returned: the caller treats the
        rename as one of an untracked item."""
        fs = self.db.get_fs_item(node_id)
        if fs is None or not fs.fs_ino or is_vacated_name(fs.fs_name):
            return False
        rec = self.get_fs_path(node_id)
        if rec is None or Path(rec) != src or self.ino_at(dst) == fs.fs_ino:
            return False
        found = self._lives_elsewhere(node_id, fs, src, dst)
        if found is None:
            return False
        self.deletion_tracker.untrack(node_id)
        self.vacate(node_id)
        logger.info("%s, renamed from %s, is a new item: synced item %s moved to %s, which is not synced yet",
                    dst, src, node_id, found)
        return True

    def vacate(self, node_id: int) -> None:
        """Take a held item out of its old name (see VACATED_NAME_PREFIX).
        The lmove marker (where the cloud copy is) is written first, so a
        crash in between leaves a plain pending move."""
        node = self.db.get_node(node_id)
        fs = self.db.get_fs_item(node_id)
        if node is None or fs is None or is_vacated_name(fs.fs_name):
            return
        key = f"{LMOVE_PREFIX}{node_id}"
        if not isinstance(self.db.get_sync_pref(key), dict):
            self.db.set_sync_pref(key, {"parent": node.parent_id, "name": fs.fs_name})
        self.db.update_synced_item(node_id=node_id, fs={"fs_name": f"{VACATED_NAME_PREFIX}{node_id}"})

    def release_hold_by_move(self, node_id: int) -> None:
        """A held item is being moved to its held place. Cloud changes made
        inside a held folder meanwhile could not be applied (its local copy
        was not where its cloud copy was): re-apply them soon, instead of
        waiting for the periodic re-apply."""
        key = f"{HOLD_PREFIX}{node_id}"
        if not isinstance(self.db.get_sync_pref(key), dict):
            return
        self.db.delete_sync_pref(key)
        if _is_dir_node(self.db, node_id):
            self.reapply_soon()

    def reapply_soon(self, delay: float = 0.5) -> None:
        if self._reapply_soon:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._reapply_soon = True

        def fire() -> None:
            self._reapply_soon = False
            asyncio.ensure_future(self.reapply_pending())

        loop.call_later(delay, fire)

    async def _holds_loop(self) -> None:
        """While items are held, look at them every HOLD_CHECK_INTERVAL: a
        held item removed or renamed inside the new folder (rm -r of it),
        or a new folder that became ignored, is noticed without waiting for
        a scan or the periodic re-apply."""
        while True:
            await asyncio.sleep(HOLD_CHECK_INTERVAL)
            if not self.started or self.suspended or self.is_paused or self.guarded:
                continue
            try:
                if self.db.list_sync_prefs(HOLD_PREFIX):
                    self.resolve_holds()
            except Exception:
                logger.warning("Checking held items failed for %s", self.account.email, exc_info=True)

    def resolve_holds(self) -> None:
        """Held items: moved as soon as their folder is synced; released
        (and treated as missing, which looks for them again before anything
        is removed) when they are no longer where they were held."""
        for nid, h in self._holds().items():
            key = f"{HOLD_PREFIX}{nid}"
            if self.db.get_fs_item(nid) is None:
                self.db.delete_sync_pref(key)
                continue
            path = Path(h.get("path", ""))
            if self.hold_stands(h) is None:
                self.db.delete_sync_pref(key)
                rec = self.get_fs_path(nid)
                if rec is not None and local_presence(rec) == "absent":
                    # The delete waits for this pass before its last look
                    # (scans_settled): moved on with its new folder, the item
                    # is found from the disk as it is, not by the watcher's
                    # names, which lag until it has read the renames.
                    self.request_root_scan(self.top_of(nid))
                    self.get_changer_work(nid, is_dir=_is_dir_node(self.db, nid)).new_op(
                        LocalDelete(missing_file=True))
                continue
            if self._under_ignored(path):
                # Held in a folder that is now ignored: no longer synced. The
                # cloud copy stays where it is (as for any move onto an
                # ignored path) and the markers go.
                self.db.delete_sync_pref(key)
                self.db.delete_sync_pref(f"{LMOVE_PREFIX}{nid}")
                self.get_changer_work(nid, is_dir=_is_dir_node(self.db, nid)).new_op(LocalIgnore())
                continue
            parent_id = self.handle_fs_events._parent_node_id(path)
            if parent_id is None:
                continue
            self.release_hold_by_move(nid)
            # Its old place may hold a new entry no event will bring again.
            self.record_local_move(nid, parent_id, path.name, path, readd_old=True)

    def redirect_add(self, src: Path, dst: Path, parent_id: Optional[int]) -> bool:
        """A new local item whose upload or folder creation is still running
        was renamed or moved: that work records it at its new place (and
        moves the cloud copy there) instead of a second upload starting."""
        w = self.adds_in_flight.get(str(src))
        if w is None or parent_id is None:
            return False
        here = self.ino_at(dst)
        if here is not None and w.kwargs.get("ino") not in (None, here):
            return False  # not the item that work adds (that one was made at src after this one left)
        del self.adds_in_flight[str(src)]
        logger.info("The add of %s follows it to %s", src, dst)
        w.kwargs["moved_to"] = (parent_id, dst.name, dst)
        self.adds_in_flight[str(dst)] = w
        self.readd_when_done(w, src)
        return True

    def readd_when_done(self, w: "Work", src: Path) -> None:
        """An add still running for `src` follows its item to another name
        (redirect_add) or gives it up (superseded). The parent's add for
        `src` stays registered under that name until the work ends, so an
        add for a new item made at `src` meanwhile ("write new.log; mv
        new.log new.log.1; write new.log", "mv N N.old; mkdir N") was folded
        into it: look at `src` again when it is done."""
        def again() -> None:
            if not os.path.lexists(src):
                return
            pid = self.handle_fs_events._parent_node_id(src)
            ino = self.ino_at(src)
            other = self.adds_in_flight.get(str(src))
            if other is not None and other is not w and other.kwargs.get("ino") in (None, ino):
                # Another new item moved here while its own add runs (two new
                # folders swapped through a temp name): that add records it
                # here; a second add would create it twice in the cloud.
                return
            held = self.db.find_node_by_fs_name(pid, src.name) if pid is not None else None
            fs = self.db.get_fs_item(held.node_id) if held is not None else None
            if fs is not None and ino is not None and fs.fs_ino == ino:
                return  # already recorded here (the other add finished first)
            if pid is not None:
                logger.info("%s: adding the new item made there while the add of the previous one ran", src)
                self.get_changer_work(pid, is_dir=True).new_op(LocalAdd(name=src.name, consider_move=True))

        w.add_done_callback(again)

    def _on_fs_event(self, ev: FSEvent) -> None:
        self._fs_generation += 1
        self.handle_fs_events.dispatch_event(ev)

    # -- lost events, periodic scans ------------------------------------------------------

    def start_watch_loops(self) -> None:
        """Hook the watcher's callbacks and start the device poll
        (base_watch.py) and the periodic scans of
        base folders the watcher cannot fully see. Safe to call again; runs also while the
        base folder is missing at start, so its return is noticed."""
        w = self.fswatcher
        w.on_lost_events = self._on_lost_events
        w.on_watch_limit = self._on_watch_limit
        self.ensure_base_watch()  # base_watch.py: base folders gone or back
        loops = self.__dict__.setdefault("_watch_loops", {})
        for name, fn in (("fs-poll", self._fs_poll_loop),):
            t = loops.get(name)
            if t is None or t.done():
                loops[name] = asyncio.ensure_future(fn())

    def stop_watch_loops(self) -> None:
        for t in self.__dict__.get("_watch_loops", {}).values():
            t.cancel()

    async def _fs_poll_loop(self) -> None:
        """Root scans (each through the top's changer, so its guard runs
        first) of base folders on a network filesystem
        (every 10 s) and of base folders with folders the watch
        limit left unwatched (every 60 s, after trying again to watch them)."""
        t = watch_timings()
        tick = max(0.1, min(t.polling, t.unwatched_poll))
        loop = asyncio.get_running_loop()
        last: Dict[Path, float] = {}
        while True:
            await asyncio.sleep(tick)
            polled = self.fswatcher.polled_bases()
            for base in [b for b in last if b not in polled]:
                del last[base]
            if not self.started or self.is_paused or self.suspended or self.guarded or not self.ready:
                continue
            now = loop.time()
            for base, (top, reason) in polled.items():
                interval = t.unwatched_poll if reason == "watch-limit" else t.polling
                if base not in last:
                    last[base] = now
                    continue
                if now - last[base] < interval:
                    continue
                last[base] = now
                try:
                    if self.fswatcher.is_limited(base) and self.fswatcher.retry_limited(base):
                        self._dismiss_notices("WATCH_LIMIT", base)
                    logger.info("Periodic scan of %s (%s)", base, reason)
                    self.get_changer_work(top, is_dir=True).new_op(LocalRefresh())
                except Exception:
                    logger.warning("Periodic scan of %s failed", base, exc_info=True)

    def _on_watch_limit(self, base: Path, top: int) -> None:
        self.add_notice_once(
            "WATCH_LIMIT",
            f"The inotify watch limit (fs.inotify.max_user_watches) was reached: not every folder in {base} is "
            f"watched. yagds scans {base} every {watch_timings().unwatched_poll:.0f} s instead, so changes "
            f"there are synced late. Raise the limit (sysctl fs.inotify.max_user_watches) to watch everything.",
            base, top)

    def _on_lost_events(self, why: str) -> None:
        """Events were lost (the kernel queue overflowed). Deletes
        the watcher was holding are dropped (their items, if gone, are found
        missing by the scan, which also sees where moved ones went), and
        every mounted top gets a root scan: the scan pass alone decides
        what changed meanwhile."""
        logger.warning("Local events were lost (%s) for %s: scanning every base folder", why, self.account.email)
        self.deletion_tracker.clear()
        # A base folder deleted (and maybe made again at once) while events
        # were lost: its own delete event may be among the lost ones, so the
        # watcher looked at its watch (fswatcher `_on_events_lost`). The
        # base folders are judged first; the scans below run the guards.
        self.check_base_paths()
        for top in self.mounted_tops():
            self.request_root_scan(top)
