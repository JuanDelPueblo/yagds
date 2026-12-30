"""Local scan and identity: what a scan found (synced items found somewhere
else, moved-away originals, replaced names) and running a scan.
"""

from __future__ import annotations

import asyncio
import os
import stat as statmod
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

from ..core.config import MTIME_TOLERANCE, get_timings, is_excluded_file, is_temp_download_file, is_test_mode
from .fswatcher import hash_regular_file
from ..core.models import (
    CloudItemType,
    FSItem,
    FSItemType,
    LocalAdd,
    LocalDelete,
    LocalIgnore,
    LocalModify,
    LocalMove,
    LocalRefresh,
    SyncFlag,
)
from ..drive.transfers import dl_temp_is_current, parse_dl_temp_name
from .base import HOLD_PREFIX, Work, logger
from .cloud_to_local import ModifyLocalReg
from .fsops import fs_ino, local_presence
from .gdocs import LINK_FILE_EXTENSIONS, read_link_file
from .scan_plan import DIR, LINK, OTHER, REG, Entry, Op, Row, decide, join, same_device

# a pass over a large tree yields to the event loop.
YIELD_EVERY = 100  # entries of a listing handled between two yields
EMIT_BATCH = 200  # adds and edits emitted between two yields
BATCHED_KINDS = ("add", "modify")


class ScanIdentityMixin:
    """Account context methods that recognise moved and replaced items."""

    # -- synced items found somewhere else (moves the watcher did not pair) -------------
    #
    # A rename or move made while yagds was stopped, paused or killed, or
    # into a folder yagds does not track yet, reaches the engine as "an
    # untracked item here" plus "a synced item missing there". The item is
    # matched by type and inode for folders. For regular files, check size
    # and mtime too. Scans and the create gate also check synced content.
    # A Google Docs link file carries its Drive file ID.

    @staticmethod
    def ino_at(path: Any) -> Optional[str]:
        try:
            return fs_ino(os.lstat(path))
        except OSError:
            return None

    def second_name(self, node_id: int, here: Path, st: os.stat_result) -> bool:
        """A recorded inode alone cannot distinguish a move from a hard link."""
        if st.st_nlink < 2 or not statmod.S_ISREG(st.st_mode):
            return False
        other = self.get_fs_path(node_id)
        return other is not None and Path(other) != here and self.ino_at(other) == fs_ino(st)

    def same_item(self, fs: FSItem, st: os.stat_result, path: Any) -> bool:
        """An inode hit (the entry at `path`, lstat `st`) is the same item
        when its type matches the local row and (for files) its size and
        mtime match."""
        is_dir = statmod.S_ISDIR(st.st_mode)
        if is_dir != (fs.fs_type == FSItemType.DIR.value):
            return False
        if is_dir:
            return True
        if not statmod.S_ISREG(st.st_mode):
            return False
        return st.st_size == fs.fs_size and abs(st.st_mtime - fs.fs_mtime) < MTIME_TOLERANCE

    def synced_md5(self, node_id: int) -> str:
        """The MD5 the item last synced with (lower-case hex); "" for an item
        with none (a Google file's link file)."""
        cl = self.db.get_cl_item(node_id)
        return (cl.cl_checksum or "").lower().removeprefix("md5:") if cl is not None else ""

    def _left_its_place(self, node_id: int, ino: str) -> bool:
        """The node's recorded local path does not hold this inode (any more)."""
        p = self.get_fs_path(node_id)
        if p is None:
            return True
        presence = local_presence(p)
        if presence == "unknown":
            return False
        return presence == "absent" or self.ino_at(p) != ino

    def find_moved_node(self, path: Path, st: os.stat_result) -> Optional[int]:
        """The synced node that the untracked entry at `path` is, or None."""
        ino = fs_ino(st)
        for nid, h in self._holds().items():
            if h.get("ino") != ino:
                continue
            fs = self.db.get_fs_item(nid)
            if fs is None:
                continue
            # A held item was seen moving there by the watcher: still at the
            # held path with its type, it is that item (it may have been
            # edited before or after the move). Anywhere else, the full match applies.
            same_type = statmod.S_ISDIR(st.st_mode) == (fs.fs_type == FSItemType.DIR.value)
            if same_type and ((str(path) == h.get("path") and self.hold_stands(h, path) is not None)
                              or self.same_item(fs, st, path)):
                return nid
        kind = FSItemType.DIR.value if statmod.S_ISDIR(st.st_mode) else FSItemType.REG.value
        pending = self.fswatcher._reclaim_pending(ino, kind, st, path, inode_only=True)
        if pending is not None:
            return pending  # its MOVED_FROM is still waiting for a partner: this is it
        rec = self.deletion_tracker.record_for_ino(ino)
        fs = self.db.get_fs_item(rec.node_id) if rec is not None else None
        if fs is not None:
            same_type = statmod.S_ISDIR(st.st_mode) == (fs.fs_type == FSItemType.DIR.value)
            # A rename away allows edits during the move. A delete needs
            # the full match because the inode may have been reused.
            if (same_type and (rec.moved_out or self.same_item(fs, st, path))
                    and self._left_its_place(rec.node_id, ino)):
                self.deletion_tracker.untrack(rec.node_id)
                return rec.node_id
        return None

    def defer_to_scan(self, path: Path, st: os.stat_result) -> bool:
        """An untracked entry the watcher has no evidence about, whose inode
        (or Google Doc id) is a synced item's that left its recorded place:
        whether it is that item is decided by a pass over the whole base
        folder (scan_plan), not here. Asks for that pass; the caller drops
        its add (the pass adds the entry if it is new)."""
        ino = fs_ino(st)
        cands = list(self.db.find_fs_by_ino(ino))
        if statmod.S_ISREG(st.st_mode) and path.suffix.lower() in LINK_FILE_EXTENSIONS:
            fid = read_link_file(path).get("file_id")
            node = self.db.get_node_by_cl_id(str(fid)) if fid else None
            if node is not None:
                cands.append(node.node_id)
        here = self.top_of_path(path)
        if here is None:
            return False
        deferred = False
        for nid in cands:
            fs = self.db.get_fs_item(nid)
            if fs is None or not self._left_its_place(nid, fs.fs_ino or ino):
                continue
            top = self.top_of(nid)
            if top != here[0]:
                # From another top: a pass of one base folder never pairs
                # items across base folders. It is new here, and gone there
                # (that top's pass looks at its place).
                logger.info("%s may be synced item %s of another base folder moved there; adding it as new",
                            path, nid)
                self.request_root_scan(top)
                continue
            logger.info("%s may be synced item %s moved there; deciding by a scan of the base folder",
                        path, nid)
            deferred = True
        if deferred:
            self.request_root_scan(here[0])
        return deferred

    def _untracked_index(self) -> Dict[str, Path]:
        """'dev/ino' -> path of every entry in a watched folder yagds does not
        track (a new folder not yet in the cloud), and 'doc:<file id>' for
        the link files there. Rebuilt only after new watcher events."""
        cached = self._uidx
        # Which folders are tracked is in the DB: any write to it (a folder
        # vacated, moved, created, removed) may change the answer.
        gen = (self._fs_generation, len(self.fswatcher._path_to_wd), self.db.change_count())
        if cached is not None and cached[0] == gen:
            return cached[1]
        idx: Dict[str, Path] = {}
        # Every watched base folder (My Drive, Shared drives, ...) by its top.
        known: Dict[Path, Optional[int]] = {}
        for top in self.mounted_tops():
            base = self.top_base_path(top)
            if base is not None:
                known[base] = top
        bases = list(known)

        def node_of(p: Path) -> Optional[int]:
            if p in known:
                return known[p]
            if not any(b in p.parents for b in bases):
                return None
            parent = node_of(p.parent)
            res: Optional[int] = None
            if parent is not None:
                child = self.db.find_node_by_fs_name(parent, p.name)
                if child is not None and self.db.get_fs_item(child.node_id) is not None:
                    res = child.node_id
            known[p] = res
            return res

        count = 0
        for d in list(self.fswatcher._path_to_wd):
            if not any(b in d.parents for b in bases) or node_of(d) is not None:
                continue
            try:
                entries = list(os.scandir(d))
            except OSError:
                continue
            for e in entries:
                if is_excluded_file(e.name) or is_temp_download_file(e.name):
                    continue
                try:
                    st = e.stat(follow_symlinks=False)
                except OSError:
                    continue
                ep = Path(e.path)
                idx[fs_ino(st)] = ep
                if statmod.S_ISREG(st.st_mode) and ep.suffix.lower() in LINK_FILE_EXTENSIONS:
                    fid = read_link_file(ep).get("file_id")
                    if fid:
                        idx[f"doc:{fid}"] = ep
                count += 1
            if count > 200000:
                break
        self._uidx = (gen, idx)
        return idx

    def keep_moved_copy(self, node_id: int, inode_only: bool = False) -> bool:
        """Before a synced item whose local copy is missing is removed from
        the cloud: is it held, or sitting in a folder yagds does not track
        yet? Then it was moved, not deleted (it is held until that folder is
        in the cloud)."""
        fs = self.db.get_fs_item(node_id)
        if fs is None:
            # Detached (tops.py detach_local_copy): a delete still queued for
            # it is not a delete of its cloud copy.
            return node_id in self.detached
        h = self._holds().get(node_id)
        if h is not None:
            hst = self.hold_stands(h)
            if (hst is not None
                    and statmod.S_ISDIR(hst.st_mode) == (fs.fs_type == FSItemType.DIR.value)):
                return True
            self.db.delete_sync_pref(f"{HOLD_PREFIX}{node_id}")
        idx = self._untracked_index()
        found = idx.get(fs.fs_ino) if fs.fs_ino else None
        if found is not None:
            try:
                st = os.lstat(found)
            except OSError:
                st = None
            # Seen renamed away (not deleted), its inode is still its own: a
            # type match is enough (it may have been edited before the move).
            if st is not None and fs_ino(st) == fs.fs_ino and (
                    self.same_item(fs, st, found) if not inode_only
                    else statmod.S_ISDIR(st.st_mode) == (fs.fs_type == FSItemType.DIR.value)):
                self.hold_moved(node_id, found, fs.fs_ino)
                return True
        cl = self.db.get_cl_item(node_id)
        if cl is not None and cl.cl_type == CloudItemType.GOOGLE.value:
            found = idx.get(f"doc:{cl.cl_id}")
            ino = self.ino_at(found) if found is not None else None
            if found is not None and ino is not None:
                self.hold_moved(node_id, found, ino)
                return True
        if self.kept_in_ignored(node_id, inode_only=inode_only):
            return True  # local_events.py: moved into an ignored folder (LocalIgnore)
        return False

    def _under_ignored(self, path: Path) -> bool:
        """`path` or a folder above it (below its base folder) is ignored."""
        found = self.top_of_path(path)
        if found is None:
            return False
        base = found[1]
        p = path
        while p != base and base in p.parents:
            try:
                is_dir = p.is_dir() if p != path else (path.is_dir() and not path.is_symlink())
            except OSError:
                is_dir = False
            if self.ignore_matcher.is_ignored(p, is_dir=is_dir, full_path=p):
                return True
            p = p.parent
        return False

    # -- scan ------------------------------------------------------------------------------

    def temp_is_stale(self, name: str) -> bool:
        """A download temp file ".~<cl_id>-xxxxxx.yagdsdl" is kept only while
        a download can still resume it: its item exists, and is not on disk
        yet or has a newer cloud version than the one on disk."""
        parsed = parse_dl_temp_name(name)
        if parsed is None:
            return True
        node = self.db.get_node_by_cl_id(parsed[0])
        if node is None:
            return True
        if node.node_id in self.downloads or any(
                isinstance(w, ModifyLocalReg) for w in self._running_works(node.node_id)):
            return False
        cl = self.db.get_cl_item(node.node_id)
        res = self.db.get_cl_resource(parsed[0])
        cur = res or cl
        # a fragment of another cloud version can never be resumed.
        if cur is not None and not dl_temp_is_current(parsed[1], cur.cl_checksum, cur.cl_mtime):
            return True
        if self.db.get_fs_item(node.node_id) is None:
            return False
        return not (cl and res and (res.cl_checksum or "") != (cl.cl_checksum or ""))

    def _running_works(self, node_id: int) -> List[Work]:
        w = self.changer_works.get(node_id)
        return w._subs.get_all() if w is not None else []


    # -- scan passes -----------------------------------------------------------------------
    #
    # LocalRefresh of a folder is one pass over its subtree (scan_plan): the
    # disk is listed (in a worker thread, folder by folder, so the event loop
    # keeps serving IPC, polls and transfers), then the
    # DB is read, everything is decided at once, and the operations are
    # emitted in the same step as that read, each re-checked against the
    # disk first. A pass below the base folder that finds something it
    # cannot settle alone (an item missing from it, or one from elsewhere)
    # asks for a pass over the whole base folder instead.
    #
    # Every top with a base folder of its own (My Drive, Shared drives,
    # Shared with me) is a root: a pass over a top is a root pass, with
    # paths relative to that top's base folder, and a pass below it asks
    # for a pass of the top it is in. Passes never pair items across base
    # folders by inode: an item moved from one into another while yagds
    # did not see it is gone from the first and new in the second.

    def _is_scan_root(self, node_id: int) -> bool:
        node = self.db.get_node(node_id)
        # (EXT: a custom-location folder is a top of its own, ext_tops.py)
        return node is not None and (node.parent_id is None or bool(node.sync_flags & SyncFlag.EXT))

    def run_scan(self, node_id: int) -> Optional[Work]:
        """LocalRefresh: start (or fold into) the scan pass of this folder.
        Root passes run their top's empty-base guard first (every time)."""
        path = self.get_fs_path(node_id)
        if not path or not Path(path).is_dir():
            return None
        if self._is_scan_root(node_id) and self.top_halted(node_id):
            logger.warning("Local refresh halted for %s: the base folder %s is empty", self.account.email, path)
            return None
        worker = self.changer_works.get(node_id)
        if worker is None:
            # Not called from the folder's own work: go through it, so the
            # pass is registered there (and counted as pending work).
            self.get_changer_work(node_id, is_dir=True).new_op(LocalRefresh())
            w = self.changer_works.get(node_id)
            return w._subs.get(LocalRefresh) if w is not None else None
        cur = worker._subs.get(LocalRefresh)
        if cur is not None:
            cur.kwargs["again"] = True  # one more pass when this one ends
            return cur
        work = LocalScan(name="LocalScan", node_id=node_id, context=self)
        return worker.new_sub_work(LocalRefresh, work)

    async def scan_and_wait(self, node_id: int) -> bool:
        """Run a scan pass of this folder and wait until it has emitted.
        False when no pass ran: the folder is gone, its top's guard halted
        it, or the account drops its work (paused, suspended, guarded)."""
        w = self.run_scan(node_id)
        if w is None:
            return False
        task = getattr(w, "_task", None)
        if task is not None:
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
        return True

    def request_root_scan(self, top: int, delay: Optional[float] = None) -> None:
        """A pass over the whole base folder of `top`, soon. Counted as
        pending work while it waits, so nothing reports idle before it has
        run. One request per top waits at a time."""
        pending = self._root_scan_pending
        if top in pending:
            return
        if delay is None:
            delay = max(0.2, 2 * get_timings().move_pair_delay)
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        pending.add(top)
        self._busy += 1
        fired: Dict[int, asyncio.Future] = self.__dict__.setdefault("_root_scan_fired", {})
        fired[top] = loop.create_future()

        def fire() -> None:
            pending.discard(top)
            self._busy -= 1
            try:
                self.run_scan(top)
            finally:
                fut = fired.pop(top, None)
                if fut is not None and not fut.done():
                    fut.set_result(None)

        loop.call_later(delay, fire)

    async def scans_settled(self, node_id: int, limit: float = 30.0) -> None:
        """Wait until no scan pass of the top `node_id` is in is requested
        or running (at most `limit` seconds). A synced item missing from its
        place, or with another inode at its place, may be one of those
        passes' finds (moved into a folder that was new when it moved, and
        is in the cloud now): its delete or upload is decided once they
        have emitted, so a move is never sent as a trash, nor the file made
        at its old name as its new content."""
        top = self.top_of(node_id)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + limit
        while (left := deadline - loop.time()) > 0:
            waits: List[Any] = []
            fut = self.__dict__.get("_root_scan_fired", {}).get(top)
            if fut is not None and not fut.done():
                waits.append(fut)
            for nid, w in list(self.changer_works.items()):
                sub = w._subs.get(LocalRefresh)
                task = getattr(sub, "_task", None) if sub is not None else None
                if task is not None and not task.done() and nid != node_id and self.top_of(nid) == top:
                    waits.append(task)
            if not waits:
                return
            await asyncio.wait(waits, timeout=left)  # never cancels them

    @staticmethod
    def _rel(p: Any, base: Path) -> Optional[str]:
        """`p` relative to the base folder `base` ("" for the base folder
        itself), or None when it is not inside it."""
        r = os.path.relpath(str(p), str(base))
        if r == ".":
            return ""
        if r == ".." or r.startswith("../"):
            return None
        return r

    async def _collect(self, top: Path, base: Path, *, preview: bool = False) -> Tuple[List[Entry], Set[str]]:
        """Every entry on disk below `top`, folder by folder (each listing
        in a worker thread). Ignored folders are not descended; folders that
        cannot be listed, and entries that cannot be stat'ed, are unknown
        (nothing at or below them is decided)."""
        entries: List[Entry] = []
        unlisted: Set[str] = set()
        delay = 0.0
        if is_test_mode():
            try:
                delay = float(os.environ.get("YAGDS_TEST_SCAN_DIR_DELAY", "0") or 0)
            except ValueError:
                delay = 0.0
        queue: List[Path] = [top]
        while queue:
            d = queue.pop(0)
            listing = await asyncio.to_thread(_list_dir, str(d), delay)
            if listing is None:
                if preview:
                    raise OSError(f"Could not list {d}. Check folder permissions and try again.")
                logger.warning("Cannot list %s; nothing in it is decided in this scan", d)
                unlisted.add(self._rel(d, base) or "")
                continue
            for i, (name, kind, size, mtime, ino, doc) in enumerate(listing):
                if i % YIELD_EVERY == YIELD_EVERY - 1:
                    # what is done per entry here (the
                    # ignore checks stat the entry) adds up in a large folder.
                    # Nothing is decided from the listing until it is complete.
                    await asyncio.sleep(0)
                p = d / name
                rel = self._rel(p, base) or name
                if is_temp_download_file(name):
                    # Stale partial downloads (no download can resume them) are deleted.
                    try:
                        if not preview and self.temp_is_stale(name):
                            logger.info("Permanently deleting the stale download temp file %s", p)
                            os.unlink(p)
                    except OSError:
                        pass
                    continue
                if kind is None:
                    if preview:
                        raise OSError(f'Could not inspect {p}. Run the preview again.')
                    # an entry whose stat fails is skipped, never taken as missing.
                    logger.warning("Cannot stat %s; skipping it in this scan", p)
                    unlisted.add(rel)
                    continue
                try:
                    ignored = self.ignore_matcher.is_ignored(p, is_dir=kind == DIR, full_path=p)
                except OSError:
                    ignored = False
                entries.append(Entry(rel, kind, size, mtime, ino, doc, ignored))
                if kind == DIR:
                    if ignored:
                        unlisted.add(rel)
                    else:
                        queue.append(p)
        return entries, unlisted

    def _snapshot_rows(self, node_id: int, scope: str, entries: List[Entry], top: int, base: Path) -> List[Row]:
        """The tracked items below the scope, and those from outside it that
        an entry inside it may be (held there by the watcher, or, in a pass
        below the top, an item of the same top with its inode here while its
        own place no longer holds it). Paths are relative to `base`, the
        base folder of the top `top` the scope is in. Read in one step with
        the decision and the first emitted batch (no awaits), so the DB
        cannot change in between; later batches of adds and edits are
        re-checked against the disk after each yield (scan_pass)."""
        holds = self._holds()
        pending_src = {str(pm.src_path) for pm in self.fswatcher._pending_moves.values()}
        rows: List[Row] = []
        in_rows: Set[int] = set()

        def add_subtree(top: int, top_path: str, in_scope: bool) -> None:
            stack = [(top, top_path)]
            while stack:
                pid, ppath = stack.pop()
                for cid, fs in self.db.get_fs_children(pid).items():
                    if cid in in_rows:
                        continue
                    rows.append(self._row(cid, pid, join(ppath, fs.fs_name), fs, holds, pending_src, in_scope,
                                          base))
                    in_rows.add(cid)
                    if fs.fs_type == FSItemType.DIR.value:
                        stack.append((cid, join(ppath, fs.fs_name)))

        add_subtree(node_id, scope, True)
        # Held items whose hold is inside the scope, with their content: the
        # watcher saw them arrive there, from anywhere (from another top
        # too: the move then goes through record_local_move and its gates).
        for nid, h in holds.items():
            hp = self._rel(h.get("path", ""), base)
            if nid in in_rows or hp is None or not (not scope or hp == scope or hp.startswith(scope + "/")):
                continue
            fs = self.db.get_fs_item(nid)
            node = self.db.get_node(nid)
            p = self.get_fs_path(nid)
            if fs is None or node is None or node.parent_id is None or p is None:
                continue
            # Its recorded place, relative to this base folder even when it
            # is in another top's ("../<other base>/..."): never an entry here.
            rpath = os.path.relpath(p, str(base))
            rows.append(self._row(nid, node.parent_id, rpath, fs, holds, pending_src, False, base))
            in_rows.add(nid)
            if fs.fs_type == FSItemType.DIR.value:
                add_subtree(nid, rpath, True)
        if self._is_scan_root(node_id):
            return rows  # a root pass has every item of its top already
        # Items from elsewhere in this top whose inode (or Google Doc id) is here.
        known = {r.ino for r in rows if r.ino}
        for e in entries:
            if e.kind not in (DIR, REG):
                continue
            cands: List[int] = []
            if e.ino and e.ino not in known:
                cands.extend(self.db.find_fs_by_ino(e.ino))
            if e.doc_id:
                n = self.db.get_node_by_cl_id(str(e.doc_id))
                if n is not None:
                    cands.append(n.node_id)
            for nid in cands:
                if nid in in_rows:
                    continue
                fs = self.db.get_fs_item(nid)
                node = self.db.get_node(nid)
                p = self.get_fs_path(nid)
                if fs is None or node is None or node.parent_id is None or p is None:
                    continue
                rp = self._rel(p, base)
                if rp is None or self.top_of(nid) != top:
                    continue  # of another top: new here, gone there
                if local_presence(p) == "present" and self.ino_at(p) == fs.fs_ino:
                    continue  # still at its own place (a hard link, or a reused inode)
                rows.append(self._row(nid, node.parent_id, rp, fs, holds, pending_src, False, base))
                in_rows.add(nid)
        return rows

    def _local_change_in_flight(self, nid: int) -> Tuple[bool, bool]:
        """(moved, edited): a local move of the item is still being applied
        (the watcher saw it; its row is not updated yet), or the delete it
        became after the watcher saw it renamed away (moved out of the
        watched folders) is still being decided; and a local edit of it is
        still being applied. Like an unpaired rename, that is evidence the
        item went somewhere and was not deleted: an inode hit with the same
        type is it, even if a just-made edit changed its size and mtime.
        Required to match those too, a file edited and then moved into a
        new folder at once was taken for deleted, and its cloud copy
        trashed and uploaded again as a new file. An edit alone is weaker
        evidence (scan_plan: an item saved over keeps its old inode in its
        row until the edit is applied)."""
        w = self.changer_works.get(nid)
        if w is None:
            return False, False
        delete = w._subs.get(LocalDelete)
        moved = w._subs.get(LocalMove) is not None or (delete is not None and bool(delete.kwargs.get("moved_out")))
        return moved, w._subs.get(LocalModify) is not None

    def _row(self, nid: int, parent: int, rel: str, fs: FSItem, holds: Dict[int, Dict[str, Any]],
             pending_src: Set[str], in_scope: bool, base: Path) -> Row:
        h = holds.get(nid)
        hp = self._rel(h["path"], base) if h and h.get("path") else None
        # A hold in another base folder is no evidence for this pass: the
        # item is missing here, and RemoveCloudItem finds it held there.
        # Ignore a hold if the recorded inode is no longer at that path.
        hold = (hp, str(h.get("ino"))) if h and hp and self.hold_stands(h) is not None else None
        abs_path = os.path.normpath(str(base / rel)) if rel else str(base)
        rec = self.deletion_tracker._by_node_id.get(nid)
        moved, edited = self._local_change_in_flight(nid)
        renamed_away = abs_path in pending_src or bool(rec is not None and rec.moved_out) or moved
        doc_id = None
        md5 = None
        if fs.fs_type == FSItemType.REG.value:
            md5 = self.synced_md5(nid) or None
            if os.path.splitext(fs.fs_name)[1].lower() in LINK_FILE_EXTENSIONS:
                cl = self.db.get_cl_item(nid)
                if cl is not None and cl.cl_type == CloudItemType.GOOGLE.value:
                    doc_id = cl.cl_id
        return Row(nid, parent, rel, fs.fs_type == FSItemType.DIR.value, fs.fs_size or 0, fs.fs_mtime or 0.0,
                   fs.fs_ino or None, in_scope, hold, renamed_away, doc_id, edited, md5)

    @staticmethod
    def _still(e: Optional[Entry], path: str, base: Path, same_file: bool = False) -> bool:
        """Check that the listed inode is still at the path or the path is still absent.

        Moves and holds also require the same kind and, for non-directories,
        unchanged size and mtime to guard against inode reuse.
        """
        p = base / path
        try:
            st = os.lstat(p)
        except (FileNotFoundError, NotADirectoryError):
            return e is None
        except OSError:
            # Cannot be checked (EACCES above it): not a race. Nothing done
            # for it can remove anything (a delete checks presence again and
            # never acts on "unknown").
            return True
        if e is None or fs_ino(st) != e.ino:
            return False
        if not same_file:
            return True
        kind = DIR if statmod.S_ISDIR(st.st_mode) else REG if statmod.S_ISREG(st.st_mode) else OTHER
        return kind == e.kind and (kind == DIR or (st.st_size == e.size and st.st_mtime == e.mtime))

    async def scan_pass(self, node_id: int) -> None:
        """One scan pass over the folder `node_id` (see scan_plan)."""
        path = self.get_fs_path(node_id)
        if not path or not Path(path).is_dir():
            return
        top = Path(path)
        # The top this folder is in, and its base folder: every path of the
        # pass is relative to it, and a root pass is a pass over a top.
        top_id = self.top_of(node_id)
        base_s = self.get_fs_path(top_id)
        if not base_s:
            return
        base = Path(base_s)
        is_root = node_id == top_id
        if self._rel(top, base) is None:
            return
        top_ino = self.ino_at(top)
        entries, unlisted = await self._collect(top, base)
        if self.is_paused or self.suspended or self.guarded or not self.ready:
            return
        listed = entries
        digests: Dict[str, str] = {}  # entry path -> MD5, of the files read for scan_plan's `proof`
        read = False
        while True:
            entries = listed
            # From here to the first emitted batch: no awaits (the DB is read and
            # written in one step). Only the later batches of adds and edits
            # follow yields, each re-checked against the disk first.
            if self.get_fs_path(node_id) != path or self.get_fs_path(top_id) != base_s or self.ino_at(top) != top_ino:
                if not is_root:
                    self.request_root_scan(top_id)
                return
            if not is_root:
                own = self.db.get_fs_item(node_id)
                if own is not None and top_ino is not None and own.fs_ino != top_ino and same_device(
                        own.fs_ino, top_ino):
                    logger.info("Scan of %s: the folder there is not on its recorded inode; scanning the base "
                                "folder", top)
                    self.request_root_scan(top_id)
                    return
            scope = self._rel(top, base) or ""
            if scope in unlisted:
                return  # the folder itself could not be listed: never taken as empty
            if is_root and self.db.get_fs_children(node_id) and not any(
                    not is_excluded_file(e.path) for e in entries if "/" not in e.path):
                if self.top_halted(node_id):
                    return
            rows = self._snapshot_rows(node_id, scope, entries, top_id, base)
            asked: Dict[str, Entry] = {}

            def proof(r: Row, e: Entry) -> bool:
                if r.md5 and e.path not in digests:
                    asked[e.path] = e
                return bool(r.md5) and digests.get(e.path) == r.md5

            plan = decide(scope, node_id, rows, entries, unlisted, is_root=is_root, proof=proof)
            if not asked or read:
                break
            # A matching inode, size and mtime can also indicate inode reuse.
            # Hash each candidate once in a worker thread, then rerun the
            # plan against current records. Unread candidates lack proof.
            read = True
            digests = await asyncio.to_thread(_hash_entries, base, list(asked.values()))
            if self.is_paused or self.suspended or self.guarded or not self.ready:
                return
        if plan.need_root:
            logger.info("Scan of %s needs the whole base folder %s: %s", top, base, plan.reason)
            self.request_root_scan(top_id)
            return
        by_path = {e.path: e for e in entries}
        row_of = {r.node_id: r for r in rows}
        # The operations that settle identity (moves, holds, deletes...) are
        # re-checked and emitted in one step with the decision. The adds and
        # edits of single entries, which the watcher sends at any time too,
        # follow in batches with a yield to the event loop between them:
        # each batch is re-checked against the disk
        # right before it is emitted, with no await in between.
        first = [op for op in plan.ops if op.kind not in BATCHED_KINDS]
        # In name order (the listing's order is the directory's own).
        rest = sorted((op for op in plan.ops if op.kind in BATCHED_KINDS),
                      key=lambda op: (BATCHED_KINDS.index(op.kind), op.path or ""))
        stale = self._stale_ops(first + rest[:EMIT_BATCH], by_path, base)
        if stale:
            n = self._stale_passes.get(top_id, 0) + 1
            self._stale_passes[top_id] = n
            if n > 20:
                # The disk keeps changing under the scan: nothing is emitted
                # now; another pass is made in a while (not counted as
                # pending work, so a busy disk does not keep the account
                # from reporting idle), or at sync_now or resume.
                logger.warning("Scan of %s keeps racing with changes (%s at %s); trying again later", top,
                               stale[0].kind, stale[0].path)
                self._stale_passes[top_id] = 0
                try:
                    asyncio.get_running_loop().call_later(10.0, self.run_scan, top_id)
                except RuntimeError:
                    pass
                return
            logger.info("Scan of %s raced with changes (%s at %s); scanning again", top, stale[0].kind,
                        stale[0].path)
            self.request_root_scan(top_id, delay=min(2.0, 0.2 * n))
            return
        self._stale_passes[top_id] = 0
        self._emit_ops(first + rest[:EMIT_BATCH], row_of, base)
        for i in range(EMIT_BATCH, len(rest), EMIT_BATCH):
            logger.debug("Scan of %s: %d of %d operations emitted", top, len(first) + i, len(plan.ops))
            await asyncio.sleep(_emit_yield_delay())
            batch = rest[i:i + EMIT_BATCH]
            if self.is_paused or self.suspended or self.guarded or not self.ready:
                return  # what is left is found again by the scan at resume
            moved = (self.get_fs_path(node_id) != path or self.get_fs_path(top_id) != base_s
                     or self.ino_at(top) != top_ino)
            stale = [] if moved else self._stale_ops(batch, by_path, base)
            if moved or stale:
                # The disk changed under the pass after part of it was
                # emitted: the rest is not emitted from this listing; a new
                # pass decides it from the disk as it is now.
                logger.info("Scan of %s raced with changes after %d of %d operations; scanning again", top,
                            len(first) + i, len(plan.ops))
                self.request_root_scan(top_id)
                return
            self._emit_ops(batch, row_of, base)
        logger.info("Scan pass of %s done: %d entries, %d synced items, %d operations", top, len(entries),
                    len(rows), len(plan.ops))
        self.resolve_holds()

    def _stale_ops(self, ops: List[Op], by_path: Dict[str, Entry], base: Path) -> List[Op]:
        """The operations whose part of the disk is no longer as the listing saw it."""
        stale: List[Op] = []
        for op in ops:
            if op.kind in ("move", "hold", "add", "modify", "ignore"):
                if not self._still(by_path.get(op.path or ""), op.path or "", base,
                                   same_file=op.kind in ("move", "hold")):
                    stale.append(op)
            elif op.kind == "gone":
                # Its recorded place, and the place it would have below its
                # parent now, are as the listing saw them (a row recorded
                # after that folder was listed is not taken as missing).
                cur = self.get_fs_path(op.node_id)
                for p in {self._rel(cur, base) if cur else None, op.path}:
                    if p is not None and not self._still(by_path.get(p), p, base):
                        stale.append(op)
                        break
        return stale

    def _emit_ops(self, ops: List[Op], row_of: Dict[int, Row], base: Path) -> None:
        for op in ops:
            r = row_of.get(op.node_id) if op.node_id is not None else None
            abs_path = base / op.path if op.path else None
            if op.kind == "typechange":
                was = FSItemType.DIR.value if r and r.is_dir else FSItemType.REG.value
                now = FSItemType.REG.value if r and r.is_dir else FSItemType.DIR.value
                logger.warning("Type of the file changed from %s to %s: %s", was, now, abs_path)
            elif op.kind == "ignore":
                self.get_changer_work(op.node_id, is_dir=bool(r and r.is_dir)).new_op(LocalIgnore())
            elif op.kind == "vacate":
                logger.info("Scan: synced item %s is no longer at %s (%s)", op.node_id, r.path if r else "?", op.via)
                if r is not None and r.path:
                    self.fswatcher.drop_pending_move_from(Path(os.path.normpath(base / r.path)))
                self.deletion_tracker.untrack(op.node_id)
                self.vacate(op.node_id)
            elif op.kind == "hold":
                logger.info("Scan found synced item %s at %s, in a folder that is not synced yet", op.node_id,
                            abs_path)
                self.hold_moved(op.node_id, abs_path, str(op.ino))
                if r and r.is_dir:
                    self.fswatcher.watch_tree(abs_path)
            elif op.kind == "move":
                logger.info("Scan found synced item %s moved to %s (by %s)", op.node_id, abs_path, op.via)
                self.deletion_tracker.untrack(op.node_id)
                self.release_hold_by_move(op.node_id)
                if r and r.is_dir:
                    self.fswatcher.watch_tree(abs_path)
                # A row from outside this pass's subtree (held here, or found
                # by its inode): the place it leaves is not in this pass, so
                # whatever new entry sits there is added by the move itself
                # (fuzz seed 201: the new file there had no event left to
                # come). A row inside the subtree has its old place in the
                # plan already.
                self.record_local_move(op.node_id, op.parent_id, abs_path.name, abs_path,
                                       readd_old=bool(r is not None and not r.in_scope))
            elif op.kind == "unlink":
                # Another row is recorded at the same place and the entry
                # there is that one: this row has no local copy. Its cloud
                # item is kept and brought down again under a free name.
                logger.info("Scan: synced item %s is recorded at %s, which is another item's; bringing it "
                            "down again (its cloud copy is kept)", op.node_id, abs_path)
                self.detach_local_copy(op.node_id)
            elif op.kind == "gone":
                is_dir = bool(r and r.is_dir)
                if self.ignore_matcher.is_ignored(abs_path, is_dir=is_dir, full_path=abs_path):
                    # As for a watcher event (local_events.py): an ignored or
                    # excluded item that is gone stops being synced, and its
                    # cloud copy is kept. Never a cloud delete.
                    logger.info("Scan: synced item %s is missing from %s, an ignored or excluded name; "
                                "not removing it from the cloud", op.node_id, abs_path)
                    self.get_changer_work(op.node_id, is_dir=is_dir).new_op(LocalIgnore())
                else:
                    logger.info("Scan: synced item %s is missing from %s", op.node_id, abs_path)
                    self.get_changer_work(op.node_id, is_dir=is_dir).new_op(LocalDelete(missing_file=True))
            elif op.kind == "add":
                self.get_changer_work(op.parent_id, is_dir=True).new_op(
                    LocalAdd(name=abs_path.name, from_refresh=True))
            elif op.kind == "modify":
                self.get_changer_work(op.node_id).new_op(LocalModify())


def _emit_yield_delay() -> float:
    """YAGDS_TEST_SCAN_EMIT_DELAY (test mode only): seconds of each yield
    between two emitted batches of a scan pass, to widen races with changes
    made meanwhile. 0 otherwise."""
    if not is_test_mode():
        return 0.0
    try:
        return max(0.0, float(os.environ.get("YAGDS_TEST_SCAN_EMIT_DELAY", "0") or 0))
    except ValueError:
        return 0.0


_Listing = List[Tuple[str, Optional[str], int, float, Optional[str], Optional[str]]]


def _list_dir(path: str, delay: float = 0.0) -> Optional[_Listing]:
    """List (name, kind, size, mtime, inode, Google Doc ID) for each entry.

    A failed lstat gives a kind of None. Return None if listing fails.
    """
    if delay > 0:
        time.sleep(delay)  # YAGDS_TEST_SCAN_DIR_DELAY (test mode only): a slow disk
    try:
        with os.scandir(path) as it:
            ents = list(it)
    except OSError:
        return None
    out: _Listing = []
    for e in ents:
        try:
            st = e.stat(follow_symlinks=False)
        except OSError:
            out.append((e.name, None, 0, 0.0, None, None))
            continue
        m = st.st_mode
        kind = DIR if statmod.S_ISDIR(m) else REG if statmod.S_ISREG(m) else LINK if statmod.S_ISLNK(m) else OTHER
        doc = None
        if kind == REG and os.path.splitext(e.name)[1].lower() in LINK_FILE_EXTENSIONS:
            try:
                fid = read_link_file(Path(e.path)).get("file_id")
                doc = str(fid) if fid else None
            except Exception:
                doc = None
        out.append((e.name, kind, st.st_size, st.st_mtime, fs_ino(st), doc))
    return out


def _hash_entries(base: Path, entries: List[Entry]) -> Dict[str, str]:
    """In a worker thread: entry path -> MD5 of each regular file that is
    still the one listed (inode, size, mtime) and is read whole unchanged
    (fswatcher.hash_regular_file)."""
    out: Dict[str, str] = {}
    for e in entries:
        p = base / e.path
        try:
            st = os.lstat(p)
        except OSError:
            continue
        if fs_ino(st) != e.ino or st.st_size != e.size or st.st_mtime != e.mtime:
            continue
        status, digest = hash_regular_file(p, st)
        if status == "ok" and digest:
            out[e.path] = digest
    return out


class LocalScan(Work):
    """LocalRefresh of a folder: scan passes until no more were asked for
    while one ran."""

    async def execute(self) -> None:
        for _ in range(50):
            self.kwargs["again"] = False
            await self.context.scan_pass(self.node_id)
            if not self.kwargs.get("again"):
                return
