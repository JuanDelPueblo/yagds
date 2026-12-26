"""Apply sync flags and track cloud moves across mapping boundaries.

Pending choices in the database prevent the local removal from triggering
a second deletion in Drive. Store the original flags so a move back into
a mapped folder can cancel a pending removal.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, Optional, Set

from ..core.models import (
    ChoiceChange,
    CloudAdd,
    CloudDelete,
    CloudRefresh,
    FSItemType,
    LocalAdd,
    LocalRefresh,
    SpecialRootID,
    SyncFlag,
)

from .base import HOLD_PREFIX, LMOVE_PREFIX, Work, logger
from .fsops import local_presence
from .oneway import is_c2l

if TYPE_CHECKING:
    from .changers import ChangeSyncedItem


SELSYNC = "SELSYNC"
SELSYNC_TOP = "SELSYNC_TOP"
SELSYNC_SOURCES = (SELSYNC, SELSYNC_TOP)
# A synced item moved in the cloud into an unsynced folder: its new parent,
# applied once its local copy is gone (move_out_of_synced_area).
CMOVE_PREFIX = "cmoveout:"
UNSYNCED = SyncFlag.UNSYNCED
def _wants_local_copy(flags: int) -> bool:
    """AddLocalItem's gate: a node is brought down only with DOWNLOAD, PEG or EXT."""
    return bool(int(flags) & (SyncFlag.DOWNLOAD | SyncFlag.PEG | SyncFlag.EXT))


class ApplyChildChoicesTask(Work):
    """ChoiceChange on a folder: apply the
    choices of its cloud children."""

    async def execute(self) -> None:
        ctx = self.context
        db = ctx.db
        fid = self.node_id
        fs = db.get_fs_item(fid)
        if fs is None or fs.fs_type != FSItemType.DIR.value:
            return
        ctx.choice_dirty.discard(fid)
        parent_path = ctx.get_fs_path(fid)
        worker = ctx.get_changer_work(fid, is_dir=True)
        for i, (cid, cl) in enumerate(list(db.get_cl_children(fid).items())):
            if i % 200 == 199:
                await asyncio.sleep(0)
            node = db.get_node(cid)
            if node is None:
                continue
            choice = db.get_sync_choice(cid)
            eff = choice.chosen_sync_flags if choice is not None else node.sync_flags
            cfs = db.get_fs_item(cid)
            if eff & SyncFlag.EXT or node.sync_flags & SyncFlag.EXT:
                # Custom locations are independent of their cloud parent
                # (a pending unsync of one is DB only: ext_tops.py).
                continue
            if int(eff) == 0:
                if choice is None:
                    continue
                if cfs is not None:
                    ctx.get_changer_work(cid, is_dir=cfs.fs_type == FSItemType.DIR.value).new_op(
                        CloudDelete(source=SELSYNC))
                else:
                    # Not on disk: stop a download of it, then nothing is left to remove.
                    ctx.cancel_downloads_under(cid)
                    ctx.unsync_subtree_rows(cid)
                continue
            if cfs is None:
                if _wants_local_copy(eff) and parent_path and not db.get_conflict(cid):
                    worker.new_op(CloudAdd(name=ctx.local_name_for(cl, Path(parent_path)), cl_node_id=cid))
                elif choice is not None and not _wants_local_copy(eff):
                    db.commit_choice(cid, eff)  # upload-only: committed, nothing to bring down
                continue
            if choice is not None:
                db.commit_choice(cid, eff)  # on disk already: only the flags change
            if cfs.fs_type == FSItemType.DIR.value and cid in ctx.choice_dirty:
                ctx.get_changer_work(cid, is_dir=True).new_op(ChoiceChange())


def selsync_cloud_delete(worker: "ChangeSyncedItem", op: CloudDelete) -> Optional[Any]:
    """Detach a mapping in the database or schedule removal after a cloud move."""
    ctx = worker.context
    nid = worker.synced_id
    running = worker._subs.get(CloudDelete)
    if op.source in SELSYNC_SOURCES:
        if running is not None:
            return running
        if isinstance(ctx.db.get_sync_pref(f"{CMOVE_PREFIX}{nid}"), dict):
            # A cloud move out of a synced folder: trash unchanged local copy
            # (or raise LOCAL_EDIT_CLOUD_DELETE if edited), keeping the cloud row.
            from .cloud_to_local import RemoveLocalItem
            ctx.removing_nodes.add(nid)
            for sub in worker._subs.get_all():
                sub.cancel()
            work = RemoveLocalItem(name="RemoveLocalItem", node_id=nid, context=ctx, move_out=True)
            watch_cloud_delete(ctx, nid, work)
            return worker.new_sub_work(CloudDelete, work)
        # Detaching a mapped folder or unsyncing by choice: DB-only, leave local files alone.
        ctx.unsync_subtree_rows(nid)
        return False
    ctx.removing_nodes.add(nid)
    return None


def watch_cloud_delete(ctx: Any, nid: int, work: Optional[Any]) -> None:
    """Drop the being-removed mark of `nid` once its local rows are gone."""
    if work is None:
        return

    def done() -> None:
        if ctx.db.get_node(nid) is None or ctx.db.get_fs_item(nid) is None:
            ctx.removing_nodes.discard(nid)

    work.add_done_callback(done)


class ChoicesMixin:
    """Account context methods for selective sync."""

    @property
    def choice_dirty(self) -> Set[int]:
        """Folders whose children have choices to apply (ChoiceChange descends through these)."""
        try:
            return self._choice_dirty
        except AttributeError:
            self._choice_dirty: Set[int] = set()
            return self._choice_dirty

    @property
    def removing_nodes(self) -> Set[int]:
        """Nodes whose local copy yagds is removing because of a cloud delete."""
        try:
            return self._removing_nodes
        except AttributeError:
            self._removing_nodes: Set[int] = set()
            return self._removing_nodes

    def effective_flags(self, node_id: int) -> SyncFlag:
        return self.db.effective_flags(node_id)

    def unsync_protected(self, node_id: int) -> bool:
        """The echo guard: a local delete of this node
        must not reach the cloud. True when the node or a folder above it is
        unsynced or being unsynced (effective flags UNSYNCED), or is being
        removed locally by yagds because of a cloud delete."""
        cur: Optional[int] = node_id
        for _ in range(10000):
            if cur is None:
                return False
            if cur in self.removing_nodes:
                return True
            node = self.db.get_node(cur)
            if node is None:
                return False
            if cur > 0 and int(self.db.effective_flags(cur)) == 0:
                return True  # (a special root's own flags are the tops code's business)
            if self.is_ext_top(cur):
                return False
            cur = node.parent_id
        return False

    def _unsynced_dest(self, parent_id: Optional[int]) -> bool:
        """True when `parent_id` (or a folder above it) is unsynced or being
        unsynced: an item moved into it in the cloud leaves the synced area."""
        cur = parent_id
        for _ in range(10000):
            if cur is None or cur <= 0:
                return False
            node = self.db.get_node(cur)
            if node is None:
                return False
            if int(self.db.effective_flags(cur)) == 0:
                return True
            if self.is_ext_top(cur):
                return False
            cur = node.parent_id
        return False

    def move_out_of_synced_area(self, node_id: int, new_parent_id: Optional[int]) -> bool:
        """Stage a move out of sync and protect local edits during removal."""
        db = self.db
        if new_parent_id is None or db.get_fs_item(node_id) is None:
            return False
        dest = self.get_fs_path(new_parent_id)
        if dest is not None and Path(dest).is_dir():
            return False
        if not self._unsynced_dest(new_parent_id):
            return False
        pending: Dict[int, SyncFlag] = {}
        commits: Dict[int, SyncFlag] = {}
        prior: Dict[str, int] = {}
        stack = [node_id]
        while stack:
            nid = stack.pop()
            if nid != node_id and (db.get_cl_item(nid) is None or db.effective_flags(nid) & SyncFlag.EXT):
                continue
            prior[str(nid)] = int(db.effective_flags(nid))
            if db.get_fs_item(nid) is not None:
                pending[nid] = UNSYNCED
            else:
                commits[nid] = UNSYNCED
            stack.extend(c.node_id for c in db.get_node_children(nid))
        # Durable: applied by unsync_subtree_rows when the local rows go,
        # however late (a kept edit decided on later, a failed move, a restart).
        # The flags it had are kept, for a move back before it is done.
        db.set_sync_pref(f"{CMOVE_PREFIX}{node_id}", {"parent": new_parent_id, "flags": prior})
        db.stage_sync_choices(pending, commits)
        logger.info("Node %s was moved in the cloud into an unsynced folder: unsyncing its local copy", node_id)
        self.cancel_downloads_under(node_id)
        fs = db.get_fs_item(node_id)
        is_dir = fs is not None and fs.fs_type == FSItemType.DIR.value
        self.get_changer_work(node_id, is_dir=is_dir).new_op(CloudDelete(source=SELSYNC))
        return True

    def cloud_moved_again(self, node_id: int, new_parent_id: Optional[int]) -> bool:
        """Continue an outbound move or restore the flags if the item returns."""
        db = self.db
        info = db.get_sync_pref(f"{CMOVE_PREFIX}{node_id}")
        if not isinstance(info, dict) or new_parent_id is None:
            return False
        if new_parent_id == info.get("parent"):
            return True
        dest = self.get_fs_path(new_parent_id)
        if (dest is None or not Path(dest).is_dir()) and self._unsynced_dest(new_parent_id):
            info["parent"] = new_parent_id
            db.set_sync_pref(f"{CMOVE_PREFIX}{node_id}", info)
            return True
        prior = info.get("flags") if isinstance(info.get("flags"), dict) else {}
        commits: Dict[int, SyncFlag] = {}
        for key, flags in prior.items():
            try:
                nid = int(key)
            except ValueError:
                continue
            if db.get_node(nid) is not None and int(flags) != 0:
                commits[nid] = SyncFlag(int(flags))
        if node_id not in commits:
            commits[node_id] = db.new_child_flags(new_parent_id) or SyncFlag.SYNCED
        if not prior:
            # Recorded by an older yagds (no flags kept): what is below it
            # gets the item's flags back, as a choice written through.
            stack = [c.node_id for c in db.get_node_children(node_id)]
            while stack:
                nid = stack.pop()
                if db.get_cl_item(nid) is None or db.effective_flags(nid) & SyncFlag.EXT:
                    continue
                if int(db.effective_flags(nid)) == 0:
                    commits[nid] = commits[node_id]
                stack.extend(c.node_id for c in db.get_node_children(nid))
        db.delete_sync_pref(f"{CMOVE_PREFIX}{node_id}")
        db.stage_sync_choices({}, commits)
        logger.info("Node %s was moved in the cloud out of the unsynced folder again before its local copy was "
                    "removed: it stays synced", node_id)
        node = db.get_node(node_id)
        fs = db.get_fs_item(node_id)
        if fs is not None and fs.fs_type == FSItemType.DIR.value:
            w = self.get_changer_work(node_id, is_dir=True)
            w.new_op(LocalRefresh())
            w.new_op(CloudRefresh(recursive=True))
        elif fs is None and node is not None and node.parent_id is not None:
            self.get_changer_work(node.parent_id, is_dir=True).new_op(CloudRefresh())
        return False

    def inherit_on_cloud_move(self, node_id: int, new_parent_id: Optional[int]) -> None:
        """An unsynced item (not on disk) moved in the cloud into a folder
        that is on disk: it gets the flags a new child of that folder gets
        (a cloud move is handled as a removal
        and an addition, so the moved node's choice comes from its new
        parent), written through to what is below it, and is then brought
        down by the caller. A pending choice is left alone."""
        db = self.db
        if new_parent_id is None or db.get_fs_item(new_parent_id) is None or db.get_fs_item(node_id) is not None:
            return
        if db.get_sync_choice(node_id) is not None or int(db.effective_flags(node_id)) != 0:
            return
        flags = db.new_child_flags(new_parent_id)
        if int(flags) == 0:
            return
        commits: Dict[int, SyncFlag] = {}
        stack = [node_id]
        while stack:
            nid = stack.pop()
            if nid != node_id and (db.get_cl_item(nid) is None or db.effective_flags(nid) & SyncFlag.EXT
                                   or db.get_sync_choice(nid) is not None or db.get_fs_item(nid) is not None):
                continue
            commits[nid] = flags
            stack.extend(c.node_id for c in db.get_node_children(nid))
        db.stage_sync_choices({}, commits)
        logger.info("Node %s was moved in the cloud into a synced folder: synced as %d", node_id, int(flags))

    def unsync_subtree_rows(self, node_id: int) -> None:
        """Unsync a subtree in the DB: local rows and pending choices go,
        committed flags become UNSYNCED, cloud rows stay."""
        stack = [node_id]
        while stack:
            nid = stack.pop()
            self.db.unsync_node(nid)
            self.db.delete_sync_pref(f"{LMOVE_PREFIX}{nid}")
            self.db.delete_sync_pref(f"{HOLD_PREFIX}{nid}")
            moved = self.db.get_sync_pref(f"{CMOVE_PREFIX}{nid}")
            if isinstance(moved, dict) and self.db.get_node(moved.get("parent")) is not None:
                # Moved in the cloud into an unsynced folder: now that the
                # local copy is gone, the node follows the cloud.
                latest = self.latest_cloud_item(nid)
                cl = {"cl_name": latest.cl_name, "cl_mtime": latest.cl_mtime} if latest is not None else None
                self.db.update_synced_item(node_id=nid, node={"parent_id": moved["parent"]}, cl=cl)
            self.db.delete_sync_pref(f"{CMOVE_PREFIX}{nid}")
            stack.extend(n.node_id for n in self.db.get_node_children(nid))

    def kept_by_unsync(self, node_id: int) -> bool:
        """A file an unsync kept on disk (modified: a LOCAL_EDIT_UNSYNC
        conflict, or not removed yet): tracked with a pending UNSYNCED."""
        fs = self.db.get_fs_item(node_id)
        if fs is None or fs.fs_type != FSItemType.REG.value:
            return False
        ch = self.db.get_sync_choice(node_id)
        return ch is not None and int(ch.chosen_sync_flags) == 0

    def kept_file_moved(self, node_id: int, new_parent_id: int, new_name: str) -> None:
        """The user renamed or moved a file an unsync kept: it is no longer
        that item's local copy. Its rows are unsynced (DB only, its
        LOCAL_EDIT_UNSYNC conflict goes) and nothing in the cloud changes;
        the file at its new place is an untracked item there, as when it is
        moved while yagds is stopped: a new item of a synced folder, or
        listed by the cannot-remove notice of a folder being unsynced."""
        logger.info("Node %s, kept by an unsync, was renamed or moved locally to %s; it is no longer synced",
                    node_id, new_name)
        self.unsync_subtree_rows(node_id)
        self.get_changer_work(new_parent_id, is_dir=True).new_op(LocalAdd(name=new_name))
        if int(self.db.effective_flags(new_parent_id)) == 0 or self.unsync_protected(new_parent_id):
            self.apply_pending_choices()

    def unsynced_local_gone(self, node_id: int) -> None:
        """A local delete the echo guard dropped: when it is a file an unsync
        kept and its local copy is gone now, the unsync of it is finished
        (DB only), and its LOCAL_EDIT_UNSYNC conflict goes with it."""
        if not self.kept_by_unsync(node_id):
            return
        path = self.get_fs_path(node_id)
        if path and local_presence(path) == "absent":
            self.unsync_subtree_rows(node_id)

    def _in_my_drive(self, node_id: int) -> bool:
        cur: Optional[int] = node_id
        for _ in range(10000):
            node = self.db.get_node(cur) if cur is not None else None
            if node is None:
                return False
            if node.parent_id is None:
                return cur == SpecialRootID.MAIN.value
            cur = node.parent_id
        return False

    # -- UnsyncItem (DB only) ----------------------------------------------------------------

    def missing_file_unsyncs(self, node_id: int) -> bool:
        """Missing-file behavior is hardcoded to DELETE (trash in Drive)."""
        return False

    def unsync_item(self, node_id: int, reason: str = "") -> None:
        """UnsyncItem: peg the folders
        above the item (OR PEG into their committed flags, up to the first
        that has it; special roots are left alone), then forget the local
        rows of the item and everything below it and commit them UNSYNCED.
        Folders are pegged only in My Drive (the selective-sync area);
        elsewhere (Shared drives, Shared with me) only the rows go.
        Touches neither the disk nor the cloud; the cloud rows stay, so the
        item can be chosen again."""
        db = self.db
        node = db.get_node(node_id)
        if node is None:
            return
        cur = node.parent_id if self._in_my_drive(node_id) else None
        for _ in range(10000):
            if cur is None or cur < 0:
                break
            anc = db.get_node(cur)
            if anc is None or anc.parent_id is None or anc.sync_flags & SyncFlag.EXT:
                break  # (a custom location is a top: nothing above it is pegged)
            flags = SyncFlag(int(anc.sync_flags))
            if flags & SyncFlag.PEG or is_c2l(flags):
                break  # (a download-only folder stays download-only: PEG would let it upload)
            db.commit_choice(cur, flags | SyncFlag.PEG)
            cur = anc.parent_id
        self.cancel_downloads_under(node_id)
        self.unsync_subtree_rows(node_id)
        logger.info("Unsynced node %s in the DB only%s; nothing was changed on disk or in the cloud", node_id,
                    f" ({reason})" if reason else "")

    # -- choosing -------------------------------------------------------------------------

    def set_sync_choice(self, node_id: int, flags: int) -> Dict[str, Any]:
        """Sync (SYNCED), sync download-only (DOWNLOAD: oneway.py) or
        unsync (UNSYNCED) a My Drive item, its subtree with it, and re-peg
        its ancestors; then apply it. Upload-only (UPLOAD) is refused: an
        unsync is never made from a request for something else."""
        db = self.db
        node = db.get_node(node_id)
        if node is None or db.get_cl_item(node_id) is None:
            raise KeyError(f"Node {node_id} not found")
        if node.parent_id is None or node_id < 0:
            raise ValueError("A base folder cannot be synced or unsynced this way")
        if self.is_ext_top(node_id):
            # A custom location (ext_tops.py): unsyncing it keeps the local
            # folder and its content (DB only); it is synced already.
            if int(flags) != 0:
                raise ValueError("This folder is synced to a custom location already")
            self.unsync_ext_top(node_id, "unsynced by the user")
            return {"node_id": node_id, "sync_flags": 0, "pending": 0, "committed": 1}
        if not self._in_my_drive(node_id):
            raise ValueError("Only items in My Drive can be synced or unsynced")
        flags = SyncFlag(int(flags))
        if flags not in (SyncFlag.SYNCED, SyncFlag.UNSYNCED, SyncFlag.DOWNLOAD):
            raise ValueError("Only SYNCED (3), DOWNLOAD (2, download-only) or UNSYNCED (0) can be chosen")
        staged: Dict[int, SyncFlag] = {node_id: flags}
        stack = [node_id]
        while stack:
            for child in db.get_node_children(stack.pop()):
                cid = child.node_id
                if db.get_cl_item(cid) is None or db.effective_flags(cid) & SyncFlag.EXT:
                    continue
                staged[cid] = flags
                stack.append(cid)
        cur: Optional[int] = node.parent_id
        while cur is not None:
            anc = db.get_node(cur)
            if anc is None or anc.sync_flags & SyncFlag.EXT:
                break  # a custom location keeps its own flags (the climb stops there)
            if anc.parent_id is None:
                root = SyncFlag.PEGGED
                if db.get_download_new_root_children():
                    root |= SyncFlag.DOWNLOAD
                staged[cur] = root
                break
            kids = [c.node_id for c in db.get_node_children(cur)
                    if db.get_cl_item(c.node_id) is not None and not db.effective_flags(c.node_id) & SyncFlag.EXT]
            fl = [int(staged.get(k, db.effective_flags(k))) for k in kids]
            if all(f == 0 for f in fl):
                new = SyncFlag.UNSYNCED
            elif is_c2l(db.effective_flags(cur)) or (is_c2l(anc.sync_flags) and any(f != 0 for f in fl)):
                # A download-only folder stays so (never PEGGED: it would upload).
                new = db.effective_flags(cur) if is_c2l(db.effective_flags(cur)) else SyncFlag(anc.sync_flags)
            elif all(f != 0 and not f & SyncFlag.PEG for f in fl):
                new = SyncFlag.SYNCED
            else:
                new = SyncFlag.PEGGED
            staged[cur] = new
            cur = anc.parent_id

        was_unsyncing = {nid for nid in staged if db.get_fs_item(nid) is not None
                         and int(db.effective_flags(nid)) == 0}
        pending: Dict[int, SyncFlag] = {}
        commits: Dict[int, SyncFlag] = {}
        for nid, f in staged.items():
            n = db.get_node(nid)
            if n is None:
                continue
            has_pending = db.get_sync_choice(nid) is not None
            if int(f) == 0 and db.get_fs_item(nid) is not None:
                pending[nid] = f
            elif has_pending or n.sync_flags != f:
                commits[nid] = f
        db.stage_sync_choices(pending, commits)
        logger.info("Selective sync: node %s set to %d (%d pending, %d committed)", node_id, int(flags),
                    len(pending), len(commits))
        if flags == SyncFlag.DOWNLOAD:
            self.stop_uploads_under(node_id)  # oneway.py: nothing queued goes up any more

        for nid, f in staged.items():
            if int(f) == 0:
                self.cancel_downloads_under(nid)
                continue
            fs = db.get_fs_item(nid)
            if nid in was_unsyncing and fs is not None and fs.fs_type == FSItemType.DIR.value:
                # Kept by an unsync that is now cancelled: what it held is synced again.
                w = self.get_changer_work(nid, is_dir=True)
                w.new_op(LocalRefresh())
                w.new_op(CloudRefresh())
        self.choice_dirty.update(staged)
        self.get_changer_work(SpecialRootID.MAIN.value, is_dir=True).new_op(ChoiceChange())
        ext = self.ext_top_of(node_id)
        if ext is not None:
            self.get_changer_work(ext, is_dir=True).new_op(ChoiceChange())  # applied from its own top down
        return {"node_id": node_id, "sync_flags": int(flags), "pending": len(pending), "committed": len(commits)}

    def apply_pending_choices(self) -> None:
        """Apply again every pending choice (an unsync that a restart, a
        pause or an error interrupted): ChoiceChange from My Drive down
        through the folders above them."""
        rows = self.db.list_sync_choices()
        if not rows:
            return
        for ch in rows:
            cur: Optional[int] = ch.node_id
            for _ in range(10000):
                if cur is None:
                    break
                self.choice_dirty.add(cur)
                n = self.db.get_node(cur)
                cur = n.parent_id if n is not None else None
        self.get_changer_work(SpecialRootID.MAIN.value, is_dir=True).new_op(ChoiceChange())
        for ext in self.ext_tops():
            if ext in self.choice_dirty:
                self.get_changer_work(ext, is_dir=True).new_op(ChoiceChange())

    def relink_unsynced(self, node_id: int, fs_type: FSItemType) -> None:
        """A local row was just recorded for a cloud item that is unsynced
        (an untracked local item matched it by name): the item is synced
        again, a file SYNCED and a folder PEGGED, so no
        node is ever on disk with UNSYNCED flags."""
        if int(self.db.effective_flags(node_id)) != 0 or self.db.get_cl_item(node_id) is None:
            return
        if self.db.get_sync_choice(node_id) is not None:
            return  # being unsynced: left to the unsync
        node = self.db.get_node(node_id)
        inherited = (self.db.new_child_flags(node.parent_id)
                     if node is not None and node.parent_id is not None else SyncFlag.UNSYNCED)
        if int(inherited) != 0 and not (inherited & SyncFlag.PEG):
            flags = inherited
        else:
            flags = SyncFlag.PEGGED if fs_type == FSItemType.DIR else SyncFlag.SYNCED
        logger.info("Node %s matched a local item; synced again as %d", node_id, int(flags))
        self.db.commit_choice(node_id, flags)


__all__ = [
    "ApplyChildChoicesTask",
    "ChoicesMixin",
    "SELSYNC",
    "SELSYNC_SOURCES",
    "SELSYNC_TOP",
    "selsync_cloud_delete",
    "watch_cloud_delete",
]
