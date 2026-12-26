"""Download-only (cloud-to-local one-way) items: SyncFlag DOWNLOAD without
UPLOAD and without PEG.

The cloud is the source: cloud adds, edits, renames, moves and deletes are
applied locally as for a two-way item. Nothing local ever reaches the
cloud; the gates below run before a cloud-changing work is started (in the
changers and in record_local_move) and again when such a work runs:

- a new local item in a download-only folder is not uploaded;
- a local edit of a download-only file is not uploaded (ModifyCloudReg);
- a local rename or move of a download-only item, or a move of any item
  into a download-only folder, changes nothing in the cloud (MoveCloudItem
  renames in the cloud only with UPLOAD);
- a local delete of a download-only item deletes nothing in the cloud.

For safety, a local change is kept and reported, never reverted silently:

- every kept local change gets a DOWNLOAD_ONLY_LOCAL_CHANGE notice (once
  per item and change);
- a locally deleted download-only item is unsynced (DB only; the cloud
  copy stays and is not downloaded again until chosen). Downloading it
  again would silently revert the delete;
- a renamed or moved download-only item is unsynced the same way and its
  local copy at the new place is an item of its new folder (kept and
  reported in a download-only folder, uploaded as a new item in a two-way
  one).
"""

from __future__ import annotations

import asyncio
import os
import stat as statmod
from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional

from ..core.config import get_timings
from ..core.models import FSItemType, LocalAdd, LocalModify, LocalRefresh, SyncFlag
from ..drive.poller import resolve_parent_node

from .base import HOLD_PREFIX, LMOVE_PREFIX, Work, _cl_row, logger
from .fsops import fs_differs, local_presence

if TYPE_CHECKING:
    from .changers import ChangeSyncedItem

ONEWAY_NOTICE = "DOWNLOAD_ONLY_LOCAL_CHANGE"
UPLOAD_ONLY_NOTICE = "UPLOAD_ONLY_CLOUD_CHANGE"
# The local change last reported for an item: reported again only when it changes.
SEEN_PREFIX = "c2lseen:"
# The cloud change last reported for an upload-only item.
L2C_SEEN_PREFIX = "l2cseen:"


def is_c2l(flags: int) -> bool:
    """Non-zero, no PEG, no UPLOAD. yagds
    also asks for DOWNLOAD, so a node with only EXT or BACKUP bits is never
    taken for a download-only one."""
    f = int(flags)
    return bool(f & SyncFlag.DOWNLOAD) and not f & SyncFlag.PEG and not f & SyncFlag.UPLOAD


def is_l2c(flags: int) -> bool:
    """Non-zero, UPLOAD without PEG and without DOWNLOAD (upload-only)."""
    f = int(flags)
    return bool(f & SyncFlag.UPLOAD) and not f & SyncFlag.PEG and not f & SyncFlag.DOWNLOAD


class OneWayLocalDelete(Work):
    """A local delete of a download-only item: after the same wait as a
    delete (a file saved by delete-and-write, or moved, is not a delete),
    the item is unsynced in the DB only and reported. No cloud call."""

    async def execute(self) -> None:
        ctx = self.context
        nid = self.node_id
        t = get_timings()
        await asyncio.sleep(t.delete_delay_missing if self.kwargs.get("missing_file") else 0)
        if ctx.db.get_node(nid) is None or ctx.db.get_fs_item(nid) is None:
            return
        if not ctx.c2l(nid) or ctx.unsync_protected(nid):
            return
        path = ctx.get_fs_path(nid)
        if not path:
            return
        presence = local_presence(path)
        if presence == "unknown":
            return
        if presence == "present":
            fs = ctx.db.get_fs_item(nid)
            if fs is not None and fs.fs_type == FSItemType.DIR.value and Path(path).is_dir():
                ctx.get_changer_work(nid, is_dir=True).new_op(LocalRefresh())
                return
            if fs is not None and fs.fs_type != FSItemType.DIR.value and not Path(path).is_dir():
                ctx.get_changer_work(nid).new_op(LocalModify())
                return
        if local_presence(str(Path(path).parent)) != "present":
            return  # its folder went too: that folder's own delete decides
        ctx.oneway_unsync(nid)
        ctx.oneway_notice(nid, path, f"{Path(path).name} was deleted locally. It is download-only, so its cloud "
                                     f"copy was not deleted; it is now unsynced (choose it again to download it).")


class OneWayMixin:
    """Account context methods for download-only items."""

    def c2l(self, node_id: Optional[int]) -> bool:
        if node_id is None or node_id < 0:
            return False
        return is_c2l(self.db.effective_flags(node_id))

    def l2c(self, node_id: Optional[int]) -> bool:
        if node_id is None or node_id < 0:
            return False
        return is_l2c(self.db.effective_flags(node_id))

    def oneway_notice(self, node_id: int, path: Any, message: str) -> None:
        logger.info("Download-only: %s", message)
        self.add_notice_once(ONEWAY_NOTICE, message, path, node_id)

    def l2c_notice(self, node_id: int, path: Any, message: str) -> None:
        logger.info("Upload-only: %s", message)
        self.add_notice_once(UPLOAD_ONLY_NOTICE, message, path, node_id)

    def l2c_notice_once(self, key: str, seen: Any, node_id: int, path: Any, message: str) -> None:
        pref_key = f"{L2C_SEEN_PREFIX}{key}"
        if self.db.get_sync_pref(pref_key) != seen:
            self.db.set_sync_pref(pref_key, seen)
            self.l2c_notice(node_id, path, message)

    def oneway_blocks_local_write(self, node_id: Optional[int], parent_id: Optional[int] = None) -> bool:
        """True when an automatic cloud-to-local add must not write to disk
        because the item or its folder is upload-only."""
        if self.l2c(node_id) or self.l2c(parent_id):
            logger.info("Not writing locally for node %s: it is upload-only", node_id or parent_id)
            return True
        return False

    def l2c_notice_cloud_add(self, node_id: int) -> None:
        """Report a cloud-only item seen inside an upload-only folder once."""
        node = self.db.get_node(node_id)
        cl = self.db.get_cl_item(node_id)
        if node is None or cl is None or node.parent_id is None:
            return
        parent_path = self.get_fs_path(node.parent_id)
        path = Path(parent_path) / cl.cl_name if parent_path else cl.cl_name
        seen = [node.parent_id, cl.cl_name]
        self.l2c_notice_once(
            f"add:{cl.cl_id}", seen, node_id, path,
            f"{cl.cl_name} was added in Google Drive inside an upload-only folder; it was not downloaded.",
        )

    def _cancel_works_under(self, node_id: int) -> None:
        stack = [node_id]
        while stack:
            nid = stack.pop()
            w = self.changer_works.get(nid)
            if w is not None:
                for sub in w._subs.get_all():
                    sub.cancel()
            stack.extend(c.node_id for c in self.db.get_node_children(nid))

    def _l2c_reupload_local(self, old_parent_id: Optional[int], fs_name: str, old_path: Optional[str]) -> None:
        if (old_parent_id is not None and self.db.get_fs_item(old_parent_id) is not None
                and old_path and os.path.lexists(old_path)):
            self.get_changer_work(old_parent_id, is_dir=True).new_op(LocalAdd(name=fs_name))

    def l2c_cloud_remove(self, node_id: int) -> None:
        """Handle a cloud delete or move-out inside an upload-only folder:
        never touch local disk; detach the old cloud row and re-upload local."""
        node = self.db.get_node(node_id)
        cl = self.db.get_cl_item(node_id)
        if node is None or cl is None or self.is_ext_top(node_id):
            return
        fs = self.db.get_fs_item(node_id)
        if fs is None:
            self.cancel_downloads_under(node_id)
            self.db.delete_subtree(node_id)
            return
        old_parent_id = node.parent_id
        fs_name = fs.fs_name
        old_path = self.get_fs_path(node_id)
        cl_id = cl.cl_id
        res = self.db.get_cl_resource(cl_id)
        self.cancel_downloads_under(node_id)
        self._cancel_works_under(node_id)
        self.db.delete_conflict(node_id)
        if res is not None and not res.props.get("trashed"):
            new_parent = resolve_parent_node(self.db, self.db.get_cl_parents(cl_id))
            self.l2c_notice_once(
                f"moveout:{cl_id}", [cl_id, new_parent], old_parent_id or node_id, old_path or fs_name,
                f"{fs_name} was moved in Google Drive out of an upload-only folder. "
                f"Your local copy was kept and will be uploaded again.",
            )
            latest = self.latest_cloud_item(node_id)
            self.unsync_subtree_rows(node_id)
            if new_parent is not None:
                cl_upd = {"cl_name": latest.cl_name, "cl_mtime": latest.cl_mtime} if latest is not None else None
                self.db.update_synced_item(node_id=node_id, node={"parent_id": new_parent}, cl=cl_upd)
            else:
                self.db.delete_subtree(node_id)
        else:
            self.l2c_notice_once(
                f"del:{cl_id}", [cl_id], old_parent_id or node_id, old_path or fs_name,
                f"{fs_name} was deleted in Google Drive inside an upload-only folder. "
                f"Your local copy was kept and will be uploaded again.",
            )
            self.drop_move_markers(node_id)
            self.forget_kept(node_id)
            self.db.delete_cl_refresh(cl_id)
            self.db.delete_subtree(node_id)
        self._l2c_reupload_local(old_parent_id, fs_name, old_path)

    def l2c_cloud_rename(self, node_id: int) -> None:
        """Handle a cloud rename inside an upload-only folder: never rename
        locally; detach the renamed Drive item as UNSYNCED and re-upload local."""
        node = self.db.get_node(node_id)
        fs = self.db.get_fs_item(node_id)
        cl = self.db.get_cl_item(node_id)
        if node is None or fs is None or cl is None or self.is_ext_top(node_id):
            return
        latest = self.latest_cloud_item(node_id)
        if latest is None or latest.cl_name == cl.cl_name:
            return
        old_parent_id = node.parent_id
        fs_name = fs.fs_name
        old_path = self.get_fs_path(node_id)
        cl_id = cl.cl_id
        self.l2c_notice_once(
            f"rename:{cl_id}", [cl_id, latest.cl_name], old_parent_id or node_id, old_path or fs_name,
            f"{fs_name} was renamed to {latest.cl_name} in Google Drive inside an upload-only folder. "
            f"Your local copy was kept as {fs_name} and will be uploaded again.",
        )
        self.cancel_downloads_under(node_id)
        self._cancel_works_under(node_id)
        self.db.delete_conflict(node_id)
        self.unsync_subtree_rows(node_id)
        self.db.update_synced_item(node_id=node_id, cl=_cl_row(latest))
        self._l2c_reupload_local(old_parent_id, fs_name, old_path)

    def l2c_cloud_move(self, node_id: int, new_parent_id: Optional[int]) -> None:
        """Handle a cloud move within or out of an upload-only folder: never
        move locally; detach the moved Drive item as UNSYNCED and re-upload local."""
        node = self.db.get_node(node_id)
        fs = self.db.get_fs_item(node_id)
        cl = self.db.get_cl_item(node_id)
        if node is None or fs is None or cl is None or self.is_ext_top(node_id):
            return
        if new_parent_id is None or new_parent_id == node.parent_id:
            return
        latest = self.latest_cloud_item(node_id)
        old_parent_id = node.parent_id
        fs_name = fs.fs_name
        old_path = self.get_fs_path(node_id)
        cl_id = cl.cl_id
        seen_name = latest.cl_name if latest is not None else cl.cl_name
        self.l2c_notice_once(
            f"move:{cl_id}", [cl_id, new_parent_id, seen_name], old_parent_id or node_id, old_path or fs_name,
            f"{fs_name} was moved in Google Drive inside an upload-only folder. "
            f"Your local copy was kept and will be uploaded again.",
        )
        self.cancel_downloads_under(node_id)
        self._cancel_works_under(node_id)
        self.db.delete_conflict(node_id)
        self.unsync_subtree_rows(node_id)
        cl_upd = _cl_row(latest) if latest is not None else None
        self.db.update_synced_item(node_id=node_id, node={"parent_id": new_parent_id}, cl=cl_upd)
        self._l2c_reupload_local(old_parent_id, fs_name, old_path)

    def oneway_unsync(self, node_id: int) -> None:
        """The item's local copy is no longer the cloud item's (deleted,
        renamed or moved): unsync it and what is below it, DB only."""
        self.db.delete_sync_pref(f"{LMOVE_PREFIX}{node_id}")
        self.db.delete_sync_pref(f"{HOLD_PREFIX}{node_id}")
        self.db.delete_sync_pref(f"{SEEN_PREFIX}{node_id}")
        self.forget_kept(node_id)  # kept.py: a kept copy is no longer the item's either
        self.cancel_downloads_under(node_id)
        self.unsync_subtree_rows(node_id)

    # -- gates (True: handled here, no cloud call) ------------------------------------------

    def oneway_gate_add(self, parent_id: int, name: str, decided: bool = False) -> bool:
        """A new local item in a download-only folder: kept, reported, not
        uploaded. One whose inode is a synced item's that left its place (a
        file brought back from a folder moved out of the synced folders) is
        first decided by a scan pass, as for any add (scan_identity.py
        `defer_to_scan`), unless a pass already decided it is new
        (`decided`): a move into a download-only folder unsyncs the item
        (oneway_gate_move), so its deleted folder keeps its Drive copy."""
        if not self.c2l(parent_id):
            return False
        if self.db.find_node_by_fs_name(parent_id, name) is not None:
            return False  # a tracked item (our own download, or an edit): decided by its own gates
        parent = self.get_fs_path(parent_id)
        if not parent:
            return True
        p = Path(parent) / name
        try:
            st = os.lstat(p)
        except OSError:
            return True  # gone (or cannot be looked at): nothing to report
        if not decided and self.defer_to_scan(p, st):
            return True
        # Once per item (a dismissed notice is not raised again by every
        # rescan); another item at that name later (the first one deleted
        # or replaced, even while yagds was stopped), or an edit of it, is
        # reported again. A folder is told by its inode only (its mtime
        # changes with every child).
        seen = ["dir", st.st_ino] if statmod.S_ISDIR(st.st_mode) else [st.st_mtime_ns, st.st_size]
        key = f"{SEEN_PREFIX}add:{parent_id}:{name}"
        if self.db.get_sync_pref(key) != seen:
            self.db.set_sync_pref(key, seen)
            self.oneway_notice(parent_id, p, f"{name} was added locally in a download-only folder; it was kept "
                                             f"and not uploaded.")
        return True

    def oneway_gate_modify(self, node_id: int) -> bool:
        """A local edit of a download-only file: kept, reported once per
        change, not uploaded."""
        if not self.c2l(node_id):
            return False
        if node_id in self.deletion_tracker.content_unverified:
            # ModifyCloudReg checks these bytes off the event loop before
            # deciding whether to report a local edit. Writes remain blocked.
            return False
        fs = self.db.get_fs_item(node_id)
        path = self.get_fs_path(node_id)
        if fs is None or not path:
            return True
        try:
            st = os.lstat(path)
        except OSError:
            return True
        if not fs_differs(st, fs, path):
            return True
        seen = [st.st_mtime_ns, st.st_size]
        if self.db.get_sync_pref(f"{SEEN_PREFIX}{node_id}") != seen:
            self.db.set_sync_pref(f"{SEEN_PREFIX}{node_id}", seen)
            self.oneway_notice(node_id, path, f"{Path(path).name} was changed locally. It is download-only, so "
                                              f"the change was kept and not uploaded.")
        return True

    def oneway_keep_local_edit(self, node_id: int, path: Any) -> bool:
        """KEEP_LOCAL (the policy, or the user's answer) for a download-only
        file edited both locally and in the cloud (ModifyLocalReg). For a
        two-way file the upload decides; a download-only one is never
        uploaded, so handing it to the upload (LocalModify, a no-op behind
        its gate) would only bring the download back, forever. Decided here:
        the local edit stays on disk, the cloud version is not downloaded
        over it, and it is reported. True when the file is download-only."""
        if not self.c2l(node_id):
            return False
        logger.info("Download-only node %s: changed locally and in the cloud, KEEP_LOCAL keeps the local edit "
                    "and uploads nothing", node_id)
        self.oneway_notice(node_id, path, f"{Path(path).name} was changed locally and in the cloud. It is "
                                          f"download-only, so the local change was kept and not uploaded, and "
                                          f"the cloud version was not downloaded over it.")
        return True

    def oneway_gate_move(self, node_id: int, new_parent_id: int, new_name: str, path: Path) -> bool:
        """A local rename or move of a download-only item, or of any item
        into a download-only folder (record_local_move): nothing changes in
        the cloud. The item is unsynced (DB only) and its local copy at the
        new place is an item of its new folder."""
        if not (self.c2l(node_id) or self.c2l(new_parent_id)):
            return False
        if self.db.get_cl_item(node_id) is None and self.is_cloud_delete_kept(node_id):
            return False  # kept after a cloud delete (kept.py): kept_item_moved decides
        self.oneway_unsync(node_id)
        self.oneway_notice(node_id, path, f"{path.name} was renamed or moved locally. It is download-only (or "
                                          f"was moved into a download-only folder), so nothing was changed in "
                                          f"the cloud; the cloud item is now unsynced.")
        self.get_changer_work(new_parent_id, is_dir=True).new_op(LocalAdd(name=new_name))
        return True

    def oneway_move_queued_before(self, node_id: int) -> bool:
        """MoveCloudItem about to run for an item made download-only (or
        whose new folder was) after the move was recorded: handled as the
        gate would have (unsynced, its local copy an item of its folder)."""
        node = self.db.get_node(node_id)
        fs = self.db.get_fs_item(node_id)
        if node is None or fs is None or node.parent_id is None:
            return False
        if not (self.c2l(node_id) or self.c2l(node.parent_id)):
            return False
        if not isinstance(self.db.get_sync_pref(f"{LMOVE_PREFIX}{node_id}"), dict):
            return False
        parent, name = node.parent_id, fs.fs_name
        path = self.get_fs_path(node_id)
        self.oneway_unsync(node_id)
        self.oneway_notice(node_id, path, f"{name} was renamed or moved locally. It is download-only, so nothing "
                                          f"was changed in the cloud; the cloud item is now unsynced.")
        self.get_changer_work(parent, is_dir=True).new_op(LocalAdd(name=name))
        return True

    def oneway_gate_delete(self, worker: "ChangeSyncedItem", op: Any) -> Optional[Any]:
        """A local delete of a download-only item: OneWayLocalDelete instead
        of a cloud delete. Returns the work, or None when not download-only."""
        if not self.c2l(worker.synced_id):
            return None
        if self.db.get_cl_item(worker.synced_id) is None:
            return None  # no cloud copy (kept after a cloud delete, kept.py): RemoveCloudItem only drops rows
        running = worker._subs.get(type(op))
        if running is not None:
            return running
        work = OneWayLocalDelete(name="OneWayLocalDelete", node_id=worker.synced_id, context=self,
                                 missing_file=getattr(op, "missing_file", False))
        return worker.new_sub_work(type(op), work)

    def c2l_below(self, node_id: int) -> set:
        """The topmost download-only items on disk below a folder that is
        not download-only itself."""
        out = set()
        stack = [node_id]
        while stack:
            nid = stack.pop()
            for cid, fs in self.db.get_fs_children(nid).items():
                if self.c2l(cid):
                    out.add(cid)
                elif fs.fs_type == FSItemType.DIR.value:
                    stack.append(cid)
        return out

    def oneway_blocks_cloud_write(self, node_id: Optional[int], parent_id: Optional[int] = None) -> bool:
        """The last check of a cloud-changing work, when it runs: True when
        the item or the folder it goes into is download-only (chosen after
        the work was queued); the work then does nothing."""
        if self.c2l(node_id) or self.c2l(parent_id):
            logger.info("Not changing the cloud for node %s: it is download-only", node_id or parent_id)
            return True
        return False

    def stop_uploads_under(self, node_id: int) -> None:
        """Choosing download-only: stop the uploads, cloud moves and cloud
        deletes queued or running for the item and what is below it. What
        they were for stays local (the gates report it)."""
        from ..core.models import LocalDelete, LocalMove
        from .local_to_cloud import AddCloudItem
        stack = [node_id]
        while stack:
            nid = stack.pop()
            w = self.changer_works.get(nid)
            if w is not None:
                for key in (LocalModify, LocalDelete, LocalMove):
                    sub = w._subs.get(key)
                    if sub is not None:
                        sub.cancel()
                for sub in w._subs.get_all():
                    if isinstance(sub, AddCloudItem):
                        sub.cancel()
            stack.extend(c.node_id for c in self.db.get_node_children(nid))


__all__ = [
    "L2C_SEEN_PREFIX",
    "ONEWAY_NOTICE",
    "OneWayLocalDelete",
    "OneWayMixin",
    "UPLOAD_ONLY_NOTICE",
    "is_c2l",
    "is_l2c",
]
