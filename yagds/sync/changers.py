"""Per-node changer workers: queue the operations on one synced item and
turn each into the work that carries it out.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional

from ..core.models import (
    ChoiceChange,
    CloudAdd,
    CloudDelete,
    CloudModify,
    CloudMove,
    CloudRefresh,
    CloudRename,
    LocalAdd,
    LocalDelete,
    LocalIgnore,
    LocalModify,
    LocalMove,
    LocalRefresh,
)

from .base import logger
from .choices import ApplyChildChoicesTask, selsync_cloud_delete, watch_cloud_delete
from .cloud_to_local import (
    AddLocalItem,
    IgnoreLocalItem,
    ModifyLocalReg,
    MoveLocalItem,
    RemoveLocalItem,
    RenameLocalItem,
)
from .local_to_cloud import AddCloudItem, ModifyCloudReg, MoveCloudItem, RemoveCloudItem
from .reconcile import ReconcileDir

if TYPE_CHECKING:
    from .base import Work
    from .context import AccountSyncContext


class SubWorkTracker:
    def __init__(self) -> None:
        self._subs: Dict[Any, Work] = {}

    def get(self, key: Any) -> Optional[Work]:
        """The work running under `key`. A work whose task has ended is not
        running, even before its done callbacks (which remove it) have run:
        an operation folded into it then, or chained after it, would be lost
        (the chain's callback runs at once and chains again, without end)."""
        w = self._subs.get(key)
        if w is not None and w._task is not None and w._task.done():
            return None
        return w

    def set(self, key: Any, work: Work) -> None:
        self._subs[key] = work

    def remove(self, key: Any, work: Optional[Work] = None) -> None:
        if work is None or self._subs.get(key) is work:
            self._subs.pop(key, None)

    def get_all(self) -> List[Work]:
        return list(self._subs.values())

    def __len__(self) -> int:
        return len(self._subs)

    def __contains__(self, key: Any) -> bool:
        return key in self._subs


class ChangeSyncedItem:
    """Base supervisor worker for a sync node."""

    def __init__(self, synced_id: int, context: "AccountSyncContext") -> None:
        self.synced_id = synced_id
        self.context = context
        self._subs = SubWorkTracker()
        self.method_map: Dict[type, Callable[[Any], Optional[Work]]] = {}

    def new_op(self, op: Any) -> Optional[Work]:
        if self.context.is_paused or self.context.suspended or self.context.guarded:
            # dropped; resuming re-derives it (root scan, held cloud changes).
            logger.debug("%s on node %s dropped: the account is paused, suspended or guarded",
                         type(op).__name__, self.synced_id)
            return None
        # Completion callbacks may still have a changer from before a mapping paused.
        if self.context.ext_halted and self.context.top_of(self.synced_id) in self.context.ext_halted:
            return None
        registered = self.context.changer_works.get(self.synced_id)
        if registered is not None and registered is not self:
            return registered.new_op(op)  # this one was released while a caller held it
        if registered is None:
            self.context.changer_works[self.synced_id] = self
        handler = self.method_map.get(type(op))
        if handler is None:
            logger.error("Operation not yet implemented: %s on %s", type(op).__name__, type(self).__name__)
            res = None
        else:
            # The operation a sub-work is started for: RETRY on its notice
            # posts it again (error_notices.py).
            prev_op = self.__dict__.get("_dispatching_op")
            self._dispatching_op = op
            try:
                res = handler(op)
            finally:
                self._dispatching_op = prev_op
        if not len(self._subs):
            self.context.release_changer_work(self)
        return res

    def get_sub_work_by(self, name: Any) -> Optional[Work]:
        return self._subs.get(name)

    def new_sub_work(self, key: Any, work: Work) -> Work:
        self._subs.set(key, work)
        work.origin = (self.synced_id, self.__dict__.get("_dispatching_op"))

        def done() -> None:
            self._subs.remove(key, work)
            if not len(self._subs):
                self.context.release_changer_work(self)

        work.add_done_callback(done)
        work.start(work.run())
        return work

    def _chain(self, key: Any, op: Any) -> Optional[Work]:
        curr = self._subs.get(key)
        if curr is not None:
            curr.add_done_callback(lambda: self.new_op(op))
            return curr
        return None

    def _running(self, *keys: Any) -> Optional[Work]:
        """The first of these sub-works that is running, if any."""
        for key in keys:
            w = self._subs.get(key)
            if w is not None:
                return w
        return None

    def _redo_after(self, work: Work, op: Any) -> Work:
        """Post `op` again once `work` has ended. One op of each type waits:
        a later one of the same type replaces it (it carries the newer
        request; the works re-read the DB and the cloud cache anyway)."""
        waiting: Dict[type, Any] = self.__dict__.setdefault("_waiting", {})
        key = type(op)
        queued = key in waiting
        waiting[key] = op
        if queued:
            return work

        def again() -> None:
            latest = waiting.pop(key, op)
            # The changer work registered now (this one may have been
            # released); none if the item is no longer on disk.
            self.context.get_changer_work(self.synced_id).new_op(latest)

        work.add_done_callback(again)
        return work


def _move_self(worker: "ChangeSyncedItem", op: LocalMove) -> Optional[Work]:
    """LocalMove on the moved node's own changer work (its new place is
    already in the DB): one MoveCloudItem at a time per node; a move seen
    while one runs is picked up by it or by one more run after it.
    A kept item (its cloud copy was deleted, the local one kept: kept.py)
    moved or renamed locally is a new item at its new place."""
    ctx = worker.context
    if ctx.db.get_cl_item(worker.synced_id) is None and ctx.is_cloud_delete_kept(worker.synced_id):
        ctx.kept_item_moved(worker.synced_id)
        return None
    node = ctx.db.get_node(worker.synced_id)
    if node is not None and ctx.kept_area(node.parent_id) is not None:
        # Moved into a folder deleted in the cloud and kept locally: there is
        # no cloud folder to move it into. Its cloud copy stays where it is;
        # the move is sent if that folder is made again (KEEP_LOCAL).
        logger.info("Not moving node %s in the cloud: its new folder was deleted there and is kept locally",
                    worker.synced_id)
        return None
    if worker._subs.get(LocalMove) is not None:
        if not getattr(worker, "_move_queued", False):
            worker._move_queued = True  # type: ignore[attr-defined]

            def again() -> None:
                worker._move_queued = False  # type: ignore[attr-defined]
                worker.new_op(op)

            worker._subs.get(LocalMove).add_done_callback(again)
        return worker._subs.get(LocalMove)
    work = MoveCloudItem(name="MoveCloudItem", node_id=worker.synced_id, context=worker.context)
    res = worker.new_sub_work(LocalMove, work)
    # A cloud move of the item that came while its marker was set was not
    # posted (cloud_updates.py): derive it again from the rows at the end.
    nid = worker.synced_id
    work.add_done_callback(lambda: ctx.local_move_ended(nid, work))
    return res


class NoWork(ChangeSyncedItem):
    """What get_changer_work returns for a node that is not on disk (no local
    row, or a folder above it has none): every operation is dropped."""

    def new_op(self, op: Any) -> Optional[Work]:
        logger.debug("No changer work for node %s (not on disk): %s dropped", self.synced_id, type(op).__name__)
        return None


class ChangeSyncedDir(ChangeSyncedItem):
    """Supervisor worker for directory nodes."""

    def __init__(self, synced_id: int, context: "AccountSyncContext") -> None:
        super().__init__(synced_id, context)
        self.method_map = {
            LocalRefresh: self._local_refresh,
            LocalAdd: self._local_add,
            LocalMove: self._local_move,
            LocalDelete: self._local_delete,
            LocalIgnore: self._local_ignore,
            ChoiceChange: self._choice_change,
            CloudRefresh: self._cloud_refresh,
            CloudAdd: self._cloud_add,
            CloudRename: self._cloud_rename,
            CloudMove: self._cloud_move,
            CloudDelete: self._cloud_delete,
        }

    def _local_refresh(self, op: LocalRefresh) -> Optional[Work]:
        self.context.run_scan(self.synced_id)
        return None

    def _local_add(self, op: LocalAdd) -> Optional[Work]:
        curr = self.get_sub_work_by(op.name)
        if isinstance(curr, (AddCloudItem, AddLocalItem)):
            return curr
        deleting = self._child_deleting(op.name)
        if deleting is not None:
            # Deleted and made again at once ("rm -r A; mkdir A"): the name
            # still belongs to the item being deleted. Add the new one once
            # the delete is done, or it would be taken for the old one.
            ctx = self.context
            deleting.add_done_callback(lambda: ctx.get_changer_work(self.synced_id, is_dir=True).new_op(op))
            return deleting
        if self.context.oneway_gate_add(self.synced_id, op.name, decided=bool(op.from_refresh)):
            return None  # oneway.py: a download-only folder, kept locally (notice posted)
        work = AddCloudItem(name=op.name, node_id=self.synced_id, context=self.context,
                            consider_move=op.consider_move, from_refresh=op.from_refresh)
        return self.new_sub_work(op.name, work)

    def _child_deleting(self, name: str) -> Optional[Work]:
        """The running local delete of the tracked child with this name."""
        tracked = self.context.db.find_node_by_fs_name(self.synced_id, name)
        if tracked is None:
            return None
        worker = self.context.changer_works.get(tracked.node_id)
        return worker._subs.get(LocalDelete) if worker is not None else None

    def _local_move(self, op: LocalMove) -> Optional[Work]:
        return _move_self(self, op)

    def _local_delete(self, op: LocalDelete) -> Optional[Work]:
        if self.context.unsync_protected(self.synced_id):
            logger.info("Not removing node %s from the cloud: it is unsynced or being removed by yagds",
                        self.synced_id)
            return None
        chained = self._chain(LocalDelete, op)
        if chained:
            return chained
        if self.context.gate_local_delete(self.synced_id):
            return None  # tops.py: a drive folder, or an item that cannot be trashed
        oneway = self.context.oneway_gate_delete(self, op)
        if oneway is not None:
            self._after_local_delete(oneway)
            return oneway  # oneway.py: download-only, nothing deleted in the cloud
        work = RemoveCloudItem(name="RemoveCloudItem", node_id=self.synced_id, context=self.context,
                               missing_file=op.missing_file, moved_out=op.moved_out, seen_at=op.seen_at)
        res = self.new_sub_work(LocalDelete, work)
        self._after_local_delete(work)
        return res

    def _after_local_delete(self, work: Work) -> None:
        """A cloud move into this folder (or below it) that came while
        its delete was being decided was not applied (MoveLocalItem):
        derive it again from the rows once the decision has ended."""
        ctx, folder = self.context, self.synced_id
        cl_ids = ctx.db.get_subtree_cl_ids(folder)  # the subtree's rows go if it is trashed
        work.add_done_callback(lambda: ctx.local_delete_ended(folder, cl_ids, work))

    def _local_ignore(self, op: LocalIgnore) -> Optional[Work]:
        work = IgnoreLocalItem(name="IgnoreLocalItem", node_id=self.synced_id, context=self.context)
        return self.new_sub_work(LocalIgnore, work)

    def _choice_change(self, op: ChoiceChange) -> Optional[Work]:
        chained = self._chain(ChoiceChange, ChoiceChange())
        if chained:
            return chained
        work = ApplyChildChoicesTask(name="ApplyChildChoicesTask", node_id=self.synced_id, context=self.context)
        return self.new_sub_work(ChoiceChange, work)

    def _cloud_refresh(self, op: CloudRefresh) -> Optional[Work]:
        running = self._subs.get(CloudRefresh)
        if running is not None:
            return self._refresh_after(running, op)
        logger.debug("CloudRefresh of node %s: started", self.synced_id)
        work = ReconcileDir(name="ReconcileDir", node_id=self.synced_id, context=self.context,
                            recursive=getattr(op, "recursive", False))
        return self.new_sub_work(CloudRefresh, work)

    def _refresh_after(self, running: Work, op: CloudRefresh) -> Work:
        """A CloudRefresh asked for while one
        runs is not started beside it. One more run follows it (a request made during a listing
        may concern a change the listing missed), however many were asked
        for, recursive if any of them was."""
        logger.debug("CloudRefresh of node %s: one is running; one more run after it", self.synced_id)
        waiting = self.__dict__.get("_refresh_waiting")
        if waiting is not None:
            if getattr(op, "recursive", False) and not getattr(waiting, "recursive", False):
                self._refresh_waiting = op
            return running
        self._refresh_waiting = op
        ctx = self.context

        def again() -> None:
            latest = self.__dict__.pop("_refresh_waiting", None)
            if latest is not None:
                ctx.get_changer_work(self.synced_id, is_dir=True).new_op(latest)

        running.add_done_callback(again)
        return running

    def _cloud_add(self, op: CloudAdd) -> Optional[Work]:
        curr = self.get_sub_work_by(op.name)
        if curr is not None:
            if isinstance(curr, AddLocalItem) and curr.kwargs.get("cl_node_id") == op.cl_node_id:
                return curr
            # Another item with the same local name is being brought down or
            # uploaded (Drive allows several items with one name): run this
            # one after it, when it can see the name is taken.
            curr.add_done_callback(lambda: self.new_op(op))
            return curr
        work = AddLocalItem(name=op.name, node_id=self.synced_id, context=self.context,
                            cl_node_id=op.cl_node_id, allow_l2c=op.allow_l2c)
        return self.new_sub_work(op.name, work)

    def _cloud_rename(self, op: CloudRename) -> Optional[Work]:
        deleting = self._subs.get(LocalDelete)
        if deleting is not None:
            return self._redo_after(deleting, op)  # nothing to do if the delete happens
        chained = self._chain(CloudRename, op)
        if chained:
            return chained
        work = RenameLocalItem(name="RenameLocalItem", node_id=self.synced_id, context=self.context,
                               new_name=op.new_name)
        return self.new_sub_work(CloudRename, work)

    def _cloud_move(self, op: CloudMove) -> Optional[Work]:
        deleting = self._subs.get(LocalDelete)
        if deleting is not None:
            return self._redo_after(deleting, op)
        chained = self._chain(CloudMove, op)
        if chained:
            return chained
        work = MoveLocalItem(name="MoveLocalItem", node_id=self.synced_id, context=self.context,
                             new_parent_id=op.new_parent_id)
        return self.new_sub_work(CloudMove, work)

    def _cloud_delete(self, op: CloudDelete) -> Optional[Work]:
        handled = selsync_cloud_delete(self, op)
        if handled is not None:
            return handled if handled is not False else None
        running = self._subs.get(CloudDelete)
        if running is not None:
            return running
        for sub in self._subs.get_all():
            sub.interrupt()
        work = RemoveLocalItem(name="RemoveLocalItem", node_id=self.synced_id, context=self.context)
        watch_cloud_delete(self.context, self.synced_id, work)
        return self.new_sub_work(CloudDelete, work)


class ChangeSyncedGDDir(ChangeSyncedDir):
    """Google Drive specialization for directories."""


class ChangeSyncedReg(ChangeSyncedItem):
    """Supervisor worker for regular file nodes."""

    def __init__(self, synced_id: int, context: "AccountSyncContext") -> None:
        super().__init__(synced_id, context)
        self.method_map = {
            LocalModify: self._local_modify,
            LocalMove: self._local_move,
            LocalDelete: self._local_delete,
            LocalIgnore: self._local_ignore,
            CloudModify: self._cloud_modify,
            CloudRename: self._cloud_rename,
            CloudMove: self._cloud_move,
            CloudDelete: self._cloud_delete,
        }

    def _local_modify(self, op: LocalModify) -> Optional[Work]:
        if self.context.redecide_kept_file(self.synced_id):
            return None  # kept after a cloud delete (kept.py): never uploaded by itself
        if self.context.upload_blocked_for_cloud_delete(self.synced_id):
            logger.info("Not uploading local edit of node %s: cloud copy was removed or moved out",
                        self.synced_id)
            return None
        cancelled = None
        cloud_modify = self._subs.get(CloudModify)
        if cloud_modify is not None:
            if cloud_modify.kwargs.get("overwrite_local_changes", False):
                logger.info("Local edit of node %s not uploaded: the cloud version is replacing local changes "
                            "(they are kept in a conflict copy)", self.synced_id)
                return None
            cloud_modify.cancel()
            cancelled = cloud_modify
        res = self._start_local_modify(op)
        if cancelled is not None:
            # The download stopped here was a cloud change not applied yet:
            # look at it again once the local edit is dealt with (uploaded,
            # or found to be no edit, as for the echo of our own rename). If
            # the upload carried it away, the re-check finds nothing to do.
            self._redo_after(res or cancelled, CloudModify())
        return res

    def _start_local_modify(self, op: LocalModify) -> Optional[Work]:
        deleting = self._subs.get(LocalDelete)
        if deleting is not None:
            self._after_delete(deleting)
            return deleting
        chained = self._chain(LocalModify, LocalModify())
        if chained:
            return chained
        if self.context.oneway_gate_modify(self.synced_id):
            return None  # oneway.py: download-only, the edit is kept locally
        work = ModifyCloudReg(name="ModifyCloudReg", node_id=self.synced_id, context=self.context)
        return self.new_sub_work(LocalModify, work)

    def _after_delete(self, deleting: Work) -> None:
        """A write at the file's place while its delete runs (deleted and
        written again at once): once the delete is done, the file there is a
        new item and is added; if the delete did not happen, it is an edit."""
        ctx = self.context
        node = ctx.db.get_node(self.synced_id)
        fs = ctx.db.get_fs_item(self.synced_id)
        path = ctx.get_fs_path(self.synced_id)
        if node is None or fs is None or path is None or node.parent_id is None:
            self._redo_after(deleting, LocalModify())
            return
        parent_id, name = node.parent_id, fs.fs_name
        if self.__dict__.get("_readd_waiting"):
            return
        self._readd_waiting = True

        def again() -> None:
            self._readd_waiting = False
            if ctx.db.get_fs_item(self.synced_id) is not None:
                ctx.get_changer_work(self.synced_id).new_op(LocalModify())
            elif os.path.lexists(path):
                ctx.get_changer_work(parent_id, is_dir=True).new_op(LocalAdd(name=name))

        deleting.add_done_callback(again)

    def _local_move(self, op: LocalMove) -> Optional[Work]:
        return _move_self(self, op)

    def _local_delete(self, op: LocalDelete) -> Optional[Work]:
        if self.context.unsync_protected(self.synced_id):
            logger.info("Not removing node %s from the cloud: it is unsynced or being removed by yagds",
                        self.synced_id)
            self.context.unsynced_local_gone(self.synced_id)  # choices.py: a kept file deleted
            return None
        chained = self._chain(LocalDelete, op)
        if chained:
            return chained
        if self.context.gate_local_delete(self.synced_id):
            return None  # tops.py: an item that cannot be trashed is restored
        oneway = self.context.oneway_gate_delete(self, op)
        if oneway is not None:
            return oneway  # oneway.py: download-only, nothing deleted in the cloud
        cloud_modify = self._subs.get(CloudModify)
        if cloud_modify is not None:
            cloud_modify.cancel()
        work = RemoveCloudItem(name="RemoveCloudItem", node_id=self.synced_id, context=self.context,
                               missing_file=op.missing_file, moved_out=op.moved_out, seen_at=op.seen_at)
        res = self.new_sub_work(LocalDelete, work)
        if cloud_modify is not None:
            # Nothing to re-check once the delete is done; if the delete did
            # not happen (the file came back, a conflict), the cloud change
            # still has to come down.
            self._redo_after(res, CloudModify())
        return res

    def _local_ignore(self, op: LocalIgnore) -> Optional[Work]:
        work = IgnoreLocalItem(name="IgnoreLocalItem", node_id=self.synced_id, context=self.context)
        return self.new_sub_work(LocalIgnore, work)

    def _cloud_modify(self, op: CloudModify) -> Optional[Work]:
        # never two works on one file at once. A local
        # delete or upload running: re-check after it (the download is not
        # dropped: it would be lost if that work does not finish its
        # job). A rename or move running: after it, so the download places
        # the file where the file is.
        after = self._running(CloudDelete, LocalDelete, CloudMove, CloudRename)
        if after is not None:
            return self._redo_after(after, op)
        local_modify = self._subs.get(LocalModify)
        if local_modify is not None:
            if not op.overwrite_local_changes:
                return self._redo_after(local_modify, op)
            local_modify.cancel()
        chained = self._chain(CloudModify, op)
        if chained:
            return chained
        work = ModifyLocalReg(name="ModifyLocalReg", node_id=self.synced_id, context=self.context,
                              overwrite_local_changes=op.overwrite_local_changes)
        return self.new_sub_work(CloudModify, work)

    def _cloud_rename(self, op: CloudRename) -> Optional[Work]:
        after = self._running(CloudDelete, LocalDelete, CloudModify, CloudMove)
        if after is not None:
            return self._redo_after(after, op)
        chained = self._chain(CloudRename, op)
        if chained:
            return chained
        work = RenameLocalItem(name="RenameLocalItem", node_id=self.synced_id, context=self.context,
                               new_name=op.new_name)
        return self.new_sub_work(CloudRename, work)

    def _cloud_move(self, op: CloudMove) -> Optional[Work]:
        after = self._running(CloudDelete, LocalDelete, CloudModify, CloudRename)
        if after is not None:
            return self._redo_after(after, op)
        chained = self._chain(CloudMove, op)
        if chained:
            return chained
        work = MoveLocalItem(name="MoveLocalItem", node_id=self.synced_id, context=self.context,
                             new_parent_id=op.new_parent_id)
        return self.new_sub_work(CloudMove, work)

    def _cloud_delete(self, op: CloudDelete) -> Optional[Work]:
        handled = selsync_cloud_delete(self, op)
        if handled is not None:
            return handled if handled is not False else None
        running = self._subs.get(CloudDelete)
        if running is not None:
            return running
        for task in self._subs.get_all():
            task.cancel()
        work = RemoveLocalItem(name="RemoveLocalItem", node_id=self.synced_id, context=self.context)
        watch_cloud_delete(self.context, self.synced_id, work)
        return self.new_sub_work(CloudDelete, work)
