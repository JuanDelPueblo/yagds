"""Cloud-update handling: turn poller batches into operations on nodes.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Union

from ..drive.client import NotFoundError
from ..core.models import (
    ChildrenRefresh,
    ChoiceChange,
    CloudDelete,
    CloudItemType,
    CloudModify,
    CloudMove,
    CloudRefresh,
    CloudRename,
    NodeAdd,
    NodeRemove,
    NodeUpdate,
    SpecialRootID,
)
from ..drive.poller import process_resources, process_resources_async

from .base import LMOVE_PREFIX, _cl_row, _is_dir_node, logger
from .cloud_to_local import cloud_content_differs

if TYPE_CHECKING:
    from .context import AccountSyncContext


class HandleCloudUpdates:
    """Turns node updates into operations, comparing each update with the
    node's last-synced cloud row (NodeUpdate rules)."""

    def __init__(self, context: "AccountSyncContext") -> None:
        self.context = context
        # Updates that arrive while paused (from a poll already in flight) are
        # kept and applied on resume: their page token is already saved.
        self.deferred: List[Union[NodeUpdate, NodeRemove, NodeAdd]] = []

    async def replay_deferred(self) -> None:
        pending, self.deferred = self.deferred, []
        if pending:
            await self.handle_batch(pending)

    async def handle_batch(self, updates: List[Union[NodeUpdate, NodeRemove, NodeAdd]]) -> None:
        # 100 at a time, each lot's rows in one commit (one fsync on the event
        # loop, not one per update), then a yield. _dispatch only writes rows
        # and posts works; nothing on disk or in Drive changes inside a lot.
        ordered = self._admit(updates)
        for start in range(0, len(ordered), 100):
            lot = ordered[start:start + 100]
            self._dispatch_lot(lot)
            if len(lot) == 100:
                await asyncio.sleep(0)

    def handle_now(self, updates: List[Union[NodeUpdate, NodeRemove, NodeAdd]]) -> None:
        """handle_batch for a few updates, from a synchronous caller (a done
        callback): the same rules, with no yield."""
        ordered = self._admit(updates)
        for start in range(0, len(ordered), 100):
            self._dispatch_lot(ordered[start:start + 100])

    def _admit(self, updates: List[Union[NodeUpdate, NodeRemove, NodeAdd]]
               ) -> List[Union[NodeUpdate, NodeRemove, NodeAdd]]:
        """The updates to dispatch now, in order; none while they must be
        kept for later (kept in `deferred`)."""
        if not updates:
            return []
        ctx = self.context
        if ctx.is_paused or ctx.suspended or ctx.guarded:
            # Deferred while paused, suspended, or guarded.
            self.deferred.extend(updates)
            return []
        # A removal and a later update of the same node in one
        # batch (the item was seen trashed or removed, then alive elsewhere)
        # is the update alone: a move or rename, never a delete.
        # Only a removal FOLLOWED by an update is dropped: a removal after an
        # update (deferred batches joined while paused) still applies.
        last_update = {u.node_id: i for i, u in enumerate(updates) if isinstance(u, NodeUpdate)}
        if last_update:
            updates = [u for i, u in enumerate(updates)
                       if not (isinstance(u, NodeRemove) and last_update.get(u.node_id, -1) > i
                               and self._alive(u.node_id))]
        # Stable partition: NodeAdds last.
        return [u for u in updates if not isinstance(u, NodeAdd)] + [u for u in updates if isinstance(u, NodeAdd)]

    def _dispatch_lot(self, lot: List[Union[NodeUpdate, NodeRemove, NodeAdd]]) -> None:
        with self.context.db.batch():
            for u in lot:
                try:
                    self._dispatch(u)
                except Exception:
                    logger.exception("While handling %r", u)

    def _alive(self, node_id: int) -> bool:
        cl = self.context.db.get_cl_item(node_id)
        return cl is not None and self.context.db.get_cl_resource(cl.cl_id) is not None

    def _dispatch(self, u: Union[NodeUpdate, NodeRemove, NodeAdd]) -> None:
        ctx = self.context
        db = ctx.db
        if not isinstance(u, ChildrenRefresh) and ctx.ext_cloud_hook(u, self):
            return  # ext_tops.py: a custom location (halted, removed, renamed or moved)
        if isinstance(u, ChildrenRefresh):
            if db.get_fs_item(u.parent_id) is not None:
                logger.debug("Children of node %s listed: applying their choices", u.parent_id)
                ctx.get_changer_work(u.parent_id, is_dir=True).new_op(ChoiceChange())
            return
        if isinstance(u, NodeAdd):
            # brought down only when its parent is on disk
            # and the flags it got from its parent are not UNSYNCED.
            if (u.parent_id is not None and db.get_fs_item(u.parent_id) is not None
                    and int(db.effective_flags(u.node_id)) != 0):
                ctx.post_cloud_add(u.node_id)
            return
        if isinstance(u, NodeRemove):
            # Stop downloads of the item and of anything under it before the
            # rows go: a finished download must never land (and be uploaded
            # back as a new file) after its cloud item was removed.
            if ctx.l2c(u.node_id) and not ctx.is_ext_top(u.node_id):
                ctx.l2c_cloud_remove(u.node_id)
                return
            ctx.cancel_downloads_under(u.node_id)
            if db.get_fs_item(u.node_id) is not None:
                ctx.get_changer_work(u.node_id, is_dir=_is_dir_node(db, u.node_id)).new_op(CloudDelete(source="CLOUD"))
            else:
                db.delete_subtree(u.node_id)
            return
        # NodeUpdate
        node = db.get_node(u.node_id)
        cl = db.get_cl_item(u.node_id)
        latest = ctx.latest_cloud_item(u.node_id)
        if node is None or cl is None or latest is None:
            return
        fs = db.get_fs_item(u.node_id)
        new_parent = u.parent_id if u.parent_id is not None else node.parent_id
        if fs is None:
            # Never synced locally: just follow the cloud.
            moved = new_parent != node.parent_id
            inflight = list(ctx.downloads.get(u.node_id, ())) if (moved or latest.cl_name != cl.cl_name) else []
            db.update_synced_item(node_id=u.node_id, node={"parent_id": new_parent}, cl=_cl_row(latest))
            if moved:
                ctx.inherit_on_cloud_move(u.node_id, new_parent)  # choices.py: into a synced folder

            def add_again() -> None:
                n = db.get_node(u.node_id)
                if n is not None and n.parent_id is not None and db.get_fs_item(n.parent_id) is not None:
                    ctx.post_cloud_add(u.node_id)

            if inflight:
                # A download under the old name or folder is running: stop it
                # (it could not place the file anyway) and start the new one
                # only when it has finished, so the two never share a temp file.
                remaining = [len(inflight)]

                def one_done() -> None:
                    remaining[0] -= 1
                    if remaining[0] == 0:
                        add_again()

                for w in inflight:
                    w.discard = moved
                    w.add_done_callback(one_done)
                    w.interrupt()
                return
            add_again()
            return
        is_dir = cl.cl_type == CloudItemType.FOLDER.value
        worker = ctx.get_changer_work(u.node_id, is_dir=is_dir)
        # A local rename or move not yet applied in the cloud: compare with
        # where the cloud copy was, not with the new local place, or the item
        # would be moved back. Its own MoveCloudItem wins over a cloud move.
        mk = db.get_sync_pref(f"{LMOVE_PREFIX}{u.node_id}")
        mk = mk if isinstance(mk, dict) else None
        base_parent = mk.get("parent") if mk else node.parent_id
        if ctx.l2c(u.node_id):
            if mk is None and new_parent != base_parent:
                ctx.l2c_cloud_move(u.node_id, new_parent)
                return
            if mk is None and latest.cl_name != cl.cl_name:
                ctx.l2c_cloud_rename(u.node_id)
                return
            if is_dir:
                return
            if cloud_content_differs(latest, cl):
                worker.new_op(CloudModify())
            return
        if mk is None and ctx.cloud_moved_again(u.node_id, new_parent):
            return  # choices.py: its move into an unsynced folder is still being applied
        if new_parent != base_parent and mk is None and ctx.move_out_of_synced_area(u.node_id, new_parent):
            return  # moved into an unsynced folder: the local copy is unsynced, nothing else applies
        if new_parent != base_parent:
            if mk is None:
                worker.new_op(CloudMove(new_parent_id=new_parent))
        elif latest.cl_name != cl.cl_name:
            if mk is None or mk.get("name") == fs.fs_name:
                worker.new_op(CloudRename(synced_id=u.node_id, new_name=latest.cl_name))
        if is_dir:
            return
        if cloud_content_differs(latest, cl):
            worker.new_op(CloudModify())


class CloudUpdatesMixin:
    """Account context callbacks of the cloud poller."""

    # -- cloud updates ---------------------------------------------------------------------

    async def _on_cloud_updates(self, updates: List[Union[NodeUpdate, NodeRemove, NodeAdd]]) -> None:
        await self.handle_cloud_updates.handle_batch(updates)

    async def _on_download_resource_refresh(self, cl_id: str, f: Optional[Dict[str, Any]]) -> None:
        """A download failed its
        checksum or got a 416, and the client re-fetched the file. Feed it
        through the normal change intake (None: Drive no longer has it), so
        the cache the retry reads is current and a removal drops the work.

        Unless Drive still has exactly the version the download was checked
        against (the cached resource: same `version`, same md5Checksum): then
        there is nothing new, and fed back it would queue the same change
        again, which starts a new round of downloads as soon as the work has
        given up and posted its notice, round after round. The item then
        stays as it is until Drive changes it (every change raises
        `version`, and the change feed brings it) or RETRY."""
        if f is not None and not f.get("trashed"):
            cached = self.db.get_cl_resource(cl_id)
            v = f.get("version")
            if (cached is not None and v is not None and str(cached.props.get("version")) == str(v)
                    and cached.props.get("md5Checksum") == f.get("md5Checksum")):
                logger.info("%s: Drive still has the version that did not verify", f.get("name", cl_id))
                return
        if f is None:
            updates = process_resources(self.db, removed_ids=[cl_id])
        else:
            deferred: List[int] = []
            updates = process_resources(self.db, [f], deferred=deferred)
            updates.extend(self.poller.defer_unknown_parents(deferred))
        await self.handle_cloud_updates.handle_batch(updates)

    async def _on_cloud_resync(self, top_id: str) -> None:
        """The stored page token was rejected. Take a fresh
        token first (nothing after it can be missed), re-list the top, apply
        what differs, and remove only items files.get confirms are gone or
        trashed. Then store the fresh token. Nothing is applied while the
        base folder is guarded or missing (the token is kept; the next
        rejection retries this)."""
        if self.guarded:
            logger.warning("Not re-listing %s while guarded", self.account.email)
            return
        fresh = await self.client.get_start_page_token()
        files, trusted = await self.list_checked("trashed = false")
        deferred: List[int] = []
        updates = await process_resources_async(self.db, files, deferred=deferred)
        listed = {f["id"] for f in files}
        gone = 0
        for node_id, _parent in self.db.list_synced_nodes():
            if node_id <= 0:
                continue
            cl = self.db.get_cl_item(node_id)
            if cl is None or cl.cl_id in listed:
                continue
            try:
                f = await self.client.get_file(cl.cl_id)
            except NotFoundError:
                updates.extend(process_resources(self.db, removed_ids=[cl.cl_id]))
                gone += 1
                continue
            updates.extend(process_resources(self.db, [f], deferred=deferred))
            gone += int(bool(f.get("trashed")))
        if trusted:
            # Cached resources with no node that a complete listing no longer
            # returns (trashed or removed before the fresh token, so the feed
            # will never say so): drop them, or a folder refresh would attach
            # and download them. Nothing local is touched. Only resources this
            # listing covers: a shared drive's items are never in it (each
            # drive has its own feed), and a drive folder's listing may be
            # applying them right now, cached but with no node yet.
            root_cl = self.cloud_id_of(SpecialRootID.MAIN.value)
            for cl_id in self.db.list_cl_resource_ids():
                if cl_id in listed or cl_id == root_cl or self.db.get_node_by_cl_id(cl_id) is not None:
                    continue
                res = self.db.get_cl_resource(cl_id)
                if res is not None and res.props.get("driveId"):
                    continue
                self.db.delete_cl_resource(cl_id)
        updates.extend(self.poller.defer_unknown_parents(deferred))
        self.db.set_change_token(top_id, fresh)
        logger.info("Re-listed %s after a rejected page token: %d listed (%s), %d confirmed gone",
                    self.account.email, len(files), "trusted" if trusted else "raced", gone)
        await self.handle_cloud_updates.handle_batch(updates)
        self.get_changer_work(SpecialRootID.MAIN.value, is_dir=True).new_op(CloudRefresh(recursive=True))
