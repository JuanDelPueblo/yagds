"""First listing and reconcile: folder reconcile and resync works, checked
listings and the first cloud listing of an account.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from ..core.models import ChildrenRefresh, CloudAdd, CloudItemType, CloudRefresh, SpecialRootID
from ..drive.poller import YIELD_EVERY, attach_held_children, is_stale, process_resources, process_resources_async, resource_from_file

from .base import LIST_RETRIES, Work, logger
from .mapped_listing import MappedListing, children_query


class ReconcileDir(Work):
    """CloudRefresh on a folder: list it if it was never listed, attach held
    children, then download cloud children that have no local copy. With
    recursive=True, recurse into every synced sub-folder."""

    async def execute(self) -> None:
        ctx = self.context
        node_id = self.node_id
        path = ctx.get_fs_path(node_id)
        cl = ctx.db.get_cl_item(node_id)
        if not path or not Path(path).is_dir() or cl is None or cl.cl_type != CloudItemType.FOLDER.value:
            return
        if ctx.db.get_cl_refresh_time(cl.cl_id) is None:
            q = children_query(cl.cl_id)
            async with ctx.refresh_semaphore:
                started = time.time()
                files, trusted = await ctx.list_checked(q)
            updates = await process_resources_async(ctx.db, files)
            if trusted:
                ctx.mark_listed(cl.cl_id, started)
            else:
                # Not marked as listed: the next CloudRefresh lists it again.
                logger.warning("Listing of %s raced with changes in the cloud; it will be listed again",
                               cl.cl_name)
            if updates:
                await ctx.handle_cloud_updates.handle_batch(updates)
            if trusted:
                # Pending choices of the children just listed are applied (ChoiceChange).
                await ctx.handle_cloud_updates.handle_batch([ChildrenRefresh(parent_id=node_id)])
        held = attach_held_children(ctx.db, node_id)
        if held:
            await ctx.handle_cloud_updates.handle_batch(held)
        recursive = bool(self.kwargs.get("recursive"))
        worker = ctx.get_changer_work(node_id, is_dir=True)
        for i, (child_id, child_cl) in enumerate(ctx.db.get_cl_children(node_id).items()):
            if i % YIELD_EVERY == YIELD_EVERY - 1:
                await asyncio.sleep(0)  # yield to the event loop
            fs = ctx.db.get_fs_item(child_id)
            if fs is None:
                if not ctx.db.get_conflict(child_id):
                    if ctx.l2c(child_id) or ctx.l2c(node_id):
                        if int(ctx.db.effective_flags(child_id)) != 0:
                            ctx.l2c_notice_cloud_add(child_id)
                    else:
                        worker.new_op(CloudAdd(name=ctx.local_name_for(child_cl, Path(path)), cl_node_id=child_id))
            elif recursive and child_cl.cl_type == CloudItemType.FOLDER.value:
                ctx.get_changer_work(child_id, is_dir=True).new_op(CloudRefresh(recursive=True))
        # Cloud moves into this folder not applied locally: MoveLocalItem
        # ends without moving an item into a folder that has no local copy
        # yet (a new one, or one kept and brought back after its local
        # delete); this folder's creation is what derives them again.
        ctx.requeue_cloud_moves(ctx.db.get_misplaced_cl_children(cl.cl_id, node_id), f"{cl.cl_id} is on disk")


class ListingMixin:
    """Account context methods for cloud listings."""

    def forget_listed(self, cl_id: str) -> None:
        """Stop trusting the session listing of this folder (a write to it
        may have been applied without our seeing the answer)."""
        self._session_listed.pop(cl_id, None)

    def mark_listed(self, cl_id: str, when: Optional[float] = None) -> None:
        self.db.set_cl_refresh_time(cl_id, when or time.time())
        self._session_listed[cl_id] = time.monotonic()

    async def list_checked(self, q: str, on_page: Optional[Callable[[List[Dict[str, Any]]], None]] = None,
                           drive_id: Optional[str] = None) -> Tuple[List[Dict[str, Any]], bool]:
        """files.list every page of `q`. Paging is offset-like, so a listing
        during which another client removes, trashes, moves or renames an item
        can skip an untouched one (spine Z2). Returns (files, trusted): the
        listing is trusted when it was one page, or when the change feed from
        a token taken before it shows none of those changes. Otherwise it is
        listed again, up to LIST_RETRIES times; the last result is returned
        untrusted. A missing item never causes a delete either way."""
        files: List[Dict[str, Any]] = []
        for attempt in range(LIST_RETRIES):
            # A shared drive folder is listed in that drive's corpus, and
            # checked against that drive's feed.
            marker = await self.client.get_start_page_token(drive_id=drive_id)
            files, pages, token = [], 0, None
            while True:
                page = await self.client.list_files(q=q, page_token=token, drive_id=drive_id)
                pages += 1
                got = [f for f in page.get("files", []) if f.get("id")]
                files.extend(got)
                if on_page is not None:
                    on_page(got)
                token = page.get("nextPageToken")
                if not token:
                    break
            if pages == 1 or not await self._feed_shifted(marker, files, drive_id):
                return files, True
            logger.info("A listing (%s) raced with a removal, move or rename in the cloud; listing again (%d)",
                        q, attempt + 1)
        return files, False

    async def _feed_shifted(self, marker: str, listed: List[Dict[str, Any]], drive_id: Optional[str] = None) -> bool:
        """Whether the change feed since `marker` holds a removal, trash, move
        or rename (anything that can shift a listing page). Reads only: the
        stored page token is not touched."""
        known = {f["id"]: (f.get("name"), sorted(f.get("parents") or [])) for f in listed}
        token: Optional[str] = marker
        while token:
            resp = await self.client.list_changes(page_token=token, drive_id=drive_id)
            for ch in resp.get("changes", []) or []:
                if ch.get("changeType", "file") != "file":
                    continue
                f = ch.get("file") or {}
                fid = ch.get("fileId") or f.get("id")
                # With offset paging only a removal from a returned
                # prefix can shift an unseen item past the next offset.
                if not fid or (fid in known and (ch.get("removed") or f.get("trashed"))):
                    return True
                if fid in known and (f.get("name"), sorted(f.get("parents") or [])) != known[fid]:
                    return True
            token = resp.get("nextPageToken")
        return False

    async def initial_listing(self) -> None:
        """Cache the configured trees, then place their nodes from the root."""
        root_id = self.cloud_id_of(SpecialRootID.MAIN.value)
        assert root_id
        self.state = "listing"
        # Rows a previous, unfinished listing left behind (taken before the
        # first page, so rows saved concurrently by this run are never purged).
        pre_existing = set(self.db.list_cl_resource_ids())

        def save_page(page: List[Dict[str, Any]]) -> None:
            fresh = [f for f in page if not is_stale(self.db, f)]
            self.db.save_cl_resources_bulk([(resource_from_file(f), list(f.get("parents") or [])) for f in fresh])

        started = time.time()
        listing = MappedListing(self)
        resources = await listing.list(self.yaml_config.folders if self.yaml_config else ())
        files = list(resources.values())
        for i in range(0, len(files), YIELD_EVERY):
            save_page(files[i:i + YIELD_EVERY])
            await asyncio.sleep(0)
        if not listing.trusted:
            logger.warning("The first listing of %s kept racing with changes in the cloud; every folder "
                           "is listed on its own before it is treated as known", self.account.email)
        seen = set(resources)
        total = len(files)
        # A listing killed part-way may have left rows in the cache for items
        # that were trashed or deleted before this listing ran. Only what this
        # completed listing returned may become a node; anything that changed
        # after the start token comes through the change feed.
        stale = 0
        for cl_id in pre_existing - seen:
            if cl_id == root_id:
                continue
            res = self.db.get_cl_resource(cl_id)
            if res is not None and res.props.get("driveId"):
                continue  # a shared drive item: not part of the My Drive listing (tops.py)
            node = self.db.get_node_by_cl_id(cl_id)
            if node is not None:
                # A node a killed placement pass created: drop it only if
                # nothing in its subtree was ever brought onto disk.
                if node.node_id <= 0 or self._subtree_has_fs(node.node_id):
                    continue
                self.db.delete_subtree(node.node_id)
            self.db.delete_cl_resource(cl_id)
            stale += 1
        if stale:
            logger.info("Dropped %d cached item(s) a previous, unfinished listing saw but this one did not", stale)
        # Breadth-first from the root so every parent node exists before its children.
        # Items of one level are placed YIELD_EVERY at a time, each lot in
        # one transaction (one commit, not three per item), then a yield.
        frontier = [root_id]
        placed = 0
        while frontier:
            nxt: List[str] = []
            lot: List[Dict[str, Any]] = []
            for pid in frontier:
                for res in self.db.get_cl_resource_children(pid):
                    if res.cl_id not in seen:
                        continue
                    lot.append(res.props)
                    if res.cl_type == CloudItemType.FOLDER.value:
                        nxt.append(res.cl_id)
                    if len(lot) == YIELD_EVERY:
                        process_resources(self.db, lot)
                        placed += len(lot)
                        lot = []
                        await asyncio.sleep(0)  # yield to the event loop
            if lot:
                process_resources(self.db, lot)
                placed += len(lot)
            frontier = nxt
            await asyncio.sleep(0)
        # Each subtree query covered exactly one parent. Name lookups
        # along the path to a mapping never count as a complete listing.
        if listing.trusted:
            with self.db.batch():
                for parent in listing.folders:
                    self.mark_listed(parent, started)
        logger.info("Initial listing of %s: %d items listed, %d in My Drive, %d held (parent unknown)",
                    self.account.email, total, placed, total - placed)

    def _subtree_has_fs(self, node_id: int) -> bool:
        stack = [node_id]
        while stack:
            nid = stack.pop()
            if self.db.get_fs_item(nid) is not None:
                return True
            stack.extend(self.db.get_cl_children(nid).keys())
        return False
