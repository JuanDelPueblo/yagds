"""Account boot and lifecycle: base folders, start, the empty-base-folder
guard, replaying the cache, re-apply loops, re-authentication and stop.
"""

from __future__ import annotations

import asyncio
import os
from typing import Any, List, Optional, Union

from ..core.config import get_timings, is_excluded_file, is_temp_download_file
from ..drive.client import GDClientError, NotFoundError, ReauthRequiredError
from ..core.models import (
    Account,
    CloudItemType,
    CloudRefresh,
    NodeAdd,
    NodeRemove,
    NodeUpdate,
    SpecialRootID,
)
from ..drive.poller import is_stale, parent_ids, process_resources, resolve_deferred, resolve_parent_node, resource_from_file

from .base import STATE_PREF_LISTED, logger
from .mapped_listing import MappedListing


class BootMixin:
    """Account context lifecycle."""

    def _on_auth_failed(self, exc: Exception) -> None:
        """The refresh token was rejected. Suspend this account only."""
        if self.suspended:
            return
        logger.warning("Suspending %s: %s", self.account.email, exc)
        self.suspended = True
        self.state = "suspended"
        self.poller.pause_polling()
        self.deletion_tracker.clear()
        for w in self.changer_works.values():
            for sub in w._subs.get_all():
                sub.cancel()
        self.add_notice_once(
            "REAUTHENTICATE",
            f"Your authentication token for {self.account.email} is invalid. Please log in again "
            f"(yagds account add). Syncing of this account is suspended; nothing was changed.",
            None, None, options=["LOGIN"],
        )

    async def update_quota(self) -> None:
        """One about.get per start, stored as
        extras["quota_info"] = {"used_bytes", "limit_bytes"} on the account."""
        try:
            about = await self.client.get_about()
        except ReauthRequiredError:
            return
        except Exception as exc:
            logger.info("Could not read the storage quota of %s: %s", self.account.email, exc)
            return
        quota = about.get("storageQuota") or {}

        def _int(v: Any) -> Optional[int]:
            try:
                return int(v)
            except (TypeError, ValueError):
                return None

        info = {"used_bytes": _int(quota.get("usage")), "limit_bytes": _int(quota.get("limit"))}
        self.account.extras["quota_info"] = info
        if self.on_account_extras is not None:
            try:
                self.on_account_extras(self.account.id, {"quota_info": info})
            except Exception:
                logger.debug("Could not store quota info", exc_info=True)

    def _lock(self) -> asyncio.Lock:
        if self._start_lock is None:
            self._start_lock = asyncio.Lock()
        return self._start_lock

    async def start(self) -> None:
        """Serialize startup and reauthentication for this account."""
        async with self._lock():
            await self._start_locked()

    async def _start_locked(self, *, reauth: bool = False) -> None:
        """start() with the start lock held. My Drive's root is virtual and
        DB-only; only folders configured in config.yaml are mounted."""
        if self.client.auth_manager and self.account.id and self.client.auth_manager.is_auth_invalid(self.account.id):
            self._on_auth_failed(Exception("stored login was rejected earlier"))
            return
        # Suspension cancels transfers but leaves watches active. Startup skips
        # mounted folders, so recover edits whose events were already consumed.
        mounted = [top for top in self.ext_tops() if self.top_live(top)] if reauth else []
        self.start_watch_loops()
        self.reconcile_intents()
        self.suspended = False
        self.ready = False
        self.guarded = False
        self.state = "starting"
        self._busy += 1
        try:
            self.fswatcher.start()
            await self.setup_bases()
            # Catch-up polling must defer changes until each local volume passes its guards.
            self.ext_halted.update(top for top in self.ext_tops() if not self.fswatcher_watches(top))
            top = self.main_top_id()
            self.poller.polling_add(top)
            asyncio.ensure_future(self.update_quota())
            first_sync = not self.db.get_sync_pref(STATE_PREF_LISTED, False)
            if first_sync:
                if not self.db.get_change_token(top):
                    # Taken BEFORE the listing so nothing changed during it is missed.
                    self.db.set_change_token(top, await self.client.get_start_page_token())
                await self.initial_listing()
                self.db.set_sync_pref(STATE_PREF_LISTED, True)
            else:
                try:
                    await self.poller.poll_changes()
                except ReauthRequiredError:
                    raise
                except Exception:
                    logger.warning("Catch-up poll failed for %s", self.account.email, exc_info=True)
                await self.replay_cache()
                await self._refresh_mapping_paths()
            await self.reconcile_config_folders(self.yaml_config)
            self.ready = True
            self.state = "syncing"
            await self.mount_tops()
            for top in mounted:
                if top in self.ext_adopting or not self.top_live(top):
                    continue
                if await self.scan_and_wait(top):
                    self.get_changer_work(top, is_dir=True).new_op(CloudRefresh(recursive=True))
            self.requeue_local_moves()
            self.apply_pending_choices()
            self.reask_kept_files()
            await self.poller.start()
            self.poller.resume_polling()
            self.started = True
            if self._reapply_task is None or self._reapply_task.done():
                self._reapply_task = asyncio.create_task(self._reapply_loop())
            if self._holds_task is None or self._holds_task.done():
                self._holds_task = asyncio.create_task(self._holds_loop())
        except ReauthRequiredError:
            self.ready = True
            return
        finally:
            self._busy -= 1

    async def _refresh_mapping_paths(self) -> None:
        """New mappings may have no cached ancestors or recent changes."""
        if not self.yaml_config:
            return
        listing = MappedListing(self)
        try:
            await listing.resolve(self.yaml_config.folders)
        except ReauthRequiredError:
            raise
        except (GDClientError, OSError):
            self._retry_mapping_lookup = True
            logger.warning("Could not look up Drive folders. Using cached mappings until the next retry.",
                           exc_info=True)
            return
        updates = process_resources(self.db, listing.routes.values())
        await self.handle_cloud_updates.handle_batch(updates)
        self._retry_mapping_lookup = False

    def base_folder_ok(self) -> bool:
        """My Drive's root is virtual and DB-only; individual mapped folders
        carry their own missing and empty guards."""
        return True

    def _root_guard_trips(self) -> bool:
        """The empty-base-folder test: the folder lists nothing but
        excluded names while the DB tracks children of it."""
        try:
            with os.scandir(self.root_path) as it:
                for e in it:
                    if not is_excluded_file(e.name) and not is_temp_download_file(e.name):
                        return False
        except OSError:
            return False  # cannot list: not "empty"; the scan reports the error
        tracked = set(self.db.get_fs_children(SpecialRootID.MAIN.value))
        if not tracked:
            return False
        self.guarded = True
        self.state = "guarded"
        self.add_notice_once(
            "TOP_FOLDER_CONTENT_DELETION",
            f"All items in base folder {self.root_path} are missing. Pausing local refresh to protect cloud data.",
            self.root_path, SpecialRootID.MAIN.value, options=["RETRY", "DISMISS"])
        logger.warning("All items in base folder are missing, pausing: %s", self.root_path)
        return True

    async def replay_cache(self) -> None:
        """Re-derive cloud changes whose page token was saved but whose local
        effect may not have been applied (crash, pause, guard): compare the
        cached resource of every synced node with its last-synced cloud row.
        A node whose resource is gone from the cache is removed only after
        files.get confirms it is gone or trashed. A node whose Drive parent
        is not known locally yet is kept in place until a change-feed pass
        completes without error, so a move into a new folder the feed has
        not delivered yet never trashes the local copy."""
        updates: List[Union[NodeUpdate, NodeRemove, NodeAdd]] = []
        unknown_parents: List[int] = []
        for i, (node_id, parent_id) in enumerate(self.db.list_synced_nodes()):
            if i % 200 == 199:
                await asyncio.sleep(0)
            cl = self.db.get_cl_item(node_id)
            if cl is None:
                continue
            res = self.db.get_cl_resource(cl.cl_id)
            if res is None or resolve_parent_node(self.db, self.db.get_cl_parents(cl.cl_id)) is None:
                try:
                    f = await self.client.get_file(cl.cl_id)
                except NotFoundError:
                    updates.append(NodeRemove(node_id=node_id))
                    continue
                if f.get("trashed") or resolve_parent_node(self.db, parent_ids(f)) is not None:
                    updates.extend(process_resources(self.db, [f]))
                    continue
                if f.get("id") and not is_stale(self.db, f):
                    self.db.save_cl_resource(resource_from_file(f), parent_ids=parent_ids(f))
                unknown_parents.append(node_id)
                continue
            new_parent = resolve_parent_node(self.db, self.db.get_cl_parents(cl.cl_id))
            if (new_parent != parent_id or res.cl_name != cl.cl_name or (res.cl_checksum or "") != (cl.cl_checksum or "")
                    or (cl.cl_type == CloudItemType.GOOGLE.value and abs(res.cl_mtime - cl.cl_mtime) > 0.001)):
                updates.append(NodeUpdate(node_id=node_id, parent_id=new_parent))
        if unknown_parents:
            poller = getattr(self, "poller", None)
            if poller is not None and await poller.drained_once():
                updates.extend(resolve_deferred(self.db, unknown_parents))
            else:
                if poller is not None:
                    updates.extend(poller.defer_unknown_parents(unknown_parents))
                logger.info("Keeping %d item(s) with unknown Drive parent until the change feed catches up",
                            len(unknown_parents))
        handler = self.handle_cloud_updates
        if updates and handler.deferred:
            # A halted mapping can wait through many retries of another
            # mapping. Replay reads current cache rows, so an identical
            # pending operation needs only one slot. Preserve transitions.
            last = {op.node_id: op for op in handler.deferred}
            fresh = []
            for op in updates:
                if last.get(op.node_id) != op:
                    fresh.append(op)
                last[op.node_id] = op
            updates = fresh
        if updates:
            logger.info("Replaying %d cloud change(s) not yet applied locally", len(updates))
            await handler.handle_batch(updates)

    async def reapply_pending(self) -> None:
        """Apply again cloud changes that were received but could not be
        applied locally (a permission error, a work that gave up): compare the
        cache with the last-synced rows (replay_cache) and bring down cloud
        items without a local copy (CloudRefresh). The base-folder guard runs
        first: nothing is applied into an empty or missing base folder.
        Called by sync_now, resume and every reapply_interval seconds."""
        if not self.started or self.suspended or self.is_paused or self.guarded:
            return
        if self._retry_mapping_lookup:
            try:
                await self._refresh_mapping_paths()
                if not self._retry_mapping_lookup:
                    await self.reconcile_config_folders(self.yaml_config)
            except ReauthRequiredError:
                return
        # Cache replay dispatches across the account. Check every mapping
        # first so ext_cloud_hook defers updates for each halted folder.
        tops = [top for top in self.ext_tops()
                if top not in self.ext_adopting and top not in self.ext_halted
                and not self.top_halted(top) and self.top_live(top)]
        if not tops:
            return
        try:
            await self.replay_cache()
        except ReauthRequiredError:
            return
        except Exception:
            logger.warning("Re-applying pending cloud changes failed for %s", self.account.email, exc_info=True)
        self.requeue_local_moves()
        self.resolve_holds()
        self.apply_pending_choices()
        for top in tops:
            if self.top_live(top) and not self.top_halted(top):
                self.get_changer_work(top, is_dir=True).new_op(CloudRefresh(recursive=True))

    async def _reapply_loop(self) -> None:
        interval = get_timings().reapply_interval
        if interval <= 0:
            return
        while True:
            await asyncio.sleep(interval)
            await self.reapply_pending()

    async def retry_guard(self) -> None:
        """RETRY on the empty-base-folder notice: re-run the guarded root scan;
        only if it passes, apply what was held back, the pending choices
        included (an unsync a move that failed, the deletion cap or a crash
        left), as the account start does."""
        if not self.fswatcher.base_present(self.root_path) or self.root_path not in self.fswatcher._base_paths:
            await self._reconnect_main()
            return
        self.guarded = False
        if not await self.scan_and_wait(SpecialRootID.MAIN.value) or self.guarded:
            return  # no pass ran (the folder went meanwhile), or its guard halted it again
        self.state = "syncing"
        await self.replay_cache()
        self.apply_pending_choices()
        self.get_changer_work(SpecialRootID.MAIN.value, is_dir=True).new_op(CloudRefresh(recursive=True))
        await self.handle_cloud_updates.replay_deferred()

    async def resume_after_reauth(self, account: Account) -> None:
        async with self._lock():
            self.account = account
            self.client.reset_auth()
            for n in self.db.list_notices():
                if n.error_type == "REAUTHENTICATE":
                    self.db.dismiss_notice(n.notice_id)
            await self._start_locked(reauth=True)
        await self.handle_cloud_updates.replay_deferred()

    async def stop(self) -> None:
        self.stop_base_watch()
        for task in list(self.__dict__.get("_ext_adopt_tasks", {}).values()):
            task.cancel()  # ext_adopt.py: compared again at the next start
        if self._reapply_task is not None:
            self._reapply_task.cancel()
        if self._holds_task is not None:
            self._holds_task.cancel()
        self.stop_watch_loops()
        await self.poller.stop()
        self.fswatcher.stop()
        for w in self.changer_works.values():
            for sub in w._subs.get_all():
                sub.cancel()
