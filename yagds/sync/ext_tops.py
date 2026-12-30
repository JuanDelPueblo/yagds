"""Custom locations: a My Drive folder synced to a local folder of its own,
outside the base folder (the EXT flag and chosen_location).

Such a folder is one more top. Its node keeps its cloud parent (it is a
My Drive folder in the cloud), but locally it stands alone:

* its committed flags carry EXT and its local row is a TOP row whose
  fs_name is the absolute path of the local folder;
* `top_of`, `get_fs_path` and the scan stop at it (context.py,
  scan_identity.py), and the DB never lists it among its cloud parent's
  children (db.py get_node_children, get_fs_children, delete_subtree), so a
  synced parent never brings it down a second time, and the parent's scans,
  unsyncs and removals never reach it;
* it is mounted like Shared drives and Shared with me (tops.py mount_top):
  the base-folder guards run first (missing, emptied, or a different folder
  at its place), and a halted one is never created again by the daemon and
  nothing in it is applied (its cloud changes wait, `ext_halted`).

Safety rules (README "custom locations"):

* the target is not inside or containing any base folder or other custom
  location of any account, and is on the filesystem of the account's base
  folder. It may be new, empty or already populated: a populated folder is
  adopted (ext_adopt.py) with the rules of a first sync of the base folder
  (identical content linked with no transfer, different content a
  conflict, nothing overwritten, nothing deleted), and nothing in it goes
  live until that comparison has finished;
* unsyncing a custom location keeps the local folder and everything in it
  (DB only) and changes nothing in the cloud;
* a cloud delete of the folder (or of a folder above it) halts it with a
  notice and keeps the local content: nothing local is trashed;
* a cloud rename or move of the folder changes only the cloud row: the
  local folder keeps the path the user chose.
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from ..drive.client import NotFoundError
from ..core.models import (
    CloudItemType,
    CloudRefresh,
    FSFlag,
    FSItem,
    FSItemType,
    NodeAdd,
    NodeRemove,
    NodeUpdate,
    SpecialRootID,
    SyncFlag,
)
from ..core.yaml_config import MODE_DOWNLOAD_ONLY, MODE_TWO_WAY, MODE_UPLOAD_ONLY

from .base import logger
from .ext_adopt import adopt_key, run_ext_adoption
from .fsops import fs_ino, require_trash

EXT_GONE_NOTICE = "CUSTOM_LOCATION_REMOVED"


def _mode_to_flag(mode: str) -> SyncFlag:
    if mode == MODE_DOWNLOAD_ONLY:
        return SyncFlag.DOWNLOAD
    if mode == MODE_UPLOAD_ONLY:
        return SyncFlag.UPLOAD
    return SyncFlag.SYNCED


def _flag_to_mode(flags: int) -> str:
    masked = SyncFlag(int(flags) & int(SyncFlag.SYNCED))
    if masked == SyncFlag.DOWNLOAD:
        return MODE_DOWNLOAD_ONLY
    if masked == SyncFlag.UPLOAD:
        return MODE_UPLOAD_ONLY
    return MODE_TWO_WAY


class ExtTopError(ValueError):
    """A custom location that cannot be set up; nothing was changed."""


class ExtTopsMixin:
    """Account context methods for custom-location tops."""

    # -- state ------------------------------------------------------------------------------

    @property
    def ext_halted(self) -> Set[int]:
        """Custom-location tops halted by a guard (missing, emptied or
        replaced folder): no work runs in them and their cloud changes wait."""
        d = self.__dict__.get("_ext_halted")
        if d is None:
            d = self.__dict__["_ext_halted"] = set()
        return d

    def ext_tops(self) -> List[int]:
        """The custom-location tops, kept in memory (read from the DB once;
        added by add_ext_top; one that stopped being one is dropped here)."""
        ids = self.__dict__.get("_ext_ids")
        if ids is None:
            ids = self.__dict__["_ext_ids"] = set(self.db.list_ext_tops())
        gone = {t for t in ids if not self.is_ext_top(t)}
        ids -= gone
        return sorted(ids)

    def is_ext_top(self, node_id: Optional[int]) -> bool:
        if node_id is None or node_id <= 0:
            return False
        node = self.db.get_node(node_id)
        if node is None or not node.sync_flags & SyncFlag.EXT:
            return False
        fs = self.db.get_fs_item(node_id)
        return fs is not None and bool(fs.fs_flags & FSFlag.TOP) and os.path.isabs(fs.fs_name)

    def ext_top_of(self, node_id: Optional[int]) -> Optional[int]:
        """The custom-location top a node is in (itself included), or None."""
        if node_id is None:
            return None
        top = self.top_of(node_id)
        return top if self.is_ext_top(top) else None

    def ext_title(self, top: int) -> str:
        cl = self.db.get_cl_item(top)
        return cl.cl_name if cl is not None else str(top)

    def ext_tops_under(self, node_id: int) -> List[int]:
        """Custom-location tops at or below a node in the cloud tree."""
        out = []
        for t in self.ext_tops():
            cur: Optional[int] = t
            for _ in range(10000):
                if cur is None:
                    break
                if cur == node_id:
                    out.append(t)
                    break
                n = self.db.get_node(cur)
                cur = n.parent_id if n is not None else None
        return out

    # -- setting one up ---------------------------------------------------------------------

    @property
    def ext_adopting(self) -> Set[int]:
        """Custom-location tops whose comparison pass (ext_adopt.py) has not
        finished: no work runs in them and their cloud changes wait."""
        d = self.__dict__.get("_ext_adopting")
        if d is None:
            d = self.__dict__["_ext_adopting"] = set()
        return d

    def ext_needs_adoption(self, top: int) -> bool:
        return bool(self.db.get_sync_pref(adopt_key(top), False))

    async def add_ext_top(self, node_id: int, target: Path, mode: str = MODE_TWO_WAY) -> Dict[str, Any]:
        """Sync the unsynced My Drive folder `node_id` into `target` (the
        caller validated it against every base folder and custom location).
        The folder is created if needed; a folder that holds files is
        adopted (ext_adopt.py). It is recorded as a top (TOP row, flags
        `<mode_flag>|EXT`, everything below `<mode_flag>`, in one transaction)
        with the adoption marker, then watched and compared in the background;
        it goes live when the comparison has finished."""
        db = self.db
        node = db.get_node(node_id)
        cl = db.get_cl_item(node_id)
        if node is None or cl is None or node_id <= 0:
            raise ExtTopError(f"Node {node_id} not found")
        if cl.cl_type != CloudItemType.FOLDER.value:
            raise ExtTopError("Only folders can be synced to a custom location")
        if self.ext_top_of(node_id) is not None or self.top_of(node_id) != SpecialRootID.MAIN.value:
            raise ExtTopError("Only folders in My Drive can be synced to a custom location")
        if db.get_fs_item(node_id) is not None or int(db.effective_flags(node_id)) != 0:
            raise ExtTopError("Only unsynced folders can be synced to a custom location.")
        if self._subtree_has_fs(node_id):  # reconcile.py
            raise ExtTopError("This folder still has local copies in My Drive (an unsync that has not "
                              "finished); try again when it has")
        target = Path(os.path.abspath(str(target)))
        if target.is_symlink() or (os.path.lexists(target) and not target.is_dir()):
            raise ExtTopError(f"{target} exists and is not a folder")
        from .tops import Made, make_dir, make_parents, remove_made
        made: List[Made] = []
        if not target.is_dir():
            made = make_parents(target)
            try:
                made.append(make_dir(target))
            except OSError:
                remove_made(made)
                raise
        try:
            real = target.resolve()
            with os.scandir(real) as it:
                populated = any(True for _ in it)
            st = real.stat()
        except OSError:
            remove_made(made)  # nothing was recorded: what was made goes
            raise
        base_flag = _mode_to_flag(mode)
        commits: Dict[int, SyncFlag] = {}
        stack = [node_id]
        while stack:
            for child in db.get_node_children(stack.pop()):
                if db.get_cl_item(child.node_id) is None:
                    continue
                commits[child.node_id] = base_flag
                stack.append(child.node_id)
        # The marker first: rows without it would go live with no comparison.
        db.set_sync_pref(adopt_key(node_id), True)
        db.add_ext_top(node_id, FSItem(node_id=node_id, fs_name=str(real), fs_type=FSItemType.DIR.value,
                                       fs_mtime=st.st_mtime, fs_size=0, fs_ino=fs_ino(st), fs_flags=FSFlag.TOP),
                       base_flag | SyncFlag.EXT, commits)
        self.__dict__.pop("_ext_ids", None)
        self.ext_adopting.add(node_id)  # held until its comparison has finished
        logger.info("Syncing %s to the custom location %s (%s)%s", cl.cl_name, real, mode,
                    " (it holds files: they are compared with Drive first)" if populated else "")
        if not self.fswatcher.add_synced_root(real, top_node_id=node_id):
            # Refused by the watcher: undone.
            self.unsync_subtree_rows(node_id)
            db.delete_sync_pref(adopt_key(node_id))
            self.ext_adopting.discard(node_id)
            self.__dict__.pop("_ext_ids", None)
            remove_made(made)
            raise ExtTopError(f"{real} cannot be watched; nothing was changed")
        self.ext_halted.discard(node_id)
        self.start_ext_adoption(node_id)
        return {"node_id": node_id, "path": str(real), "adopting": True}

    def start_ext_adoption(self, top: int) -> None:
        """The comparison pass of a custom location (ext_adopt.py), in the
        background (it reads every file it compares: minutes for a large
        folder). Counted as pending work while it runs. One at a time per
        location."""
        tasks: Dict[int, asyncio.Task] = self.__dict__.setdefault("_ext_adopt_tasks", {})
        running = tasks.get(top)
        if running is not None and not running.done():
            return
        self.ext_adopting.add(top)
        self._busy += 1

        async def run() -> None:
            try:
                await run_ext_adoption(self, top)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Adopting the custom location %s failed", self.top_base_path(top))
            finally:
                # A pass that finished took the location out of the set
                # itself (ext_adopt.py); one that stopped early (a rejected
                # login, an error) keeps it held until the next mount
                # compares again.
                if not self.is_ext_top(top):
                    self.ext_adopting.discard(top)
                self._busy -= 1
                if tasks.get(top) is task:
                    tasks.pop(top, None)

        task = asyncio.ensure_future(run())
        tasks[top] = task

    async def ext_go_live(self, top: int) -> None:
        """After the comparison: a scan pass (local-only items are uploaded,
        each matched again before anything is created), then a cloud
        refresh (cloud-only items are downloaded), then the cloud changes
        that waited."""
        await self.scan_and_wait(top)
        self.get_changer_work(top, is_dir=True).new_op(CloudRefresh(recursive=True))
        self.replay_ext_deferred()

    # -- mounting -----------------------------------------------------------------------------

    # -- unsync and cloud delete ----------------------------------------------------------------

    def _detach_ext(self, top: int) -> Optional[Path]:
        base = self.top_base_path(top)
        if base is not None:
            try:
                self.fswatcher.remove_synced_root(base)
            except Exception:
                logger.debug("Unwatching %s failed", base, exc_info=True)
            for lost in list(getattr(self.fswatcher, "_lost", {}) or {}):
                if Path(lost) == base.resolve() or Path(lost) == base:
                    self.fswatcher.forget_lost(lost)
        for nid in list(self.deletion_tracker._by_node_id):
            if self.top_of(nid) == top:
                self.deletion_tracker.untrack(nid)
        for nid, wk in list(self.changer_works.items()):
            if self.top_of(nid) == top:
                for sub in wk._subs.get_all():
                    sub.cancel()
        self.cancel_downloads_under(top)
        self.ext_halted.discard(top)
        task = self.__dict__.get("_ext_adopt_tasks", {}).pop(top, None)
        if task is not None and not task.done():
            task.cancel()
        self.ext_adopting.discard(top)
        self.db.delete_sync_pref(adopt_key(top))
        return base

    def unsync_ext_top(self, top: int, reason: str = "") -> Optional[Path]:
        """Stop syncing a custom location, DB only: the local folder and all
        its content stay as they are, nothing changes in the cloud, and the
        cloud rows stay (the folder can be chosen again)."""
        if not self.is_ext_top(top):
            return None
        name = self.ext_title(top)
        base = self._detach_ext(top)
        self.unsync_subtree_rows(top)
        if base is not None:
            for kind in ("MISSING_ORIGIN", "TOP_FOLDER_CONTENT_DELETION", "TRASH_UNAVAILABLE"):
                self._dismiss_notices(kind, base)
        logger.info("Custom location %s of %s is no longer synced%s; the local folder and its content are kept "
                    "and nothing was changed in the cloud", base, name, f" ({reason})" if reason else "")
        return base

    def ext_cloud_gone(self, top: int) -> None:
        """The cloud folder of a custom location is gone (deleted, trashed,
        or trashed with a folder above it): the custom location stops being
        synced with a notice. The local folder and its content are kept;
        nothing local is trashed."""
        if not self.is_ext_top(top):
            return
        name = self.ext_title(top)
        cl = self.db.get_cl_item(top)
        base = self._detach_ext(top)
        # Its cached resource goes too (as trashed), or a refresh of a synced
        # folder above it would take it for a live child and bring it down.
        self.forget_removed(top, {"id": cl.cl_id, "trashed": True} if cl is not None else None)
        if base is not None:
            for kind in ("MISSING_ORIGIN", "TOP_FOLDER_CONTENT_DELETION", "TRASH_UNAVAILABLE"):
                self._dismiss_notices(kind, base)
        self.add_notice_once(EXT_GONE_NOTICE,
                             f"The folder {name} was deleted in Google Drive. Its custom location {base} is no "
                             f"longer synced; its local content was kept.", base, None)
        logger.warning("Cloud folder %s of the custom location %s is gone: no longer synced, local content kept",
                       name, base)

    async def _ext_alive(self, top: int) -> bool:
        """files.get on the cloud folder of a custom location: False when it
        is gone or trashed (itself or with a folder above it)."""
        cl = self.db.get_cl_item(top)
        if cl is None or not cl.cl_id:
            return False
        try:
            f = await self.client.get_file(cl.cl_id)
        except NotFoundError:
            return False
        return bool(f) and not f.get("trashed")

    def _ext_check(self, top: int) -> "asyncio.Future[bool]":
        checks: Dict[int, asyncio.Future] = self.__dict__.setdefault("_ext_checks", {})
        fut = checks.get(top)
        if fut is not None and not fut.done():
            return fut

        async def run() -> bool:
            self._busy += 1
            try:
                alive = await self._ext_alive(top)
                if not alive:
                    self.ext_cloud_gone(top)
                return alive
            finally:
                self._busy -= 1
                if checks.get(top) is fut_holder[0]:
                    checks.pop(top, None)

        fut_holder: List[Any] = [None]
        fut = asyncio.ensure_future(run())
        fut_holder[0] = fut
        checks[top] = fut
        return fut

    # -- cloud changes ------------------------------------------------------------------------

    def ext_cloud_hook(self, u: Any, handler: Any) -> bool:
        """HandleCloudUpdates._dispatch, before anything else. Returns True
        when the update was handled here:
        - an update of an item in a halted custom location waits (replayed
          when it is mounted again);
        - a removal of a custom-location folder, or of an item in one, is
          checked first: is the custom location's cloud folder still there?
          Gone: it is halted (ext_cloud_gone) and nothing local is removed.
          There: an item inside is removed as usual;
        - a removal of a folder above custom locations checks each of them
          the same way (and goes on as usual for the folder itself);
        - a rename or move of a custom-location folder changes only its
          cloud row."""
        if getattr(u, "_ext_ok", False) or isinstance(u, (int, str)):
            return False
        db = self.db
        if not self.ext_halted and not self.ext_adopting and not self.ext_tops():
            return False
        if isinstance(u, NodeAdd):
            anchor = u.parent_id
        else:
            anchor = u.node_id
        top = self.ext_top_of(anchor) if anchor is not None and db.get_node(anchor) is not None else None
        if top is not None and (top in self.ext_halted or top in self.ext_adopting):
            # Halted, or being compared (ext_adopt.py): it waits, and is
            # replayed when the location is mounted or goes live.
            handler.deferred.append(u)
            return True
        if isinstance(u, NodeRemove):
            if top is None:
                # A folder above custom locations: its removal waits until
                # each of them is checked (halted if gone with it), so the
                # rows below it are never removed while one is mounted.
                below = self.ext_tops_under(u.node_id)
                if not below:
                    return False
                futs = [self._ext_check(t) for t in below]
                fired = [False]

                def after(_f: Any) -> None:
                    if not fired[0] and all(f.done() for f in futs):
                        fired[0] = True
                        u._ext_ok = True
                        try:
                            handler._dispatch(u)
                        except Exception:
                            logger.exception("While handling %r", u)

                for f in futs:
                    f.add_done_callback(after)
                return True
            fut = self._ext_check(top)
            if u.node_id == top:
                return True

            def again(f: "asyncio.Future[bool]") -> None:
                if f.cancelled() or f.exception() is not None or not f.result():
                    return
                u._ext_ok = True
                try:
                    handler._dispatch(u)
                except Exception:
                    logger.exception("While handling %r", u)

            fut.add_done_callback(again)
            return True
        if isinstance(u, NodeUpdate) and top is not None and u.node_id == top:
            latest = self.latest_cloud_item(top)
            node = db.get_node(top)
            if latest is None or node is None:
                return True
            new_parent = u.parent_id if u.parent_id is not None else node.parent_id
            db.update_synced_item(node_id=top, node={"parent_id": new_parent},
                                  cl={"cl_name": latest.cl_name, "cl_mtime": latest.cl_mtime})
            logger.info("Cloud folder of the custom location %s is now %s; the local folder keeps its path",
                        self.top_base_path(top), latest.cl_name)
            return True
        return False

    def replay_ext_deferred(self) -> None:
        h = self.handle_cloud_updates
        if h.deferred and not (self.is_paused or self.suspended or self.guarded):
            asyncio.ensure_future(h.replay_deferred())

    # -- declarative config.yaml reconciler ----------------------------------------------------

    def resolve_drive_folder(self, drive_path: str) -> Optional[int]:
        """Resolve a `folders` `remote` value (`id:<cl_id>` or slash-separated
        path under My Drive) to a folder node_id. Returns None and posts a
        notice if missing, trashed, not a folder, or ambiguous. Never creates
        in Drive."""
        db = self.db
        raw = drive_path.strip()
        if raw.startswith("id:"):
            cl_id = raw[3:].strip()
            node = db.get_node_by_cl_id(cl_id)
            cl = db.get_cl_item(node.node_id) if node is not None else None
            if cl is None:
                if self._retry_mapping_lookup:
                    return None
                logger.warning("config.yaml folder %r was not found in My Drive; skipping", drive_path)
                self.add_notice_once(
                    "MISSING_ORIGIN",
                    f"Configured Drive folder {drive_path} was not found. It was not created.",
                    drive_path, None, options=["DISMISS"])
                return None
            if cl.cl_type != CloudItemType.FOLDER.value:
                logger.warning("config.yaml item %r is not a folder; skipping", drive_path)
                self.add_notice_once(
                    "CONFIG_ERROR",
                    f"Configured Drive item {drive_path} is not a folder and cannot be synced.",
                    drive_path, cl.node_id, options=["DISMISS"])
                return None
            # A mapping is its own local top, but still has a Drive parent.
            if not self._in_my_drive(cl.node_id):
                logger.warning("config.yaml folder %r is not inside My Drive; skipping", drive_path)
                self.add_notice_once(
                    "CONFIG_ERROR",
                    f"Configured Drive folder {drive_path} is not inside My Drive.",
                    drive_path, cl.node_id, options=["DISMISS"])
                return None
            return cl.node_id

        parts = [p for p in raw.strip("/").split("/") if p]
        if not parts:
            logger.warning("config.yaml folder path %r is empty; skipping", drive_path)
            return None
        cur = SpecialRootID.MAIN.value
        for part in parts:
            matches = [
                cid for cid, cl in db.get_cl_children(cur).items()
                if cl.cl_name == part and cl.cl_type == CloudItemType.FOLDER.value
            ]
            if not matches:
                if self._retry_mapping_lookup:
                    return None
                logger.warning("config.yaml folder %r was not found in My Drive; skipping", drive_path)
                self.add_notice_once(
                    "MISSING_ORIGIN",
                    f"Configured Drive folder {drive_path} was not found in My Drive. It was not created.",
                    drive_path, None, options=["DISMISS"])
                return None
            if len(matches) > 1:
                logger.warning("config.yaml folder %r is ambiguous (%d matches); use id:<drive_id>",
                               drive_path, len(matches))
                self.add_notice_once(
                    "CONFIG_ERROR",
                    f"Configured Drive folder {drive_path} matches {len(matches)} folders. Use id:<drive_id>.",
                    drive_path, None, options=["DISMISS"])
                return None
            cur = matches[0]
        return cur

    async def reconcile_config_folders(self, cfg: Any) -> None:
        """Apply `ignore` and reconcile `folders` from config.yaml
        against the DB before mounting mapped folders."""
        if cfg is None:
            return
        # Apply ignore patterns from config.yaml as the single source of truth.
        rules = list(getattr(cfg, "ignore", None) or [])
        rules_text = "\n".join(rules)
        self.db.set_ignore_rules(rules_text)
        self.ignore_matcher.update_rules(rules_text)

        folders: Dict[str, Path] = getattr(cfg, "folders", None) or {}
        mode_lookup = getattr(cfg, "folder_mode", None)
        desired: Dict[int, tuple] = {}
        for drive_path, local_path in folders.items():
            nid = self.resolve_drive_folder(drive_path)
            if nid is None:
                continue
            mode = mode_lookup(drive_path) if callable(mode_lookup) else MODE_TWO_WAY
            desired[nid] = (local_path, mode)

        # Detach any previously mapped folder removed from config.yaml (DB-only; local files stay).
        for top in list(self.ext_tops()):
            if top not in desired:
                self.unsync_ext_top(top, "removed from config.yaml")

        # Add new mappings, apply mode changes, or re-adopt ones whose local path changed.
        for notice in self.db.list_notices():
            if notice.error_type == "STORAGE_UNAVAILABLE":
                self.db.dismiss_notice(notice.notice_id)
        self._pending_mappings.clear()
        for nid, (target, mode) in desired.items():
            target_real = Path(os.path.realpath(str(target)))
            if self.is_ext_top(nid):
                cur_base = self.top_base_path(nid)
                cur_real = Path(os.path.realpath(str(cur_base))) if cur_base is not None else None
                if cur_real == target_real:
                    self._apply_ext_mode_change(nid, mode)
                    continue
                self.unsync_ext_top(nid, "local path changed in config.yaml")
            self._pending_mappings[nid] = (target, mode)
        await self.retry_pending_mappings()

    async def retry_pending_mappings(self) -> None:
        """A first-time mapping has no local database row for the watcher to retry."""
        for nid, (target, mode) in list(self._pending_mappings.items()):
            try:
                require_trash(target)
                await self.add_ext_top(nid, target, mode=mode)
            except OSError as exc:
                self.add_notice_once("STORAGE_UNAVAILABLE", f"Waiting for {target}. {exc}", target, nid)
                continue
            except ExtTopError as exc:
                logger.warning("Could not map Drive node %s to %s: %s", nid, target, exc)
                self.add_notice_once("CONFIG_ERROR", f"Could not sync Drive folder to {target}: {exc}",
                                     str(target), nid, options=["DISMISS"])
            self._dismiss_notices("STORAGE_UNAVAILABLE", target)
            self._pending_mappings.pop(nid)

    def _apply_ext_mode_change(self, top: int, mode: str) -> None:
        """Update sync flags on an existing mapped folder and its tracked
        subtree when its configured mode changes in config.yaml."""
        db = self.db
        node = db.get_node(top)
        if node is None:
            return
        desired_flag = _mode_to_flag(mode)
        cur_flag = SyncFlag(int(node.sync_flags) & int(SyncFlag.SYNCED))
        if cur_flag == desired_flag:
            return
        old_mode = _flag_to_mode(cur_flag)
        commits: Dict[int, SyncFlag] = {top: desired_flag | SyncFlag.EXT}
        stack = [top]
        while stack:
            for child in db.get_node_children(stack.pop()):
                if child.sync_flags & SyncFlag.EXT:
                    continue
                if db.get_fs_item(child.node_id) is not None or int(child.sync_flags) != 0:
                    commits[child.node_id] = desired_flag
                stack.append(child.node_id)
        db.stage_sync_choices({}, commits)
        if desired_flag == SyncFlag.DOWNLOAD:
            self.stop_uploads_under(top)
        elif desired_flag == SyncFlag.UPLOAD:
            self.cancel_downloads_under(top)
        logger.info("Mapped folder %s switched mode from %s to %s", self.top_base_path(top), old_mode, mode)
        if self.started and not self.ext_needs_adoption(top) and not self.top_halted(top):
            asyncio.ensure_future(self.ext_go_live(top))
