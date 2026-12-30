"""The account context: all sync state, workers and loops for one account.
Its methods live in the mixins of the other modules of this package; this
module keeps the state, the changer-work registry and the DB record helpers.
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Set, Tuple, Union

from ..core.config import MAX_CONCURRENCY, get_timings, read_app_setting
from ..core.db import AccountSyncDB
from .fswatcher import DeletionTracker, LocalFSWatcher, MoveTracker
from ..drive.client import GDClient
from ..core.ignore import IgnoreMatcher, sanitize_fs_name, truncate_utf8_name
from ..core.models import (
    Account,
    CloudItem,
    CloudItemType,
    FSFlag,
    FSItem,
    FSItemType,
    LocalAdd,
    LocalDelete,
    LocalModify,
    LocalMove,
    LocalRefresh,
    ProgressItem,
    SpecialRootID,
    SyncFlag,
)
from ..drive.poller import CloudChangePoller, cloud_item_from_file, is_stale, resource_from_file

from .adoption import AdoptionMixin
from .base_watch import BaseWatchMixin
from .base import HOLD_PREFIX, LMOVE_PREFIX, REFRESHER_WORKERS, _is_dir_node, is_vacated_name, logger
from .boot import BootMixin
from .changers import ChangeSyncedGDDir, ChangeSyncedReg, NoWork
from .choices import ChoicesMixin
from .cloud_to_local import CloudToLocalMixin
from .cloud_updates import CloudUpdatesMixin, HandleCloudUpdates
from .conflicts import ConflictResolver, ConflictsMixin
from .error_notices import ErrorNoticesMixin
from .fsops import fs_differs, fs_ino, is_tracked_inode
from .gdocs import get_link_extension
from .inflight import AddsInFlight, FifoSemaphore
from .local_events import HandleFSEvents, LocalEventsMixin
from .local_to_cloud import LocalToCloudMixin
from .oneway import OneWayMixin
from .reconcile import ListingMixin
from .scan_identity import ScanIdentityMixin
from .tops import TopsMixin

if TYPE_CHECKING:
    from .changers import ChangeSyncedItem
    from .cloud_to_local import AddLocalItem


class AccountSyncContext(
        ConflictsMixin,
        LocalToCloudMixin,
        CloudToLocalMixin,
        ListingMixin,
        CloudUpdatesMixin,
        LocalEventsMixin,
        ScanIdentityMixin,
        AdoptionMixin,
        TopsMixin,
        BootMixin,
        ChoicesMixin,
        OneWayMixin,
        BaseWatchMixin,
        ErrorNoticesMixin,
):
    """All sync state, workers and loops for one account."""

    def __init__(
        self,
        account: Account,
        client: GDClient,
        db: AccountSyncDB,
        root_path: Optional[Union[str, Path]] = None,
    ) -> None:
        self.account = account
        self.client = client
        self.db = db
        resolved_root = Path(root_path).expanduser().resolve() if root_path else Path.home() / "Google Drive"
        self.root_path = resolved_root

        self.transfer_semaphore = FifoSemaphore(MAX_CONCURRENCY)  # inflight.py: O(1) cancels
        self.dir_semaphore = FifoSemaphore(12)
        # Refresher workers: at most this many folder listings at a time.
        self.refresh_semaphore = asyncio.Semaphore(REFRESHER_WORKERS)
        # Name lookups in the cloud before an add (adoption.py): at most this
        # many at a time, so thousands of new files do not queue thousands of
        # requests in the HTTP pool (whose queue handling is quadratic).
        self.match_semaphore = FifoSemaphore(12)

        self.ignore_matcher = IgnoreMatcher(rules_text=self.db.get_ignore_rules(), db=self.db)
        # App settings (settings.db), read at decision time; the engine binds
        # it to its settings DB (config.APP_SETTING_DEFAULTS otherwise).
        self.app_setting: Callable[[str], Any] = lambda key: read_app_setting(None, key)
        self.deletion_tracker = DeletionTracker()
        self.move_tracker = MoveTracker()
        self._fs_generation = 0
        self._uidx: Optional[Tuple[Any, Dict[str, Path]]] = None

        self.changer_works: Dict[int, ChangeSyncedItem] = {}
        self.active_transfers: Dict[Any, ProgressItem] = {}
        self.progress_listeners: List[Callable[[ProgressItem], None]] = []

        self.handle_cloud_updates = HandleCloudUpdates(self)
        self.handle_fs_events = HandleFSEvents(self)
        self.poller = CloudChangePoller(client=self.client, db=self.db, callback=self._on_cloud_updates,
                                        resync_callback=self._on_cloud_resync)
        self.fswatcher = LocalFSWatcher(db=self.db, ignore_matcher=self.ignore_matcher,
                                        deletion_tracker=self.deletion_tracker, move_tracker=self.move_tracker,
                                        on_event=self._on_fs_event)
        self.client.on_auth_failure = self._on_auth_failed
        self.client.on_resource_refresh = self._on_download_resource_refresh

        self.is_paused = False
        self.suspended = False
        # Set when the empty-base-folder guard trips: nothing is applied locally
        # (no downloads into the empty folder, which would disarm the guard for
        # the next scan) and cloud updates are deferred until RETRY passes it.
        self.guarded = False
        # Local events are dropped until the start-up scan begins (the scan
        # covers everything that happened before it).
        self.ready = True
        self.state = "created"
        self.started = False
        self._busy = 0
        self._start_lock: Optional[asyncio.Lock] = None
        # Folders whose cloud listing was taken by THIS process. Only those are
        # trusted for name matches: a listing from before a crash cannot know
        # about uploads that finished after it.
        self._session_listed: Dict[str, float] = {}
        # Running AddLocalItem works by the node they bring down.
        self.downloads: Dict[int, List["AddLocalItem"]] = {}
        # New local items being created or uploaded, by their current path:
        # a rename or move of one of them is followed by that work.
        self.adds_in_flight: AddsInFlight = AddsInFlight()
        self._reapply_task: Optional[asyncio.Task] = None
        self._holds_task: Optional[asyncio.Task] = None
        self._reapply_soon = False
        # Scan passes (scan_identity): tops whose root pass is requested and
        # waiting, and per top the passes in a row that raced with changes.
        self._root_scan_pending: Set[int] = set()
        self._stale_passes: Dict[int, int] = {}
        self.on_account_extras: Optional[Callable[[str, Dict[str, Any]], None]] = None
        # Nodes whose edit/edit conflict the user answered KEEP_LOCAL, each
        # bound to the cloud checksum that conflict was recorded against:
        # the next upload overwrites that cloud edit instead of asking
        # again, and a later cloud edit (another checksum) is asked again.
        self.keep_local_chosen: Dict[int, Optional[str]] = {}
        # The cloud checksum each edit/edit conflict of this run was
        # recorded against (in memory; a conflict from an earlier run falls
        # back to the newest known cloud metadata when answered).
        self._conflict_cloud_md5: Dict[int, Optional[str]] = {}
        # Delete/edit conflicts (LOCAL_DELETE_CLOUD_EDIT, conflicts.py): the
        # cloud state each was recorded against, and the user's answers
        # waiting for their RemoveCloudItem (in memory, like the above).
        self._delete_conflict_cloud: Dict[int, Tuple[Optional[str], int]] = {}
        self.delete_answers: Dict[int, Tuple[str, Optional[Tuple[Optional[str], int]]]] = {}
        self._config_dir: Optional[Path] = None
        self._retry_mapping_lookup = False
        self._pending_mappings: Dict[int, tuple[Path, str]] = {}
        self.yaml_config: Any = None

    # -- small helpers -----------------------------------------------------------------

    @property
    def conflict_resolver(self) -> ConflictResolver:
        """Read from sync_prefs on every use, so a change made through IPC
        (another connection) applies at once."""
        return ConflictResolver(self.db.get_conflict_resolution())

    def _ensure_root_fs_item(self) -> None:
        # Virtual DB-only My Drive root: never recorded on disk.
        return

    def notify_progress(self, item: ProgressItem) -> None:
        for cb in self.progress_listeners:
            try:
                cb(item)
            except Exception as exc:
                logger.debug("Progress listener failed: %s", exc)

    def progress_cb(self, prog: ProgressItem) -> Callable[[int, int], None]:
        def _cb(curr: int, total: int) -> None:
            prog.transferred_bytes = curr
            prog.total_bytes = total
            self.notify_progress(prog)
        return _cb

    def get_changer_work(self, node_id: int, is_dir: bool = False, force: bool = False) -> "ChangeSyncedItem":
        """The node's changer work, created on demand
        from its local row: none (a NoWork that drops every operation) when
        the node or any folder above it has no local row, since operations
        apply only to items on disk. The class follows the local row's type,
        and a work is released as soon as it has nothing running, so it is
        re-typed if the item changed type. `is_dir`
        is only a hint for `force`, which builds a work without a local row."""
        existing = self.changer_works.get(node_id)
        if existing is not None:
            return existing
        if self.base_missing and self.top_of(node_id) == SpecialRootID.MAIN.value:
            # the tree is paused (base folder
            # missing); what is dropped here is re-derived when it is back.
            return NoWork(node_id, self)
        if self.__dict__.get("_ext_halted") and self.top_of(node_id) in self._ext_halted:
            # A custom location halted by its guard (ext_tops.py): nothing
            # runs in it; its mount re-derives what was dropped.
            return NoWork(node_id, self)
        if self.__dict__.get("_ext_adopting") and self.top_of(node_id) in self._ext_adopting:
            # A custom location being compared with Drive (ext_adopt.py):
            # nothing runs in it until the comparison has finished; going
            # live re-derives what was dropped (a scan, a cloud refresh).
            return NoWork(node_id, self)
        fs = self.db.get_fs_item(node_id)
        if fs is None and not force:
            return NoWork(node_id, self)
        if fs is not None and not force and not self._on_disk_chain(node_id):
            return NoWork(node_id, self)
        if fs is not None:
            dir_like = fs.fs_type == FSItemType.DIR.value
        else:
            dir_like = is_dir or _is_dir_node(self.db, node_id)
        # Registered by its first operation (new_op), released when idle.
        return ChangeSyncedGDDir(node_id, self) if dir_like else ChangeSyncedReg(node_id, self)

    def _on_disk_chain(self, node_id: int) -> bool:
        """Every folder from the node up to its top has a local row."""
        cur: Optional[int] = node_id
        for _ in range(1000):
            node = self.db.get_node(cur) if cur is not None else None
            if node is None or self.db.get_fs_item(cur) is None:
                return False
            if node.parent_id is None or node.sync_flags & SyncFlag.EXT:
                return True
            cur = node.parent_id
        return False

    def release_changer_work(self, worker: "ChangeSyncedItem") -> None:
        if self.changer_works.get(worker.synced_id) is worker and not len(worker._subs):
            del self.changer_works[worker.synced_id]

    def pending_works(self) -> int:
        """Everything that will still change something without a new event:
        running works (retries waiting on their backoff included), requested
        scan passes and re-scans, and what the watcher holds for a moment
        before it becomes an operation (deletes waiting for their delay,
        renames waiting for their pair, new files settling, a re-apply
        soon). Idle (status, headless) means this is 0. While paused or
        suspended what the watcher holds is dropped when it fires (resume
        scans instead), so it is not counted."""
        fw = self.fswatcher
        held = 0
        if not (self.is_paused or self.suspended):
            held = (len(self.deletion_tracker._by_node_id) + len(getattr(fw, "_pending_moves", ()))
                    + len(getattr(fw, "_pending_creates", ())) + int(bool(self._reapply_soon)))
        return sum(len(w._subs) for w in self.changer_works.values()) + self._busy + held

    def get_fs_path(self, node_id: Optional[int]) -> Optional[str]:
        """Local path of a node, or None if it or any ancestor has no local row."""
        if node_id is None or node_id == SpecialRootID.MAIN.value:
            return str(self.root_path)
        segments: List[str] = []
        curr_id: Optional[int] = node_id
        guard = 0
        while curr_id is not None and curr_id != SpecialRootID.MAIN.value:
            guard += 1
            if curr_id < 0 and guard <= 1000:
                # Another top (Shared drives, Shared with me): its TOP row
                # holds the absolute path of its base folder.
                base = self.top_base_path(curr_id)
                if base is None:
                    return None
                segments.reverse()
                return str(base.joinpath(*segments))
            if guard > 1000 or curr_id < 0:
                return None
            fs_item = self.db.get_fs_item(curr_id)
            node = self.db.get_node(curr_id)
            if not fs_item or not node:
                return None
            if fs_item.fs_flags & FSFlag.TOP and os.path.isabs(fs_item.fs_name):
                # A custom-location top (EXT): its TOP row holds its own
                # absolute path, whatever its cloud parent is.
                segments.reverse()
                return str(Path(fs_item.fs_name).joinpath(*segments))
            segments.append(fs_item.fs_name)
            curr_id = node.parent_id
        if curr_id is None:
            return None
        segments.reverse()
        return str(self.root_path.joinpath(*segments))

    def top_of(self, node_id: Optional[int]) -> int:
        """The top (My Drive, Shared drives, Shared with me, ...) a node is
        in: the node without a parent at the end of its chain. My Drive when
        the chain is broken or unknown."""
        cur: Optional[int] = node_id
        for _ in range(1000):
            if cur is None:
                break
            node = self.db.get_node(cur)
            if node is None:
                break
            if node.parent_id is None or node.sync_flags & SyncFlag.EXT:
                return cur  # (EXT: a custom-location folder is a top of its own)
            cur = node.parent_id
        return SpecialRootID.MAIN.value

    def mounted_tops(self) -> List[int]:
        """The tops whose base folder is watched (My Drive first)."""
        tops = [SpecialRootID.MAIN.value]
        for top in sorted(set(self.fswatcher._base_paths.values()), reverse=True):
            if top not in tops and self.top_base_path(top) is not None:
                tops.append(top)
        return tops

    def top_of_path(self, path: Any) -> Optional[Tuple[int, Path]]:
        """The top whose base folder holds `path` (or is it), with that base
        folder; None outside every base folder."""
        p = Path(os.path.abspath(str(path)))
        for top in self.mounted_tops():
            base = self.top_base_path(top)
            if base is not None and (p == base or base in p.parents):
                return top, base
        return None

    def cloud_id_of(self, node_id: Optional[int]) -> Optional[str]:
        if node_id is None:
            return None
        cl = self.db.get_cl_item(node_id)
        return cl.cl_id if cl else None

    def latest_cloud_item(self, node_id: int) -> Optional[CloudItem]:
        """The newest known cloud metadata for a node (cache), else its cloud row."""
        cl = self.db.get_cl_item(node_id)
        if cl is None:
            return None
        res = self.db.get_cl_resource(cl.cl_id)
        if res is None:
            return cl
        return CloudItem(node_id=node_id, cl_id=res.cl_id, cl_name=res.cl_name, cl_type=res.cl_type,
                         cl_mtime=res.cl_mtime, cl_size=res.cl_size, cl_mime_type=res.cl_mime_type,
                         cl_checksum=res.cl_checksum)

    # -- KEEP_LOCAL answers to edit/edit conflicts ---------------------------------------

    @staticmethod
    def _norm_md5(checksum: Optional[str]) -> Optional[str]:
        return checksum.lower().removeprefix("md5:") if checksum else None

    def note_edit_conflict_cloud(self, node_id: int, cloud_checksum: Optional[str]) -> None:
        """Remember which cloud content an edit/edit conflict was recorded against."""
        self._conflict_cloud_md5[node_id] = self._norm_md5(cloud_checksum)

    def choose_keep_local(self, node_id: int) -> None:
        """The user answered KEEP_LOCAL: it covers only the cloud content
        that conflict was recorded against."""
        bound = self._conflict_cloud_md5.pop(node_id, None)
        if bound is None:
            latest = self.latest_cloud_item(node_id)
            bound = self._norm_md5(latest.cl_checksum if latest else None)
        self.keep_local_chosen[node_id] = bound

    def keep_local_applies(self, node_id: int, cloud_checksum: Optional[str]) -> bool:
        """Whether a KEEP_LOCAL answer covers the cloud content now seen.
        An answer for other cloud content is stale and is dropped."""
        if node_id not in self.keep_local_chosen:
            return False
        bound = self.keep_local_chosen[node_id]
        if bound is not None and bound == self._norm_md5(cloud_checksum):
            return True
        self.keep_local_chosen.pop(node_id, None)
        return False

    def local_name_for(self, cl: CloudItem, parent_dir: Path) -> str:
        name = cl.cl_name
        if cl.cl_type == CloudItemType.GOOGLE.value:
            ext = get_link_extension(cl.cl_mime_type or "")
            if not name.endswith(ext):
                name = f"{name}{ext}"
        return truncate_utf8_name(sanitize_fs_name(name, path=parent_dir))

    def record_fs(self, node_id: int, name: str, fs_type: FSItemType, st: os.stat_result) -> None:
        """Record the local state `st` of a node."""
        self.db.add_synced_item(node_id=node_id, fs_item=FSItem(
            node_id=node_id, fs_name=name, fs_type=fs_type.value, fs_mtime=st.st_mtime,
            fs_size=0 if fs_type == FSItemType.DIR else st.st_size, fs_ino=fs_ino(st)))
        self.relink_unsynced(node_id, fs_type)

    def record_cloud_write(self, node_id: int, res: Dict[str, Any]) -> None:
        """Store the response of our own write as the last-synced cloud state.
        The cached resource (Drive's current state, as the change feed keeps
        it) is replaced only if the cache does not hold a newer version: an
        answer can arrive after the feed has already brought a later change
        of the item (Drive moved it while our rename's answer was on its
        way). Writing the older answer over it lost that change: the item
        looked in place, and the move was never applied locally."""
        if not res.get("id"):
            return
        self.cache_cloud_write(res)
        self.db.add_synced_item(node_id=node_id, cl_item=cloud_item_from_file(node_id, res))

    def cache_cloud_write(self, res: Dict[str, Any]) -> None:
        """Cache a write response unless the change feed has already passed it."""
        if not is_stale(self.db, res):
            self.db.save_cl_resource(resource_from_file(res), parent_ids=list(res.get("parents") or []))

    def record_created(self, parent_id: int, res: Dict[str, Any]) -> int:
        """Record a folder/file we created; reuses a node the change feed made meanwhile."""
        existing = self.db.get_node_by_cl_id(res["id"])
        if existing is not None:
            node_id = existing.node_id
            if existing.parent_id != parent_id:
                self.db.update_synced_item(node_id=node_id, node={"parent_id": parent_id})
        else:
            flags = self.db.new_child_flags(parent_id) or SyncFlag.SYNCED
            node_id = self.db.add_node(parent_id=parent_id, sync_flags=flags)
        self.record_cloud_write(node_id, res)
        # No immediate poll: the response itself was recorded; only a
        # cloud removal triggers one.
        return node_id

    def forget_removed(self, node_id: int, res: Optional[Dict[str, Any]] = None) -> None:
        """We removed (trashed or unparented) this node's cloud item, or found
        it gone: drop the subtree's rows and their cached resources too. A
        cached resource left behind would look like a live cloud child to the
        next folder refresh, which would download it again; and if the token
        is re-taken after the trash (a rejected token), the feed never says
        it went. With the trash response, the item is cached as trashed with
        its new version, so a listing page fetched before the trash cannot
        bring it back either (is_stale)."""
        # One transaction for the whole subtree.
        cl_ids = self.db.forget_subtree(node_id, (LMOVE_PREFIX, HOLD_PREFIX))
        top = cl_ids[0] if cl_ids else None
        if top is None:
            return
        self.db.delete_cl_refresh(top)
        gone = bool(res and res.get("id") == top and (res.get("trashed")
                                                      or not res.get("parents")))
        if gone and res is not None:
            self.db.delete_cl_resource(top)
            row = dict(res)
            row["trashed"] = True
            self.db.save_cl_resource(resource_from_file(row), parent_ids=[])
        else:
            # Unparented from this folder only (no trash right), or no answer:
            # forget it; the feed or a listing brings back what is still there.
            self.db.delete_cl_resource(top)

    def record_local_move(self, node_id: int, new_parent_id: int, new_name: str, path: Path,
                          readd_old: bool = False) -> None:
        """The watcher saw a synced item renamed or moved (to `path`). Record
        the new local place in the DB at once, so every later lookup by path
        (more events for it or for anything below it, work about to run)
        resolves to this node, and keep where the cloud copy still is in a
        persisted marker until MoveCloudItem has moved it there too."""
        node = self.db.get_node(node_id)
        fs = self.db.get_fs_item(node_id)
        if node is None or fs is None:
            return
        pending = self.deletion_tracker.content_unverified
        if node.parent_id == new_parent_id and fs.fs_name == new_name:
            # Already recorded (our own rename, or moved back before we
            # looked). A file the watcher saw leave and come back at its own
            # place still has its content compared: its inode, size and
            # mtime say nothing about its bytes (issue #38).
            if fs.fs_type == FSItemType.REG.value and node_id in pending:
                self.get_changer_work(node_id).new_op(LocalModify())
            return
        if self._is_within(new_parent_id, node_id):
            return
        if self.oneway_gate_move(node_id, new_parent_id, new_name, path):
            pending.pop(node_id, None)
            return  # oneway.py: download-only, nothing changes in the cloud
        old_path = self.get_fs_path(node_id)
        old_parent, old_name = node.parent_id, fs.fs_name
        self._displace_at(new_parent_id, new_name, node_id, path)
        key = f"{LMOVE_PREFIX}{node_id}"
        if not isinstance(self.db.get_sync_pref(key), dict):
            self.db.set_sync_pref(key, {"parent": node.parent_id, "name": fs.fs_name})
        self.db.update_synced_item(node_id=node_id, node={"parent_id": new_parent_id}, fs={"fs_name": new_name})
        is_dir = fs.fs_type == FSItemType.DIR.value
        self.get_changer_work(node_id, is_dir=is_dir).new_op(LocalMove(name=new_name, moved_id=node_id))
        if (readd_old and old_path and old_parent is not None and not is_vacated_name(old_name)
                and Path(old_path) != path and self.ino_at(old_path) not in (None, fs.fs_ino)):
            # Found moved without the watcher (a scan, or an add that found
            # it): something new may sit at the name it left ("mv log.txt
            # log.1.txt; write log.txt", "mv A A.bak; mkdir A") with no event
            # of its own still to come. It is a new item, added as such.
            logger.info("%s took the place of synced item %s, which moved to %s; adding it", old_path, node_id, path)
            self.get_changer_work(old_parent, is_dir=True).new_op(LocalAdd(name=old_name, consider_move=True))
        if is_dir:
            # Anything changed in the folder just before or after the move
            # whose event could not be tied to it (a work that ran between
            # the change and the move found nothing at the old path): a
            # rescan of the folder once the events have settled finds it.
            self._schedule_rescan(node_id)
        else:
            try:
                st = os.lstat(path)
            except OSError:
                return
            # Only its own edit (same inode): whatever else is at that path
            # by now (it moved on and something new took the name) is not
            # this item's content; that item's own events add it.
            if fs.fs_ino and not is_tracked_inode(path, st, fs.fs_ino):
                return
            if fs_differs(st, fs, path) or node_id in pending:
                # (A file the watcher saw leave and come back as this item has
                # its content compared, whatever its size and mtime say.)
                self.get_changer_work(node_id).new_op(LocalModify())

    def _displace_at(self, parent_id: int, name: str, node_id: int, path: Path) -> None:
        """Synced item `node_id` is being recorded at `name`, where another
        synced item is still recorded ("rm -r B; mv A B" inside the delete
        delay, "mv A B" over an empty synced B, or a move found by a scan
        onto a replaced name). The item now at that place is the moved one,
        so the other is no longer there: take it out of the name (two rows
        at one path would leave two cloud items for one local item) and
        treat it as missing, which looks for it elsewhere before anything
        is removed from the cloud."""
        other = self.db.find_node_by_fs_name(parent_id, name)
        if other is None or other.node_id == node_id:
            return
        ofs = self.db.get_fs_item(other.node_id)
        if ofs is None or is_vacated_name(ofs.fs_name):
            return
        here = self.ino_at(path)
        if here is None or (ofs.fs_ino and here == ofs.fs_ino):
            return  # what is there is the other item: not ours to take
        logger.info("Synced item %s took the place of synced item %s at %s; the latter is gone from there",
                    node_id, other.node_id, path)
        self.deletion_tracker.untrack(other.node_id)
        self.vacate(other.node_id)
        self.get_changer_work(other.node_id, is_dir=ofs.fs_type == FSItemType.DIR.value).new_op(
            LocalDelete(missing_file=True))

    def _schedule_rescan(self, node_id: int) -> None:
        delay = max(0.3, 3 * get_timings().move_pair_delay)

        def rescan() -> None:
            self._busy -= 1
            if self.db.get_fs_item(node_id) is not None:
                self.get_changer_work(node_id, is_dir=True).new_op(LocalRefresh())

        try:
            asyncio.get_running_loop().call_later(delay, rescan)
        except RuntimeError:
            return
        self._busy += 1  # pending work until it has run

    def drop_move_markers(self, node_id: int) -> None:
        """Forget pending local moves and holds of a subtree whose cloud
        items are gone. (A pending move OUT of that subtree loses the folder
        it names as its source when that folder's rows go: db.py
        `_unname_move_sources`, for every deletion of node rows.)"""
        stack = [node_id]
        while stack:
            nid = stack.pop()
            self.db.delete_sync_pref(f"{LMOVE_PREFIX}{nid}")
            self.db.delete_sync_pref(f"{HOLD_PREFIX}{nid}")
            stack.extend(n.node_id for n in self.db.get_node_children(nid))

    def requeue_local_moves(self) -> None:
        """Local renames and moves recorded but not yet applied in the cloud
        (a crash, an outage, a work that gave up): run them again."""
        for key, mk in list(self.db.list_sync_prefs(LMOVE_PREFIX).items()):
            try:
                nid = int(key[len(LMOVE_PREFIX):])
            except ValueError:
                self.db.delete_sync_pref(key)
                continue
            fs = self.db.get_fs_item(nid)
            if fs is None or self.db.get_cl_item(nid) is None:
                self.db.delete_sync_pref(key)
                continue
            if is_vacated_name(fs.fs_name):
                continue  # held: moved when its folder is synced (resolve_holds)
            src = mk.get("parent") if isinstance(mk, dict) else None
            if not self.top_live(self.top_of(nid)) or (src is not None and (self.db.get_node(src) is None
                                                                           or not self.top_live(self.top_of(src)))):
                # base_watch.py: the base folder it is in now, or the one it
                # left (the marker's parent: recording the move changed the
                # item's own parent), is halted or not mounted, or the folder
                # it left is not synced any more (its drive or shared item was
                # unsynced): nothing is sent. The record stays, and the item
                # stays where the user put it; the notice of that folder says
                # why it is not synced.
                continue
            w = self.get_changer_work(nid, is_dir=fs.fs_type == FSItemType.DIR.value)
            if w._subs.get(LocalMove) is None:
                w.new_op(LocalMove(name=fs.fs_name, moved_id=nid))
