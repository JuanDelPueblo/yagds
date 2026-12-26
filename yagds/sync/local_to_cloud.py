"""Local-to-cloud works: create or upload a new item, upload a modified
file (resumable sessions), remove and move cloud items.
"""

from __future__ import annotations

import asyncio
import mimetypes
import os
import stat as statmod
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Dict, List, Optional, Set, Tuple

from ..core.config import get_timings, get_upload_chunk_size, is_temp_download_file
from .fswatcher import are_mtimes_different
from ..core.ignore import post_symlink_notice
from ..drive.client import (
    AwareChunkedReader,
    BadRequestError,
    LocalFileModifiedError,
    NotFoundError,
    PermissionDeniedError,
    ServerError,
    StorageQuotaError,
    UploadSessionExpiredError,
    WriteRefused,
    md5_guarded,
    rfc3339,
)
from ..core.models import (
    CloudItem,
    CloudItemType,
    CloudModify,
    ConflictCase,
    ConflictResolution,
    FSItem,
    PENDING_ADOPTION_SIZE,
    FSItemType,
    LocalAdd,
    LocalDelete,
    LocalModify,
    LocalRefresh,
    ProgressItem,
    SyncFlag,
)
from ..drive.poller import (
    SPECIAL_PARENTS,
    cloud_item_from_file,
    outside_synced_area,
    parent_ids,
    resolve_parent_node,
    resource_from_file,
)

from .base import LMOVE_PREFIX, RetryLater, Work, _cl_row, _is_dir_node, escape_q, is_vacated_name, logger
from .fsops import fs_differs, fs_ino, fs_state, local_presence
from .gdlink_add import add_link_file
from .oneway import is_c2l
from .scan_plan import EXACT_MTIME
from .gdocs import LINK_FILE_EXTENSIONS, google_cloud_name, is_link_file_name, read_link_file

if TYPE_CHECKING:
    from .context import AccountSyncContext


def is_default_temp_name(name: str, is_dir: bool) -> bool:
    """A name a file manager gives a new item before the user names it
    (the Linux rules): such an item waits longer before
    it is added, as it is usually renamed at once."""
    return name.startswith("Untitled Folder") if is_dir else name.startswith("Untitled Document")


def _recorded_parent(ctx: "AccountSyncContext", key: str) -> Optional[int]:
    """The folder a recorded local move left (its record's parent), read
    when the move's guard is asked: a folder deleted in Drive meanwhile is
    no longer named (context.py `drop_move_markers`)."""
    mk = ctx.db.get_sync_pref(key)
    return mk.get("parent") if isinstance(mk, dict) else None


class _CreateRefused(Exception):
    """The one-create gate refused the request that completes a new file's
    upload (AddCloudItem._create_gate); carries the verdict."""

    def __init__(self, verdict: Tuple[str, Any]) -> None:
        super().__init__(verdict[0])
        self.verdict = verdict


class AddCloudItem(Work):
    """A new local item: adopt a matching cloud child, else create or upload it.

    While it runs it is registered in ctx.adds_in_flight under the item's
    path: if the item is renamed or moved meanwhile (ctx.redirect_add), it is
    recorded at its new place when the cloud call returns, and the cloud copy
    is then moved there like any local move."""

    async def execute(self) -> None:
        ctx = self.context
        if ctx.oneway_blocks_cloud_write(None, self.node_id):
            return  # oneway.py: a download-only folder takes no upload
        try:
            await retry_while_changing(self, self._execute, self._still_here, recheck_after_wait=True)
            mv = self.kwargs.get("moved_to")
            if mv is not None and not self.kwargs.get("landed") and not self.kwargs.get("superseded"):
                # Followed its item to another place (redirect_add) but ended
                # without recording it there (it decided again at the old
                # path, which now holds something else, or the gate refused):
                # the item at the new place gets an add of its own.
                logger.info("%s moved while it was being added; adding it at %s", self.name, mv[2])
                ctx.adds_in_flight.drop_work(self)
                ctx.get_changer_work(mv[0], is_dir=True).new_op(LocalAdd(name=mv[1], consider_move=True))
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            if self.kwargs.get("superseded"):
                logger.info("%s was renamed over a synced file while being added; not adding it", self.name)
                return
            mv = self.kwargs.pop("moved_to", None)
            if mv is None:
                parent = ctx.get_fs_path(self.node_id)
                if (isinstance(exc, (FileNotFoundError, NotADirectoryError, IsADirectoryError, LocalFileModifiedError)) and parent
                        and not os.path.lexists(Path(parent) / self.name)):
                    # Gone (deleted, or renamed to where its own event adds
                    # it) while it was being added: an expected end, no
                    # error; the delete or the scan handles
                    # the rest.
                    created = self.kwargs.get("created")
                    logger.debug("%s vanished while it was being added", self.name)
                    if created is not None and ctx.db.get_fs_item(created) is not None:
                        # Its cloud copy was made: handled like any synced
                        # item missing from its place (held, or removed).
                        ctx.get_changer_work(created, is_dir=_is_dir_node(ctx.db, created)).new_op(
                            LocalDelete(missing_file=True))
                    return
                if isinstance(exc, (FileNotFoundError, NotADirectoryError, IsADirectoryError)):
                    # Gone for a moment and back (replaced by a rename over
                    # its name): read again, as for a file changed mid-read.
                    raise RetryLater(f"{self.name} was replaced while it was being read") from exc
                raise
            # Failed (the file vanished from under the upload, say) after the
            # item was renamed or moved: start over at its new place.
            logger.info("%s moved while it was being added; adding it at %s", self.name, mv[2])
            ctx.get_changer_work(mv[0], is_dir=True).new_op(LocalAdd(name=mv[1], consider_move=True))
        finally:
            ctx.adds_in_flight.drop_work(self)

    def _still_here(self) -> bool:
        """Is the item still at the place this work adds it at?"""
        if self.kwargs.get("superseded") or self.kwargs.get("moved_to"):
            return False
        parent = self.context.get_fs_path(self.node_id)
        return bool(parent) and os.path.lexists(Path(parent) / self.name)

    def _may_be_moved(self, item_path: Path) -> bool:
        """Could find_moved_node take the entry at `item_path` for a synced
        item (asked without its side effects)?"""
        ctx = self.context
        ino = ctx.ino_at(item_path)
        if ino is None:
            return False
        if ctx.fswatcher._pending_moves or ctx.deletion_tracker.has_record_for_ino(ino):
            return True
        if any(h.get("ino") == ino for h in ctx._holds().values()):
            return True
        return bool(ctx.db.find_fs_by_ino(ino))

    def _land(self, node_id: int, parent_id: int, item_path: Path) -> Path:
        """Where the new item is now; records a rename or move made while
        the cloud call ran (the local row was just written at the old place)."""
        if self.kwargs.get("superseded"):
            # Renamed over a synced file meanwhile (an editor save through a
            # visible temp): the copy just made in the cloud is a temp that
            # is gone locally, so it is removed like a tracked temp would be.
            self.context.get_changer_work(node_id).new_op(LocalDelete())
            return item_path
        mv = self.kwargs.get("moved_to")
        self.kwargs["landed"] = True
        if not mv:
            return item_path
        new_parent, new_name, new_path = mv
        self.context.record_local_move(node_id, new_parent, new_name, Path(new_path))
        return Path(new_path)

    def _parent_ok(self, item_path: Path, parent_id: int, parent_cl_id: Optional[str] = None) -> bool:
        """May the item still be added into its folder? False when the folder
        was deleted in the cloud and is only kept locally (kept.py): there is
        no cloud folder to upload it into, so it stays on disk with a notice.
        RetryLater while a cloud delete of the folder (or of one above it) is
        being decided, or when the folder's cloud copy is no longer the one
        this work started with: the add is decided again afterwards."""
        ctx = self.context
        kept_top = ctx.kept_area(parent_id)
        if kept_top is not None:
            logger.info("Not adding %s: its folder was deleted in the cloud and is only kept locally", item_path)
            try:
                is_dir = item_path.is_dir()
            except OSError:
                is_dir = False
            if os.path.lexists(item_path) and not ctx.ignore_matcher.is_ignored(item_path, is_dir=is_dir,
                                                                                full_path=item_path):
                ctx.note_kept(kept_top, [item_path])
            return False
        if ctx.cloud_delete_pending(parent_id):
            raise RetryLater(f"the folder of {item_path} is being removed for a cloud delete")
        if parent_cl_id is not None and ctx.cloud_id_of(parent_id) != parent_cl_id:
            raise RetryLater(f"the cloud folder of {item_path} changed while it was being added")
        return True

    async def _parent_ok_after_create(self, item_path: Path, parent_id: int, parent_cl_id: str,
                                      res: Dict[str, Any]) -> bool:
        """After the cloud create returned: is its folder still the live
        cloud folder it was made in? If a cloud delete of the folder was
        decided or started meanwhile, the copy just made is in a trashed
        folder: it is moved to the cloud trash too (not deleted) and not
        recorded, so the local item stays never-synced content that the
        delete keeps. Returns whether the create may be recorded."""
        try:
            ok = self._parent_ok(item_path, parent_id, parent_cl_id)
        except RetryLater:
            await self._trash_orphan(item_path, res)
            raise
        if not ok:
            await self._trash_orphan(item_path, res)
        return ok

    # -- one local item, one create (the last check before the request) ----------------
    #
    # Every create of a new item goes through _create_gate, called with no
    # await between it and the create request, and through _made_twice once
    # the request has returned. The rule: a create is issued only for an
    # entry that is still the one this work started with, whose inode is
    # no tracked item's (synced, held, being moved, pending: those are
    # placed by the scan and the move logic, never created again), and only
    # when no add registered before this one (ctx.adds_in_flight) adds the
    # same path or the same inode; that one goes first and this one decides
    # again after it. Whatever path led to two adds of one local item (a
    # watcher add, a scan's add, an add re-posted after a rename), only one
    # of them can reach the create.

    def _write_guard(self) -> Callable[[], None]:
        """The guard of this add's create requests (base_watch.py
        `write_guard`): the folder it is made in, and the one it moved to."""
        mv = self.kwargs.get("moved_to")
        return self.context.write_guard(self.node_id, mv[0] if mv else None)

    def _create_gate(self, item_path: Path, is_dir: bool) -> Optional[Tuple[str, Any]]:
        """None: create now. Otherwise (verdict, detail): "changed" (the
        entry at the path is not the one this work started with, or is
        gone), "wait" (older adds of the same item, to wait for) or
        "tracked" (the node whose inode the entry has). Whether the base
        folder is still the synced one is the request's own guard
        (`_write_guard`, asked by the client before each attempt)."""
        ctx = self.context
        mv = self.kwargs.get("moved_to")
        here = Path(mv[2]) if mv else item_path
        try:
            st = os.lstat(here)
        except OSError:
            return ("changed", None)
        ino = fs_ino(st)
        if ino != self.kwargs.get("ino") or statmod.S_ISDIR(st.st_mode) != is_dir:
            return ("changed", None)
        rivals = ctx.adds_in_flight.older_rivals(self, str(here), ino)
        if mv:
            rivals += [w for w in ctx.adds_in_flight.older_rivals(self, str(item_path), None) if w not in rivals]
        if rivals:
            return ("wait", rivals)
        owner = self._tracked_owner(here, st)
        if owner is not None:
            return ("tracked", owner)
        return None

    def _tracked_owner(self, here: Path, st: os.stat_result) -> Optional[int]:
        """Prefer a held move. Otherwise require a unique matching row
        whose old name no longer points to the same inode."""
        ctx = self.context
        ino = fs_ino(st)
        is_dir = statmod.S_ISDIR(st.st_mode)
        held = [nid for nid, h in ctx._holds().items()
                if h.get("ino") == ino and ctx.hold_stands(h, here) is not None
                and (fs := ctx.db.get_fs_item(nid)) is not None
                and (fs.fs_type == FSItemType.DIR.value) == is_dir]
        if held:
            return held[0] if len(held) == 1 else None
        rows = ctx.db.find_fs_by_ino(ino)
        if len(rows) != 1:
            return None
        fs = ctx.db.get_fs_item(rows[0])
        if fs is None or (fs.fs_type == FSItemType.DIR.value) != is_dir:
            return None
        if not is_dir and not (statmod.S_ISREG(st.st_mode) and st.st_size == fs.fs_size
                               and abs(st.st_mtime - fs.fs_mtime) <= EXACT_MTIME):
            return None
        rec = ctx.get_fs_path(rows[0])
        if rec is not None and Path(rec) != here and ctx.ino_at(rec) == ino:
            return None  # at its own place too: a hard link, not this item moved
        return rows[0]

    async def _gate_refused(self, verdict: Tuple[str, Any], item_path: Path, parent_id: int) -> None:
        """The create was not issued: decide again, or leave the entry to
        the scan and the move logic."""
        ctx = self.context
        kind, detail = verdict
        if kind == "wait":
            logger.info("Not creating %s yet: an earlier add of the same item is running; deciding again after it",
                        item_path)
            for w in detail:
                task = getattr(w, "_task", None)
                if task is not None and not task.done():
                    try:
                        await asyncio.shield(task)
                    except asyncio.CancelledError:
                        if self.cancelled:
                            raise
                    except Exception:
                        pass
        elif kind == "tracked":
            logger.info("Not creating %s: it is synced item %s (its inode), placed by a scan", item_path, detail)
            ctx.request_root_scan(ctx.top_of(parent_id))
            return
        if self.kwargs.get("moved_to") is not None:
            return  # decided again at its new place, by an add of its own there (execute)
        logger.info("%s changed before its create; deciding again", item_path)
        await self._execute()

    def _made_twice(self, land_parent: int, land_name: str, start_ino: Optional[str], res: Dict[str, Any],
                    is_dir: bool) -> Optional[int]:
        """After the create returned, before it is recorded: the node that
        already stands for this local item (the name is recorded for
        another item, or another node records the item's inode), if the
        copy just made is a duplicate of it. A folder just made is empty;
        a file counts only when that node's cloud file has the same bytes."""
        ctx = self.context
        cands: List[int] = []
        other = ctx.db.find_node_by_fs_name(land_parent, land_name)
        if other is not None:
            cands.append(other.node_id)
        for nid in ctx.db.find_fs_by_ino(start_ino or ""):
            if nid not in cands:
                cands.append(nid)
        for nid in cands:
            cl = ctx.db.get_cl_item(nid)
            fs = ctx.db.get_fs_item(nid)
            if cl is None or fs is None or cl.cl_id == res.get("id"):
                continue
            if (fs.fs_type == FSItemType.DIR.value) != is_dir:
                continue
            if (other is None or nid != other.node_id) and self._distinct_file(nid, fs, start_ino):
                continue
            if not is_dir and (not res.get("md5Checksum") or cl.cl_checksum != res.get("md5Checksum")):
                continue
            return nid
        return None

    def _distinct_file(self, nid: int, fs: FSItem, start_ino: Optional[str]) -> bool:
        """A reused inode or two live names can explain identical bytes on the same inode."""
        mv = self.kwargs.get("moved_to")
        parent = self.context.get_fs_path(self.node_id)
        here = Path(mv[2]) if mv else (Path(parent) / self.name if parent else None)
        if here is None:
            return False
        try:
            st = os.lstat(here)
        except OSError:
            return False
        return fs_ino(st) == start_ino and (
            self.context.second_name(nid, here, st) or not self.context.same_item(fs, st, here))

    async def _trash_own_duplicate(self, item_path: Path, res: Dict[str, Any], other: int, parent_id: int) -> None:
        logger.info("%s was recorded as synced item %s while its create ran; moving the copy just made to the trash",
                    item_path, other)
        try:
            await self.context.client.trash_file(res["id"], guard=None)  # a copy this work just made
        except Exception as exc:
            logger.warning("Could not move the duplicate cloud copy of %s to the trash: %s", item_path, exc)
        self.context.request_root_scan(self.context.top_of(parent_id))

    async def _trash_orphan(self, item_path: Path, res: Dict[str, Any]) -> None:
        if not res.get("id"):
            return
        logger.info("%s was made in the cloud inside a folder deleted meanwhile; moving that copy to the trash",
                    item_path)
        try:
            await self.context.client.trash_file(res["id"], guard=None)  # a copy this work just made
        except Exception as exc:
            logger.warning("Could not move the cloud copy of %s to the trash: %s", item_path, exc)

    async def _execute(self) -> None:
        ctx = self.context
        name = self.name
        parent_id = self.node_id
        parent_path = ctx.get_fs_path(parent_id)
        if not parent_path:
            return
        item_path = Path(parent_path) / name
        if not os.path.lexists(item_path):
            return
        if parent_id > 0 and not ctx.db.effective_flags(parent_id) & SyncFlag.UPLOAD:
            # Selective sync: its folder is being unsynced (or download-only).
            logger.info("Not adding %s: its folder is not synced to the cloud", item_path)
            return
        if not self._parent_ok(item_path, parent_id):
            return
        if is_temp_download_file(name) or ctx.ignore_matcher.is_ignored(item_path, is_dir=item_path.is_dir(),
                                                                        full_path=item_path):
            return
        if item_path.is_symlink():
            logger.info("Dropping symlink %s (symlinks unsupported)", item_path)
            if ctx.ignore_matcher.prompts_for_symlinks():  # show_symlink_prompts
                post_symlink_notice(ctx.db, item_path, parent_id)
            return
        if not self.kwargs.get("waited"):
            # Let the new item settle (a temp file an
            # editor removes at once, a file still being written), then look
            # again; gone meanwhile -> nothing to add. Waited once per work.
            self.kwargs["waited"] = True
            t = get_timings()
            delay = t.add_delay_from_refresh if self.kwargs.get("from_refresh") else t.add_delay
            if is_default_temp_name(name, item_path.is_dir()):
                delay += t.add_delay_for_tmp
            if delay > 0:
                await asyncio.sleep(delay)
                if not os.path.lexists(item_path):
                    logger.info("Not adding %s: it is gone after its settle delay", item_path)
                    return
                return await self._execute()

        # A scan pass already decided what this entry is (new): it is not
        # matched again by inode here (scan_plan decides identity once).
        decided = bool(self.kwargs.get("from_refresh"))
        tracked = ctx.db.find_node_by_fs_name(parent_id, name)
        if tracked is not None and not decided and ctx.take_old_place(tracked.node_id, item_path):
            tracked = None  # the synced item moved away; this is a new one
        if tracked is not None:
            # Already synced (our own download/mkdir echo, or a repeated event).
            if item_path.is_dir():
                return
            fs = ctx.db.get_fs_item(tracked.node_id)
            st = item_path.stat()
            if fs and fs_differs(st, fs, item_path):
                ctx.get_changer_work(tracked.node_id).new_op(LocalModify())
            return

        if not decided and not self.kwargs.get("settled") and self._may_be_moved(item_path):
            # It may be a synced item moved here. The disk may be ahead of
            # the watcher: renames already made but not seen yet ("mkdir X;
            # mv A tmp; mv X A; mv tmp X") would be undone by their own
            # events arriving after a move found now is recorded. Let them
            # arrive (and pair) first, then look again.
            self.kwargs["settled"] = True
            await asyncio.sleep(max(0.1, 1.5 * get_timings().move_pair_delay))
            return await self._execute()
        try:
            moved = None if decided else ctx.find_moved_node(item_path, os.lstat(item_path))
        except OSError:
            moved = None
        if moved is not None:
            # A synced item that left its recorded place and is here now (a
            # move the watcher did not see, or one held until this folder was
            # created): a move of the same cloud item, not a new upload.
            logger.info("%s is synced item %s moved here; moving it in the cloud", item_path, moved)
            ctx.release_hold_by_move(moved)
            ctx.record_local_move(moved, parent_id, name, item_path, readd_old=True)
            return
        try:
            if not decided and ctx.defer_to_scan(item_path, os.lstat(item_path)):
                return
        except OSError:
            pass

        parent_cl_id = ctx.cloud_id_of(parent_id)
        if not parent_cl_id:
            raise RetryLater(f"parent of {item_path} has no cloud id yet")

        is_dir = item_path.is_dir()
        try:
            before = os.lstat(item_path)
        except OSError:
            return
        # The item this work adds is the one with this inode: a rename seen
        # later that moved some other item from this name (made and moved
        # before this work started) is not this one's (redirect_add).
        self.kwargs["ino"] = fs_ino(before)
        ctx.adds_in_flight[str(item_path)] = self
        if not is_dir and is_link_file_name(name) and statmod.S_ISREG(before.st_mode):
            # A link file is identified by the id inside it: matched, copied
            # in the cloud, or left alone; never uploaded (gdlink_add).
            await add_link_file(ctx, parent_id, parent_cl_id, name, item_path)
            return
        match = await ctx.find_matching_cloud_child(parent_id, name, is_dir)
        if match is not None:
            await ctx.adopt(parent_id, name, item_path, match)
            if ctx.db.get_fs_item(match) is not None:
                self._land(match, parent_id, item_path)
            try:
                ctx.db.delete_cl_extra(parent_cl_id, f"ul-sess-add-{name}")
            except Exception:
                pass
            return
        if not is_dir:
            # "a (2).txt" that an earlier run placed but did not record: link
            # it if it is identical to a same-name cloud file without a copy.
            for cand in ctx.find_suffixed_copy(parent_id, name):
                if await ctx.adopt(parent_id, name, item_path, cand, require_identical=True) is not None:
                    return

        if not is_dir and item_path.suffix.lower() in LINK_FILE_EXTENSIONS:
            # A link file not matched to a cloud doc is not uploaded as a blob.
            logger.info("Not uploading unmatched Google Docs link file %s", item_path)
            return

        # The awaits above may have let a cloud delete of the folder be
        # decided (or start): looked at again before writing into it.
        if not self._parent_ok(item_path, parent_id, parent_cl_id):
            return
        if ctx.oneway_blocks_cloud_write(None, parent_id):
            return  # oneway.py: its folder was made download-only meanwhile
        start_ino = self.kwargs.get("ino")
        if is_dir:
            verdict: Optional[Tuple[str, Any]] = None
            try:
                async with ctx.dir_semaphore:
                    verdict = self._create_gate(item_path, True)  # no await between this and the request
                    if verdict is None:
                        res = await ctx.client.create_folder(name=name, parent_id=parent_cl_id,
                                                             modified_time=max(0.0, before.st_mtime),
                                                             guard=self._write_guard())
            except BaseException:
                # The create may have been applied even though no answer came
                # back (lost response, timeout, cancel): the retry must ask
                # the cloud for a same-named child instead of trusting the
                # session listing, or it would create a second folder.
                ctx.forget_listed(parent_cl_id)
                raise
            if verdict is not None:
                return await self._gate_refused(verdict, item_path, parent_id)
            if not await self._parent_ok_after_create(item_path, parent_id, parent_cl_id, res):
                return
            mv = self.kwargs.get("moved_to")
            twin = self._made_twice(mv[0] if mv else parent_id, mv[1] if mv else name, start_ino, res, True)
            if twin is not None:
                await self._trash_own_duplicate(item_path, res, twin, parent_id)
                return
            mv = self.kwargs.get("moved_to")
            gone = False
            try:
                st = os.lstat(mv[2] if mv else item_path)
                gone = fs_ino(st) != fs_ino(before)
            except OSError:
                gone = True
            if gone:
                # Moved away while the create ran, to a place no event could
                # tie to this work (into a folder yagds does not track yet,
                # or out of the base folder): recorded as it was, then
                # handled like any synced folder missing from its place (held
                # where it went, or removed).
                st = before
            with ctx.db.batch():  # one commit, not five
                node_id = ctx.record_created(parent_id, res)
                # We just created it: its (empty) cloud listing is known.
                ctx.mark_listed(res["id"])
                ctx.record_fs(node_id, name, FSItemType.DIR, st)
            if gone:
                logger.info("%s left its place while it was being created in the cloud", item_path)
                ctx.get_changer_work(node_id, is_dir=True).new_op(LocalDelete(missing_file=True))
                return
            item_path = self._land(node_id, parent_id, item_path)
            ctx.fswatcher.watch_directory(item_path)
            ctx.db.add_act(act_type=1, parts={1: name})
            ctx.get_changer_work(node_id, is_dir=True).new_op(LocalRefresh())
            return

        if not ctx.drive_write_ok(parent_id):
            return  # before the source is opened: the base folder is not the synced one now
        ctx.check_upload_space(item_path.stat().st_size)  # InsufficientSpacePrompt (sync/error_notices.py)
        prog = ProgressItem(name=name, direction="upload", total_bytes=item_path.stat().st_size, status="uploading")
        ctx.active_transfers[item_path] = prog
        try:
            reader, snap = open_upload_reader(item_path)
            mime = upload_mime_type(name)
            sess = UploadSession(ctx, parent_cl_id, f"ul-sess-add-{name}", snap,
                                 {"parent_id": parent_cl_id, "name": name})
            fverdict: Optional[Tuple[str, Any]] = None

            async def gate_before_final() -> None:
                # The file comes into being in the cloud with the request
                # that completes the upload: the gate is looked at again
                # right before it (upload_file awaits nothing in between).
                verdict = self._create_gate(item_path, False)
                if verdict is not None:
                    raise _CreateRefused(verdict)

            try:
                async with ctx.transfer_semaphore:
                    fverdict = self._create_gate(item_path, False)  # before any byte is sent
                    if fverdict is None:
                        res = await sess.run(lambda uri, cb: ctx.client.upload_file(
                            local_path=item_path, name=name, parent_id=parent_cl_id, mime_type=mime,
                            progress_cb=ctx.progress_cb(prog), reader=reader, session_uri=uri, on_session=cb,
                            before_final=gate_before_final, guard=self._write_guard(),
                        ))
            except _CreateRefused as refused:
                sess.done()  # never completed: nothing was created
                fverdict = refused.verdict
            except BaseException:
                # As for folders: a lost answer to the final request may hide
                # a created file; the retry must look it up in the cloud.
                ctx.forget_listed(parent_cl_id)
                raise
            if fverdict is not None:
                return await self._gate_refused(fverdict, item_path, parent_id)
            if not await self._parent_ok_after_create(item_path, parent_id, parent_cl_id, res):
                sess.done()
                return
            mv = self.kwargs.get("moved_to")
            twin = self._made_twice(mv[0] if mv else parent_id, mv[1] if mv else name, start_ino, res, False)
            if twin is not None:
                sess.done()
                await self._trash_own_duplicate(item_path, res, twin, parent_id)
                return
            with ctx.db.batch():  # one commit (one fsync on the event loop), not six
                node_id = ctx.record_created(parent_id, res)
                ctx.record_fs(node_id, name, FSItemType.REG, snap)
                self.kwargs["created"] = node_id
                sess.done()
                ctx.db.add_act(act_type=1, parts={1: name})
            landed = self._land(node_id, parent_id, item_path)
            if not self.kwargs.get("superseded") and not os.path.lexists(landed):
                # Gone while its upload ran: its delete
                # event found nothing tracked, so the new node is handled
                # like any synced file missing from its place (looked for
                # elsewhere, else its fresh cloud copy is trashed). Without
                # this the next poll would download it back.
                logger.info("%s has gone missing right after its upload", landed)
                ctx.get_changer_work(node_id).new_op(LocalDelete(missing_file=True))
                return
            ctx.recheck_after_upload(node_id, landed, snap)
        finally:
            ctx.active_transfers.pop(item_path, None)


def upload_mime_type(name: str, stored: Optional[str] = None) -> str:
    """X-Upload-Content-Type: guessed from the name with the
    non-strict table, else the stored cloud type, else octet-stream; a value
    without a "/" is taken as an application/ subtype."""
    mime = mimetypes.guess_type(name, strict=False)[0] or stored or "application/octet-stream"
    return mime if "/" in mime else f"application/{mime}"


UPLOAD_SESSION_TTL = 86400.0
DRAIN_TIMEOUT = 60.0  # RemoveCloudItem waits this long for the change feed to be read to its end
MAX_CLOUD_RECHECKS = 5  # a modify upload stopped by a cloud change is decided again at most this often


def open_upload_reader(path: Path) -> Tuple[AwareChunkedReader, os.stat_result]:
    """The reader for an upload and the stat it was opened on. The reader's
    size is what the session declares to Drive, and the stat is what the
    stored session and the DB record, so both must describe the same bytes:
    a file still being written between the two is a change mid-read."""
    snap = path.stat()
    reader = AwareChunkedReader(path, chunk_size=get_upload_chunk_size())
    if reader.total_size != snap.st_size or reader.mtime != snap.st_mtime:
        raise LocalFileModifiedError(f"Local file {path} was modified while opening it for upload")
    return reader, snap


async def retry_while_changing(work: Work, attempt_once: Callable[[], Any],
                               still_here: Callable[[], bool], recheck_after_wait: bool = False) -> Any:
    """Run `attempt_once`; while the file changes under its upload (LocalFileModifiedError),
    run it again after a growing wait, for as long as the file keeps changing.
    The upload is never given up because the file is busy:
    a file being written for minutes is uploaded once it settles. If the
    item left its place meanwhile, the error goes to the caller.

    With `recheck_after_wait`, the item is also looked at again after each
    wait: a new item renamed or moved during the wait (redirect_add records
    where it went) is not at the place the next attempt would read, so the
    error goes to the caller, which adds it at its new place."""
    attempt = 0
    while True:
        try:
            return await attempt_once()
        except LocalFileModifiedError as exc:
            if work.cancelled or not still_here():
                raise
            attempt += 1
            t = get_timings()
            delay = min(t.work_retry_base * (2 ** min(attempt - 1, 16)), t.work_retry_max)
            logger.info("RETRY %r in %.2f s: the file changed while it was being uploaded (%s)", work, delay, exc)
            await asyncio.sleep(delay)
            if recheck_after_wait and (work.cancelled or not still_here()):
                raise


class UploadSession:
    """A resumable upload session kept in cl_extras: new-file
    uploads under the parent's cl_id as "ul-sess-add-<name>", new revisions
    under the file's cl_id as "ul-sess-mod". A stored session is reused only
    while it has not expired and the file still has the size and mtime it had
    when the session started; otherwise it is dropped and a new one made. So
    an upload interrupted by a crash or an outage resumes where Drive says it
    stopped instead of starting over."""

    def __init__(self, ctx: "AccountSyncContext", cl_id: str, key: str, snap: os.stat_result,
                 extra: Dict[str, Any]) -> None:
        self.ctx, self.cl_id, self.key, self.snap, self.extra = ctx, cl_id, key, snap, extra

    def _stored(self) -> Optional[str]:
        try:
            s = self.ctx.db.get_cl_extra(self.cl_id, self.key)
        except Exception:
            return None
        if not isinstance(s, dict) or not s.get("upload_uri"):
            return None
        if (s.get("expiration_time", 0) <= time.time() or s.get("fs_size") != self.snap.st_size
                or abs(float(s.get("fs_mtime", -1)) - self.snap.st_mtime) > 0.0005):
            self.done()
            return None
        return str(s["upload_uri"])

    def _save(self, uri: str) -> None:
        value = {"upload_uri": uri, "expiration_time": time.time() + UPLOAD_SESSION_TTL,
                 "fs_size": self.snap.st_size, "fs_mtime": self.snap.st_mtime, **self.extra}
        try:
            self.ctx.db.set_cl_extra(self.cl_id, self.key, value)
        except Exception as exc:  # e.g. the parent's resource is not cached (foreign key)
            logger.debug("Upload session for %s not persisted: %s", self.key, exc)

    def done(self) -> None:
        try:
            self.ctx.db.delete_cl_extra(self.cl_id, self.key)
        except Exception:
            pass

    async def run(self, upload: Callable[[Optional[str], Callable[[str], None]], Any]) -> Dict[str, Any]:
        try:
            return await self._run(upload)
        except (PermissionDeniedError, ServerError, StorageQuotaError):
            # A session that met a permission, server or quota
            # error is not resumed; the retry starts a new one.
            self.done()
            raise

    async def _run(self, upload: Callable[[Optional[str], Callable[[str], None]], Any]) -> Dict[str, Any]:
        uri = self._stored()
        if uri:
            logger.info("Resuming the stored upload session for %s", self.key)
            try:
                return await upload(uri, self._save)
            except (UploadSessionExpiredError, BadRequestError, NotFoundError) as exc:
                # Gone, expired, or refused by the server (a session opened
                # for other bytes answers 400 'Content-Range total does not
                # match'): it can never complete; start a new one.
                logger.info("Stored upload session for %s cannot be resumed (%s); starting a new one",
                            self.key, exc)
                self.done()
            except LocalFileModifiedError:
                self.done()
                raise
        try:
            return await upload(None, self._save)
        except LocalFileModifiedError:
            # The session was opened for bytes the file no longer has.
            self.done()
            raise
        except (UploadSessionExpiredError, BadRequestError) as exc:
            # The server refused the session or one of its chunks: never
            # resume it; the work starts over with a new session.
            self.done()
            raise RetryLater(f"upload session for {self.key} was refused: {exc}") from exc


class CloudChangedDuringUpload(Exception):
    """The cloud copy changed (or went) after the upload of a local edit was
    decided and before its new content was committed: the upload is stopped
    before its final request and the edit is decided on again."""


def _cloud_moved_outside(ctx: "AccountSyncContext", node_id: int, curr: Dict[str, Any]) -> bool:
    """True when Drive reports `curr` under parents outside the synced area."""
    parents = parent_ids(curr)
    if not parents:
        return False
    node = ctx.db.get_node(node_id)
    curr_parent = resolve_parent_node(ctx.db, parents)
    if curr_parent is None:
        return True
    return node is not None and curr_parent != node.parent_id and outside_synced_area(ctx.db, curr_parent)


def cloud_content_changed(base: CloudItem, curr: Dict[str, Any]) -> bool:
    """Has the cloud content moved on from `base` (the last-synced row)?
    By checksum when both sides have one; otherwise by size or modified
    time."""
    remote = cloud_item_from_file(base.node_id, curr)
    if remote.cl_checksum and base.cl_checksum:
        return remote.cl_checksum != base.cl_checksum
    if remote.cl_size is not None and base.cl_size is not None and remote.cl_size != base.cl_size:
        return True
    return abs((remote.cl_mtime or 0.0) - (base.cl_mtime or 0.0)) > 0.001


class ModifyCloudReg(Work):
    """Uploads local modifications of a regular file to Google Drive as a new
    revision of the same cloud file (resumable PATCH).

    The cloud copy must still be the one the edit was based on: it is
    checked before the upload starts and again just before the request that
    commits the new content; a cloud change found at either point is a
    LOCAL_EDIT_CLOUD_EDIT conflict, never an overwrite. A file that changes
    while it is read is uploaded again once it settles; the cloud keeps the
    previous revision meanwhile, never a partial one."""

    def _still_here(self) -> bool:
        path = self.context.get_fs_path(self.node_id)
        return bool(path) and os.path.isfile(path)

    async def execute(self) -> None:
        if self.context.oneway_blocks_cloud_write(self.node_id):
            await self._check_download_only_return()
            return
        try:
            await self._execute_rechecked()
        except (FileNotFoundError, NotADirectoryError, IsADirectoryError) as exc:
            # The file went between being queued and being read:
            # an expected end, not an error. Gone: its delete (or a
            # scan) decides the rest. Back at its place (replaced by a
            # rename over it): read again, as for a file changed mid-read.
            if not self._still_here():
                logger.debug("%r: the local file is gone (%s); nothing to upload", self, exc)
                return
            raise RetryLater(f"{exc.filename or 'the file'} was replaced while it was being read") from exc

    async def _check_download_only_return(self) -> None:
        ctx, nid = self.context, self.node_id
        pending = ctx.deletion_tracker.content_unverified
        token = pending.get(nid)
        if token is None:
            return
        fs, cl = ctx.db.get_fs_item(nid), ctx.db.get_cl_item(nid)
        path = ctx.get_fs_path(nid)
        if fs is None or cl is None or not path:
            pending.pop(nid, None)
            return
        p = Path(path)
        st = p.stat()
        if cl.cl_checksum:
            same = await self._bytes_unchanged(p, st, cl.cl_size, cl.cl_checksum, fs, cl)
            if same is None:
                raise RetryLater(f"Cannot verify the content of {p} after it returned")
        else:
            same = not fs_differs(st, fs, p)
        if pending.get(nid) is token:
            if not same:
                ctx.oneway_notice(nid, p, f"{p.name} changed locally. Download-only files aren't uploaded.")
            del pending[nid]

    async def _bytes_unchanged(self, p: Path, st: os.stat_result, cl_size: Optional[int],
                               cl_checksum: Optional[str], fs_item: Any, cl_item: Any) -> Optional[bool]:
        """Does the file at `p` (stat `st`) have the size and MD5 given? The
        file is read in the thread pool, never on the event loop; afterwards
        the file must still be the one that was read (inode, size, mtime) and
        the item's rows must be the ones the caller decided on, or nothing is
        concluded (the work is tried again). None: it cannot be read, which
        says nothing about its content."""
        ctx = self.context
        node_id = self.node_id

        def compare() -> Optional[bool]:
            if cl_size is not None and st.st_size != cl_size:
                return False
            if not cl_checksum:
                return False
            try:
                return md5_guarded(p).lower() == cl_checksum.lower().removeprefix("md5:")
            except LocalFileModifiedError:
                raise
            except OSError:
                return None

        same = await asyncio.to_thread(compare)
        try:
            after = p.stat()
        except OSError as exc:
            raise LocalFileModifiedError(f"{p} went while its content was compared") from exc
        if (after.st_ino, after.st_size, after.st_mtime_ns) != (st.st_ino, st.st_size, st.st_mtime_ns):
            raise LocalFileModifiedError(f"{p} changed while its content was compared")
        if (ctx.db.get_fs_item(node_id) != fs_item or ctx.db.get_cl_item(node_id) != cl_item
                or ctx.get_fs_path(node_id) != str(p)):
            raise RetryLater(f"{p} was synced or moved while its content was compared")
        return same

    async def _execute_rechecked(self) -> None:
        for _ in range(MAX_CLOUD_RECHECKS):
            try:
                self._verified_return = None
                await retry_while_changing(self, self._execute_once, self._still_here)
                pending = self.context.deletion_tracker.content_unverified
                if self._verified_return is not None and pending.get(self.node_id) is self._verified_return:
                    del pending[self.node_id]
                break
            except CloudChangedDuringUpload as exc:
                logger.info("%r: %s; deciding again", self, exc)
        else:
            raise RetryLater("the cloud copy kept changing during the upload")
        # A KEEP_LOCAL answer covers one upload attempt: whatever this run
        # did (uploaded, found nothing to upload, asked again), it is spent.
        # On an exception it is kept for the retry; it stays bound to the
        # cloud checksum of its conflict either way.
        self.context.keep_local_chosen.pop(self.node_id, None)

    async def _execute_once(self) -> None:
        ctx = self.context
        node_id = self.node_id
        local_path = ctx.get_fs_path(node_id)
        if not local_path:
            return
        p = Path(local_path)
        if not p.is_file():
            return
        cl_item = ctx.db.get_cl_item(node_id)
        fs_item = ctx.db.get_fs_item(node_id)
        if not cl_item or not fs_item or ctx.db.get_conflict(node_id):
            return
        if ctx.upload_blocked_for_cloud_delete(node_id):
            return

        if (cl_item.cl_type == CloudItemType.GOOGLE.value and not is_link_file_name(p.name)
                and fs_differs(p.stat(), fs_item, p)):
            # An edited (or replaced) export of a Google file. It is never
            # uploaded over the Google file: the edit is kept under a conflict name, which is then
            # uploaded as an ordinary file, and the Google file is exported
            # again at its name.
            logger.warning("%s, the export of a Google file, was edited locally; keeping the edit as a "
                           "separate file", p)
            await ctx.rename_local_conflict(node_id, p)
            ctx.add_notice_once("GOOGLE_EXPORT_EDITED",
                                f"{p.name} was edited locally; the edit was kept as a separate file and the "
                                f"Google file was not changed", p, node_id)
            return
        if cl_item.cl_type == CloudItemType.GOOGLE.value or p.suffix.lower() in LINK_FILE_EXTENSIONS:
            # A link file: an edit of it is never uploaded.
            st = p.stat()
            link_data = read_link_file(p)
            self._verified_return = ctx.deletion_tracker.content_unverified.get(node_id)
            if cl_item.cl_type == CloudItemType.GOOGLE.value and not link_data.get("file_id"):
                # Not a link file any more (saved over with other content, or
                # a regular file renamed over it): the Google file is kept,
                # and the content at this name is outside sync. The user is
                # told once, as for a new link file that cannot be read
                # (gdlink_add).
                logger.warning("GD-link file is invalid: %s has no Google file id; its content is not synced "
                               "and the Google file is kept", p)
                ctx.add_notice_once("INVALID_GD_LINK",
                                    f"{p.name} is no longer a link file yagds can read; its content is not "
                                    f"synced, and the Google file was kept", p, node_id)
            ctx.db.update_synced_item(node_id=node_id, fs=fs_state(p, st))
            if link_data.get("file_id"):
                ctx.clear_invalid_gd_link_notice(p, node_id)
            return

        st = p.stat()
        token = ctx.deletion_tracker.content_unverified.get(node_id)
        metadata_matches = not fs_differs(st, fs_item, p) and node_id not in ctx.keep_local_chosen
        if metadata_matches and token is None:
            return
        unchanged = await self._bytes_unchanged(p, st, cl_item.cl_size, cl_item.cl_checksum, fs_item, cl_item)
        if unchanged is None and metadata_matches:
            raise RetryLater(f"Cannot verify the content of {p} after it returned")
        if unchanged is not None:
            self._verified_return = token
        if unchanged and not (ctx.l2c(node_id) and node_id in ctx.keep_local_chosen):
            ctx.db.update_synced_item(node_id=node_id, fs=fs_state(p, st))
            UploadSession(ctx, cl_item.cl_id, "ul-sess-mod", st, {}).done()
            return

        # Pre-flight: has the cloud copy changed since the last sync?
        try:
            curr_cloud = await ctx.client.get_file(cl_item.cl_id)
        except NotFoundError:
            curr_cloud = None
        if curr_cloud and curr_cloud.get("trashed"):
            curr_cloud = None
        if curr_cloud is None:
            return  # deleted in the cloud: the change feed brings the CloudDelete
        if ctx.upload_blocked_for_cloud_delete(node_id) or _cloud_moved_outside(ctx, node_id, curr_cloud):
            return  # kept, pending removal, or moved outside the synced area
        # After a restart the pending row can mean either choice. Only a
        # live KEEP_LOCAL answer for these Drive bytes authorizes an upload.
        pending_adoption = fs_item.fs_size == PENDING_ADOPTION_SIZE
        if pending_adoption or cloud_content_changed(cl_item, curr_cloud):
            remote_checksum = curr_cloud.get("md5Checksum")
            remote = cloud_item_from_file(node_id, curr_cloud)
            if await self._bytes_unchanged(p, st, remote.cl_size, remote.cl_checksum, fs_item, cl_item):
                # both sides made the same edit. Recorded as synced
                # (the content only; a cloud rename is applied by its own
                # work), with no transfer and no conflict.
                logger.info("%s: file data didn't change (the cloud has the same content)", p)
                ctx.cache_fresh_cloud(curr_cloud)
                ctx.db.update_synced_item(node_id=node_id, cl=dict(_cl_row(remote), cl_name=cl_item.cl_name),
                                          fs=fs_state(p, st))
                UploadSession(ctx, cl_item.cl_id, "ul-sess-mod", st, {}).done()
                return
            policy = ctx.conflict_resolver.get_policy(ConflictCase.LOCAL_EDIT_CLOUD_EDIT)
            if ctx.keep_local_applies(node_id, remote_checksum):
                policy = ConflictResolution.KEEP_LOCAL  # the user's answer to this conflict
            elif pending_adoption:
                policy = ConflictResolution.ALWAYS_ASK
            if policy == ConflictResolution.ALWAYS_ASK:
                ctx.record_edit_conflict(node_id, p, cl_item.cl_id, remote.cl_mtime, remote_checksum)
                return
            if policy == ConflictResolution.KEEP_CLOUD:
                # The download verifies against what files.get just returned,
                # not a cache the change feed has not updated yet.
                ctx.cache_fresh_cloud(curr_cloud)
                ctx.get_changer_work(node_id).new_op(CloudModify(overwrite_local_changes=True))
                return
            if policy == ConflictResolution.RENAME_LOCAL:
                ctx.cache_fresh_cloud(curr_cloud)  # the download of the cloud version, as for KEEP_CLOUD
                await ctx.rename_local_conflict(node_id, p)
                return
            # KEEP_LOCAL: upload over the cloud copy (Drive keeps the old revision)
        # What the new revision replaces: the cloud copy as just seen. Any
        # other change before the commit is decided on again.
        based_on = cloud_item_from_file(node_id, curr_cloud)

        async def still_based_on() -> None:
            if ctx.upload_blocked_for_cloud_delete(node_id):
                raise CloudChangedDuringUpload(f"{p.name} was removed or moved out during its upload")
            try:
                now = await ctx.client.get_file(cl_item.cl_id)
            except NotFoundError:
                now = {"trashed": True}
            if now.get("trashed"):
                raise CloudChangedDuringUpload(f"{p.name} was removed in the cloud during its upload")
            if _cloud_moved_outside(ctx, node_id, now):
                raise CloudChangedDuringUpload(f"{p.name} was moved outside the synced area during its upload")
            if cloud_content_changed(based_on, now):
                raise CloudChangedDuringUpload(f"{p.name} was changed in the cloud during its upload")

        if fs_item.fs_ino and fs_ino(st) != fs_item.fs_ino:
            # Another inode at its place: saved by rename-over, or renamed
            # away with a new file made at the old name. A scan pass under
            # way may find it moved; let it emit first.
            await ctx.scans_settled(node_id)
        if ctx.get_fs_path(node_id) != local_path:
            # Moved meanwhile: what is at `p` now may be another file (one
            # made at the old name). Decide again at the item's new place.
            raise LocalFileModifiedError(f"{p} was moved before its upload")
        if ctx.upload_blocked_for_cloud_delete(node_id):
            return  # kept, pending removal, or moved out during the checks above
        if ctx.oneway_blocks_cloud_write(node_id):
            return  # oneway.py: chosen download-only during the checks above (a KEEP_LOCAL answer included)
        if not ctx.drive_write_ok(node_id):
            return  # before the source is opened: the base folder is not the synced one now
        mime = upload_mime_type(p.name, cl_item.cl_mime_type)
        ctx.check_upload_space(st.st_size)  # InsufficientSpacePrompt (sync/error_notices.py)
        prog = ProgressItem(node_id=node_id, name=p.name, direction="upload", total_bytes=st.st_size, status="uploading")
        ctx.active_transfers[p] = prog
        try:
            reader, snap = open_upload_reader(p)
            sess = UploadSession(ctx, cl_item.cl_id, "ul-sess-mod", snap, {"cl_id": cl_item.cl_id, "mode": "modify"})
            async with ctx.transfer_semaphore:
                try:
                    res = await sess.run(lambda uri, cb: ctx.client.upload_file(
                        local_path=p, file_id=cl_item.cl_id, mime_type=mime, progress_cb=ctx.progress_cb(prog),
                        reader=reader, session_uri=uri, on_session=cb, before_final=still_based_on,
                        guard=ctx.write_guard(node_id)))
                except CloudChangedDuringUpload:
                    sess.done()
                    raise
                except WriteRefused:
                    sess.done()  # never completed: Drive keeps the revision it had
                    raise
            if ctx.is_cloud_delete_kept(node_id):
                sess.done()
                return
            ctx.record_cloud_write(node_id, res)
            ctx.db.update_synced_item(node_id=node_id, fs=fs_state(p, snap))
            ctx.db.add_act(act_type=2, parts={1: p.name})
            sess.done()
            if ctx.get_fs_path(node_id) != local_path:
                # Moved during the upload: the bytes came from its old place,
                # which may hold another file now (renamed away, new file at
                # the old name). Its new place decides: another inode there
                # than the one just recorded is uploaded again.
                ctx.get_changer_work(node_id).new_op(LocalModify())
            else:
                ctx.recheck_after_upload(node_id, p, snap)
        finally:
            ctx.active_transfers.pop(p, None)


class RemoveCloudItem(Work):
    """A synced local item was deleted: trash its cloud copy."""

    async def execute(self) -> None:
        ctx = self.context
        node_id = self.node_id
        if self.kwargs.get("missing_file"):
            await asyncio.sleep(get_timings().delete_delay_missing)
        # What the ignored folders hold is looked at in an index read after
        # the delete was observed (fswatcher.py `ignored_index`): an item
        # moved into one before that is found there. Deletes observed before
        # one read share it; nothing is read without ignore rules. A later try
        # of this work (after RetryLater or an error) comes after a wait: it
        # reads them again, after its own start.
        started = time.monotonic()
        tried = self.__dict__.get("_tried_at")
        self._tried_at = started
        await ctx.fswatcher.ignored_index(not_older_than=started if tried is not None
                                          else self.kwargs.get("seen_at", started))
        node = ctx.db.get_node(node_id)
        cl_item = ctx.db.get_cl_item(node_id)
        if node is None:
            return
        if not cl_item:
            # Not in the cloud: nothing to trash there. A local copy kept
            # after a cloud delete (kept.py) that is deleted now ends that
            # state; one that is back (same type) stays kept.
            path = ctx.get_fs_path(node_id)
            if ctx.is_cloud_delete_kept(node_id) and path and self._same_type_present(node_id, path) != "absent":
                return
            ctx.forget_kept(node_id)
            ctx.db.delete_subtree(node_id)
            return
        if ctx.oneway_blocks_cloud_write(node_id):
            # oneway.py: chosen download-only after the delete was queued.
            # Before any of the checks below (conflict policy, kept rows,
            # trash): nothing of a download-only item is deleted in the cloud.
            return
        if ctx.delete_conflict_waiting(node_id):
            return  # a delete/edit conflict waits for the user: neither side changes
        if ctx.unsync_protected(node_id):
            # Unsynced, being unsynced, or removed by yagds for a cloud delete:
            # its local copy going away is not a delete to send.
            logger.info("Not removing %s from the cloud: it is unsynced or being removed by yagds", cl_item.cl_name)
            return
        local_path = ctx.get_fs_path(node_id)
        presence = self._same_type_present(node_id, local_path) if local_path else "absent"
        if presence == "unknown":
            # we cannot tell whether it is there (stat refused, e.g.
            # EACCES). Never trash the cloud copy on a guess; leave both sides.
            logger.warning("Cannot check whether %s still exists locally; not removing it from the cloud",
                           local_path)
            return
        if presence == "present":
            # It came back (editor save, undo, restore): not a delete
            # (the cloud item keeps its id).
            if Path(local_path).is_dir():
                ctx.get_changer_work(node_id, is_dir=True).new_op(LocalRefresh())
            else:
                ctx.get_changer_work(node_id).new_op(LocalModify())
            return
        if ctx.top_base_gone(node_id):
            # Its base folder went away (moved, deleted, unmounted): the top
            # is halted, and nothing that left with it is a delete.
            logger.info("Not removing %s from the cloud: its base folder is gone", cl_item.cl_name)
            return
        if ctx.keep_moved_copy(node_id, inode_only=bool(self.kwargs.get("moved_out"))):
            # Not deleted: moved into a folder yagds does not track yet. It
            # is held there until that folder is in the cloud, then moved.
            return
        if local_path and local_presence(str(Path(local_path).parent)) == "absent":
            # Its folder went too (rm -r): that folder's own delete decides
            # for everything in it (cloud edits below it kept and restored,
            # download-only items kept), not a conflict of this item alone.
            # The same rule as _still_deleted, before the conflict policy,
            # and before any request: an rm -r of N items costs none for
            # the N - 1 below the folder.
            logger.debug("Not deciding the delete of %s on its own: its folder is gone as well", local_path)
            return
        unsyncs = bool(self.kwargs.get("missing_file")) and ctx.missing_file_unsyncs(node_id)

        try:
            curr = await ctx.client.get_file(cl_item.cl_id)
        except NotFoundError:
            ctx.forget_removed(node_id)
            return
        if curr.get("trashed"):
            ctx.forget_removed(node_id, curr)
            return
        if unsyncs:
            # missing_file_behavior UNSYNC. The same last
            # looks as before a trash, then the item is unsynced, DB only.
            await ctx.scans_settled(node_id)
            await ctx.fswatcher.ignored_index()
            if (ctx.keep_moved_copy(node_id, inode_only=bool(self.kwargs.get("moved_out")))
                    or ctx.unsync_protected(node_id) or not self._still_deleted(node_id)):
                return
            ctx.unsync_item(node_id, f"{cl_item.cl_name} is missing locally")
            return
        if cl_item.cl_type != CloudItemType.FOLDER.value and cloud_content_changed(cl_item, curr):
            # Deleted locally but edited in the cloud: the policy or
            # the user's answer decides (conflicts.py). A Google file has no
            # checksum: its modifiedTime moving on from the last-synced one
            # stands in for the head revision, and it follows the same policy as any file.
            if not ctx.decide_local_delete_cloud_edit(node_id, curr, local_path):
                return

        if cl_item.cl_type == CloudItemType.FOLDER.value:
            await ctx.fswatcher.ignored_index()
            away = self._elsewhere_below(node_id, node_id)
            moving = {n for n in away if n in ctx.removing_nodes or (
                ctx.db.get_fs_item(n) is not None and int(ctx.db.effective_flags(n)) != 0 and not ctx.c2l(n))}
            if self._moves_out_pending(node_id) or moving:
                # An item moved locally out of this folder whose move is not
                # in the cloud yet is still inside it there: trashing the
                # folder now would take it along. Its move goes first: a
                # recorded move, or an item held or found elsewhere (or being
                # removed by yagds) whose own work has not ended yet.
                raise RetryLater(f"items moved out of {local_path} are not moved in the cloud yet")
            edited = await self._changed_in_cloud_below(node_id)
            oneway = ctx.c2l_below(node_id)
            # Items that are not synced both ways any more and are not
            # download-only (no local row: unsynced where they went, detached
            # at the root of Shared drives or Shared with me; or unsynced with
            # their local row kept): their Drive copies stay in the folder, as
            # an item changed in the cloud does.
            edited |= away - oneway
            if oneway and not edited:
                await self._keep_download_only(node_id, cl_item, oneway, local_path)
                return
            if edited:
                await self._keep_cloud_edits(node_id, cl_item, edited, local_path, oneway)
                return

        await ctx.scans_settled(node_id)  # a pass under way may find it moved
        await ctx.fswatcher.ignored_index()
        if ctx.keep_moved_copy(node_id, inode_only=bool(self.kwargs.get("moved_out"))):
            return  # ... or held in a folder not synced yet
        if ctx.unsync_protected(node_id):
            return  # unsynced while this work waited (the echo guard, again at the last moment)
        if not self._still_deleted(node_id):
            return
        can_trash = bool((curr.get("capabilities") or {}).get("canTrash", True))
        parent_cl = ctx.cloud_id_of(node.parent_id) if node.parent_id is not None else None
        res: Optional[Dict[str, Any]] = None
        try:
            res = await ctx.client.trash_file(file_id=cl_item.cl_id, parent_id=parent_cl, can_trash=can_trash,
                                              guard=self._trash_guard(node_id, node_id))
        except NotFoundError:
            pass
        name = ctx.db.get_fs_item(node_id)
        ctx.forget_removed(node_id, res)
        ctx.db.add_act(act_type=5, parts={1: cl_item.cl_name})
        ctx.poller.trigger_poll_changes()
        if name is not None and node.parent_id is not None and local_path and os.path.lexists(local_path):
            # Something of another type took its place (a file replaced by
            # a folder): a new item, added now that the old one is gone (an
            # add seen before the delete took it for the tracked item).
            ctx.get_changer_work(node.parent_id, is_dir=True).new_op(LocalAdd(name=name.fs_name))


    def _trash_guard(self, look: int, item: int) -> Callable[[], Awaitable[None]]:
        """The guard of a trash request (gdclient.py `_request` calls it right
        before every attempt, the first and each retry after a wait, with
        no await in between): the last look at the deleted item `look` (the
        deleted folder, for an item trashed from it) and the base folders of
        the trashed `item` (base_watch.py `write_guard`). A look that says no
        ends the request with WriteRefused: nothing more is trashed, and what
        the look found (the item or its folder back at its place) is
        refreshed by the look itself (`_still_deleted`).

        For an item of a deleted folder, or the folder trashed whole, the
        guard also asks again what the work decided from local state before
        the request: the trashed item and everything below it still go
        with the deleted folder (`_elsewhere_below` is empty: nothing of it
        held or found elsewhere, unsynced or download-only), and no move out
        of a trashed folder is pending (`_moves_out_pending`). A changed
        answer ends the request with RetryLater: the work runs again after
        its retry delay and decides from the top. Both questions are asked
        of the trashed item only, so trashing a folder item by item stays
        linear in its size."""
        ctx = self.context
        base = ctx.write_guard(item)
        cl = ctx.db.get_cl_item(item)
        folder = cl is not None and cl.cl_type == CloudItemType.FOLDER.value
        look_cl = ctx.db.get_cl_item(look)
        in_folder = item != look or (look_cl is not None and look_cl.cl_type == CloudItemType.FOLDER.value)
        sent: List[float] = []  # when each attempt was let through (time.monotonic())

        async def guard() -> None:
            if sent:
                # A retry, after a wait: every question of this attempt (the
                # last look, the item, the items below it) looks at an index
                # of the ignored folders read now. Not "after the previous
                # attempt": another delete's read during the wait is after
                # that, and older than a move made since.
                await ctx.fswatcher.ignored_index(not_older_than=time.monotonic())
            else:
                await ctx.fswatcher.ignored_index()
            if not self._last_look(look):
                raise WriteRefused(f"node {look} is not deleted any more, or not to be trashed now")
            if in_folder and self._elsewhere_below(look, item):
                raise RetryLater(f"items of node {item} are not moved in the cloud yet, or not to be trashed")
            if folder and self._moves_out_pending(item):
                raise RetryLater(f"items moved out of node {item} are not moved in the cloud yet")
            base()
            sent.append(time.monotonic())
        return guard

    def _elsewhere_below(self, look: int, item: int) -> Set[int]:
        """The items of the deleted folder `look`, at or below `item` (its
        children when `item` is `look`), that have a Drive row and do not go
        with it: with no local row (detached, or unsynced), unsynced,
        download-only, being removed by yagds, or held or found elsewhere
        (keep_moved_copy). Nothing below such an item is looked at. One
        question for the delete decision and for the guard of every trash
        request.

        `item` itself is asked in full (`_went_with`: a trashed item may have
        been recorded elsewhere while its request waited). Below it, the
        answer comes from one query (db `subtree_not_synced_both_ways`) and
        from the small sets that can hold an item found elsewhere: the nodes
        being removed, the hold records, the untracked index, the entries
        at the roots of Shared drives and Shared with me (read now) and,
        when there are ignore rules, the index of the ignored folders (as the
        caller made it fresh: `execute`, and the guard on a retry). Each of those is mapped to its node
        by inode number (or Drive id, for a link file), and only a node
        within `item` is asked `keep_moved_copy`. Nothing is read per item."""
        ctx = self.context
        if item != look:
            fs = ctx.db.get_fs_item(item)
            if fs is None or ctx.c2l(item) or not self._went_with(look, item):
                return {item}
            if fs.fs_type != FSItemType.DIR.value:
                return set()
        out: Set[int] = set(ctx.db.subtree_not_synced_both_ways(item))
        cands: Set[int] = set(ctx.removing_nodes) | set(ctx._holds())
        keys = list(ctx._untracked_index())
        keys.extend(ctx.fswatcher.cached_ignored_index())
        for key in keys:
            if key.startswith("doc:"):
                node = ctx.db.get_node_by_cl_id(key[len("doc:"):])
                if node is not None:
                    cands.add(node.node_id)
            else:
                cands.update(ctx.db.find_fs_by_ino(key))
        inode_only = bool(self.kwargs.get("moved_out"))
        for nid in cands - out - {item}:
            if not ctx._is_within(nid, item):
                continue
            if nid in ctx.removing_nodes or ctx.keep_moved_copy(nid, inode_only=inode_only):
                out.add(nid)
        return out

    def _went_with(self, look: int, item: int) -> bool:
        """An item trashed from the deleted folder `look` went with it: it is
        still recorded below that folder (a scan that found it elsewhere, or
        a move the watcher saw, records its new place), not held or found in
        a folder yagds does not track yet, and not unsynced: the evidence of
        `_last_look`, applied to the item."""
        ctx = self.context
        if not ctx._is_within(item, look):
            return False
        if ctx.keep_moved_copy(item, inode_only=bool(self.kwargs.get("moved_out"))):
            return False
        return not ctx.unsync_protected(item)

    def _last_look(self, node_id: int) -> bool:
        """The last look before a trash of what is in a folder deleted
        locally, as before the plain trash, called with no await between it
        and the request: not held where it was moved, not unsynced, and still
        not at its place (a scan may have found it moved meanwhile)."""
        ctx = self.context
        if ctx.keep_moved_copy(node_id, inode_only=bool(self.kwargs.get("moved_out"))):
            return False
        return not ctx.unsync_protected(node_id) and self._still_deleted(node_id)

    def _still_deleted(self, node_id: int) -> bool:
        """The last look before the cloud trash (no await between this and
        the PATCH): the account may act, the base folder is there and not
        emptied, the base folders of the item's top are still the folders
        that were synced (base_watch.py `base_folders_stand`: a base folder
        deleted and made again whose own delete event is not read yet), the
        item's folder is still there, and the item is still gone. Otherwise
        nothing is sent; the rows stay, so a later scan decides again."""
        ctx = self.context
        if ctx.c2l(node_id):
            return False  # oneway.py: download-only, never deleted in the cloud
        if ctx.is_paused or ctx.suspended or ctx.guarded or not ctx.base_folder_ok():
            logger.warning("Not removing node %s from the cloud: the account is paused or its base folder "
                           "is missing or empty", node_id)
            return False
        if not ctx.base_folders_stand(node_id):
            return False
        local_path = ctx.get_fs_path(node_id)
        if not local_path:
            return False
        presence = local_presence(local_path)
        if presence == "present" and self._same_type_present(node_id, local_path) == "present":
            if Path(local_path).is_dir():
                ctx.get_changer_work(node_id, is_dir=True).new_op(LocalRefresh())
            else:
                ctx.get_changer_work(node_id).new_op(LocalModify())
            return False
        if presence == "unknown":
            logger.warning("Cannot check whether %s still exists locally; not removing it from the cloud",
                           local_path)
            return False
        parent = Path(local_path).parent
        if local_presence(parent) != "present":
            # Its folder went too: that folder's own delete trashes it with
            # everything inside (one restorable item in the cloud trash). If
            # the folder was moved instead, a scan finds this item missing.
            logger.info("Not removing %s on its own: its folder %s is gone as well", local_path, parent)
            return False
        return True

    def _same_type_present(self, node_id: int, local_path: str) -> str:
        """local_presence, where something of another type at the item's
        place counts as absent (a file replaced by a folder is a delete of
        the file and a new folder)."""
        presence = local_presence(local_path)
        if presence != "present":
            return presence
        fs = self.context.db.get_fs_item(node_id)
        if fs is None:
            return presence
        try:
            st = os.lstat(local_path)
        except FileNotFoundError:
            return "absent"
        except OSError:
            return "unknown"
        if fs.fs_type == FSItemType.DIR.value:
            return "present" if statmod.S_ISDIR(st.st_mode) else "absent"
        return "absent" if statmod.S_ISDIR(st.st_mode) else "present"

    def _moves_out_pending(self, node_id: int) -> bool:
        """A local move from this folder's subtree not applied in the cloud
        yet: the item's cloud copy is still in the subtree. Out of it, or
        inside it (F/sub/x moved to F/other/x): until the move is in Drive,
        the item's cloud copy is not where its row says, so neither the
        comparison with the cloud (`_changed_in_cloud_below`) nor the
        folders kept for it can be decided."""
        ctx = self.context
        for key, mk in ctx.db.list_sync_prefs(LMOVE_PREFIX).items():
            if not isinstance(mk, dict) or mk.get("parent") is None:
                continue
            try:
                nid = int(key[len(LMOVE_PREFIX):])
            except ValueError:
                continue
            if ctx.db.get_cl_item(nid) is None:
                continue
            if mk["parent"] == node_id or ctx._is_within(mk["parent"], node_id):
                return True
        return False

    async def _changed_in_cloud_below(self, node_id: int) -> Set[int]:
        """Nodes under a locally deleted folder that changed in the cloud since
        the last sync: edited content, or a cloud item in one of its folders
        that is not a synced item of that folder (added, or moved in; that
        folder counts as changed). Download-only items are not looked into.

        No listing per folder (a per-folder listing took over 900 files.list calls for a
        13,000-item tree). The change feed keeps the cached resources
        (cl_resources, cl_parents) current, so once it has been read to its
        end after the delete was seen, the subtree's cached resources are
        compared with its last-synced rows (two queries, no request). The
        feed of real Drive can lag by minutes, so the items modified in the
        last FEED_LAG seconds anywhere in the account are listed as well
        (one flat files.list, usually one page) and compared the same way.
        If the feed cannot be read now, each folder is listed as before
        (_changed_in_cloud_listed)."""
        ctx = self.context
        drained = getattr(ctx.poller, "drained_once", None)
        if drained is not None and not await drained(timeout=DRAIN_TIMEOUT):
            logger.info("The change feed could not be read to its end; listing each folder below node %s to "
                        "find cloud changes", node_id)
            return await self._changed_in_cloud_listed(node_id)
        rows, kids = ctx.db.subtree_cloud_state(node_id)
        by_node = {int(r["node_id"]): r for r in rows}
        # (parent node, child cloud id) -> child row: the folder's synced children.
        child_of: Dict[Tuple[int, str], Any] = {}
        uncached_dirs: Dict[int, List[int]] = {}  # synced folders with no cached resource, by parent
        for r in rows:
            if r["cl_id"] is not None and r["parent_id"] is not None and int(r["node_id"]) != node_id:
                child_of[(int(r["parent_id"]), str(r["cl_id"]))] = r
                if (not r["r_cached"] and r["cl_type"] == CloudItemType.FOLDER.value and r["has_fs"]
                        and not is_c2l(int(r["flags"]))):
                    uncached_dirs.setdefault(int(r["parent_id"]), []).append(int(r["node_id"]))
        cached_kids: Dict[str, List[str]] = {}
        for parent_cl, child_cl in kids:
            cached_kids.setdefault(parent_cl, []).append(child_cl)
        changed: Set[int] = set()
        checked: Set[int] = set()  # the folders looked into

        def differs(row: Any, checksum: Optional[str], mtime: Optional[float]) -> bool:
            if row["cl_type"] == CloudItemType.BLOB.value:
                return (checksum or "") != (row["cl_checksum"] or "")
            return mtime is not None and abs(float(mtime) - float(row["cl_mtime"])) > 0.001

        def child(fid: int, row: Any, checksum: Optional[str], mtime: Optional[float], stack: List[int]) -> None:
            cid = int(row["node_id"])
            if not row["has_fs"]:
                changed.add(cid)
            elif is_c2l(int(row["flags"])):
                return  # oneway.py: download-only, kept in the cloud whatever changed in it
            elif row["cl_type"] == CloudItemType.FOLDER.value:
                stack.append(cid)
            elif differs(row, checksum, mtime):
                changed.add(cid)

        stack = [node_id]
        while stack:
            fid = stack.pop()
            frow = by_node.get(fid)
            if fid in checked or frow is None or frow["cl_id"] is None:
                continue
            checked.add(fid)
            for cl_id in cached_kids.get(str(frow["cl_id"]), ()):
                row = child_of.get((fid, cl_id))
                if row is None:
                    changed.add(fid)  # a cloud item in this folder that is not one of its synced items
                    continue
                child(fid, row, row["r_checksum"], row["r_mtime"], stack)
            # A synced folder with no cached resource is looked into anyway;
            # one cached under another parent was moved out in the cloud
            # and is not.
            stack.extend(uncached_dirs.get(fid, ()))

        lag = get_timings().feed_lag
        if lag > 0:
            q = f"modifiedTime > '{rfc3339(time.time() - lag)}' and trashed = false"
            for f in await ctx.client.list_all_files(q, include_all_drives=True):
                for parent_cl in parent_ids(f):
                    pnode = ctx.db.get_node_by_cl_id(parent_cl)
                    fid = pnode.node_id if pnode is not None else None
                    if fid is None or fid not in checked:
                        continue
                    row = child_of.get((fid, str(f.get("id"))))
                    if row is None:
                        changed.add(fid)
                        continue
                    more: List[int] = []
                    child(fid, row, f.get("md5Checksum"), cloud_item_from_file(fid, f).cl_mtime, more)
        return changed

    async def _changed_in_cloud_listed(self, node_id: int) -> Set[int]:
        """_changed_in_cloud_below from a fresh listing of each folder in the
        subtree (one files.list per folder): only when the change feed
        cannot be read. A cloud item the DB does not know yet counts as a
        change of its folder."""
        ctx = self.context
        changed: Set[int] = set()
        stack = [node_id]
        while stack:
            fid = stack.pop()
            fcl = ctx.db.get_cl_item(fid)
            if fcl is None:
                continue
            children = ctx.db.get_cl_children(fid)
            by_cl = {c.cl_id: cid for cid, c in children.items()}
            listed = await ctx.client.list_all_files(f"trashed = false and '{escape_q(fcl.cl_id)}' in parents",
                                                     include_all_drives=True)
            for f in listed:
                cid = by_cl.get(f["id"])
                if cid is None:
                    changed.add(fid)  # a new cloud item in this folder
                    continue
                last = children[cid]
                if ctx.db.get_fs_item(cid) is None:
                    changed.add(cid)
                elif ctx.c2l(cid):
                    continue  # oneway.py: download-only, kept in the cloud whatever changed in it
                elif last.cl_type == CloudItemType.FOLDER.value:
                    stack.append(cid)
                elif last.cl_type == CloudItemType.BLOB.value:
                    if (f.get("md5Checksum") or "") != (last.cl_checksum or ""):
                        changed.add(cid)
                elif abs(cloud_item_from_file(cid, f).cl_mtime - last.cl_mtime) > 0.001:
                    changed.add(cid)
        return changed

    async def _keep_download_only(self, node_id: int, cl_item: CloudItem, oneway: Set[int], local_path: Any) -> None:
        """A folder deleted locally holds download-only items (oneway.py):
        those, and the folders above them, are never trashed in the cloud.
        The rest of the folder is trashed item by item, after the same last
        looks as any delete; what is kept becomes unsynced (DB only) and the
        delete is reported, as for a deleted download-only item."""
        ctx = self.context
        await ctx.scans_settled(node_id)
        await ctx.fswatcher.ignored_index()
        if (ctx.keep_moved_copy(node_id, inode_only=bool(self.kwargs.get("moved_out")))
                or ctx.unsync_protected(node_id) or not self._still_deleted(node_id)):
            return
        await self._trash_unprotected(node_id, oneway, oneway)
        ctx.oneway_unsync(node_id)
        ctx.oneway_notice(node_id, local_path, f"{cl_item.cl_name} was deleted locally. It holds download-only "
                                               f"items, so it and they were not deleted in the cloud (the rest "
                                               f"of it was); they are now unsynced.")
        ctx.poller.trigger_poll_changes()

    async def _keep_cloud_edits(self, node_id: int, cl_item: CloudItem, changed: Set[int], local_path: Any,
                                oneway: Optional[Set[int]] = None) -> None:
        """A folder deleted locally holds items changed in the cloud meanwhile:
        keep those (and the folders above them) in the cloud and bring them
        back locally; trash only the unchanged rest.
        Download-only items in it (`oneway`, oneway.py) and the folders
        above them are kept in the cloud too, nothing below them is
        trashed, and they are unsynced (DB only) and reported, as in
        _keep_download_only."""
        ctx = self.context
        await ctx.scans_settled(node_id)  # a pass under way may find it moved
        await ctx.fswatcher.ignored_index()
        if not self._last_look(node_id):
            return
        oneway = oneway or set()
        keep = await self._trash_unprotected(node_id, changed | oneway, oneway)
        for nid in oneway:
            ctx.oneway_unsync(nid)
        if oneway:
            ctx.oneway_notice(node_id, local_path, f"{cl_item.cl_name} was deleted locally. It holds download-only "
                                                   f"items, so they were not deleted in the cloud; they are now "
                                                   f"unsynced.")
        for nid in keep:
            if ctx.db.get_fs_item(nid) is not None:
                ctx.db.delete_fs_item(nid)
        logger.info("%s was deleted locally but items in it changed in the cloud; keeping and restoring them",
                    cl_item.cl_name)
        ctx.add_notice_once("LOCAL_DELETE_CLOUD_EDIT",
                            f"{cl_item.cl_name} was deleted locally but {len(changed)} item(s) in it changed in "
                            f"the cloud; those were kept and downloaded again", local_path, node_id)
        ctx.post_cloud_add(node_id)
        ctx.poller.trigger_poll_changes()

    async def _trash_unprotected(self, node_id: int, protected: Set[int], oneway: Set[int]) -> Set[int]:
        """Keep protected items and their ancestors. Only download-only
        folders protect their entire subtree from individual trash requests."""
        ctx = self.context
        keep: Set[int] = set()
        for nid in protected:
            cur: Optional[int] = nid
            while cur is not None and cur not in keep:
                keep.add(cur)
                if cur == node_id:
                    break
                n = ctx.db.get_node(cur)
                cur = n.parent_id if n is not None else None
        stack = [node_id]
        while stack:
            fid = stack.pop()
            for cid, c in ctx.db.get_cl_children(fid).items():
                if cid in keep:
                    if c.cl_type == CloudItemType.FOLDER.value and cid not in oneway:
                        stack.append(cid)
                    continue
                if ctx.db.get_fs_item(cid) is None:
                    continue
                res = ctx.db.get_cl_resource(c.cl_id)
                can_trash = bool(((res.props if res else {}).get("capabilities") or {}).get("canTrash", True))
                tres: Optional[Dict[str, Any]] = None
                try:
                    # Each trash asks the last look, the item's own look and
                    # the base folders right before every attempt
                    # (_trash_guard): the rest stays if one says no, and the
                    # work decides again (RetryLater) when the item no longer
                    # goes with the folder.
                    tres = await ctx.client.trash_file(file_id=c.cl_id, parent_id=ctx.cloud_id_of(fid),
                                                       can_trash=can_trash, guard=self._trash_guard(node_id, cid))
                except NotFoundError:
                    pass
                ctx.forget_removed(cid, tres)
        return keep


class MoveCloudItem(Work):
    """A local rename or move: rename / reparent the cloud item.

    The local side was recorded in the DB as soon as the watcher saw the move
    (record_local_move), so path lookups follow it at once, and the place the
    cloud copy still is at is kept in a persisted marker. This work brings
    the cloud copy to wherever the item is locally when it runs, and goes
    round again if the item was renamed or moved once more while its PATCH
    was in flight, so a chain of quick renames ends with one cloud item at
    the final name (the original id kept). A crash leaves the marker, and
    the start-up re-queues the work."""

    async def execute(self) -> None:
        ctx = self.context
        node_id = self.node_id
        key = f"{LMOVE_PREFIX}{node_id}"
        refetched = False
        for _ in range(20):
            mk = ctx.db.get_sync_pref(key)
            if not isinstance(mk, dict):
                return
            if ctx.oneway_move_queued_before(node_id):
                return  # oneway.py: chosen download-only after the move was queued (each round)
            node = ctx.db.get_node(node_id)
            cl_item = ctx.db.get_cl_item(node_id)
            fs_item = ctx.db.get_fs_item(node_id)
            if not node or not cl_item or not fs_item or node.parent_id is None:
                ctx.db.delete_sync_pref(key)
                return
            want_parent, want_name = node.parent_id, fs_item.fs_name
            if is_vacated_name(want_name):
                return  # held until its folder is in the cloud; that move comes back here
            new_parent_cl = ctx.cloud_id_of(want_parent)
            if not new_parent_cl and ctx.kept_area(want_parent) is not None:
                # Its new folder was deleted in the cloud and is kept locally
                # (kept.py): held; sent if that folder is made again.
                logger.info("Not moving node %s in the cloud: its new folder was deleted there", node_id)
                return
            if not new_parent_cl:
                raise RetryLater("destination folder has no cloud id yet")
            dest_res = ctx.db.get_cl_resource(new_parent_cl)
            if dest_res is not None and (dest_res.props or {}).get("trashed"):
                # Never move an item into a folder known to be in the cloud
                # trash: that folder's delete (coming) decides what is kept.
                raise RetryLater("destination folder is in the cloud trash")
            if (dest_res is None and not refetched and ctx.db.get_node(want_parent) is not None
                    and ctx.db.get_node(want_parent).parent_id is not None):
                # Its cached resource is gone: the change feed removed it (a
                # trash or delete) and that folder's delete may not be
                # applied yet (a restart replays it). Ask Drive before
                # moving anything into it (crash sweep: a scan after a kill
                # in the middle of a give-back found the item "moved" into
                # a folder already trashed in the cloud).
                try:
                    dest = await ctx.client.get_file(new_parent_cl)
                except NotFoundError:
                    dest = {"trashed": True}
                if dest.get("trashed"):
                    raise RetryLater("destination folder is gone from the cloud")
                ctx.db.save_cl_resource(resource_from_file(dest), parent_ids=list(dest.get("parents") or []))
            marker_parent_cl = ctx.cloud_id_of(mk.get("parent"))
            # Where the cloud copy is now, from the cache the change feed keeps
            # up to date: another client may have moved it since the local
            # move (the local move wins, and the parent named in the marker is
            # then no longer one of its parents).
            # Shared with me and Shared drives are synthetic parents, never
            # named to Drive: an item moved out of the root of Shared with
            # me gets addParents only.
            cur_parents = [p for p in ctx.db.get_cl_parents(cl_item.cl_id) if p not in SPECIAL_PARENTS]
            if marker_parent_cl in SPECIAL_PARENTS:
                marker_parent_cl = ""
            if new_parent_cl in SPECIAL_PARENTS:
                ctx.db.delete_sync_pref(key)
                return
            remove: List[str] = []
            moving = False
            if marker_parent_cl is None or marker_parent_cl != new_parent_cl:
                if marker_parent_cl == "":
                    remove = []
                elif marker_parent_cl is not None and (not cur_parents or marker_parent_cl in cur_parents):
                    remove = [marker_parent_cl]
                else:
                    remove = [p for p in cur_parents if p != new_parent_cl]
                moving = bool(remove) or new_parent_cl not in cur_parents
            cloud_name = (google_cloud_name(want_name) if cl_item.cl_type == CloudItemType.GOOGLE.value
                          else want_name)
            # The local name may carry a disambiguation suffix ("a (2).txt"):
            # only a local rename changes the cloud name, a move keeps it.
            # A name this work sent before (a PATCH applied, then a kill
            # before it was recorded: the cloud row and the marker still
            # describe the old place) is yagds's own, never another
            # client's rename: unless it is the name wanted now, the wanted
            # name is sent again. Taking it for a cloud rename renamed the
            # user's file on disk (fuzz seed 34, kill mode).
            sent_name = mk.get("sent_name")
            renamed = ((want_name != mk.get("name") and cloud_name != cl_item.cl_name)
                       or (isinstance(sent_name, str) and sent_name != cloud_name))
            if moving or renamed:
                top = ctx.top_of(node_id)
                if renamed and mk.get("sent_name") != cloud_name:
                    mk = {**mk, "sent_name": cloud_name}
                    ctx.db.set_sync_pref(key, mk)
                try:
                    # The guard looks at both ends: the folder it leaves (the
                    # marker's parent: recording the move changed the item's
                    # own parent) and the one it goes to. If it says no, the
                    # marker stays and is replayed once the base is judged.
                    res = await ctx.client.update_metadata(
                        file_id=cl_item.cl_id,
                        name=cloud_name if renamed else None,
                        add_parents=[new_parent_cl] if moving and new_parent_cl not in cur_parents else None,
                        remove_parents=remove if moving and remove else None,
                        guard=lambda: ctx.write_guard(node_id, want_parent, _recorded_parent(ctx, key))(),
                    )
                except (PermissionDeniedError, BadRequestError, NotFoundError) as exc:
                    if moving and marker_parent_cl == "" and isinstance(exc, PermissionDeniedError):
                        # Out of Shared with me, and Drive will not give it
                        # another parent (single-parent model): not movable
                        # in the cloud (tops.py).
                        ctx.shared_item_not_movable(node_id, str(exc))
                        return
                    if not moving or refetched:
                        raise
                    # The parents we named are not the item's parents any
                    # more (moved in the cloud while our PATCH was on its
                    # way): learn where it is now and go round once more.
                    refetched = True
                    try:
                        cur = await ctx.client.get_file(cl_item.cl_id)
                    except NotFoundError:
                        cur = {"trashed": True}
                    if cur.get("trashed") and cur.get("explicitlyTrashed", True):
                        # Gone in the cloud: the change feed brings the delete.
                        # (Trashed only with the folder it is moved out of:
                        # the move takes it out of the trash, round deletes-2.)
                        ctx.db.delete_sync_pref(key)
                        return
                    ctx.db.save_cl_resource(resource_from_file(cur), parent_ids=list(cur.get("parents") or []))
                    continue
                if ctx.db.get_node(node_id) is None:
                    # Its trash landed while this PATCH was in flight: the
                    # item at its new place is untracked now; a pass adds it.
                    ctx.db.delete_sync_pref(key)
                    ctx.request_root_scan(top)
                    return
                # A metadata PATCH acknowledges only the name we sent. A
                # download may already have recorded newer content while
                # the response was in flight.
                ctx.cache_cloud_write(res)
                if renamed:
                    ctx.db.update_synced_item(node_id=node_id, cl={"cl_name": cloud_name})
            node = ctx.db.get_node(node_id)
            fs_item = ctx.db.get_fs_item(node_id)
            if node is None or fs_item is None or (node.parent_id == want_parent and fs_item.fs_name == want_name):
                ctx.db.delete_sync_pref(key)
                return
            # Renamed or moved again while the PATCH was in flight: the cloud
            # copy is now where this round put it; go round once more.
            ctx.db.set_sync_pref(key, {"parent": want_parent, "name": want_name})
        raise RetryLater("the item kept moving locally")


class LocalToCloudMixin:
    """Account context methods used by local-to-cloud works."""

    def drop_add_session(self, parent_id: int, name: str) -> None:
        """Forget the stored session of a new-file upload of `name` in
        `parent_id` (its cloud copy is linked, so nothing is left to send)."""
        parent_cl = self.cloud_id_of(parent_id)
        if parent_cl:
            try:
                self.db.delete_cl_extra(parent_cl, f"ul-sess-add-{name}")
            except Exception:
                pass

    def drop_modify_session(self, node_id: int) -> None:
        """Forget the stored session of a content update of `node_id` (the
        cloud already has the local content)."""
        cl = self.db.get_cl_item(node_id)
        if cl is not None and cl.cl_id:
            try:
                self.db.delete_cl_extra(cl.cl_id, "ul-sess-mod")
            except Exception:
                pass

    def recheck_after_upload(self, node_id: int, path: Path, snap: os.stat_result) -> None:
        try:
            st = path.stat()
        except OSError:
            return
        if are_mtimes_different(st.st_mtime, snap.st_mtime, threshold=0.0005) or st.st_size != snap.st_size:
            self.get_changer_work(node_id).new_op(LocalModify())
