"""Cloud-to-local works: download, modify, remove, rename and move local
items, and local deletes caused by cloud deletes.
"""

from __future__ import annotations

import asyncio
import os
import stat as statmod
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Optional

from ..core.config import MTIME_TOLERANCE, is_excluded_file, is_temp_download_file
from .fswatcher import remove_local_item
from ..drive.client import NotFoundError
from .permissions import replace_preserving_access
from ..drive.poller import outside_synced_area, parent_ids, process_resources, resolve_parent_node
from ..core.models import (
    CloudDelete,
    CloudItem,
    CloudItemType,
    CloudModify,
    CloudMove,
    CloudRefresh,
    CloudRename,
    ConflictCase,
    ConflictRecord,
    ConflictResolution,
    FSItemType,
    LocalDelete,
    LocalIgnore,
    LocalModify,
    LocalRefresh,
    NodeUpdate,
    ProgressItem,
    SyncFlag,
)

from .base import LMOVE_PREFIX, DownloadObsolete, RetryLater, Work, _cl_row, is_vacated_name, logger
from .conflicts import ConflictResolver, local_differs_from_synced
from .fsops import _remove_temps, fs_state, fsync_dir, local_presence, move_to_trash, place_no_replace, trash_failure
from .kept import KeptMixin
from .gdlink_add import copy_pending, match_untracked_link
from .gdocs import is_link_file_name, resource_props

if TYPE_CHECKING:
    from .context import AccountSyncContext

# how long an item trashed only with a folder above
# it waits for that folder's own delete (the delete delay), and
# how often it looks.
INDIRECT_WAIT = 3.0
INDIRECT_CHECK = 0.2


def cloud_content_differs(newer: CloudItem, older: CloudItem) -> bool:
    """Whether two cloud rows of one item describe different content: the
    checksum when either has one, else the modified time and size (Google
    files), as a NodeUpdate decides on a CloudModify."""
    if newer.cl_checksum or older.cl_checksum:
        return (newer.cl_checksum or "") != (older.cl_checksum or "")
    return (abs((newer.cl_mtime or 0) - (older.cl_mtime or 0)) > 0.001
            or (newer.cl_size or 0) != (older.cl_size or 0))


def name_on_disk(parent_dir: Path, name: str) -> Optional[str]:
    """The name of the entry that `parent_dir / name` reaches, or None if
    nothing is there. That is `name` itself, except in a case-insensitive
    directory (VFAT, NTFS, casefold ext4 or tmpfs), where "REPORT.txt" can
    reach the entry "Report.txt". The directory is listed only when a
    case-swapped lookup reaches the same entry (or the name has no cased
    letters), so a case-sensitive directory costs two lstat calls."""
    try:
        st = os.lstat(parent_dir / name)
    except OSError:
        return None
    alt = name.swapcase()
    if alt != name:
        try:
            st2 = os.lstat(parent_dir / alt)
        except OSError:
            return name
        if (st2.st_dev, st2.st_ino) != (st.st_dev, st.st_ino):
            return name
    try:
        names = os.listdir(parent_dir)
    except OSError:
        return name
    if name in names:
        return name
    for other in names:
        try:
            ost = os.lstat(parent_dir / other)
        except OSError:
            continue
        if (ost.st_dev, ost.st_ino) == (st.st_dev, st.st_ino):
            return other
    return name


class IgnoreLocalItem(Work):
    """Evicts a local item from sync tracking without removing file from disk."""

    async def execute(self) -> None:
        synced_id = self.kwargs.get("synced_id", self.node_id)
        self.context.db.delete_synced_item_from_fs(synced_id)


class AddLocalItem(Work):
    """A cloud item with no local copy: create the folder or download the file.
    An untracked local item already at the target is matched instead.

    While it runs it is registered in ctx.downloads, so a cloud removal,
    rename or move of the item (or of an ancestor) can stop it. Whatever
    happens meanwhile, the file is placed only if the node still exists with
    the same name and parent and still has no local copy; that check and the
    placement and recording run with no await between them."""

    discard = False  # set by whoever cancels it because the item went away

    async def run(self) -> None:
        nid = self.kwargs.get("cl_node_id", self.node_id)
        self.context.downloads.setdefault(nid, []).append(self)
        self._temp_dir: Optional[Path] = None
        self._temp_cl_id: Optional[str] = None
        try:
            await super().run()
        except asyncio.CancelledError:
            if self.discard:
                self._remove_partial()
            raise
        finally:
            lst = self.context.downloads.get(nid)
            if lst is not None:
                if self in lst:
                    lst.remove(self)
                if not lst:
                    self.context.downloads.pop(nid, None)

    def _remove_partial(self) -> None:
        if self._temp_dir is None or not self._temp_cl_id:
            return
        _remove_temps(self._temp_dir, self._temp_cl_id)

    async def execute(self) -> None:
        ctx = self.context
        node_id = self.kwargs.get("cl_node_id", self.node_id)
        node = ctx.db.get_node(node_id)
        cl_item = ctx.db.get_cl_item(node_id)
        if not node or not cl_item or node.parent_id is None:
            return
        if ctx.db.get_fs_item(node_id) is not None or ctx.db.get_conflict(node_id):
            return
        allow_l2c = bool(self.kwargs.get("allow_l2c"))
        if not allow_l2c and ctx.oneway_blocks_local_write(node_id, node.parent_id):
            return  # oneway.py: an upload-only folder never downloads automatically
        if not allow_l2c and not (ctx.db.effective_flags(node_id) & (SyncFlag.DOWNLOAD | SyncFlag.PEG | SyncFlag.EXT)):
            return  # selective sync: not set to download (unsynced or upload-only)
        if ctx.db.effective_flags(node_id) & SyncFlag.EXT:
            return  # a custom location: never brought down under its cloud parent (ext_tops.py)
        parent_path = ctx.get_fs_path(node.parent_id)
        if not parent_path or not Path(parent_path).is_dir():
            return  # parent not on disk yet: its creation reconciles its children
        parent_dir = Path(parent_path)
        local_name = ctx.local_name_for(cl_item, parent_dir)
        target = parent_dir / local_name
        if ctx.ignore_matcher.ignores_drive_path(target, is_dir=cl_item.cl_type == CloudItemType.FOLDER.value):
            # its local path matches
            # the ignore rules. Nothing is placed or matched there and the
            # cloud copy is left alone; its flags are not changed, so it
            # comes down once the rules no longer match it.
            logger.info("Not bringing %s down: %s matches the ignore rules", cl_item.cl_name, target)
            return

        if (cl_item.cl_type == CloudItemType.GOOGLE.value and not os.path.lexists(target)
                and await match_untracked_link(ctx, node.parent_id, parent_dir, node_id, cl_item.cl_id)):
            return  # an untracked link file to it is its local copy
        on_disk = name_on_disk(parent_dir, local_name)
        if on_disk is not None:
            holder = ctx.db.find_node_by_fs_name(node.parent_id, on_disk)
            if holder is not None and holder.node_id != node_id:
                # One batch removed the item holding this name and added this
                # one: the removal confirms with Drive
                # first, so wait for it to free the name.
                await ctx.wait_for_cloud_delete(holder.node_id)
        on_disk = name_on_disk(parent_dir, local_name)
        if on_disk is not None:
            # On a case-insensitive filesystem the entry found may carry
            # another spelling ("Report.txt" for "REPORT.txt"): that entry,
            # tracked or not, is another item and is never matched to this one.
            holder = ctx.db.find_node_by_fs_name(node.parent_id, on_disk)
            if holder is not None and holder.node_id == node_id:
                return
            linked: Optional[int] = None
            if holder is None and cl_item.cl_type == CloudItemType.GOOGLE.value \
                    and copy_pending(ctx, node.parent_id, local_name):
                return  # the copy a local link file asked for: its work records it
            if (holder is None and on_disk == local_name and ctx.local_can_match(target, cl_item)
                    and not ctx.claimed_by_other(target, node_id)):
                # match the untracked local item.
                linked = await ctx.adopt(node.parent_id, local_name, target, node_id)
                if linked is None or linked == node_id:
                    # Matched or in conflict: a partial download of it is not needed.
                    _remove_temps(parent_dir, cl_item.cl_id)
                    return
            # Another item holds the name (a second cloud item with the same
            # name, a local item of the other type, or a local file that is
            # a copy of a same-name sibling): this one gets a distinct name.
            local_name = ctx.free_name(parent_dir, local_name)
            target = parent_dir / local_name

        if cl_item.cl_type == CloudItemType.FOLDER.value:
            try:
                target.mkdir()
            except FileExistsError:
                raise RetryLater(f"{target} appeared while creating it")
            fsync_dir(parent_dir)  # the folder is durable before the DB claims it
            st = target.stat()
            ctx.record_fs(node_id, local_name, FSItemType.DIR, st)
            ctx.fswatcher.watch_directory(target)
            ctx.get_changer_work(node_id, is_dir=True).new_op(CloudRefresh())
            return

        start_parent_id = node.parent_id
        start_name = cl_item.cl_name
        start_parent_path = parent_path

        def still_wanted() -> bool:
            n = ctx.db.get_node(node_id)
            c = ctx.db.get_cl_item(node_id)
            if n is None or c is None or n.parent_id != start_parent_id or c.cl_name != start_name:
                return False
            if ctx.db.get_fs_item(node_id) is not None:
                return False
            pp = ctx.get_fs_path(start_parent_id)
            return pp == start_parent_path and Path(pp).is_dir()

        def requeue_if_still_needed() -> None:
            # The download was dropped because the item or a folder above it
            # was renamed or moved. If the item itself still needs a local
            # copy, bring it down again at its new place once this work has
            # finished (posting from inside would be deduplicated against it).
            if self.discard:
                return

            def again() -> None:
                if ctx.db.get_node(node_id) is not None and ctx.db.get_fs_item(node_id) is None:
                    ctx.post_cloud_add(node_id)

            self.add_done_callback(again)

        placed: Dict[str, os.stat_result] = {}

        def place(src: Path, dst: Path) -> None:
            if not still_wanted() or not ctx.base_folder_ok():
                try:
                    src.unlink(missing_ok=True)
                except OSError:
                    pass
                raise DownloadObsolete(str(dst))
            # what is recorded is the file yagds wrote (the
            # rename keeps its inode, size and mtime), never a stat taken
            # after the placement, which could be of a user edit made at once.
            placed["st"] = os.stat(src)
            place_no_replace(src, dst)

        latest = ctx.latest_cloud_item(node_id) or cl_item
        self._temp_dir, self._temp_cl_id = parent_dir, latest.cl_id
        prog = ProgressItem(node_id=node_id, name=local_name, direction="download",
                            total_bytes=latest.cl_size or 0, status="downloading")
        ctx.active_transfers[target] = prog
        try:
            async with ctx.transfer_semaphore:
                if not still_wanted():
                    requeue_if_still_needed()
                    return
                await ctx.client.download_file(
                    cl_item=latest, dest_path=target,
                    account_email=ctx.account.email, progress_cb=ctx.progress_cb(prog),
                    place=place, props=resource_props(ctx.db, latest.cl_id),
                )
        except DownloadObsolete:
            logger.info("Not placing %s: the cloud item changed or went away during the download", target)
            requeue_if_still_needed()
            return
        except FileExistsError:
            if not still_wanted():
                requeue_if_still_needed()
                return
            # Something appeared at the target meanwhile: run again, which
            # matches it or picks a free name (the finished temp file is
            # reused, so nothing is fetched twice).
            raise RetryLater(f"{target} appeared during the download")
        except OSError:
            if not still_wanted():
                # The folder it was going into was removed or moved meanwhile.
                logger.info("Not placing %s: its folder or cloud item went away during the download", target)
                requeue_if_still_needed()
                return
            raise
        finally:
            ctx.active_transfers.pop(target, None)
        # No await between placing the file and recording it, so the watcher's
        # CREATE event for it is recognised as our own. The rows go in one
        # commit (one fsync on the event loop, not three).
        st = placed.get("st") or target.stat()
        with ctx.db.batch():
            ctx.db.update_synced_item(node_id=node_id, cl=_cl_row(latest))
            ctx.record_fs(node_id, local_name, FSItemType.REG, st)
            ctx.db.add_act(act_type=3, parts={1: local_name})
        # What was recorded is the version whose bytes were placed. A newer
        # one polled while they were in flight (its NodeUpdate found no local
        # copy and only updated the row, which the line above overwrote) is
        # downloaded now, or the file would stay stale until it changes again.
        newest = ctx.latest_cloud_item(node_id)
        if newest is not None and cloud_content_differs(newest, latest):
            logger.info("%s changed in the cloud during its download; downloading the new version", target)
            ctx.get_changer_work(node_id).new_op(CloudModify())


class ModifyLocalReg(Work):
    """Downloads updated remote content over an existing local file."""

    async def execute(self) -> None:
        ctx = self.context
        node_id = self.node_id
        overwrite_local = self.kwargs.get("overwrite_local_changes", False)
        cl_item = ctx.db.get_cl_item(node_id)
        fs_item = ctx.db.get_fs_item(node_id)
        node = ctx.db.get_node(node_id)
        if not cl_item or not node:
            return
        if not fs_item:
            ctx.post_cloud_add(node_id)
            return
        if ctx.db.get_conflict(node_id) and not overwrite_local:
            return
        # Wait for a move into a potentially deleted folder. A cancelled
        # PATCH may already have succeeded, so accept a confirmed move
        # even if the pending marker has not been cleared yet.
        move = ctx.db.get_sync_pref(f"{LMOVE_PREFIX}{node_id}")
        if (not overwrite_local and isinstance(move, dict) and node.parent_id != move.get("parent")
                and ctx.cloud_id_of(node.parent_id) not in ctx.db.get_cl_parents(cl_item.cl_id)):
            return
        local_path = ctx.get_fs_path(node_id)
        if not local_path:
            return
        p = Path(local_path)
        if p.is_symlink() or not p.is_file():
            return  # gone locally; the local delete path handles it
        if ctx.ignore_matcher.ignores_drive_path(p):
            # it matches the ignore
            # rules now (the scan that stops tracking it has not run yet):
            # not downloaded over; it stops being synced, both copies kept.
            logger.info("Not downloading %s over %s: it matches the ignore rules", cl_item.cl_name, p)
            ctx.get_changer_work(node_id).new_op(LocalIgnore())
            return
        latest = ctx.latest_cloud_item(node_id) or cl_item
        # Only the content is applied here: a cloud rename not applied yet
        # stays pending (RenameLocalItem compares the recorded name).
        content_row = dict(_cl_row(latest), cl_name=cl_item.cl_name)

        if ctx.l2c(node_id) and not overwrite_local:
            # Upload-only: never overwrite local file automatically. Open an
            # ALWAYS_ASK conflict (unless content matches or KEEP_LOCAL was
            # already chosen for this exact cloud checksum).
            st = p.stat()
            if (latest.cl_type == CloudItemType.GOOGLE.value
                    and is_link_file_name(p.name)):
                return
            if latest.cl_checksum and await asyncio.to_thread(
                ConflictResolver.is_content_unchanged,
                p, st.st_size, latest.cl_size, latest.cl_checksum,
            ):
                ctx.db.update_synced_item(node_id=node_id, cl=content_row, fs=fs_state(p, st))
                return
            if ctx.keep_local_applies(node_id, latest.cl_checksum):
                ctx.get_changer_work(node_id).new_op(LocalModify())
                return
            if ctx.db.get_conflict(node_id) is None:
                ctx.note_edit_conflict_cloud(node_id, latest.cl_checksum)
                logger.info("Upload-only node %s (%s) was modified in Google Drive; opening conflict",
                            node_id, p.name)
                ctx.db.add_conflict(ConflictRecord(
                    node_id=node_id,
                    case=ConflictCase.LOCAL_EDIT_CLOUD_EDIT,
                    resolution=ConflictResolution.ALWAYS_ASK,
                    path=str(p),
                    cl_id=cl_item.cl_id,
                    message=(f"{p.name} was modified in Google Drive inside an upload-only folder; "
                             f"local file was not overwritten."),
                ))
            return

        st = p.stat()
        # One exact test for every decision below, overwrite or not: a
        # same-size edit within a second of the last sync is a local change,
        # so a KEEP_CLOUD download copies it aside first.
        local_changed = await asyncio.to_thread(local_differs_from_synced, p, st, fs_item, cl_item.cl_checksum)
        if (latest.cl_type == CloudItemType.GOOGLE.value and not local_changed and not overwrite_local
                and is_link_file_name(p.name)):
            # A cloud edit of a file kept as a link file
            # changes nothing in the link: only its mtime and the row follow.
            try:
                if latest.cl_mtime:
                    os.utime(p, (time.time(), latest.cl_mtime))
                st = p.stat()
            except OSError:
                return
            ctx.db.update_synced_item(node_id=node_id, cl=content_row,
                                      fs=fs_state(p, st))
            logger.info("Google file metadata updated: %s", p.name)
            return
        if latest.cl_checksum and ConflictResolver.is_content_unchanged(p, st.st_size, latest.cl_size, latest.cl_checksum):
            ctx.db.update_synced_item(node_id=node_id, cl=content_row,
                                      fs=fs_state(p, st))
            ctx.drop_modify_session(node_id)  # an upload that reached the cloud before a crash: nothing to resume
            if latest.cl_mtime and abs(st.st_mtime - latest.cl_mtime) > MTIME_TOLERANCE and not local_changed:
                try:
                    os.utime(p, (time.time(), latest.cl_mtime))
                    st2 = p.stat()
                    ctx.db.update_synced_item(node_id=node_id, fs={"fs_mtime": st2.st_mtime})
                except OSError:
                    pass
            return

        if local_changed and not overwrite_local and ctx.keep_local_applies(node_id, latest.cl_checksum):
            # KEEP_LOCAL was chosen for this conflict: the upload decides
            # (a download-only file is never uploaded: decided here, oneway.py).
            if not ctx.oneway_keep_local_edit(node_id, p):
                ctx.get_changer_work(node_id).new_op(LocalModify())
            return
        if local_changed and not overwrite_local:
            policy = ctx.conflict_resolver.get_policy(ConflictCase.LOCAL_EDIT_CLOUD_EDIT)
            if policy == ConflictResolution.KEEP_CLOUD:
                # The changer must not cancel this download for the scan's
                # LocalModify of the same edit.
                overwrite_local = True
                self.kwargs["overwrite_local_changes"] = True
            elif policy == ConflictResolution.ALWAYS_ASK:
                ctx.record_edit_conflict(node_id, p, cl_item.cl_id, latest.cl_mtime, latest.cl_checksum)
                return
            if policy == ConflictResolution.KEEP_LOCAL:
                # Decided for this cloud content: the upload must go ahead
                # even when only the bytes show the edit (same stat).
                ctx.note_edit_conflict_cloud(node_id, latest.cl_checksum)
                ctx.choose_keep_local(node_id)
                if not ctx.oneway_keep_local_edit(node_id, p):
                    ctx.get_changer_work(node_id).new_op(LocalModify())
                return
            if policy == ConflictResolution.RENAME_LOCAL:
                await ctx.rename_local_conflict(node_id, p)
                return

        if overwrite_local and local_changed:
            # KEEP_CLOUD (chosen, or the policy): the local edit is kept as a
            # conflict copy first; whatever the policy, no side is discarded.
            # The download is placed only over exactly the content copied: an
            # edit made after the copy fails the placement, and the retry
            # copies that edit too.
            st_now = p.stat()
            copied = (st_now.st_mtime_ns, st_now.st_size, st_now.st_ino)
            if self.kwargs.get("local_copy_of") != copied:
                await asyncio.to_thread(ctx.keep_local_copy, p)
                self.kwargs["local_copy_of"] = copied
            st = st_now

        replaced: Dict[str, os.stat_result] = {}

        def _place(src: Path, dst: Path) -> None:
            if ctx.get_fs_path(node_id) != str(dst) or not os.path.lexists(dst):
                # Renamed or moved (a cloud move, a local move) while the bytes
                # were in flight: run again at its new place.
                src.unlink(missing_ok=True)
                raise RetryLater(f"{dst} was moved or renamed during the download")
            try:
                replaced["st"] = replace_preserving_access(src, dst, st)
            except Exception:
                # A partially prepared download may no longer be writable on retry.
                src.unlink(missing_ok=True)
                raise
            fsync_dir(dst.parent)

        prog = ProgressItem(node_id=node_id, name=p.name, direction="download", total_bytes=latest.cl_size or 0,
                            status="downloading")
        ctx.active_transfers[p] = prog
        try:
            async with ctx.transfer_semaphore:
                await ctx.client.download_file(
                    cl_item=latest, dest_path=p, private=True,
                    account_email=ctx.account.email, progress_cb=ctx.progress_cb(prog), place=_place,
                    props=resource_props(ctx.db, latest.cl_id),
                )
        except OSError:
            if ctx.get_fs_path(node_id) != local_path:
                raise RetryLater(f"{p} was moved or renamed during the download")
            raise
        finally:
            ctx.active_transfers.pop(p, None)
        st = replaced.get("st") or p.stat()
        ctx.db.update_synced_item(node_id=node_id, cl=content_row,
                                  fs=fs_state(p, st))
        ctx.db.delete_conflict(node_id)
        ctx.db.add_act(act_type=4, parts={1: p.name})


class RemoveLocalItem(Work):
    """The cloud item was deleted (trashed, removed, or moved out of My Drive):
    move the local copy to the trash. Only what is exactly the last synced
    state goes; locally changed content is a LOCAL_EDIT_CLOUD_DELETE conflict
    and never-synced content is kept (yagds/sync/kept.py).

    In order:
    1. A folder above it being removed for a cloud delete takes it with it:
       wait for that removal, then look again.
    2. Running works below are stopped and awaited; children the
       cloud moved out of the folder are moved first.
    3. Drive is asked again (files.get), as the last await: only an item that
       is gone (404), trashed, or no longer in a synced folder is removed
       locally. An item trashed only because its folder
       was (explicitlyTrashed false) waits briefly for that folder's own
       delete. An item moved locally whose move is not in the cloud yet, and
       whose cloud copy went only with its old folder, is not deleted: its
       move takes it out of that folder.
    4. With no await from here: items moved into the folder locally whose
       move is not in the cloud yet are given back; the subtree is decided
       and applied at once. A folder that is all exactly synced goes to the
       trash as one item (children are
       decided before the folder)."""

    async def execute(self) -> None:
        ctx = self.context
        node_id = self.node_id
        move_out = bool(self.kwargs.get("move_out"))
        waited_indirect = False
        waited_scans = False
        for _ in range(8):
            node = ctx.db.get_node(node_id)
            if node is None:
                return
            if ctx.l2c(node_id) and not ctx.is_ext_top(node_id):
                ctx.l2c_cloud_remove(node_id)
                return
            if move_out:
                if not isinstance(ctx.db.get_sync_pref(f"cmoveout:{node_id}"), dict):
                    return  # moved back into a synced folder
                fs_item = ctx.db.get_fs_item(node_id)
                local_path = ctx.get_fs_path(node_id)
                if fs_item is None or not local_path or local_presence(local_path) == "absent":
                    ctx.unsync_subtree_rows(node_id)
                    return
                await self._stop_works_below(node_id)
                cl = ctx.db.get_cl_item(node_id)
                if cl is not None:
                    f = await self._deletion_resource(cl.cl_id)
                    if f is not None and not f.get("trashed"):
                        new_parent = resolve_parent_node(ctx.db, parent_ids(f))
                        if (new_parent is not None and ctx.db.get_fs_item(new_parent) is not None
                                and int(ctx.db.effective_flags(new_parent)) != 0):
                            ctx.db.delete_sync_pref(f"cmoveout:{node_id}")
                            ctx.removing_nodes.discard(node_id)
                            return
                p = Path(local_path)
                res = ctx.apply_cloud_delete(node_id, p)
                if res.failed:
                    raise trash_failure(res.failed[0])
                if res.kept:
                    ctx.note_kept(ctx.kept_area(node_id) or node_id, res.kept)
                else:
                    ctx.unsync_subtree_rows(node_id)
                    ctx.db.add_act(act_type=6, parts={1: p.name})
                return
            if ctx.db.get_cl_item(node_id) is None and ctx.is_cloud_delete_kept(node_id):
                return  # kept by an earlier run (a replay): nothing new to decide
            ctx.cancel_downloads_under(node_id)
            if await self._wait_for_ancestor_removal(0.0):
                continue
            fs_item = ctx.db.get_fs_item(node_id)
            local_path = ctx.get_fs_path(node_id)
            presence = local_presence(local_path) if (fs_item and local_path) else "absent"
            if presence == "unknown":
                # Cannot tell whether it is there (stat refused): never act on a guess.
                raise RetryLater(f"cannot check whether {local_path} exists")
            if presence == "absent":
                if not waited_scans:
                    # Not at its recorded place: a scan pass that is requested
                    # or running may find it moved there (its folder renamed
                    # while syncing was paused). Look again once those passes
                    # have emitted; forgetting it now would let the scan take
                    # it for a new file and upload it again.
                    waited_scans = True
                    await ctx.scans_settled(node_id)
                    continue
                break
            if self._children_moving_out(node_id):
                # A child was moved out of this folder in the cloud before the
                # folder was deleted: let its local move happen first, or it
                # would be trashed with the folder.
                raise RetryLater(f"items in {local_path} are being moved out of it")
            await self._stop_works_below(node_id)
            state = await self._confirm_gone(node_id)
            if state == "alive":
                ctx.removing_nodes.discard(node_id)
                self._rederive_local(node_id)
                return
            if state == "indirect" and not waited_indirect:
                waited_indirect = True
                await self._wait_for_ancestor_removal(INDIRECT_WAIT)
                continue  # look again (the disk, the rows and Drive) after the wait
            # -- no await from here to the end of the decision -----------------
            if state != "explicit" and isinstance(ctx.db.get_sync_pref(f"{LMOVE_PREFIX}{node_id}"), dict):
                logger.info("Not removing %s locally: it was moved locally and its cloud copy went only with "
                            "its old folder; the move takes it out", local_path)
                ctx.removing_nodes.discard(node_id)
                # (the cloud delete stopped the running move: send it again)
                asyncio.get_running_loop().call_soon(ctx.requeue_local_moves)
                return
            self._give_back_moved_in(node_id)
            fs_item = ctx.db.get_fs_item(node_id)
            local_path = ctx.get_fs_path(node_id)
            presence = local_presence(local_path) if (fs_item and local_path) else "absent"
            if presence == "unknown":
                raise RetryLater(f"cannot check whether {local_path} exists")
            break
        else:
            raise RetryLater(f"node {node_id}: the removals around it did not settle")
        ctx.drop_move_markers(node_id)
        if presence == "absent":
            ctx.forget_kept(node_id)
            ctx.db.delete_subtree(node_id)
            return
        p = Path(local_path)
        res = ctx.apply_cloud_delete(node_id, p)
        if res.failed:
            # Could not move it to the trash (permissions, a busy file): keep
            # the rows so the delete is applied again later (sync_now, resume
            # or the periodic re-apply) instead of the next scan taking the
            # file for a new local one and uploading it.
            raise trash_failure(res.failed[0])
        if res.kept:
            ctx.note_kept(ctx.kept_area(node_id) or node_id, res.kept)
        elif not res.upload:
            ctx.db.add_act(act_type=6, parts={1: p.name})
        for nid in res.upload:
            # LOCAL_EDIT_CLOUD_DELETE policy KEEP_LOCAL: uploaded again as a new item.
            try:
                await ctx.keep_local_after_cloud_delete(nid)
            except Exception as exc:
                logger.warning("Could not upload the kept node %s again: %s", nid, exc)
                kp = ctx.get_fs_path(nid)
                if kp and ctx.db.get_fs_item(nid) is not None and ctx.db.get_conflict(nid) is None:
                    ctx.record_cloud_delete_conflict(nid, Path(kp))

    async def _wait_for_ancestor_removal(self, timeout: float) -> bool:
        """Wait for a folder above this item that is being removed for a
        cloud delete (its removal decides this item too). With a timeout,
        also wait that long for such a removal to start (the folder's own
        change may come a moment later). True when one ran."""
        ctx = self.context
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            task = self._ancestor_removal()
            if task is not None:
                await asyncio.wait([task])
                return True
            if timeout > 0 and ctx.db.get_fs_item(self.node_id) is None:
                return True  # taken by a removal that started and ended meanwhile
            if loop.time() >= deadline:
                return False
            await asyncio.sleep(INDIRECT_CHECK)

    def _ancestor_removal(self) -> Optional["asyncio.Future[Any]"]:
        ctx = self.context
        n = ctx.db.get_node(self.node_id)
        cur = n.parent_id if n is not None else None
        for _ in range(10000):
            if cur is None or cur <= 0:
                return None
            w = ctx.changer_works.get(cur)
            sub = w._subs.get(CloudDelete) if w is not None else None
            if isinstance(sub, RemoveLocalItem) and sub._task is not None and not sub._task.done():
                return sub._task
            n = ctx.db.get_node(cur)
            cur = n.parent_id if n is not None else None
        return None

    def _rederive_local(self, node_id: int) -> None:
        """Nothing was removed: the item is alive in Drive. Posting this
        removal cancelled the item's works (an upload of a local edit, for
        one), and nothing else posts them again, so rescan the local side
        (the folder itself, or the file's folder) to derive them anew."""
        ctx = self.context
        node = ctx.db.get_node(node_id)
        cl = ctx.db.get_cl_item(node_id)
        if node is None or cl is None:
            return
        folder = node_id if cl.cl_type == CloudItemType.FOLDER.value else node.parent_id
        if folder is not None and ctx.db.get_fs_item(folder) is not None:
            ctx.get_changer_work(folder, is_dir=True).new_op(LocalRefresh())

    async def _deletion_resource(self, cl_id: str) -> Optional[Dict[str, Any]]:
        """A restore can race even a removal from a completed feed. Only
        trust a drain that covers the destination returned by files.get."""
        ctx = self.context
        try:
            f = await ctx.client.get_file(cl_id)
            if not f or f.get("trashed") or resolve_parent_node(ctx.db, parent_ids(f)) is not None:
                return f
            if not await ctx.poller.drained_once():
                raise RetryLater("waiting for the Drive parent folder")
            current = await ctx.client.get_file(cl_id)
        except NotFoundError:
            return None
        if (current and not current.get("trashed") and parent_ids(current) != parent_ids(f)
                and resolve_parent_node(ctx.db, parent_ids(current)) is None):
            raise RetryLater("Drive parent changed while checking the removal")
        return current

    async def _confirm_gone(self, node_id: int) -> str:
        """Re-check with Drive that the item really left the synced area:
        "explicit" (gone, or trashed itself), "indirect" (trashed only with a
        folder above it) or "alive". When it is alive (a false removal, or a
        move the feed reported as a removal), its resource is fed back as an
        update."""
        ctx = self.context
        cl = ctx.db.get_cl_item(node_id)
        node = ctx.db.get_node(node_id)
        if cl is None or not cl.cl_id or node is None:
            return "explicit"
        f = await self._deletion_resource(cl.cl_id)
        if not f:
            return "explicit"
        if f.get("trashed"):
            return "explicit" if f.get("explicitlyTrashed", True) else "indirect"
        parent = resolve_parent_node(ctx.db, parent_ids(f))
        if parent is None or (parent != node.parent_id and outside_synced_area(ctx.db, parent)):
            return "explicit"
        logger.info("Not removing %s locally: it is not deleted in the cloud", cl.cl_name)
        updates = process_resources(ctx.db, [f])
        await ctx.handle_cloud_updates.handle_batch(updates)
        return "alive"

    async def _stop_works_below(self, node_id: int) -> None:
        """Stop the running works of every item below this one (uploads,
        renames) and wait for them, so none
        of them writes to the cloud or the DB after the rows are gone.
        Removals and cloud moves of items below are left to finish. A work
        that has not stopped in time makes this removal wait (retry)."""
        ctx = self.context
        tasks = []
        stack = [n.node_id for n in ctx.db.get_node_children(node_id)]
        while stack:
            nid = stack.pop()
            stack.extend(n.node_id for n in ctx.db.get_node_children(nid))
            w = ctx.changer_works.get(nid)
            if w is None:
                continue
            for sub in w._subs.get_all():
                if (sub is self or isinstance(sub, (RemoveLocalItem, MoveLocalItem))
                        or (sub._task is not None and sub._task.done())):
                    continue  # (a cloud move may be taking the item out of the folder)
                sub.interrupt()
                if sub._task is not None and not sub._task.done():
                    tasks.append(sub._task)
        if tasks:
            logger.info("Stopped %d work(s) below node %s: removed in the cloud", len(tasks), node_id)
            _done, pending = await asyncio.wait(tasks, timeout=10)
            if pending:
                raise RetryLater(f"{len(pending)} work(s) below node {node_id} have not stopped yet")

    def _give_back_moved_in(self, node_id: int) -> None:
        """Items moved locally into this folder whose move is not in the
        cloud yet: their cloud copy is alive where it was, so they are not
        part of this delete (a folder delete keeps unsynced content). Their
        rows go back to where the cloud copy is (the rows first, then the
        marker: a crash between the two leaves a marker that points where
        the row already is, which is no pending move); the local copy stays
        in the folder as content the delete keeps."""
        ctx = self.context
        inside = {node_id}
        order: List[int] = []
        stack = [node_id]
        while stack:
            nid = stack.pop()
            for n in ctx.db.get_node_children(nid):
                inside.add(n.node_id)
                order.append(n.node_id)
                stack.append(n.node_id)
        for nid in order:
            key = f"{LMOVE_PREFIX}{nid}"
            mk = ctx.db.get_sync_pref(key)
            if not isinstance(mk, dict) or mk.get("parent") in inside:
                continue  # no pending local move, or one within the folder (its cloud copy goes too)
            if not ctx._is_within(nid, node_id):
                continue  # already given back with a folder it is in
            old_parent, old_name = mk.get("parent"), mk.get("name")
            holder = (ctx.db.find_node_by_fs_name(old_parent, old_name)
                      if old_parent is not None and old_name else None)
            if (old_parent is None or not old_name or is_vacated_name(old_name)
                    or ctx.db.get_fs_item(old_parent) is None
                    or (holder is not None and holder.node_id != nid)):
                # Its old place is gone or taken: forget the item rather
                # than trash it; the local copy is kept as new content.
                logger.info("Keeping %s: moved locally into a folder deleted in the cloud", nid)
                ctx.forget_kept(nid)
                ctx.db.delete_subtree(nid)
                ctx.db.delete_sync_pref(key)
                continue
            logger.info("Keeping node %s: moved locally into a folder deleted in the cloud before "
                        "its move reached the cloud", nid)
            ctx.db.update_synced_item(node_id=nid, node={"parent_id": old_parent}, fs={"fs_name": old_name})
            ctx.db.delete_sync_pref(key)
            # At the original location this is now a local deletion.
            # Surface a concurrent Drive edit without waiting for a scan
            # at the next startup. Never send a delete from this path.
            cl = ctx.db.get_cl_item(nid)
            latest = ctx.latest_cloud_item(nid)
            if (cl and latest and cl.cl_type != CloudItemType.FOLDER.value
                    and cloud_content_differs(latest, cl)
                    and ctx.conflict_resolver.get_policy(ConflictCase.LOCAL_DELETE_CLOUD_EDIT)
                    == ConflictResolution.ALWAYS_ASK):
                resource = ctx.db.get_cl_resource(cl.cl_id)
                if resource is not None:
                    ctx.decide_local_delete_cloud_edit(nid, resource.props, ctx.get_fs_path(nid))

    def _children_moving_out(self, node_id: int) -> bool:
        ctx = self.context
        stack = [node_id]
        while stack:
            fid = stack.pop()
            fcl = ctx.db.get_cl_item(fid)
            for cid in ctx.db.get_fs_children(fid):
                c = ctx.db.get_cl_item(cid)
                if c is None or not c.cl_id or fcl is None:
                    continue
                if isinstance(ctx.db.get_sync_pref(f"{LMOVE_PREFIX}{cid}"), dict):
                    continue  # moved locally, not in the cloud: _give_back_moved_in
                parents = ctx.db.get_cl_parents(c.cl_id)
                if parents and fcl.cl_id not in parents and ctx.db.get_cl_resource(c.cl_id) is not None:
                    return True
                if c.cl_type == CloudItemType.FOLDER.value:
                    stack.append(cid)
        return False


class RenameLocalItem(Work):
    """A cloud rename: rename the local item (never over an existing one)."""

    async def execute(self) -> None:
        ctx = self.context
        node_id = self.node_id
        node = ctx.db.get_node(node_id)
        cl_item = ctx.db.get_cl_item(node_id)
        fs_item = ctx.db.get_fs_item(node_id)
        if not node or not cl_item or not fs_item:
            return
        if ctx.l2c(node_id) and not ctx.is_ext_top(node_id):
            ctx.l2c_cloud_rename(node_id)
            return
        latest = ctx.latest_cloud_item(node_id) or cl_item
        old_path_str = ctx.get_fs_path(node_id)
        if not old_path_str:
            return
        old_path = Path(old_path_str)
        if latest.cl_name == cl_item.cl_name:
            return  # the name is still the same
        new_name = ctx.local_name_for(latest, old_path.parent)
        cl_upd = _rename_row(cl_item, latest)
        if not os.path.lexists(old_path) and ctx.is_held(node_id):
            # Held (itself, or in a held folder) in a folder not synced yet:
            # its move to the cloud brings the new name down when it is done
            # (MoveCloudItem; the re-apply after the hold is released).
            return
        if (new_name != fs_item.fs_name and os.path.lexists(old_path)
                and name_on_disk(old_path.parent, new_name) == fs_item.fs_name):
            # A case-only rename in a case-insensitive directory: the new
            # spelling reaches the item itself, and rename(2) between two
            # spellings of one entry does nothing there. The local name is
            # kept as it is (like a sanitised name, it stands for the cloud
            # name); nothing is written back to the cloud.
            logger.info("Keeping %s for the cloud name %r (the directory ignores case)", old_path, latest.cl_name)
            ctx.db.update_synced_item(node_id=node_id, cl=cl_upd)
        elif new_name != fs_item.fs_name and os.path.lexists(old_path):
            ctx.apply_local_rename(node_id, old_path, old_path.parent, new_name, cl=cl_upd)
        else:
            # Same local name, or gone locally (the local delete path handles that).
            ctx.db.update_synced_item(node_id=node_id, cl=cl_upd)


def _rename_row(cl_item: Any, latest: Any) -> Dict[str, Any]:
    """What a cloud rename or move records of the cloud side: the new name,
    and the modified time only for an item whose content is judged by its
    checksum. For one with no checksum (a Google file) the modified time is
    the content baseline: advancing it here
    would take an edit that came with the rename as synced, and a kill
    before its download would leave the old content for good. Its download
    (ModifyLocalReg) records it."""
    row: Dict[str, Any] = {"cl_name": latest.cl_name}
    if latest.cl_checksum or cl_item.cl_checksum:
        row["cl_mtime"] = latest.cl_mtime
    return row


def _rewatch(ctx: "AccountSyncContext", old: Path, new: Path) -> None:
    if new.is_dir():
        ctx.fswatcher.remap_tree(old, new)
        ctx.fswatcher.watch_tree(new)


class MoveLocalItem(Work):
    """A cloud move: move the local item under the folder Drive has it in.

    It decides once, from the rows, with no `await` between reading them
    and the rename: the destination is where the cloud cache has the item
    now, not where it was when the operation was posted. When the move
    cannot be applied now, the work ends at once and holds nothing, so
    it never stands in the way of a newer operation on the item. What it
    waits for derives the move again from the rows, through the change
    intake (`requeue_cloud_moves`):

    - a local move or rename of the item not in the cloud yet (its `lmove`
      marker): the end of that MoveCloudItem (`_move_self`). A local move
      wins: its PATCH takes the item out of every other folder;
    - the new folder, or one above it, was deleted locally and that delete
      is being decided: the end of that decision, whatever it was
      (`ChangeSyncedDir._local_delete`); an item that the decision trashed
      along with the folder is asked of Drive then;
    - that delete is held by the deletion cap: the answer (APPLY decides
      it again, DISCARD_LOCAL_DELETES brings the folder down) or the
      folder back on disk (`brakes._prune`).

    Any other folder off disk is retried, then reported (SYNC_ERROR), as
    on main: one not brought down yet (a new folder, one kept and brought
    back after its local delete; its creation also reconciles it,
    `ReconcileDir`), one the ignore rules keep off disk, one not known
    yet, the watcher's delete delay before a decision starts, a decision
    that ended without settling the folder. A later run of this work that
    ends clears that notice (`clear_work_notices`). While it retries, a
    newer operation on the item queues behind it."""

    async def execute(self) -> None:
        ctx = self.context
        node_id = self.node_id
        node = ctx.db.get_node(node_id)
        cl_item = ctx.db.get_cl_item(node_id)
        fs_item = ctx.db.get_fs_item(node_id)
        if not node or not cl_item or not fs_item:
            return
        if ctx.db.get_sync_pref(f"{LMOVE_PREFIX}{node_id}") is not None:
            logger.info("Not moving node %s yet: its local move or rename is not in the cloud yet", node_id)
            return
        new_parent_id = resolve_parent_node(ctx.db, ctx.db.get_cl_parents(cl_item.cl_id))
        if new_parent_id is None:
            new_parent_id = self.kwargs.get("new_parent_id") or None  # 0: none named (local_delete_ended)
        if new_parent_id is None:
            raise RetryLater("destination folder is not on disk yet")  # in a folder not known yet
        if node.parent_id == new_parent_id:
            ctx.get_changer_work(node_id).new_op(CloudRename(new_name=cl_item.cl_name))
            return
        if ctx.l2c(node_id) and not ctx.is_ext_top(node_id):
            ctx.l2c_cloud_move(node_id, new_parent_id)
            return
        old_path_str = ctx.get_fs_path(node_id)
        new_parent_str = ctx.get_fs_path(new_parent_id)
        if not old_path_str:
            return
        if not new_parent_str or not Path(new_parent_str).is_dir():
            if ctx.move_out_of_synced_area(node_id, new_parent_id):
                return  # moved into an unsynced folder: its local copy is unsynced
            why = self._comes_back_later(new_parent_id)
            if why is None:
                raise RetryLater("destination folder is not on disk yet")
            logger.info("Not moving node %s yet: its new folder %s", node_id, why)
            return
        latest = ctx.latest_cloud_item(node_id) or cl_item
        old_path = Path(old_path_str)
        new_parent_dir = Path(new_parent_str)
        # A pure move keeps the local name; a move combined
        # with a rename takes the new cloud name.
        if latest.cl_name == cl_item.cl_name:
            wanted = fs_item.fs_name
        else:
            wanted = ctx.local_name_for(latest, new_parent_dir)
        node_upd = {"parent_id": new_parent_id}
        cl_upd = _rename_row(cl_item, latest)
        if os.path.lexists(old_path):
            ctx.apply_local_rename(node_id, old_path, new_parent_dir, wanted, node=node_upd, cl=cl_upd)
        else:
            ctx.db.update_synced_item(node_id=node_id, node=node_upd, fs={"fs_name": wanted}, cl=cl_upd)

    def _comes_back_later(self, folder_id: int) -> Optional[str]:
        """Why the folder `folder_id` (off disk) will be derived again
        without this work: the first folder from it upwards whose local
        delete is being decided or held by the deletion cap. None when
        nothing of that is under way."""
        ctx = self.context
        cur: Optional[int] = folder_id
        for _ in range(10000):
            if cur is None:
                return None
            path = ctx.get_fs_path(cur)
            if path and Path(path).is_dir():
                return None  # on disk from here up
            worker = ctx.changer_works.get(cur)
            if worker is not None and worker.get_sub_work_by(LocalDelete) is not None:
                return "was deleted locally and that is being decided"
            n = ctx.db.get_node(cur)
            cur = n.parent_id if n is not None else None
        return None


class CloudToLocalMixin(KeptMixin):
    """Account context methods for downloads and local deletes."""

    # -- cloud moves derived again from the rows (MoveLocalItem) ---------------------------

    def cloud_move_not_applied(self, node_id: int) -> Optional[NodeUpdate]:
        """The cloud move of a synced item that is not applied locally, as
        the change feed hands it in: the cache has the item in a known
        folder other than its node's parent. None when there is none, or
        when it is not derived here: a custom location hangs where it was
        set up; an item whose local move or rename is pending (its `lmove`
        marker) is placed by that MoveCloudItem, whose end asks again; an
        item gone from the cache or in no known folder is left to its
        removal (the change feed, or the replay's files.get)."""
        db = self.db
        node = db.get_node(node_id)
        cl = db.get_cl_item(node_id)
        if node is None or cl is None or node.parent_id is None or db.get_fs_item(node_id) is None:
            return None
        if self.is_ext_top(node_id) or db.get_sync_pref(f"{LMOVE_PREFIX}{node_id}") is not None:
            return None
        if db.get_cl_resource(cl.cl_id) is None:
            return None
        parent = resolve_parent_node(db, db.get_cl_parents(cl.cl_id))
        if parent is None or parent == node.parent_id or outside_synced_area(db, parent):
            return None  # outside the synced area: a removal, which the change feed hands in as such
        return NodeUpdate(node_id=node_id, parent_id=parent, sync_flags=node.sync_flags)

    def requeue_cloud_moves(self, node_ids: Iterable[int], why: str) -> int:
        """Post again, through the change intake, the cloud moves of these
        items that are not applied locally (cloud_move_not_applied). The
        intake decides as for a change from the feed (pending local moves,
        unsynced folders, custom locations), and keeps them while the
        account is paused, suspended or guarded. Returns how many."""
        updates = [u for u in (self.cloud_move_not_applied(n) for n in node_ids) if u is not None]
        if updates:
            logger.info("Cloud move(s) not applied locally yet: %d item(s) queued again (%s)", len(updates), why)
            self.handle_cloud_updates.handle_now(updates)
        return len(updates)

    def requeue_cloud_moves_into(self, folder_id: int, why: str) -> int:
        """requeue_cloud_moves for the items Drive has in the folder
        `folder_id` or in a folder below it."""
        cl_ids = self.db.get_subtree_cl_ids(folder_id)
        return self.requeue_cloud_moves(self.db.get_misplaced_in_cl_folders(cl_ids), why)

    async def local_delete_ended(self, folder_id: int, cl_ids: List[str], work: Work) -> None:
        """The local delete of a folder has been decided, whatever the
        outcome (kept and brought back, trashed, found back on disk, held
        by the deletion cap, failed). A cloud move that MoveLocalItem could
        not apply meanwhile, into the folder or below it (`cl_ids`, the
        subtree's cloud ids when the decision started), is derived again.
        An item whose folder is gone now (trashed with it: Drive reports
        the folder alone, not what was in it) is asked of Drive, and the
        answer goes through the change intake, as the replay of the cache
        does: a trashed one is removed locally by RemoveLocalItem, under
        its own checks. A cancelled decision is not followed up: the
        account stopped or paused (the start or the resume replays the
        cache), or the folder was deleted in the cloud."""
        if work.cancelled:
            return
        db = self.db
        why = f"the local delete of node {folder_id} has ended"
        moved = db.get_misplaced_in_cl_folders(cl_ids)
        self.requeue_cloud_moves(moved, why)
        updates: List[Any] = []
        for nid in moved:
            cl = db.get_cl_item(nid)
            if (cl is None or db.get_fs_item(nid) is None or db.get_cl_resource(cl.cl_id) is None
                    or resolve_parent_node(db, db.get_cl_parents(cl.cl_id)) is not None):
                continue
            try:
                f = await self.client.get_file(cl.cl_id)
            except NotFoundError:
                updates.extend(process_resources(db, removed_ids=[cl.cl_id]))
                continue
            # A restore can change the parent again. Cache the fresh destination
            # so a later folder change can resolve it without another file change.
            deferred: List[int] = []
            updates.extend(process_resources(db, [f], deferred=deferred))
            updates.extend(self.poller.defer_unknown_parents(deferred))
        if updates:
            logger.info("Cloud item(s) in a folder gone from Drive, asked again (%s): %d", why, len(updates))
            await self.handle_cloud_updates.handle_batch(updates)

    def local_move_ended(self, node_id: int, work: Work) -> None:
        """A local move or rename of `node_id` has ended (MoveCloudItem): a
        cloud move of it that came while its `lmove` marker was set was not
        posted (cloud_updates.py) and is derived again. After a local move
        nothing is left: its PATCH takes the item out of every other folder
        (the local move wins); after a rename alone, Drive's folder stays
        and the item is moved there. If that folder is not known yet (its
        change not read), the move is posted with no destination, as at the
        end of a folder's local delete: MoveLocalItem retries until the
        change feed brings the folder, then reports, as on main."""
        if work.cancelled:
            return
        if self.requeue_cloud_moves([node_id], f"the local move of node {node_id} has ended"):
            return
        db = self.db
        cl = db.get_cl_item(node_id)
        res = db.get_cl_resource(cl.cl_id) if cl is not None else None
        if (res is None or (res.props or {}).get("trashed") or db.get_fs_item(node_id) is None
                or self.is_ext_top(node_id) or db.get_sync_pref(f"{LMOVE_PREFIX}{node_id}") is not None):
            return
        parents = db.get_cl_parents(cl.cl_id)
        # No folder at all (Drive has it in none) is "not known" too: the move
        # must end reported, not skipped.
        parent = resolve_parent_node(db, parents) if parents else None
        if parent is None:
            logger.info("Moving node %s once Drive's folder for it is known: it is not yet", node_id)
            self.get_changer_work(node_id).new_op(CloudMove())
            return
        # Recheck the cached change as a whole. Normal intake applies a
        # rename before starting a download at the new path.
        node = db.get_node(node_id)
        if node and node.parent_id == parent:
            self.handle_cloud_updates.handle_now([NodeUpdate(node_id, parent, node.sync_flags)])

    def cancel_downloads_under(self, node_id: int) -> int:
        """Stop (and discard the partial bytes of) every running download of
        `node_id` or of an item below it. Returns how many were stopped."""
        stopped = 0
        for nid, works in list(self.downloads.items()):
            if not self._is_within(nid, node_id):
                continue
            for w in list(works):
                w.discard = True
                w.interrupt()
                stopped += 1
        if stopped:
            logger.info("Stopped %d download(s) under node %s: removed in the cloud", stopped, node_id)
        return stopped

    def _is_within(self, node_id: int, top_id: int) -> bool:
        cur: Optional[int] = node_id
        for _ in range(10000):
            if cur is None:
                return False
            if cur == top_id:
                return True
            n = self.db.get_node(cur)
            cur = n.parent_id if n is not None else None
        return False

    # -- local deletes caused by cloud deletes -------------------------------------------

    async def wait_for_cloud_delete(self, node_id: int, timeout: float = 30.0) -> bool:
        """Wait for a running cloud-delete removal (RemoveLocalItem) of
        `node_id` to finish. Returns whether there was one."""
        w = self.changer_works.get(node_id)
        sub = w._subs.get(CloudDelete) if w is not None else None
        if not isinstance(sub, RemoveLocalItem) or sub._task is None or sub._task.done():
            return False
        await asyncio.wait([sub._task], timeout=timeout)
        return True

    def apply_cloud_delete(self, node_id: int, p: Path) -> "CloudDeleteResult":
        """Apply a confirmed cloud delete to the local copy of `node_id` at
        `p`, with no await: first decide every item of the subtree (children
        before their folder), then act. A folder whose content is all exactly
        the last synced state goes to the trash as one item; otherwise each
        such item goes, and the rest is kept (yagds/sync/kept.py)."""
        res = CloudDeleteResult()
        plan: Dict[int, str] = {}
        self._plan_removal(node_id, p, plan)
        self._apply_removal(node_id, p, plan, res)
        return res

    def _plan_removal(self, nid: int, p: Path, plan: Dict[int, str]) -> bool:
        """Decide `nid` (and what is below it): "trash" (exactly synced, or
        KEEP_CLOUD), "gone" (not on disk), "conflict" (changed locally,
        waiting for the user), "upload" (changed locally, KEEP_LOCAL),
        "other" (something else is there now: kept as untracked content),
        "keepdir" (a folder holding kept content) or "fail" (cannot look).
        Returns whether nothing below `nid` is kept."""
        fs = self.db.get_fs_item(nid)
        if fs is None:
            plan[nid] = "other"
            return False
        try:
            st = os.lstat(p)
        except FileNotFoundError:
            plan[nid] = "gone"
            return True
        except OSError:
            plan[nid] = "fail"
            return False
        if fs.fs_type == FSItemType.DIR.value:
            if not statmod.S_ISDIR(st.st_mode):
                plan[nid] = "other"
                return False
            by_name = {c.fs_name: cid for cid, c in self.db.get_fs_children(nid).items()}
            try:
                entries = list(os.scandir(p))
            except OSError:
                plan[nid] = "fail"
                return False
            clean = True
            for entry in entries:
                if is_temp_download_file(entry.name):
                    continue  # our own partial download: removed
                cid = by_name.pop(entry.name, None)
                if cid is None or self.db.get_cl_item(cid) is None:
                    if not is_excluded_file(entry.name):
                        clean = False  # never synced (user-ignored included): kept
                    continue
                if not self._plan_removal(cid, Path(entry.path), plan):
                    clean = False
            for cid in by_name.values():
                plan[cid] = "gone"  # tracked but not on disk: only the rows are left
            plan[nid] = "trash" if clean else "keepdir"
            return clean
        if fs.fs_type != FSItemType.REG.value or not statmod.S_ISREG(st.st_mode):
            plan[nid] = "other"
            return False
        if self._same_as_synced(nid, p, st, fs):
            plan[nid] = "trash"
            return True
        policy = self.cloud_delete_policy(nid)
        if policy == ConflictResolution.KEEP_CLOUD:
            logger.info("%s was changed locally and deleted in the cloud; to the trash (policy KEEP_CLOUD)", p)
            plan[nid] = "trash"
            return True
        plan[nid] = "upload" if policy == ConflictResolution.KEEP_LOCAL else "conflict"
        return False

    def _apply_removal(self, nid: int, p: Path, plan: Dict[int, str], res: "CloudDeleteResult") -> None:
        what = plan.get(nid, "other")
        if what == "fail":
            res.failed.append(p)
            return
        if what == "gone":
            self.forget_kept(nid)
            self.db.delete_subtree(nid)
            return
        if what == "trash":
            is_dir = p.is_dir() and not p.is_symlink()
            if is_dir and not self._still_clean(nid, p, plan):
                # Something appeared in it since it was decided: decide again.
                plan.clear()
                self._plan_removal(nid, p, plan)
                if plan.get(nid) != "trash":
                    self._apply_removal(nid, p, plan, res)
                    return
            ok = move_to_trash(p) if is_dir else remove_local_item(p)
            if not ok:
                res.failed.append(p)
                return
            if is_dir:
                self.fswatcher.unwatch_tree(p)
            self.forget_kept(nid)
            self.db.delete_subtree(nid)
            return
        if what == "other":
            self.forget_kept(nid)
            self.db.delete_subtree(nid)
            res.kept.append(p)
            return
        if what in ("conflict", "upload"):
            # The conflict first, then the mark: a kill between the two
            # leaves a conflict on a still synced row, decided again later.
            if what == "conflict" and self.db.get_conflict(nid) is None:
                self.record_cloud_delete_conflict(nid, p)
            self.mark_cloud_delete_kept(nid)
            if what == "upload":
                res.upload.append(nid)
            else:
                res.kept.append(p)
            return
        # keepdir: act on what is inside, then keep the folder (unless
        # something in it could not be trashed: then nothing is marked and
        # the whole delete is applied again later).
        failed_before = len(res.failed)
        by_name = {c.fs_name: cid for cid, c in self.db.get_fs_children(nid).items()}
        try:
            entries = list(os.scandir(p))
        except OSError:
            res.failed.append(p)
            return
        for entry in entries:
            ep = Path(entry.path)
            if is_temp_download_file(entry.name):
                try:
                    os.unlink(ep)
                except OSError:
                    pass
                continue
            cid = by_name.pop(entry.name, None)
            if cid is None or cid not in plan:
                if not is_excluded_file(entry.name):
                    res.kept.append(ep)
                continue
            self._apply_removal(cid, ep, plan, res)
        for cid in by_name.values():
            if plan.get(cid) == "gone":
                self.forget_kept(cid)
                self.db.delete_subtree(cid)
        if len(res.failed) == failed_before:
            self.mark_cloud_delete_kept(nid)

    def _still_clean(self, nid: int, p: Path, plan: Dict[int, str]) -> bool:
        """The folder holds no entry its plan did not decide (names only)."""
        tracked = {c.fs_name for c in self.db.get_fs_children(nid).values()}
        try:
            entries = list(os.scandir(p))
        except OSError:
            return False
        for e in entries:
            if e.name in tracked:
                cid = self.db.find_node_by_fs_name(nid, e.name)
                if cid is not None and e.is_dir(follow_symlinks=False) and not self._still_clean(
                        cid.node_id, Path(e.path), plan):
                    return False
                continue
            if not (is_excluded_file(e.name) or is_temp_download_file(e.name)):
                return False
        return True

    def _same_as_synced(self, node_id: int, p: Path, st: os.stat_result, fs: Any) -> bool:
        """Whether the local file is still exactly what was last synced,
        decided as every other conflict decision is (local_differs_from_synced):
        with a last-synced checksum the bytes decide, even when the stat
        matches (a same-size edit whose mtime is the recorded one would be
        trashed as unmodified otherwise); without one, the exact stat. A
        wrong "same" here moves an edit to the trash, so the file is hashed."""
        cl = self.db.get_cl_item(node_id)
        return not local_differs_from_synced(p, st, fs, cl.cl_checksum if cl is not None else None)


class CloudDeleteResult:
    """What a cloud delete did locally: paths kept (changed or never synced),
    paths that could not be moved to the trash, and kept files to upload
    again (KEEP_LOCAL)."""

    def __init__(self) -> None:
        self.kept: List[Path] = []
        self.failed: List[Path] = []
        self.upload: List[int] = []
