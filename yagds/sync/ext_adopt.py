"""Adopting a populated custom location: the comparison pass.

A custom location can be set up over a folder that already holds files
(an earlier sync client's copy of the Drive folder, say). Before anything
in it goes live, one pass compares the local folder with its cloud folder,
folder by folder, by name, with the rules of a first sync of the base
folder (the same `adopt` and link-file matching the download path uses):

* a local folder with the name of a cloud folder is linked to it;
* a local file with identical content (MD5) is linked with no transfer;
  with several same-name cloud files, to the one it is identical to;
* a local file whose content differs becomes a LOCAL_EDIT_CLOUD_EDIT
  conflict; neither side is changed until it is answered;
* a link file is matched to its Google file by the id inside it, an
  export by its name and modified time.

While the pass runs, the custom location is in `ctx.ext_adopting`: no work
runs in it (get_changer_work hands out NoWork) and its cloud changes wait
(ext_cloud_hook). The pass sends no write to Drive and writes nothing on
disk except the rename of a matched link file to yagds's name for it.
Nothing is deleted: an item is tracked only once it is linked, so an item
on one side only has no last-synced row and can never read as a deletion.

When the pass has finished, the location goes live: a scan pass uploads
what is local only (through AddCloudItem, which matches again before it
creates anything), and a cloud refresh downloads what is in the cloud only
and not in conflict. The marker `ext_adopt:<node>` in sync_prefs is set
before the location's rows are written and removed only when the pass
has finished, so a restart compares again before anything goes live.
"""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path
from typing import TYPE_CHECKING, Dict, List, Optional, Tuple

from ..drive.client import LocalFileModifiedError, ReauthRequiredError
from ..core.models import CloudItemType, FSItemType
from ..drive.poller import process_resources_async

from .adoption import unsuffixed_name
from .base import escape_q, logger
from .cloud_to_local import name_on_disk
from .gdlink_add import copy_pending, match_untracked_link
from .gdocs import is_link_file_name

if TYPE_CHECKING:
    from .context import AccountSyncContext

EXT_ADOPT_PREFIX = "ext_adopt:"
# Files compared (MD5 read) at once within one folder.
COMPARE_CONCURRENCY = 4


def adopt_key(top: int) -> str:
    return f"{EXT_ADOPT_PREFIX}{top}"




class AdoptStats:
    def __init__(self) -> None:
        self.compared = 0
        self.linked = 0
        self.conflicts = 0


async def _list_once(ctx: "AccountSyncContext", node_id: int) -> None:
    """List a cloud folder of the location that was never listed on its
    own (a first listing is not trusted to be complete), as ReconcileDir
    does. Reads only. Its updates go through the cloud-update handler,
    which holds them while the location is being adopted."""
    cl = ctx.db.get_cl_item(node_id)
    if cl is None or not cl.cl_id or ctx.db.get_cl_refresh_time(cl.cl_id) is not None:
        return
    q = f"trashed = false and '{escape_q(cl.cl_id)}' in parents"
    async with ctx.refresh_semaphore:
        started = time.time()
        files, trusted = await ctx.list_checked(q)
    updates = await process_resources_async(ctx.db, files)
    if trusted:
        ctx.mark_listed(cl.cl_id, started)
    if updates:
        await ctx.handle_cloud_updates.handle_batch(updates)


async def _compare_child(ctx: "AccountSyncContext", parent_id: int, parent_dir: Path, child_id: int,
                         stats: AdoptStats) -> Optional[Tuple[int, Path]]:
    """Match one cloud child with no local row to the local entry at its
    name, with AddLocalItem's rules (cloud_to_local.py) but without the
    download. Returns (node, path) of a linked folder, to be compared next."""
    db = ctx.db
    cl = db.get_cl_item(child_id)
    if cl is None or db.get_fs_item(child_id) is not None or db.get_conflict(child_id):
        return None
    is_dir = cl.cl_type == CloudItemType.FOLDER.value
    local_name = ctx.local_name_for(cl, parent_dir)
    target = parent_dir / local_name
    if ctx.ignore_matcher.ignores_drive_path(target, is_dir=is_dir):
        return None
    if cl.cl_type == CloudItemType.GOOGLE.value and not os.path.lexists(target):
        # A link file under another name (another client's) that holds
        # the Google file's id is its local copy.
        if await match_untracked_link(ctx, parent_id, parent_dir, child_id, cl.cl_id):
            stats.compared += 1
            stats.linked += 1
        return None
    on_disk = name_on_disk(parent_dir, local_name)
    if on_disk is None or on_disk != local_name:
        return None  # nothing there (a download), or another spelling (another item)
    if db.find_node_by_fs_name(parent_id, on_disk) is not None:
        return None
    if cl.cl_type == CloudItemType.GOOGLE.value and copy_pending(ctx, parent_id, local_name):
        return None
    if not ctx.local_can_match(target, cl) or ctx.claimed_by_other(target, child_id):
        return None  # another type: both are kept, the scan and the refresh give them distinct names
    stats.compared += 1
    linked = await ctx.adopt(parent_id, local_name, target, child_id)
    if linked is None:
        if db.get_conflict(child_id) is not None:
            stats.conflicts += 1
        return None
    stats.linked += 1
    if is_dir:
        return linked, target
    return None


async def _compare_numbered(ctx: "AccountSyncContext", parent: int, folder: Path,
                            stats: AdoptStats) -> None:
    """Match numbered copies after exact names, before downloads can race the local scan."""
    remaining = ctx.db.get_cl_children_without_fs(parent)
    if not remaining:
        return
    by_name = {}
    for node_id, cl in remaining.items():
        if cl.cl_type != CloudItemType.BLOB.value or ctx.db.get_conflict(node_id):
            continue
        name = ctx.local_name_for(cl, folder)
        if not ctx.ignore_matcher.ignores_drive_path(folder / name):
            by_name.setdefault(name, []).append(cl)
    if not by_name:
        return
    for name in await asyncio.to_thread(os.listdir, folder):
        original = unsuffixed_name(name)
        if original not in by_name or is_link_file_name(name):
            continue
        path = folder / name
        if ctx.ignore_matcher.ignores_drive_path(path) or ctx.db.find_node_by_fs_name(parent, name):
            continue
        for cl in by_name[original]:
            if not ctx.local_can_match(path, cl) or ctx.claimed_by_other(path, cl.node_id):
                break
            stats.compared += 1
            try:
                linked = await ctx.adopt(parent, name, path, cl.node_id, require_identical=True)
            except (OSError, LocalFileModifiedError) as exc:
                logger.info("Could not compare %s during adoption: %s", path, exc)
                break
            if linked is not None:
                stats.linked += 1
                break


async def compare_ext_location(ctx: "AccountSyncContext", top: int) -> AdoptStats:
    """The comparison pass over one custom location, folder by folder from
    its top. Already linked folders (an earlier, interrupted pass) are
    walked too. Raises on a failed listing; the caller retries."""
    stats = AdoptStats()
    base = ctx.top_base_path(top)
    if base is None:
        return stats
    sem = asyncio.Semaphore(COMPARE_CONCURRENCY)
    queue: List[Tuple[int, Path]] = [(top, base)]
    while queue:
        if not ctx.is_ext_top(top):
            return stats  # unsynced meanwhile
        node_id, folder = queue.pop()
        if not folder.is_dir() or folder.is_symlink():
            continue
        await _list_once(ctx, node_id)
        children: Dict[int, object] = dict(ctx.db.get_cl_children(node_id))
        for child_id in children:
            fs = ctx.db.get_fs_item(child_id)
            cl = ctx.db.get_cl_item(child_id)
            if fs is not None and cl is not None and cl.cl_type == CloudItemType.FOLDER.value \
                    and fs.fs_type == FSItemType.DIR.value and not ctx.is_ext_top(child_id):
                queue.append((child_id, folder / fs.fs_name))

        async def one(child_id: int) -> None:
            try:
                found = await _compare_child(ctx, node_id, folder, child_id, stats)
            except LocalFileModifiedError as exc:
                logger.info("Not comparing %s now (%s); it is matched again when it is added", folder, exc)
                return
            except ReauthRequiredError:
                raise
            except OSError as exc:
                logger.warning("Could not compare an item in %s: %s", folder, exc)
                return
            if found is not None:
                queue.append(found)

        async def same_name(group: List[int]) -> None:
            # Cloud items with one local name are compared one after the
            # other: the first match (or conflict) claims the local file.
            async with sem:
                for child_id in group:
                    await one(child_id)

        groups: Dict[str, List[int]] = {}
        for c in children:
            cl = ctx.db.get_cl_item(c)
            if cl is not None and ctx.db.get_fs_item(c) is None:
                groups.setdefault(ctx.local_name_for(cl, folder).casefold(), []).append(c)
        await asyncio.gather(*(same_name(g) for g in groups.values()))
        await _compare_numbered(ctx, node_id, folder, stats)
    return stats


async def run_ext_adoption(ctx: "AccountSyncContext", top: int) -> None:
    """Compare, then go live. Counted as pending work (`_busy`) for as long
    as it runs. A failed listing is retried; nothing goes live until the
    pass has finished."""
    name = ctx.ext_title(top)
    base = ctx.top_base_path(top)
    logger.info("Custom location %s (%s): comparing the local folder with Drive before anything is "
                "transferred", base, name)
    attempt = 0
    while True:
        if not ctx.is_ext_top(top):
            return
        try:
            stats = await compare_ext_location(ctx, top)
            break
        except asyncio.CancelledError:
            raise
        except ReauthRequiredError:
            logger.warning("Custom location %s: login rejected; comparing again after the next login", base)
            return
        except Exception as exc:
            attempt += 1
            wait = min(60.0, 0.5 * 2 ** min(attempt, 7))
            logger.warning("Custom location %s: comparing failed (%s); trying again in %.1f s", base, exc, wait)
            await asyncio.sleep(wait)
    if not ctx.is_ext_top(top):
        return
    logger.info("Custom location %s: %d item(s) compared, %d linked with no transfer, %d conflict(s); "
                "going live now", base, stats.compared, stats.linked, stats.conflicts)
    ctx.ext_adopting.discard(top)
    ctx.db.delete_sync_pref(adopt_key(top))
    if not ctx.is_ext_top(top) or ctx.top_halted(top):
        return
    # While paused, what this posts is dropped; resume scans and refreshes
    # every mounted top, as for any other base folder.
    await ctx.ext_go_live(top)
