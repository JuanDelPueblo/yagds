"""A new local link file.

A link file is identified by the file id inside it, never by its name:

* the id is a cloud child of this folder that has no local copy: the file
  is that Google file's local copy (matched, nothing sent), renamed to the
  name yagds gives it if it has another one (under an export option that
  gives the file an export, the export is placed instead and the link file
  removed, as on an option change);
* the id is a Google file synced elsewhere whose own link file is still at
  its place, or one not synced here at all: the file is a copy, and so is
  the Google file (files.copy into this folder, named after the local file);
  the local file is rewritten to link to the new copy;
* no id (not a link file yagds can read): nothing is sent.

A link file is never uploaded as an ordinary file. A failed copy keeps the
local file and posts a notice; the local link file is never deleted.
"""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, Optional

from ..drive.client import FILE_FIELDS, NotFoundError, PermissionDeniedError, ServerError, parse_rfc3339
from ..core.models import CloudItemType, FSItemType
from ..drive.poller import process_resources

from .base import RetryLater, escape_q, logger
from .fsops import fsync_dir
from .gdocs import google_cloud_name, is_gdlink_name, is_link_file_name, link_file_content, link_url, read_link_file

if TYPE_CHECKING:
    from .context import AccountSyncContext

COPY_MARKER = "gdcopy-"
COPY_PENDING_TTL = 600.0


def _stat_key(st: os.stat_result) -> tuple:
    return (st.st_ino, st.st_size, st.st_mtime_ns)


def _tracked_link_in_place(ctx: "AccountSyncContext", node_id: int, file_id: str) -> bool:
    """The Google file's own local link file is at its recorded place and
    still links to it: a new file with its id is a copy, not a move."""
    path = ctx.get_fs_path(node_id)
    if not path or not os.path.isfile(path):
        return False
    return read_link_file(Path(path)).get("file_id") == file_id


async def add_link_file(ctx: "AccountSyncContext", parent_id: int, parent_cl_id: str, name: str,
                        path: Path) -> None:
    """AddCloudItem for an untracked local link file (any client's)."""
    try:
        before = os.stat(path)
    except OSError:
        return
    fid = read_link_file(path).get("file_id")
    if not fid:
        logger.warning("GD-link file is invalid: %s has no Google file id; not syncing it", path)
        ctx.add_notice_once("INVALID_GD_LINK", f"{name} is not a link file yagds can read; it was not synced",
                            path)
        return
    ctx.clear_invalid_gd_link_notice(path)
    fid = str(fid)
    node = ctx.db.get_node_by_cl_id(fid)
    if node is None:
        # Not known here: it may still be a child of this folder not listed
        # yet. Ask Drive before deciding to copy it.
        try:
            f = await ctx.client.get_file(fid)
        except NotFoundError:
            _copy_failed(ctx, parent_cl_id, f"{COPY_MARKER}{name}", path, name,
                         "the original was deleted or is not shared with you")
            return
        except PermissionDeniedError:
            _copy_failed(ctx, parent_cl_id, f"{COPY_MARKER}{name}", path, name, "you cannot read the original")
            return
        if f.get("trashed"):
            _copy_failed(ctx, parent_cl_id, f"{COPY_MARKER}{name}", path, name, "the original is in the trash")
            return
        if parent_cl_id in (f.get("parents") or []):
            process_resources(ctx.db, [f])
            node = ctx.db.get_node_by_cl_id(fid)
    cl = ctx.db.get_cl_item(node.node_id) if node is not None else None
    if node is not None and cl is not None and ctx.db.get_fs_item(node.node_id) is None \
            and node.parent_id == parent_id and cl.cl_type == CloudItemType.GOOGLE.value:
        await _match(ctx, parent_id, name, path, node.node_id)
        return
    if node is not None and ctx.db.get_fs_item(node.node_id) is not None \
            and not _tracked_link_in_place(ctx, node.node_id, fid):
        # Its own link file is not at its place: this may be that file moved
        # (a copy and a delete). The scan pass decides by the id.
        # Retried: the re-run reaches defer_to_scan, which asks for that pass.
        raise RetryLater(f"{path} links to {fid}, whose own link file left its place")
    if not is_gdlink_name(name):
        # Another client's link file (.gdoc, .gsheet...) to a file that is
        # not a child here: not copied (only .gd* files are copied), and
        # never uploaded.
        logger.info("Not syncing %s: a link file to a Google file that is not in this folder", path)
        return
    await _copy(ctx, parent_id, parent_cl_id, name, path, fid, before)


def copy_pending(ctx: "AccountSyncContext", parent_id: int, name: str) -> bool:
    """A copy for the local link file `name` in this folder was sent and is
    not recorded yet: the Google file that copy made must not be matched to
    (or placed beside) that local file meanwhile; the copy's work records it."""
    parent_cl_id = ctx.cloud_id_of(parent_id)
    sent = ctx.db.get_cl_extra(parent_cl_id, f"{COPY_MARKER}{name}") if parent_cl_id else None
    try:
        # A marker left by a run that died (its local file gone since) stops
        # counting after a while.
        return bool(sent) and time.time() - float(sent) < COPY_PENDING_TTL
    except (TypeError, ValueError):
        return False


async def match_untracked_link(ctx: "AccountSyncContext", parent_id: int, parent_dir: Path, node_id: int,
                               cl_id: str) -> bool:
    """Cloud side of matching a local link file: before a Google file is brought
    down, an untracked link file in its folder (under any name, any
    client's) that links to it is its local copy. Linked (and renamed to
    yagds's name) instead of placing a second file. True if matched."""
    try:
        names = os.listdir(parent_dir)
    except OSError:
        return False
    for n in names:
        if not is_link_file_name(n) or ctx.db.find_node_by_fs_name(parent_id, n) is not None:
            continue
        p = parent_dir / n
        if not p.is_file() or p.is_symlink() or read_link_file(p).get("file_id") != cl_id:
            continue
        await _match(ctx, parent_id, n, p, node_id)
        return ctx.db.get_fs_item(node_id) is not None
    return False


async def _match(ctx: "AccountSyncContext", parent_id: int, name: str, path: Path, node_id: int) -> None:
    """Link the local file to the cloud child it
    names, then give it yagds's name for that Google file."""
    linked = await ctx.adopt(parent_id, name, path, node_id)
    if linked != node_id:
        return
    logger.info("Matched local link file %s to its Google file by id", path)
    cl = ctx.db.get_cl_item(node_id)
    if cl is None:
        return
    wanted = ctx.local_name_for(cl, path.parent)
    if wanted != name and os.path.lexists(path):
        try:
            ctx.apply_local_rename(node_id, path, path.parent, wanted)
        except OSError as exc:
            logger.info("Could not rename %s to %s: %s", path, wanted, exc)


async def _find_lost_copy(ctx: "AccountSyncContext", parent_cl_id: str, cloud_name: str,
                          since: float) -> Optional[Dict[str, Any]]:
    """A copy an earlier attempt made whose answer was lost: a same-named
    child created since that attempt that nothing tracks yet."""
    q = (f"trashed = false and '{escape_q(parent_cl_id)}' in parents and name = '{escape_q(cloud_name)}' "
         f"and mimeType contains 'application/vnd.google-apps.'")
    # Only a successful search can rule out a copy whose response was lost.
    files = await ctx.client.list_all_files(q, include_all_drives=True,
                                            fields=f"nextPageToken,files({FILE_FIELDS},createdTime)")
    best = None
    for f in files:
        if f.get("name") != cloud_name:
            continue
        known = ctx.db.get_node_by_cl_id(str(f.get("id")))
        if known is not None and ctx.db.get_fs_item(known.node_id) is not None:
            continue  # has a local copy already: not ours
        created = parse_rfc3339(f.get("createdTime")) or 0.0
        if created >= since - 5.0 and (best is None or created > best[0]):
            best = (created, f)
    return best[1] if best else None


async def _copy(ctx: "AccountSyncContext", parent_id: int, parent_cl_id: str, name: str, path: Path,
                fid: str, before: os.stat_result) -> None:
    """Copy the Google file into this folder and make
    the local file the new copy's link file."""
    cloud_name = google_cloud_name(name)
    marker = f"{COPY_MARKER}{name}"
    res: Optional[Dict[str, Any]] = None
    sent = ctx.db.get_cl_extra(parent_cl_id, marker)
    if sent:
        res = await _find_lost_copy(ctx, parent_cl_id, cloud_name, float(sent))
    if res is None:
        node = ctx.db.get_node_by_cl_id(fid)
        if node is not None and ctx.db.get_fs_item(node.node_id) is not None \
                and not _tracked_link_in_place(ctx, node.node_id, fid):
            return  # its original moved meanwhile: the scan decides
        try:
            st = os.stat(path)
        except OSError:
            return
        if _stat_key(st) != _stat_key(before):
            raise RetryLater(f"{path} changed before its Google file was copied")
        if not ctx.drive_write_ok(parent_id):
            return  # base_watch.py: its base folder is not the synced one now; the scan decides again later
        ctx.db.set_cl_extra(parent_cl_id, marker, str(time.time()))
        try:
            res = await ctx.client.copy_file(fid, name=cloud_name, parent_id=parent_cl_id,
                                             modified_time=before.st_mtime, guard=ctx.write_guard(parent_id))
        except NotFoundError:
            _copy_failed(ctx, parent_cl_id, marker, path, name, "the original was deleted or is not shared with you")
            return
        except PermissionDeniedError:
            _copy_failed(ctx, parent_cl_id, marker, path, name, "you do not have permission to copy it")
            return
        except ServerError:
            _copy_failed(ctx, parent_cl_id, marker, path, name, "Google Drive answered with a server error")
            return
        except BaseException:
            ctx.forget_listed(parent_cl_id)
            raise
    node_id = ctx.record_created(parent_id, res)
    new_id = str(res["id"])
    content = link_file_content(link_url(new_id, res), new_id, ctx.account.email)
    tmp = path.parent / f".~{new_id}-link.yagdsdl"
    try:
        tmp.write_bytes(content)
        mtime = ctx.db.get_cl_item(node_id).cl_mtime if ctx.db.get_cl_item(node_id) else 0.0
        if mtime:
            os.utime(tmp, (time.time(), mtime))
        try:
            now = os.stat(path)
        except FileNotFoundError:
            now = None
        if now is None or _stat_key(now) != _stat_key(before):
            # Changed or gone meanwhile: the copy stays in the cloud and comes
            # down as its own link file; the local file is left as it is.
            tmp.unlink(missing_ok=True)
            ctx.db.delete_cl_extra(parent_cl_id, marker)
            ctx.post_cloud_add(node_id)
            return
        os.replace(tmp, path)
        fsync_dir(path.parent)
    finally:
        tmp.unlink(missing_ok=True)
    st = os.stat(path)
    ctx.record_fs(node_id, name, FSItemType.REG, st)
    ctx.db.delete_conflict(node_id)
    ctx.db.delete_cl_extra(parent_cl_id, marker)
    ctx.db.add_act(act_type=1, parts={1: name})
    logger.info("Copied Google file %s as %s for the new local link file %s", fid, new_id, path)


def _copy_failed(ctx: "AccountSyncContext", parent_cl_id: str, marker: str, path: Path, name: str,
                 reason: str) -> None:
    ctx.db.delete_cl_extra(parent_cl_id, marker)
    logger.warning("Could not add %s: copying its Google file failed (%s)", path, reason)
    ctx.add_notice_once("FAILED_ADDING_GOOGLE_FILE",
                        f"{name} could not be added: copying its Google file failed ({reason}). "
                        f"The local file was kept and not uploaded.", path)
