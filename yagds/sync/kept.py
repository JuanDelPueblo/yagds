"""Content kept on disk after a cloud delete (round deletes-2).

A cloud delete (RemoveLocalItem) moves to the trash only what is exactly the
last synced state. What it keeps:

- a synced file changed locally since the last sync: a LOCAL_EDIT_CLOUD_DELETE
  conflict, decided by the policy. ALWAYS_ASK (the default) keeps the
  file and records a conflict for the user; KEEP_LOCAL uploads it again as a
  new item (its folders, if they went too, are made again in the cloud);
  KEEP_CLOUD moves it to the trash (never unlinked).
- items that were never synced (not uploaded yet, ignored by the user's rules,
  or untracked): not a conflict. They stay. A folder deleted in the cloud is
  not uploaded again for them: they stay on disk with a notice.

A kept item stays TRACKED (its local row, and the rows of the folders above it
that were deleted with it), with its cloud row removed and a `cdkept:` marker
in sync prefs, so it survives restarts, is never uploaded, adopted or moved in
the cloud by itself, and a new item made in a kept folder is not uploaded
either (there is no cloud folder for it). The user ends the state by answering
the conflict, or by deleting, renaming or moving the item: a kept item moved
somewhere synced is a new item there.
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

from ..core.config import is_excluded_file, is_temp_download_file
from .fswatcher import remove_local_item
from ..drive.client import NotFoundError
from ..core.models import (
    CloudModify,
    ConflictCase,
    ConflictRecord,
    ConflictResolution,
    LocalAdd,
    LocalRefresh,
    SyncFlag,
)

from ..drive.poller import outside_synced_area, parent_ids, resolve_parent_node
from ..core.ignore import resolve_collision_name
from .base import LMOVE_PREFIX, RetryLater, logger
from .conflicts import conflict_name
from .fsops import fsync_dir, move_to_trash, rename_no_replace

CDKEPT_PREFIX = "cdkept:"
KEPT_NOTICE = "REMOTE_DELETE_KEPT_LOCAL"


class KeptMixin:
    """Account context methods for content kept after a cloud delete."""

    # -- the state -------------------------------------------------------------------------

    def is_cloud_delete_kept(self, node_id: Optional[int]) -> bool:
        return node_id is not None and self.db.get_sync_pref(f"{CDKEPT_PREFIX}{node_id}") is not None

    def kept_area(self, node_id: Optional[int]) -> Optional[int]:
        """The topmost kept folder at or above `node_id`, or None when
        neither it nor a folder above it was kept after a cloud delete."""
        top: Optional[int] = None
        cur = node_id
        for _ in range(10000):
            if cur is None or cur <= 0:
                break
            if self.is_cloud_delete_kept(cur):
                top = cur
            n = self.db.get_node(cur)
            cur = n.parent_id if n is not None else None
        return top

    def cloud_delete_pending(self, node_id: Optional[int]) -> bool:
        """Is `node_id` or a folder above it being removed for a cloud delete
        that is not decided yet (RemoveLocalItem confirming it with Drive)?"""
        cur = node_id
        for _ in range(10000):
            if cur is None:
                return False
            if cur in self.removing_nodes:
                return True
            n = self.db.get_node(cur)
            cur = n.parent_id if n is not None else None
        return False

    def upload_blocked_for_cloud_delete(self, node_id: int) -> bool:
        """True when local edits must not be uploaded to the node's cloud id
        because the item is kept after a cloud delete or move-out, has a
        waiting LOCAL_EDIT_CLOUD_DELETE conflict, is being removed locally,
        or is being moved out of the synced area."""
        if self.is_cloud_delete_kept(node_id) or self.cloud_delete_pending(node_id):
            return True
        conflict = self.db.get_conflict(node_id)
        if conflict is not None and conflict.case == ConflictCase.LOCAL_EDIT_CLOUD_DELETE:
            return True
        return self.db.get_sync_pref(f"cmoveout:{node_id}") is not None

    def mark_cloud_delete_kept(self, node_id: int) -> None:
        """The cloud copy of `node_id` is gone and its local copy is kept:
        the marker first, then the cloud row (and its cached resource) goes,
        so no work can use the trashed cloud id again."""
        path = self.get_fs_path(node_id)
        cl = self.db.get_cl_item(node_id)
        self.db.set_sync_pref(f"{CDKEPT_PREFIX}{node_id}",
                              {"path": path, "cl_id": cl.cl_id if cl is not None else None})
        self.db.delete_sync_pref(f"{LMOVE_PREFIX}{node_id}")
        self.db.delete_sync_pref(f"cmoveout:{node_id}")
        if int(self.db.effective_flags(node_id)) == 0:
            # Being unsynced: moot, there is no cloud copy left to keep
            # unsynced. If it is made again (KEEP_LOCAL), it is synced.
            node = self.db.get_node(node_id)
            inherited = (self.db.new_child_flags(node.parent_id)
                         if node is not None and node.parent_id is not None else SyncFlag.UNSYNCED)
            self.db.commit_choice(node_id, inherited or SyncFlag.SYNCED)
        if cl is not None:
            self.db.delete_cl_item(node_id)
            if cl.cl_id:
                # The cached resource stays (cached as trashed, as
                # forget_removed leaves the top's): a listing page fetched
                # before the delete cannot bring the item back.
                self.db.delete_cl_refresh(cl.cl_id)
        self.removing_nodes.discard(node_id)

    def forget_kept(self, node_id: int) -> None:
        """Drop the kept markers of a subtree (DB only; called before its rows go)."""
        stack = [node_id]
        while stack:
            nid = stack.pop()
            self.db.delete_sync_pref(f"{CDKEPT_PREFIX}{nid}")
            stack.extend(n.node_id for n in self.db.get_node_children(nid))

    def note_kept(self, top_id: int, items: List[Path]) -> None:
        top_path = self.get_fs_path(top_id)
        if not top_path or not items:
            return
        names = ", ".join(str(k) for k in items[:5])
        self.add_notice_once(
            KEPT_NOTICE,
            f"{Path(top_path).name} was deleted in the cloud; {len(items)} item(s) in it were not synced or "
            f"changed locally, so they were kept on disk and are not uploaded: {names}",
            top_path, top_id)

    # -- deciding a changed file -----------------------------------------------------------

    def cloud_delete_policy(self, node_id: int) -> Optional[ConflictResolution]:
        """What to do with a synced file changed locally whose cloud copy is
        gone: None while a conflict on it waits for the user (a later policy
        change does not answer it), else the LOCAL_EDIT_CLOUD_DELETE policy."""
        existing = self.db.get_conflict(node_id)
        if existing is not None and existing.case == ConflictCase.LOCAL_EDIT_CLOUD_DELETE:
            return None
        if existing is not None:
            # A conflict about the cloud copy (an edit, an unsync) that is
            # moot now that the cloud copy is gone: decided again as this one.
            self.db.delete_conflict(node_id)
        return self.conflict_resolver.get_policy(ConflictCase.LOCAL_EDIT_CLOUD_DELETE)

    def record_cloud_delete_conflict(self, node_id: int, p: Path) -> None:
        cl = self.db.get_cl_item(node_id)
        logger.warning("%s was changed locally and deleted in the cloud; kept, waiting for a decision", p)
        self.db.add_conflict(ConflictRecord(
            node_id=node_id, case=ConflictCase.LOCAL_EDIT_CLOUD_DELETE, resolution=ConflictResolution.ALWAYS_ASK,
            path=str(p), cl_id=cl.cl_id if cl is not None else None,
            message=(f"{p.name} was deleted in the cloud but has local changes; it was kept. KEEP_LOCAL "
                     f"uploads it again, KEEP_CLOUD moves it to the trash."),
        ))

    # -- the user's answer, or the policy --------------------------------------------------

    async def answer_cloud_delete_conflict(self, node_id: int, resolution: ConflictResolution) -> bool:
        """The user's answer to a LOCAL_EDIT_CLOUD_DELETE conflict (from
        resolve_conflict; the record is still there). KEEP_CLOUD asks Drive
        again first: the record holds the delete as it was when it was made.
        A cloud file restored meanwhile is a plain KEEP_CLOUD download (the
        local edit kept as a conflict copy), never a local file trashed while
        its cloud copy is live. When Drive cannot be asked, nothing is touched
        and the conflict stays (False). The record goes once, after the last
        await: an answer is applied once."""
        conflict = self.db.get_conflict(node_id)
        if conflict is None or conflict.case != ConflictCase.LOCAL_EDIT_CLOUD_DELETE:
            return False
        restored: Optional[Dict[str, Any]] = None
        if resolution == ConflictResolution.KEEP_CLOUD:
            try:
                restored = await self.live_cloud_file(node_id)
            except Exception as exc:  # cannot confirm the delete: touch nothing, the conflict stays
                logger.warning("Could not check %s in the cloud before applying KEEP_CLOUD: %s", conflict.path, exc)
                return False
            again = self.db.get_conflict(node_id)
            if again is None or again.created_at != conflict.created_at:
                return False  # answered meanwhile (another answer, or the file went): not twice
        self.db.delete_conflict(node_id)
        # A kill here leaves the kept file with no conflict: it is asked
        # about again at the next start (redecide_kept_file), never dropped.
        if restored is not None and self.keep_cloud_restored(node_id, restored):
            return True
        await self.resolve_cloud_delete_conflict(node_id, resolution)
        return True

    def kept_cloud_id(self, node_id: int) -> Optional[str]:
        """The cloud id this node had: its cloud row, or the one its `cdkept:`
        marker recorded when the row went."""
        cl = self.db.get_cl_item(node_id)
        if cl is not None and cl.cl_id:
            return cl.cl_id
        mark = self.db.get_sync_pref(f"{CDKEPT_PREFIX}{node_id}")
        return mark.get("cl_id") if isinstance(mark, dict) else None

    async def live_cloud_file(self, node_id: int) -> Optional[Dict[str, Any]]:
        """Asks Drive again (files.get) whether this node's cloud file is
        still deleted, as RemoveLocalItem does before it touches the disk.
        Returns the resource when the file is live in a synced folder (it was
        restored from the Drive trash, say), None when it is gone (404,
        trashed, or outside every synced folder). Other errors are raised:
        a delete yagds cannot confirm never removes anything locally."""
        cl_id = self.kept_cloud_id(node_id)
        node = self.db.get_node(node_id)
        if not cl_id or node is None:
            return None
        try:
            f = await self.client.get_file(cl_id)
        except NotFoundError:
            return None
        if not f or f.get("trashed") or f.get("explicitlyTrashed"):
            return None
        parent = resolve_parent_node(self.db, parent_ids(f))
        if parent is None and self._in_restored_kept_folder(node_id, parent_ids(f)):
            # Live in a folder that was kept after its own cloud delete and
            # is back in Drive too, which yagds has not learnt yet (no cloud
            # row for it): not gone. Nothing is decided until it is known.
            raise RetryLater(f"the cloud folder of node {node_id} was restored and is not known locally yet")
        if parent is None or (parent != node.parent_id and outside_synced_area(self.db, parent)):
            return None
        return f

    def _in_restored_kept_folder(self, node_id: int, parents: List[str]) -> bool:
        """Is one of `parents` the cloud id a kept folder above `node_id` had?"""
        node = self.db.get_node(node_id)
        cur = node.parent_id if node is not None else None
        for _ in range(10000):
            if cur is None or cur <= 0:
                return False
            if self.is_cloud_delete_kept(cur) and self.kept_cloud_id(cur) in parents:
                return True
            n = self.db.get_node(cur)
            cur = n.parent_id if n is not None else None
        return False

    def keep_cloud_restored(self, node_id: int, f: Dict[str, Any]) -> bool:
        """KEEP_CLOUD for a kept file whose cloud copy was restored meanwhile
        (no await here: Drive was just asked). The cloud version wins and the
        local edit is kept as a conflict copy; nothing goes to the trash.

        - The change feed has not brought the restore yet: the node is that
          cloud file again (its cloud row from `f`, the kept marker gone),
          and the cloud version is downloaded over it, the local edit copied
          aside first (ModifyLocalReg, KEEP_CLOUD).
        - The feed brought it back already as another node (downloaded
          beside the kept file under a free name): the kept file is renamed
          to a conflict copy name (a new local item, uploaded as one), and
          that node's file takes the cloud name back.

        False when the node has no local file any more (nothing to keep)."""
        if self.db.get_fs_item(node_id) is None:
            return False
        other = self.db.get_node_by_cl_id(f["id"])
        if other is not None and other.node_id != node_id:
            return self._kept_aside_for(node_id, other.node_id)
        logger.info("Node %s is live in the cloud again: downloading it (KEEP_CLOUD)", node_id)
        self.cache_fresh_cloud(f)
        if self.db.get_cl_item(node_id) is None:
            self.record_cloud_write(node_id, f)
        self.db.delete_sync_pref(f"{CDKEPT_PREFIX}{node_id}")
        self.get_changer_work(node_id, force=True).new_op(CloudModify(overwrite_local_changes=True))
        return True

    def _kept_aside_for(self, node_id: int, other_id: int) -> bool:
        p_str = self.get_fs_path(node_id)
        if not p_str or not os.path.isfile(p_str):
            return False
        p = Path(p_str)
        for _ in range(50):
            name = resolve_collision_name(p.parent, conflict_name(p.name))
            try:
                rename_no_replace(p, p.parent / name)
            except FileExistsError:
                continue
            break
        else:
            raise RetryLater(f"no free name to keep the local copy of {p}")
        fsync_dir(p.parent)
        logger.info("Kept the local version of %s as %s: its cloud file is live again (KEEP_CLOUD)", p, name)
        self.db.update_synced_item(node_id=node_id, fs={"fs_name": name})
        self.kept_item_moved(node_id)  # a new local item under its conflict name
        other = self.db.get_node(other_id)
        ofs = self.db.get_fs_item(other_id)
        ocl = self.db.get_cl_item(other_id)
        opath = self.get_fs_path(other_id)
        node_parent = p.parent
        if other is None or ofs is None or ocl is None or not opath or Path(opath).parent != node_parent:
            return True
        wanted = self.local_name_for(ocl, node_parent)
        if wanted != ofs.fs_name and wanted == p.name and os.path.lexists(opath) and not os.path.lexists(p):
            try:
                self.apply_local_rename(other_id, Path(opath), node_parent, wanted)
            except Exception as exc:  # the cloud version stays under its free name
                logger.info("Could not rename %s back to %s: %s", opath, wanted, exc)
        return True

    async def resolve_cloud_delete_conflict(self, node_id: int, resolution: ConflictResolution) -> None:
        """A decision on a LOCAL_EDIT_CLOUD_DELETE conflict (the caller removed
        the conflict record). An answer that cannot be carried out now (no
        network, a trash that fails) puts the conflict back."""
        if self.db.get_fs_item(node_id) is None:
            return
        try:
            if self.is_paused or self.suspended or self.guarded:
                raise RuntimeError("the account is paused")
            if resolution == ConflictResolution.KEEP_LOCAL:
                await self.keep_local_after_cloud_delete(node_id)
            elif resolution == ConflictResolution.KEEP_CLOUD:
                if not self.trash_kept_file(node_id):
                    raise OSError("could not move the file to the trash")
            else:
                raise ValueError("not an answer to this conflict")
        except Exception as exc:
            logger.warning("Could not apply %s to the kept file %s: %s", resolution.value, node_id, exc)
            p = self.get_fs_path(node_id)
            if p and self.db.get_fs_item(node_id) is not None and self.db.get_conflict(node_id) is None:
                self.record_cloud_delete_conflict(node_id, Path(p))

    def kept_in_flight(self) -> set:
        """Kept nodes whose KEEP_LOCAL work is running (its conflict record
        gone, its folders being made again): not decided a second time."""
        busy = self.__dict__.get("_kept_in_flight")
        if busy is None:
            busy = self.__dict__["_kept_in_flight"] = set()
        return busy

    async def keep_local_after_cloud_delete(self, node_id: int) -> None:
        """KEEP_LOCAL: the kept file is uploaded again as a new item. The
        kept folders above it are made again in the cloud first (each then
        rescanned, so what they hold is uploaded as well: their folder exists
        in the cloud again).

        A download-only item (oneway.py), or one in a download-only folder,
        is never uploaded: the answer leaves it kept on disk as it is (still
        tracked as kept, so no scan takes it for a new item) and reports it."""
        node = self.db.get_node(node_id)
        if node is not None and (self.c2l(node_id) or self.c2l(node.parent_id)):
            path = self.get_fs_path(node_id)
            self.oneway_notice(node_id, path, f"{Path(path or '').name} was deleted in the cloud and kept locally. "
                                              f"It is download-only, so it was not uploaded again; it stays on "
                                              f"disk.")
            return
        busy = self.kept_in_flight()
        if node_id in busy:
            return
        busy.add(node_id)
        try:
            await self._keep_local_after_cloud_delete(node_id)
        finally:
            busy.discard(node_id)

    async def _keep_local_after_cloud_delete(self, node_id: int) -> None:
        chain: List[int] = []
        cur = self.db.get_node(node_id)
        while cur is not None and cur.parent_id is not None and self.is_cloud_delete_kept(cur.parent_id):
            chain.append(cur.parent_id)
            cur = self.db.get_node(cur.parent_id)
        for fid in reversed(chain):
            node = self.db.get_node(fid)
            fs = self.db.get_fs_item(fid)
            parent_cl = self.cloud_id_of(node.parent_id) if node is not None else None
            if node is None or fs is None or not parent_cl:
                raise OSError(f"the folder above kept node {node_id} has no cloud folder to be made in")
            async with self.dir_semaphore:
                res = await self.client.create_folder(name=fs.fs_name, parent_id=parent_cl,
                                                      guard=self.write_guard(fid))
            self.record_cloud_write(fid, res)
            self.mark_listed(res["id"])
            self.db.delete_sync_pref(f"{CDKEPT_PREFIX}{fid}")
            logger.info("Made %s again in the cloud for a kept local file", fs.fs_name)
        node = self.db.get_node(node_id)
        fs = self.db.get_fs_item(node_id)
        if node is None or fs is None or node.parent_id is None:
            return
        parent_id, name = node.parent_id, fs.fs_name
        self.forget_kept(node_id)
        self.db.delete_subtree(node_id)
        logger.info("Uploading the kept %s again as a new item (KEEP_LOCAL)", name)
        self.get_changer_work(parent_id, is_dir=True).new_op(LocalAdd(name=name))
        for fid in chain:
            if self.db.get_fs_item(fid) is not None:
                self.get_changer_work(fid, is_dir=True).new_op(LocalRefresh())
        if chain:
            self.requeue_local_moves()  # moves into those folders that waited for them

    def trash_kept_file(self, node_id: int) -> bool:
        """KEEP_CLOUD: the kept file goes to the trash (never unlinked); then
        the kept folders above it that hold nothing else go too."""
        p = self.get_fs_path(node_id)
        node = self.db.get_node(node_id)
        if p is None or node is None:
            return True
        if not remove_local_item(p):
            return False
        logger.info("Moved the kept %s to the trash (KEEP_CLOUD)", p)
        self.forget_kept(node_id)
        self.db.delete_subtree(node_id)
        self.prune_kept_folders(node.parent_id)
        return True

    def prune_kept_folders(self, folder_id: Optional[int]) -> None:
        """Kept folders that no longer hold anything (built-in excluded names
        aside) go to the trash, from `folder_id` up."""
        cur = folder_id
        while cur is not None and self.is_cloud_delete_kept(cur):
            path = self.get_fs_path(cur)
            node = self.db.get_node(cur)
            if path is None or node is None or self.db.get_fs_children(cur):
                return
            try:
                entries = list(os.scandir(path))
            except FileNotFoundError:
                entries = []
            except OSError:
                return
            if any(not is_excluded_file(e.name) and not is_temp_download_file(e.name) for e in entries):
                return
            if os.path.lexists(path) and not move_to_trash(path):
                return
            self.fswatcher.unwatch_tree(Path(path))
            self.forget_kept(cur)
            self.db.delete_subtree(cur)
            cur = node.parent_id

    def redecide_kept_file(self, node_id: int) -> bool:
        """A kept file seen changed with no conflict waiting (a kill between
        the decision and its record, an answer given while the daemon was
        stopped that could not be carried out): ask again. True when the
        file is a kept one (nothing to upload)."""
        if self.db.get_cl_item(node_id) is not None or not self.is_cloud_delete_kept(node_id):
            return False
        node = self.db.get_node(node_id)
        if node is not None and (self.c2l(node_id) or self.c2l(node.parent_id)):
            # Download-only (oneway.py): KEEP_LOCAL could never upload it, so
            # its edits are not asked about again; reported once per change.
            self.oneway_gate_modify(node_id)
            return True
        p = self.get_fs_path(node_id)
        if (p and os.path.isfile(p) and self.db.get_conflict(node_id) is None
                and node_id not in self.kept_in_flight()):
            self._decide_kept_again(node_id, Path(p))
        return True

    def _decide_kept_again(self, node_id: int, p: Path) -> None:
        """A kept file with no conflict waiting: the conflict again, then the
        policy if it is not ALWAYS_ASK, applied as an answer (KEEP_CLOUD asks
        Drive again first; the record goes once, there)."""
        self.record_cloud_delete_conflict(node_id, p)
        policy = self.conflict_resolver.get_policy(ConflictCase.LOCAL_EDIT_CLOUD_DELETE)
        if policy in (ConflictResolution.KEEP_LOCAL, ConflictResolution.KEEP_CLOUD):
            asyncio.ensure_future(self.answer_cloud_delete_conflict(node_id, policy))

    def reask_kept_files(self) -> None:
        """At start: every kept file with no conflict waiting (a kill after
        an answer removed the record and before its work was done, or after
        a KEEP_LOCAL policy decision and before its upload) is decided again,
        whether or not a scan sees it changed: by the policy, or a conflict
        for the user under ALWAYS_ASK. A kept file is never left silent."""
        for key in list(self.db.list_sync_prefs(CDKEPT_PREFIX)):
            try:
                node_id = int(key[len(CDKEPT_PREFIX):])
            except ValueError:
                continue
            fs = self.db.get_fs_item(node_id)
            p = self.get_fs_path(node_id)
            if (fs is None or self.db.get_cl_item(node_id) is not None or self.db.get_conflict(node_id) is not None
                    or node_id in self.kept_in_flight() or not p or not os.path.isfile(p) or os.path.islink(p)):
                continue
            self._decide_kept_again(node_id, Path(p))

    # -- the user acts on a kept item ------------------------------------------------------

    def kept_item_moved(self, node_id: int) -> None:
        """A kept item was renamed or moved locally (its new place is in the
        DB already): it is no longer the kept copy of anything. It stops being
        tracked (its conflict goes) and is a new item at its new place:
        uploaded there if that folder is in the cloud, else kept with the
        rest of a kept folder."""
        node = self.db.get_node(node_id)
        fs = self.db.get_fs_item(node_id)
        if node is None or fs is None or node.parent_id is None:
            return
        parent_id, name = node.parent_id, fs.fs_name
        logger.info("Node %s, kept after a cloud delete, was moved locally to %s; it is a new item there",
                    node_id, name)
        self.forget_kept(node_id)
        self.drop_move_markers(node_id)
        self.db.delete_subtree(node_id)
        self.get_changer_work(parent_id, is_dir=True).new_op(LocalAdd(name=name))


__all__ = ["CDKEPT_PREFIX", "KEPT_NOTICE", "KeptMixin"]

