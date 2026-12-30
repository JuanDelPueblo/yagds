"""Local names, renames and adoption of matching cloud children.
"""

from __future__ import annotations

import asyncio
import os
import stat as statmod
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from ..core.config import MIME_GOOGLE_FOLDER, get_timings
from ..drive.client import LocalFileModifiedError
from ..core.ignore import resolve_collision_name
from ..core.models import (
    CloudItem,
    CloudItemType,
    CloudRefresh,
    ConflictCase,
    ConflictRecord,
    ConflictResolution,
    FSItemType,
    LocalRefresh,
)
from ..drive.poller import process_resources

from .base import INTENT_PREFIX, RetryLater, _LOCAL_DUP_RE, _cl_row, escape_q, logger
from .cloud_to_local import _rewatch
from .fsops import fs_ino, fsync_dir, md5_of, rename_no_replace
from .gdocs import read_link_file


def matches_blob(cl: CloudItem, digest: str) -> bool:
    return bool(cl.cl_checksum and digest == cl.cl_checksum.lower().removeprefix("md5:"))


def unsuffixed_name(local_name: str) -> Optional[str]:
    """Return the original name for a possible numbered copy such as x (2).txt."""
    match = _LOCAL_DUP_RE.search(local_name)
    return local_name[:match.start()] + local_name[match.end():] if match else None


class AdoptionMixin:
    """Account context methods for local names and adoption."""

    # -- local names and renames ---------------------------------------------------------

    def free_name(self, parent_dir: Path, wanted: str) -> str:
        """A name in `parent_dir` nothing holds yet: `wanted`, else "wanted (2)", ..."""
        return resolve_collision_name(parent_dir, wanted)

    @staticmethod
    def local_can_match(path: Path, cl: CloudItem) -> bool:
        """Whether the untracked local entry at `path` could be the local copy
        of `cl` (same kind: folder for a folder, regular file for a file)."""
        try:
            st = os.lstat(path)
        except OSError:
            return False
        if cl.cl_type == CloudItemType.FOLDER.value:
            return statmod.S_ISDIR(st.st_mode)
        return statmod.S_ISREG(st.st_mode)

    def claimed_by_other(self, path: Path, node_id: int) -> bool:
        """An open conflict of another node already stands for this local path."""
        p = str(path)
        return any(c.path == p and c.node_id != node_id for c in self.db.list_conflicts())

    def apply_local_rename(self, node_id: int, old_path: Path, new_dir: Path, wanted: str,
                           node: Optional[Dict[str, Any]] = None, cl: Optional[Dict[str, Any]] = None) -> str:
        """Rename or move a synced local item for a cloud rename or move and
        record it. Never replaces anything: a taken name
        gets the next free "name (N)". An intent row is written first, so a
        crash between the rename and the DB update is finished at start-up
        (reconcile_intents) instead of looking like a delete plus a new file."""
        st = os.lstat(old_path)
        own = (st.st_dev, st.st_ino) if new_dir == old_path.parent else None
        key = f"{INTENT_PREFIX}{node_id}"
        name = old_path.name
        for _ in range(50):
            name = resolve_collision_name(new_dir, wanted, own_ino=own)
            dst = new_dir / name
            if dst == old_path:
                break
            self.db.set_sync_pref(key, {"old": str(old_path), "new": str(dst), "ino": fs_ino(st),
                                        "fs_name": name, "node": node or {}, "cl": cl or {}})
            logger.info("Renaming %s to %s for a cloud rename or move of node %s", old_path, dst, node_id)
            try:
                rename_no_replace(old_path, dst)
            except FileExistsError:
                continue
            except OSError:
                self.db.delete_sync_pref(key)
                raise
            fsync_dir(new_dir)
            if new_dir != old_path.parent:
                fsync_dir(old_path.parent)
            _rewatch(self, old_path, dst)
            break
        else:
            self.db.delete_sync_pref(key)
            raise RetryLater(f"no free name for {wanted} in {new_dir}")
        self.db.update_synced_item(node_id=node_id, node=node, fs={"fs_name": name}, cl=cl)
        self.db.delete_sync_pref(key)
        return name

    def reconcile_intents(self) -> None:
        """Finish local renames a crash interrupted: the item is identified by
        its inode, so a rename that happened is recorded and one that did not
        is forgotten. Runs at start-up before anything else looks at the tree."""
        for key, it in self.db.list_sync_prefs(INTENT_PREFIX).items():
            try:
                node_id = int(key[len(INTENT_PREFIX):])
            except ValueError:
                self.db.delete_sync_pref(key)
                continue

            def ino_at(p: str) -> Optional[str]:
                try:
                    return fs_ino(os.lstat(p))
                except OSError:
                    return None

            if (self.db.get_node(node_id) is not None and ino_at(it["new"]) == it["ino"]
                    and ino_at(it["old"]) != it["ino"]):
                self.db.update_synced_item(node_id=node_id, node=it.get("node") or None,
                                           fs={"fs_name": it["fs_name"]}, cl=it.get("cl") or None)
                logger.info("Recorded a local rename a crash interrupted: %s -> %s", it["old"], it["new"])
            self.db.delete_sync_pref(key)

    # -- matching and adoption --------------------

    async def find_matching_cloud_child(self, parent_id: int, local_name: str, is_dir: bool) -> Optional[int]:
        """A cloud child of `parent_id` with this local name and type and no local row."""
        parent_path = Path(self.get_fs_path(parent_id) or self.root_path)

        def _from_db() -> Optional[int]:
            for child_id, cl in self.db.get_cl_children_without_fs(parent_id).items():
                if (cl.cl_type == CloudItemType.FOLDER.value) != is_dir:
                    continue
                if self.local_name_for(cl, parent_path) == local_name:
                    return child_id
            return None

        found = _from_db()
        if found is not None:
            return found
        parent_cl_id = self.cloud_id_of(parent_id)
        if not parent_cl_id:
            return None
        refreshed = self._session_listed.get(parent_cl_id)
        if refreshed is not None and time.monotonic() - refreshed < get_timings().match_trust_window:
            return None
        cloud_name = local_name
        mime_test = "=" if is_dir else "!="
        q = (f"trashed = false and '{escape_q(parent_cl_id)}' in parents and name = '{escape_q(cloud_name)}' "
             f"and mimeType {mime_test} '{MIME_GOOGLE_FOLDER}'")
        async with self.match_semaphore:
            refreshed = self._session_listed.get(parent_cl_id)
            if refreshed is not None and time.monotonic() - refreshed < get_timings().match_trust_window:
                return _from_db()  # listed while this one waited its turn
            files = await self.client.list_all_files(q, include_all_drives=True)  # also in shared drives
        exact = [f for f in files if f.get("name") == cloud_name]
        if exact:
            updates = process_resources(self.db, exact)
            # Not dispatched: the caller adopts the match itself.
            del updates
        return _from_db()

    def _same_name_siblings(self, parent_id: int, local_name: str, cl_type: str) -> List[int]:
        """Cloud children of `parent_id` with this local name and cloud type,
        no local row and no open conflict."""
        parent_path = Path(self.get_fs_path(parent_id) or self.root_path)
        out = []
        for child_id, c in self.db.get_cl_children_without_fs(parent_id).items():
            if c.cl_type != cl_type or self.db.get_conflict(child_id):
                continue
            if self.local_name_for(c, parent_path) == local_name:
                out.append(child_id)
        return out

    async def adopt(self, parent_id: int, local_name: str, path: Path, node_id: int,
                    require_identical: bool = False) -> Optional[int]:
        """Link an untracked local item to a cloud node of the same name.
        Returns the node it was linked to, or None.

        Identical content (or both folders) is linked with no transfer. With
        several same-name cloud files, the local file is linked to the one
        it is identical to, whichever that is. Different content becomes a
        LOCAL_EDIT_CLOUD_EDIT conflict on `node_id` and neither side is
        changed; with require_identical nothing is
        recorded."""
        cl = self.db.get_cl_item(node_id)
        if cl is None:
            return None
        if self.db.get_fs_item(node_id) is not None:
            return None
        holder = self.db.find_node_by_fs_name(parent_id, local_name)
        if holder is not None and holder.node_id != node_id:
            return None
        node = self.db.get_node(node_id)
        if node is not None and node.parent_id != parent_id:
            return None
        latest = self.latest_cloud_item(node_id) or cl
        if cl.cl_type == CloudItemType.FOLDER.value and path.is_dir() and not path.is_symlink():
            if require_identical:
                return None
            st = path.stat()
            self.record_fs(node_id, local_name, FSItemType.DIR, st)
            self.db.delete_conflict(node_id)
            self.drop_add_session(parent_id, local_name)
            self.fswatcher.watch_directory(path)
            logger.info("Matched local folder %s to its cloud folder", path)
            w = self.get_changer_work(node_id, is_dir=True)
            w.new_op(LocalRefresh())
            w.new_op(CloudRefresh())
            return node_id
        if cl.cl_type == CloudItemType.BLOB.value and path.is_file() and not path.is_symlink():
            snap = path.stat()
            local_md5 = await asyncio.to_thread(md5_of, path)
            candidates = [node_id] + [c for c in self._same_name_siblings(parent_id, local_name, cl.cl_type) if c != node_id]
            for cand in candidates:
                if cand != node_id and (self.db.get_fs_item(cand) is not None or self.db.get_conflict(cand)):
                    continue
                cand_latest = self.latest_cloud_item(cand) if cand != node_id else latest
                if cand_latest is None or not matches_blob(cand_latest, local_md5):
                    continue
                st = path.stat()
                if (st.st_mtime, st.st_size) != (snap.st_mtime, snap.st_size):
                    raise LocalFileModifiedError(f"{path} changed while matching")
                if self.db.find_node_by_fs_name(parent_id, local_name) is not None:
                    return None
                self.db.update_synced_item(node_id=cand, cl=_cl_row(cand_latest))
                self.record_fs(cand, local_name, FSItemType.REG, st)
                self.db.delete_conflict(cand)
                self.drop_add_session(parent_id, local_name)
                logger.info("Matched local file %s to its cloud copy %s (identical content)", path,
                            cand_latest.cl_id)
                return cand
        elif cl.cl_type == CloudItemType.GOOGLE.value and path.is_file():
            data = read_link_file(path)
            if isinstance(data, dict) and data.get("file_id") == cl.cl_id:
                st = path.stat()
                self.record_fs(node_id, local_name, FSItemType.REG, st)
                self.db.delete_conflict(node_id)
                self.drop_add_session(parent_id, local_name)
                return node_id
        if require_identical:
            return None
        if self.db.get_conflict(node_id) is None:
            logger.warning("Conflict: %s exists locally and in the cloud with different content", path)
            self.note_edit_conflict_cloud(node_id, latest.cl_checksum)
            self.db.add_conflict(ConflictRecord(
                node_id=node_id, case=ConflictCase.LOCAL_EDIT_CLOUD_EDIT, resolution=ConflictResolution.ALWAYS_ASK,
                path=str(path), cl_id=cl.cl_id,
                message=f"{local_name} exists locally and in the cloud with different content; neither was changed",
            ))
        return None

    def find_suffixed_copy(self, parent_id: int, local_name: str) -> List[int]:
        """Cloud files a local "name (N).ext" could be the disambiguated copy
        of (placed by an earlier run that died before recording it)."""
        base = unsuffixed_name(local_name)
        if not base:
            return []
        return self._same_name_siblings(parent_id, base, CloudItemType.BLOB.value)
