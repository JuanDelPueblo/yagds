"""Conflicts and notices: the conflict policies, conflict copy names, error
notices and keeping a local copy aside under a conflict name.
"""

from __future__ import annotations

import os
import shutil
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple, Union

from ..core.config import get_default_conflict_resolutions
from ..core.ignore import resolve_collision_name
from ..core.models import (
    CloudAdd,
    ConflictCase,
    ConflictRecord,
    ConflictResolution,
    ErrorNotice,
    FSItem,
    LocalAdd,
    LocalDelete,
    SpecialRootID,
)

from .base import RetryLater, logger
from ..drive.client import md5_guarded
from ..drive.poller import (cloud_item_from_file, is_stale, parent_ids, resource_from_file)
from .fsops import fs_differs, fsync_dir, md5_of, rename_no_replace

if TYPE_CHECKING:
    from .base import Work


def conflict_name(name: str) -> str:
    stem, ext = os.path.splitext(name)
    return f"{stem} (Conflict {datetime.now().strftime('%Y-%m-%d %H-%M-%S')}){ext}"


def is_conflict_copy_of(candidate: str, name: str) -> bool:
    """Whether `candidate` is a conflict copy name made for `name` (with or
    without the collision counter resolve_collision_name adds)."""
    stem, ext = os.path.splitext(name)
    return candidate != name and candidate.startswith(f"{stem} (Conflict ") and candidate.endswith(ext)


def local_differs_from_synced(p: Path, st: os.stat_result, fs: FSItem, last_checksum: Optional[str]) -> bool:
    """Whether the local file is not the last-synced content, decided one
    exact way for every conflict decision (never the scan's 1 s mtime
    test): another size is a change; with a last-synced checksum the bytes
    decide (a touch is no change, a same-size edit within a second is);
    without one, any mtime_ns, size or inode difference is a change.
    Blocking (reads the file): run it in a thread."""
    if st.st_size != fs.fs_size:
        return True
    if last_checksum:
        # A read failure must reach the work's retry policy. Matching file
        # metadata cannot prove that it is safe to replace or trash the file.
        return md5_of(p).lower() != last_checksum.lower().removeprefix("md5:")
    return fs_differs(st, fs, p)


class ConflictResolver:
    """Conflict policies for LOCAL_EDIT_CLOUD_EDIT, LOCAL_DELETE_CLOUD_EDIT,
    LOCAL_EDIT_CLOUD_DELETE."""

    def __init__(self, prefs: Optional[Dict[str, str]] = None) -> None:
        self.prefs = prefs or get_default_conflict_resolutions()

    def get_policy(self, case: ConflictCase) -> ConflictResolution:
        val = self.prefs.get(case.value, ConflictResolution.ALWAYS_ASK.value)
        try:
            return ConflictResolution(val)
        except ValueError:
            return ConflictResolution.ALWAYS_ASK

    @staticmethod
    def is_content_unchanged(
        local_path: Union[str, Path],
        local_size: int,
        cloud_size: Optional[int],
        cloud_checksum: Optional[str],
    ) -> bool:
        """True if size and MD5 match the cloud copy (mtime is not consulted).

        The hash reads 4 MiB chunks with the upload stat guard: a
        file that changes while it is hashed raises LocalFileModifiedError,
        which the calling work retries ("changed while computing checksum")."""
        if cloud_size is not None and local_size != cloud_size:
            return False
        if not cloud_checksum:
            return False
        p = Path(local_path)
        if not p.is_file():
            return False
        try:
            return md5_guarded(p).lower() == cloud_checksum.lower().removeprefix("md5:")
        except OSError:
            return False


# The answers each conflict case offers (headless.CONFLICT_OPTIONS lists
# them with their texts). Any other answer is refused before the conflict
# record is touched.
ANSWERS_BY_CASE: Dict[ConflictCase, Tuple[ConflictResolution, ...]] = {
    ConflictCase.LOCAL_EDIT_CLOUD_EDIT: (ConflictResolution.KEEP_LOCAL, ConflictResolution.KEEP_CLOUD,
                                         ConflictResolution.RENAME_LOCAL),
    ConflictCase.LOCAL_DELETE_CLOUD_EDIT: (ConflictResolution.KEEP_LOCAL, ConflictResolution.KEEP_CLOUD),
    ConflictCase.LOCAL_EDIT_CLOUD_DELETE: (ConflictResolution.KEEP_LOCAL, ConflictResolution.KEEP_CLOUD),
}


def cloud_fingerprint(checksum: Optional[str], mtime: Optional[float]) -> Tuple[Optional[str], int]:
    """What identifies one cloud content for a conflict answer: the md5 when
    there is one, and the modified time to the millisecond."""
    return (checksum.lower().removeprefix("md5:") if checksum else None, int(round((mtime or 0.0) * 1000)))


class ConflictsMixin:
    """Account context methods for notices and local conflict copies."""

    # -- LOCAL_DELETE_CLOUD_EDIT ----------------------------------------------

    def delete_conflict_waiting(self, node_id: int) -> bool:
        """A delete/edit conflict of this node waits for the user: its local
        delete is not sent (and the cloud edit not downloaded) meanwhile."""
        c = self.db.get_conflict(node_id)
        return (c is not None and c.case == ConflictCase.LOCAL_DELETE_CLOUD_EDIT
                and node_id not in self.delete_answers)

    def decide_local_delete_cloud_edit(self, node_id: int, curr: Dict[str, Any], local_path: Any) -> bool:
        """A file deleted locally was edited in the cloud since the last sync
        (RemoveCloudItem's pre-flight). Returns True when the delete goes on
        (the cloud copy is trashed, so the cloud edit stays in Drive's trash),
        False when it stops here.

        The user's answer to the recorded conflict is applied once; otherwise
        the LOCAL_DELETE_CLOUD_EDIT policy: KEEP_LOCAL trashes the cloud copy,
        KEEP_CLOUD downloads the cloud version again, ALWAYS_ASK records the
        conflict and touches neither side. A KEEP_LOCAL answer covers only the
        cloud content it was given for; a newer cloud edit is asked again."""
        item = cloud_item_from_file(node_id, curr)
        fp = cloud_fingerprint(item.cl_checksum, item.cl_mtime)
        name = item.cl_name or str(local_path)
        answer = self.delete_answers.get(node_id)
        if answer is not None:
            res, bound = answer
            if res == ConflictResolution.KEEP_LOCAL.value and (bound is None or bound == fp):
                # Kept until the delete is done (a paused account or a failed
                # trash retries with the same answer); bound to this content.
                logger.info("Conflict on %s resolved by the user: KEEP_LOCAL, removing the cloud copy", name)
                return True
            self.delete_answers.pop(node_id, None)
            policy = ConflictResolution.ALWAYS_ASK  # edited in the cloud again since the answer
        else:
            policy = self.conflict_resolver.get_policy(ConflictCase.LOCAL_DELETE_CLOUD_EDIT)
        logger.info("%s: a local deletion happened at the same time as a cloud edit (policy %s)", name, policy.value)
        if policy == ConflictResolution.KEEP_LOCAL:
            return True
        if policy == ConflictResolution.KEEP_CLOUD:
            self.restore_cloud_version(node_id, curr)
            self.add_notice_once("LOCAL_DELETE_CLOUD_EDIT",
                                 f"{name} was deleted locally but modified in the cloud; "
                                 f"the cloud version was kept and downloaded again", local_path, node_id)
            return False
        if self.db.get_conflict(node_id) is None:
            self._delete_conflict_cloud[node_id] = fp
            self.db.add_conflict(ConflictRecord(
                node_id=node_id, case=ConflictCase.LOCAL_DELETE_CLOUD_EDIT, resolution=ConflictResolution.ALWAYS_ASK,
                path=str(local_path) if local_path else None, cl_id=item.cl_id,
                message=(f"{name} was deleted locally but modified in the cloud. KEEP_LOCAL removes the cloud "
                         f"copy too (it goes to the Drive trash), KEEP_CLOUD downloads the cloud version."),
            ))
        return False

    def restore_cloud_version(self, node_id: int, curr: Optional[Dict[str, Any]] = None,
                              allow_l2c: bool = False) -> None:
        """Bring a locally deleted file back from the cloud (KEEP_CLOUD of a
        delete/edit conflict): its local row goes, and it is downloaded as a
        cloud item new to the disk (never over anything: placed with a
        no-replace rename)."""
        if curr:
            self.cache_fresh_cloud(curr)
        self.db.delete_fs_item(node_id)
        self.post_cloud_add(node_id, allow_l2c=allow_l2c)

    def answer_delete_conflict(self, node_id: int, resolution: ConflictResolution) -> None:
        """The user's answer to a LOCAL_DELETE_CLOUD_EDIT conflict (its record
        already deleted by resolve_conflict)."""
        bound = self._delete_conflict_cloud.pop(node_id, None)
        if resolution == ConflictResolution.KEEP_CLOUD:
            self.restore_cloud_version(node_id)
            return
        if resolution != ConflictResolution.KEEP_LOCAL:
            return
        if bound is None:
            latest = self.latest_cloud_item(node_id)
            bound = cloud_fingerprint(latest.cl_checksum, latest.cl_mtime) if latest else None
        self.delete_answers[node_id] = (resolution.value, bound)
        self.get_changer_work(node_id).new_op(LocalDelete())

    def cache_fresh_cloud(self, f: Dict[str, Any]) -> None:
        """Keep a resource just read with files.get as the newest known cloud
        state (unless the cache already has a newer version), so a download
        decided from it (KEEP_CLOUD on the upload side) verifies against
        that content instead of a cache the change feed has not updated."""
        if not f or not f.get("id") or f.get("trashed") or is_stale(self.db, f):
            return
        self.db.save_cl_resource(resource_from_file(f), parent_ids=parent_ids(f))

    def record_edit_conflict(self, node_id: int, p: Path, cl_id: Optional[str], cloud_mtime: Optional[float],
                             cloud_checksum: Optional[str]) -> None:
        """LOCAL_EDIT_CLOUD_EDIT under ALWAYS_ASK: record it once
        with its cause: "cloud" when the cloud copy is the newer edit, else
        "local". Both sides stay as they are until the user answers."""
        if self.db.get_conflict(node_id) is not None:
            return  # recorded already: never a second record (or answer) for one conflict
        try:
            local_mtime = p.stat().st_mtime
        except OSError:
            local_mtime = 0.0
        cause = "cloud" if (cloud_mtime or 0.0) > local_mtime else "local"
        self.note_edit_conflict_cloud(node_id, cloud_checksum)
        logger.info("Conflict: %s was edited both locally and in the cloud (newer edit: %s); waiting for a decision",
                    p, cause)
        self.db.add_conflict(ConflictRecord(
            node_id=node_id, case=ConflictCase.LOCAL_EDIT_CLOUD_EDIT, resolution=ConflictResolution.ALWAYS_ASK,
            path=str(p), cl_id=cl_id,
            message=f"Both local and remote versions of {p.name} were modified (cause: {cause})",
        ))

    def add_notice_once(self, error_type: str, message: str, path: Any = None, node_id: Optional[int] = None,
                        options: Optional[List[str]] = None) -> None:
        for n in self.db.list_notices():
            if n.error_type == error_type and n.path == (str(path) if path is not None else None):
                return
        self.db.add_notice(ErrorNotice(node_id=node_id, error_type=error_type, message=message,
                                       path=str(path) if path is not None else None,
                                       options=options or ["DISMISS"]))

    def report_error(self, work: Work, exc: BaseException) -> None:
        try:
            path = self.get_fs_path(work.node_id)
        except Exception:
            path = None
        self.add_notice_once("SYNC_ERROR", f"{type(work).__name__} {work.name}: {exc}",
                             (path or "") + f"#{work.name}", work.node_id, options=["RETRY", "DISMISS"])

    def post_cloud_add(self, node_id: int, allow_l2c: bool = False) -> None:
        node = self.db.get_node(node_id)
        cl = self.db.get_cl_item(node_id)
        if node is None or cl is None or node.parent_id is None:
            return
        if not allow_l2c and (self.l2c(node_id) or self.l2c(node.parent_id)):
            if int(self.db.effective_flags(node_id)) != 0:
                self.l2c_notice_cloud_add(node_id)
            return
        parent_path = self.get_fs_path(node.parent_id)
        if not parent_path:
            return
        name = self.local_name_for(cl, Path(parent_path))
        self.get_changer_work(node.parent_id, is_dir=True).new_op(
            CloudAdd(name=name, cl_node_id=node_id, allow_l2c=allow_l2c)
        )

    def keep_local_copy(self, p: Path) -> Path:
        """Copy the local file aside under a conflict name before the cloud
        version is downloaded over it (KEEP_CLOUD, chosen or by policy): no
        local edit is discarded without a copy kept. The copy is a new local
        file, so it is synced like one. The copy's name is created exclusively,
        so nothing is ever replaced.

        A conflict copy beside it with exactly these bytes already keeps
        this content (a download cancelled after its copy, a restart): it is
        returned, and no second copy of the same bytes is made."""
        same = self._identical_conflict_copy(p)
        if same is not None:
            logger.info("The local version of %s is already kept as %s", p, same.name)
            return same
        for _ in range(50):
            dst = p.parent / resolve_collision_name(p.parent, conflict_name(p.name))
            try:
                out = open(dst, "xb")
            except FileExistsError:
                continue
            try:
                with out, open(p, "rb") as src:
                    shutil.copyfileobj(src, out)
                    out.flush()
                    os.fsync(out.fileno())
            except BaseException:
                dst.unlink(missing_ok=True)
                raise
            fsync_dir(p.parent)
            logger.info("Kept the local version of %s as %s before downloading the cloud version", p, dst.name)
            return dst
        raise RetryLater(f"no free name to keep the local copy of {p}")

    @staticmethod
    def _identical_conflict_copy(p: Path) -> Optional[Path]:
        try:
            size = p.stat().st_size
            entries = list(os.scandir(p.parent))
        except OSError:
            return None
        digest: Optional[str] = None
        for e in sorted(entries, key=lambda e: e.name):
            if not is_conflict_copy_of(e.name, p.name):
                continue
            try:
                if not e.is_file(follow_symlinks=False) or e.stat(follow_symlinks=False).st_size != size:
                    continue
                if digest is None:
                    digest = md5_of(p)
                if md5_of(e.path) == digest:
                    return Path(e.path)
            except OSError:
                continue
        return None

    async def rename_local_conflict(self, node_id: int, p: Path) -> None:
        new_name = conflict_name(p.name)
        for _ in range(50):
            new_name = resolve_collision_name(p.parent, new_name)
            try:
                rename_no_replace(p, p.parent / new_name)
                break
            except FileExistsError:
                continue
        else:
            raise RetryLater(f"no free name to keep the local copy of {p}")
        fsync_dir(p.parent)
        self.db.delete_fs_item(node_id)
        self.post_cloud_add(node_id, allow_l2c=True)
        node = self.db.get_node(node_id)
        parent_id = node.parent_id if node and node.parent_id is not None else SpecialRootID.MAIN.value
        self.get_changer_work(parent_id, is_dir=True).new_op(LocalAdd(name=new_name))
