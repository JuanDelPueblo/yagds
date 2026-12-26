"""ErrorNoticesMixin: the notices a failed work raises (errors.py decides
which), RETRY on them, and the cloud-quota pause of uploads.

A work that stops on an error changes nothing more and is remembered in
memory with the operation that started it: RETRY on its notice posts that
operation again on the same changer work, so it runs only if its
precondition still holds (the work re-reads the DB and the disk). After a
restart nothing is remembered, but the start re-derives every operation
anyway. A notice tied to an item is cleared when a later run of the same
work on that item succeeds. Notices are kept in the account DB (README:
notices persist). Invalid Google Docs link notices are cleared only when
the same path or tracked item is read as a valid link again.
"""

from __future__ import annotations

import asyncio
import dataclasses
import os
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple

from ..core.models import ErrorNotice, LocalDelete, SyncFlag
from .base import logger
from .errors import (
    ACCOUNT_NOTICES,
    CANNOT_DOWNLOAD,
    DOWNLOAD_INVALID_FILENAME,
    DOWNLOAD_WORKS,
    INSUFFICIENT_LOCAL_SPACE,
    INSUFFICIENT_SPACE,
    ITEM_NOTICES,
    Decision,
    UploadsPaused,
    notice_message,
    notice_options,
)
from .fsops import _remove_temps

if TYPE_CHECKING:
    from .base import Work

# The flags an item had before a cannot-download notice unsynced it (restored by RETRY).
PRIOR_FLAGS_PREFIX = "cdlprior:"
ADD_WORKS = ("AddCloudItem", "AddLocalItem")  # run on the parent folder, named after the item


class ErrorNoticesMixin:
    """Account context methods for work error notices."""

    # -- state (created lazily, not in the context's __init__) --

    def _redos(self) -> Dict[str, List[Callable[[], Any]]]:
        d = self.__dict__.get("_notice_redos")
        if d is None:
            d = self.__dict__["_notice_redos"] = {}
        return d

    def _wake_event(self) -> asyncio.Event:
        evt = self.__dict__.get("_retry_wake")
        if evt is None:
            evt = self.__dict__["_retry_wake"] = asyncio.Event()
        return evt

    @property
    def quota_failed_size(self) -> Optional[int]:
        return self.__dict__.get("_quota_failed_size")

    # -- what a work is about ----------------------------------------------------------

    def work_notice_target(self, work: "Work") -> Tuple[Optional[int], Optional[str], str, Optional[str]]:
        """(node id, local path, item name, parent folder name) of the item a
        work acts on. An add runs on the parent folder and is named after the
        new item; a download of a new item names its node in `cl_node_id`."""
        cls = type(work).__name__
        try:
            base = self.get_fs_path(work.node_id)
        except Exception:
            base = None
        if cls in ADD_WORKS:
            node_id = work.kwargs.get("cl_node_id", work.node_id) if cls == "AddLocalItem" else work.node_id
            path = str(Path(base) / work.name) if base else None
            parent = Path(base).name if base else None
            return node_id, path, work.name, parent
        name = Path(base).name if base else work.name
        parent = Path(base).parent.name if base else None
        if not base:
            cl = self.db.get_cl_item(work.node_id)
            name = cl.cl_name if cl else work.name
        return work.node_id, base, name, parent

    # -- posting ------------------------------------------------------------------------

    def work_failed(self, work: "Work", decision: Decision, exc: BaseException, stopping: bool = True) -> Optional[str]:
        """Post the notice of a failed work (once: a notice of the same type
        for the same item is reused) and, if the work stops, remember how to
        run it again. Returns the notice id."""
        notice = decision.notice or "SYNC_ERROR"
        node_id, path, name, parent = self.work_notice_target(work)
        size: Optional[int] = None
        if decision.reason == "cannot_download" and type(work).__name__ == "AddLocalItem":
            # The item is unsynced first, so it is not fetched again.
            self._unsync_cloud_only(node_id)
        elif decision.reason == "invalid_name":
            self._unsync_cloud_only(node_id)
            self._drop_fragments(work, node_id)
        elif decision.reason == "local_space":
            self._drop_fragments(work, node_id)
        elif decision.reason == "space":
            try:
                size = os.stat(path).st_size if path else 0
            except OSError:
                size = 0
            old = self.quota_failed_size
            self.__dict__["_quota_failed_size"] = size if old is None else min(old, size)
            logger.warning("Uploads of %d bytes or more are paused: the Drive storage quota of %s is exceeded",
                           self.__dict__["_quota_failed_size"], self.account.email)
        message = notice_message(decision, type(work).__name__, name, parent, exc, size)
        if notice in ACCOUNT_NOTICES:
            nid = self._add_notice_returning(notice, message, None, None, notice_options(notice))
        else:
            key = f"{path}#{type(work).__name__}" if path else None
            nid = self._add_notice_returning(notice, message, key, node_id, notice_options(notice))
        logger.warning("Notice %s for %r: %s", notice, work, message)
        if stopping and decision.reason not in ("cannot_download", "invalid_name"):
            self._remember_redo(nid, work)
        return nid

    def park_work(self, work: "Work", exc: UploadsPaused) -> None:
        """An upload waiting for space (InsufficientSpace): it runs again on
        RETRY of the account's notice."""
        nid = None
        for n in self.db.list_notices():
            if n.error_type == INSUFFICIENT_SPACE:
                nid = n.notice_id
                break
        if nid is None:
            nid = self._add_notice_returning(INSUFFICIENT_SPACE, notice_message(
                Decision("stop", INSUFFICIENT_SPACE, reason="space"), type(work).__name__, work.name, None, exc),
                None, None, notice_options(INSUFFICIENT_SPACE))
        logger.info("%r waits for space in the cloud (%s)", work, exc)
        self._remember_redo(nid, work)

    def check_upload_space(self, size: int) -> None:
        """Before an upload: while the quota is exceeded, an
        upload at least as large as the one that failed waits; smaller ones
        are still tried."""
        failed = self.quota_failed_size
        if failed is not None and size >= failed:
            logger.warning("Uploads are paused due to insufficient space in the cloud.")
            raise UploadsPaused(size)

    def _add_notice_returning(self, error_type: str, message: str, path: Optional[str], node_id: Optional[int],
                              options: List[str]) -> str:
        frag = path.rpartition("#")[2] if path and "#" in path else None
        for n in self.db.list_notices():
            if n.error_type != error_type:
                continue
            if n.path == path and (path is not None or n.node_id == node_id):
                return n.notice_id
            if frag and frag != "AddCloudItem" and node_id is not None and n.node_id == node_id \
                    and (n.path or "").endswith(f"#{frag}"):
                # The same work on the same item, renamed or moved since:
                # one notice, kept up to date.
                n.path, n.message = path, message
                self.db.add_notice(n)
                return n.notice_id
        notice = ErrorNotice(node_id=node_id, error_type=error_type, message=message, path=path, options=options)
        self.db.add_notice(notice)
        return notice.notice_id

    def _remember_redo(self, notice_id: str, work: "Work") -> None:
        origin = getattr(work, "origin", None)
        if not origin or origin[1] is None:
            return
        changer_id, op = origin

        def redo() -> None:
            if self.db.get_node(changer_id) is None and changer_id > 0:
                return  # the item is gone: nothing to run again
            # A RETRY is a new observation of a delete: what the ignored
            # folders hold is read again after it (fswatcher.py `ignored_index`).
            again = dataclasses.replace(op, seen_at=time.monotonic()) if isinstance(op, LocalDelete) else op
            self.get_changer_work(changer_id).new_op(again)

        self._redos().setdefault(notice_id, []).append(redo)

    def _unsync_cloud_only(self, node_id: Optional[int]) -> None:
        """Commit UNSYNCED on this one item, which has no local copy (DB
        only). Not set_sync_choice: that also re-pegs the ancestors, and a
        folder whose only child this is would then be unsynced and its
        local copy removed. The flags it had are kept for RETRY (a
        download-only item, sync/oneway.py, must not come back two-way)."""
        if node_id is None or self.db.get_node(node_id) is None or self.db.get_fs_item(node_id) is not None:
            return
        prior = int(self.db.effective_flags(node_id))
        if prior:
            self.db.set_sync_pref(f"{PRIOR_FLAGS_PREFIX}{node_id}", prior)
        self.db.update_synced_item(node_id=node_id, node={"sync_flags": SyncFlag.UNSYNCED})

    def _drop_fragments(self, work: "Work", node_id: Optional[int]) -> None:
        """Delete partial downloads of the item (a full disk, a name the disk refuses)."""
        if type(work).__name__ not in DOWNLOAD_WORKS or node_id is None:
            return
        cl = self.db.get_cl_item(node_id)
        node = self.db.get_node(node_id)
        if cl is None or node is None:
            return
        folder = self.get_fs_path(node.parent_id)  # temps sit next to the target
        if folder:
            _remove_temps(Path(folder), cl.cl_id)

    # -- clearing -----------------------------------------------------------------------

    def clear_work_notices(self, work: "Work") -> None:
        """The work ran to the end: its item's notices of the work families
        are answered (the cause is gone)."""
        node_id, path, _name, _parent = self.work_notice_target(work)
        if path is None:
            return
        key = f"{path}#{type(work).__name__}"
        for n in self.db.list_notices():
            # Only the same work on the same item: another work's success
            # (a download of the same file) says nothing about this cause.
            # A cannot-download notice goes only by DISMISS (the item is
            # unsynced, so no later download proves anything).
            # An item renamed since keeps its notice's old path: match by
            # node, except for an upload of a new item (its node is the folder).
            if n.error_type in ITEM_NOTICES and n.error_type != CANNOT_DOWNLOAD and n.node_id == node_id \
                    and (n.path or "").endswith(f"#{type(work).__name__}") \
                    and (type(work).__name__ != "AddCloudItem" or n.path == key):
                logger.info("Clearing notice %s for %s: %r succeeded", n.error_type, path, work)
                self.db.dismiss_notice(n.notice_id)
                self._redos().pop(n.notice_id, None)

    def clear_invalid_gd_link_notice(self, path: os.PathLike[str] | str,
                                     node_id: Optional[int] = None) -> None:
        """Clear stale invalid-link notices for a path or its tracked item.

        Invalid link notices are not work notices: an invalid local link is
        not uploaded or otherwise retried. A later valid read of that same
        path, or of the same tracked node after a rename, proves that this
        specific cause is gone.
        """
        path_str = os.fspath(path)
        for notice in self.db.list_notices():
            if notice.error_type != "INVALID_GD_LINK":
                continue
            if notice.path != path_str and (node_id is None or notice.node_id != node_id):
                continue
            logger.info("Clearing stale invalid Google Docs link notice for %s", path_str)
            self.db.dismiss_notice(notice.notice_id)
            self._redos().pop(notice.notice_id, None)

    # -- RETRY --------------------------------------------------------------------------

    async def backoff_sleep(self, delay: float) -> bool:
        """A work's retry wait; RETRY on any notice ends it early. Returns
        True when it was woken that way."""
        evt = self._wake_event()
        try:
            await asyncio.wait_for(evt.wait(), timeout=max(0.0, delay))
            return True
        except asyncio.TimeoutError:
            return False

    def wake_retries(self) -> None:
        evt = self._wake_event()
        evt.set()
        self.__dict__["_retry_wake"] = asyncio.Event()

    def retry_work_notice(self, notice: ErrorNotice) -> bool:
        """RETRY on a work notice (already dismissed by the caller): run the
        stopped works again. Returns True when something was run. While
        the account is paused, suspended or guarded nothing can run: the
        notice is put back and kept for a later RETRY."""
        if self.is_paused or self.suspended or self.guarded:
            if self.db.get_notice(notice.notice_id) is None:
                self.db.add_notice(notice)
            return True
        self.wake_retries()
        if notice.error_type == INSUFFICIENT_SPACE:
            self.__dict__["_quota_failed_size"] = None
        if notice.error_type == DOWNLOAD_INVALID_FILENAME and notice.node_id is not None:
            # RETRY: sync it again (the name may have been changed in Drive).
            key = f"{PRIOR_FLAGS_PREFIX}{notice.node_id}"
            prior = self.db.get_sync_pref(key)
            self.db.delete_sync_pref(key)
            if self.db.get_node(notice.node_id) is not None and self.db.get_fs_item(notice.node_id) is None:
                flags = SyncFlag(int(prior)) if isinstance(prior, int) and prior else SyncFlag.SYNCED
                self.db.update_synced_item(node_id=notice.node_id, node={"sync_flags": flags})
                self.post_cloud_add(notice.node_id)
            return True
        redos = self._redos().pop(notice.notice_id, [])
        for redo in redos:
            try:
                redo()
            except Exception:
                logger.exception("RETRY of notice %s failed", notice.notice_id)
        return bool(redos)

    def unsync_invalid_filename(self, notice: ErrorNotice) -> None:
        """UNSYNC on DownloadInvalidFilename: the item was unsynced when the
        notice was posted; it stays so."""
        self.db.dismiss_notice(notice.notice_id)

    def is_work_notice(self, error_type: str) -> bool:
        return error_type in ITEM_NOTICES or error_type in ACCOUNT_NOTICES or error_type in (
            CANNOT_DOWNLOAD, DOWNLOAD_INVALID_FILENAME, INSUFFICIENT_LOCAL_SPACE)
