"""Shared base of the sync engine: constants, the markers kept in sync prefs,
errors, small row helpers and the `Work` base class with its retry policy.
"""

from __future__ import annotations

import asyncio
import logging
import re
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional

from ..core.config import get_timings
from ..core.db import MOVE_RECORD_PREFIX, AccountSyncDB
from ..drive.client import (
    WriteRefused,
    ChecksumMismatchError,
    GDClientError,
    LocalFileModifiedError,
    NetworkError,
    RateLimitError,
    ServerError,
)
from ..core.models import CloudItem, CloudItemType, FSItemType
from .errors import AUTH_INVALID, BACKOFF, NOTICE_AND_BACKOFF, PARK, REAUTH, RETRY_THEN_STOP, STOP, classify

if TYPE_CHECKING:
    from .context import AccountSyncContext


logger = logging.getLogger("yagds.sync.engine")  # the name it had before the split


MAX_WORK_RETRIES = 6
LIST_RETRIES = 3
REFRESHER_WORKERS = 3  # folder listings in flight at once
STATE_PREF_ROOT_ID = "main_root_id"
STATE_PREF_LISTED = "initial_listing_done"


INTENT_PREFIX = "intent:"
# A local rename or move recorded in the DB but not yet applied in the cloud:
# {"parent": node id, "name": local name} of the place the cloud copy is at.
LMOVE_PREFIX = MOVE_RECORD_PREFIX
# A synced item moved locally into a folder yagds does not track yet (a new
# folder not created in the cloud yet): {"path", "ino"} of where it is, kept
# until that folder is created and the move can be sent as a PATCH.
HOLD_PREFIX = "lhold:"
# The local name a held item is recorded under once a new item takes its old
# name ("mv log.txt archive/; write log.txt" with archive/ not in the cloud
# yet): no path resolves to it, so the new item is added as new and nothing
# done for the held item touches the new one. The lmove marker keeps where
# its cloud copy still is; the move to the held place restores a real name.
VACATED_NAME_PREFIX = ".yagds-moved-away-"
HOLD_CHECK_INTERVAL = 1.0  # seconds between looks at held items (only while there are any)


def is_vacated_name(name: Optional[str]) -> bool:
    return bool(name) and name.startswith(VACATED_NAME_PREFIX)
_TEMP_NAME_RE = re.compile(r"^\.~(.+)-[0-9a-f]{6}\.yagdsdl$")
_LOCAL_DUP_RE = re.compile(r" \((?:[2-9]|[1-9]\d+)\)(?=(?:\.[^.]*)?$)")


class RetryLater(GDClientError):
    """A precondition is not met yet (for example a parent still being created)."""


class DownloadObsolete(Exception):
    """The cloud item a download was fetching was removed, renamed or moved
    (or got a local copy) while the bytes were in flight: do not place it."""


RETRYABLE = (NetworkError, ServerError, RateLimitError, LocalFileModifiedError, ChecksumMismatchError, RetryLater)
UNAVAILABLE = (NetworkError, ServerError, RateLimitError)
MAX_RETRY_AFTER = 3600.0  # a Retry-After longer than this is not believed



class Work:
    """A unit of sync work. `run()` wraps `execute()` with the retry policy:
    transient errors retry with backoff, a rejected
    login stops the work quietly (the account is suspended), anything else is
    logged and reported as a notice. A failed work never touches the DB rows
    it could not bring up to date."""

    # (changer work node id, operation) this work was started for (changers.py).
    origin: Optional[tuple] = None

    def __init__(self, name: str, node_id: int, context: "AccountSyncContext", **kwargs: Any) -> None:
        self.name = name
        self.node_id = node_id
        self.context = context
        self.kwargs = kwargs
        self.cancelled = False
        self.interrupted = False
        self.callbacks: List[Callable[[], Any]] = []
        self._task: Optional[asyncio.Task] = None

    def cancel(self) -> None:
        self.cancelled = True
        if self._task and not self._task.done():
            self._task.cancel()

    def interrupt(self) -> None:
        self.interrupted = True
        self.cancel()

    def add_done_callback(self, cb: Callable[[], Any]) -> None:
        if self._task and self._task.done():
            self._call(cb)
        else:
            self.callbacks.append(cb)

    @staticmethod
    def _call(cb: Callable[[], Any]) -> None:
        try:
            res = cb()
            if asyncio.iscoroutine(res):
                asyncio.create_task(res)
        except Exception as exc:
            logger.debug("Error in done callback: %s", exc)

    def finish(self) -> None:
        for cb in self.callbacks:
            self._call(cb)

    def start(self, coro: Any) -> asyncio.Task:
        loop = asyncio.get_running_loop()
        self._task = loop.create_task(coro)
        self._task.add_done_callback(self._on_task_done)
        return self._task

    def _on_task_done(self, fut: asyncio.Future) -> None:
        try:
            fut.result()
        except (asyncio.CancelledError, Exception) as exc:
            if not self.cancelled:
                logger.debug("Work task %r finished with: %s", self.name, exc)
        self.finish()

    async def execute(self) -> None:  # pragma: no cover - overridden
        return None

    async def run(self) -> None:
        """The work-level retry policy (errors.classify decides):
        transient errors back off (2 s doubling to 42 s, at least the
        server's Retry-After); a permanent one posts its notice once and
        stops, changing nothing more; a 5xx posts its notice after 3
        retries and keeps retrying. Success clears the item's notices."""
        t = get_timings()
        attempt = 0
        counts: Dict[str, int] = {}
        noticed = False
        while not self.cancelled:
            if self._base_folder_missing():
                # FileWork._check_tree: the origin is gone; pause the tree
                # (base_watch.py) and drop this work. Resuming re-derives it.
                logger.info("%r dropped: its base folder is missing", self)
                self.context.note_base_missing()
                return
            try:
                await self.execute()
            except asyncio.CancelledError:
                raise
            except WriteRefused as exc:
                # A request to Drive was not sent (base_watch.py
                # `write_guard`): the base folder is halted, or is being
                # judged; the change is decided again after that.
                logger.info("%r stopped before writing to Drive: %s", self, exc)
                return
            except Exception as exc:
                d = classify(type(self).__name__, exc, (RetryLater, DownloadObsolete))  # control flow: retried, never a notice at once
                ctx = self.context
                if d.kind == REAUTH:
                    logger.info("%r stopped: the account must log in again", self)
                    return
                if d.kind == AUTH_INVALID:
                    # 401 even after a token refresh ("is invalid").
                    logger.warning("%r stopped: Drive rejects this account's login: %s", self, exc)
                    if hasattr(ctx, "_on_auth_failed"):
                        ctx._on_auth_failed(exc)
                    return
                if d.kind == PARK:
                    if hasattr(ctx, "park_work"):
                        ctx.park_work(self, exc)
                    return
                if d.kind == STOP:
                    logger.warning("%r stopped: %s", self, exc)
                    self._post_notice(d, exc)
                    return
                attempt += 1
                counts[d.reason] = counts.get(d.reason, 0) + 1
                if d.kind == RETRY_THEN_STOP and counts[d.reason] > d.retries:
                    logger.warning("%r failed after %d attempts: %s", self, attempt, exc)
                    self._post_notice(d, exc)
                    return
                if d.kind == NOTICE_AND_BACKOFF and counts[d.reason] > d.retries and not noticed:
                    noticed = True
                    self._post_notice(d, exc, stopping=False)
                if d.kind == BACKOFF and attempt == MAX_WORK_RETRIES + 1:
                    # Offline, Drive unavailable or rate limiting: the work is
                    # never dropped (queued work must survive an outage).
                    logger.warning("%r keeps failing (%s); retrying until Drive is reachable", self, exc)
                delay = min(t.work_retry_base * (2 ** min(attempt - 1, 16)), t.work_retry_max)
                retry_after = getattr(exc, "retry_after", None)
                if retry_after:
                    # the server's Retry-After, when longer than the backoff.
                    delay = max(delay, min(float(retry_after), MAX_RETRY_AFTER))
                if d.reason == "unhandled" and counts[d.reason] == 1 and not isinstance(exc, RETRYABLE):
                    logger.exception("While running %r", self)
                logger.info("RETRY %r in %.2f s after: %s", self, delay, exc)
                sleeper = getattr(ctx, "backoff_sleep", None)
                if sleeper is not None and d.reason != "rate_limit":
                    if await sleeper(delay):
                        # RETRY was chosen: start counting again, so a
                        # failure after it raises its notice again.
                        noticed = False
                        counts.clear()
                else:
                    await asyncio.sleep(delay)  # a rate limit is waited out in full (Retry-After)
            else:
                clear = getattr(self.context, "clear_work_notices", None)
                if clear is not None:
                    try:
                        clear(self)
                    except Exception:
                        logger.exception("Clearing the notices of %r failed", self)
                return

    def _post_notice(self, decision: Any, exc: BaseException, stopping: bool = True) -> None:
        ctx = self.context
        poster = getattr(ctx, "work_failed", None)
        try:
            if poster is not None:
                poster(self, decision, exc, stopping=stopping)
            else:
                ctx.report_error(self, exc)
        except Exception:
            logger.exception("Posting the notice of %r failed", self)

    def _base_folder_missing(self) -> bool:
        """The base folder of this work's top is gone (base_watch.py)."""
        ctx = self.context
        if not hasattr(ctx, "note_base_missing") or not hasattr(ctx, "top_base_gone"):
            return False
        return ctx.top_base_gone(self.node_id)

    def __repr__(self) -> str:
        return f"<{self.__class__.__name__} {self.name} node_id={self.node_id}>"


def _cl_row(cl: CloudItem) -> Dict[str, Any]:
    return {
        "cl_id": cl.cl_id, "cl_name": cl.cl_name, "cl_type": cl.cl_type, "cl_mtime": cl.cl_mtime,
        "cl_size": cl.cl_size, "cl_mime_type": cl.cl_mime_type, "cl_checksum": cl.cl_checksum,
    }


def escape_q(value: str) -> str:
    """Escape a string literal for a Drive `q` expression."""
    return value.replace("\\", "\\\\").replace("'", "\\'")


def _is_dir_node(db: AccountSyncDB, node_id: int) -> bool:
    fs = db.get_fs_item(node_id)
    if fs is not None:
        return fs.fs_type == FSItemType.DIR.value
    cl = db.get_cl_item(node_id)
    return bool(cl and cl.cl_type == CloudItemType.FOLDER.value)
