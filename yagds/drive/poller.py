"""Cloud change processing and the change-feed poller.

`process_resources` is the single place where Drive file resources (from a
listing, a changes page or the response to one of yagds's own writes) turn
into sync-tree updates. Rules (one node per cloud id):

- every resource is cached in cl_resources / cl_parents;
- `cl_items` of a synced node is the LAST-SYNCED state and is never
  overwritten here; the works that apply a change update it;
- a resource whose parents include no known folder node is held: it stays in
  the cache, gets no node, and nothing on disk is touched; it is attached when
  its parent becomes known (a later change, or a listing of that folder);
- for an existing node, the poller defers an unknown parent until the feed
  drains. A trashed or removed resource does not need a parent lookup.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any, Callable, Dict, Generator, Iterable, List, Optional, Set, Union

from ..core.config import MIME_GOOGLE_FOLDER, POLL_BACKOFF_MAX, POLL_BACKOFF_MIN, get_timings, is_google_doc_mime, is_test_mode
from ..core.db import AccountSyncDB
from .client import (
    BadRequestError,
    GDClient,
    ReauthRequiredError,
    TokenExpiredError,
    parse_rfc3339,
)
from ..core.models import (
    CloudItem,
    CloudItemType,
    CloudResource,
    NodeAdd,
    NodeRemove,
    NodeUpdate,
    SpecialRootID,
    SyncFlag,
)

logger = logging.getLogger(__name__)

Update = Union[NodeUpdate, NodeRemove, NodeAdd]
MAIN_TOP = "root"

# Synthetic parent ids: the
# cl_id of node -2 (Shared with me) and node -3 (Shared drives).
SHARED_PARENT = "SHARED"
TEAM_PARENT = "TEAM"
SPECIAL_PARENTS = (SHARED_PARENT, TEAM_PARENT)
TOP_CHOICE_PREFIX = "top_choice:"


def parent_ids(f: Dict[str, Any]) -> List[str]:
    """The parent list of a Drive resource (My Drive only)."""
    return [str(p) for p in (f.get("parents") or [])]


def top_child_flags(db: AccountSyncDB, parent_node_id: int, cl_id: str) -> SyncFlag:
    """Sync flags of a new top-level child of Shared drives / Shared with me:
    its stored choice, else the top's default (not synced)."""
    if parent_node_id not in (-2, -3):
        return SyncFlag.SYNCED
    choice = db.get_sync_pref(f"{TOP_CHOICE_PREFIX}{cl_id}")
    return SyncFlag.SYNCED if choice else SyncFlag.UNSYNCED


def outside_synced_area(db: AccountSyncDB, parent_node_id: int) -> bool:
    """Whether a folder node is outside every synced area: one of the
    special tops itself (-1/-2/-3), under a top-level child that is not
    synced (a shared drive not chosen for sync), or an unsynced My Drive
    folder (without an EXT mapped folder at or below it)."""
    if parent_node_id in (SpecialRootID.MAIN.value, -2, -3):
        return True
    cur: Optional[int] = parent_node_id
    for _ in range(1000):
        node = db.get_node(cur) if cur is not None else None
        if node is None:
            return False
        if node.parent_id in (-2, -3):
            return not (node.sync_flags & SyncFlag.DOWNLOAD)
        if cur is not None and cur > 0 and int(db.effective_flags(cur)) == 0:
            return True
        if node.sync_flags & SyncFlag.EXT:
            return False
        if node.parent_id is None or node.parent_id < 0:
            return False
        cur = node.parent_id
    return False


def cl_type_for(mime: Optional[str]) -> str:
    if mime == MIME_GOOGLE_FOLDER:
        return CloudItemType.FOLDER.value
    if is_google_doc_mime(mime):
        return CloudItemType.GOOGLE.value
    return CloudItemType.BLOB.value


def resource_from_file(f: Dict[str, Any]) -> CloudResource:
    raw_size = f.get("size")
    return CloudResource(
        cl_id=str(f["id"]),
        cl_name=str(f.get("name", "")),
        cl_type=cl_type_for(f.get("mimeType")),
        cl_mtime=parse_rfc3339(f.get("modifiedTime")) or 0.0,
        cl_size=int(raw_size) if raw_size is not None else None,
        cl_mime_type=f.get("mimeType"),
        cl_checksum=f.get("md5Checksum"),
        props=dict(f),
    )


def cloud_item_from_file(node_id: int, f: Dict[str, Any]) -> CloudItem:
    r = resource_from_file(f)
    return CloudItem(
        node_id=node_id, cl_id=r.cl_id, cl_name=r.cl_name, cl_type=r.cl_type, cl_mtime=r.cl_mtime,
        cl_size=r.cl_size, cl_mime_type=r.cl_mime_type, cl_checksum=r.cl_checksum,
    )


def resolve_parent_node(db: AccountSyncDB, parents: Iterable[str]) -> Optional[int]:
    """The node id of the first parent that is a known folder node (or one
    of the special tops Shared with me / Shared drives), else None."""
    for pid in parents or []:
        pn = db.get_node_by_cl_id(pid)
        if pn is None:
            continue
        pcl = db.get_cl_item(pn.node_id)
        if pcl is not None and (pcl.cl_type == CloudItemType.FOLDER.value
                                or (pid in SPECIAL_PARENTS and pcl.cl_type == CloudItemType.SPECIAL.value)):
            return pn.node_id
    return None


def _version(f: Dict[str, Any]) -> Optional[int]:
    try:
        return int(f["version"])
    except (KeyError, TypeError, ValueError):
        return None


def is_stale(db: AccountSyncDB, f: Dict[str, Any]) -> bool:
    """True if the cache already holds a newer version of this resource (a
    listing page fetched before a change the feed has already delivered)."""
    v = _version(f)
    if v is None or not f.get("id"):
        return False
    cached = db.get_cl_resource(str(f["id"]))
    if cached is None:
        return False
    cv = _version(cached.props)
    return cv is not None and cv > v


YIELD_EVERY = 100  # items handled between two yields to the event loop
# ... or fewer: a slice of a batch never holds the loop longer than this
# (its one commit, an fsync, comes on top), as an IPC reply needs several
# turns of the loop.
YIELD_SLICE = 0.05


def _overtaken(db: AccountSyncDB, f: Dict[str, Any]) -> bool:
    """The cache no longer holds the resource pass 1 saved for `f`: it was
    removed, or replaced by a newer version, by a later change."""
    cached = db.get_cl_resource(str(f.get("id")))
    if cached is None:
        return True
    v, cv = _version(f), _version(cached.props)
    return v is not None and cv is not None and cv > v


def process_resources(
    db: AccountSyncDB,
    files: Iterable[Dict[str, Any]] = (),
    removed_ids: Iterable[str] = (),
    deferred: Optional[List[int]] = None,
) -> List[Update]:
    """Apply resources and removals to the cache and the node tree; return
    updates. See _process_steps; this runs it to the end with no yield, in
    one transaction (one commit)."""
    steps = _process_steps(db, files, removed_ids, deferred)
    with db.batch():
        while True:
            try:
                next(steps)
            except StopIteration as done:
                return done.value


async def process_resources_async(
    db: AccountSyncDB,
    files: Iterable[Dict[str, Any]] = (),
    removed_ids: Iterable[str] = (),
    deferred: Optional[List[int]] = None,
) -> List[Update]:
    """process_resources for large batches (a listing page, a change page):
    yields to the event loop every YIELD_EVERY items, so IPC and the watcher
    are served meanwhile. Each item's rows are complete
    before a yield. The items between two yields are written in one
    transaction, committed before the yield: one fsync per slice, not one
    or more per item (on a real disk, a commit per row made the slices a
    few items long and a 1,000-item page take minutes)."""
    steps = _process_steps(db, files, removed_ids, deferred)
    pause = _test_yield_delay()
    clock = time.monotonic
    while True:
        n = 0
        since = clock()
        with db.batch():
            while n < YIELD_EVERY and clock() - since < YIELD_SLICE:
                try:
                    next(steps)
                except StopIteration as done:
                    return done.value
                n += 1
        await asyncio.sleep(pause)


def _test_yield_delay() -> float:
    """YAGDS_TEST_YIELD_DELAY (test mode only): seconds each yield of a
    large batch lasts, to widen races with work that runs meanwhile."""
    if not is_test_mode():
        return 0.0
    try:
        return max(0.0, float(os.environ.get("YAGDS_TEST_YIELD_DELAY", "0") or 0))
    except ValueError:
        return 0.0


def _process_steps(
    db: AccountSyncDB,
    files: Iterable[Dict[str, Any]] = (),
    removed_ids: Iterable[str] = (),
    deferred: Optional[List[int]] = None,
) -> Generator[None, None, List[Update]]:
    """Apply resources and removals to the cache and the node tree; return updates.
    A generator: it yields after each item, and returns the updates.
    A resource older than the cached one (by Drive's `version`) is skipped.

    With `deferred`, a known node whose new parent is not known (yet) is put
    there instead of being removed: its new folder may arrive later in the
    same change feed (a later page), and the caller decides once the feed is
    drained (resolve_deferred). A trashed or removed known node is put there
    too: a later page of the same feed may show it alive again (it was
    restored, or moved, between two page fetches), which makes it a move, not
    a delete. Its cached resource is dropped at once, so a crash before the
    feed is drained is covered by the start-up replay (files.get)."""
    updates: List[Update] = []

    def _superseded(node_id: int) -> None:
        # A later change of the same node decides it; an earlier deferral no longer applies.
        if deferred is not None:
            while node_id in deferred:
                deferred.remove(node_id)

    removed_here: Set[str] = set()

    def _remove(cl_id: str) -> None:
        removed_here.add(cl_id)
        db.delete_cl_resource(cl_id, with_refresh=True)  # one commit
        node = db.get_node_by_cl_id(cl_id)
        if node is not None and node.node_id > 0:
            _superseded(node.node_id)
            if deferred is not None:
                deferred.append(node.node_id)
            else:
                updates.append(NodeRemove(node_id=node.node_id))

    for cl_id in removed_ids:
        _remove(cl_id)

    files = [f for f in files if not is_stale(db, f)]
    # Pass 1: cache every resource, so a parent that arrives later in the same
    # page (a move into a new folder) is known before children are resolved.
    # No yield here: the staleness test above and these writes happen
    # together, so a listing never writes back an older version over one
    # the change feed delivered meanwhile.
    for f in files:
        if f.get("id") and not f.get("trashed"):
            db.save_cl_resource(resource_from_file(f), parent_ids=parent_ids(f))
    # Pass 2 in folder-first order (parents within the batch before children).
    ids_in_batch = {f.get("id") for f in files}
    pending = [f for f in files if f.get("id")]
    ordered: List[Dict[str, Any]] = []
    placed: Set[str] = set()
    while pending:
        progressed = [f for f in pending
                      if not any(p in ids_in_batch and p not in placed for p in (f.get("parents") or []))
                      or f.get("trashed")]
        if not progressed:
            progressed = pending  # cycles cannot happen in Drive; never loop forever
        for f in progressed:
            ordered.append(f)
            placed.add(f["id"])
        pending = [f for f in pending if f["id"] not in placed]
    for f in ordered:
        yield
        fid = f.get("id")
        if f.get("trashed"):
            _remove(fid)
            continue
        if fid not in removed_here and _overtaken(db, f):
            # While this batch yielded, a later change of the item (a newer
            # version, or its removal) was applied: that one decides it.
            continue
        parents = parent_ids(f)
        node = db.get_node_by_cl_id(fid)
        if node is not None and node.node_id < 0:
            continue  # special roots (My Drive itself)
        parent_node_id = resolve_parent_node(db, parents)
        if node is not None:
            _superseded(node.node_id)
            if (parent_node_id is not None and node.parent_id != parent_node_id
                    and not (node.sync_flags & SyncFlag.EXT)
                    and outside_synced_area(db, parent_node_id) and db.get_fs_item(node.node_id) is not None):
                # Moved into a part of the cloud that is not synced (a shared
                # drive not chosen for sync, or the top of Shared with me):
                # it left the synced area, as a move out of My Drive does.
                updates.append(NodeRemove(node_id=node.node_id))
                continue
            if parent_node_id is None and deferred is not None:
                deferred.append(node.node_id)
            elif parent_node_id is None:
                updates.append(NodeRemove(node_id=node.node_id))
            else:
                updates.append(NodeUpdate(node_id=node.node_id, parent_id=parent_node_id, sync_flags=node.sync_flags))
            continue
        if parent_node_id is None:
            continue  # held until its parent is known
        if parent_node_id in (-2, -3):
            flags = top_child_flags(db, parent_node_id, fid)
        else:
            # The flags a new child gets from its parent (selective sync).
            flags = db.new_child_flags(parent_node_id)
        new_id = db.add_node(parent_id=parent_node_id, sync_flags=flags)
        db.add_synced_item(node_id=new_id, cl_item=cloud_item_from_file(new_id, f))
        updates.append(
            NodeAdd(node_id=new_id, parent_id=parent_node_id, sync_flags=flags, cl_id=fid,
                    fs_name=str(f.get("name", "")))
        )
    return updates


def resolve_deferred(db: AccountSyncDB, deferred: Iterable[int], *, pending: Optional[Set[int]] = None) -> List[Update]:
    """Decide nodes whose parent was unknown while the feed was read: a move
    when the parent is known now. Before a successful drain, save unresolved
    moves in pending instead of assuming they left the synced area."""
    out: List[Update] = []
    for nid in dict.fromkeys(deferred):
        node = db.get_node(nid)
        cl = db.get_cl_item(nid) if node is not None else None
        if node is None or cl is None:
            continue
        if db.get_cl_resource(cl.cl_id) is None:
            out.append(NodeRemove(node_id=nid))  # trashed or removed, and still so at the end of the feed
            continue
        parent = resolve_parent_node(db, db.get_cl_parents(cl.cl_id))
        if parent is None and pending is not None:
            pending.add(nid)
        elif parent is None or (parent != node.parent_id and not (node.sync_flags & SyncFlag.EXT)
                                and outside_synced_area(db, parent) and db.get_fs_item(nid) is not None):
            out.append(NodeRemove(node_id=nid))
        else:
            out.append(NodeUpdate(node_id=nid, parent_id=parent, sync_flags=node.sync_flags))
    return out


def flush_removals_before(db: AccountSyncDB, deferred: List[int], updates: List[Update]) -> List[Update]:
    """Removals deferred from earlier pages of a feed of items whose
    folder gets an item added, moved in or changed on this page are applied
    now, ahead of this page's updates, so a name the removed item frees is
    free for the newcomer (removes before adds, as within one page)."""
    if not deferred or not updates:
        return updates
    folders = {u.parent_id for u in updates if isinstance(u, (NodeAdd, NodeUpdate)) and u.parent_id is not None}
    first: List[Update] = []
    for nid in list(dict.fromkeys(deferred)):
        node = db.get_node(nid)
        cl = db.get_cl_item(nid) if node is not None else None
        if node is None or cl is None or db.get_cl_resource(cl.cl_id) is not None:
            continue  # a deferred move (its resource is cached), not a removal
        if node.parent_id in folders:
            first.append(NodeRemove(node_id=nid))
            while nid in deferred:
                deferred.remove(nid)
    return first + updates


def attach_held_children(db: AccountSyncDB, parent_node_id: int) -> List[Update]:
    """Create nodes for cached children of a folder node that have none yet."""
    pcl = db.get_cl_item(parent_node_id)
    if pcl is None:
        return []
    out: List[Update] = []
    for res in db.get_cl_resource_children(pcl.cl_id):
        if db.get_node_by_cl_id(res.cl_id) is not None:
            continue
        if res.props.get("trashed"):
            continue
        out.extend(process_resources(db, [res.props]))
    return out


RESYNC_MIN_INTERVAL = 60.0


class PageTokenRejected(Exception):
    """changes.list rejected the stored page token (410 or 400)."""


# --- Adaptive Backoff Controller ---

class Backoff:
    """Poll backoff: 2 -> 4 -> 8 -> 12 s, interruptible."""

    def __init__(self, base: float = POLL_BACKOFF_MIN, factor: float = 2.0, cap: float = POLL_BACKOFF_MAX) -> None:
        self.base = base
        self.factor = factor
        self.cap = cap
        self._wait_time: float = base
        self._interrupted: bool = False
        self._wait_task: Optional[asyncio.Task] = None

    async def wait(self) -> None:
        if self._interrupted:
            self._interrupted = False
            self._wait_time = self.base
            return
        curr_sleep = self._wait_time
        self._wait_time = min(self._wait_time * self.factor, self.cap)
        try:
            self._wait_task = asyncio.create_task(asyncio.sleep(curr_sleep))
            await self._wait_task
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is not None and current.cancelling():
                raise
            self._interrupted = False
            self._wait_time = self.base
        finally:
            self._wait_task = None

    def reset(self) -> None:
        self._wait_time = min(self._wait_time, self.base)

    def interrupt(self) -> None:
        self._interrupted = True
        self.reset()
        if self._wait_task is not None and not self._wait_task.done():
            self._wait_task.cancel()

    def will_wait(self) -> bool:
        return not self._interrupted

    @property
    def current_wait_time(self) -> float:
        return self._wait_time


# --- Cloud Change Poller ---

class CloudChangePoller:
    """Polls changes.list for each registered top and feeds process_resources.

    - The stored page token is never discarded: a 410/400 on it is logged and
      the same token is retried next cycle; a 401 is an auth
      problem handled by the client and never touches the token.
    - The token is saved after each page is processed.
    - A rejected refresh token stops polling until resume_polling().
    """

    def __init__(
        self,
        client: GDClient,
        db: AccountSyncDB,
        callback: Optional[Callable[[List[Update]], Any]] = None,
        resync_callback: Optional[Callable[[Any], Any]] = None,
    ) -> None:
        self.client = client
        self.db = db
        self.callback = callback
        self.resync_callback = resync_callback
        t = get_timings()
        self._poll_top_ids: Set[str] = set()
        self._poll_backoff = Backoff(base=t.poll_min, factor=2.0, cap=t.poll_max)
        self._poll_evt = asyncio.Event()
        self._poll_evt.set()
        self._asked = asyncio.Event()  # a poll asked for while paused (the loop refuses it)
        self._running: bool = False
        self._poll_task: Optional[asyncio.Task] = None
        self.poll_cycles: int = 0
        self.last_error: Optional[str] = None
        # Passes over every top: the number of the last one started, and of
        # the last one that read every feed to its end without an error
        # (drained_once waits on these).
        self._pending_parents: Set[int] = set()
        self._pass_started: int = 0
        self._pass_drained: int = 0
        self._pass_failed: int = 0
        self._drain_evt = asyncio.Event()
        self._last_resync: Dict[str, float] = {}
        # Tops polled without driveId: My Drive, keyed by its real root id,
        # or the "root" alias before it is known.
        self.main_tops: Set[str] = {MAIN_TOP}

    def polling_add(self, top_id: str) -> None:
        self._poll_top_ids.add(top_id)
        if self._running:
            self.trigger_poll_changes()

    def polling_remove(self, top_id: str) -> None:
        """Drop a top from the poll set and forget any
        scheduled re-list for it."""
        self._poll_top_ids.discard(top_id)
        self._last_resync.pop(top_id, None)

    def pause_polling(self) -> None:
        self._poll_evt.clear()

    def resume_polling(self) -> None:
        self._poll_backoff.reset()
        self._poll_evt.set()

    @property
    def is_paused(self) -> bool:
        return not self._poll_evt.is_set()

    def trigger_poll_changes(self) -> None:
        if self.is_paused:
            self._asked.set()  # the paused loop wakes and refuses it (_wait_for_resume)
        self._poll_backoff.interrupt()

    async def _wait_for_resume(self) -> None:
        """Paused: wait for the resume. A poll asked for meanwhile wakes the
        loop, which decides here not to poll and says so (the tests read
        this line), then waits again."""
        resume = asyncio.ensure_future(self._poll_evt.wait())
        asked = asyncio.ensure_future(self._asked.wait())
        try:
            await asyncio.wait({resume, asked}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            resume.cancel()
            asked.cancel()
        self._asked.clear()
        if not self._poll_evt.is_set():
            logger.debug("Poll asked for while polling is paused: the poll loop did not poll")

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._poll_task = asyncio.create_task(self._poll_loop())

    async def stop(self) -> None:
        self._running = False
        if self._poll_task is not None:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
            self._poll_task = None

    async def _poll_loop(self) -> None:
        while self._running:
            while not self._poll_evt.is_set():
                await self._wait_for_resume()
            try:
                had_changes = await self.poll_changes()
                self.poll_cycles += 1
                if had_changes:
                    self._poll_backoff.reset()
                # The wait this cycle chose (0 when a poll was requested while
                # the cycle ran): the tests read the cadence from this line.
                logger.debug("Poll cycle %d: changes=%s, next wait %.3f s", self.poll_cycles, had_changes,
                             self._poll_backoff.current_wait_time if self._poll_backoff.will_wait() else 0.0)
                await self._poll_backoff.wait()
            except asyncio.CancelledError:
                raise
            except ReauthRequiredError as exc:
                logger.warning("Polling stopped: %s", exc)
                self.pause_polling()
            except Exception as exc:
                logger.warning("Error in cloud change poll loop: %s", exc, exc_info=True)
                await self._poll_backoff.wait()

    async def drained_once(self, timeout: float = 60.0) -> bool:
        """Wait for a pass over every top that starts after this call and
        reads each change feed to its end without an error: once it has,
        every cloud change Drive listed by then is in the cache and the
        node tree. False when polling is stopped or paused, or no such pass
        finished within `timeout`, or the first one that started after
        this call failed (offline, Drive failing, a rejected page token)."""
        target = self._pass_started + 1
        self.trigger_poll_changes()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while self._pass_drained < target:
            remaining = deadline - loop.time()
            if not self._running or self.is_paused or remaining <= 0 or self._pass_failed >= target:
                return False
            evt = self._drain_evt
            try:
                await asyncio.wait_for(evt.wait(), min(remaining, 1.0))
            except asyncio.TimeoutError:
                continue
        return True

    def _pass_done(self, n: int, failed: bool = False) -> None:
        if failed:
            self._pass_failed = max(self._pass_failed, n)
        else:
            self._pass_drained = max(self._pass_drained, n)
        evt, self._drain_evt = self._drain_evt, asyncio.Event()
        evt.set()

    async def poll_changes(self) -> bool:
        """One pass over every registered top. Returns True if any change arrived."""
        had_changes = False
        self._pass_started += 1
        this_pass = self._pass_started
        failed = False
        tops = sorted(self._poll_top_ids, key=lambda t: t not in self.main_tops)
        for top_id in tops:
            if top_id not in self._poll_top_ids:
                continue
            try:
                had_changes |= await self._poll_top(top_id, None)
                self.last_error = None
            except (asyncio.CancelledError, ReauthRequiredError):
                raise
            except PageTokenRejected as exc:
                failed = True
                self.last_error = str(exc)
                await self._resync(top_id, exc)
            except Exception as exc:
                failed = True
                self.last_error = str(exc)
                logger.warning("While polling for %s: %s", top_id, exc, exc_info=True)
        self._pass_done(this_pass, failed)
        return had_changes

    async def _resync(self, top_id: str, exc: Exception) -> None:
        """Drive rejected the stored page token. The poller
        never drops it itself; the account re-lists the top safely (nothing
        is deleted without a files.get confirming it) and stores a fresh
        token. At most one re-list per RESYNC_MIN_INTERVAL; until then the
        token is kept and retried."""
        now = asyncio.get_running_loop().time()
        last = self._last_resync.get(top_id)
        callback = self.resync_callback
        if callback is None or (last is not None and now - last < RESYNC_MIN_INTERVAL):
            logger.warning("While polling for %s: the page token was rejected (%s); keeping it", top_id, exc)
            return
        self._last_resync[top_id] = now
        logger.warning("While polling for %s: the page token was rejected (%s); re-listing the top", top_id, exc)
        try:
            res = callback(top_id)
            if asyncio.iscoroutine(res):
                await res
        except (asyncio.CancelledError, ReauthRequiredError):
            raise
        except Exception:
            logger.warning("Re-listing %s failed; the stored token is kept", top_id, exc_info=True)

    async def _deliver(self, updates: List[Update]) -> None:
        if updates and self.callback:
            res = self.callback(updates)
            if asyncio.iscoroutine(res):
                await res

    def defer_unknown_parents(self, deferred: Iterable[int]) -> List[Update]:
        """A listing or files.get can see a move ahead of the change feed.
        Resync runs inside the poller, so it cannot wait for drained_once.
        """
        ready = resolve_deferred(self.db, deferred, pending=self._pending_parents)
        if self._pending_parents:
            self.trigger_poll_changes()
        return ready

    async def _poll_top(self, top_id: str, drive_id: Optional[str]) -> bool:
        had_changes = False
        token = self.db.get_change_token(top_id)
        if not token:
            token = await self.client.get_start_page_token(drive_id=drive_id)
            self.db.set_change_token(top_id, token)
        # Items moved into a folder that is not known yet: decided once the
        # feed is drained, so a move into a folder whose own change is on a
        # later page stays a move (spine Z6). A crash before that is covered
        # by the start-up replay, which re-checks such items with files.get.
        # Only observations made before this pass are covered by its final token.
        deferred = list(self._pending_parents)
        self._pending_parents.clear()
        while True:
            try:
                resp = await self.client.list_changes(page_token=token, drive_id=drive_id, page_size=1000)
            except (TokenExpiredError, BadRequestError) as exc:
                await self._deliver(resolve_deferred(self.db, deferred, pending=self._pending_parents))
                raise PageTokenRejected(str(exc)) from exc
            except ReauthRequiredError:
                self._pending_parents.update(deferred)
                raise
            except Exception:
                await self._deliver(resolve_deferred(self.db, deferred, pending=self._pending_parents))
                raise
            raw_changes = resp.get("changes", []) or []
            if raw_changes:
                had_changes = True
                try:
                    updates = await self._process_changes_for_top(top_id, drive_id is not None, raw_changes, deferred)
                except ReauthRequiredError:
                    self._pending_parents.update(deferred)
                    raise
                except Exception:
                    await self._deliver(resolve_deferred(self.db, deferred, pending=self._pending_parents))
                    raise
                await self._deliver(flush_removals_before(self.db, deferred, updates))
            new_token = resp.get("nextPageToken") or resp.get("newStartPageToken")
            if new_token:
                self.db.set_change_token(top_id, str(new_token))
                token = str(new_token)
            if not resp.get("nextPageToken"):
                await self._deliver(resolve_deferred(self.db, deferred))
                return had_changes

    async def _process_changes_for_top(
        self, top_id: str, is_shared_drive: bool, raw_changes: List[Dict[str, Any]],
        deferred: Optional[List[int]] = None,
    ) -> List[Update]:
        files: List[Dict[str, Any]] = []
        removed: List[str] = []
        # A file listed more than once on a page: only its last change counts
        # (changes come oldest first), so a removal and a later change of the
        # same file are decided by the later one.
        last_of: Dict[str, int] = {}
        for i, change in enumerate(raw_changes):
            if change.get("changeType", "file") == "file":
                fid = change.get("fileId") or (change.get("file") or {}).get("id")
                if fid:
                    last_of[str(fid)] = i
        for i, change in enumerate(raw_changes):
            change_type = change.get("changeType", "file")
            if change_type != "file":
                continue
            file_res = change.get("file") or {}
            file_id = change.get("fileId") or file_res.get("id")
            if not file_id or last_of.get(str(file_id)) != i:
                continue
            is_removed = bool(change.get("removed", False))
            is_trashed = bool(file_res.get("trashed", False))
            if is_removed or is_trashed:
                if is_removed or not file_res:
                    removed.append(file_id)
                else:
                    files.append(file_res)
                continue
            if file_res:
                files.append(file_res)
        return await process_resources_async(self.db, files, removed, deferred=deferred)
