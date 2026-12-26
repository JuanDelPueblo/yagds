"""The registry of new local items whose add is in flight (ctx.adds_in_flight).

A dict of path -> AddCloudItem that also knows each work's paths, so a
work that ends drops its own entries without scanning the whole registry.
With tens of thousands of adds queued (a large first scan), that scan per
finished or cancelled add made a pause block the event loop for minutes.
"""

from __future__ import annotations

import asyncio
import collections
from typing import Any, Dict, List, Optional, Set


class AddsInFlight(Dict[str, Any]):
    """path -> work, with a reverse index work -> paths, and an index by the
    inode each work adds (work.kwargs["ino"], set before it registers).

    The inode index and the registration order serve the last check before
    a create (AddCloudItem._create_gate): one local item is created in the
    cloud by one add only. An entry of the path index can be overwritten
    by a younger add of the same path; the inode index keeps every work
    until it ends."""

    def __init__(self) -> None:
        super().__init__()
        self._paths: Dict[int, Set[str]] = {}
        self._by_ino: Dict[str, Dict[int, Any]] = {}
        self._ino_of: Dict[int, str] = {}
        self._seq: Dict[int, int] = {}
        self._next = 0

    def __setitem__(self, key: str, work: Any) -> None:
        old = super().get(key)
        if old is not None and old is not work:
            self._unindex(key, old)
        super().__setitem__(key, work)
        self._paths.setdefault(id(work), set()).add(key)
        wid = id(work)
        if wid not in self._seq:
            self._next += 1
            self._seq[wid] = self._next
        ino = getattr(work, "kwargs", {}).get("ino")
        if ino and self._ino_of.get(wid) != ino:
            self._drop_ino(wid)
            self._ino_of[wid] = ino
            self._by_ino.setdefault(ino, {})[wid] = work

    def older_rivals(self, work: Any, path: str, ino: Optional[str]) -> List[Any]:
        """Adds registered before `work` that add the item at `path` or the
        item with inode `ino`: `work` must not create that item while one
        of them runs."""
        me = self._seq.get(id(work), self._next + 1)
        out: Dict[int, Any] = {}
        other = super().get(path)
        if other is not None and other is not work:
            out[id(other)] = other
        for wid, w in (self._by_ino.get(ino, {}) if ino else {}).items():
            if w is not work:
                out[wid] = w
        return [w for wid, w in out.items() if self._seq.get(wid, 0) < me]

    def _drop_ino(self, wid: int) -> None:
        ino = self._ino_of.pop(wid, None)
        if ino is not None:
            works = self._by_ino.get(ino)
            if works is not None:
                works.pop(wid, None)
                if not works:
                    del self._by_ino[ino]

    def __delitem__(self, key: str) -> None:
        work = super().__getitem__(key)
        super().__delitem__(key)
        self._unindex(key, work)

    _MISSING = object()

    def pop(self, key: str, default: Any = _MISSING) -> Any:  # type: ignore[override]
        if key in self:
            work = super().pop(key)
            self._unindex(key, work)
            return work
        if default is self._MISSING:
            raise KeyError(key)
        return default

    def clear(self) -> None:
        super().clear()
        self._paths.clear()
        self._by_ino.clear()
        self._ino_of.clear()
        self._seq.clear()

    def drop_work(self, work: Any) -> None:
        """Remove every entry that maps to `work` (the work has ended)."""
        for key in self._paths.pop(id(work), ()):
            if super().get(key) is work:
                super().__delitem__(key)
        self._drop_ino(id(work))
        self._seq.pop(id(work), None)

    def _unindex(self, key: str, work: Any) -> None:
        keys = self._paths.get(id(work))
        if keys is not None:
            keys.discard(key)
            if not keys:
                del self._paths[id(work)]


class FifoSemaphore:
    """An asyncio.Semaphore for queues of tens of thousands of waiters.

    asyncio.Semaphore removes each waiter from its deque when it is woken or
    cancelled (deque.remove, linear), so cancelling N queued works (a pause,
    a folder deleted) costs N squared and stalls the event loop for seconds.
    Here a cancelled waiter is only marked and skipped when it reaches the
    front, so a cancel and a wake are O(1). FIFO like asyncio.Semaphore: a
    newcomer never takes a slot ahead of someone waiting."""

    def __init__(self, value: int) -> None:
        self._value = value
        self._waiters: "collections.deque[asyncio.Future[bool]]" = collections.deque()
        self._live = 0  # waiters not cancelled and not woken yet

    def locked(self) -> bool:
        return self._value == 0 or self._live > 0

    async def acquire(self) -> bool:
        if self._value > 0 and self._live == 0:
            self._value -= 1
            return True
        fut: "asyncio.Future[bool]" = asyncio.get_running_loop().create_future()
        self._waiters.append(fut)
        self._live += 1
        try:
            await fut
        except asyncio.CancelledError:
            if fut.done() and not fut.cancelled():
                self.release()  # woken (handed a slot) but cancelled before running: pass it on
            else:
                self._live -= 1
                # A release may have skipped this cancelled waiter while
                # _live still counted it, so a newcomer queued with a slot
                # free: hand free slots to whoever waits now.
                self._wake()
            raise
        return True

    def release(self) -> None:
        self._value += 1
        self._wake()

    def _wake(self) -> None:
        while self._value > 0 and self._waiters:
            fut = self._waiters.popleft()
            if fut.done():
                continue  # cancelled while waiting
            self._live -= 1
            self._value -= 1
            fut.set_result(True)

    async def __aenter__(self) -> None:
        await self.acquire()

    async def __aexit__(self, *exc: Any) -> None:
        self.release()
