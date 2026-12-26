"""Unit tests of yagds/sync/inflight.py: the adds-in-flight registry and
the FIFO semaphore with O(1) cancels."""

from __future__ import annotations

import asyncio
import gc
import time

from yagds.sync.inflight import AddsInFlight, FifoSemaphore


def test_adds_in_flight_drops_a_works_paths_only():
    reg = AddsInFlight()
    a, b = object(), object()
    reg["/x"] = a
    reg["/y"] = a
    reg["/z"] = b
    reg["/y2"] = reg.pop("/y")
    del reg["/x"]
    reg["/x"] = b  # another work now adds /x
    reg.drop_work(a)
    assert reg == {"/z": b, "/x": b}
    reg.drop_work(b)
    assert reg == {} and reg.pop("/q", None) is None


def test_fifo_semaphore_order_cancel_and_handoff():
    async def run():
        sem = FifoSemaphore(1)
        order = []

        async def user(i, hold):
            async with sem:
                order.append(i)
                await asyncio.sleep(hold)

        first = asyncio.create_task(user(0, 0.05))
        await asyncio.sleep(0)
        tasks = [asyncio.create_task(user(i, 0)) for i in range(1, 6)]
        await asyncio.sleep(0)
        tasks[1].cancel()  # 2 is cancelled while waiting
        await asyncio.gather(first, *tasks, return_exceptions=True)
        assert order == [0, 1, 3, 4, 5]
        assert not sem.locked()

        # Woken, then cancelled before it ran: the slot goes to the next one.
        async with sem:
            w1 = asyncio.create_task(sem.acquire())
            w2 = asyncio.create_task(sem.acquire())
            await asyncio.sleep(0)
        w1.cancel()
        assert await w2 is True
        sem.release()
        assert not sem.locked()

    asyncio.run(run())


def _cancel_cost(n: int) -> float:
    """CPU time of this thread for cancelling n queued waiters, last first
    (the order in which a search from the front of the queue costs most),
    with the garbage collector off so that it does not land in one size."""

    async def run():
        sem = FifoSemaphore(1)
        await sem.acquire()
        tasks = [asyncio.create_task(sem.acquire()) for _ in range(n)]
        await asyncio.sleep(0)
        t0 = time.thread_time()
        for t in reversed(tasks):
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        took = time.thread_time() - t0
        sem.release()
        assert not sem.locked()
        return took

    was = gc.isenabled()
    gc.disable()
    try:
        return asyncio.run(run())
    finally:
        if was:
            gc.enable()


def test_fifo_semaphore_cancelling_many_waiters_is_linear():
    """Cancelling 4 times as many waiters costs about 4 times as much, not
    16 (asyncio.Semaphore's deque.remove, or any cancel that walks the
    queue). The two sizes are measured in the same run, best of three
    rounds each, in CPU time of this thread: a busy machine slows both
    alike and leaves their ratio, which is what is judged."""
    n = 4000
    small = min(_cancel_cost(n) for _ in range(3))
    large = min(_cancel_cost(4 * n) for _ in range(3))
    assert large < 8 * small, f"{4 * n} waiters cost {large:.4f} s, {n} cost {small:.4f} s"


def test_fifo_semaphore_newcomer_is_woken_after_a_cancelled_waiter_is_skipped():
    """A waiter is cancelled, the holder releases before the cancelled task
    has run, and a newcomer asks in the same loop tick: it queues behind the
    stale count and must still get the free slot."""
    async def main() -> None:
        sem = FifoSemaphore(1)
        await sem.acquire()
        waiter = asyncio.ensure_future(sem.acquire())
        await asyncio.sleep(0)          # the waiter is queued
        waiter.cancel()                 # cancelled, its task has not run yet
        sem.release()                   # skips the cancelled waiter
        newcomer = asyncio.ensure_future(sem.acquire())
        assert await asyncio.wait_for(newcomer, 1.0) is True
        sem.release()
        assert await asyncio.wait_for(sem.acquire(), 1.0) is True

    asyncio.run(main())


class _W:
    def __init__(self, ino):
        self.kwargs = {"ino": ino}


def test_older_rivals_by_path_and_by_inode():
    """The last check before a create: an add waits only for adds of the same
    path or inode registered before it (never the other way round, so two
    adds never wait for each other), and an overwritten path entry still
    leaves the older work found by its inode until it ends."""
    reg = AddsInFlight()
    old, young, other = _W("1/5"), _W("1/5"), _W("1/9")
    reg["/a/X3"] = old
    reg["/a/X3b"] = other
    reg["/a/X4"] = old  # followed its item (redirect_add)
    del reg["/a/X3"]
    reg["/a/X4"] = young  # a scan's add of the same entry overwrites the path entry
    assert reg.older_rivals(young, "/a/X4", "1/5") == [old]
    assert reg.older_rivals(old, "/a/X4", "1/5") == []
    assert reg.older_rivals(other, "/a/X3b", "1/9") == []
    reg.drop_work(old)
    assert reg.older_rivals(young, "/a/X4", "1/5") == []
    young.kwargs["ino"] = "1/7"
    reg["/a/X4"] = young  # registered again for another entry: indexed by its new inode
    assert reg.older_rivals(_W(None), "/zz", "1/5") == []
    late = _W("1/7")
    reg["/b/q"] = late
    assert reg.older_rivals(late, "/b/q", "1/7") == [young]
