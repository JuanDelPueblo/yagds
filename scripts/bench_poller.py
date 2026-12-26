"""Run flock /tmp/yagds-perf.lock .venv/bin/python -m scripts.bench_poller on disk."""

import asyncio
import tempfile
import threading
from pathlib import Path
from time import perf_counter, thread_time
from unittest.mock import patch

from yagds.app.ipc import DaemonIPCServer, IPCClient
from yagds.core.db import AccountSyncDB, _AccountConnection
from yagds.core.models import CloudItem, CloudItemType, SpecialRootID
from yagds.drive.poller import CloudChangePoller, process_resources_async


def resource(i, version):
    return dict(id=str(i), name=f"{i}.txt", parents=["root"], version=str(version),
                mimeType="text/plain", size="5", md5Checksum=str(version))


class Feed:
    def __init__(self):
        self.changes = [{"file": resource(i, 2)} for i in range(5000)]

    async def list_changes(self, page_token, drive_id, page_size):
        start = int(page_token)
        end = start + page_size
        key = "nextPageToken" if end < len(self.changes) else "newStartPageToken"
        return {"changes": self.changes[start:end], key: str(end)}


def probe(directory, stop):
    client = IPCClient(config_dir=directory)
    samples = []
    while not stop.is_set():
        start = perf_counter()
        client._send_command_socket("get_status")
        samples.append((perf_counter() - start) * 1000)
        stop.wait(.005)
    return samples


async def measure(directory, name, work):
    commits = []

    def timed(method):
        def wrapper(conn, *args):
            if conn.batch_depth or not conn.in_transaction:
                return method(conn, *args)
            start, cpu = perf_counter(), thread_time()
            result = method(conn, *args)
            commits.append((perf_counter() - start, thread_time() - cpu))
            return result
        return wrapper

    stop = threading.Event()
    probes = asyncio.create_task(asyncio.to_thread(probe, directory, stop))
    await asyncio.sleep(0)
    with patch.object(_AccountConnection, "commit", timed(_AccountConnection.commit)), \
            patch.object(_AccountConnection, "__exit__", timed(_AccountConnection.__exit__)):
        start, cpu = perf_counter(), thread_time()
        try:
            await work
        finally:
            wall, cpu = perf_counter() - start, thread_time() - cpu
            stop.set()
    samples = sorted(await probes)
    durations, costs = zip(*commits)
    print(f"{name}: wall/thread CPU {wall:.4f}/{cpu:.4f}s, {len(commits)} commits "
          f"{sum(durations):.4f}/{sum(costs):.4f}s, max {max(durations)*1000:.2f}ms, "
          f"{len(samples)} status requests median/max "
          f"{samples[len(samples)//2]:.2f}/{max(samples):.2f}ms", flush=True)


def setup(path):
    db = AccountSyncDB("bench", path)
    root = SpecialRootID.MAIN.value
    db.add_synced_item(root, cl_item=CloudItem(node_id=root, cl_id="root", cl_name="root",
                                             cl_type=CloudItemType.FOLDER.value))
    db.set_change_token("root", "0")
    return db


async def main(directory):
    server = DaemonIPCServer(config_dir=directory)
    await server.start()
    feed = Feed()
    with setup(directory / "bench.db") as db:
        print("synchronous", db._conn.execute("PRAGMA synchronous").fetchone()[0])
        files = [resource(i, 1) for i in range(10000)]

        async def listing():
            for offset in range(0, len(files), 1000):
                await process_resources_async(db, files[offset:offset+1000])

        await measure(directory, "listing", listing())
        await measure(directory, "changes", CloudChangePoller(feed, db)._poll_top("root", None))
        assert db.get_change_token("root") == "5000"
    await server.stop()
    server.settings_db.close()

    path = directory / "restart.db"
    with setup(path) as db:
        task = asyncio.create_task(CloudChangePoller(feed, db)._poll_top("root", None))
        while db.get_change_token("root") == "0":
            await asyncio.sleep(0)
            if task.done():
                await task
                raise AssertionError("Expected a partial second page")
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
    with AccountSyncDB("bench", path) as db:
        assert db.get_change_token("root") == "1000"
        assert db.get_cl_resource("1999")
        assert db.get_node_by_cl_id("1000") and not db.get_node_by_cl_id("1999")
        await CloudChangePoller(feed, db)._poll_top("root", None)
    with AccountSyncDB("bench", path) as db:
        assert db.get_change_token("root") == "5000"
        assert len({db.get_node_by_cl_id(str(i)).node_id for i in range(5000)}) == 5000
        print("Replayed partial second page and verified 5000 distinct nodes")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=".") as tmp:
        asyncio.run(main(Path(tmp)))
