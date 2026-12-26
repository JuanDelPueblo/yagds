"""Unit tests: a large batch applied with yields.

process_resources_async yields to the event loop while it creates nodes, so
the change feed can apply a later change of an item in the middle of a
listing batch. The listing's older copy must never win: no older resource is
written back to the cache, and a removed item is not brought back."""

from __future__ import annotations

import asyncio
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict

from yagds.core.db import AccountSyncDB
from yagds.core.models import CloudItem, CloudItemType, FSItem, FSItemType, NodeAdd, SpecialRootID
from yagds.drive.poller import YIELD_EVERY, _process_steps, process_resources, process_resources_async


def _file(fid: str, name: str, version: int, md5: str = "h", parent: str = "root",
          trashed: bool = False) -> Dict[str, Any]:
    return {"id": fid, "name": name, "mimeType": "text/plain", "modifiedTime": "2026-01-01T12:00:00Z",
            "size": "5", "md5Checksum": md5, "parents": [parent], "version": str(version), "trashed": trashed}


class TestYieldingBatch(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.db = AccountSyncDB("acc", Path(self.temp_dir) / "db.sqlite")
        root = SpecialRootID.MAIN.value
        self.db.add_synced_item(
            node_id=root,
            fs_item=FSItem(node_id=root, fs_name="/tmp/gd", fs_type=FSItemType.DIR.value),
            cl_item=CloudItem(node_id=root, cl_id="root", cl_name="root", cl_type=CloudItemType.FOLDER.value),
        )

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _listing(self, n: int):
        return [_file(f"id{i}", f"f{i}.txt", version=1) for i in range(n)]

    def test_newer_version_applied_mid_batch_wins(self) -> None:
        steps = _process_steps(self.db, self._listing(10))
        for _ in range(3):
            next(steps)  # three items placed, then the feed runs
        late = process_resources(self.db, [_file("id7", "renamed.txt", version=5, md5="new")])
        self.assertEqual([type(u) for u in late], [NodeAdd])
        try:
            while True:
                next(steps)
        except StopIteration as done:
            updates = done.value
        self.assertNotIn("id7", [u.cl_id for u in updates if isinstance(u, NodeAdd)])
        res = self.db.get_cl_resource("id7")
        self.assertEqual((res.cl_name, res.cl_checksum, res.props.get("version")), ("renamed.txt", "new", "5"))
        node = self.db.get_node_by_cl_id("id7")
        self.assertEqual(self.db.get_cl_item(node.node_id).cl_name, "renamed.txt")
        self.assertEqual(len([u for u in updates if isinstance(u, NodeAdd)]), 9)

    def test_item_trashed_mid_batch_is_not_brought_back(self) -> None:
        steps = _process_steps(self.db, self._listing(10))
        for _ in range(2):
            next(steps)
        process_resources(self.db, [_file("id5", "f5.txt", version=3, trashed=True)])
        try:
            while True:
                next(steps)
        except StopIteration as done:
            updates = done.value
        self.assertIsNone(self.db.get_cl_resource("id5"))
        self.assertIsNone(self.db.get_node_by_cl_id("id5"))
        self.assertNotIn("id5", [u.cl_id for u in updates if isinstance(u, NodeAdd)])

    def test_trashed_then_alive_in_one_batch_still_counts_as_alive(self) -> None:
        updates = process_resources(self.db, [_file("idx", "x.txt", version=2, trashed=True),
                                              _file("idx", "x.txt", version=3)])
        self.assertEqual([u.cl_id for u in updates if isinstance(u, NodeAdd)], ["idx"])

    def test_async_variant_yields_and_matches_the_sync_result(self) -> None:
        n = YIELD_EVERY * 3 + 7
        ticks = []

        async def run():
            async def ticker():
                while True:
                    ticks.append(1)
                    await asyncio.sleep(0)

            t = asyncio.create_task(ticker())
            try:
                return await process_resources_async(self.db, self._listing(n))
            finally:
                t.cancel()

        updates = asyncio.run(run())
        self.assertEqual(len([u for u in updates if isinstance(u, NodeAdd)]), n)
        self.assertGreaterEqual(len(ticks), 3, "the batch never yielded to the loop")

    def _count_commits(self) -> list:
        commits: list = []
        self.db._conn.set_trace_callback(lambda sql: commits.append(sql) if sql.strip().upper() == "COMMIT" else None)
        return commits

    def test_a_large_batch_commits_once_per_slice_not_once_per_row(self) -> None:
        """Each commit is an fsync (synchronous=FULL) on the event loop. A
        1,000-item listing page used to commit three times per item (cache
        row, node, cloud row): seconds per slice on a real disk, during
        which nothing else ran."""
        n = YIELD_EVERY * 10
        commits = self._count_commits()
        updates = asyncio.run(process_resources_async(self.db, self._listing(n)))
        self.assertEqual(len([u for u in updates if isinstance(u, NodeAdd)]), n)
        # Every slice commits once; a slice is cut short by time on a slow
        # machine, so allow some more, but far fewer than one per item.
        self.assertLessEqual(len(commits), n // 10, f"{len(commits)} commits for {n} items")
        self.assertEqual(len(self.db.list_cl_resource_ids()), n)

    def test_the_sync_variant_commits_once(self) -> None:
        commits = self._count_commits()
        updates = process_resources(self.db, self._listing(50))
        self.assertEqual(len([u for u in updates if isinstance(u, NodeAdd)]), 50)
        self.assertEqual(len(commits), 1)


if __name__ == "__main__":
    unittest.main()
