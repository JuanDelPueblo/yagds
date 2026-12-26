"""
Unit and integration tests for change polling and backoff controllers.
Verifies Backoff stepping, reset, interrupt, and CloudChangePoller change ordering,
Shared-Drive false-removal guard, per-top token tracking, and HTTP 410 recovery.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import patch

from yagds.core.db import AccountSyncDB
from yagds.drive.client import (
    GDClient,
    MockTransport,
)
from yagds.core.models import (
    CloudItem,
    CloudItemType,
    CloudResource,
    FSItem,
    FSItemType,
    NodeAdd,
    NodeRemove,
    NodeUpdate,
    SpecialRootID,
    SyncFlag,
)
from yagds.drive.poller import Backoff, CloudChangePoller


class TestBackoffController(unittest.IsolatedAsyncioTestCase):
    """Test exponential backoff progression, reset, and cancellation/interrupt."""

    async def test_backoff_progression_and_cap(self) -> None:
        backoff = Backoff(base=2.0, factor=2.0, cap=12.0)
        self.assertEqual(backoff.current_wait_time, 2.0)

        # Mock asyncio.sleep to verify progression without waiting wall-clock seconds
        with patch("asyncio.sleep", return_value=None) as mock_sleep:
            # 1st wait: sleeps 2.0, next is 4.0
            await backoff.wait()
            mock_sleep.assert_called_with(2.0)
            self.assertEqual(backoff.current_wait_time, 4.0)

            # 2nd wait: sleeps 4.0, next is 8.0
            await backoff.wait()
            mock_sleep.assert_called_with(4.0)
            self.assertEqual(backoff.current_wait_time, 8.0)

            # 3rd wait: sleeps 8.0, next is 12.0 (capped)
            await backoff.wait()
            mock_sleep.assert_called_with(8.0)
            self.assertEqual(backoff.current_wait_time, 12.0)

            # 4th wait: sleeps 12.0, next remains 12.0
            await backoff.wait()
            mock_sleep.assert_called_with(12.0)
            self.assertEqual(backoff.current_wait_time, 12.0)

    async def test_backoff_reset(self) -> None:
        backoff = Backoff(base=2.0, factor=2.0, cap=12.0)
        with patch("asyncio.sleep", return_value=None):
            await backoff.wait()
            await backoff.wait()
            self.assertEqual(backoff.current_wait_time, 8.0)

            # Reset restores base delay
            backoff.reset()
            self.assertEqual(backoff.current_wait_time, 2.0)

    async def test_backoff_interrupt_immediate_wakeup(self) -> None:
        backoff = Backoff(base=2.0, factor=2.0, cap=12.0)

        # Interrupt before wait()
        backoff.interrupt()
        self.assertFalse(backoff.will_wait())

        # Calling wait() should return immediately without calling asyncio.sleep
        with patch("asyncio.sleep", side_effect=AssertionError("Should not sleep")) as mock_sleep:
            start_t = time.monotonic()
            await backoff.wait()
            elapsed = time.monotonic() - start_t
            self.assertLess(elapsed, 0.1)
            mock_sleep.assert_not_called()

        # After wake-up, next wait will sleep again
        self.assertTrue(backoff.will_wait())
        self.assertEqual(backoff.current_wait_time, 2.0)

    async def test_backoff_interrupt_during_sleep(self) -> None:
        backoff = Backoff(base=2.0, factor=2.0, cap=12.0)
        # Advance backoff to 8.0s
        with patch("asyncio.sleep", return_value=None):
            await backoff.wait()
            await backoff.wait()
            self.assertEqual(backoff.current_wait_time, 8.0)

        async def _trigger_interrupt() -> None:
            # Once the 8 s wait is under way (no fixed delay: on a loaded machine it starts late).
            deadline = time.monotonic() + 60
            while backoff._wait_task is None:
                assert time.monotonic() < deadline, "the wait did not start"
                await asyncio.sleep(0.01)
            backoff.interrupt()

        task = asyncio.create_task(backoff.wait())
        interrupter = asyncio.create_task(_trigger_interrupt())

        start_t = time.monotonic()
        await asyncio.gather(task, interrupter)
        elapsed = time.monotonic() - start_t

        # Ended by the interrupt, well before its 8.0 s (half of it: a loaded machine is slow to switch)
        self.assertLess(elapsed, 4.0)
        self.assertEqual(backoff.current_wait_time, 2.0)


class TestCloudChangePoller(unittest.IsolatedAsyncioTestCase):
    """Test remote change ingestion, batch sorting, Shared Drive guard, and error recovery."""

    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.db_path = Path(self.temp_dir) / "test_poller.db"
        self.db = AccountSyncDB("acc_poller_test", self.db_path)

        # Setup root folder node in DB
        self.root_node_id = SpecialRootID.MAIN.value
        self.db.add_synced_item(
            node_id=self.root_node_id,
            fs_item=FSItem(
                node_id=self.root_node_id,
                fs_name="/tmp/gd",
                fs_type=FSItemType.DIR.value,
            ),
            cl_item=CloudItem(
                node_id=self.root_node_id,
                cl_id="root",
                cl_name="root",
                cl_type=CloudItemType.FOLDER.value,
            ),
        )

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    async def test_reports_update_removal_and_addition(self) -> None:
        """Report each change and cache new metadata without replacing synced values."""

        # Pre-seed existing file A (for update) and file B (for delete) in DB
        node_a = self.db.add_node(parent_id=self.root_node_id, sync_flags=SyncFlag.SYNCED)
        self.db.add_synced_item(
            node_id=node_a,
            fs_item=FSItem(node_id=node_a, fs_name="file_a.txt", fs_mtime=100.0, fs_size=10),
            cl_item=CloudItem(
                node_id=node_a,
                cl_id="cl_a",
                cl_name="file_a.txt",
                cl_mtime=100.0,
                cl_size=10,
                cl_checksum="old_hash_a",
            ),
        )
        self.db.save_cl_resource(
            CloudResource(cl_id="cl_a", cl_name="file_a.txt", cl_type="B", cl_mtime=100.0, cl_checksum="old_hash_a"),
            parent_ids=["root"],
        )

        node_b = self.db.add_node(parent_id=self.root_node_id, sync_flags=SyncFlag.SYNCED)
        self.db.add_synced_item(
            node_id=node_b,
            fs_item=FSItem(node_id=node_b, fs_name="file_b.txt", fs_mtime=100.0, fs_size=20),
            cl_item=CloudItem(
                node_id=node_b,
                cl_id="cl_b",
                cl_name="file_b.txt",
                cl_mtime=100.0,
                cl_size=20,
            ),
        )
        self.db.save_cl_resource(
            CloudResource(cl_id="cl_b", cl_name="file_b.txt", cl_type="B", cl_mtime=100.0),
            parent_ids=["root"],
        )

        # Raw changes arriving out-of-order: Add (file C), Remove (file B), Update (file A)
        raw_changes = [
            {
                "changeType": "file",
                "fileId": "cl_c",
                "file": {
                    "id": "cl_c",
                    "name": "file_c.txt",
                    "mimeType": "text/plain",
                    "modifiedTime": "2026-01-01T12:00:00Z",
                    "size": "50",
                    "md5Checksum": "hash_c",
                    "parents": ["root"],
                    "trashed": False,
                },
            },
            {
                "changeType": "file",
                "fileId": "cl_b",
                "removed": True,
            },
            {
                "changeType": "file",
                "fileId": "cl_a",
                "file": {
                    "id": "cl_a",
                    "name": "file_a.txt",
                    "mimeType": "text/plain",
                    "modifiedTime": "2026-01-01T12:01:00Z",
                    "size": "15",
                    "md5Checksum": "new_hash_a",
                    "parents": ["root"],
                    "trashed": False,
                },
            },
        ]

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]) -> Tuple[int, Dict[str, str], bytes]:
            if "startPageToken" in url:
                return 200, {"content-type": "application/json"}, json.dumps({"startPageToken": "tok_init"}).encode()
            if "/changes" in url:
                payload = {
                    "changes": raw_changes,
                    "newStartPageToken": "tok_next",
                }
                return 200, {"content-type": "application/json"}, json.dumps(payload).encode()
            return 404, {}, b"{}"

        transport = MockTransport(handler=handler)
        client = GDClient(access_token="test_token", transport=transport)

        dispatched_updates: List[Any] = []

        def on_updates(updates: List[Any]) -> None:
            dispatched_updates.extend(updates)

        poller = CloudChangePoller(client=client, db=self.db, callback=on_updates)
        poller.polling_add("root")
        had_changes = await poller.poll_changes()
        self.assertTrue(had_changes)

        # One update per change. Ordering for dispatch (NodeAdds last) is done by
        # HandleCloudUpdates; the poller reports removals, updates and adds.
        self.assertEqual(len(dispatched_updates), 3)
        by_type = {type(u): u for u in dispatched_updates}
        self.assertEqual(by_type[NodeUpdate].node_id, node_a)
        self.assertEqual(by_type[NodeRemove].node_id, node_b)
        self.assertEqual(by_type[NodeAdd].cl_id, "cl_c")

        # cl_items keeps the LAST-SYNCED state; the cache holds the new metadata.
        cl_a = self.db.get_cl_item(node_a)
        assert cl_a is not None
        self.assertEqual(cl_a.cl_checksum, "old_hash_a")
        res_a = self.db.get_cl_resource("cl_a")
        assert res_a is not None
        self.assertEqual(res_a.cl_checksum, "new_hash_a")
        self.assertEqual(self.db.get_change_token("root"), "tok_next")

    async def test_http_410_asks_for_a_resync_and_never_drops_the_token_itself(self) -> None:
        """A 410 (or 400) on a stored page token: the poller never discards the
        token itself (that would silently skip changes); it asks the account
        for a safe re-list of the top, which stores a
        fresh token. Re-lists are rate limited."""
        self.db.set_change_token("root", "stale_token_410")
        req_count = {"changes": 0, "start_page": 0}

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]) -> Tuple[int, Dict[str, str], bytes]:
            if "startPageToken" in url:
                req_count["start_page"] += 1
                return 200, {"content-type": "application/json"}, b'{"startPageToken": "fresh_token_after_410"}'
            if "/changes" in url:
                req_count["changes"] += 1
                return 410, {"content-type": "application/json"}, b'{"error": {"code": 410, "message": "Token expired"}}'
            return 404, {}, b"{}"

        client = GDClient(access_token="test_token", transport=MockTransport(handler=handler))
        resync_events: List[Any] = []
        poller = CloudChangePoller(client=client, db=self.db, resync_callback=resync_events.append)
        poller.polling_add("root")
        await poller.poll_changes()
        await poller.poll_changes()

        self.assertEqual(self.db.get_change_token("root"), "stale_token_410")
        self.assertEqual(req_count, {"changes": 2, "start_page": 0})
        self.assertEqual(resync_events, ["root"], "one re-list per interval")
        self.assertIn("410", poller.last_error or "")

    async def test_the_loop_logs_each_chosen_wait_and_a_cycle_with_changes_resets_it(self) -> None:
        """The wait after each cycle is logged (the e2e cadence test reads
        it): doubling while idle up to the cap, back to the minimum after a
        cycle with changes, and 0 when a poll was requested during the cycle."""
        import os

        real_sleep = asyncio.sleep
        never = asyncio.Event()
        script = [False, False, False, False, True, False, False, False, "poked", False]
        seen: List[str] = []
        done = asyncio.Event()
        poller = None

        async def fake_poll() -> bool:
            if len(seen) >= len(script):
                done.set()
                await never.wait()
            step = script[len(seen)]
            seen.append(str(step))
            if step == "poked":
                poller.trigger_poll_changes()
                return False
            return bool(step)

        slept: List[float] = []

        async def instant_wait(delay: float) -> None:
            slept.append(delay)
            await real_sleep(0)

        client = GDClient(access_token="t", transport=MockTransport(handler=lambda *a: (404, {}, b"{}")))
        with patch.dict(os.environ, {"YAGDS_POLL_MIN": "0.25", "YAGDS_POLL_MAX": "1.0"}):
            poller = CloudChangePoller(client=client, db=self.db)
        poller.poll_changes = fake_poll  # type: ignore[method-assign]
        with self.assertLogs("yagds.drive.poller", "DEBUG") as logs:
            with patch("yagds.drive.poller.asyncio.sleep", instant_wait):
                await poller.start()
                await asyncio.wait_for(done.wait(), 10)
                await poller.stop()
        lines = [r.getMessage() for r in logs.records if r.getMessage().startswith("Poll cycle")]
        self.assertEqual(lines, [
            "Poll cycle 1: changes=False, next wait 0.250 s",
            "Poll cycle 2: changes=False, next wait 0.500 s",
            "Poll cycle 3: changes=False, next wait 1.000 s",
            "Poll cycle 4: changes=False, next wait 1.000 s",
            "Poll cycle 5: changes=True, next wait 0.250 s",
            "Poll cycle 6: changes=False, next wait 0.500 s",
            "Poll cycle 7: changes=False, next wait 1.000 s",
            "Poll cycle 8: changes=False, next wait 1.000 s",
            "Poll cycle 9: changes=False, next wait 0.000 s",
            "Poll cycle 10: changes=False, next wait 0.250 s",
        ])
        # The loop sleeps exactly the wait it logged (no sleep for the 0 of a
        # requested poll). This holds the e2e test up: it reads the logged
        # waits and compares no clock times.
        self.assertEqual(slept, [0.25, 0.5, 1.0, 1.0, 0.25, 0.5, 1.0, 1.0, 0.25])


if __name__ == "__main__":
    unittest.main()
