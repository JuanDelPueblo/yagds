"""Unit tests: removals in one change feed.

The fake Drive server shows each file once per listing, at its latest state,
so a removal and a later change of the same file on one page cannot be
produced end to end; real Drive's behaviour there is unconfirmed
(docs/developer/fake-drive-assumptions.md, "One entry per file per listing"). These
tests feed such pages to the poller directly."""

from __future__ import annotations

import json
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from yagds.core.db import AccountSyncDB
from yagds.drive.client import GDClient, MockTransport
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
from yagds.drive.poller import CloudChangePoller


def _file(fid: str, name: str, parent: str, trashed: bool = False, md5: str = "h") -> Dict[str, Any]:
    return {"id": fid, "name": name, "mimeType": "text/plain", "modifiedTime": "2026-01-01T12:00:00Z",
            "size": "5", "md5Checksum": md5, "parents": [parent], "trashed": trashed}


class TestRemovalsInOneFeed(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.db = AccountSyncDB("acc", Path(self.temp_dir) / "db.sqlite")
        root = SpecialRootID.MAIN.value
        self.db.add_synced_item(
            node_id=root,
            fs_item=FSItem(node_id=root, fs_name="/tmp/gd", fs_type=FSItemType.DIR.value),
            cl_item=CloudItem(node_id=root, cl_id="root", cl_name="root", cl_type=CloudItemType.FOLDER.value),
        )
        self.folder = self._synced("cl_f", "F", root, CloudItemType.FOLDER.value)
        self.x = self._synced("cl_x", "x.txt", root, CloudItemType.BLOB.value)

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _synced(self, cl_id: str, name: str, parent: int, cl_type: str) -> int:
        nid = self.db.add_node(parent_id=parent, sync_flags=SyncFlag.SYNCED)
        is_dir = cl_type == CloudItemType.FOLDER.value
        self.db.add_synced_item(
            node_id=nid,
            fs_item=FSItem(node_id=nid, fs_name=name, fs_type=(FSItemType.DIR if is_dir else FSItemType.REG).value,
                           fs_mtime=100.0, fs_size=0 if is_dir else 5),
            cl_item=CloudItem(node_id=nid, cl_id=cl_id, cl_name=name, cl_type=cl_type, cl_mtime=100.0,
                              cl_size=None if is_dir else 5, cl_checksum=None if is_dir else "h"),
        )
        self.db.save_cl_resource(CloudResource(cl_id=cl_id, cl_name=name, cl_type=cl_type, cl_mtime=100.0,
                                               cl_checksum=None if is_dir else "h"), parent_ids=["root"])
        return nid

    async def _poll(self, pages: List[List[Dict[str, Any]]]) -> List[List[Any]]:
        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]) -> Tuple[int, Dict[str, str], bytes]:
            if "startPageToken" in url:
                return 200, {"content-type": "application/json"}, json.dumps({"startPageToken": "0"}).encode()
            if "/changes" in url:
                i = int(url.split("pageToken=")[1].split("&")[0])
                payload: Dict[str, Any] = {"changes": pages[i]}
                if i + 1 < len(pages):
                    payload["nextPageToken"] = str(i + 1)
                else:
                    payload["newStartPageToken"] = str(len(pages))
                return 200, {"content-type": "application/json"}, json.dumps(payload).encode()
            return 404, {}, b"{}"

        batches: List[List[Any]] = []
        poller = CloudChangePoller(client=GDClient(access_token="t", transport=MockTransport(handler=handler)),
                                   db=self.db, callback=lambda u: batches.append(list(u)))
        poller.polling_add("root")
        self.db.set_change_token("root", "0")
        await poller.poll_changes()
        return batches

    async def test_trashed_then_alive_elsewhere_on_one_page_is_a_move(self) -> None:
        batches = await self._poll([[
            {"changeType": "file", "fileId": "cl_x", "file": _file("cl_x", "x.txt", "root", trashed=True)},
            {"changeType": "file", "fileId": "cl_x", "file": _file("cl_x", "x.txt", "cl_f")},
        ]])
        flat = [u for b in batches for u in b]
        self.assertFalse([u for u in flat if isinstance(u, NodeRemove)], flat)
        ups = [u for u in flat if isinstance(u, NodeUpdate)]
        self.assertEqual([(u.node_id, u.parent_id) for u in ups], [(self.x, self.folder)])
        self.assertIsNotNone(self.db.get_cl_resource("cl_x"))

    async def test_alive_then_removed_on_one_page_is_a_removal(self) -> None:
        batches = await self._poll([[
            {"changeType": "file", "fileId": "cl_x", "file": _file("cl_x", "x.txt", "cl_f")},
            {"changeType": "file", "fileId": "cl_x", "removed": True},
        ]])
        flat = [u for b in batches for u in b]
        self.assertEqual([type(u) for u in flat], [NodeRemove])
        self.assertIsNone(self.db.get_cl_resource("cl_x"))

    async def test_trashed_on_one_page_alive_on_a_later_page_is_a_move(self) -> None:
        batches = await self._poll([
            [{"changeType": "file", "fileId": "cl_x", "file": _file("cl_x", "x.txt", "root", trashed=True)}],
            [{"changeType": "file", "fileId": "cl_other", "file": _file("cl_other", "o.txt", "cl_f")}],
            [{"changeType": "file", "fileId": "cl_x", "file": _file("cl_x", "x.txt", "cl_f")}],
        ])
        flat = [u for b in batches for u in b]
        self.assertFalse([u for u in flat if isinstance(u, NodeRemove)], flat)
        self.assertIn((self.x, self.folder), [(u.node_id, u.parent_id) for u in flat if isinstance(u, NodeUpdate)])

    async def test_removal_still_holds_at_the_end_of_the_feed(self) -> None:
        batches = await self._poll([
            [{"changeType": "file", "fileId": "cl_x", "removed": True}],
            [{"changeType": "file", "fileId": "cl_other", "file": _file("cl_other", "o.txt", "cl_f")}],
        ])
        self.assertEqual([u.node_id for b in batches for u in b if isinstance(u, NodeRemove)], [self.x])

    async def test_removal_goes_first_when_a_later_page_adds_to_its_folder(self) -> None:
        """Removes before adds across pages too: a new item with the removed
        item's name must find the name free."""
        batches = await self._poll([
            [{"changeType": "file", "fileId": "cl_x", "removed": True}],
            [{"changeType": "file", "fileId": "cl_y", "file": _file("cl_y", "x.txt", "root", md5="other")}],
        ])
        flat = [u for b in batches for u in b]
        kinds = [(type(u), getattr(u, "node_id", None)) for u in flat]
        rm = kinds.index((NodeRemove, self.x))
        add = next(i for i, u in enumerate(flat) if isinstance(u, NodeAdd) and u.cl_id == "cl_y")
        self.assertLess(rm, add, kinds)
        self.assertEqual(sum(1 for u in flat if isinstance(u, NodeRemove)), 1)


class TestBatchCoalescing(unittest.IsolatedAsyncioTestCase):
    """HandleCloudUpdates drops a removal only when an update of the same
    node comes after it in the batch."""

    async def _dispatched(self, batch: List[Any]) -> List[Any]:
        from contextlib import nullcontext
        from types import SimpleNamespace

        from yagds.sync.cloud_updates import HandleCloudUpdates

        db = SimpleNamespace(get_cl_item=lambda nid: SimpleNamespace(cl_id=f"c{nid}"),
                             get_cl_resource=lambda cl_id: object(), batch=nullcontext)
        ctx = SimpleNamespace(is_paused=False, suspended=False, guarded=False, started=False, db=db)
        h = HandleCloudUpdates(ctx)  # type: ignore[arg-type]
        seen: List[Any] = []
        h._dispatch = seen.append  # type: ignore[method-assign]
        await h.handle_batch(batch)
        return seen

    async def test_remove_then_update_is_the_update(self) -> None:
        seen = await self._dispatched([NodeRemove(node_id=5), NodeUpdate(node_id=5, parent_id=2)])
        self.assertEqual([type(u) for u in seen], [NodeUpdate])

    async def test_update_then_remove_keeps_the_remove(self) -> None:
        seen = await self._dispatched([NodeUpdate(node_id=5, parent_id=2), NodeRemove(node_id=5)])
        self.assertEqual([type(u) for u in seen], [NodeUpdate, NodeRemove])


if __name__ == "__main__":
    unittest.main()
