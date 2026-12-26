"""Focused tests for stale Google Docs link notices."""

from __future__ import annotations

import json
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Dict, Optional, Tuple

from yagds.core.db import AccountSyncDB
from yagds.core.models import (
    Account,
    CloudItem,
    CloudItemType,
    FSFlag,
    FSItem,
    FSItemType,
    SpecialRootID,
    SyncFlag,
)
from yagds.drive.client import GDClient, MockTransport
from yagds.sync.engine import AccountSyncContext
from yagds.sync.gdlink_add import add_link_file
from yagds.sync.local_to_cloud import ModifyCloudReg


class TestInvalidGDLinkNotices(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.root_path = Path(self.temp_dir) / "sync_root"
        self.root_path.mkdir()
        self.db = AccountSyncDB("acc_invalid_gdlink_test", Path(self.temp_dir) / "test.db")
        self.root_id = SpecialRootID.MAIN.value
        self.db.add_synced_item(
            node_id=self.root_id,
            fs_item=FSItem(node_id=self.root_id, fs_name=str(self.root_path),
                           fs_type=FSItemType.DIR.value, fs_flags=FSFlag.TOP),
        )
        self.requests = []

        def handler(method: str, url: str, headers: Dict[str, str],
                    body: Optional[bytes]) -> Tuple[int, Dict[str, str], bytes]:
            self.requests.append((method, url))
            if "/files/external-doc" in url:
                return 200, {"content-type": "application/json"}, json.dumps({
                    "id": "external-doc",
                    "name": "External",
                    "mimeType": "application/vnd.google-apps.document",
                    "parents": ["another-folder"],
                }).encode()
            return 200, {"content-type": "application/json"}, b"{}"

        client = GDClient(access_token="test-token", transport=MockTransport(handler=handler))
        self.context = AccountSyncContext(
            account=Account(id="acc_invalid_gdlink_test", email="test@example.com"),
            client=client,
            db=self.db,
            root_path=self.root_path,
        )
        self.addCleanup(self.context.fswatcher.binding.close)

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _tracked_google_doc(self, content: bytes) -> tuple[Path, int]:
        path = self.root_path / "Notes.gddoc"
        path.write_bytes(content)
        node_id = self.db.add_node(parent_id=self.root_id, sync_flags=SyncFlag.SYNCED)
        st = path.stat()
        self.db.add_synced_item(
            node_id=node_id,
            fs_item=FSItem(node_id=node_id, fs_name=path.name, fs_type=FSItemType.REG.value,
                           fs_size=st.st_size, fs_mtime=st.st_mtime, fs_ino=str(st.st_ino)),
            cl_item=CloudItem(
                node_id=node_id,
                cl_id="tracked-doc",
                cl_name="Notes",
                cl_type=CloudItemType.GOOGLE.value,
                cl_mime_type="application/vnd.google-apps.document",
                cl_mtime=1769940000.0,
            ),
        )
        return path, node_id

    async def test_valid_tracked_link_clears_only_its_invalid_link_notices(self) -> None:
        path, node_id = self._tracked_google_doc(b"")
        work = ModifyCloudReg(name=path.name, node_id=node_id, context=self.context)

        await work._execute_once()
        self.assertEqual([n.error_type for n in self.db.list_notices()], ["INVALID_GD_LINK"])

        old_path = self.root_path / "Old Notes.gddoc"
        unrelated_path = self.root_path / "Other.gddoc"
        self.context.add_notice_once("INVALID_GD_LINK", "stale after rename", old_path, node_id)
        self.context.add_notice_once("INVALID_GD_LINK", "still invalid", unrelated_path)
        self.context.add_notice_once("OTHER_NOTICE", "unrelated error", path, node_id)

        path.write_text(json.dumps({"url": "https://drive.google.com/open?id=tracked-doc",
                                    "file_id": "tracked-doc"}), encoding="utf-8")
        await work._execute_once()

        notices = self.db.list_notices()
        self.assertEqual([(n.error_type, n.path) for n in notices], [
            ("INVALID_GD_LINK", str(unrelated_path)),
            ("OTHER_NOTICE", str(path)),
        ])
        self.assertEqual(self.db.get_fs_item(node_id).fs_size, path.stat().st_size)
        self.assertEqual(self.requests, [])

    async def test_link_that_remains_invalid_keeps_one_notice(self) -> None:
        path, node_id = self._tracked_google_doc(b"")
        work = ModifyCloudReg(name=path.name, node_id=node_id, context=self.context)

        await work._execute_once()
        await work._execute_once()

        notices = self.db.list_notices()
        self.assertEqual(len(notices), 1)
        self.assertEqual(notices[0].error_type, "INVALID_GD_LINK")
        self.assertEqual(notices[0].path, str(path))
        self.assertEqual(self.requests, [])

    async def test_valid_untracked_link_clears_its_old_invalid_notice(self) -> None:
        path = self.root_path / "External.gdoc"
        path.write_text(json.dumps({"file_id": "external-doc"}), encoding="utf-8")
        self.context.add_notice_once("INVALID_GD_LINK", "was empty during a save", path)

        await add_link_file(self.context, self.root_id, "mapped-folder", path.name, path)

        self.assertEqual(self.db.list_notices(), [])
        self.assertEqual(len(self.requests), 1)
        self.assertEqual(self.requests[0][0], "GET")


if __name__ == "__main__":
    unittest.main()
