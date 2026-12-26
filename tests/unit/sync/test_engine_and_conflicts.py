"""
Unit and integration tests for SyncEngine, HandleCloudUpdates, HandleFSEvents,
remote move coalescing, AwareChunkedReader, checksum mismatch waivers,
conflict resolution policies, and Google Docs lifecycle.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import shutil
import tempfile
import time
import unittest
from pathlib import Path
from typing import Dict, Optional, Tuple

from yagds.core.db import AccountSyncDB
from yagds.sync.engine import (
    AccountSyncContext,
    ConflictResolver,
    HandleCloudUpdates,
    strip_google_doc_extension,
)
from yagds.drive.client import (
    AwareChunkedReader,
    GDClient,
    LocalFileModifiedError,
    MockTransport,
)
from yagds.core.models import (
    CloudResource,
    NodeUpdate,
    Account,
    CloudItem,
    CloudItemType,
    ConflictCase,
    ConflictResolution,
    FSFlag,
    FSItem,
    FSItemType,
    LocalModify,
    SpecialRootID,
    SyncFlag,
)


async def _until(pred, backstop: float = 60.0, what: str = "the condition") -> None:
    """Poll pred() on the loop until it holds; fail after `backstop` seconds
    (long: a loaded machine is slow, and only a result that never comes fails)."""
    deadline = time.monotonic() + backstop
    while not pred():
        if time.monotonic() > deadline:
            raise AssertionError(f"{what} did not happen within {backstop:g}s")
        await asyncio.sleep(0.01)


async def _works_done(context, backstop: float = 60.0) -> None:
    """Until every work the context runs has ended (pending_works() is 0)."""
    await _until(lambda: context.pending_works() == 0, backstop, "the end of the works")


class TestAwareChunkedReaderAndChecksumWaiver(unittest.IsolatedAsyncioTestCase):
    """Test mid-read modification guards and MD5 retry/waiver logic."""

    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()

    def tearDown(self) -> None:
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_aware_chunked_reader_mid_read_modification_guard(self) -> None:
        """Verify AwareChunkedReader detects mid-upload modifications and raises LocalFileModifiedError."""
        test_file = Path(self.temp_dir) / "mod_test.txt"
        test_file.write_bytes(b"A" * 1024)

        reader = AwareChunkedReader(test_file, chunk_size=512)
        chunks_gen = reader.iter_chunks()

        # Read 1st chunk
        chunk1 = next(chunks_gen)
        self.assertEqual(len(chunk1), 512)

        # Modify file on disk while reading
        time.sleep(0.01)
        test_file.write_bytes(b"B" * 2048)

        # Reading 2nd chunk must raise LocalFileModifiedError
        with self.assertRaises(LocalFileModifiedError):
            next(chunks_gen)

    async def test_checksum_mismatch_rejects_each_download_and_cleans_up(self) -> None:
        dest_path = Path(self.temp_dir) / "downloaded_file.bin"
        file_payload = b"Hello Google Drive Data Content"
        wrong_checksum = "00000000000000000000000000000000"

        req_count = 0

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]) -> Tuple[int, Dict[str, str], bytes]:
            nonlocal req_count
            if "alt=media" not in url:
                # The metadata refresh after a mismatch.
                return 200, {"content-type": "application/json"}, json.dumps({
                    "id": "cl_waiver_1", "name": "downloaded_file.bin", "md5Checksum": wrong_checksum,
                    "size": str(len(file_payload)), "parents": ["root"]}).encode()
            req_count += 1
            # Return payload that does not match wrong_checksum
            return 200, {
                "content-type": "application/octet-stream",
                "content-length": str(len(file_payload)),
            }, file_payload

        transport = MockTransport(handler=handler)
        client = GDClient(access_token="fake_token", transport=transport)

        cl_item = CloudItem(
            node_id=10,
            cl_id="cl_waiver_1",
            cl_name="downloaded_file.bin",
            cl_type=CloudItemType.BLOB.value,
            cl_size=len(file_payload),
            cl_checksum=wrong_checksum,
            cl_mtime=1700000000.0,
        )

        from yagds.drive.client import ChecksumMismatchError

        with self.assertRaises(ChecksumMismatchError):
            await client.download_file(cl_item=cl_item, dest_path=dest_path)

        self.assertFalse(dest_path.exists())
        self.assertEqual([p.name for p in Path(self.temp_dir).glob("*.yagdsdl")], [])
        # One request per call; the retries (and their backoff) belong to the work.
        self.assertEqual(req_count, 1)
        with self.assertRaises(ChecksumMismatchError):
            await client.download_file(cl_item=cl_item, dest_path=dest_path)
        self.assertFalse(dest_path.exists())
        self.assertEqual(req_count, 2)


class TestRemoteMoveAndMissingFiles(unittest.IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.root_path = Path(self.temp_dir) / "sync_root"
        self.root_path.mkdir()

        self.db_path = Path(self.temp_dir) / "test_engine.db"
        self.db = AccountSyncDB("acc_engine_test", self.db_path)

        # Root node
        self.root_id = SpecialRootID.MAIN.value
        self.db.add_synced_item(
            node_id=self.root_id,
            fs_item=FSItem(
                node_id=self.root_id,
                fs_name=str(self.root_path),
                fs_type=FSItemType.DIR.value,
                fs_flags=FSFlag.TOP,
            ),
            cl_item=CloudItem(
                node_id=self.root_id,
                cl_id="root",
                cl_name="root",
                cl_type=CloudItemType.FOLDER.value,
            ),
        )

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    async def test_parent_update_moves_local_file_without_download(self) -> None:
        # Directory A and Directory B
        dir_a_path = self.root_path / "FolderA"
        dir_a_path.mkdir()
        node_dir_a = self.db.add_node(parent_id=self.root_id, sync_flags=SyncFlag.SYNCED)
        self.db.add_synced_item(
            node_id=node_dir_a,
            fs_item=FSItem(node_id=node_dir_a, fs_name="FolderA", fs_type=FSItemType.DIR.value),
            cl_item=CloudItem(node_id=node_dir_a, cl_id="cl_dir_a", cl_name="FolderA", cl_type=CloudItemType.FOLDER.value),
        )

        dir_b_path = self.root_path / "FolderB"
        dir_b_path.mkdir()
        node_dir_b = self.db.add_node(parent_id=self.root_id, sync_flags=SyncFlag.SYNCED)
        self.db.add_synced_item(
            node_id=node_dir_b,
            fs_item=FSItem(node_id=node_dir_b, fs_name="FolderB", fs_type=FSItemType.DIR.value),
            cl_item=CloudItem(node_id=node_dir_b, cl_id="cl_dir_b", cl_name="FolderB", cl_type=CloudItemType.FOLDER.value),
        )

        # File originally in FolderA
        file_path = dir_a_path / "report.pdf"
        file_payload = b"%PDF-1.4 simulated report binary"
        file_path.write_bytes(file_payload)

        node_file = self.db.add_node(parent_id=node_dir_a, sync_flags=SyncFlag.SYNCED)
        st = file_path.stat()
        self.db.add_synced_item(
            node_id=node_file,
            fs_item=FSItem(node_id=node_file, fs_name="report.pdf", fs_size=st.st_size, fs_mtime=st.st_mtime, fs_ino=str(st.st_ino)),
            cl_item=CloudItem(node_id=node_file, cl_id="cl_file_rep", cl_name="report.pdf", cl_type=CloudItemType.BLOB.value, cl_size=st.st_size, cl_mtime=st.st_mtime),
        )

        download_called = False

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]) -> Tuple[int, Dict[str, str], bytes]:
            nonlocal download_called
            if "alt=media" in url:
                download_called = True
            return 200, {"content-type": "application/json"}, b"{}"

        transport = MockTransport(handler=handler)
        client = GDClient(access_token="test_token", transport=transport)

        context = AccountSyncContext(
            account=Account(id="acc_engine_test", email="test@example.com"),
            client=client,
            db=self.db,
            root_path=self.root_path,
        )
        self.addCleanup(context.fswatcher.binding.close)
        handler_cloud = HandleCloudUpdates(context)

        # A cloud move arrives as one change whose parent list changed: the
        # poller reports it as a NodeUpdate with the new parent; cl_items keeps
        # the last-synced state until the move is applied locally.
        self.db.save_cl_resource(
            CloudResource(cl_id="cl_file_rep", cl_name="report.pdf", cl_type="B", cl_mtime=st.st_mtime,
                          cl_size=st.st_size),
            parent_ids=["cl_dir_b"],
        )
        await handler_cloud.handle_batch([NodeUpdate(node_id=node_file, parent_id=node_dir_b)])
        await _until(lambda: (dir_b_path / "report.pdf").exists(), what="the local move of report.pdf")
        await _works_done(context)

        # Zero download requests should be made!
        self.assertFalse(download_called)
        self.assertFalse((dir_a_path / "report.pdf").exists())
        self.assertTrue((dir_b_path / "report.pdf").exists())
        self.assertEqual((dir_b_path / "report.pdf").read_bytes(), file_payload)
        updated_node = self.db.get_node(node_file)
        assert updated_node is not None
        self.assertEqual(updated_node.parent_id, node_dir_b)

    def test_deleted_locally_vs_not_downloaded_yet(self) -> None:
        """
        Verify Invariant 7:
        - Cloud items known but not yet downloaded have cl_items but NO fs_items row.
        - Items that were downloaded have fs_items; if missing from disk, they are locally deleted.
        """
        # Case 1: Cloud-only item (not downloaded yet)
        node_new_cloud = self.db.add_node(parent_id=self.root_id, sync_flags=SyncFlag.DOWNLOAD)
        self.db.add_synced_item(
            node_id=node_new_cloud,
            cl_item=CloudItem(
                node_id=node_new_cloud,
                cl_id="cl_new_1",
                cl_name="remote_presentation.pptx",
                cl_type=CloudItemType.BLOB.value,
            ),
        )

        # Case 2: Locally deleted item
        node_deleted = self.db.add_node(parent_id=self.root_id, sync_flags=SyncFlag.SYNCED)
        self.db.add_synced_item(
            node_id=node_deleted,
            fs_item=FSItem(
                node_id=node_deleted,
                fs_name="deleted_on_disk.txt",
                fs_size=100,
                fs_mtime=1700000000.0,
            ),
            cl_item=CloudItem(
                node_id=node_deleted,
                cl_id="cl_del_1",
                cl_name="deleted_on_disk.txt",
                cl_type=CloudItemType.BLOB.value,
            ),
        )
        from yagds.sync.scan_plan import decide

        context = AccountSyncContext(
            account=Account(id="acc_engine_test", email="test@example.com"),
            client=GDClient(access_token="test", transport=MockTransport(handler=lambda *args: self.fail("unexpected request"))),
            db=self.db, root_path=self.root_path,
        )
        self.addCleanup(context.fswatcher.binding.close)
        self.assertEqual(list(self.root_path.iterdir()), [])
        rows = context._snapshot_rows(self.root_id, "", [], self.root_id, self.root_path)
        plan = decide("", self.root_id, rows, [])
        self.assertEqual([(op.kind, op.node_id) for op in plan.ops], [("gone", node_deleted)])


class TestConflictResolutionPolicies(unittest.IsolatedAsyncioTestCase):
    """Test all 4 conflict scenarios and resolution policies."""

    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.root_path = Path(self.temp_dir) / "sync_root"
        self.root_path.mkdir()

        self.db_path = Path(self.temp_dir) / "test_conflicts.db"
        self.db = AccountSyncDB("acc_conf_test", self.db_path)
        self.root_id = SpecialRootID.MAIN.value
        self.db.add_synced_item(
            node_id=self.root_id,
            fs_item=FSItem(node_id=self.root_id, fs_name=str(self.root_path), fs_type=FSItemType.DIR.value, fs_flags=FSFlag.TOP),
        )

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_conflict_resolver_policies(self) -> None:
        resolver = ConflictResolver({
            ConflictCase.LOCAL_EDIT_CLOUD_EDIT.value: ConflictResolution.KEEP_LOCAL.value,
            ConflictCase.LOCAL_DELETE_CLOUD_EDIT.value: ConflictResolution.KEEP_CLOUD.value,
            ConflictCase.LOCAL_EDIT_CLOUD_DELETE.value: ConflictResolution.KEEP_LOCAL.value,
        })
        self.assertEqual(resolver.get_policy(ConflictCase.LOCAL_EDIT_CLOUD_EDIT), ConflictResolution.KEEP_LOCAL)
        self.assertEqual(resolver.get_policy(ConflictCase.LOCAL_DELETE_CLOUD_EDIT), ConflictResolution.KEEP_CLOUD)
        self.assertEqual(resolver.get_policy(ConflictCase.LOCAL_EDIT_CLOUD_DELETE), ConflictResolution.KEEP_LOCAL)

    def test_content_unchanged_optimization(self) -> None:
        test_file = self.root_path / "same_content.txt"
        content = b"Exact identical binary hash content"
        test_file.write_bytes(content)
        expected_md5 = hashlib.md5(content).hexdigest()

        # Identical content -> returns True
        is_same = ConflictResolver.is_content_unchanged(
            local_path=test_file,
            local_size=len(content),
            cloud_size=len(content),
            cloud_checksum=expected_md5,
        )
        self.assertTrue(is_same)

        # Different size or checksum -> returns False
        is_diff = ConflictResolver.is_content_unchanged(
            local_path=test_file,
            local_size=len(content),
            cloud_size=len(content) + 5,
            cloud_checksum=expected_md5,
        )
        self.assertFalse(is_diff)

    async def test_conflict_always_ask_stores_record(self) -> None:
        """Verify ALWAYS_ASK records conflict in DB without destructive overwrite."""
        file_path = self.root_path / "conflicted_doc.txt"
        file_path.write_text("local edited text")

        node_id = self.db.add_node(parent_id=self.root_id, sync_flags=SyncFlag.SYNCED)
        self.db.add_synced_item(
            node_id=node_id,
            fs_item=FSItem(node_id=node_id, fs_name="conflicted_doc.txt", fs_mtime=100.0, fs_size=50),
            cl_item=CloudItem(
                node_id=node_id,
                cl_id="cl_conf_item",
                cl_name="conflicted_doc.txt",
                cl_checksum="old_hash",
                cl_mtime=100.0,
                cl_size=50,
            ),
        )

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]) -> Tuple[int, Dict[str, str], bytes]:
            if "/files/cl_conf_item" in url:
                # Cloud has a different md5Checksum
                return 200, {"content-type": "application/json"}, json.dumps({
                    "id": "cl_conf_item",
                    "name": "conflicted_doc.txt",
                    "md5Checksum": "cloud_new_hash",
                    "modifiedTime": "2026-02-01T10:00:00Z",
                }).encode()
            return 200, {}, b"{}"

        transport = MockTransport(handler=handler)
        client = GDClient(access_token="token", transport=transport)
        context = AccountSyncContext(
            account=Account(id="acc_conf_test", email="test@example.com"),
            client=client,
            db=self.db,
            root_path=self.root_path,
        )
        self.addCleanup(context.fswatcher.binding.close)
        # Default policy is ALWAYS_ASK
        worker = context.get_changer_work(node_id)
        # Local modify triggers ModifyCloudReg
        worker.new_op(LocalModify())
        await _until(lambda: self.db.get_conflict(node_id) is not None, what="the conflict record")
        await _works_done(context)

        # Conflict record should be stored in database
        conf = self.db.get_conflict(node_id)
        self.assertIsNotNone(conf)
        assert conf is not None
        self.assertEqual(conf.case, ConflictCase.LOCAL_EDIT_CLOUD_EDIT)
        self.assertEqual(conf.resolution, ConflictResolution.ALWAYS_ASK)


class TestGoogleDocsLinks(unittest.IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.root_path = Path(self.temp_dir) / "sync_root"
        self.root_path.mkdir()

        self.db_path = Path(self.temp_dir) / "test_gdocs.db"
        self.db = AccountSyncDB("acc_gdocs_test", self.db_path)
        self.root_id = SpecialRootID.MAIN.value
        self.db.add_synced_item(
            node_id=self.root_id,
            fs_item=FSItem(node_id=self.root_id, fs_name=str(self.root_path), fs_type=FSItemType.DIR.value, fs_flags=FSFlag.TOP),
        )

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_strip_google_doc_extension(self) -> None:
        self.assertEqual(strip_google_doc_extension("Quarterly Report.gddoc"), "Quarterly Report")
        self.assertEqual(strip_google_doc_extension("Budget.gsheet"), "Budget")
        self.assertEqual(strip_google_doc_extension("Slides.gdslides"), "Slides")
        self.assertEqual(strip_google_doc_extension("RegularFile.txt"), "RegularFile.txt")

    async def test_local_gddoc_edit_dropped_from_upload(self) -> None:
        """Verify that edits to local .gddoc link files are not uploaded as binary files to Google Drive."""
        gdoc_file = self.root_path / "My Notes.gddoc"
        gdoc_file.write_text(json.dumps({"url": "https://docs.google.com/document/d/12345", "file_id": "12345"}))

        node_id = self.db.add_node(parent_id=self.root_id, sync_flags=SyncFlag.SYNCED)
        st = gdoc_file.stat()
        self.db.add_synced_item(
            node_id=node_id,
            fs_item=FSItem(node_id=node_id, fs_name="My Notes.gddoc", fs_mtime=st.st_mtime, fs_size=st.st_size),
            cl_item=CloudItem(
                node_id=node_id,
                cl_id="cl_gdoc_1",
                cl_name="My Notes",
                cl_type=CloudItemType.GOOGLE.value,
                cl_mime_type="application/vnd.google-apps.document",
                cl_mtime=1769940000.0,  # 2026-02-01T10:00:00Z: unchanged in the cloud since
            ),
        )

        upload_attempted = False
        requests = []

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]) -> Tuple[int, Dict[str, str], bytes]:
            nonlocal upload_attempted
            requests.append((method, url.split("?")[0]))
            if method in ("POST", "PUT", "PATCH") and "upload" in url:
                upload_attempted = True
            if method == "GET" and "/files/cl_gdoc_1" in url:
                # The Google Doc as Drive has it, unchanged since the last sync (an empty reply made
                # the work fail before any upload could be tried, so the test passed whatever the
                # link-file rule did).
                return 200, {"content-type": "application/json"}, json.dumps({
                    "id": "cl_gdoc_1", "name": "My Notes", "mimeType": "application/vnd.google-apps.document",
                    "modifiedTime": "2026-02-01T10:00:00Z", "parents": ["root"],
                }).encode()
            return 200, {"content-type": "application/json"}, b"{}"

        transport = MockTransport(handler=handler)
        client = GDClient(access_token="token", transport=transport)
        context = AccountSyncContext(
            account=Account(id="acc_gdocs_test", email="test@example.com"),
            client=client,
            db=self.db,
            root_path=self.root_path,
        )
        self.addCleanup(context.fswatcher.binding.close)

        # Simulate user editing local .gddoc link file
        time.sleep(0.01)
        gdoc_file.write_text(json.dumps({"url": "https://docs.google.com/document/d/12345", "file_id": "12345", "edited": True}))

        worker = context.get_changer_work(node_id)
        worker.new_op(LocalModify())
        self.assertGreater(context.pending_works(), 0)  # the work is under way: its end is what is waited for
        await _works_done(context)

        # Upload must NOT be attempted for link file edits
        self.assertFalse(upload_attempted)
        # Nor anything else: the edit of a link file is dropped before the work asks Drive about the
        # file. (Here no upload could go out in any case: the work has no watched base folder, so its
        # write guard refuses every write; without the link-file rule it asks for the file first.)
        self.assertEqual(requests, [])


if __name__ == "__main__":
    unittest.main()
