"""A file can return during move pairing or while its deletion is pending."""

import json
import os
import unittest
from unittest.mock import AsyncMock, Mock

from yagds.core.models import SyncFlag
from yagds.drive.client import PermissionDeniedError
from yagds.drive.poller import resource_from_file
from yagds.sync.base import RetryLater
from yagds.sync.local_to_cloud import RemoveCloudItem

from . import test_soak_regressions as soak
from .test_engine_and_conflicts import _until, _works_done


class TestPendingMoves(unittest.IsolatedAsyncioTestCase):
    setUp = soak.TestSoakRegressions.setUp
    tearDown = soak.TestSoakRegressions.tearDown
    _add_synced_file = soak.TestSoakRegressions._add_synced_file

    async def _return_file(self, destination, data, mode=SyncFlag.SYNCED, after_pairing=False):
        nid, path = self._add_synced_file(local_bytes=b"cloud")
        self.db.commit_choice(nid, mode)
        self.db.commit_choice(self.docs_id, mode | SyncFlag.EXT)
        os.utime(path, (10, 10))
        folder = dict(id="cl_docs", name="Documents", mimeType="application/vnd.google-apps.folder")
        self.db.save_cl_resource(resource_from_file(folder), parent_ids=["cl_livetest"])
        self.get_file_response = dict(id="cl_note.txt", name=destination, version="2", size="5",
                                      md5Checksum=soak._md5(b"cloud"), parents=["cl_docs"])
        self.client.update_metadata = AsyncMock(return_value=self.get_file_response)
        self.client.upload_file = AsyncMock(return_value=dict(
            self.get_file_response, version="3", md5Checksum=soak._md5(data)))
        self.client.trash_file = AsyncMock()
        watcher = self.ctx.fswatcher
        watcher.start()
        self.addCleanup(watcher.stop)
        self.assertTrue(watcher.add_synced_root(self.docs_dir, self.docs_id))
        outside = path.rename(self.tmp / "outside")
        watcher.process_pending_events()
        self.assertTrue(watcher.has_pending_move_from(path))
        if after_pairing:
            await _until(lambda: nid in watcher.deletion_tracker._by_node_id, 3, "the deletion grace window")
            self.assertFalse(watcher.has_pending_move_from(path))
        outside.write_bytes(data)
        os.utime(outside, (10, 10))
        returned = outside.rename(self.docs_dir / destination)
        watcher.process_pending_events()
        self.assertFalse(watcher.has_pending_move_from(path))
        self.assertNotIn(nid, watcher.deletion_tracker._by_node_id)
        await _works_done(self.ctx, 3)
        self.assertEqual(returned.read_bytes(), data)
        self.assertNotIn(nid, self.ctx.deletion_tracker.content_unverified)
        self.client.trash_file.assert_not_awaited()
        self.assertFalse(any(method == "DELETE" for method, _ in self.requests))
        if mode == SyncFlag.DOWNLOAD:
            self.client.upload_file.assert_not_awaited()
            self.client.update_metadata.assert_not_awaited()
            self.assertFalse(self.requests)
            notices = [n.error_type for n in self.db.list_notices()]
            changed = data != b"cloud" or destination != path.name
            self.assertEqual(notices, ["DOWNLOAD_ONLY_LOCAL_CHANGE"] if changed else [])
            return
        self.assertEqual(self.db.get_fs_item(nid).fs_name, destination)
        self.assertEqual(self.db.get_cl_item(nid).cl_checksum, soak._md5(data))
        self.assertEqual(self.client.upload_file.await_count, int(data != b"cloud"))
        self.assertEqual(self.client.update_metadata.await_count, int(destination != path.name))

    async def test_return_to_same_path(self):
        await self._return_file("note.txt", b"edits")

    async def test_return_under_another_name(self):
        await self._return_file("other.txt", b"edits")

    async def test_unchanged_return(self):
        await self._return_file("note.txt", b"cloud")

    async def test_return_to_same_path_after_pairing(self):
        await self._return_file("note.txt", b"edits", after_pairing=True)

    async def test_return_under_another_name_after_pairing(self):
        await self._return_file("other.txt", b"edits", after_pairing=True)

    async def test_download_only_return(self):
        await self._return_file("note.txt", b"edits", SyncFlag.DOWNLOAD)

    async def test_download_only_return_after_pairing(self):
        await self._return_file("note.txt", b"edits", SyncFlag.DOWNLOAD, after_pairing=True)

    async def test_download_only_unchanged_return(self):
        await self._return_file("note.txt", b"cloud", SyncFlag.DOWNLOAD)

    async def test_download_only_unchanged_return_after_pairing(self):
        await self._return_file("note.txt", b"cloud", SyncFlag.DOWNLOAD, after_pairing=True)

    async def test_download_only_rename(self):
        await self._return_file("other.txt", b"edits", SyncFlag.DOWNLOAD)

    async def test_upload_only_return(self):
        await self._return_file("other.txt", b"edits", SyncFlag.UPLOAD)

    async def test_upload_only_return_after_pairing(self):
        await self._return_file("other.txt", b"edits", SyncFlag.UPLOAD, after_pairing=True)


class TestPendingTrash(unittest.IsolatedAsyncioTestCase):
    setUp = soak.TestSoakRegressions.setUp
    tearDown = soak.TestSoakRegressions.tearDown
    _add_synced_file = soak.TestSoakRegressions._add_synced_file

    def _folder(self, mixed):
        self.ctx.fswatcher._base_paths[self.docs_dir] = self.docs_id
        self.ctx.post_cloud_add = Mock()
        self.client._transport.handler = lambda *args: (200, {}, b'{"id":"cl_old","trashed":true}')
        self.work = RemoveCloudItem(name="RemoveCloudItem", node_id=self.sub_id, context=self.ctx)
        self.folder = self.db.get_cl_item(self.sub_id)
        self.ids = {}
        for name in (["old", "protected", "edited"] if mixed else ["old", "protected"]):
            nid, path = self._add_synced_file(name, local_bytes=b"cloud")
            self.ids[name] = nid
            self.db.update_synced_item(node_id=nid, node={"parent_id": self.sub_id})
            path.rename(self.sub_dir / name)
        self.db.commit_choice(self.ids["protected"], SyncFlag.DOWNLOAD)
        self.sub_dir.rename(self.tmp / "removed")

    async def _delete(self):
        protected = self.ctx.c2l_below(self.sub_id)
        args = self.sub_id, self.folder
        if "edited" in self.ids:
            await self.work._keep_cloud_edits(*args, {self.ids["edited"]}, self.sub_dir, protected)
        else:
            await self.work._keep_download_only(*args, protected, self.sub_dir)

    async def _check_trash(self, mixed):
        self._folder(mixed)
        await self._delete()
        request, = self.client._transport.history
        self.assertEqual(request["method"], "PATCH")
        self.assertIn("/files/cl_old?", request["url"])
        self.assertEqual(json.loads(request["body"]), {"trashed": True})
        self.assertIsNone(self.db.get_node(self.ids["old"]))
        self.assertEqual(self.db.effective_flags(self.ids["protected"]), SyncFlag.UNSYNCED)
        self.assertIsNotNone(self.db.get_cl_item(self.ids["protected"]))
        if mixed:
            self.assertIsNotNone(self.db.get_cl_item(self.ids["edited"]))
            self.assertIsNone(self.db.get_fs_item(self.ids["edited"]))
            self.ctx.post_cloud_add.assert_called_once_with(self.sub_id)
        else:
            self.assertEqual(self.db.effective_flags(self.sub_id), SyncFlag.UNSYNCED)
            self.ctx.post_cloud_add.assert_not_called()

    async def test_download_only_child(self):
        await self._check_trash(False)

    async def test_download_only_and_edited_children(self):
        await self._check_trash(True)

    async def test_move_before_trash_request(self):
        self._folder(True)
        trash = self.client.trash_file

        async def move_then_trash(**kwargs):
            self.db.update_synced_item(node_id=self.ids["old"], node={"parent_id": self.docs_id})
            return await trash(**kwargs)

        self.client.trash_file = move_then_trash
        with self.assertRaises(RetryLater):
            await self._delete()
        self.assertEqual(self.client._transport.history, [])
        self.assertIsNotNone(self.db.get_fs_item(self.ids["old"]))
        self.ctx.post_cloud_add.assert_not_called()

    async def test_failed_trash_preserves_records(self):
        self._folder(False)
        self.client._transport.handler = lambda *args: (403, {}, b'{"error":{"message":"denied"}}')
        with self.assertRaises(PermissionDeniedError):
            await self._delete()
        self.assertEqual([req["method"] for req in self.client._transport.history], ["PATCH"])
        for nid in self.ids.values():
            self.assertIsNotNone(self.db.get_fs_item(nid))
            self.assertIsNotNone(self.db.get_cl_item(nid))
