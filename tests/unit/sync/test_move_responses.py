"""Deliver a newer Drive change before returning the local rename response."""

import unittest
from unittest.mock import AsyncMock

from yagds.core.models import NodeUpdate
from yagds.drive.poller import resource_from_file
from yagds.sync.engine import HandleCloudUpdates
from yagds.sync.local_to_cloud import LMOVE_PREFIX, ModifyCloudReg, MoveCloudItem

from .test_engine_and_conflicts import _works_done
from . import test_soak_regressions as soak


class TestMoveResponses(unittest.IsolatedAsyncioTestCase):
    setUp = soak.TestSoakRegressions.setUp
    tearDown = soak.TestSoakRegressions.tearDown
    _add_synced_file = soak.TestSoakRegressions._add_synced_file

    async def delayed_response(self, name, data, *, deliver_first=True):
        nid, old = self._add_synced_file(local_bytes=b"cloud")
        path = old.rename(old.with_name("local.txt"))
        self.db.update_synced_item(node_id=nid, fs={"fs_name": path.name})
        self.db.set_sync_pref(f"{LMOVE_PREFIX}{nid}", {"parent": self.docs_id, "name": old.name})
        folder = {"id": "cl_docs", "name": "Documents", "mimeType": "application/vnd.google-apps.folder"}
        self.db.save_cl_resource(resource_from_file(folder), parent_ids=["cl_livetest"])
        reply = dict(id="cl_note.txt", name=path.name, version="5", parents=["cl_docs"],
                     md5Checksum=soak._md5(b"cloud"), size="5", modifiedTime="2026-01-01T00:00:00Z")
        latest = dict(reply, version="6", name=name, md5Checksum=soak._md5(data), size=str(len(data)))
        self.get_file_response = latest

        async def update_metadata(**kwargs):
            self.assertEqual(kwargs["name"], path.name)
            self.db.save_cl_resource(resource_from_file(latest), parent_ids=latest["parents"])
            if not deliver_first:
                return reply
            HandleCloudUpdates(self.ctx).handle_now([NodeUpdate(nid, self.docs_id)])
            await _works_done(self.ctx, 3)
            self.assertEqual(path.read_bytes(), data)
            self.assertEqual(self.db.get_cl_item(nid).cl_checksum, latest["md5Checksum"])
            return reply

        self.client.update_metadata = update_metadata
        work = MoveCloudItem(name="MoveCloudItem", node_id=nid, context=self.ctx)
        await work.execute()
        self.ctx.local_move_ended(nid, work)
        await _works_done(self.ctx, 3)
        return nid, path

    async def test_edit_after_newer_download(self):
        nid, path = await self.delayed_response("local.txt", b"cloud bytes")
        self.assertEqual(self.db.get_cl_item(nid).cl_checksum, soak._md5(b"cloud bytes"))
        path.write_bytes(b"local edit")
        # The fixture has no filesystem watcher for the mapped folder.
        self.ctx.base_folders_stand = lambda node_id: True
        self.client.upload_file = AsyncMock(return_value=dict(
            self.get_file_response, version="7", md5Checksum=soak._md5(path.read_bytes()), size="10"))
        await ModifyCloudReg(name="ModifyCloudReg", node_id=nid, context=self.ctx).execute()
        self.assertIsNone(self.db.get_conflict(nid))
        self.client.upload_file.assert_awaited_once()

    async def test_newer_rename_applied_on_completion(self):
        nid, path = await self.delayed_response("remote.txt", b"cloud")
        self.assertFalse(path.exists())
        self.assertEqual(path.with_name("remote.txt").read_bytes(), b"cloud")
        self.assertEqual(self.db.get_cl_item(nid).cl_name, "remote.txt")

    async def test_newer_rename_and_download_survive_together(self):
        nid, path = await self.delayed_response("remote.txt", b"cloud bytes")
        self.assertFalse(path.exists())
        self.assertEqual(path.with_name("remote.txt").read_bytes(), b"cloud bytes")
        synced = self.db.get_cl_item(nid)
        self.assertEqual(synced.cl_name, "remote.txt")
        self.assertEqual(synced.cl_checksum, soak._md5(b"cloud bytes"))
        self.assertIsNone(self.db.get_conflict(nid))

    async def test_rename_precedes_download_when_both_are_pending(self):
        download = self.client.download_file
        destinations = []

        async def observe_download(cl_item, dest_path, **kwargs):
            destinations.append(dest_path)
            return await download(cl_item, dest_path, **kwargs)

        self.client.download_file = observe_download
        nid, path = await self.delayed_response("remote.txt", b"cloud bytes", deliver_first=False)
        self.assertEqual([str(p) for p in destinations], [str(path.with_name("remote.txt"))])
        self.assertEqual(path.with_name("remote.txt").read_bytes(), b"cloud bytes")
