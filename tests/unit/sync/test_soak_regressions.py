"""Focused regression tests for soak-test Bugs 1, 2, and 3."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Dict, Optional, Tuple

from unittest.mock import AsyncMock

from yagds.core.db import AccountSyncDB
from yagds.core.models import (
    Account,
    CloudDelete,
    CloudItem,
    CloudItemType,
    ConflictCase,
    ConflictRecord,
    ConflictResolution,
    FSFlag,
    FSItem,
    FSItemType,
    LocalModify,
    NodeRemove,
    NodeUpdate,
    SpecialRootID,
    SyncFlag,
)
from yagds.drive.client import GDClient, MockTransport
from yagds.drive.poller import outside_synced_area, resource_from_file
from yagds.sync.choices import CMOVE_PREFIX, SELSYNC, selsync_cloud_delete
from yagds.sync.engine import AccountSyncContext, SyncEngine
from yagds.sync.fsops import fs_ino
from yagds.sync.local_to_cloud import ModifyCloudReg


def _md5(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


class TestSoakRegressions(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self.docs_dir = self.tmp / "Documents"
        self.docs_dir.mkdir()
        self.db_path = self.tmp / "account.db"
        self.db = AccountSyncDB("acc1", db_path=self.db_path)
        self.assertEqual(self.db.path, self.db_path)
        self.account = Account(id="acc1", email="alice@example.com")

        self.requests: list[Tuple[str, str]] = []
        self.get_file_response: Dict[str, object] = {}

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]
                    ) -> Tuple[int, Dict[str, str], bytes]:
            self.requests.append((method, url))
            if method == "GET" and "/drive/v3/files/" in url and "alt=media" not in url:
                return 200, {"content-type": "application/json"}, json.dumps(self.get_file_response).encode()
            if method == "GET" and "alt=media" in url:
                payload = b"cloud bytes"
                return 200, {"content-type": "application/octet-stream",
                             "content-length": str(len(payload))}, payload
            return 500, {"content-type": "application/json"}, b'{"error": {"message": "unexpected"}}'

        self.client = GDClient(transport=MockTransport(handler=handler), access_token="test-token")
        self.ctx = AccountSyncContext(
            account=self.account, db=self.db, client=self.client,
            root_path=self.tmp / "unused-root",
        )
        self.addCleanup(self.ctx.fswatcher.binding.close)
        self.ctx.started = True

        # Build LiveTest (unmapped) -> Documents (nested EXT top) -> sub, and LiveTest/Outside (unmapped).
        self.live_test_id = self.db.add_node(parent_id=SpecialRootID.MAIN.value, sync_flags=SyncFlag.UNSYNCED)
        self.db.add_synced_item(
            node_id=self.live_test_id,
            cl_item=CloudItem(node_id=self.live_test_id, cl_id="cl_livetest", cl_name="LiveTest",
                              cl_type=CloudItemType.FOLDER.value, cl_mtime=10.0),
        )
        self.outside_id = self.db.add_node(parent_id=self.live_test_id, sync_flags=SyncFlag.UNSYNCED)
        self.db.add_synced_item(
            node_id=self.outside_id,
            cl_item=CloudItem(node_id=self.outside_id, cl_id="cl_outside", cl_name="Outside",
                              cl_type=CloudItemType.FOLDER.value, cl_mtime=10.0),
        )
        docs_st = os.lstat(self.docs_dir)
        self.docs_id = self.db.add_node(parent_id=self.live_test_id,
                                        sync_flags=SyncFlag.SYNCED | SyncFlag.EXT)
        self.db.add_synced_item(
            node_id=self.docs_id,
            cl_item=CloudItem(node_id=self.docs_id, cl_id="cl_docs", cl_name="Documents",
                              cl_type=CloudItemType.FOLDER.value, cl_mtime=10.0),
            fs_item=FSItem(node_id=self.docs_id, fs_name=str(self.docs_dir), fs_type=FSItemType.DIR.value,
                           fs_mtime=docs_st.st_mtime, fs_size=0, fs_ino=fs_ino(docs_st), fs_flags=FSFlag.TOP),
        )
        self.sub_dir = self.docs_dir / "sub"
        self.sub_dir.mkdir()
        sub_st = os.lstat(self.sub_dir)
        self.sub_id = self.db.add_node(parent_id=self.docs_id, sync_flags=SyncFlag.SYNCED)
        self.db.add_synced_item(
            node_id=self.sub_id,
            cl_item=CloudItem(node_id=self.sub_id, cl_id="cl_sub", cl_name="sub",
                              cl_type=CloudItemType.FOLDER.value, cl_mtime=10.0),
            fs_item=FSItem(node_id=self.sub_id, fs_name="sub", fs_type=FSItemType.DIR.value,
                           fs_mtime=sub_st.st_mtime, fs_size=0, fs_ino=fs_ino(sub_st)),
        )

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    # -- Bug 2: nested mapped folder echo guards ------------------------------------------

    def test_unsync_protected_and_dest_stop_at_ext_top(self) -> None:
        file_id = self.db.add_node(parent_id=self.sub_id, sync_flags=SyncFlag.SYNCED)
        self.assertFalse(self.ctx.unsync_protected(file_id))
        self.assertFalse(self.ctx.unsync_protected(self.docs_id))
        self.assertFalse(self.ctx._unsynced_dest(self.sub_id))
        self.assertFalse(self.ctx._unsynced_dest(self.docs_id))

        # Unmapped ancestor and outside folder stay protected.
        self.assertTrue(self.ctx.unsync_protected(self.outside_id))
        self.assertTrue(self.ctx._unsynced_dest(self.outside_id))
        self.assertTrue(self.ctx._unsynced_dest(self.live_test_id))

        # An EXT top being unsynced or removed itself stays protected.
        self.ctx.removing_nodes.add(self.docs_id)
        self.assertTrue(self.ctx.unsync_protected(file_id))
        self.ctx.removing_nodes.discard(self.docs_id)

        self.db.stage_sync_choices({self.docs_id: SyncFlag.UNSYNCED}, {})
        self.assertTrue(self.ctx.unsync_protected(self.docs_id))
        self.assertTrue(self.ctx.unsync_protected(file_id))
        self.assertTrue(self.ctx._unsynced_dest(self.sub_id))

    # -- Bug 3: outside_synced_area --------------------------------------------------------

    def test_outside_synced_area_recognizes_unmapped_my_drive_folders(self) -> None:
        self.assertTrue(outside_synced_area(self.db, SpecialRootID.MAIN.value))
        self.assertTrue(outside_synced_area(self.db, self.live_test_id))
        self.assertTrue(outside_synced_area(self.db, self.outside_id))
        self.assertFalse(outside_synced_area(self.db, self.docs_id))
        self.assertFalse(outside_synced_area(self.db, self.sub_id))

        self.db.stage_sync_choices({self.docs_id: SyncFlag.UNSYNCED}, {})
        self.assertTrue(outside_synced_area(self.db, self.docs_id))
        self.assertTrue(outside_synced_area(self.db, self.sub_id))

    # -- Bug 3: upload leak guards ---------------------------------------------------------

    def _add_synced_file(self, name: str = "note.txt", cloud_bytes: bytes = b"cloud",
                         local_bytes: bytes = b"local edit") -> Tuple[int, Path]:
        p = self.docs_dir / name
        p.write_bytes(local_bytes)
        st = os.lstat(p)
        nid = self.db.add_node(parent_id=self.docs_id, sync_flags=SyncFlag.SYNCED)
        self.db.add_synced_item(
            node_id=nid,
            cl_item=CloudItem(
                node_id=nid, cl_id=f"cl_{name}", cl_name=name,
                cl_type=CloudItemType.BLOB.value, cl_mtime=10.0,
                cl_size=len(cloud_bytes), cl_checksum=_md5(cloud_bytes),
            ),
            fs_item=FSItem(
                node_id=nid, fs_name=name, fs_type=FSItemType.REG.value,
                fs_mtime=10.0, fs_size=len(cloud_bytes), fs_ino=fs_ino(st),
            ),
        )
        return nid, p

    async def test_modify_cloud_reg_blocks_upload_when_kept_conflict_removing_or_moved_out(self) -> None:
        nid, _p = self._add_synced_file()
        self.get_file_response = {
            "id": "cl_note.txt", "name": "note.txt", "size": "5",
            "md5Checksum": _md5(b"cloud"), "modifiedTime": "2026-01-01T00:00:00Z",
            "parents": ["cl_outside"],
        }

        # 1. Moved outside in Drive (even without local marker yet).
        work = ModifyCloudReg(name="ModifyCloudReg", node_id=nid, context=self.ctx)
        await work.execute()
        self.assertEqual([r for r in self.requests if r[0] in ("PATCH", "PUT", "POST")], [])

        # 2. cmoveout marker blocks upload before any HTTP call.
        self.requests.clear()
        self.db.set_sync_pref(f"{CMOVE_PREFIX}{nid}", {"parent": self.outside_id, "flags": {}})
        await ModifyCloudReg(name="ModifyCloudReg", node_id=nid, context=self.ctx).execute()
        self.assertEqual(self.requests, [])
        self.db.delete_sync_pref(f"{CMOVE_PREFIX}{nid}")

        # 3. removing_nodes blocks upload before any HTTP call.
        self.ctx.removing_nodes.add(nid)
        await ModifyCloudReg(name="ModifyCloudReg", node_id=nid, context=self.ctx).execute()
        self.assertEqual(self.requests, [])
        self.ctx.removing_nodes.discard(nid)

        # 4. LOCAL_EDIT_CLOUD_DELETE conflict blocks upload before any HTTP call.
        self.db.add_conflict(ConflictRecord(
            node_id=nid, case=ConflictCase.LOCAL_EDIT_CLOUD_DELETE,
            resolution=ConflictResolution.ALWAYS_ASK, path=str(self.docs_dir / "note.txt"),
            cl_id="cl_note.txt", message="kept",
        ))
        self.assertTrue(self.ctx.upload_blocked_for_cloud_delete(nid))
        await ModifyCloudReg(name="ModifyCloudReg", node_id=nid, context=self.ctx).execute()
        self.assertEqual(self.requests, [])

        # 5. mark_cloud_delete_kept also clears cmoveout and blocks upload.
        self.db.set_sync_pref(f"{CMOVE_PREFIX}{nid}", {"parent": self.outside_id, "flags": {}})
        self.ctx.mark_cloud_delete_kept(nid)
        self.assertIsNone(self.db.get_sync_pref(f"{CMOVE_PREFIX}{nid}"))
        self.assertTrue(self.ctx.upload_blocked_for_cloud_delete(nid))

    async def test_selsync_move_out_sets_removing_and_cancels_running_upload(self) -> None:
        nid, _p = self._add_synced_file()
        self.db.set_sync_pref(f"{CMOVE_PREFIX}{nid}", {"parent": self.outside_id, "flags": {}})
        self.get_file_response = {
            "id": "cl_note.txt", "name": "note.txt", "size": "5",
            "md5Checksum": _md5(b"cloud"), "parents": ["cl_outside"],
        }

        worker = self.ctx.get_changer_work(nid)
        cancelled = False

        class DummyUpload:
            def __init__(self) -> None:
                self._task = None

            def cancel(self) -> None:
                nonlocal cancelled
                cancelled = True

        worker._subs.set(LocalModify, DummyUpload())  # type: ignore[arg-type]
        selsync_cloud_delete(worker, CloudDelete(source=SELSYNC))
        self.assertIn(nid, self.ctx.removing_nodes)
        self.assertTrue(cancelled)
        async with asyncio.timeout(10):
            while nid in self.ctx.removing_nodes or self.ctx.pending_works():
                await asyncio.sleep(0.001)

    # -- Bug 1: disappeared local file while adoption conflict waited ---------------------

    async def test_adoption_conflict_missing_local_file(self) -> None:
        engine = SyncEngine(settings_db=None)  # type: ignore[arg-type]
        engine.accounts[self.account.id] = self.ctx

        for res in (ConflictResolution.KEEP_LOCAL, ConflictResolution.KEEP_CLOUD, ConflictResolution.RENAME_LOCAL):
            name = f"gone-{res.value}.txt"
            nid = self.db.add_node(parent_id=self.docs_id, sync_flags=SyncFlag.SYNCED)
            self.db.add_synced_item(
                node_id=nid,
                cl_item=CloudItem(
                    node_id=nid, cl_id=f"cl_{name}", cl_name=name,
                    cl_type=CloudItemType.BLOB.value, cl_mtime=10.0,
                    cl_size=11, cl_checksum=_md5(b"cloud bytes"),
                ),
            )
            missing_path = self.docs_dir / name
            self.db.add_conflict(ConflictRecord(
                node_id=nid, case=ConflictCase.LOCAL_EDIT_CLOUD_EDIT,
                resolution=ConflictResolution.ALWAYS_ASK, path=str(missing_path),
                cl_id=f"cl_{name}", message="adoption conflict",
            ))
            ok = await engine.resolve_conflict(nid, res, account_id=self.account.id)
            self.assertTrue(ok)
            self.assertIsNone(self.db.get_conflict(nid))
            if res == ConflictResolution.KEEP_LOCAL:
                self.assertIsNone(self.db.get_fs_item(nid))
                self.assertIsNotNone(self.db.get_cl_item(nid))
            else:
                async with asyncio.timeout(10):
                    while self.db.get_fs_item(nid) is None or self.ctx.pending_works():
                        await asyncio.sleep(0.001)
                self.assertEqual(missing_path.read_bytes(), b"cloud bytes")
                self.assertIsNotNone(self.db.get_fs_item(nid))

    # -- #32: replay_cache must not treat an unknown Drive parent as removed ---------------

    async def test_replay_cache_defers_unknown_parent_until_feed_drains(self) -> None:
        nid, path = self._add_synced_file()
        self.db.add_synced_item(
            node_id=SpecialRootID.MAIN.value,
            cl_item=CloudItem(node_id=SpecialRootID.MAIN.value, cl_id="root", cl_name="My Drive",
                              cl_type=CloudItemType.FOLDER.value, cl_mtime=0.0),
        )
        for cl_id, name, parent in (
            ("cl_livetest", "LiveTest", "root"),
            ("cl_outside", "Outside", "cl_livetest"),
            ("cl_docs", "Documents", "cl_livetest"),
            ("cl_sub", "sub", "cl_docs"),
        ):
            self.db.save_cl_resource(resource_from_file({
                "id": cl_id, "name": name, "mimeType": "application/vnd.google-apps.folder",
                "modifiedTime": "2026-01-01T00:00:00Z", "parents": [parent], "version": "1",
            }), parent_ids=[parent])

        moved = {
            "id": "cl_note.txt", "name": "note.txt", "mimeType": "text/plain",
            "modifiedTime": "2026-01-01T00:00:00Z", "size": "5",
            "md5Checksum": _md5(b"cloud"), "parents": ["cl_new_sub"],
            "version": "2", "trashed": False,
        }
        self.get_file_response = moved
        self.db.save_cl_resource(resource_from_file(moved), parent_ids=["cl_new_sub"])
        seen: list = []
        self.ctx.handle_cloud_updates.handle_batch = AsyncMock(side_effect=seen.extend)

        # Feed not drained: keep local copy in place.
        self.ctx.poller.drained_once = AsyncMock(return_value=False)
        await self.ctx.replay_cache()
        self.assertEqual([u for u in seen if isinstance(u, NodeRemove)], [])
        self.assertTrue(path.exists())

        # Feed drains and delivers the parent folder: emit move, not remove.
        sub_holder: list[int] = []

        async def _deliver() -> bool:
            sid = self.db.add_node(parent_id=self.docs_id, sync_flags=SyncFlag.SYNCED)
            self.db.add_synced_item(
                node_id=sid,
                cl_item=CloudItem(node_id=sid, cl_id="cl_new_sub", cl_name="sub",
                                  cl_type=CloudItemType.FOLDER.value, cl_mtime=10.0),
            )
            self.db.save_cl_resource(resource_from_file({
                "id": "cl_new_sub", "name": "sub",
                "mimeType": "application/vnd.google-apps.folder",
                "modifiedTime": "2026-01-01T00:00:00Z", "parents": ["cl_docs"], "version": "1",
            }), parent_ids=["cl_docs"])
            sub_holder.append(sid)
            return True

        self.ctx.poller.drained_once = AsyncMock(side_effect=_deliver)
        await self.ctx.replay_cache()
        self.assertEqual([u for u in seen if isinstance(u, NodeRemove)], [])
        self.assertTrue(any(isinstance(u, NodeUpdate) and u.node_id == nid and u.parent_id == sub_holder[0] for u in seen))

        # Feed drains and parent is still unknown: emit remove.
        still_unknown = dict(moved, id="cl_note.txt", parents=["cl_gone_sub"], version="3")
        self.get_file_response = still_unknown
        self.db.save_cl_resource(resource_from_file(still_unknown), parent_ids=["cl_gone_sub"])
        seen.clear()
        self.ctx.poller.drained_once = AsyncMock(return_value=True)
        await self.ctx.replay_cache()
        self.assertEqual([u.node_id for u in seen if isinstance(u, NodeRemove)], [nid])
