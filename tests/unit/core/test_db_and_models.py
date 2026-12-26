"""
Unit and integration tests for synchronization models and database layers.
Verifies SyncFlag, FSFlag, CloudItemType, FSItemType, SyncNode properties,
SettingsDB, and AccountSyncDB operations.
"""

from __future__ import annotations

import shutil
import tempfile
import time
import unittest
from pathlib import Path

from yagds.core.models import (
    Account,
    CloudItem,
    CloudItemType,
    CloudResource,
    ConflictCase,
    ConflictRecord,
    ConflictResolution,
    ErrorNotice,
    FSFlag,
    FSItem,
    FSItemType,
    SpecialRootID,
    SyncFlag,
    SyncNode,
)
from yagds.core.db import AccountSyncDB, SettingsDB


class TestModelsAndEnums(unittest.TestCase):
    """Test model flags, enums, and properties."""

    def test_sync_flags(self) -> None:
        self.assertEqual(int(SyncFlag.UNSYNCED), 0)
        self.assertEqual(int(SyncFlag.UPLOAD), 1)
        self.assertEqual(int(SyncFlag.DOWNLOAD), 2)
        self.assertEqual(int(SyncFlag.SYNCED), 3)
        self.assertEqual(int(SyncFlag.PEG), 4)
        self.assertEqual(int(SyncFlag.PEGGED), 5)
        self.assertEqual(int(SyncFlag.EXT), 8)
        self.assertEqual(int(SyncFlag.BACKUP), 16)

        # One-way sync detection
        self.assertFalse(SyncFlag.is_one_way_syncing(SyncFlag.UNSYNCED))
        self.assertFalse(SyncFlag.is_one_way_syncing(SyncFlag.SYNCED))
        self.assertTrue(SyncFlag.is_one_way_syncing(SyncFlag.UPLOAD))
        self.assertTrue(SyncFlag.is_one_way_syncing(SyncFlag.DOWNLOAD))
        self.assertTrue(SyncFlag.is_one_way_syncing(SyncFlag.PEGGED))

    def test_fs_flags(self) -> None:
        self.assertEqual(int(FSFlag.NONE), 0)
        self.assertEqual(int(FSFlag.TOP), 1)
        self.assertEqual(int(FSFlag.IGNORED), 2)
        self.assertEqual(int(FSFlag.BACKEDUP), 4)

    def test_item_types(self) -> None:
        self.assertEqual(CloudItemType.FOLDER.value, "F")
        self.assertEqual(CloudItemType.BLOB.value, "B")
        self.assertEqual(CloudItemType.SPECIAL.value, "S")
        self.assertEqual(CloudItemType.GOOGLE.value, "G")

        self.assertEqual(FSItemType.DIR.value, "D")
        self.assertEqual(FSItemType.REG.value, "R")
        self.assertEqual(FSItemType.LINK.value, "L")

    def test_sync_node_properties(self) -> None:
        # Reconstructed syncdata logic:
        # is_two_way_synced = bool(sync_flags != UNSYNCED and (sync_flags & PEG or sync_flags & SYNCED))
        # Since SYNCED is 3 (bits 1 | 2), any flag with UPLOAD, DOWNLOAD, SYNCED, PEG, or PEGGED is True
        node_synced = SyncNode(node_id=1, sync_flags=SyncFlag.SYNCED)
        self.assertTrue(node_synced.is_two_way_synced)
        self.assertFalse(node_synced.is_l2c_synced)
        self.assertFalse(node_synced.is_c2l_synced)
        self.assertFalse(node_synced.is_pegged)

        node_pegged = SyncNode(node_id=2, sync_flags=SyncFlag.PEGGED)
        self.assertTrue(node_pegged.is_two_way_synced)
        self.assertTrue(node_pegged.is_pegged)
        self.assertFalse(node_pegged.is_l2c_synced)

        node_peg_only = SyncNode(node_id=3, sync_flags=SyncFlag.PEG)
        self.assertTrue(node_peg_only.is_two_way_synced)
        self.assertTrue(node_peg_only.is_pegged)

        # L2C upload-only
        node_upload = SyncNode(node_id=4, sync_flags=SyncFlag.UPLOAD)
        self.assertTrue(node_upload.is_l2c_synced)
        self.assertFalse(node_upload.is_c2l_synced)
        self.assertFalse(node_upload.is_pegged)

        # C2L download-only
        node_download = SyncNode(node_id=5, sync_flags=SyncFlag.DOWNLOAD)
        self.assertFalse(node_download.is_l2c_synced)
        self.assertTrue(node_download.is_c2l_synced)
        self.assertFalse(node_download.is_pegged)

        # Unsynced
        node_unsynced = SyncNode(node_id=6, sync_flags=SyncFlag.UNSYNCED)
        self.assertFalse(node_unsynced.is_two_way_synced)
        self.assertFalse(node_unsynced.is_l2c_synced)
        self.assertFalse(node_unsynced.is_c2l_synced)
        self.assertFalse(node_unsynced.is_pegged)

        # External
        node_ext = SyncNode(node_id=7, sync_flags=SyncFlag.EXT)
        self.assertTrue(node_ext.is_ext)
        self.assertFalse(node_ext.is_two_way_synced)


class TestSettingsDB(unittest.TestCase):
    """Test global settings and account storage database."""

    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.db_path = Path(self.temp_dir) / "test_settings.db"
        self.db = SettingsDB(self.db_path)

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_account_crud(self) -> None:
        acc1 = Account(
            id="acc_1001",
            cloud="gd",
            email="user1@example.com",
            name="User One",
            photo_url="https://example.com/photo.jpg",
            read_only=False,
            extras={"refresh_token": "token123", "sync_root": "/home/user/Google Drive"},
        )
        self.db.add_account(acc1)

        # Retrieve by id
        fetched = self.db.get_account("acc_1001")
        self.assertIsNotNone(fetched)
        assert fetched is not None
        self.assertEqual(fetched.id, "acc_1001")
        self.assertEqual(fetched.email, "user1@example.com")
        self.assertEqual(fetched.extras["refresh_token"], "token123")

        # Retrieve by email
        fetched_email = self.db.get_account_by_email("user1@example.com")
        self.assertIsNotNone(fetched_email)
        assert fetched_email is not None
        self.assertEqual(fetched_email.id, "acc_1001")

        # List accounts
        accounts = self.db.list_accounts()
        self.assertEqual(len(accounts), 1)

        # Update account extras
        self.db.update_account_extras("acc_1001", {"refresh_token": "token456", "quota": 1024})
        updated = self.db.get_account("acc_1001")
        assert updated is not None
        self.assertEqual(updated.extras["refresh_token"], "token456")
        self.assertEqual(updated.extras["quota"], 1024)

        # Remove account
        removed = self.db.remove_account("acc_1001")
        self.assertTrue(removed)
        self.assertIsNone(self.db.get_account("acc_1001"))
        self.assertEqual(len(self.db.list_accounts()), 0)

    def test_settings_kv(self) -> None:
        self.assertIsNone(self.db.get_setting("nonexistent"))
        self.assertEqual(self.db.get_setting("nonexistent", "fallback"), "fallback")

        self.db.set_setting("sync_interval", 15)
        self.assertEqual(self.db.get_setting("sync_interval"), 15)

        self.db.set_setting("proxy_config", {"host": "127.0.0.1", "port": 8080})
        proxy_val = self.db.get_setting("proxy_config")
        self.assertEqual(proxy_val["host"], "127.0.0.1")
        self.assertEqual(proxy_val["port"], 8080)

        all_settings = self.db.get_all_settings()
        self.assertIn("sync_interval", all_settings)
        self.assertIn("proxy_config", all_settings)

        self.assertTrue(self.db.remove_setting("sync_interval"))
        self.assertIsNone(self.db.get_setting("sync_interval"))


class TestAccountSyncDB(unittest.TestCase):
    """Test unified sync hierarchy database for an account."""

    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.db_path = Path(self.temp_dir) / "test_account.db"
        self.db = AccountSyncDB("test_account_1", self.db_path)

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_node_tree_crud(self) -> None:
        root_node_id = SpecialRootID.MAIN.value
        root = self.db.get_node(root_node_id)
        self.assertIsNotNone(root)
        assert root is not None
        self.assertIsNone(root.parent_id)

        # Add child folder under root
        folder_node_id = self.db.add_node(
            parent_id=root_node_id,
            sync_flags=SyncFlag.SYNCED,
        )
        self.assertGreater(folder_node_id, 0)

        # Add child file under folder
        file_node_id = self.db.add_node(
            parent_id=folder_node_id,
            sync_flags=SyncFlag.SYNCED,
        )
        self.assertGreater(file_node_id, folder_node_id)

        children_root = self.db.get_node_children(root_node_id)
        self.assertEqual(len(children_root), 1)
        self.assertEqual(children_root[0].node_id, folder_node_id)

        children_folder = self.db.get_node_children(folder_node_id)
        self.assertEqual(len(children_folder), 1)
        self.assertEqual(children_folder[0].node_id, file_node_id)

        # Deletion
        self.assertTrue(self.db.delete_node(file_node_id))
        self.assertIsNone(self.db.get_node(file_node_id))

    def test_misplaced_cloud_children_are_the_synced_items_hung_under_another_parent(self) -> None:
        """A cloud move not applied locally: Drive has the item in the folder
        (cl_parents), its node hangs under another parent."""
        root_id = SpecialRootID.MAIN.value

        def synced(parent: int, cl_id: str, folder: bool, local: bool = True) -> int:
            nid = self.db.add_node(parent_id=parent, sync_flags=SyncFlag.SYNCED)
            kind = CloudItemType.FOLDER.value if folder else CloudItemType.BLOB.value
            self.db.add_synced_item(
                node_id=nid,
                fs_item=FSItem(node_id=nid, fs_name=cl_id, fs_type=FSItemType.DIR.value if folder
                               else FSItemType.REG.value) if local else None,
                cl_item=CloudItem(node_id=nid, cl_id=cl_id, cl_name=cl_id, cl_type=kind),
            )
            return nid

        dest = synced(root_id, "dest", True)
        other = synced(root_id, "other", True)
        sub = synced(dest, "sub", True)
        moved = synced(root_id, "moved", False)  # moved into dest in the cloud
        deep = synced(other, "deep", False)  # moved into dest/sub in the cloud
        home = synced(dest, "home", False)  # already under dest
        unsynced_locally = synced(other, "nolocal", False, local=False)
        from yagds.drive.poller import resource_from_file

        for cl_id, parent in (("dest", "root"), ("other", "root"), ("sub", "dest"), ("moved", "dest"),
                              ("deep", "sub"), ("home", "dest"), ("nolocal", "dest")):
            self.db.save_cl_resource(resource_from_file({
                "id": cl_id, "name": cl_id, "mimeType": "text/plain", "parents": [parent]}),
                parent_ids=[parent])
        self.assertEqual(self.db.get_misplaced_cl_children("dest", dest), [moved])
        self.assertEqual(self.db.get_misplaced_cl_children("other", other), [])
        self.assertNotIn(home, self.db.get_misplaced_cl_children("dest", dest))
        self.assertNotIn(unsynced_locally, self.db.get_misplaced_cl_children("dest", dest))
        # The folder and every folder below it.
        below = self.db.get_subtree_cl_ids(dest)
        self.assertEqual(sorted(below), ["dest", "home", "sub"])
        self.assertEqual(sorted(self.db.get_misplaced_in_cl_folders(below)), sorted([moved, deep]))
        self.assertEqual(self.db.get_misplaced_in_cl_folders(self.db.get_subtree_cl_ids(sub)), [deep])
        self.assertEqual(self.db.get_misplaced_in_cl_folders(self.db.get_subtree_cl_ids(other)), [])
        # A folder removed from the tree (trashed): what Drive still has in it is found.
        self.db.delete_subtree(sub)
        self.assertIsNone(self.db.get_node(sub))
        self.assertEqual(self.db.get_misplaced_in_cl_folders(["sub"]), [deep])

    def test_synced_items_and_path_lookups(self) -> None:
        root_path = "/home/testuser/My Drive"
        root_id = SpecialRootID.MAIN.value

        # Root FSItem
        self.db.add_synced_item(
            node_id=root_id,
            fs_item=FSItem(
                node_id=root_id,
                fs_name=root_path,
                fs_type=FSItemType.DIR.value,
                fs_flags=FSFlag.TOP,
            ),
            cl_item=CloudItem(
                node_id=root_id,
                cl_id="root",
                cl_name="root",
                cl_type=CloudItemType.FOLDER.value,
            ),
        )

        # Subdirectory
        sub_id = self.db.add_node(parent_id=root_id, sync_flags=SyncFlag.SYNCED)
        self.db.add_synced_item(
            node_id=sub_id,
            fs_item=FSItem(
                node_id=sub_id,
                fs_name="Documents",
                fs_type=FSItemType.DIR.value,
            ),
            cl_item=CloudItem(
                node_id=sub_id,
                cl_id="folder_doc_1",
                cl_name="Documents",
                cl_type=CloudItemType.FOLDER.value,
            ),
        )

        # File in subdirectory
        file_id = self.db.add_node(parent_id=sub_id, sync_flags=SyncFlag.SYNCED)
        self.db.add_synced_item(
            node_id=file_id,
            fs_item=FSItem(
                node_id=file_id,
                fs_name="report.pdf",
                fs_type=FSItemType.REG.value,
                fs_size=2048,
                fs_mtime=1700000000.0,
            ),
            cl_item=CloudItem(
                node_id=file_id,
                cl_id="file_rep_1",
                cl_name="report.pdf",
                cl_type=CloudItemType.BLOB.value,
                cl_size=2048,
                cl_mtime=1700000000.0,
                cl_checksum="abc123md5",
            ),
        )

        # Path lookup: get_full_fs_path
        self.assertEqual(self.db.get_full_fs_path(root_id), root_path)
        self.assertEqual(self.db.get_full_fs_path(sub_id), f"{root_path}/Documents")
        self.assertEqual(self.db.get_full_fs_path(file_id), f"{root_path}/Documents/report.pdf")

        # Path lookup: find_node_by_path
        found_root = self.db.find_node_by_path(root_path)
        self.assertIsNotNone(found_root)
        assert found_root is not None
        self.assertEqual(found_root.node_id, root_id)

        found_file = self.db.find_node_by_path(f"{root_path}/Documents/report.pdf")
        self.assertIsNotNone(found_file)
        assert found_file is not None
        self.assertEqual(found_file.node_id, file_id)

        # Lookup by cloud id
        node_by_cl = self.db.get_node_by_cl_id("file_rep_1")
        self.assertIsNotNone(node_by_cl)
        assert node_by_cl is not None
        self.assertEqual(node_by_cl.node_id, file_id)

        # Find node by fs_name under parent
        found_by_name = self.db.find_node_by_fs_name(sub_id, "report.pdf")
        self.assertIsNotNone(found_by_name)
        assert found_by_name is not None
        self.assertEqual(found_by_name.node_id, file_id)

    def test_update_synced_item_and_delete_fs(self) -> None:
        node_id = self.db.add_node(parent_id=SpecialRootID.MAIN.value, sync_flags=SyncFlag.SYNCED)
        self.db.add_synced_item(
            node_id=node_id,
            fs_item=FSItem(
                node_id=node_id,
                fs_name="notes.txt",
                fs_type=FSItemType.REG.value,
                fs_size=100,
                fs_mtime=1600000000.0,
            ),
            cl_item=CloudItem(
                node_id=node_id,
                cl_id="cl_notes_1",
                cl_name="notes.txt",
                cl_size=100,
                cl_mtime=1600000000.0,
            ),
        )

        # Update items atomically
        self.db.update_synced_item(
            node_id=node_id,
            fs={"fs_name": "renamed_notes.txt", "fs_size": 150, "fs_mtime": 1600000100.0},
            cl={"cl_name": "renamed_notes.txt", "cl_size": 150, "cl_mtime": 1600000100.0, "cl_checksum": "new_md5_hash"},
            node={"sync_flags": SyncFlag.PEGGED},
        )

        fs_item = self.db.get_fs_item(node_id)
        assert fs_item is not None
        self.assertEqual(fs_item.fs_name, "renamed_notes.txt")
        self.assertEqual(fs_item.fs_size, 150)

        cl_item = self.db.get_cl_item(node_id)
        assert cl_item is not None
        self.assertEqual(cl_item.cl_checksum, "new_md5_hash")

        node = self.db.get_node(node_id)
        assert node is not None
        self.assertEqual(node.sync_flags, SyncFlag.PEGGED)

        # delete_synced_item_from_fs
        self.db.delete_synced_item_from_fs(node_id)
        self.assertIsNone(self.db.get_fs_item(node_id))
        self.assertIsNotNone(self.db.get_cl_item(node_id))
        updated_node = self.db.get_node(node_id)
        assert updated_node is not None
        self.assertEqual(updated_node.sync_flags, SyncFlag.UNSYNCED)

    def test_peg_ancestors(self) -> None:
        root_id = SpecialRootID.MAIN.value
        parent_id = self.db.add_node(parent_id=root_id, sync_flags=SyncFlag.UNSYNCED)
        grandchild_id = self.db.add_node(parent_id=parent_id, sync_flags=SyncFlag.UNSYNCED)

        self.db.peg_ancestors(grandchild_id)

        # Ancestor (parent_id) should now have PEG flag set
        parent_node = self.db.get_node(parent_id)
        assert parent_node is not None
        self.assertTrue(bool(parent_node.sync_flags & SyncFlag.PEG))

    def test_change_tokens_and_extras(self) -> None:
        top_id = "shared_drive_001"
        self.assertIsNone(self.db.get_change_token(top_id))
        self.db.set_change_token(top_id, "token_val_999")
        self.assertEqual(self.db.get_change_token(top_id), "token_val_999")

        # Refresh times
        self.assertIsNone(self.db.get_cl_refresh_time("folder_1"))
        now = time.time()
        self.db.set_cl_refresh_time("folder_1", now)
        self.assertAlmostEqual(self.db.get_cl_refresh_time("folder_1") or 0.0, now, places=2)

        # Save cl_resource first to satisfy foreign key for cl_extras
        res = CloudResource(
            cl_id="file_1",
            cl_name="data.bin",
            cl_type=CloudItemType.BLOB.value,
            cl_mtime=now,
        )
        self.db.save_cl_resource(res)

        # cl_extras
        self.assertIsNone(self.db.get_cl_extra("file_1", "shortcut_details"))
        self.db.set_cl_extra("file_1", "shortcut_details", {"target_id": "target_99"})
        extra_val = self.db.get_cl_extra("file_1", "shortcut_details")
        self.assertEqual(extra_val["target_id"], "target_99")
        self.db.delete_cl_extra("file_1", "shortcut_details")
        self.assertIsNone(self.db.get_cl_extra("file_1", "shortcut_details"))

    def test_conflicts_notices_acts_and_prefs(self) -> None:
        # Create node to satisfy foreign key for conflict
        c_node_id = self.db.add_node(parent_id=SpecialRootID.MAIN.value, sync_flags=SyncFlag.SYNCED)

        # Conflicts
        conflict = ConflictRecord(
            node_id=c_node_id,
            case=ConflictCase.LOCAL_EDIT_CLOUD_EDIT,
            resolution=ConflictResolution.ALWAYS_ASK,
            path="/path/to/conflict.txt",
            cl_id="cl_conf_1",
            message="Both local and cloud versions were modified",
        )
        self.db.add_conflict(conflict)
        conf_fetched = self.db.get_conflict(c_node_id)
        self.assertIsNotNone(conf_fetched)
        assert conf_fetched is not None
        self.assertEqual(conf_fetched.case, ConflictCase.LOCAL_EDIT_CLOUD_EDIT)

        conflicts = self.db.list_conflicts()
        self.assertEqual(len(conflicts), 1)

        self.db.resolve_conflict(c_node_id, ConflictResolution.KEEP_LOCAL)
        res_conf = self.db.get_conflict(c_node_id)
        assert res_conf is not None
        self.assertEqual(res_conf.resolution, ConflictResolution.KEEP_LOCAL)

        self.assertTrue(self.db.delete_conflict(c_node_id))
        self.assertEqual(len(self.db.list_conflicts()), 0)

        # Notices (node_id can be None or reference an existing node)
        notice = ErrorNotice(
            notice_id="err_123",
            node_id=c_node_id,
            error_type="PERMISSION_DENIED",
            message="Access denied on target file",
            path="/path/to/file",
            options=["RETRY", "DISMISS"],
        )
        self.db.add_notice(notice)
        notice_fetched = self.db.get_notice("err_123")
        self.assertIsNotNone(notice_fetched)
        assert notice_fetched is not None
        self.assertEqual(notice_fetched.error_type, "PERMISSION_DENIED")

        self.assertEqual(len(self.db.list_notices()), 1)
        self.assertTrue(self.db.dismiss_notice("err_123"))
        self.assertEqual(len(self.db.list_notices()), 0)

        # Acts (activity records)
        act_id = self.db.add_act(act_type=1, parts={0: "Uploaded", 1: "document.pdf"})
        self.assertGreater(act_id, 0)
        acts = self.db.list_acts(limit=10)
        self.assertEqual(len(acts), 1)
        self.assertEqual(acts[0].parts.get(1), "document.pdf")
        self.db.clear_acts()
        self.assertEqual(len(self.db.list_acts()), 0)

        # Preferences
        self.db.set_ignore_rules("*.tmp\nbuild/\n")
        self.assertEqual(self.db.get_ignore_rules(), "*.tmp\nbuild/\n")

        res_map = self.db.get_conflict_resolution()
        self.assertIn(ConflictCase.LOCAL_EDIT_CLOUD_EDIT.value, res_map)
        res_map[ConflictCase.LOCAL_EDIT_CLOUD_EDIT.value] = ConflictResolution.KEEP_LOCAL.value
        self.db.set_conflict_resolution(res_map)
        self.assertEqual(
            self.db.get_conflict_resolution()[ConflictCase.LOCAL_EDIT_CLOUD_EDIT.value],
            ConflictResolution.KEEP_LOCAL.value,
        )


def test_privatizing_an_open_settings_db_keeps_its_writes_visible(tmp_path):
    """ensure_private_file on a database this process has open (the daemon
    does, when it stores a token, and each SettingsDB does on its file) must
    not open and close the file itself: closing any descriptor of a file
    drops the process's POSIX locks on it, SQLite's included. Another
    process that then opens and closes the database takes itself for the
    last user and deletes the -wal and -shm files under the open
    connection, whose next write no other process sees. Seen with SQLite
    3.46 (an older system SQLite, as in Debian's Python); 3.51 guards
    against it, so there the test passes either way."""
    import subprocess
    import sys

    from yagds.core.config import ensure_private_file

    path = tmp_path / "settings.db"
    db = SettingsDB(path)
    db.set_setting("k", 1)
    ensure_private_file(path)
    other = "import sqlite3, sys; c = sqlite3.connect(sys.argv[1]); c.execute('SELECT count(*) FROM settings').fetchone(); c.close()"
    subprocess.run([sys.executable, "-c", other, str(path)], check=True, timeout=30)
    db.set_setting("k", 2)
    read = ("import sqlite3, sys; c = sqlite3.connect(sys.argv[1]); "
            "print(c.execute(\"SELECT encoded_value FROM settings WHERE key = 'k'\").fetchone()[0].decode())")
    out = subprocess.run([sys.executable, "-c", read, str(path)], capture_output=True, text=True, check=True,
                         timeout=30).stdout.strip()
    db.close()
    assert out == "2", "another process does not see the open connection's write"


class TestAccountDBBatch(unittest.TestCase):
    """AccountSyncDB.batch(): many writes, one commit (one fsync with
    synchronous=FULL), each write still all-or-nothing on its own."""

    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.db_path = Path(self.temp_dir) / "test_account.db"
        self.db = AccountSyncDB("test_account_1", self.db_path)
        self.commits: list = []
        self.db._conn.set_trace_callback(
            lambda sql: self.commits.append(sql) if sql.strip().upper() == "COMMIT" else None)

    def tearDown(self) -> None:
        self.db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _seen_by_another_connection(self) -> int:
        import sqlite3
        con = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)
        try:
            return con.execute("SELECT COUNT(*) FROM nodes WHERE node_id > 0").fetchone()[0]
        finally:
            con.close()

    def test_writes_in_a_batch_are_committed_once_at_its_end(self) -> None:
        with self.db.batch():
            for _ in range(20):
                self.db.add_node(parent_id=SpecialRootID.MAIN.value, sync_flags=SyncFlag.SYNCED)
            self.assertEqual(len(self.db.get_node_children(SpecialRootID.MAIN.value)), 20)  # read back inside
            self.assertEqual(self._seen_by_another_connection(), 0)
        self.assertEqual(len(self.commits), 1)
        self.assertEqual(self._seen_by_another_connection(), 20)

    def test_a_nested_batch_joins_the_outer_one(self) -> None:
        with self.db.batch():
            self.db.add_node(parent_id=SpecialRootID.MAIN.value, sync_flags=SyncFlag.SYNCED)
            with self.db.batch():
                self.db.add_node(parent_id=SpecialRootID.MAIN.value, sync_flags=SyncFlag.SYNCED)
            self.assertEqual(self.commits, [])
        self.assertEqual(len(self.commits), 1)
        self.assertEqual(self._seen_by_another_connection(), 2)

    def test_a_failed_write_rolls_back_alone(self) -> None:
        import sqlite3
        with self.db.batch():
            kept = self.db.add_node(parent_id=SpecialRootID.MAIN.value, sync_flags=SyncFlag.SYNCED)
            with self.assertRaises(sqlite3.IntegrityError):
                self.db.add_node(parent_id=999999, sync_flags=SyncFlag.SYNCED)  # no such parent
            after = self.db.add_node(parent_id=SpecialRootID.MAIN.value, sync_flags=SyncFlag.SYNCED)
        self.assertEqual({n.node_id for n in self.db.get_node_children(SpecialRootID.MAIN.value)}, {kept, after})
        self.assertEqual(self._seen_by_another_connection(), 2)

    def test_writes_before_an_exception_are_committed(self) -> None:
        """As separate commits would have been: the caller may already act on them."""
        with self.assertRaises(RuntimeError):
            with self.db.batch():
                self.db.add_node(parent_id=SpecialRootID.MAIN.value, sync_flags=SyncFlag.SYNCED)
                raise RuntimeError("boom")
        self.assertEqual(self._seen_by_another_connection(), 1)
        # The connection is usable as before.
        self.db.add_node(parent_id=SpecialRootID.MAIN.value, sync_flags=SyncFlag.SYNCED)
        self.assertEqual(self._seen_by_another_connection(), 2)

    def test_another_thread_waits_for_the_batch(self) -> None:
        """A write from a worker thread never lands inside a batch, where
        its commit or rollback would end part of it."""
        import threading
        blocked = threading.Event()
        lock = self.db._lock

        class ObservedLock:
            def __enter__(self):
                if not lock.acquire(blocking=False):
                    blocked.set()
                    lock.acquire()

            def __exit__(self, *args):
                lock.release()

        self.addCleanup(setattr, self.db, "_lock", lock)
        self.db._lock = ObservedLock()
        done = threading.Event()

        def write() -> None:
            self.db.set_sync_pref("other", 1)
            done.set()

        with self.db.batch():
            self.db.add_node(parent_id=SpecialRootID.MAIN.value, sync_flags=SyncFlag.SYNCED)
            t = threading.Thread(target=write)
            t.start()
            self.assertTrue(blocked.wait(10))
            self.assertFalse(done.is_set())
        t.join(timeout=10)
        self.assertTrue(done.is_set())
        self.assertEqual(self.db.get_sync_pref("other"), 1)
        self.assertEqual(len(self.commits), 2)


if __name__ == "__main__":
    unittest.main()
