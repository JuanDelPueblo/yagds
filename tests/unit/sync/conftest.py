"""Isolated account with a single mapped folder."""

from unittest.mock import MagicMock

import pytest

from yagds.core.db import AccountSyncDB
from yagds.core.models import Account, CloudItem, CloudItemType, FSFlag, FSItem, FSItemType, SpecialRootID, SyncFlag
from yagds.sync.context import AccountSyncContext


@pytest.fixture
def make_ctx(tmp_path, request):
    def create(mode_flag):
        db = AccountSyncDB("acc1", db_path=tmp_path / "sync.db")
        request.addfinalizer(db.close)
        assert db.path == tmp_path / "sync.db"
        db.commit_choice(SpecialRootID.MAIN.value, SyncFlag.PEGGED)
        db.add_synced_item(
            node_id=SpecialRootID.MAIN.value,
            cl_item=CloudItem(
                node_id=SpecialRootID.MAIN.value,
                cl_id="root-id",
                cl_name="My Drive",
                cl_type=CloudItemType.FOLDER.value,
            ),
        )

        local_top = tmp_path / "mapped"
        local_top.mkdir()
        unmapped_dir = db.add_node(parent_id=SpecialRootID.MAIN.value, sync_flags=SyncFlag.UNSYNCED)
        db.add_synced_item(
            node_id=unmapped_dir,
            cl_item=CloudItem(
                node_id=unmapped_dir,
                cl_id="unmapped-id",
                cl_name="Unmapped",
                cl_type=CloudItemType.FOLDER.value,
            ),
        )
        top_id = db.add_node(parent_id=unmapped_dir, sync_flags=mode_flag | SyncFlag.EXT)
        st = local_top.stat()
        db.add_synced_item(
            node_id=top_id,
            cl_item=CloudItem(
                node_id=top_id,
                cl_id="top-id",
                cl_name="Mapped",
                cl_type=CloudItemType.FOLDER.value,
            ),
            fs_item=FSItem(
                node_id=top_id,
                fs_name=str(local_top),
                fs_type=FSItemType.DIR.value,
                fs_mtime=st.st_mtime,
                fs_size=0,
                fs_ino=f"{st.st_dev}/{st.st_ino}",
                fs_flags=FSFlag.TOP,
            ),
        )

        client = MagicMock()
        client.on_auth_failure = None
        client.on_resource_refresh = None
        acc = Account(id="acc1", email="alice@example.com")
        ctx = AccountSyncContext(account=acc, client=client, db=db, root_path=tmp_path / "mydrive")
        request.addfinalizer(ctx.fswatcher.binding.close)
        return ctx, db, local_top, unmapped_dir, top_id
    return create
