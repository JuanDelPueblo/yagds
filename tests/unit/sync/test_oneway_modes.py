"""Unit tests for download-only and upload-only one-way sync modes."""

from __future__ import annotations

import asyncio
import hashlib
import os
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from yagds.core.db import AccountSyncDB
from yagds.core.models import (
    Account,
    CloudItem,
    CloudItemType,
    CloudResource,
    ConflictCase,
    ConflictResolution,
    FSFlag,
    FSItem,
    FSItemType,
    SpecialRootID,
    SyncFlag,
)
from yagds.core.yaml_config import YagdsConfig
from yagds.drive.poller import outside_synced_area
from yagds.sync.cloud_to_local import AddLocalItem, ModifyLocalReg
from yagds.sync.context import AccountSyncContext
from yagds.sync.oneway import UPLOAD_ONLY_NOTICE, is_c2l, is_l2c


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


def _add_synced_file(db: AccountSyncDB, parent_id: int, local_dir: Path, name: str, data: bytes,
                     cl_id: str, flags: SyncFlag) -> int:
    p = local_dir / name
    p.write_bytes(data)
    st = p.stat()
    md5 = hashlib.md5(data).hexdigest()
    nid = db.add_node(parent_id=parent_id, sync_flags=flags)
    db.add_synced_item(
        node_id=nid,
        cl_item=CloudItem(
            node_id=nid,
            cl_id=cl_id,
            cl_name=name,
            cl_type=CloudItemType.BLOB.value,
            cl_mtime=st.st_mtime,
            cl_size=len(data),
            cl_checksum=md5,
        ),
        fs_item=FSItem(
            node_id=nid,
            fs_name=name,
            fs_type=FSItemType.REG.value,
            fs_mtime=st.st_mtime,
            fs_size=len(data),
            fs_ino=f"{st.st_dev}/{st.st_ino}",
        ),
    )
    db.save_cl_resource(
        CloudResource(
            cl_id=cl_id,
            cl_name=name,
            cl_type=CloudItemType.BLOB.value,
            cl_mtime=st.st_mtime,
            cl_size=len(data),
            cl_checksum=md5,
            props={"id": cl_id, "name": name, "md5Checksum": md5, "parents": ["top-id"]},
        ),
        parent_ids=["top-id"],
    )
    return nid


def test_is_l2c_and_is_c2l_flags() -> None:
    assert is_l2c(SyncFlag.UPLOAD)
    assert is_l2c(SyncFlag.UPLOAD | SyncFlag.EXT)
    assert not is_l2c(SyncFlag.SYNCED)
    assert not is_l2c(SyncFlag.SYNCED | SyncFlag.EXT)
    assert not is_l2c(SyncFlag.DOWNLOAD)
    assert not is_l2c(SyncFlag.PEGGED)
    assert not is_l2c(SyncFlag.UNSYNCED)

    assert is_c2l(SyncFlag.DOWNLOAD)
    assert is_c2l(SyncFlag.DOWNLOAD | SyncFlag.EXT)
    assert not is_c2l(SyncFlag.SYNCED)
    assert not is_c2l(SyncFlag.UPLOAD)
    assert not is_c2l(SyncFlag.UNSYNCED)


@pytest.mark.parametrize("flag", [SyncFlag.UPLOAD, SyncFlag.DOWNLOAD])
def test_nested_ext_top_boundaries(tmp_path: Path, make_ctx, flag: SyncFlag) -> None:
    ctx, db, _local_top, unmapped_dir, top_id = make_ctx(flag)
    child_id = db.add_node(parent_id=top_id, sync_flags=flag)
    db.add_synced_item(
        node_id=child_id,
        cl_item=CloudItem(node_id=child_id, cl_id="sub-id", cl_name="sub", cl_type=CloudItemType.FOLDER.value),
    )

    assert outside_synced_area(db, unmapped_dir) is True
    assert outside_synced_area(db, top_id) is False
    assert outside_synced_area(db, child_id) is False
    assert ctx._unsynced_dest(unmapped_dir) is True
    assert ctx._unsynced_dest(top_id) is False
    assert ctx._unsynced_dest(child_id) is False
    assert ctx.unsync_protected(top_id) is False
    assert ctx.unsync_protected(child_id) is False
    assert db.new_child_flags(top_id) == flag
    assert db.new_child_flags(child_id) == flag


def test_upload_only_blocks_cloud_add_and_posts_notice_once(tmp_path: Path, make_ctx) -> None:
    ctx, db, local_top, _unmapped_dir, top_id = make_ctx(SyncFlag.UPLOAD)
    nid = db.add_node(parent_id=top_id, sync_flags=db.new_child_flags(top_id))
    db.add_synced_item(
        node_id=nid,
        cl_item=CloudItem(node_id=nid, cl_id="c-new", cl_name="remote.txt", cl_type=CloudItemType.BLOB.value,
                          cl_size=5, cl_checksum=hashlib.md5(b"hello").hexdigest()),
    )

    ctx.post_cloud_add(nid)
    ctx.post_cloud_add(nid)
    notices = [n for n in db.list_notices() if n.error_type == UPLOAD_ONLY_NOTICE]
    assert len(notices) == 1
    assert notices[0].severity == "info"
    assert not (local_top / "remote.txt").exists()

    work = AddLocalItem(name="remote.txt", node_id=top_id, context=ctx, cl_node_id=nid)
    asyncio.run(work.execute())
    assert not (local_top / "remote.txt").exists()
    assert db.get_fs_item(nid) is None


def test_upload_only_cloud_edit_opens_always_ask_conflict_even_with_keep_cloud_policy(tmp_path: Path, make_ctx) -> None:
    ctx, db, local_top, _unmapped_dir, top_id = make_ctx(SyncFlag.UPLOAD)
    db.set_conflict_resolution({ConflictCase.LOCAL_EDIT_CLOUD_EDIT.value: ConflictResolution.KEEP_CLOUD.value})
    nid = _add_synced_file(db, top_id, local_top, "doc.txt", b"local", "c-doc", SyncFlag.UPLOAD)
    new_md5 = hashlib.md5(b"cloud-edit").hexdigest()
    db.save_cl_resource(
        CloudResource(
            cl_id="c-doc",
            cl_name="doc.txt",
            cl_type=CloudItemType.BLOB.value,
            cl_mtime=9999.0,
            cl_size=len(b"cloud-edit"),
            cl_checksum=new_md5,
            props={"id": "c-doc", "name": "doc.txt", "md5Checksum": new_md5, "parents": ["top-id"]},
        ),
        parent_ids=["top-id"],
    )

    work = ModifyLocalReg(name="ModifyLocalReg", node_id=nid, context=ctx)
    asyncio.run(work.execute())
    asyncio.run(work.execute())

    assert (local_top / "doc.txt").read_bytes() == b"local"
    conflicts = db.list_conflicts()
    assert len(conflicts) == 1
    assert conflicts[0].case == ConflictCase.LOCAL_EDIT_CLOUD_EDIT
    assert conflicts[0].resolution == ConflictResolution.ALWAYS_ASK
    assert "upload-only" in (conflicts[0].message or "").lower()


def test_upload_only_cloud_delete_and_rename_preserve_local_and_detach(tmp_path: Path, make_ctx) -> None:
    ctx, db, local_top, _unmapped_dir, top_id = make_ctx(SyncFlag.UPLOAD)
    nid = _add_synced_file(db, top_id, local_top, "keep.txt", b"mine", "c-keep", SyncFlag.UPLOAD)
    db.delete_cl_resource("c-keep")

    queued = []
    fake_worker = MagicMock()
    fake_worker.new_op.side_effect = lambda op: queued.append(op)
    ctx.get_changer_work = MagicMock(return_value=fake_worker)  # type: ignore[method-assign]

    ctx.l2c_cloud_remove(nid)
    assert (local_top / "keep.txt").read_bytes() == b"mine"
    assert db.get_node(nid) is None
    assert len(queued) == 1
    assert queued[0].name == "keep.txt"
    assert any(n.error_type == UPLOAD_ONLY_NOTICE for n in db.list_notices())

    queued.clear()
    nid2 = _add_synced_file(db, top_id, local_top, "orig.txt", b"data", "c-orig", SyncFlag.UPLOAD)
    db.save_cl_resource(
        CloudResource(
            cl_id="c-orig",
            cl_name="renamed-in-drive.txt",
            cl_type=CloudItemType.BLOB.value,
            cl_mtime=1234.0,
            cl_size=4,
            cl_checksum=hashlib.md5(b"data").hexdigest(),
            props={"id": "c-orig", "name": "renamed-in-drive.txt", "parents": ["top-id"]},
        ),
        parent_ids=["top-id"],
    )
    ctx.l2c_cloud_rename(nid2)
    assert (local_top / "orig.txt").read_bytes() == b"data"
    assert not (local_top / "renamed-in-drive.txt").exists()
    assert db.get_fs_item(nid2) is None
    assert db.get_node(nid2).sync_flags == SyncFlag.UNSYNCED
    assert db.get_cl_item(nid2).cl_name == "renamed-in-drive.txt"
    assert len(queued) == 1
    assert queued[0].name == "orig.txt"


def test_reconcile_config_switches_ext_top_mode_without_losing_detached_rows(tmp_path: Path, make_ctx) -> None:
    ctx, db, local_top, _unmapped_dir, top_id = make_ctx(SyncFlag.UPLOAD)
    tracked_id = _add_synced_file(db, top_id, local_top, "a.txt", b"a", "c-a", SyncFlag.UPLOAD)
    detached_id = db.add_node(parent_id=top_id, sync_flags=SyncFlag.UNSYNCED)
    db.add_synced_item(
        node_id=detached_id,
        cl_item=CloudItem(node_id=detached_id, cl_id="c-det", cl_name="det.txt", cl_type=CloudItemType.BLOB.value),
    )
    cloud_only_id = db.add_node(parent_id=top_id, sync_flags=SyncFlag.UPLOAD)
    db.add_synced_item(
        node_id=cloud_only_id,
        cl_item=CloudItem(node_id=cloud_only_id, cl_id="c-only", cl_name="only.txt", cl_type=CloudItemType.BLOB.value),
    )

    cfg = YagdsConfig(
        folders={"Unmapped/Mapped": local_top},
        folder_modes={"Unmapped/Mapped": "download-only"},
    )
    asyncio.run(ctx.reconcile_config_folders(cfg))

    assert db.get_node(top_id).sync_flags == (SyncFlag.DOWNLOAD | SyncFlag.EXT)
    assert db.get_node(tracked_id).sync_flags == SyncFlag.DOWNLOAD
    assert db.get_node(cloud_only_id).sync_flags == SyncFlag.DOWNLOAD
    assert db.get_node(detached_id).sync_flags == SyncFlag.UNSYNCED
    assert os.path.isfile(local_top / "a.txt")
