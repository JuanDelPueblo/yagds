"""Recovery after failed local verification and interrupted Drive operations."""

import asyncio
import hashlib
import os
from datetime import datetime, timezone
from unittest.mock import AsyncMock, Mock

import pytest

from yagds.core.config import MIME_GOOGLE_DOC, MIME_GOOGLE_FOLDER
from yagds.core.models import (
    Account, CloudDelete, CloudItem, CloudItemType, ConflictCase, FSFlag, FSItem,
    FSItemType, SpecialRootID, SyncFlag,
)
from yagds.drive.client import GDClient, NetworkError
from yagds.drive.poller import resource_from_file
from yagds.sync.engine import SyncEngine
from yagds.sync.fsops import fs_ino
from yagds.sync.gdlink_add import add_link_file, copy_pending
from yagds.sync.gdocs import read_link_file


@pytest.fixture
def account(tmp_path):
    engine = SyncEngine(config_dir=tmp_path / "config")
    ctx = engine.add_account_context(Account(id="test"), client=Mock(spec=GDClient))
    ctx.started = True
    root = SpecialRootID.MAIN.value
    ctx.db.add_synced_item(node_id=root, cl_item=CloudItem(root, "root", "My Drive", CloudItemType.FOLDER.value))
    try:
        yield engine, ctx
    finally:
        for base in list(ctx.fswatcher._base_paths):
            ctx.fswatcher.remove_synced_root(base)
        ctx.fswatcher.binding.close()
        ctx.db.close()
        engine.settings_db.close()


def mapping(ctx, path):
    path.mkdir()
    top = ctx.db.add_node(SpecialRootID.MAIN.value, SyncFlag.SYNCED | SyncFlag.EXT)
    ctx.record_cloud_write(top, {"id": path.name, "name": path.name, "parents": ["root"],
                                 "mimeType": MIME_GOOGLE_FOLDER})
    ctx.db.add_synced_item(node_id=top, fs_item=FSItem(
        top, str(path), FSItemType.DIR.value, fs_ino=fs_ino(path.stat()), fs_flags=FSFlag.TOP))
    ctx.mark_listed(path.name)
    assert ctx.fswatcher.add_synced_root(path, top)
    return top


def tracked_file(ctx, parent, path):
    path.write_bytes(b"saved")
    nid = ctx.db.add_node(parent, SyncFlag.SYNCED)
    ctx.record_cloud_write(nid, {"id": path.name, "name": path.name, "parents": [ctx.cloud_id_of(parent)],
                                 "size": 5, "md5Checksum": hashlib.md5(b"saved").hexdigest()})
    ctx.record_fs(nid, path.name, FSItemType.REG, path.stat())
    return nid


def test_id_mapping_uses_cloud_ancestry(account, tmp_path):
    _, ctx = account
    top = mapping(ctx, tmp_path / "docs")
    assert ctx.resolve_drive_folder("id:docs") == top
    outside = ctx.db.add_node(SpecialRootID.SHARED.value)
    ctx.db.add_synced_item(node_id=outside, cl_item=CloudItem(outside, "other", "Other", CloudItemType.FOLDER.value))
    assert ctx.resolve_drive_folder("id:other") is None
    assert [n.error_type for n in ctx.db.list_notices()] == ["CONFIG_ERROR"]


def test_unreadable_edit_survives_cloud_delete_and_retry(account, tmp_path):
    engine, ctx = account
    path = tmp_path / "docs" / "file"
    nid = tracked_file(ctx, mapping(ctx, path.parent), path)
    st = path.stat()
    path.write_bytes(b"edits")
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))
    path.chmod(0)
    ctx.client.get_file.return_value = {"id": path.name, "trashed": True}
    ctx.backoff_sleep = AsyncMock(return_value=False)

    async def run():
        work = ctx.get_changer_work(nid).new_op(CloudDelete())
        await work._task
        notice, = ctx.db.list_notices()
        assert notice.error_type == "LOCAL_PERMISSION" and "RETRY" in notice.options
        assert path.exists() and ctx.db.get_cl_item(nid)
        path.chmod(0o600)
        assert engine.retry_notice(notice.notice_id)
        await ctx.changer_works[nid].get_sub_work_by(CloudDelete)._task
        assert ctx.db.get_conflict(nid).case == ConflictCase.LOCAL_EDIT_CLOUD_DELETE
        assert path.read_bytes() == b"edits"
        assert ctx.db.get_notice(notice.notice_id) is None

    asyncio.run(run())


def test_second_listing_failure_preserves_unprocessed_children(account, tmp_path, monkeypatch):
    _, ctx = account
    folder = tmp_path / "docs" / "sub"
    top = mapping(ctx, folder.parent)
    folder.mkdir()
    nid = ctx.db.add_node(top, SyncFlag.SYNCED)
    ctx.db.add_synced_item(node_id=nid, cl_item=CloudItem(nid, "sub", "sub", CloudItemType.FOLDER.value))
    ctx.record_fs(nid, folder.name, FSItemType.DIR, folder.stat())
    child = tracked_file(ctx, nid, folder / "tracked")
    (folder / "untracked").write_bytes(b"new")
    scandir = os.scandir
    calls = 0

    def fail_second(path):
        nonlocal calls
        if path == folder:
            calls += 1
            if calls == 2:
                raise PermissionError("cannot list folder")
        return scandir(path)

    monkeypatch.setattr(os, "scandir", fail_second)
    result = ctx.apply_cloud_delete(nid, folder)
    assert result.failed == [folder]
    assert ctx.db.get_cl_item(nid) and ctx.db.get_fs_item(child)
    assert (folder / "tracked").read_bytes() == b"saved"
    assert (folder / "untracked").read_bytes() == b"new"
    assert not ctx.apply_cloud_delete(nid, folder).failed
    assert not (folder / "tracked").exists()
    assert (folder / "untracked").read_bytes() == b"new"


@pytest.mark.parametrize("trigger", ["reapply", "sync-now", "retry"])
def test_replay_only_refreshes_live_mappings(account, tmp_path, trigger):
    engine, ctx = account
    live = tmp_path / "live"
    top = mapping(ctx, live)
    tracked_file(ctx, top, live / "old")
    ctx.db.save_cl_resource(resource_from_file({"id": "old", "name": "renamed", "size": 5,
                                               "md5Checksum": hashlib.md5(b"saved").hexdigest()}),
                            parent_ids=["live"])
    pending = ctx.db.add_node(top, SyncFlag.SYNCED)
    ctx.record_cloud_write(pending, {"id": "new", "name": "new", "parents": ["live"],
                                     "mimeType": MIME_GOOGLE_FOLDER})
    ctx.mark_listed("new")
    for name in ("missing", "empty"):
        base = tmp_path / name
        guarded = mapping(ctx, base)
        old = base / f"old-{name}"
        tracked_file(ctx, guarded, old)
        old.unlink()
        if name == "missing":
            base.rmdir()

    async def run():
        if trigger == "retry":
            # After restart the notice survives, but the original work is gone.
            ctx.add_notice_once("SYNC_ERROR", "Interrupted download", live / "new", pending, options=["RETRY"])
            notice, = ctx.db.list_notices()
            assert engine.retry_notice(notice.notice_id)
        elif trigger == "sync-now":
            engine.sync_now()
        else:
            await ctx.reapply_pending()
        async with asyncio.timeout(5):
            while not (live / "new").is_dir() or ctx.pending_works():
                await asyncio.sleep(0.01)

    asyncio.run(run())
    assert ctx.db.get_fs_item(pending)
    assert (live / "renamed").read_bytes() == b"saved"
    assert not (tmp_path / "missing").exists()
    assert not list((tmp_path / "empty").iterdir())
    assert {n.error_type for n in ctx.db.list_notices()} == {"MISSING_ORIGIN", "TOP_FOLDER_CONTENT_DELETION"}
    assert not ctx.root_path.exists()
    ctx.client.trash_file.assert_not_called()


def test_replay_defers_a_halted_mapping_update_only_once(account, tmp_path):
    _, ctx = account
    live = tmp_path / "live"
    tracked_file(ctx, mapping(ctx, live), live / "active")
    missing = tmp_path / "missing"
    node = tracked_file(ctx, mapping(ctx, missing), missing / "original")
    missing.rename(tmp_path / "away")
    ctx.db.save_cl_resource(resource_from_file({"id": "original", "name": "changed", "size": 5,
                                               "md5Checksum": hashlib.md5(b"saved").hexdigest()}),
                            parent_ids=["missing"])

    async def run():
        await ctx.reapply_pending()
        await ctx.reapply_pending()
        assert [u.node_id for u in ctx.handle_cloud_updates.deferred] == [node]
        assert (tmp_path / "away" / "original").read_bytes() == b"saved"

    asyncio.run(run())


def test_lost_copy_response_then_failed_search_retries_search(account, tmp_path):
    _, ctx = account
    path = tmp_path / "docs" / "Copy.gddoc"
    top = mapping(ctx, path.parent)
    path.write_text('{"file_id":"original"}')
    ctx.client.get_file.return_value = {"id": "original", "parents": ["elsewhere"]}
    copies = []

    async def copy(fid, **kwargs):
        copies.append({"id": "copy", "name": kwargs["name"], "parents": ["docs"],
                       "mimeType": MIME_GOOGLE_DOC, "createdTime": datetime.now(timezone.utc).isoformat()})
        raise NetworkError("lost response")

    ctx.client.copy_file.side_effect = copy
    ctx.client.list_all_files.side_effect = [NetworkError("lookup failed"), copies]

    async def run():
        for error in ("lost response", "lookup failed"):
            with pytest.raises(NetworkError, match=error):
                await add_link_file(ctx, top, "docs", path.name, path)
            assert copy_pending(ctx, top, path.name)
        await add_link_file(ctx, top, "docs", path.name, path)

    asyncio.run(run())
    assert len(copies) == 1
    assert ctx.client.list_all_files.await_count == 2
    assert not copy_pending(ctx, top, path.name)
    assert read_link_file(path)["file_id"] == "copy"
