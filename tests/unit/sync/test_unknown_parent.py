"""Drive metadata can arrive before the change for its destination folder."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from yagds.core.models import ConflictCase, NodeRemove, NodeUpdate
from yagds.drive.poller import resource_from_file
from yagds.sync.base import LMOVE_PREFIX, RetryLater
from yagds.sync.cloud_to_local import ModifyLocalReg, RemoveLocalItem
from yagds.sync.mapped_listing import MappedListing
from . import test_soak_regressions as soak


@pytest.fixture
def account():
    case = soak.TestSoakRegressions()
    case.setUp()
    try:
        yield case
    finally:
        case.tearDown()


@pytest.mark.anyio
@pytest.mark.parametrize("source", ["download", "listed", "unlisted", "restore"])
@pytest.mark.parametrize("destination", ["cl_docs", "cl_outside"])
@pytest.mark.parametrize("contents", [b"cloud", b"local edit"])
async def test_parent_arrives_after_file(account, source, destination, contents, monkeypatch):
    monkeypatch.setenv("XDG_DATA_HOME", str(account.tmp))
    ctx, db = account.ctx, account.db
    nid, path = account._add_synced_file(local_bytes=contents)
    moved = dict(id="cl_note.txt", name="note.txt", parents=["later"], version="2",
                 mimeType="text/plain", md5Checksum=soak._md5(b"cloud"), size="5")
    account.get_file_response = moved
    seen = []
    ctx.handle_cloud_updates.handle_batch = AsyncMock(side_effect=seen.extend)
    db.set_change_token("root", "old")
    ctx.poller.polling_add("root")
    if source == "download":
        await ctx._on_download_resource_refresh(moved["id"], moved)
    elif source == "restore":
        db.save_cl_resource(resource_from_file(dict(moved, version="1")), parent_ids=["deleted"])
        await ctx.local_delete_ended(99, ["deleted"], SimpleNamespace(cancelled=False))
    else:
        ctx.client.get_start_page_token = AsyncMock(return_value="fresh")
        listed = {moved["id"]: moved} if source == "listed" else {}
        monkeypatch.setattr(MappedListing, "list", AsyncMock(return_value=listed))
        db.list_synced_nodes = Mock(return_value=[(nid, account.docs_id)])
        ctx.get_changer_work = Mock()
        await ctx._on_cloud_resync("root")
        assert db.get_change_token("root") == "fresh"
    assert db.get_cl_parents(moved["id"]) == ["later"]
    assert not seen
    folder = dict(id="later", name="Later", parents=[destination],
                  mimeType="application/vnd.google-apps.folder", version="1")
    ctx.client.list_changes = AsyncMock(side_effect=[
        OSError("offline"), {"changes": [{"file": folder}], "newStartPageToken": "end"},
    ])
    await ctx.poller.poll_changes()
    assert not seen
    assert path.read_bytes() == contents
    await ctx.poller.poll_changes()
    parent = db.get_node_by_cl_id("later")
    if destination == "cl_outside":
        assert [u.node_id for u in seen if isinstance(u, NodeRemove)] == [nid]
        await RemoveLocalItem("delete", nid, ctx).execute()
        if contents == b"cloud":
            assert not path.exists()
            assert (account.tmp / "Trash/files/note.txt").read_bytes() == contents
        else:
            assert path.read_bytes() == contents
            assert db.get_conflict(nid).case == ConflictCase.LOCAL_EDIT_CLOUD_DELETE
        return
    assert any(isinstance(u, NodeUpdate) and u.node_id == nid and u.parent_id == parent.node_id
               for u in seen)
    assert not any(isinstance(u, NodeRemove) for u in seen)


@pytest.mark.anyio
async def test_removal_rechecks_a_restore_after_polling(account):
    ctx = account.ctx
    nid, path = account._add_synced_file()
    work = RemoveLocalItem("delete", nid, ctx)
    restored = dict(id="cl_note.txt", name="note.txt", parents=["first"], version="2",
                    mimeType="text/plain")
    ctx.client.get_file = AsyncMock(side_effect=[
        restored, restored, dict(restored, parents=["second"]),
        restored, dict(restored, parents=["cl_sub"]),
    ])
    ctx.poller.drained_once = AsyncMock(side_effect=[False, True, True])
    ctx.handle_cloud_updates.handle_batch = AsyncMock()
    for _ in range(2):
        with pytest.raises(RetryLater):
            await work.execute()
        assert path.read_bytes() == b"local edit"
        assert account.db.get_conflict(nid) is None
    assert await work._confirm_gone(nid) == "alive"
    updates = ctx.handle_cloud_updates.handle_batch.await_args.args[0]
    assert any(isinstance(u, NodeUpdate) and u.parent_id == account.sub_id for u in updates)


@pytest.mark.anyio
async def test_confirmed_move_allows_edit_before_marker_is_cleared(account):
    ctx, db = account.ctx, account.db
    nid, path = account._add_synced_file(local_bytes=b"cloud")
    db.set_sync_pref(f"{LMOVE_PREFIX}{nid}", {"parent": account.sub_id, "name": "note.txt"})
    edit = dict(id="cl_note.txt", name="note.txt", version="2", mimeType="text/plain",
                md5Checksum=soak._md5(b"cloud bytes"), size="11")
    for parent in ("cl_sub", "cl_docs"):
        db.save_cl_resource(resource_from_file(dict(edit, parents=[parent])), parent_ids=[parent])
        await ModifyLocalReg("download", nid, ctx).execute()
        if parent == "cl_sub":
            assert path.read_bytes() == b"cloud"
            assert not account.requests
    assert path.read_bytes() == b"cloud bytes"
