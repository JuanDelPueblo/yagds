"""A full disk must leave downloads safe to retry from the error notice."""

import asyncio
import errno
import hashlib
from contextlib import contextmanager
from unittest.mock import Mock

import pytest

from yagds.core.models import CloudItem, CloudItemType, CloudModify, CloudResource, SyncFlag
from yagds.drive import client
from yagds.sync import cloud_to_local
from yagds.sync.errors import INSUFFICIENT_LOCAL_SPACE

from .test_engine_and_conflicts import _works_done
from .test_oneway_modes import _add_synced_file


@pytest.mark.parametrize("replace", [False, True], ids=["new", "replacement"])
def test_disk_full_download_retry(make_ctx, monkeypatch, replace):
    ctx, db, folder, _, top = make_ctx(SyncFlag.SYNCED)
    dest = folder / "report.txt"
    old = b"previous version"
    data = b"updated content from Drive"
    checksum = hashlib.md5(data).hexdigest()
    metadata = dict(cl_id="report", cl_name=dest.name, cl_type=CloudItemType.BLOB.value,
                    cl_mtime=1700000000.0, cl_size=len(data), cl_checksum=checksum)
    if replace:
        nid = _add_synced_file(db, top, folder, dest.name, old, "report", SyncFlag.SYNCED)
    else:
        nid = db.add_node(parent_id=top, sync_flags=SyncFlag.SYNCED)
        db.add_synced_item(node_id=nid, cl_item=CloudItem(node_id=nid, **metadata))
    db.save_cl_resource(CloudResource(**metadata, props={
        "id": "report", "name": dest.name, "md5Checksum": checksum, "parents": ["top-id"],
    }), parent_ids=["top-id"])
    before = db.get_fs_item(nid), db.get_cl_item(nid)
    requests = []

    def handler(method, url, headers, body):
        requests.append((method, url))
        return 200, {"content-length": str(len(data))}, data

    transport = client.MockTransport(handler=handler)
    ctx.client = client.GDClient(access_token="test", transport=transport)
    trash = Mock(side_effect=AssertionError("unexpected local trash"))
    monkeypatch.setattr(cloud_to_local, "remove_local_item", trash)
    monkeypatch.setattr(cloud_to_local, "move_to_trash", trash)
    failures = []

    @contextmanager
    def full_disk(path, mode, **kwargs):
        with open(path, mode, **kwargs) as stream:
            def write(chunk):
                stream.write(chunk[:4])
                stream.flush()
                failures.append((path, chunk))
                raise OSError(errno.ENOSPC, "No space left on device")

            yield Mock(write=write)

    async def exercise():
        with monkeypatch.context() as patch:
            patch.setattr(client, "open", full_disk, raising=False)
            if replace:
                ctx.get_changer_work(nid).new_op(CloudModify())
            else:
                ctx.post_cloud_add(nid)
            await _works_done(ctx)
        (fragment, chunk), = failures
        assert chunk == data
        assert fragment != dest and not fragment.exists()
        notice, = db.list_notices()
        assert notice.error_type == INSUFFICIENT_LOCAL_SPACE
        assert (db.get_fs_item(nid), db.get_cl_item(nid)) == before
        if replace:
            assert dest.read_bytes() == old
        else:
            assert not dest.exists()

        db.dismiss_notice(notice.notice_id)
        assert ctx.retry_work_notice(notice)
        await _works_done(ctx)
        assert not db.list_notices()
        assert hashlib.md5(dest.read_bytes()).hexdigest() == checksum
        assert db.get_cl_item(nid).cl_checksum == checksum
        assert db.get_fs_item(nid).fs_size == len(data)
        assert list(folder.iterdir()) == [dest]
        assert len(requests) == 2
        assert all(method == "GET" and "alt=media" in url for method, url in requests)
        trash.assert_not_called()

    asyncio.run(exercise())
