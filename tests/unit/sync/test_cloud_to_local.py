"""Recoverable failures during cloud-to-local downloads."""

import asyncio
import errno
import hashlib
import os
from contextlib import contextmanager
from dataclasses import replace
from unittest.mock import Mock

import pytest

from yagds.core.models import CloudItem, CloudItemType, CloudModify, CloudResource, SyncFlag
from yagds.drive import client
from yagds.sync import cloud_to_local
from yagds.sync.errors import INSUFFICIENT_LOCAL_SPACE, LOCAL_PERMISSION

from .test_engine_and_conflicts import _works_done
from .helpers import add_synced_file


class TestDownloadRecovery:
    @pytest.mark.parametrize("replace", [False, True], ids=["new", "replacement"])
    def test_disk_full_download_retry(self, make_ctx, monkeypatch, replace):
        ctx, db, folder, _, top = make_ctx(SyncFlag.SYNCED)
        dest = folder / "report.txt"
        old = b"previous version"
        data = b"updated content from Drive"
        checksum = hashlib.md5(data).hexdigest()
        metadata = dict(cl_id="report", cl_name=dest.name, cl_type=CloudItemType.BLOB.value,
                        cl_mtime=1700000000.0, cl_size=len(data), cl_checksum=checksum)
        if replace:
            nid = add_synced_file(db, top, folder, dest.name, old, "report", SyncFlag.SYNCED)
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

    def test_access_failure_pauses_only_affected_file(self, make_ctx, monkeypatch):
        ctx, db, folder, parent, top = make_ctx(SyncFlag.SYNCED)
        sibling = folder.parent / "sibling"
        sibling.mkdir()
        second = db.add_node(parent_id=parent, sync_flags=SyncFlag.SYNCED | SyncFlag.EXT)
        db.add_synced_item(second, fs_item=replace(db.get_fs_item(top), node_id=second, fs_name=str(sibling)),
                           cl_item=replace(db.get_cl_item(top), node_id=second, cl_id="second", cl_name="Sibling"))
        data = b"updated on Drive"
        checksum = hashlib.md5(data).hexdigest()

        def add_file(directory, mapping, name):
            nid = add_synced_file(db, mapping, directory, name, b"original", name, SyncFlag.SYNCED)
            drive_parent = db.get_cl_item(mapping).cl_id
            db.save_cl_resource(CloudResource(
                cl_id=name, cl_name=name, cl_type=CloudItemType.BLOB.value,
                cl_mtime=1700000000.0, cl_size=len(data), cl_checksum=checksum,
                props={"id": name, "name": name, "md5Checksum": checksum, "parents": [drive_parent]},
            ), parent_ids=[drive_parent])
            return nid

        failed = add_file(folder, top, "private")
        other = add_file(folder, top, "other")
        healthy = add_file(sibling, second, "healthy")
        transport = client.MockTransport(handler=lambda *args: (200, {"content-length": str(len(data))}, data))
        ctx.client = client.GDClient(access_token="test", transport=transport)

        (folder / "private").chmod(0o640)
        (folder / "other").chmod(0o600)
        (sibling / "healthy").chmod(0o600)
        original_chmod = os.fchmod

        def denied(fd, mode):
            if mode == 0o640:
                raise PermissionError(errno.EPERM, "Operation not permitted")
            original_chmod(fd, mode)

        async def exercise():
            assert ctx.mount_top(top, scan=False)
            assert ctx.mount_top(second, scan=False)
            with monkeypatch.context() as patch:
                patch.setattr(os, "fchmod", denied)
                for nid in (failed, other, healthy):
                    ctx.get_changer_work(nid).new_op(CloudModify())
                await _works_done(ctx, backstop=5)
            notice, = db.list_notices()
            assert notice.error_type == LOCAL_PERMISSION and notice.node_id == failed
            assert "RETRY" in notice.options
            assert ctx.drive_write_ok(other)
            assert (folder / "other").read_bytes() == data
            assert (sibling / "healthy").read_bytes() == data
            assert (folder / "private").read_bytes() == b"original"
            db.dismiss_notice(notice.notice_id)
            assert ctx.retry_work_notice(notice)
            await _works_done(ctx, backstop=5)
            assert (folder / "private").read_bytes() == data
            assert not db.list_notices()

        asyncio.run(exercise())
