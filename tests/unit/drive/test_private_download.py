"""Check access while a download is still in its temporary file."""

import asyncio
import errno
import hashlib
import os
import stat

import pytest

from yagds.core.models import CloudItem
from yagds.drive.client import GDClient, LocalFileModifiedError, MockTransport
from yagds.drive.transfers import dl_temp_name

DATA = b"replacement bytes"


@pytest.fixture
def download(tmp_path):
    checksum = hashlib.md5(DATA).hexdigest()
    item = CloudItem(1, "drive", "report", cl_size=len(DATA), cl_checksum=checksum, cl_mtime=1700000000)
    temp = tmp_path / dl_temp_name(item.cl_id, checksum, item.cl_mtime)
    dest = tmp_path / item.cl_name

    def run(handler, **kwargs):
        client = GDClient(access_token="test", transport=MockTransport(handler=handler))
        asyncio.run(client.download_file(item, dest, **kwargs))

    return temp, dest, run


class TestDownloadFragments:
    @pytest.mark.parametrize("private,resume", [(True, False), (True, True), (False, False)])
    def test_fragment_mode_during_write(self, download, private, resume):
        temp, dest, run = download
        if private:
            dest.write_bytes(b"old")
            dest.chmod(0o600)
        if resume:
            temp.write_bytes(DATA[:3])
            temp.chmod(0o644)
        observed = []

        def handler(method, url, headers, body):
            if resume:
                assert headers["Range"] == "bytes=3-"
                assert stat.S_IMODE(temp.stat().st_mode) == 0o600
                return 206, {}, DATA[3:]
            return 200, {}, DATA

        def progress(done, total):
            observed.append(stat.S_IMODE(temp.stat().st_mode))
            if private:
                assert dest.read_bytes() == b"old"

        mask = os.umask(0o022)
        try:
            run(handler, private=private, progress_cb=progress)
        finally:
            os.umask(mask)
        assert observed == [0o600 if private else 0o644]
        assert dest.read_bytes() == DATA
        assert not temp.exists()

    @pytest.mark.parametrize("hardlink", [True, False])
    @pytest.mark.parametrize("when", ["resume", "response", "flush"])
    def test_linked_fragment_cannot_change_another_file(self, download, hardlink, when):
        temp, dest, run = download
        dest.write_bytes(b"original")
        dest.chmod(0o640)
        before = dest.stat()

        def substitute(stage):
            if stage == when:
                temp.unlink(missing_ok=True)
                if hardlink:
                    temp.hardlink_to(dest)
                else:
                    temp.symlink_to(dest)

        def handler(*args):
            substitute("response")
            return 200, {}, DATA

        substitute("resume")
        with pytest.raises((LocalFileModifiedError, OSError)) as error:
            run(handler, private=True, progress_cb=lambda *_: substitute("flush"))
        if isinstance(error.value, OSError):
            assert error.value.errno in (errno.EEXIST, errno.ELOOP)
        assert dest.read_bytes() == b"original"
        assert dest.stat().st_mode == before.st_mode
        assert dest.stat().st_mtime_ns == before.st_mtime_ns
