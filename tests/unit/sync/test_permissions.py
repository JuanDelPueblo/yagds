import errno
import os
import shutil
import stat
import subprocess

import pytest

from yagds.drive.client import LocalFileModifiedError
from yagds.sync.permissions import AccessPreservationError, replace_preserving_access


@pytest.fixture
def files(tmp_path):
    src, dst = tmp_path / "download", tmp_path / "existing"
    dst.write_bytes(b"old")
    mask = os.umask(0o077)
    try:
        src.write_bytes(b"new")
    finally:
        os.umask(mask)
    return src, dst


class TestReplacementPermissions:
    @pytest.mark.parametrize("mode", [0o660, 0o600, 0o755, 0o4755])
    def test_replace(self, files, mode):
        src, dst = files
        if mode == 0o600:
            src.chmod(0o644)
        dst.chmod(mode)
        before = dst.stat()
        result = replace_preserving_access(src, dst, before)
        assert dst.read_bytes() == b"new"
        assert dst.stat().st_ino == result.st_ino
        assert (result.st_uid, result.st_gid) == (before.st_uid, before.st_gid)
        assert stat.S_IMODE(dst.stat().st_mode) == mode & 0o777

    @pytest.mark.parametrize("extended", [True, False])
    def test_named_access_and_mask(self, files, extended):
        src, dst = files
        if not shutil.which("setfacl") or not shutil.which("getfacl"):
            pytest.skip("Requires Linux ACL tools")
        try:
            os.getxattr(dst, "system.posix_acl_access")
        except OSError as exc:
            if exc.errno == errno.ENOTSUP:
                pytest.skip("Filesystem lacks access ACL support")
            assert exc.errno == errno.ENODATA

        def access():
            return subprocess.check_output(["getfacl", "-cne", dst])

        subprocess.run(["setfacl", "-m", "u:12345:rwx,g:12346:rw-,m::r--",
                        dst if extended else src], check=True)
        expected = access()
        replace_preserving_access(src, dst, dst.stat())
        assert dst.read_bytes() == b"new"
        assert access() == expected

    @pytest.mark.parametrize("fail", [True, False])
    def test_metadata_failure(self, files, monkeypatch, fail):
        src, dst = files
        dst.chmod(0o660)

        def chmod(fd, mode):
            if fail:
                raise PermissionError(errno.EPERM, "Operation not permitted")

        monkeypatch.setattr(os, "fchmod", chmod)
        with pytest.raises(OSError, match="Check owner"):
            replace_preserving_access(src, dst, dst.stat())
        assert dst.read_bytes() == b"old"
        assert stat.S_IMODE(dst.stat().st_mode) == 0o660

    def test_permission_change(self, files):
        src, dst = files
        dst.chmod(0o660)
        before = dst.stat()
        dst.chmod(0o600)
        with pytest.raises(LocalFileModifiedError):
            replace_preserving_access(src, dst, before)
        assert dst.read_bytes() == b"old"
        assert stat.S_IMODE(dst.stat().st_mode) == 0o600

    @pytest.mark.parametrize("index", [0, 1])
    def test_symlink_substitution(self, files, index):
        src, dst = files
        before = dst.stat()
        target = dst.parent / "target"
        files[index].rename(target)
        files[index].symlink_to(target)
        original = target.stat()
        with pytest.raises((LocalFileModifiedError, OSError)):
            replace_preserving_access(src, dst, before)
        assert files[index].is_symlink()
        assert target.stat().st_ctime_ns == original.st_ctime_ns
        assert dst.read_bytes() == b"old"

    @pytest.mark.parametrize("failure", [None, "denied", "ignored"])
    def test_user_attributes(self, files, monkeypatch, failure):
        src, dst = files
        attrs = {"user.DOSATTRIB": b"0x2\x00\xff", "user.empty": b""}
        try:
            for name, value in attrs.items():
                os.setxattr(dst, name, value)
            os.setxattr(src, "user.stale", b"fragment")
        except OSError as exc:
            if exc.errno == errno.ENOTSUP:
                pytest.skip("Filesystem lacks user attributes")
            raise
        if failure:
            def refuse(fd, name, value):
                if failure == "denied":
                    raise PermissionError(errno.EPERM, "Access denied")

            monkeypatch.setattr(os, "setxattr", refuse)
            with pytest.raises(OSError, match="extended attributes"):
                replace_preserving_access(src, dst, dst.stat())
            assert dst.read_bytes() == b"old"
        else:
            replace_preserving_access(src, dst, dst.stat())
            assert dst.read_bytes() == b"new"
        assert {n: os.getxattr(dst, n) for n in os.listxattr(dst) if n.startswith("user.")} == attrs

    def test_foreign_owner_cannot_be_assigned(self, files, monkeypatch):
        src, dst = files
        original = dst.stat()
        # Simulate a shared file owned by another user without running as root.
        from types import SimpleNamespace

        expected = SimpleNamespace(**{name: getattr(original, name) for name in
                                     ("st_dev", "st_ino", "st_mtime_ns", "st_size", "st_ctime_ns",
                                      "st_mode", "st_gid")}, st_uid=original.st_uid + 1)
        attempted = []

        def deny(fd, uid, gid):
            attempted.append((uid, gid))
            raise PermissionError(errno.EPERM, "Operation not permitted")

        monkeypatch.setattr(os, "fchown", deny)
        with pytest.raises(AccessPreservationError):
            replace_preserving_access(src, dst, expected)
        assert attempted == [(expected.st_uid, original.st_gid)]
        assert dst.read_bytes() == b"old"
        assert dst.stat().st_ino == original.st_ino
