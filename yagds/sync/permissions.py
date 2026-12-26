"""Preserve Linux file access when installing verified downloads."""

import errno
import os
import stat
from contextlib import contextmanager
from pathlib import Path

from ..drive.client import LocalFileModifiedError

_ACL = "system.posix_acl_access"
_CAPS = "security.capability"


class AccessPreservationError(OSError):
    """The replacement cannot safely inherit the original file's access."""


def _attribute(fd, name):
    try:
        return os.getxattr(fd, name)
    except OSError as exc:
        if exc.errno in (errno.ENODATA, errno.ENOTSUP):
            return None
        raise


def _user_attributes(fd):
    try:
        names = os.listxattr(fd)
    except OSError as exc:
        if exc.errno == errno.ENOTSUP:
            return {}
        raise
    return {name: os.getxattr(fd, name) for name in names if name.startswith("user.")}


@contextmanager
def _regular(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError(errno.EINVAL, "Expected a regular file", str(path))
        yield fd
    finally:
        os.close(fd)


def _version(st):
    return st.st_dev, st.st_ino, st.st_mtime_ns, st.st_size, st.st_ctime_ns


def replace_preserving_access(src: Path, dst: Path, expected: os.stat_result) -> os.stat_result:
    def check_original(current):
        if _version(current) != _version(expected):
            raise LocalFileModifiedError(f"{dst} changed locally during the download")

    check_original(dst.lstat())
    try:
        with _regular(dst) as old, _regular(src) as new:
            check_original(os.fstat(old))
            owner = expected.st_uid, expected.st_gid
            mode = expected.st_mode & 0o777
            acl = _attribute(old, _ACL)
            attributes = _user_attributes(old)
            temp = os.fstat(new)
            if temp.st_nlink != 1:
                raise OSError(errno.EPERM, "Download has multiple links")
            if (temp.st_uid, temp.st_gid) != owner:
                os.fchown(new, *owner)
            # A resumed fragment can already have attributes. Only user metadata
            # belongs to the file; security labels follow the destination policy.
            for name in _user_attributes(new).keys() - attributes.keys():
                os.removexattr(new, name)
            for name, value in attributes.items():
                os.setxattr(new, name, value)
            if _attribute(new, _CAPS) is not None:
                os.removexattr(new, _CAPS)
            if _attribute(new, _ACL) != acl:
                if acl is None:
                    os.removexattr(new, _ACL)
                else:
                    os.setxattr(new, _ACL, acl)
            os.fchmod(new, mode)
            ready = os.fstat(new)
            # Linux stores named entries and their effective permission mask
            # together in the access ACL. Mode bits alone omit named entries.
            if ((ready.st_uid, ready.st_gid) != owner or stat.S_IMODE(ready.st_mode) != mode
                    or _user_attributes(new) != attributes
                    or _attribute(new, _ACL) != acl or _attribute(new, _CAPS) is not None):
                raise OSError(errno.EACCES, "Access verification failed")
    except FileNotFoundError:
        # A local move during the download follows normal reconciliation.
        raise
    except OSError as exc:
        raise AccessPreservationError(
            exc.errno, f"Couldn't replace file. Check owner, permissions and extended attributes. {exc.strerror}", str(dst)
        ) from exc
    if _version(src.lstat()) != _version(ready):
        raise LocalFileModifiedError(f"{src} changed before replacement")
    check_original(dst.lstat())
    os.replace(src, dst)
    return ready
