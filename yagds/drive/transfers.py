"""Transfer helpers shared by the Drive client and the sync works.

Download fragments: remote content streams to a hidden
sibling of the target named

    .~<cl_id>-<part>.yagdsdl

where <part> is the last 6 characters of the cloud checksum, or of
str(cl_mtime) for items with no checksum (Google Docs). The suffix is
yagds's own. The part ties a fragment to one
cloud content version: a download resumes only the fragment of the version
it is fetching, and a fragment whose part no longer matches the cloud item
is stale.
"""

from __future__ import annotations

import logging
import os
import threading
from collections import OrderedDict
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple


logger = logging.getLogger(__name__)

DL_TEMP_PREFIX = ".~"
DL_TEMP_SUFFIX = ".yagdsdl"
DL_PART_LEN = 6


def dl_temp_part(checksum: Optional[str], mtime: Optional[float]) -> str:
    """The version part of a fragment name: last 6 of the checksum, else of str(mtime)."""
    if checksum:
        return str(checksum)[-DL_PART_LEN:]
    return str(float(mtime or 0.0))[-DL_PART_LEN:]


def dl_temp_name(cl_id: str, checksum: Optional[str], mtime: Optional[float]) -> str:
    return f"{DL_TEMP_PREFIX}{cl_id}-{dl_temp_part(checksum, mtime)}{DL_TEMP_SUFFIX}"


def parse_dl_temp_name(name: str) -> Optional[Tuple[str, str]]:
    """(cl_id, part) of a fragment name, or None if it is not one.

    Drop the extension and the leading ".~", then split
    once on the last "-" (Drive ids may contain "-"; parts never do)."""
    if not name.startswith(DL_TEMP_PREFIX) or not name.endswith(DL_TEMP_SUFFIX):
        return None
    stem = name[len(DL_TEMP_PREFIX):-len(DL_TEMP_SUFFIX)]
    cl_id, sep, part = stem.rpartition("-")
    if not sep or not cl_id or not part:
        return None
    return cl_id, part


def dl_temp_is_current(part: str, checksum: Optional[str], mtime: Optional[float]) -> bool:
    """Whether a fragment's part belongs to the cloud version (checksum, mtime)."""
    if checksum and str(checksum).endswith(part):
        return True
    if mtime is not None and str(float(mtime)).endswith(part):
        return True
    return False


class FragmentIndex:
    """Which download fragments each folder holds, by cloud id, so that
    finding the other versions' fragments of one item does not list
    the whole folder at every download: a first sync of N files into one
    folder lists it once, not N times.

    A folder is listed the first time it is asked about (that finds what an
    earlier run left), then kept up to date with every fragment a download
    names. Only yagds makes fragments, so nothing else adds to a folder
    after it is listed. A name the index holds that is gone from the disk
    costs one failed unlink. A different folder at the same path (another
    inode) is listed again. At most MAX_FOLDERS folders are kept (least
    recently used dropped)."""

    MAX_FOLDERS = 1024

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._folders: "OrderedDict[str, Tuple[Tuple[int, int], Dict[str, Set[str]]]]" = OrderedDict()
        self.listings = 0  # folders listed (tests, logging)

    def others(self, folder: Path, cl_id: str, keep_name: str) -> List[str]:
        """Names of `cl_id`'s fragments in `folder` other than `keep_name`
        (they are forgotten: the caller deletes them). `keep_name` is
        remembered as the fragment about to be written."""
        try:
            st = os.stat(folder)
        except OSError:
            return []
        ident = (st.st_dev, st.st_ino)
        key = str(folder)
        with self._lock:
            entry = self._folders.get(key)
            if entry is None or entry[0] != ident:
                entry = (ident, self._list(folder))
                self._folders[key] = entry
            self._folders.move_to_end(key)
            while len(self._folders) > self.MAX_FOLDERS:
                self._folders.popitem(last=False)
            names = entry[1].setdefault(cl_id, set())
            out = sorted(n for n in names if n != keep_name)
            names.clear()
            names.add(keep_name)
            return out

    def _list(self, folder: Path) -> Dict[str, Set[str]]:
        by_id: Dict[str, Set[str]] = {}
        try:
            entries = list(os.scandir(folder))
        except OSError:
            return by_id
        self.listings += 1
        logger.debug("Listed %s for download fragments: %d entries", folder, len(entries))
        for e in entries:
            parsed = parse_dl_temp_name(e.name)
            if parsed is not None:
                by_id.setdefault(parsed[0], set()).add(e.name)
        return by_id

    def clear(self) -> None:
        with self._lock:
            self._folders.clear()


fragment_index = FragmentIndex()


# Set when the daemon stops (headless.halt_engine), after its works are
# cancelled: a blocking step in the thread pool that checks it gives up
# instead of keeping the process from exiting (md5_guarded between chunks).
# Nothing is decided from a step that gave up.
stopping = threading.Event()


# -- Timeouts and limits --------------
#
# All timeouts are stall timeouts: a request fails when no byte moves for that
# long (httpx read/write/connect timeouts, socket timeouts on the stdlib
# transport), never a cap on a whole transfer.
# 40 s for Drive metadata requests, 80 s for media downloads and upload data,
# 20 s for the raw token / userinfo requests (yagds.auth).

METADATA_TIMEOUT = 40.0
TRANSFER_TIMEOUT = 80.0
FILE_ACCESS_LIMIT = 12  # Supervisor.file_access_limit: transfers in flight per account
# Transport errors a transfer request retries in place before the error goes
# to the work, which waits outside its transfer slot (a stalled or unreachable
# transfer never holds a slot for long).
TRANSFER_NET_RETRIES = 3
# Idle keep-alive connections are kept this long. It must exceed the idle poll
# interval (12 s), or every idle poll pays a new connection and TLS handshake.
KEEPALIVE_EXPIRY = 60.0


def _env_number(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        logger.warning("Ignoring %s=%r: not a number", name, raw)
        return default
    return value if value > 0 else default


def metadata_timeout() -> float:
    """Stall timeout of Drive metadata requests (YAGDS_HTTP_TIMEOUT)."""
    return _env_number("YAGDS_HTTP_TIMEOUT", METADATA_TIMEOUT)


def transfer_timeout() -> float:
    """Stall timeout of media downloads and upload data (YAGDS_TRANSFER_TIMEOUT)."""
    return _env_number("YAGDS_TRANSFER_TIMEOUT", TRANSFER_TIMEOUT)


def file_access_limit() -> int:
    """Transfers in flight at once per account (YAGDS_FILE_ACCESS_LIMIT)."""
    return max(1, int(_env_number("YAGDS_FILE_ACCESS_LIMIT", FILE_ACCESS_LIMIT)))
