"""Upload protocols: simple (media), multipart, and resumable sessions.

Resumable protocol, per the Drive "Upload file data" guide:

* POST/PATCH .../upload/drive/v3/files[/{id}]?uploadType=resumable with
  optional JSON metadata and X-Upload-Content-Type / X-Upload-Content-Length
  -> 200, empty body, Location: session URI.
* PUT <session URI> with Content-Range: bytes a-b/total (or /* when the total
  is unknown) -> 308 Resume Incomplete with Range: bytes=0-N (no Range
  header if nothing has been received), or 200/201 with the file resource
  once the final byte arrives.
* PUT <session URI> with an empty body and Content-Range: bytes */total
  (or */*) is a status query.
* An expired session answers 404.
"""

from __future__ import annotations

import re
import threading
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from . import errors as E
from .errors import ApiError
from .state import CREATE_WRITABLE, UPDATE_WRITABLE, FileObj, Store

CHUNK_GRANULARITY = 256 * 1024

_RANGE_RE = re.compile(r"^bytes (\d+)-(\d+)/(\d+|\*)$")
_STATUS_RE = re.compile(r"^bytes \*/(\d+|\*)$")


@dataclass
class UploadSession:
    id: str
    email: str
    kind: str  # "create" or "update"
    file_id: Optional[str]
    meta: Dict[str, Any]
    supports_all: bool
    add_parents: Optional[List[str]]
    remove_parents: Optional[List[str]]
    content_type: Optional[str]
    declared_length: Optional[int]
    created: float
    fields: Optional[str]
    query: str
    data: bytearray = field(default_factory=bytearray)
    total: Optional[int] = None
    completed_file: Optional[str] = None
    expired: bool = False
    puts: int = 0


class UploadManager:
    def __init__(self, store: Store) -> None:
        self.store = store
        self.lock = threading.RLock()
        self.sessions: Dict[str, UploadSession] = {}

    # -- initiation -------------------------------------------------------------

    def initiate(
        self,
        email: str,
        kind: str,
        file_id: Optional[str],
        meta: Dict[str, Any],
        supports_all: bool,
        add_parents: Optional[List[str]],
        remove_parents: Optional[List[str]],
        headers: Dict[str, str],
        fields: Optional[str],
        query: str,
    ) -> UploadSession:
        st = self.store
        with st.lock:
            # Validate up front, like Drive does when the session is created.
            st._check_body(meta, CREATE_WRITABLE if kind == "create" else UPDATE_WRITABLE, for_update=kind == "update")
            if kind == "create":
                parents = meta.get("parents") or ["root"]
                if len(parents) > 1:
                    raise ApiError(403, "cannotAddParent", "Increasing the number of parents is not allowed.")
                st._parent_for_create(email, parents[0], supports_all)
            else:
                f = st.resolve(email, file_id or "", supports_all)
                if not st.capabilities(email, f).get("canModifyContent"):
                    raise E.insufficient_permissions(f.id)
            declared = headers.get("x-upload-content-length")
            dlen = None
            if declared is not None:
                try:
                    dlen = int(declared)
                    if dlen < 0:
                        raise ValueError
                except ValueError:
                    raise E.bad_request("Invalid X-Upload-Content-Length header.")
            sid = "ABPtcPp" + st._rand(90)
            s = UploadSession(
                id=sid, email=email, kind=kind, file_id=file_id, meta=dict(meta),
                supports_all=supports_all, add_parents=add_parents, remove_parents=remove_parents,
                content_type=headers.get("x-upload-content-type"), declared_length=dlen,
                created=st.clock.now(), fields=fields, query=query, total=dlen,
            )
        with self.lock:
            self.sessions[sid] = s
        return s

    def expire_all(self) -> None:
        with self.lock:
            for s in self.sessions.values():
                s.expired = True

    def get(self, sid: Optional[str]) -> UploadSession:
        with self.lock:
            s = self.sessions.get(sid or "")
            if s is None:
                raise ApiError(404, "notFound", "Upload session not found.")
            if s.expired or self.store.clock.now() - s.created > self.store.options.upload_session_ttl:
                s.expired = True
                raise ApiError(404, "notFound", "Upload session has expired.")
            return s

    # -- chunk PUTs -----------------------------------------------------------------

    def put(
        self, sid: Optional[str], content_range: Optional[str], body: bytes, short_ack: bool = False
    ) -> Tuple[int, Dict[str, str], Optional[FileObj], Optional[UploadSession]]:
        """Returns (status, headers, finished file or None, session)."""
        with self.lock:
            s = self.get(sid)
            s.puts += 1
            if s.completed_file is not None:
                f = self.store.files.get(s.completed_file)
                return self._done_status(s), {}, f, s
            if content_range is None:
                # Whole content in a single request.
                if s.declared_length is not None and len(body) != s.declared_length:
                    raise E.bad_request("Upload length does not match X-Upload-Content-Length.")
                s.data = bytearray(body)
                s.total = len(body)
                return self._finish(s)
            cr = content_range.strip()
            m = _STATUS_RE.match(cr)
            if m:
                if body:
                    raise E.bad_request("Content-Range 'bytes */N' must have an empty body.")
                tot = m.group(1)
                if tot != "*":
                    total = int(tot)
                    if s.total is not None and total != s.total:
                        raise E.bad_request("Content-Range total does not match the upload length.")
                    if total < len(s.data):
                        raise E.bad_request("Content-Range total is smaller than the bytes received.")
                    s.total = total
                    if len(s.data) == total:
                        return self._finish(s)
                return self._incomplete(s)
            m = _RANGE_RE.match(cr)
            if not m:
                raise E.bad_request(f"Failed to parse Content-Range header: {content_range}")
            start, end, tot = int(m.group(1)), int(m.group(2)), m.group(3)
            if end < start or end - start + 1 != len(body):
                raise E.bad_request("Content-Range does not match the request body length.")
            if tot != "*":
                total = int(tot)
                if s.total is not None and total != s.total:
                    raise E.bad_request("Content-Range total does not match the upload length.")
                if end >= total:
                    raise E.bad_request("Content-Range end is past the total length.")
                s.total = total
            received = len(s.data)
            if start > received:
                raise E.bad_request(
                    f"Content-Range starts at {start} but the server has {received} bytes; "
                    "resume from the offset in the last Range header."
                )
            final = s.total is not None and end + 1 == s.total
            if not final and self.store.options.strict_chunk_multiple and len(body) % CHUNK_GRANULARITY:
                raise E.bad_request(
                    "Invalid chunk size: chunks other than the last must be a multiple of 256 KiB."
                )
            # Overlap with bytes already received is discarded.
            s.data.extend(body[received - start:])
            if final and len(s.data) == s.total and not short_ack:
                return self._finish(s)
            if short_ack and len(s.data) > 0:
                keep = (len(s.data) - 1) // CHUNK_GRANULARITY * CHUNK_GRANULARITY
                del s.data[keep:]
            return self._incomplete(s)

    def persist_partial(self, sid: Optional[str], content_range: Optional[str], data: bytes) -> None:
        """Keep part of a chunk whose connection was dropped (fault injection)."""
        with self.lock:
            s = self.sessions.get(sid or "")
            if s is None or not content_range:
                return
            m = _RANGE_RE.match(content_range.strip())
            if m and int(m.group(1)) == len(s.data):
                s.data.extend(data)

    def _incomplete(self, s: UploadSession) -> Tuple[int, Dict[str, str], None, UploadSession]:
        headers = {}
        if s.data:
            headers["Range"] = f"bytes=0-{len(s.data) - 1}"
        return 308, headers, None, s

    def _done_status(self, s: UploadSession) -> int:
        if s.kind == "update":
            return 200
        return self.store.options.upload_complete_status

    def _finish(self, s: UploadSession) -> Tuple[int, Dict[str, str], FileObj, UploadSession]:
        st = self.store
        data = bytes(s.data)
        if s.kind == "create":
            f = st.create(s.email, s.meta, content=data, media_mime=s.content_type, supports_all=s.supports_all)
        else:
            f = st.update(
                s.email, s.file_id or "", s.meta, add_parents=s.add_parents,
                remove_parents=s.remove_parents, content=data, media_mime=s.content_type,
                supports_all=s.supports_all,
            )
        s.completed_file = f.id
        return self._done_status(s), {}, f, s


# ---------------------------------------------------------------------------
# multipart/related
# ---------------------------------------------------------------------------


def parse_multipart(content_type: str, body: bytes) -> Tuple[Dict[str, Any], bytes, Optional[str]]:
    """Parse a multipart/related upload body into (metadata, media, media type)."""
    import json

    m = re.search(r'boundary="?([^";]+)"?', content_type or "")
    if not content_type.lower().startswith("multipart/related") or not m:
        raise E.bad_request("Multipart upload requires Content-Type multipart/related with a boundary.")
    boundary = m.group(1).encode()
    delim = b"--" + boundary
    parts = body.split(delim)
    if len(parts) < 3 or not parts[-1].startswith(b"--"):
        raise E.bad_request("Malformed multipart body.")
    real = []
    for raw in parts[1:-1]:
        if raw.startswith(b"\r\n"):
            raw = raw[2:]
        elif raw.startswith(b"\n"):
            raw = raw[1:]
        if raw.endswith(b"\r\n"):
            raw = raw[:-2]
        elif raw.endswith(b"\n"):
            raw = raw[:-1]
        sep = raw.find(b"\r\n\r\n")
        sep_len = 4
        if sep < 0:
            sep = raw.find(b"\n\n")
            sep_len = 2
        if sep < 0:
            raise E.bad_request("Malformed multipart part.")
        head = raw[:sep].decode("latin-1")
        hdrs = {}
        for line in head.splitlines():
            if ":" in line:
                k, v = line.split(":", 1)
                hdrs[k.strip().lower()] = v.strip()
        real.append((hdrs, raw[sep + sep_len:]))
    if len(real) != 2:
        raise E.bad_request("Multipart upload must have exactly two parts: metadata and media.")
    (h1, b1), (h2, b2) = real
    if not h1.get("content-type", "").lower().startswith("application/json"):
        raise E.bad_request("The first multipart part must be application/json metadata.")
    try:
        meta = json.loads(b1.decode("utf-8") or "{}")
    except (ValueError, UnicodeDecodeError):
        raise E.bad_request("Invalid JSON in multipart metadata part.")
    if h2.get("content-transfer-encoding", "").lower() == "base64":
        import base64

        b2 = base64.b64decode(b2)
    return meta, b2, h2.get("content-type")
