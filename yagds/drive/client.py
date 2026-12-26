"""Async Google Drive v3 client.

Request policy:
- every URL passes config.guard_url (YAGDS_TEST_MODE=1 refuses non-loopback);
- 401: refresh the access token once (single-flight per client) and retry;
  a rejected refresh token raises ReauthRequiredError and the client stays
  failed until reset_auth() is called;
- 403/429 rate limits: Retry-After or 1.8^n backoff, retried while idempotent;
- 5xx: up to 7 retries for idempotent requests;
- transport errors: idempotent requests wait and retry, others raise;
- 410 is a page-token problem (TokenExpiredError), never an auth problem.

Downloads stream to a temp file in fixed-size chunks with either transport
(httpx or the stdlib fallback); uploads read one chunk at a time from disk.
"""

from __future__ import annotations

import asyncio
import email.utils
import hashlib
import json
import logging
import math
import os
import random
import stat
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Awaitable, Callable, Dict, Iterator, List, Optional, Tuple, Union

from .auth import AuthError, AuthManager, InvalidGrantError
from ..core.config import (
    CHUNK_SIZE,
    LARGE_CHUNK_SIZE,
    MIME_GOOGLE_FOLDER,
    Endpoints,
    get_download_chunk_size,
    get_endpoints,
    get_list_page_size,
    get_timings,
    get_upload_chunk_size,
    guard_url,
    is_google_doc_mime,
)
from ..core.models import CloudItem, CloudItemType
from ..sync.gdocs import link_file_content, link_url
from .transfers import (
    KEEPALIVE_EXPIRY,
    TRANSFER_NET_RETRIES,
    dl_temp_name,
    file_access_limit,
    fragment_index,
    metadata_timeout,
    stopping,
    transfer_timeout,
)

logger = logging.getLogger(__name__)

# Kept for code that imports them; the client itself uses self.endpoints.
DRIVE_API_BASE: str = "https://www.googleapis.com/drive/v3"
DRIVE_UPLOAD_BASE: str = "https://www.googleapis.com/upload/drive/v3"
DEFAULT_TIMEOUT: float = 80.0  # transport default; YAGDS_HTTP_TIMEOUT sets metadata_timeout()
MAX_RETRIES: int = 3
MAX_SERVER_RETRIES: int = 7
MAX_RATE_LIMIT_RETRIES: int = 30

# Fields yagds reads from a file resource (requested on every read and write,
# so a write's response can be stored as the last-synced state).
FILE_FIELDS = (
    "id,name,mimeType,modifiedTime,size,md5Checksum,parents,trashed,explicitlyTrashed,"
    "driveId,capabilities,shortcutDetails,ownedByMe,version,shared,sharedWithMeTime,webViewLink,exportLinks"
)


def rfc3339(ts: float) -> str:
    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def parse_rfc3339(value: Optional[str]) -> Optional[float]:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


# --- Exceptions ---

class GDClientError(Exception):
    """Base exception for Google Drive client operations."""

    def __init__(self, message: str = "", status: Optional[int] = None, reason: Optional[str] = None) -> None:
        super().__init__(message)
        self.status = status
        self.reason = reason


WriteGuard = Callable[[], Optional[Awaitable[None]]]


class WriteRefused(Exception):
    """A write request's guard (the caller's `guard`, asked right before
    every attempt of the request) said no: nothing was sent. Not a Drive
    error: the work that asked stops, and what it was for is decided again
    (sync/base_watch.py `write_guard`)."""


class LocalFileModifiedError(GDClientError):
    """Raised when a local file is modified, resized, or replaced during chunked read."""


class HashStopped(LocalFileModifiedError):
    """md5_guarded gave up because the daemon is stopping: no checksum, and
    nothing is decided (callers take it as a file that changed while read)."""


class RateLimitError(GDClientError):
    """Raised on HTTP 403 rate limit / quota exhaustion or HTTP 429."""

    def __init__(self, message: str, retry_after: Optional[float] = None, status: Optional[int] = None,
                 reason: Optional[str] = None) -> None:
        super().__init__(message, status=status, reason=reason)
        self.retry_after = retry_after


class StorageQuotaError(RateLimitError):
    """The account's Drive storage quota is exhausted."""


class ServerError(GDClientError):
    """Raised on HTTP 5xx transient remote server errors."""

    def __init__(self, message: str, status_code: int = 500, reason: Optional[str] = None) -> None:
        super().__init__(message, status=status_code, reason=reason)
        self.status_code = status_code


class NotFoundError(GDClientError):
    """Raised on HTTP 404 resource not found."""


class BadRequestError(GDClientError):
    """Raised on HTTP 400."""


class PermissionDeniedError(GDClientError):
    """Raised on HTTP 403 that is not a rate limit."""


class TokenExpiredError(GDClientError):
    """HTTP 410: an invalid or expired change page token (never an auth problem)."""


class AuthenticationError(GDClientError):
    """HTTP 401 even after refreshing the access token."""


class ReauthRequiredError(AuthenticationError):
    """The refresh token was rejected; the account must log in again."""


class NetworkError(GDClientError):
    """A transport-level failure (connect, reset, timeout, truncated body)."""


class ChecksumMismatchError(GDClientError):
    """Raised when downloaded file content MD5 does not match cloud metadata."""


class RangeNotSatisfiableError(ChecksumMismatchError):
    """HTTP 416 on a resumed download: the fragment does not fit the cloud
    content. The fragment is deleted and the
    work retries from byte 0 with fresh metadata."""


class AbusiveFileError(PermissionDeniedError):
    """Drive refuses the download of a file it flags as malware or spam, also
    with acknowledgeAbuse=true (only the owner may download it)."""


def _is_abuse_refusal(exc: GDClientError) -> bool:
    return exc.reason == "cannotDownloadAbusiveFile" or "malware or spam" in str(exc)


class UploadSessionExpiredError(GDClientError):
    """Raised when a resumable upload session URI is expired, invalid, or terminated."""


# --- Integrity Reader ---

class AwareChunkedReader:
    """
    Reads local files in discrete chunks and raises LocalFileModifiedError
    if (mode, mtime, size, dev, ino) change mid-read.
    """

    def __init__(self, path: Union[str, Path], chunk_size: int = CHUNK_SIZE) -> None:
        self.path = Path(path).resolve()
        self.chunk_size = chunk_size
        st = self.path.stat()
        self._info = (st.st_mode, st.st_mtime, st.st_size, st.st_dev, st.st_ino)
        self.total_size = st.st_size
        self.mtime = st.st_mtime

    def verify_unchanged(self) -> None:
        try:
            curr_st = self.path.stat()
        except OSError as exc:
            raise LocalFileModifiedError(f"Cannot stat local file {self.path}: {exc}") from exc
        curr_info = (curr_st.st_mode, curr_st.st_mtime, curr_st.st_size, curr_st.st_dev, curr_st.st_ino)
        if curr_info != self._info:
            raise LocalFileModifiedError(f"Local file {self.path} was modified while reading")

    def iter_chunks(self, start_byte: int = 0, end_byte: Optional[int] = None) -> Iterator[bytes]:
        end = self.total_size if end_byte is None else min(end_byte, self.total_size)
        curr = start_byte
        with open(self.path, "rb") as f:
            f.seek(curr)
            while curr < end:
                self.verify_unchanged()
                chunk = f.read(min(self.chunk_size, end - curr))
                if not chunk:
                    break
                yield chunk
                curr += len(chunk)

    def read_range(self, start: int, length: int) -> bytes:
        """Read [start, start+length) after checking the file is unchanged."""
        self.verify_unchanged()
        with open(self.path, "rb") as f:
            f.seek(start)
            data = f.read(length)
        self.verify_unchanged()
        return data


def md5_guarded(path: Union[str, Path], chunk_size: int = LARGE_CHUNK_SIZE) -> str:
    """MD5 of a local file read in 4 MiB chunks with the same stat guard as
    uploads: LocalFileModifiedError if its size, mtime, mode or
    inode changes before any chunk or after the last one."""
    reader = AwareChunkedReader(path, chunk_size=chunk_size)
    h = hashlib.md5()
    chunks = reader.iter_chunks()
    while True:
        # Checked just before every read, so no read is started once the
        # daemon is stopping (a read already running is still waited for).
        if stopping.is_set():
            raise HashStopped(f"Stopped reading {reader.path}: the daemon is stopping")
        block = next(chunks, None)
        if block is None:
            break
        h.update(block)
    reader.verify_unchanged()
    return h.hexdigest()


class _Fragment:
    """Keep the same single-link file across range requests and placement."""

    def __init__(self, path: Path, private: bool):
        self.path = path
        self.private = private
        self.identity = None

    def check(self, st):
        if (not stat.S_ISREG(st.st_mode) or st.st_nlink != 1
                or (self.identity is not None and not os.path.samestat(st, self.identity))):
            raise LocalFileModifiedError(f"Unsafe download fragment: {self.path}")
        self.identity = st

    def opener(self, path, flags):
        # Truncating on open would already damage a hard-linked file before
        # fstat could reject it. Check the descriptor before any mutation.
        options = (flags & ~os.O_TRUNC) | os.O_NOFOLLOW | os.O_NONBLOCK
        if flags & os.O_CREAT:
            if self.identity is None:
                options |= os.O_EXCL
            else:
                options &= ~os.O_CREAT
        fd = os.open(path, options, 0o600 if self.private else 0o666)
        try:
            self.check(os.fstat(fd))
            if self.private and stat.S_IMODE(self.identity.st_mode) != 0o600:
                os.fchmod(fd, 0o600)
            if flags & os.O_TRUNC:
                os.ftruncate(fd, 0)
            return fd
        except BaseException:
            os.close(fd)
            raise

    def digest(self):
        h = hashlib.md5()
        with open(self.path, "rb", opener=self.opener) as stream:
            for block in iter(lambda: stream.read(LARGE_CHUNK_SIZE), b""):
                h.update(block)
        return h

    def flush(self, mtime):
        fd = self.opener(self.path, os.O_RDONLY)
        try:
            if mtime > 0:
                try:
                    os.utime(fd, (time.time(), mtime))
                except OSError:
                    pass
            os.fsync(fd)
        finally:
            os.close(fd)


def _drop_other_fragments(folder: Path, cl_id: str, keep: Path) -> None:
    """Delete fragments of `cl_id` in `folder` other than `keep`: they hold
    another cloud version's bytes and can never be resumed. The
    folder is listed once, not at every download (transfers.FragmentIndex)."""
    for name in fragment_index.others(folder, cl_id, keep.name):
        path = os.path.join(folder, name)
        if not os.path.lexists(path):
            continue
        logger.info("Deleting %s: a partial download of another version", path)
        try:
            os.unlink(path)
        except OSError:
            pass


# --- Backoff waiters ---

class BaseWaiter:
    """Exponential backoff computation with jitter."""

    def __init__(self, max_time: float = 60.0, base_time: float = 1.8, jitter: Optional[float] = None) -> None:
        self.max_time = max_time
        self.base_time = base_time
        self.jitter = get_timings().retry_jitter if jitter is None else jitter
        self.max_exp = math.log(max_time, base_time) if base_time > 1.0 and max_time > 1.0 else 0.0

    def backoff_period(self, retries: int) -> float:
        exp = min(float(retries), self.max_exp)
        return min(self.max_time, self.base_time ** exp)

    def random_interval(self) -> float:
        return random.uniform(0.0, self.jitter) if self.jitter > 0 else 0.0


class RateLimitWaiter(BaseWaiter):
    """403 rateLimitExceeded / userRateLimitExceeded and 429: Retry-After or 1.8^n + jitter (cap 60 s)."""

    async def wait(self, retries: int, retry_after: Optional[float] = None) -> float:
        if retry_after is not None and retry_after > 0:
            delay = min(float(retry_after), max(self.max_time, 0.0) or float(retry_after))
        else:
            delay = self.backoff_period(retries) + self.random_interval()
        await asyncio.sleep(delay)
        return delay


class RetryWaiter(BaseWaiter):
    """5xx and transport-error backoff; wakes early when any request succeeds (ok())."""

    def __init__(self, max_time: float = 60.0, base_time: float = 1.8, max_retries: int = MAX_SERVER_RETRIES,
                 jitter: Optional[float] = None) -> None:
        super().__init__(max_time=max_time, base_time=base_time, jitter=jitter)
        self.max_retries = max_retries
        self._evt: Optional[asyncio.Event] = None

    async def wait(self, retries: int) -> float:
        delay = self.backoff_period(retries) + self.random_interval()
        if self._evt is None:
            self._evt = asyncio.Event()
        self._evt.clear()
        try:
            await asyncio.wait_for(self._evt.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass
        return delay

    def ok(self) -> None:
        if self._evt is not None:
            self._evt.set()


# --- HTTP responses ---

class HTTPResponse:
    """Interface for HTTP client responses."""

    @property
    def status_code(self) -> int:
        raise NotImplementedError

    @property
    def headers(self) -> Dict[str, str]:
        raise NotImplementedError

    @property
    def content(self) -> bytes:
        raise NotImplementedError

    @property
    def text(self) -> str:
        return self.content.decode("utf-8", errors="replace")

    def json(self) -> Any:
        if not self.content:
            return {}
        return json.loads(self.text)

    async def aread(self) -> bytes:
        return self.content

    async def aclose(self) -> None:
        return None

    async def aiter_bytes(self, chunk_size: int = 65536) -> AsyncIterator[bytes]:
        raise NotImplementedError
        yield b""  # pragma: no cover


class InMemoryResponse(HTTPResponse):
    """Buffered in-memory HTTP response (metadata calls and mocks)."""

    def __init__(self, status_code: int, headers: Dict[str, str], content: bytes = b"") -> None:
        self._status_code = status_code
        self._headers = {k.lower(): v for k, v in headers.items()}
        self._content = content

    @property
    def status_code(self) -> int:
        return self._status_code

    @property
    def headers(self) -> Dict[str, str]:
        return self._headers

    @property
    def content(self) -> bytes:
        return self._content

    async def aiter_bytes(self, chunk_size: int = 65536) -> AsyncIterator[bytes]:
        for i in range(0, len(self._content), chunk_size):
            yield self._content[i: i + chunk_size]
            await asyncio.sleep(0)


class HttpxStreamingResponse(HTTPResponse):
    """Streaming response over an httpx response opened with stream=True."""

    def __init__(self, resp: Any) -> None:
        self._resp = resp
        self._headers = {k.lower(): v for k, v in resp.headers.items()}
        self._content: Optional[bytes] = None

    @property
    def status_code(self) -> int:
        return int(self._resp.status_code)

    @property
    def headers(self) -> Dict[str, str]:
        return self._headers

    @property
    def content(self) -> bytes:
        if self._content is None:
            raise RuntimeError("streaming response not read; await aread() first")
        return self._content

    async def aread(self) -> bytes:
        import httpx  # type: ignore

        if self._content is None:
            try:
                self._content = await self._resp.aread()
            except httpx.HTTPError as exc:
                raise NetworkError(f"reading response failed: {exc}") from exc
            finally:
                await self._resp.aclose()
        return self._content

    async def aclose(self) -> None:
        await self._resp.aclose()

    async def aiter_bytes(self, chunk_size: int = 65536) -> AsyncIterator[bytes]:
        import httpx  # type: ignore

        try:
            async for chunk in self._resp.aiter_bytes(chunk_size):
                yield chunk
        except httpx.HTTPError as exc:
            raise NetworkError(f"download interrupted: {exc}") from exc
        finally:
            await self._resp.aclose()


# --- Transports ---

def _encode_params(params: Optional[Dict[str, Any]]) -> str:
    if not params:
        return ""
    return urllib.parse.urlencode(
        {k: (str(v).lower() if isinstance(v, bool) else str(v)) for k, v in params.items() if v is not None}
    )


async def _one_shot(data: bytes) -> AsyncIterator[bytes]:
    yield data


class HttpxTransport:
    """httpx transport with real streaming (client.send(stream=True))."""

    def __init__(self, timeout: float = DEFAULT_TIMEOUT) -> None:
        import httpx  # type: ignore

        self._httpx = httpx
        limits = httpx.Limits(max_connections=100, max_keepalive_connections=20, keepalive_expiry=KEEPALIVE_EXPIRY)
        self.client = httpx.AsyncClient(timeout=timeout, limits=limits)

    async def request(
        self,
        method: str,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
        data: Optional[Union[bytes, str, Dict[str, Any]]] = None,
        stream: bool = False,
        timeout: Optional[float] = None,
    ) -> HTTPResponse:
        httpx = self._httpx
        kw: Dict[str, Any] = {"headers": headers}
        enc = _encode_params(params)
        if enc:
            url = f"{url}{'&' if '?' in url else '?'}{enc}"
        if isinstance(data, bytes) and len(data) >= 65536:
            # httpx keeps a bytes body on the Request, which sits in a reference
            # cycle with its Response until the GC runs: every upload chunk would
            # pile up. A one-shot async iterator leaves nothing behind.
            headers = dict(headers or {})
            headers.setdefault("Content-Length", str(len(data)))
            kw["headers"] = headers
            kw["content"] = _one_shot(data)
        elif isinstance(data, (bytes, str)):
            kw["content"] = data
        elif isinstance(data, dict):
            kw["json"] = data
        if timeout is not None:
            kw["timeout"] = timeout
        try:
            req = self.client.build_request(method, url, **kw)
            resp = await self.client.send(req, stream=stream)
        except httpx.HTTPError as exc:
            raise NetworkError(f"{method} {url} failed: {exc}") from exc
        if stream:
            return HttpxStreamingResponse(resp)
        return InMemoryResponse(resp.status_code, dict(resp.headers), resp.content)

    async def aclose(self) -> None:
        await self.client.aclose()


class MockTransport:
    """Mock transport for unit tests: records history and calls a handler."""

    def __init__(
        self,
        handler: Optional[Callable[[str, str, Dict[str, str], Optional[bytes]], Tuple[int, Dict[str, str], bytes]]] = None,
    ) -> None:
        self.handler = handler
        self.history: List[Dict[str, Any]] = []

    async def request(
        self,
        method: str,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
        data: Optional[Union[bytes, str, Dict[str, Any]]] = None,
        stream: bool = False,
        timeout: Optional[float] = None,
    ) -> HTTPResponse:
        req_headers = {k: str(v) for k, v in (headers or {}).items()}
        body_bytes: Optional[bytes] = None
        if isinstance(data, bytes):
            body_bytes = data
        elif isinstance(data, str):
            body_bytes = data.encode("utf-8")
        elif isinstance(data, dict):
            body_bytes = json.dumps(data).encode("utf-8")
        full_url = url
        enc = _encode_params(params)
        if enc:
            full_url = f"{url}{'&' if '?' in url else '?'}{enc}"
        self.history.append({"method": method.upper(), "url": full_url, "headers": req_headers, "body": body_bytes})
        if self.handler:
            status, res_headers, res_body = self.handler(method.upper(), full_url, req_headers, body_bytes)
            return InMemoryResponse(status, res_headers, res_body)
        return InMemoryResponse(200, {"content-type": "application/json"}, b"{}")


# --- Google Drive v3 Client ---

def _error_reason(resp: HTTPResponse) -> str:
    try:
        err_json = resp.json()
        errors = err_json.get("error", {}).get("errors", [])
        if errors:
            return str(errors[0].get("reason", ""))
        return str(err_json.get("error", {}).get("status", "") or "")
    except Exception:
        return ""


def _retry_after(resp: HTTPResponse) -> Optional[float]:
    """Retry-After as seconds: delta-seconds or an HTTP-date (RFC 9110)."""
    raw = resp.headers.get("retry-after")
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        when = email.utils.parsedate_to_datetime(raw.strip())
    except (TypeError, ValueError, IndexError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return max(0.0, when.timestamp() - time.time())


class GDClient:
    """Async Google Drive v3 API client for one account."""

    def __init__(
        self,
        auth_manager: Optional[AuthManager] = None,
        account_id: Optional[str] = None,
        access_token: Optional[str] = None,
        transport: Optional[Any] = None,
        timeout: Optional[float] = None,
        endpoints: Optional[Endpoints] = None,
    ) -> None:
        self.auth_manager = auth_manager
        self.account_id = account_id
        self._static_token = access_token
        self._current_token: Optional[str] = access_token
        # metadata requests and transfer streams have their own
        # stall timeouts (yagds.transfers).
        self.timeout = timeout if timeout is not None else metadata_timeout()
        self.transfer_timeout = transfer_timeout() if timeout is None else timeout
        self.endpoints = endpoints or (auth_manager.endpoints if auth_manager else get_endpoints())
        t = get_timings()
        self._rate_limit_waiter = RateLimitWaiter(max_time=t.retry_max_wait, base_time=1.8)
        self._retry_waiter = RetryWaiter(max_time=t.retry_max_wait, base_time=1.8, max_retries=MAX_SERVER_RETRIES)
        self._offline_waiter = RetryWaiter(max_time=t.offline_max_wait, base_time=1.8, max_retries=10 ** 9)
        self._token_lock: Optional[asyncio.Lock] = None
        self._auth_failure: Optional[Exception] = None
        self.on_auth_failure: Optional[Callable[[Exception], None]] = None
        self._transport = transport if transport is not None else HttpxTransport(timeout=self.timeout)
        # downloads and uploads in flight for this
        # account, whichever work starts them (created on first use, in the loop).
        self._file_slots: Optional[asyncio.Semaphore] = None
        # called with (cl_id, file
        # resource or None when Drive no longer has it) after a download
        # failed its checksum or got a 416, so the retry sees current metadata.
        self.on_resource_refresh: Optional[Callable[[str, Optional[Dict[str, Any]]], Awaitable[None]]] = None

    def file_slots(self) -> asyncio.Semaphore:
        if self._file_slots is None:
            self._file_slots = asyncio.Semaphore(file_access_limit())
        return self._file_slots

    @property
    def drive_api(self) -> str:
        return self.endpoints.drive_api

    @property
    def upload_api(self) -> str:
        return self.endpoints.upload_api

    # --- auth ---

    @property
    def auth_failed(self) -> bool:
        return self._auth_failure is not None

    @property
    def is_offline(self) -> bool:
        """A request is waiting to retry after a network error and no request
        has succeeded since (get_app_status OFFLINE)."""
        evt = self._offline_waiter._evt
        return evt is not None and not evt.is_set()

    def reset_auth(self) -> None:
        """Forget a recorded reauthentication failure (after a new login)."""
        self._auth_failure = None
        self._current_token = self._static_token

    def _lock(self) -> asyncio.Lock:
        if self._token_lock is None:
            self._token_lock = asyncio.Lock()
        return self._token_lock

    def _fail_auth(self, exc: Exception) -> ReauthRequiredError:
        first = self._auth_failure is None
        self._auth_failure = exc
        if first and self.on_auth_failure is not None:
            try:
                self.on_auth_failure(exc)
            except Exception:
                logger.exception("auth failure callback failed")
        return ReauthRequiredError(str(exc), status=401)

    async def _get_access_token(self) -> str:
        if self._auth_failure is not None:
            raise ReauthRequiredError(f"account needs to log in again: {self._auth_failure}", status=401)
        if self._static_token:
            return self._static_token
        if not (self.auth_manager and self.account_id):
            raise GDClientError("No access token or authentication manager provided")
        async with self._lock():
            try:
                tok = await asyncio.to_thread(self.auth_manager.get_valid_access_token, self.account_id)
            except InvalidGrantError as exc:
                raise self._fail_auth(exc) from exc
            except AuthError as exc:
                raise NetworkError(f"token refresh failed: {exc}") from exc
        self._current_token = tok
        return tok

    async def _refresh_after_401(self, token_used: str) -> str:
        if not (self.auth_manager and self.account_id):
            raise AuthenticationError("401 and no way to refresh the token", status=401)
        async with self._lock():
            try:
                tok = await asyncio.to_thread(self.auth_manager.refresh_access_token, self.account_id, token_used)
            except InvalidGrantError as exc:
                raise self._fail_auth(exc) from exc
            except AuthError as exc:
                raise NetworkError(f"token refresh failed: {exc}") from exc
        self._current_token = tok
        return tok

    # --- core request ---

    async def _request(
        self,
        method: str,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
        data: Optional[Union[bytes, str, Dict[str, Any]]] = None,
        stream: bool = False,
        idempotent: bool = True,
        authorize: bool = True,
        ok_statuses: Tuple[int, ...] = (),
        timeout: Optional[float] = None,
        max_net_retries: Optional[int] = None,
        guard: Optional[WriteGuard] = None,
    ) -> HTTPResponse:
        """Send a request with auth, 401 refresh, rate-limit, 5xx and network retries.

        `timeout` is the stall timeout (default: the metadata one). With
        `max_net_retries`, an idempotent request raises its NetworkError after
        that many in-place retries instead of waiting for the network forever
        (transfers: their work retries outside its transfer slot). `guard`,
        given for a request that writes to Drive, is called right before
        every attempt (the first, and each one after a wait: a token
        refresh, a rate-limit or server-error backoff, a network retry),
        and must finish before transport starts. WriteRefused stops the request."""
        guard_url(url)
        base_headers = dict(headers or {})
        base_headers.pop("Authorization", None)
        rate_limit_retries = 0
        server_retries = 0
        net_retries = 0
        refreshed = False
        token: Optional[str] = None

        while True:
            req_headers = dict(base_headers)
            if authorize:
                token = self._current_token if refreshed and self._current_token else await self._get_access_token()
                req_headers["Authorization"] = f"Bearer {token}"
            if guard is not None:
                check = guard()
                if check is not None:
                    await check
            try:
                resp = await self._transport.request(
                    method=method, url=url, headers=req_headers, params=params,
                    data=data, stream=stream, timeout=timeout if timeout is not None else self.timeout,
                )
            except NetworkError as exc:
                if not idempotent or (max_net_retries is not None and net_retries >= max_net_retries):
                    raise
                logger.info("Net error: %s %s %s (retry %d)", exc, method, url.split("?")[0], net_retries + 1)
                await self._offline_waiter.wait(net_retries)
                net_retries += 1
                continue

            status = resp.status_code
            if 200 <= status < 300 or status == 308 or status in ok_statuses:
                self._retry_waiter.ok()
                self._offline_waiter.ok()
                return resp

            if stream:
                await resp.aread()

            if status == 401 and authorize:
                if refreshed:
                    raise AuthenticationError(f"Authentication error on {url} even after refresh", status=401)
                logger.info("Refreshing token due to authentication error while requesting %s", url.split("?")[0])
                await self._refresh_after_401(token or "")
                refreshed = True
                continue

            reason = _error_reason(resp)
            if status == 404:
                raise NotFoundError(f"Resource not found: {url} ({resp.text[:300]})", status=404, reason=reason)
            if status == 410:
                raise TokenExpiredError(f"HTTP 410 for {url}: {resp.text[:300]}", status=410, reason=reason)
            if status == 400:
                raise BadRequestError(f"Bad request: {url} ({resp.text[:300]})", status=400, reason=reason)
            if status in (403, 429):
                retry_after = _retry_after(resp)
                if reason in ("rateLimitExceeded", "userRateLimitExceeded") or status == 429:
                    if idempotent and rate_limit_retries < MAX_RATE_LIMIT_RETRIES:
                        delay = await self._rate_limit_waiter.wait(rate_limit_retries, retry_after)
                        logger.info("Rate limited (%s) on %s; retried after %.2f s", status, url.split("?")[0], delay)
                        rate_limit_retries += 1
                        continue
                    raise RateLimitError(f"Rate limit exceeded: {resp.text[:300]}", retry_after=retry_after,
                                         status=status, reason=reason)
                if reason == "storageQuotaExceeded":
                    raise StorageQuotaError("Google Drive storage quota exceeded", status=status, reason=reason)
                raise PermissionDeniedError(f"HTTP {status} {reason}: {resp.text[:300]}", status=status, reason=reason)
            if status >= 500:
                if idempotent and server_retries < self._retry_waiter.max_retries:
                    delay = await self._retry_waiter.wait(server_retries)
                    logger.info("Server error %d on %s; retried after %.2f s", status, url.split("?")[0], delay)
                    server_retries += 1
                    continue
                raise ServerError(f"Remote server error HTTP {status}: {resp.text[:300]}", status_code=status,
                                  reason=reason)
            raise GDClientError(f"HTTP {status} from {url}: {resp.text[:300]}", status=status, reason=reason)

    # --- Drive API methods ---

    async def get_about(self) -> Dict[str, Any]:
        resp = await self._request("GET", f"{self.drive_api}/about", params={"fields": "user,storageQuota"})
        return resp.json()

    async def get_file(self, file_id: str, supports_all_drives: bool = True, fields: str = FILE_FIELDS) -> Dict[str, Any]:
        url = f"{self.drive_api}/files/{urllib.parse.quote(file_id, safe='')}"
        resp = await self._request("GET", url, params={"supportsAllDrives": supports_all_drives, "fields": fields})
        return resp.json()

    async def get_root(self) -> Dict[str, Any]:
        """files.get on the `root` alias: the real My Drive root folder."""
        return await self.get_file("root")

    async def list_files(
        self,
        q: Optional[str] = None,
        page_token: Optional[str] = None,
        drive_id: Optional[str] = None,
        page_size: Optional[int] = None,
        fields: Optional[str] = None,
        spaces: str = "drive",
        include_all_drives: bool = False,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {
            "supportsAllDrives": True,
            "pageSize": min(page_size or get_list_page_size(), 1000),
            "spaces": spaces,
            "fields": fields or f"nextPageToken,files({FILE_FIELDS})",
        }
        if include_all_drives or drive_id:
            params["includeItemsFromAllDrives"] = True
        if drive_id:
            params["corpora"] = "drive"
            params["driveId"] = drive_id
        if q:
            params["q"] = q
        if page_token:
            params["pageToken"] = page_token
        resp = await self._request("GET", f"{self.drive_api}/files", params=params)
        return resp.json()

    async def list_all_files(self, q: str, **kw: Any) -> List[Dict[str, Any]]:
        """Fetch every page (stops only when nextPageToken is absent)."""
        out: List[Dict[str, Any]] = []
        token: Optional[str] = None
        while True:
            page = await self.list_files(q=q, page_token=token, **kw)
            out.extend(page.get("files", []))
            token = page.get("nextPageToken")
            if not token:
                return out

    async def get_start_page_token(self, drive_id: Optional[str] = None, supports_all_drives: bool = True) -> str:
        params: Dict[str, Any] = {"supportsAllDrives": supports_all_drives}
        if drive_id:
            params["driveId"] = drive_id
        resp = await self._request("GET", f"{self.drive_api}/changes/startPageToken", params=params)
        token = resp.json().get("startPageToken", "")
        if not token:
            raise GDClientError("changes.getStartPageToken returned no token")
        return str(token)

    async def list_changes(
        self,
        page_token: str,
        drive_id: Optional[str] = None,
        page_size: int = 1000,
        include_corpus_removals: bool = True,
        include_removed: bool = True,
        supports_all_drives: bool = True,
        spaces: str = "drive",
    ) -> Dict[str, Any]:
        """changes.list (spaces=drive; appDataFolder is not used yet)."""
        params: Dict[str, Any] = {
            "pageToken": page_token,
            "pageSize": min(page_size, int(os.environ.get("YAGDS_CHANGES_PAGE_SIZE") or 1000), 1000),
            "supportsAllDrives": supports_all_drives,
            "includeItemsFromAllDrives": True,
            "includeCorpusRemovals": include_corpus_removals,
            "includeRemoved": include_removed,
            "spaces": spaces,
            "fields": "*",
        }
        if drive_id:
            params["driveId"] = drive_id
        resp = await self._request("GET", f"{self.drive_api}/changes", params=params)
        return resp.json()

    async def create_folder(self, name: str, parent_id: Optional[str] = None, drive_id: Optional[str] = None,
                            modified_time: Optional[float] = None, *,
                            guard: Optional[Callable[[], None]]) -> Dict[str, Any]:
        metadata: Dict[str, Any] = {"name": name, "mimeType": MIME_GOOGLE_FOLDER}
        if parent_id:
            metadata["parents"] = [parent_id]
        elif drive_id:
            metadata["parents"] = [drive_id]
        if modified_time:
            metadata["modifiedTime"] = rfc3339(modified_time)
        resp = await self._request("POST", f"{self.drive_api}/files",
                                   params={"supportsAllDrives": True, "fields": FILE_FIELDS},
                                   data=metadata, idempotent=False, guard=guard)
        return resp.json()

    async def update_metadata(
        self,
        file_id: str,
        name: Optional[str] = None,
        mime_type: Optional[str] = None,
        modified_time: Optional[str] = None,
        add_parents: Optional[List[str]] = None,
        remove_parents: Optional[List[str]] = None,
        trashed: Optional[bool] = None,
        supports_all_drives: bool = True,
        *,
        guard: Optional[WriteGuard],
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {"supportsAllDrives": supports_all_drives, "fields": FILE_FIELDS}
        if add_parents:
            params["addParents"] = ",".join(add_parents)
        if remove_parents:
            params["removeParents"] = ",".join(remove_parents)
        body: Dict[str, Any] = {}
        if name is not None:
            body["name"] = name
        if mime_type is not None:
            body["mimeType"] = mime_type
        if modified_time is not None:
            body["modifiedTime"] = modified_time
        if trashed is not None:
            body["trashed"] = trashed
        url = f"{self.drive_api}/files/{urllib.parse.quote(file_id, safe='')}"
        # If-Match: * on every metadata PATCH; it matches any version.
        resp = await self._request("PATCH", url, headers={"If-Match": "*"}, params=params, data=body, guard=guard)
        return resp.json()

    async def trash_file(self, file_id: str, parent_id: Optional[str] = None, can_trash: bool = True, *,
                         guard: Optional[WriteGuard]) -> Dict[str, Any]:
        if can_trash or not parent_id:
            return await self.update_metadata(file_id, trashed=True, guard=guard)
        return await self.update_metadata(file_id, remove_parents=[parent_id], guard=guard)

    async def copy_file(self, file_id: str, name: Optional[str] = None, parent_id: Optional[str] = None,
                        supports_all_drives: bool = True, modified_time: Optional[float] = None, *,
                        guard: Optional[Callable[[], None]]) -> Dict[str, Any]:
        body: Dict[str, Any] = {}
        if name:
            body["name"] = name
        if parent_id:
            body["parents"] = [parent_id]
        if modified_time is not None and modified_time > 0:
            body["modifiedTime"] = rfc3339(modified_time)
        url = f"{self.drive_api}/files/{urllib.parse.quote(file_id, safe='')}/copy"
        resp = await self._request("POST", url, params={"supportsAllDrives": supports_all_drives, "fields": FILE_FIELDS},
                                   data=body, idempotent=False, guard=guard)
        return resp.json()

    # --- Resumable upload ---

    async def initiate_resumable_upload(
        self,
        name: Optional[str],
        parent_id: Optional[str] = None,
        mime_type: Optional[str] = None,
        total_size: Optional[int] = None,
        modified_time: Optional[str] = None,
        file_id: Optional[str] = None,
        guard: Optional[Callable[[], None]] = None,
    ) -> str:
        """Start a resumable session; returns the session URI (Location header)."""
        headers = {
            "X-Upload-Content-Type": mime_type or "application/octet-stream",
            "Content-Type": "application/json; charset=UTF-8",
        }
        if total_size is not None:
            headers["X-Upload-Content-Length"] = str(total_size)
        metadata: Dict[str, Any] = {}
        if name is not None:
            metadata["name"] = name
        if parent_id and not file_id:
            metadata["parents"] = [parent_id]
        if mime_type and not file_id:
            metadata["mimeType"] = mime_type
        if modified_time:
            metadata["modifiedTime"] = modified_time
        params = {"uploadType": "resumable", "supportsAllDrives": True, "fields": FILE_FIELDS}
        if file_id:
            url = f"{self.upload_api}/files/{urllib.parse.quote(file_id, safe='')}"
            method = "PATCH"
        else:
            url = f"{self.upload_api}/files"
            method = "POST"
        resp = await self._request(method, url, headers=headers, params=params, data=metadata,
                                   max_net_retries=TRANSFER_NET_RETRIES, guard=guard)
        location = resp.headers.get("location")
        if not location:
            raise GDClientError("Failed to initiate resumable upload: missing Location header")
        return guard_url(location)

    async def probe_upload_status(self, session_uri: str, total_size: int,
                                  guard: Optional[Callable[[], None]] = None
                                  ) -> Tuple[bool, int, Optional[Dict[str, Any]]]:
        """PUT `bytes */total`: returns (completed, next_offset, file_if_completed)."""
        headers = {"Content-Range": f"bytes */{total_size}", "Content-Length": "0"}
        try:
            resp = await self._request("PUT", session_uri, headers=headers, data=b"", idempotent=True, authorize=False,
                                       max_net_retries=TRANSFER_NET_RETRIES, guard=guard)
        except (NotFoundError, TokenExpiredError, PermissionDeniedError, BadRequestError, ServerError) as exc:
            # A cloud error on the status query means the session
            # cannot be resumed (the quota error is not one: it is re-raised).
            raise UploadSessionExpiredError(f"Upload session expired: {exc}") from exc
        if resp.status_code in (200, 201):
            return True, total_size, resp.json()
        if resp.status_code == 308:
            range_hdr = resp.headers.get("range")
            if range_hdr and "-" in range_hdr:
                return False, int(range_hdr.split("-")[-1]) + 1, None
            return False, 0, None
        raise GDClientError(f"Unexpected status probing upload session: {resp.status_code}")

    async def upload_file(self, local_path: Union[str, Path], **kw: Any) -> Dict[str, Any]:
        """Resumable upload (see _upload_file), holding one of the account's
        transfer slots."""
        async with self.file_slots():
            return await self._upload_file(local_path, **kw)

    async def _upload_file(
        self,
        local_path: Union[str, Path],
        name: Optional[str] = None,
        parent_id: Optional[str] = None,
        mime_type: Optional[str] = None,
        file_id: Optional[str] = None,
        session_uri: Optional[str] = None,
        progress_cb: Optional[Callable[[int, int], None]] = None,
        modified_time: Optional[float] = None,
        reader: Optional[AwareChunkedReader] = None,
        on_session: Optional[Callable[[str], None]] = None,
        before_final: Optional[Callable[[], Awaitable[None]]] = None,
        *,
        guard: Optional[Callable[[], None]],
    ) -> Dict[str, Any]:
        """Resumable upload reading one chunk at a time from disk.

        Raises LocalFileModifiedError if the file changes during the upload.
        A chunk PUT that fails with a 5xx or a dropped connection is resumed
        from the offset the session reports. With `session_uri` an earlier
        session is resumed from the offset it reports (UploadSessionExpiredError
        if it is gone, then or later); a session created here that answers
        404/410 mid-upload is replaced once by a new one. `on_session`
        receives each newly created session URI so the caller can persist it.
        `before_final` is awaited just before the request that completes the
        upload (the moment the new content becomes the cloud's): it may raise
        to stop the upload there. `guard` (required, like on every write
        method: None only where nothing local is written) is called right before every
        attempt of every request of the upload (`_request`): each new
        session, each status query, each chunk, the final one."""
        chunk_size = get_upload_chunk_size()
        reader = reader or AwareChunkedReader(local_path, chunk_size=chunk_size)
        total_size = reader.total_size
        mtime = reader.mtime if modified_time is None else modified_time
        if file_id is None and name is None:
            name = reader.path.name

        async def new_session() -> str:
            uri = await self.initiate_resumable_upload(
                name=name, parent_id=parent_id, mime_type=mime_type, total_size=total_size,
                modified_time=rfc3339(mtime) if mtime else None, file_id=file_id, guard=guard,
            )
            if on_session is not None:
                on_session(uri)
            return uri

        # A session made here that Drive forgets mid-upload (404/410: expired
        # or terminated) is replaced once by a new one that starts from byte
        # 0; a caller's stored session raises UploadSessionExpiredError so
        # the caller drops it and starts over.
        replaceable = not session_uri
        if not session_uri:
            session_uri = await new_session()
            start_byte = 0
        else:
            is_done, start_byte, meta = await self.probe_upload_status(session_uri, total_size, guard)
            if is_done and meta is not None:
                return meta

        failures = 0
        while True:
            if total_size == 0:
                headers = {"Content-Range": "bytes */0", "Content-Length": "0"}
                body = b""
            else:
                length = min(chunk_size, total_size - start_byte)
                body = await asyncio.to_thread(reader.read_range, start_byte, length)
                if len(body) != length:
                    raise LocalFileModifiedError(f"Local file {reader.path} shrank while uploading")
                headers = {
                    "Content-Range": f"bytes {start_byte}-{start_byte + len(body) - 1}/{total_size}",
                    "Content-Length": str(len(body)),
                }
            if before_final is not None and (total_size == 0 or start_byte + chunk_size >= total_size):
                # Last thing before the request that completes the upload.
                await before_final()
            try:
                try:
                    resp = await self._request("PUT", session_uri, headers=headers, data=body,
                                               idempotent=False, authorize=False, timeout=self.transfer_timeout,
                                               guard=guard)
                except (NotFoundError, TokenExpiredError) as exc:
                    raise UploadSessionExpiredError(f"Upload session expired: {exc}") from exc
                except (ServerError, NetworkError, RateLimitError) as exc:
                    failures += 1
                    if failures > MAX_SERVER_RETRIES:
                        raise
                    logger.info("Upload chunk failed (%s); querying the session", exc)
                    await self._retry_waiter.wait(failures - 1)
                    is_done, start_byte, meta = await self.probe_upload_status(session_uri, total_size, guard)
                    if is_done and meta is not None:
                        return meta
                    continue
            except UploadSessionExpiredError:
                if not replaceable:
                    raise
                replaceable = False
                logger.info("Upload session of %s is gone after %d bytes; starting a new one",
                            reader.path.name, start_byte)
                reader.verify_unchanged()
                session_uri = await new_session()
                start_byte, failures = 0, 0
                continue
            del body
            if resp.status_code in (200, 201):
                if progress_cb:
                    progress_cb(total_size, total_size)
                return resp.json()
            if resp.status_code == 308:
                range_hdr = resp.headers.get("range")
                start_byte = int(range_hdr.split("-")[-1]) + 1 if range_hdr and "-" in range_hdr else 0
                if progress_cb:
                    progress_cb(start_byte, total_size)
                continue
            raise GDClientError(f"Upload chunk failed with status {resp.status_code}: {resp.text[:300]}")

    # --- Download & Google Docs ---

    async def download_file(self, cl_item: CloudItem, dest_path: Union[str, Path], **kw: Any) -> Path:
        """Download (see _download_file), holding one of the account's
        transfer slots."""
        async with self.file_slots():
            return await self._download_file(cl_item, dest_path, **kw)

    async def _refresh_after_bad_content(self, cl_item: CloudItem) -> None:
        """Fetch the file's current
        metadata and hand it to on_resource_refresh (None when Drive no longer
        has it), so the work's retry compares against the current version. A
        failed fetch is only logged: the retry happens either way."""
        url = f"{self.drive_api}/files/{urllib.parse.quote(cl_item.cl_id, safe='')}"
        try:
            # Bounded: it runs inside the transfer slot.
            resp = await self._request("GET", url, params={"supportsAllDrives": True, "fields": FILE_FIELDS},
                                       max_net_retries=TRANSFER_NET_RETRIES)
            f: Optional[Dict[str, Any]] = resp.json()
        except NotFoundError:
            f = None
        except (GDClientError, ValueError) as exc:
            logger.info("Could not refresh the metadata of %s: %s", cl_item.cl_name, exc)
            return
        if f is not None and f.get("trashed"):
            logger.info("%s is trashed in the cloud", cl_item.cl_name)
        elif f is None:
            logger.info("%s no longer exists in the cloud", cl_item.cl_name)
        cb = self.on_resource_refresh
        if cb is not None:
            try:
                await cb(cl_item.cl_id, f)
            except Exception:
                logger.exception("While applying the refreshed metadata of %s", cl_item.cl_name)

    async def _download_file(
        self,
        cl_item: CloudItem,
        dest_path: Union[str, Path],
        account_email: str = "",
        progress_cb: Optional[Callable[[int, int], None]] = None,
        place: Optional[Callable[[Path, Path], None]] = None,
        props: Optional[Dict[str, Any]] = None,
        private: bool = False,
    ) -> Path:
        """Download a cloud item to dest_path through a temp file.

        `props` is the cached resource of a Google file: its webViewLink goes
        into the link file. Set `private` when replacing an existing file so
        its contents remain owner-only until the placement callback applies
        the original access permissions.

        Content streams in YAGDS_DOWNLOAD_CHUNK_SIZE pieces into the hidden
        sibling `.~<cl_id>-<part>.yagdsdl` (yagds.transfers: the part is
        the last 6 characters of the checksum, else of str(cl_mtime), so a
        fragment belongs to one cloud version; fragments of other versions
        are deleted). A fragment of this version is resumed with a Range
        request; a complete one that verifies is placed with no request at
        all. A dropped connection resumes from the bytes received (up to
        MAX_RETRIES times in one call). The result is checked against
        md5Checksum (or the size when there is none); on a mismatch the
        fragment is deleted and ChecksumMismatchError raised, so the work
        retries with its backoff. Unverified content is never placed. A
        verified file gets mtime = cl_mtime, is fsynced and placed with
        `place(temp, dest)` (default: os.replace)."""
        dest = Path(dest_path)
        # Never create folders here: a folder that is gone (removed in the
        # cloud meanwhile) must stay gone; the caller decides what to do.
        if not dest.parent.is_dir():
            raise FileNotFoundError(f"destination folder {dest.parent} does not exist")
        placer = place or (lambda src, dst: os.replace(src, dst))
        chunk_size = get_download_chunk_size()
        is_google = cl_item.cl_type == CloudItemType.GOOGLE or is_google_doc_mime(cl_item.cl_mime_type)
        temp_path = dest.parent / dl_temp_name(cl_item.cl_id, None if is_google else cl_item.cl_checksum,
                                               cl_item.cl_mtime)
        _drop_other_fragments(dest.parent, cl_item.cl_id, temp_path)

        fragment = _Fragment(temp_path, private)
        try:
            existing = temp_path.lstat()
        except FileNotFoundError:
            existing = None
        if existing is not None:
            fragment.check(existing)

        if is_google:
            temp = temp_path
            try:
                with open(temp, "wb", opener=fragment.opener) as stream:
                    stream.write(link_file_content(link_url(cl_item.cl_id, props), cl_item.cl_id, account_email))
                await asyncio.to_thread(fragment.flush, cl_item.cl_mtime)
                fragment.check(temp.lstat())
                placer(temp, dest)
            finally:
                if temp.exists():
                    try:
                        temp.unlink()
                    except OSError:
                        pass
            if progress_cb:
                progress_cb(1, 1)
            return dest

        total_expected = int(cl_item.cl_size or 0)
        expected_md5 = (cl_item.cl_checksum or "").lower().removeprefix("md5:")
        offset = 0
        hasher = hashlib.md5()
        if existing is not None:
            if existing.st_size == 0 or (total_expected and existing.st_size > total_expected):
                temp_path.unlink(missing_ok=True)
                fragment.identity = None
            else:
                hasher = await asyncio.to_thread(fragment.digest)
                offset = existing.st_size
                if total_expected and offset == total_expected and expected_md5 \
                        and hasher.hexdigest().lower() != expected_md5:
                    logger.info("Discarding the complete but unverified fragment %s", temp_path.name)
                    temp_path.unlink(missing_ok=True)
                    fragment.identity = None
                    offset, hasher = 0, hashlib.md5()
                elif offset:
                    logger.info("Resuming the download of %s from byte %d", cl_item.cl_name, offset)

        url = f"{self.drive_api}/files/{urllib.parse.quote(cl_item.cl_id, safe='')}"
        net_failures = 0
        acknowledge_abuse = False
        while offset < total_expected or total_expected == 0:
            headers: Dict[str, str] = {}
            if offset > 0:
                headers["Range"] = f"bytes={offset}-"
            params: Dict[str, Any] = {"alt": "media", "supportsAllDrives": True}
            if acknowledge_abuse:
                params["acknowledgeAbuse"] = True
            try:
                resp = await self._request("GET", url, headers=headers, params=params,
                                           stream=True, ok_statuses=(416,) if offset > 0 else (),
                                           timeout=self.transfer_timeout, max_net_retries=TRANSFER_NET_RETRIES)
            except PermissionDeniedError as exc:
                # a file Drive flags as malware
                # or spam is asked for once more with acknowledgeAbuse=true
                # (only its owner may download it); the bytes are verified
                # like any other download.
                if not _is_abuse_refusal(exc) and not acknowledge_abuse:
                    raise
                if acknowledge_abuse:
                    raise AbusiveFileError(
                        f"{cl_item.cl_name} is marked as malware or spam and can only be downloaded by its owner",
                        status=exc.status, reason=exc.reason) from exc
                logger.info("%s is flagged as malware or spam; asking again with acknowledgeAbuse", cl_item.cl_name)
                acknowledge_abuse = True
                continue
            if resp.status_code == 416:
                # the fragment does not fit
                # the cloud content (it changed). Delete it and let the work
                # retry from byte 0 with fresh metadata; never append to it.
                await resp.aread()
                logger.info("Range not satisfiable for %s; deleting the outdated fragment", cl_item.cl_name)
                temp_path.unlink(missing_ok=True)
                await self._refresh_after_bad_content(cl_item)
                raise RangeNotSatisfiableError(
                    f"Range bytes={offset}- not satisfiable downloading {cl_item.cl_name}; the fragment was deleted",
                    status=416)
            if resp.status_code != 206 and offset > 0:
                offset, hasher = 0, hashlib.md5()  # the whole body came back: start over
            mode = "ab" if offset > 0 else "wb"
            try:
                with open(temp_path, mode, opener=fragment.opener) as f:
                    async for chunk in resp.aiter_bytes(chunk_size):
                        await asyncio.to_thread(f.write, chunk)
                        hasher.update(chunk)
                        offset += len(chunk)
                        if progress_cb:
                            progress_cb(offset, total_expected or offset)
            except NetworkError as exc:
                # Keep the fragment; the next request resumes it with Range.
                net_failures += 1
                logger.info("Download of %s interrupted at %d bytes (%s); resuming", cl_item.cl_name, offset, exc)
                if net_failures > MAX_RETRIES:
                    raise
                await self._retry_waiter.wait(net_failures - 1)
                continue
            break

        if expected_md5 and hasher.hexdigest().lower() != expected_md5:
            temp_path.unlink(missing_ok=True)
            await self._refresh_after_bad_content(cl_item)
            raise ChecksumMismatchError(
                f"Checksum mismatch downloading {cl_item.cl_name}: got {hasher.hexdigest()}, "
                f"Drive reports {expected_md5}; the fragment was deleted")
        if not expected_md5 and total_expected and offset != total_expected:
            temp_path.unlink(missing_ok=True)
            await self._refresh_after_bad_content(cl_item)
            raise ChecksumMismatchError(
                f"Size mismatch downloading {cl_item.cl_name}: got {offset} bytes, Drive reports {total_expected}")

        await asyncio.to_thread(fragment.flush, cl_item.cl_mtime)
        fragment.check(temp_path.lstat())
        placer(temp_path, dest)
        return dest
