"""HTTP front end for the fake Drive: routing, auth, strict parameter
checking, fault injection, request log and the /_control/ API.

One host:port serves every Google path a Drive client needs:

    /drive/v3/...            www.googleapis.com/drive/v3
    /upload/drive/v3/...     www.googleapis.com/upload/drive/v3
    /token, /revoke          oauth2.googleapis.com
    /o/oauth2/v2/auth        accounts.google.com
    /oauth2/v3/userinfo      www.googleapis.com/oauth2/v3/userinfo
    /_control/...            test control API (not Google)
"""

from __future__ import annotations

import base64
import dataclasses
import hashlib
import json
import re
import socket
import sys
import threading
import time
import traceback
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlencode, urlsplit

from . import errors as E
from . import fields as F
from .actor import RemoteActor
from .errors import ApiError, NotImplementedByFake, OAuthError
from .faults import FaultInjector, FaultRule
from .oauth import APPDATA_SCOPE, DRIVE_SCOPES, DRIVE_WRITE_SCOPES, IDENTITY_SCOPES, OAuthState
from .state import Clock, Options, Store, User, parse_spaces
from .uploads import UploadManager, parse_multipart

DEFAULT_CLIENT_ID = "fakedrive-client.apps.googleusercontent.com"
DEFAULT_CLIENT_SECRET = "fakedrive-secret"

STANDARD_PARAMS = {
    "fields", "alt", "key", "prettyPrint", "quotaUser", "userIp", "access_token", "oauth_token",
    "callback", "upload_protocol", "$.xgafv",
}

# name -> type for each endpoint's documented query parameters
P_FILE_GET = {
    "acknowledgeAbuse": "bool", "supportsAllDrives": "bool", "supportsTeamDrives": "bool",
    "includePermissionsForView": "str", "includeLabels": "str",
}
P_FILE_LIST = {
    "corpora": "str", "corpus": "str", "driveId": "str", "includeItemsFromAllDrives": "bool",
    "includeTeamDriveItems": "bool", "orderBy": "str", "pageSize": "int", "pageToken": "str",
    "q": "str", "spaces": "str", "supportsAllDrives": "bool", "supportsTeamDrives": "bool",
    "teamDriveId": "str", "includePermissionsForView": "str", "includeLabels": "str",
}
P_FILE_CREATE = {
    "enforceSingleParent": "bool", "ignoreDefaultVisibility": "bool", "keepRevisionForever": "bool",
    "ocrLanguage": "str", "supportsAllDrives": "bool", "supportsTeamDrives": "bool",
    "useContentAsIndexableText": "bool", "includePermissionsForView": "str", "includeLabels": "str",
    "uploadType": "str",
}
P_FILE_UPDATE = {
    "addParents": "str", "removeParents": "str", "enforceSingleParent": "bool",
    "keepRevisionForever": "bool", "ocrLanguage": "str", "supportsAllDrives": "bool",
    "supportsTeamDrives": "bool", "useContentAsIndexableText": "bool",
    "includePermissionsForView": "str", "includeLabels": "str", "uploadType": "str",
}
P_FILE_DELETE = {"supportsAllDrives": "bool", "supportsTeamDrives": "bool", "enforceSingleParent": "bool"}
P_FILE_EXPORT = {"mimeType": "str"}
P_FILE_COPY = {
    "enforceSingleParent": "bool", "ignoreDefaultVisibility": "bool", "keepRevisionForever": "bool",
    "ocrLanguage": "str", "supportsAllDrives": "bool", "supportsTeamDrives": "bool",
    "includePermissionsForView": "str", "includeLabels": "str",
}
P_START_TOKEN = {"driveId": "str", "supportsAllDrives": "bool", "supportsTeamDrives": "bool", "teamDriveId": "str"}
P_CHANGES = {
    "pageToken": "str", "driveId": "str", "includeCorpusRemovals": "bool",
    "includeItemsFromAllDrives": "bool", "includeRemoved": "bool", "includeTeamDriveItems": "bool",
    "pageSize": "int", "restrictToMyDrive": "bool", "spaces": "str", "supportsAllDrives": "bool",
    "supportsTeamDrives": "bool", "teamDriveId": "str", "includePermissionsForView": "str",
    "includeLabels": "str",
}
P_DRIVES_LIST = {"pageSize": "int", "pageToken": "str", "q": "str", "useDomainAdminAccess": "bool"}
P_DRIVES_GET = {"useDomainAdminAccess": "bool"}
P_ABOUT: Dict[str, str] = {}

NOT_IMPLEMENTED = [
    re.compile(p)
    for p in (
        r"^/drive/v3/files/[^/]+/(revisions|permissions|comments|watch|listLabels|modifyLabels|download|accessproposals|approvals)",
        r"^/drive/v3/files/(generateIds|generateCseToken|trash)$",
        r"^/drive/v3/(changes/watch|channels/stop|apps|teamdrives|operations)",
        r"^/drive/v3/drives(/[^/]+(/(hide|unhide))?)?$",
        r"^/batch/",
        r"^/drive/v2/",
        r"^/upload/drive/v2/",
    )
]


@dataclass
class LogEntry:
    seq: int
    time: float
    method: str
    path: str
    query: Dict[str, List[str]]
    headers: Dict[str, str]
    body_len: int = 0
    body_json: Any = None
    body_md5: Optional[str] = None
    content_type: Optional[str] = None
    status: Optional[int] = None
    fault: Optional[str] = None
    user: Optional[str] = None
    duration: float = 0.0
    # The client's TCP port: requests with the same peer_port came over the
    # same kept-alive connection.
    peer_port: int = 0
    # When the answer had been sent (time.monotonic()); None until then, or
    # when none was sent.
    replied: Optional[float] = None

    def param(self, name: str) -> Optional[str]:
        v = self.query.get(name)
        return v[0] if v else None

    def to_dict(self) -> Dict[str, Any]:
        d = dict(self.__dict__)
        return d


@dataclass
class Response:
    status: int
    headers: Dict[str, str] = field(default_factory=dict)
    body: bytes = b""


def _json_response(status: int, obj: Any, headers: Optional[Dict[str, str]] = None) -> Response:
    h = {"Content-Type": "application/json; charset=UTF-8"}
    h.update(headers or {})
    return Response(status, h, json.dumps(obj, indent=1).encode())


def _api_error_response(e: ApiError) -> Response:
    return _json_response(e.code, e.body(), e.headers)


class FakeDrive:
    """A fake Google Drive v3 + OAuth server for tests.

    Usage:
        with FakeDrive() as fake:
            fake.add_user("alice@example.test")
            token = fake.token_for("alice@example.test")
            ... talk HTTP to fake.base_url ...
    """

    def __init__(
        self,
        seed: int = 0,
        options: Optional[Options] = None,
        host: str = "127.0.0.1",
        port: int = 0,
    ) -> None:
        self.clock = Clock()
        self.store = Store(seed=seed, clock=self.clock, options=options)
        self.options = self.store.options
        self.oauth = OAuthState(self.store)
        self.oauth.add_client(DEFAULT_CLIENT_ID, DEFAULT_CLIENT_SECRET)
        self.faults = FaultInjector()
        self.uploads = UploadManager(self.store)
        self.store.false_removed_hook = self._false_removed
        self._current = threading.local()
        self._log: List[LogEntry] = []
        self._log_lock = threading.Lock()
        self.internal_errors: List[str] = []
        self._host = host
        self._port = port
        self._server: Optional[ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None
        self.client_id = DEFAULT_CLIENT_ID
        self.client_secret = DEFAULT_CLIENT_SECRET

    def _false_removed(self, email: str, f: Any) -> Optional[FaultRule]:
        rule = self.faults.false_removed(f.id, f.drive_id is not None)
        entry = getattr(self._current, "entry", None)
        if rule is not None and entry is not None:
            tag = f"{rule.id}:{rule.action}"
            entry.fault = tag if not entry.fault else f"{entry.fault},{tag}"
        return rule

    # -- lifecycle ------------------------------------------------------------------

    def start(self) -> "FakeDrive":
        handler = type("BoundHandler", (_Handler,), {"fake": self})
        self._server = _Server((self._host, self._port), handler)
        self._server.on_error = self.internal_errors.append
        self._port = self._server.server_address[1]
        self.store.base_url = self.base_url
        self._thread = threading.Thread(
            target=self._server.serve_forever, kwargs={"poll_interval": 0.02}, name="fakedrive", daemon=True
        )
        self._thread.start()
        return self

    def stop(self) -> None:
        self.faults.release_all()  # a held request ends, whatever the test did
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server.close_all_connections()
            self._server = None

    def __enter__(self) -> "FakeDrive":
        return self.start()

    def __exit__(self, *exc: Any) -> None:
        self.stop()

    @property
    def port(self) -> int:
        return self._port

    @property
    def base_url(self) -> str:
        return f"http://{self._host}:{self._port}"

    @property
    def urls(self) -> Dict[str, str]:
        b = self.base_url
        return {
            "drive_api": f"{b}/drive/v3",
            "upload_api": f"{b}/upload/drive/v3",
            "token": f"{b}/token",
            "auth": f"{b}/o/oauth2/v2/auth",
            "userinfo": f"{b}/oauth2/v3/userinfo",
            "revoke": f"{b}/revoke",
            "control": f"{b}/_control",
        }

    # -- convenience API --------------------------------------------------------------

    def add_user(self, email: str, name: Optional[str] = None, quota_limit: Optional[int] = 15 * 1024 ** 3) -> User:
        u = self.store.add_user(email, name, quota_limit)
        if self.oauth.consent_user is None:
            self.oauth.consent_user = email
        return u

    def token_for(self, email: str, scopes: Optional[Tuple[str, ...]] = None, expires_in: Optional[int] = None) -> str:
        kw: Dict[str, Any] = {"expires_in": expires_in}
        if scopes is not None:
            kw["scopes"] = tuple(scopes)
        return str(self.oauth.issue(email, **kw)["access_token"])

    def issue_tokens(self, email: str, **kw: Any) -> Dict[str, Any]:
        return self.oauth.issue(email, **kw)

    def actor(self, email: str) -> RemoteActor:
        return RemoteActor(self.store, email)

    def add_shared_drive(self, name: str, organizer: str) -> str:
        return self.store.add_drive(name, organizer).id

    def root_id(self, email: str) -> str:
        return self.store.users[email].root_id

    def tree(self, email: str, top: str = "root", include_trashed: bool = False) -> Dict[str, Dict[str, Any]]:
        return self.store.tree(email, top, include_trashed)

    def requests(self, method: Optional[str] = None, path: Optional[str] = None) -> List[LogEntry]:
        rx = re.compile(path) if path else None
        with self._log_lock:
            return [
                e for e in self._log
                if (method is None or e.method == method.upper()) and (rx is None or rx.search(e.path))
            ]

    def clear_log(self) -> None:
        with self._log_lock:
            self._log.clear()

    def add_fault(self, **kw: Any) -> FaultRule:
        return self.faults.add(**kw)

    def _log_append(self, e: LogEntry) -> None:
        with self._log_lock:
            e.seq = len(self._log) + 1
            self._log.append(e)


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    on_error: Optional[Callable[[str], None]] = None

    def handle_error(self, request: Any, client_address: Any) -> None:
        """A client that resets or drops its connection (a killed daemon, a
        fault rule, a test that closes early) is normal for a fake Drive. The
        default prints a traceback to `sys.stderr` from this thread, at any
        later moment, into whatever test then owns the stream (a CliRunner
        output a test parses). A connection error is ignored; anything else
        is recorded as an internal error, which fails the test."""
        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionError, TimeoutError, _Dropped)):
            return
        if self.on_error is not None:
            self.on_error(f"request from {client_address} (outside the handler)\n{traceback.format_exc()}")

    def __init__(self, *a: Any, **kw: Any) -> None:
        self._conns: set = set()
        self._conns_lock = threading.Lock()
        super().__init__(*a, **kw)

    def process_request(self, request: Any, client_address: Any) -> None:
        with self._conns_lock:
            self._conns.add(request)
        super().process_request(request, client_address)

    def shutdown_request(self, request: Any) -> None:
        with self._conns_lock:
            self._conns.discard(request)
        super().shutdown_request(request)

    def close_all_connections(self) -> None:
        with self._conns_lock:
            conns = list(self._conns)
        for c in conns:
            try:
                c.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


class _Dropped(Exception):
    """The fault injector closed the connection; send nothing."""


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    fake: FakeDrive  # set on the bound subclass
    server_version = "fakedrive"
    sys_version = ""

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        pass

    def setup(self) -> None:
        super().setup()
        try:
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass

    def do_GET(self) -> None:
        self._handle("GET")

    def do_POST(self) -> None:
        self._handle("POST")

    def do_PUT(self) -> None:
        self._handle("PUT")

    def do_PATCH(self) -> None:
        self._handle("PATCH")

    def do_DELETE(self) -> None:
        self._handle("DELETE")

    # -- plumbing -------------------------------------------------------------------

    def _read_body(self, limit: Optional[int] = None) -> bytes:
        """The request body. `self.body_short` tells whether less arrived
        than the request declared (the client went away mid-request): like
        any HTTP server in front of Drive, such a request is never applied."""
        self.body_short = False
        te = (self.headers.get("Transfer-Encoding") or "").lower()
        if "chunked" in te:
            out = bytearray()
            while True:
                line = self.rfile.readline()
                if not line:
                    self.body_short = True
                    break
                size = int(line.split(b";")[0].strip() or b"0", 16)
                if size == 0:
                    # trailers
                    while True:
                        t = self.rfile.readline()
                        if t in (b"\r\n", b"\n", b""):
                            break
                    break
                out.extend(self.rfile.read(size))
                self.rfile.readline()
                if limit is not None and len(out) >= limit:
                    return bytes(out[:limit])
            return bytes(out)
        n = int(self.headers.get("Content-Length") or 0)
        if limit is not None:
            n = min(n, limit)
        data = self.rfile.read(n) if n > 0 else b""
        self.body_short = len(data) < n
        return data

    def _send(self, resp: Response, truncate_at: Optional[int] = None) -> None:
        self.send_response(resp.status)
        has_ct = False
        for k, v in resp.headers.items():
            if k.lower() == "content-type":
                has_ct = True
            self.send_header(k, v)
        if not has_ct and resp.body:
            self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(resp.body)))
        # Headers and body go out in one write (avoids Nagle/delayed-ACK stalls).
        self._headers_buffer.append(b"\r\n")
        self._headers_buffer.append(resp.body if truncate_at is None else resp.body[:truncate_at])
        self.flush_headers()
        if truncate_at is not None:
            self._kill_connection()

    def _send_stalled(self, resp: Response, after_bytes: int, seconds: float) -> None:
        """Status, headers and `after_bytes` of the body, then silence for
        `seconds` with the connection open, then close (the `stall` fault)."""
        self.close_connection = True
        self.send_response(resp.status)
        for k, v in resp.headers.items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(resp.body)))
        self._headers_buffer.append(b"\r\n")
        self._headers_buffer.append(resp.body[:after_bytes])
        self.flush_headers()
        try:
            self.wfile.flush()
        except OSError:
            pass
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline and self.fake._server is not None:
            time.sleep(0.05)
        self._kill_connection()

    def _kill_connection(self) -> None:
        self.close_connection = True
        try:
            self.wfile.flush()
        except OSError:
            pass
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def _handle(self, method: str) -> None:
        try:
            self._handle_inner(method)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        except Exception:
            self.fake.internal_errors.append(f"{method} {self.path} (outside dispatch)\n{traceback.format_exc()}")
            self.close_connection = True

    def _handle_inner(self, method: str) -> None:
        fake = self.fake
        split = urlsplit(self.path)
        path = split.path
        query = parse_qs(split.query, keep_blank_values=True)
        headers = {k.lower(): v for k, v in self.headers.items()}
        if path.startswith("/_control/") or path == "/_control":
            body = self._read_body()
            try:
                resp = _control(fake, method, path, query, body)
            except Exception as exc:  # pragma: no cover - surfaced to tests
                resp = _json_response(400, {"error": f"{type(exc).__name__}: {exc}"})
            self._send(resp)
            return
        entry = LogEntry(0, fake.clock.now(), method, path, query, headers, content_type=headers.get("content-type"))
        # The duration counts from the same moment as entry.time, so time + duration is
        # when handling ended: counted from before the request line was parsed, it
        # overshot, and back-to-back requests then seemed to overlap (one too many at once).
        t_entry = time.monotonic()
        try:
            entry.peer_port = int(self.client_address[1])
        except (TypeError, ValueError, IndexError):
            pass
        rule = fake.faults.pick(
            method, path, query,
            {"error", "drop", "drop_request", "truncate", "delay", "hold", "hold_reply", "short_ack", "corrupt", "stall"}
        )
        if rule is not None:
            entry.fault = f"{rule.id}:{rule.action}"
        try:
            if rule is not None and rule.action == "drop":
                entry.body_len = 0
                fake._log_append(entry)
                self._kill_connection()
                return
            if rule is not None and rule.action == "drop_request":
                partial = self._read_body(limit=rule.after_bytes)
                entry.body_len = len(partial)
                if rule.persist_bytes and "upload_id" in query:
                    fake.uploads.persist_partial(
                        query["upload_id"][0], headers.get("content-range"), partial[: rule.persist_bytes]
                    )
                fake._log_append(entry)
                self._kill_connection()
                return
            if rule is not None and rule.action == "delay":
                time.sleep(rule.seconds)
            elif rule is not None and rule.action == "hold":
                rule.hold()
            body = self._read_body()
            entry.body_len = len(body)
            if self.body_short:
                # The client went away before its request was complete (a
                # process killed mid-send): nothing is applied, no reply.
                entry.fault = (entry.fault + "," if entry.fault else "") + "client_gone"
                fake._log_append(entry)
                self._kill_connection()
                return
            if body:
                entry.body_md5 = hashlib.md5(body).hexdigest()
                ct = (headers.get("content-type") or "").lower()
                if ct.startswith("application/json") and len(body) < 1_000_000:
                    try:
                        entry.body_json = json.loads(body)
                    except ValueError:
                        pass
                elif ct.startswith("application/x-www-form-urlencoded"):
                    entry.body_json = {k: v[0] for k, v in parse_qs(body.decode("utf-8", "replace")).items()}
            if rule is not None and rule.action == "error" and rule.raw_body is not None:
                hdrs = {"Content-Type": rule.content_type or "text/html; charset=UTF-8"}
                if rule.retry_after is not None:
                    hdrs["Retry-After"] = str(rule.retry_after)
                resp = Response(rule.status or 502, hdrs, rule.raw_body.encode("utf-8"))
            elif rule is not None and rule.action == "error":
                if rule.preset:
                    err = E.preset(rule.preset, rule.retry_after)
                else:
                    hdrs = {"Retry-After": str(rule.retry_after)} if rule.retry_after is not None else {}
                    err = ApiError(rule.status or 500, rule.reason or "backendError",
                                   rule.message or "Injected error", headers=hdrs)
                resp = _api_error_response(err)
            else:
                ctx = _Ctx(fake, method, path, query, headers, body, entry,
                           short_ack=rule is not None and rule.action == "short_ack")
                fake._current.entry = entry
                try:
                    resp = ctx.dispatch()
                finally:
                    fake._current.entry = None
            entry.status = resp.status
            entry.duration = time.monotonic() - t_entry
            fake._log_append(entry)
            if rule is not None and rule.action == "hold_reply":
                rule.hold()  # handled and logged; the answer waits for the release
            if rule is not None and rule.action == "truncate":
                self._send(resp, truncate_at=rule.after_bytes)
            elif rule is not None and rule.action == "stall":
                self._send_stalled(resp, rule.after_bytes, rule.seconds)
            elif rule is not None and rule.action == "corrupt" and rule.after_bytes < len(resp.body):
                body = bytearray(resp.body)
                body[rule.after_bytes] ^= 0xFF
                resp.body = bytes(body)
                self._send(resp)
            else:
                self._send(resp)
            entry.replied = time.monotonic()
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True


class _Ctx:
    """One request's dispatch."""

    def __init__(self, fake: FakeDrive, method: str, path: str, query: Dict[str, List[str]],
                 headers: Dict[str, str], body: bytes, entry: LogEntry, short_ack: bool = False) -> None:
        self.fake = fake
        self.store = fake.store
        self.method = method
        self.path = path
        self.query = query
        self.headers = headers
        self.body = body
        self.entry = entry
        self.short_ack = short_ack
        self.email: Optional[str] = None
        self.scopes: Tuple[str, ...] = ()

    # -- dispatch ----------------------------------------------------------------------

    def dispatch(self) -> Response:
        try:
            return self._route()
        except ApiError as e:
            return _api_error_response(e)
        except OAuthError as e:
            return _json_response(e.code, e.body())
        except NotImplementedByFake as e:
            return _not_implemented(str(e))
        except Exception:
            tb = traceback.format_exc()
            self.fake.internal_errors.append(f"{self.method} {self.path}\n{tb}")
            return _api_error_response(ApiError(500, "backendError", "Backend Error (fakedrive internal error)"))

    def _route(self) -> Response:
        m, p = self.method, self.path
        if re.fullmatch(r"/drive/v3/files/(generateIds|generateCseToken|trash)", p):
            raise NotImplementedByFake(f"{m} {p}")
        routes: List[Tuple[str, str, Callable[..., Response], bool]] = [
            ("GET", r"/drive/v3/about", self.about, True),
            ("GET", r"/drive/v3/files", self.files_list, True),
            ("POST", r"/drive/v3/files", self.files_create, True),
            ("GET", r"/drive/v3/changes/startPageToken", self.start_page_token, True),
            ("GET", r"/drive/v3/changes", self.changes_list, True),
            ("GET", r"/drive/v3/drives", self.drives_list, True),
            ("GET", r"/drive/v3/files/(?P<id>[^/]+)/export", self.files_export, True),
            ("GET", r"/_export/(?P<id>[^/]+)", self.export_link, True),
            ("POST", r"/drive/v3/files/(?P<id>[^/]+)/copy", self.files_copy, True),
            ("GET", r"/drive/v3/files/(?P<id>[^/]+)", self.files_get, True),
            ("PATCH", r"/drive/v3/files/(?P<id>[^/]+)", self.files_update, True),
            ("DELETE", r"/drive/v3/files/(?P<id>[^/]+)", self.files_delete, True),
            ("GET", r"/drive/v3/drives/(?P<id>[^/]+)", self.drives_get, True),
            ("POST", r"/upload/drive/v3/files", self.upload_create, True),
            ("PATCH", r"/upload/drive/v3/files/(?P<id>[^/]+)", self.upload_update, True),
            ("PUT", r"/upload/drive/v3/files(?:/(?P<id>[^/]+))?", self.upload_put, False),
            ("POST", r"/token", self.oauth_token, False),
            ("GET", r"/o/oauth2/v2/auth", self.oauth_authorize, False),
            ("GET", r"/oauth2/v3/userinfo", self.userinfo, False),
            ("GET", r"/oauth2/v2/userinfo", self.userinfo, False),
            ("POST", r"/revoke", self.oauth_revoke, False),
        ]
        for method, pattern, fn, needs_auth in routes:
            if method != m:
                continue
            mt = re.fullmatch(pattern, p)
            if not mt:
                continue
            # Real Drive answers a valid-looking route with a POST meant to be a PUT etc.
            if needs_auth:
                self._authenticate()
            return fn(**mt.groupdict())
        for rx in NOT_IMPLEMENTED:
            if rx.search(p):
                raise NotImplementedByFake(f"{m} {p}")
        if m == "POST" and p == "/drive/v3/drives":
            raise NotImplementedByFake(f"{m} {p}")
        return Response(
            404,
            {"Content-Type": "text/html; charset=UTF-8"},
            b"<!DOCTYPE html><html><title>Error 404 (Not Found)</title><p><b>404.</b> That\xe2\x80\x99s an error.</p>"
            b"<p>The requested URL was not found on this server.</p></html>",
        )

    # -- auth & params --------------------------------------------------------------

    def _bearer(self) -> Optional[str]:
        auth = self.headers.get("authorization")
        if auth:
            parts = auth.split(None, 1)
            if len(parts) == 2 and parts[0].lower() == "bearer":
                return parts[1].strip()
            return "__malformed__"
        q = self.query.get("access_token") or self.query.get("oauth_token")
        return q[0] if q else None

    def _authenticate(self) -> None:
        tok = self._bearer()
        if tok is None:
            raise E.login_required()
        at = self.fake.oauth.check_access(tok)
        if at is None:
            raise E.invalid_credentials()
        self.email = at.email
        self.entry.user = at.email
        self.scopes = at.scopes
        if not set(at.scopes) & DRIVE_SCOPES:
            raise E.insufficient_scopes()
        if self.method != "GET" and not set(at.scopes) & DRIVE_WRITE_SCOPES:
            raise E.insufficient_scopes()

    def _check_space_scopes(self, p: Dict[str, Any]) -> None:
        spaces = parse_spaces(p.get("spaces"))
        if (
            "appDataFolder" in spaces
            and self.store.options.appdata_space_requires_appdata_scope
            and APPDATA_SCOPE not in self.scopes
        ):
            raise E.insufficient_space_scopes()

    def _params(self, spec: Dict[str, str], extra_allowed: Tuple[str, ...] = ()) -> Dict[str, Any]:
        out: Dict[str, Any] = {}
        for name, vals in self.query.items():
            if name in STANDARD_PARAMS or name in extra_allowed:
                continue
            if name not in spec:
                if self.store.options.strict_unknown_params:
                    raise ApiError(
                        400, "invalid",
                        f'Invalid JSON payload received. Unknown name "{name}": Cannot bind query '
                        f"parameter. Field '{name}' could not be found in request message.",
                    )
                continue
            v = vals[0]
            typ = spec[name]
            if typ == "bool":
                lv = v.lower()
                if lv not in ("true", "false"):
                    raise E.invalid_value(name, message=f"Invalid value '{v}'. Values must match the following regular expression: '(true|false)'")
                out[name] = lv == "true"
            elif typ == "int":
                try:
                    out[name] = int(v)
                except ValueError:
                    raise E.invalid_value(name, message=f"Invalid value '{v}'. Values must match the following regular expression: '-?\\d+'")
            else:
                out[name] = v
        # deprecated aliases
        if out.get("supportsTeamDrives") and "supportsAllDrives" not in out:
            out["supportsAllDrives"] = True
        if out.get("includeTeamDriveItems") and "includeItemsFromAllDrives" not in out:
            out["includeItemsFromAllDrives"] = True
        if out.get("teamDriveId") and "driveId" not in out:
            out["driveId"] = out["teamDriveId"]
        if out.get("corpus") and "corpora" not in out:
            out["corpora"] = out["corpus"]
        alt = self._q("alt")
        if alt is not None and alt not in ("json", "media"):
            raise E.invalid_value("alt")
        return out

    def _q(self, name: str) -> Optional[str]:
        v = self.query.get(name)
        return v[0] if v else None

    def _fields(self) -> Optional[str]:
        return self._q("fields")

    def _json_body(self) -> Dict[str, Any]:
        if not self.body:
            return {}
        try:
            obj = json.loads(self.body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            raise E.bad_request("Invalid JSON payload received.")
        if not isinstance(obj, dict):
            raise E.bad_request("Invalid JSON payload received. Expected an object.")
        return obj

    def _check_fields(self, schema: Any = None) -> None:
        """Validate `fields` before doing anything, so a bad selection never
        leaves a half-done mutation behind."""
        fs = self._fields()
        if fs is not None:
            F.validate(F.parse(fs), schema if schema is not None else F.FILE_SCHEMA)

    def _file_response(self, f: Any, status: int = 200) -> Response:
        with self.store.lock:
            rendered = self.store.render_file(self.email or "", f)
        return _json_response(status, F.select(rendered, self._fields(), F.FILE_SCHEMA, F.DEFAULT_FILE))

    def _no_alt_media(self) -> None:
        if self._q("alt") == "media":
            raise E.invalid_value("alt")

    # -- Drive endpoints --------------------------------------------------------------

    def about(self) -> Response:
        self._params(P_ABOUT)
        self._no_alt_media()
        fs = self._fields()
        if fs is None:
            raise ApiError(400, "required", "The 'fields' parameter is required for this method.",
                           location="fields", location_type="parameter")
        return _json_response(200, F.select(self.store.about(self.email), fs, F.ABOUT_SCHEMA, None))

    def files_list(self) -> Response:
        p = self._params(P_FILE_LIST)
        self._check_space_scopes(p)
        self._no_alt_media()
        fs = self._fields()
        if fs is not None:
            F.validate(F.parse(fs), F.FILE_LIST_SCHEMA)
        out = self.store.list_files(self.email, p)
        return _json_response(200, F.select(out, fs, F.FILE_LIST_SCHEMA, F.DEFAULT_FILE_LIST))

    def files_get(self, id: str) -> Response:  # noqa: A002
        p = self._params(P_FILE_GET)
        self._check_fields()
        sa = p.get("supportsAllDrives", False)
        if self._q("alt") == "media":
            f = self.store.download(self.email, id, sa, p.get("acknowledgeAbuse", False))
            return self._media_response(f.content or b"", f.mime)
        with self.store.lock:
            f = self.store.resolve(self.email, id, sa)
            return self._file_response(f)

    def _media_response(self, data: bytes, mime: str) -> Response:
        size = len(data)
        rng = self.headers.get("range")
        base_headers = {"Content-Type": mime, "Accept-Ranges": "bytes"}
        if rng:
            m = re.fullmatch(r"\s*bytes=(\d*)-(\d*)\s*", rng)
            if m and (m.group(1) or m.group(2)):
                a, b = m.group(1), m.group(2)
                if a == "":
                    n = int(b)
                    start, end = max(0, size - n), size - 1
                else:
                    start = int(a)
                    end = min(int(b), size - 1) if b else size - 1
                if start >= size or (b and a and int(b) < start) or size == 0:
                    return Response(416, {"Content-Range": f"bytes */{size}", "Content-Type": "text/plain"},
                                    b"Requested range not satisfiable")
                h = dict(base_headers)
                h["Content-Range"] = f"bytes {start}-{end}/{size}"
                return Response(206, h, data[start:end + 1])
        return Response(200, base_headers, data)

    def files_export(self, id: str) -> Response:  # noqa: A002
        p = self._params(P_FILE_EXPORT)
        mime = p.get("mimeType")
        if not mime:
            raise E.required_param("mimeType")
        data = self.store.export(self.email, id, mime, True)
        return Response(200, {"Content-Type": mime}, data)

    def export_link(self, id: str) -> Response:  # noqa: A002
        """An exportLinks URL: the same conversion as files.export, without
        that method's 10 MB limit (docs/developer/fake-drive-assumptions.md, "exportLinks")."""
        p = self._params(P_FILE_EXPORT)
        mime = p.get("mimeType")
        if not mime:
            raise E.required_param("mimeType")
        data = self.store.export(self.email, id, mime, True, size_limit=False)
        return Response(200, {"Content-Type": mime}, data)

    def files_create(self) -> Response:
        p = self._params(P_FILE_CREATE)
        self._check_fields()
        self._no_alt_media()
        if p.get("uploadType"):
            raise E.bad_request("uploadType is only valid on the /upload URI.", location="uploadType")
        meta = self._json_body()
        f = self.store.create(self.email, meta, supports_all=p.get("supportsAllDrives", False))
        return self._file_response(f)

    def files_copy(self, id: str) -> Response:  # noqa: A002
        p = self._params(P_FILE_COPY)
        self._check_fields()
        meta = self._json_body()
        f = self.store.copy(self.email, id, meta, p.get("supportsAllDrives", False))
        return self._file_response(f)

    def files_update(self, id: str) -> Response:  # noqa: A002
        p = self._params(P_FILE_UPDATE)
        self._check_fields()
        self._no_alt_media()
        if p.get("uploadType"):
            raise E.bad_request("uploadType is only valid on the /upload URI.", location="uploadType")
        meta = self._json_body()
        f = self.store.update(
            self.email, id, meta,
            add_parents=_csv(p.get("addParents")), remove_parents=_csv(p.get("removeParents")),
            supports_all=p.get("supportsAllDrives", False),
        )
        return self._file_response(f)

    def files_delete(self, id: str) -> Response:  # noqa: A002
        p = self._params(P_FILE_DELETE)
        self.store.delete(self.email, id, p.get("supportsAllDrives", False))
        return Response(204, {}, b"")

    def start_page_token(self) -> Response:
        p = self._params(P_START_TOKEN)
        tok = self.store.start_page_token(self.email, p.get("driveId"), p.get("supportsAllDrives", False))
        out = {"kind": "drive#startPageToken", "startPageToken": tok}
        return _json_response(200, F.select(out, self._fields(), F.START_TOKEN_SCHEMA, F.DEFAULT_START_TOKEN))

    def changes_list(self) -> Response:
        p = self._params(P_CHANGES)
        self._check_space_scopes(p)
        fs = self._fields()
        if fs is not None:
            F.validate(F.parse(fs), F.CHANGE_LIST_SCHEMA)
        out = self.store.list_changes(self.email, p)
        return _json_response(200, F.select(out, fs, F.CHANGE_LIST_SCHEMA, F.DEFAULT_CHANGE_LIST))

    def drives_list(self) -> Response:
        p = self._params(P_DRIVES_LIST)
        if p.get("q"):
            raise E.invalid_value("q", message="fakedrive: drives.list q is not modelled")
        size = p.get("pageSize", 10)
        if size < 1 or size > 100:
            raise E.invalid_value("pageSize")
        out = self.store.list_drives(self.email, size, p.get("pageToken"))
        return _json_response(200, F.select(out, self._fields(), F.DRIVE_LIST_SCHEMA, F.DEFAULT_DRIVE_LIST))

    def drives_get(self, id: str) -> Response:  # noqa: A002
        self._params(P_DRIVES_GET)
        out = self.store.get_drive(self.email, id)
        return _json_response(200, F.select(out, self._fields(), F.DRIVE_SCHEMA, F.DEFAULT_DRIVE))

    # -- uploads -------------------------------------------------------------------------

    def _upload_common(self, spec: Dict[str, str]) -> Tuple[Dict[str, Any], str]:
        p = self._params(spec)
        utype = p.get("uploadType")
        if not utype:
            raise E.required_param("uploadType")
        if utype not in ("media", "multipart", "resumable"):
            raise E.invalid_value("uploadType")
        return p, utype

    def upload_create(self) -> Response:
        p, utype = self._upload_common(P_FILE_CREATE)
        self._check_fields()
        sa = p.get("supportsAllDrives", False)
        if utype == "resumable":
            return self._initiate("create", None, p)
        meta, data, mime = self._upload_payload(utype)
        f = self.store.create(self.email, meta, content=data, media_mime=mime, supports_all=sa)
        return self._file_response(f)

    def upload_update(self, id: str) -> Response:  # noqa: A002
        p, utype = self._upload_common(P_FILE_UPDATE)
        self._check_fields()
        sa = p.get("supportsAllDrives", False)
        if utype == "resumable":
            return self._initiate("update", id, p)
        meta, data, mime = self._upload_payload(utype)
        f = self.store.update(
            self.email, id, meta, add_parents=_csv(p.get("addParents")),
            remove_parents=_csv(p.get("removeParents")), content=data, media_mime=mime, supports_all=sa,
        )
        return self._file_response(f)

    def _upload_payload(self, utype: str) -> Tuple[Dict[str, Any], bytes, Optional[str]]:
        ct = self.headers.get("content-type") or ""
        if utype == "media":
            return {}, self.body, ct.split(";")[0].strip() or None
        return parse_multipart(ct, self.body)

    def _initiate(self, kind: str, file_id: Optional[str], p: Dict[str, Any]) -> Response:
        meta = self._json_body()
        q = [(k, v) for k, vs in self.query.items() for v in vs if k not in ("access_token", "oauth_token")]
        s = self.fake.uploads.initiate(
            self.email, kind, file_id, meta, p.get("supportsAllDrives", False),
            _csv(p.get("addParents")), _csv(p.get("removeParents")), self.headers, self._fields(),
            urlencode(q),
        )
        path = "/upload/drive/v3/files" + (f"/{file_id}" if file_id else "")
        loc = f"{self.fake.base_url}{path}?{s.query}&upload_id={s.id}"
        return Response(200, {"Location": loc, "X-GUploader-UploadID": s.id, "Content-Type": "text/plain; charset=utf-8"}, b"")

    def upload_put(self, id: Optional[str] = None) -> Response:  # noqa: A002
        sid = self._q("upload_id")
        if not sid:
            raise E.required_param("upload_id")
        s = self.fake.uploads.get(sid)
        # The session URI carries the original request's parameters.
        self._params(P_FILE_UPDATE if s.kind == "update" else P_FILE_CREATE, extra_allowed=("upload_id",))
        self.email = s.email
        self.entry.user = s.email
        status, hdrs, f, s = self.fake.uploads.put(sid, self.headers.get("content-range"), self.body, self.short_ack)
        if f is None:
            return Response(status, dict(hdrs, **{"Content-Type": "text/plain; charset=utf-8"}), b"")
        with self.store.lock:
            rendered = self.store.render_file(s.email, f)
        return _json_response(status, F.select(rendered, s.fields, F.FILE_SCHEMA, F.DEFAULT_FILE), hdrs)

    # -- OAuth ------------------------------------------------------------------------------

    def _form(self) -> Dict[str, str]:
        ct = (self.headers.get("content-type") or "").lower()
        if ct.startswith("application/json"):
            obj = self._json_body()
            return {k: str(v) for k, v in obj.items()}
        form = {k: v[0] for k, v in parse_qs(self.body.decode("utf-8", "replace"), keep_blank_values=True).items()}
        return form

    def oauth_token(self) -> Response:
        out = self.fake.oauth.token(self._form())
        return _json_response(200, out, {"Cache-Control": "no-cache, no-store, max-age=0, must-revalidate", "Pragma": "no-cache"})

    def oauth_authorize(self) -> Response:
        q = {k: v[0] for k, v in self.query.items()}
        status, hdrs, body = self.fake.oauth.authorize(q)
        return Response(status, hdrs, body)

    def oauth_revoke(self) -> Response:
        form = self._form()
        tok = form.get("token") or self._q("token")
        if self.fake.oauth.revoke(tok):
            return _json_response(200, {})
        return _json_response(400, {"error": "invalid_token", "error_description": "Token expired or revoked"})

    def userinfo(self) -> Response:
        tok = self._bearer()
        at = self.fake.oauth.check_access(tok)
        if at is None or not set(at.scopes) & IDENTITY_SCOPES:
            return _json_response(
                401, {"error": "invalid_request", "error_description": "Invalid Credentials"},
                {"WWW-Authenticate": 'Bearer realm="https://accounts.google.com/", error="invalid_token"'},
            )
        self.entry.user = at.email
        u = self.store.users[at.email]
        given, _, family = u.name.partition(" ")
        out = {
            "sub": u.sub, "name": u.name, "given_name": given, "picture": f"{self.fake.base_url}/_photos/{u.permission_id}.png",
            "email": u.email, "email_verified": True,
        }
        if family:
            out["family_name"] = family
        return _json_response(200, out)


def _csv(v: Optional[str]) -> Optional[List[str]]:
    if v is None:
        return None
    return [x.strip() for x in v.split(",") if x.strip()]


def _not_implemented(what: str) -> Response:
    body = json.dumps({"fakedrive_not_implemented": what,
                       "hint": "This endpoint exists in real Drive but the fake does not model it."}).encode()
    return Response(501, {"Content-Type": "application/x-fakedrive-not-implemented", "X-Fakedrive-Not-Implemented": "1"}, body)


# ---------------------------------------------------------------------------
# /_control/ API
# ---------------------------------------------------------------------------


def _control(fake: FakeDrive, method: str, path: str, query: Dict[str, List[str]], body: bytes) -> Response:
    data = json.loads(body.decode("utf-8")) if body else {}
    sub = path[len("/_control"):].strip("/")
    if sub == "log" and method == "GET":
        return _json_response(200, [e.to_dict() for e in fake.requests()])
    if sub == "log" and method == "DELETE":
        fake.clear_log()
        return _json_response(200, {})
    if sub == "faults" and method == "POST":
        r = fake.faults.add(**data)
        return _json_response(200, {"id": r.id})
    if sub == "faults" and method == "GET":
        return _json_response(200, [{k: v for k, v in r.to_dict().items()} for r in fake.faults.rules()])
    if sub == "faults" and method == "DELETE":
        fake.faults.clear()
        return _json_response(200, {})
    if sub == "options" and method == "GET":
        return _json_response(200, dataclasses.asdict(fake.options))
    if sub == "options" and method == "POST":
        known = {f.name for f in dataclasses.fields(fake.options)}
        unknown = sorted(set(data) - known)
        if unknown:
            return _json_response(400, {"error": f"unknown options {unknown}"})
        for k, v in data.items():
            setattr(fake.options, k, v)
        return _json_response(200, dataclasses.asdict(fake.options))
    if sub == "users" and method == "POST":
        u = fake.add_user(data["email"], data.get("name"), data.get("quota_limit", 15 * 1024 ** 3))
        return _json_response(200, {"email": u.email, "root_id": u.root_id, "permission_id": u.permission_id})
    if sub == "tokens" and method == "POST":
        kw: Dict[str, Any] = {}
        if "scopes" in data:
            kw["scopes"] = tuple(data["scopes"])
        if "expires_in" in data:
            kw["expires_in"] = data["expires_in"]
        return _json_response(200, fake.issue_tokens(data["email"], **kw))
    if sub == "tokens/expire" and method == "POST":
        fake.oauth.expire_all()
        return _json_response(200, {})
    if sub == "tokens/revoke" and method == "POST":
        fake.oauth.revoke_user(data["email"])
        return _json_response(200, {})
    if sub == "oauth/deny-next" and method == "POST":
        fake.oauth.deny_next += int(data.get("count", 1))
        return _json_response(200, {})
    if sub == "clock" and method == "POST":
        fake.clock.advance(float(data.get("advance", 0)))
        return _json_response(200, {"now": fake.clock.now()})
    if sub == "uploads/expire" and method == "POST":
        fake.uploads.expire_all()
        return _json_response(200, {})
    if sub == "drives" and method == "POST":
        return _json_response(200, {"id": fake.add_shared_drive(data["name"], data["organizer"])})
    if sub == "tree" and method == "GET":
        email = query["email"][0]
        top = query.get("top", ["root"])[0]
        return _json_response(200, fake.tree(email, top))
    if sub == "actor" and method == "POST":
        actor = fake.actor(data["as"])
        op = data["op"]
        if op.startswith("_") or not hasattr(actor, op):
            return _json_response(400, {"error": f"unknown actor op {op}"})
        args = dict(data.get("args") or {})
        if "content_b64" in args:
            args["content"] = base64.b64decode(args.pop("content_b64"))
        elif isinstance(args.get("content"), str):
            args["content"] = args["content"].encode()
        try:
            result = getattr(actor, op)(**args)
        except ApiError as e:
            return _json_response(e.code, e.body())
        return _json_response(200, {"result": result})
    if sub == "options" and method == "GET":
        return _json_response(200, dataclasses.asdict(fake.options))
    if sub == "options" and method == "POST":
        unknown = [k for k in data if not hasattr(fake.options, k)]
        if unknown:
            return _json_response(400, {"error": f"unknown options {unknown}"})
        for k, v in data.items():
            setattr(fake.options, k, v)
        return _json_response(200, dataclasses.asdict(fake.options))
    if sub == "reset" and method == "POST":
        fake.faults.clear()
        fake.clear_log()
        return _json_response(200, {})
    return _json_response(404, {"error": f"unknown control endpoint {method} {path}"})
