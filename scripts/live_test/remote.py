#!/usr/bin/env python3
"""The "other client" for a live yagds run: change and read Google Drive
directly over the Drive v3 REST API (httpx), without yagds's sync engine.

    python scripts/live_test/remote.py --config-dir DIR --account EMAIL [--scope PATH] [--qps N] COMMAND ...

Every command prints one line of JSON on stdout (an error too: {"error": ...}).
Exit status: 0 done, 1 failed, 2 refused (account mismatch, scope, missing --yes).

Authentication is yagds's own stored login for DIR: AuthManager loads the
account's refresh token and client id/secret from DIR/settings.db (or the
YAGDS_CLIENT_ID/SECRET environment) and refreshes the access token the way
the daemon does. The API URLs come from yagds.core.config.get_endpoints(DIR):
Google's by default, overridden by DIR/endpoints.json and the YAGDS_*_API_BASE
variables (the tests point them at tests/fakedrive). No token is ever printed.

Safety:
* every command first calls about.get and refuses to run unless the
  signed-in account's email equals --account;
* every write refuses a target outside --scope (a My Drive path prefix,
  matched by whole components; "/" means all of My Drive); without --scope
  every write is refused. An item named by --id is located by walking its
  parents up to My Drive's root, so --id cannot bypass the scope;
* empty-trash empties the whole account's trash, which no path scope can
  confine: it needs --scope / and --yes. delete-forever needs --yes;
* 429, 5xx and 403 rateLimitExceeded/userRateLimitExceeded are retried with
  exponential backoff (Retry-After honoured); requests are capped at --qps.

Paths are resolved by name from My Drive's root ("/A/b.txt" or "A/b.txt").
Two siblings with one name make a path ambiguous: the command fails with
their ids, and --id ID names the item instead.
"""

from __future__ import annotations

import argparse
import email.utils
import hashlib
import json
import mimetypes
import os
import random
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple

_REPO = Path(__file__).resolve().parents[2]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

import httpx  # noqa: E402

from yagds.drive.auth import AuthError, AuthManager  # noqa: E402
from yagds.core.config import (  # noqa: E402
    MIME_GOOGLE_DOC,
    MIME_GOOGLE_FOLDER,
    MIME_GOOGLE_SHEET,
    MIME_GOOGLE_SLIDES,
    UPLOAD_CHUNK_MULTIPLE,
    guard_endpoints,
    guard_url,
    is_google_doc_mime,
)
from yagds.core.db import SettingsDB  # noqa: E402

MiB = 1024 * 1024
RESUMABLE_THRESHOLD = 5 * MiB  # above this, put/update use a resumable session
DEFAULT_CHUNK_SIZE = 8 * MiB  # resumable chunk (a multiple of 256 KiB)
FILE_FIELDS = "id,name,mimeType,size,md5Checksum,modifiedTime,parents,trashed"
LIST_FIELDS = f"nextPageToken,files({FILE_FIELDS})"
RATE_REASONS = ("rateLimitExceeded", "userRateLimitExceeded")
RETRY_STATUSES = (429, 500, 502, 503, 504)
DOC_TYPES = {"doc": MIME_GOOGLE_DOC, "sheet": MIME_GOOGLE_SHEET, "slides": MIME_GOOGLE_SLIDES}

Path_ = Tuple[str, ...]


class ToolError(Exception):
    """A failed command (exit status 1)."""

    exit_code = 1


class Refused(ToolError):
    """A command the safety rules refuse (exit status 2)."""

    exit_code = 2


class HttpError(ToolError):
    def __init__(self, status: int, reason: str, message: str) -> None:
        super().__init__(f"HTTP {status} {reason}: {message}".strip())
        self.status = status
        self.reason = reason


# -- paths ---------------------------------------------------------------------------------------


def split_path(path: str) -> Path_:
    """"/A/b.txt" -> ("A", "b.txt"); "" and "/" are My Drive's root."""
    parts = tuple(p for p in str(path).split("/") if p not in ("", "."))
    if ".." in parts:
        raise ToolError(f"'..' is not allowed in a Drive path: {path!r}")
    return parts


def show(parts: Path_) -> str:
    return "/" + "/".join(parts)


def parse_scope(scope: Optional[str]) -> Optional[Path_]:
    if scope is None:
        return None
    if not str(scope).strip():
        raise Refused("--scope is empty; give a My Drive path, or / for all of My Drive")
    return split_path(scope)


def rfc3339(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def parse_rfc3339(s: str) -> float:
    return datetime.strptime(s.replace("Z", "+0000"), "%Y-%m-%dT%H:%M:%S.%f%z").timestamp() if "." in s \
        else datetime.strptime(s.replace("Z", "+0000"), "%Y-%m-%dT%H:%M:%S%z").timestamp()


def q_string(value: str) -> str:
    """A string literal for the files.list q language."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def md5_file(path: Path, block: int = MiB) -> str:
    h = hashlib.md5()
    with open(path, "rb") as f:
        while True:
            b = f.read(block)
            if not b:
                return h.hexdigest()
            h.update(b)


def _retry_after(resp: httpx.Response) -> Optional[float]:
    raw = resp.headers.get("retry-after")
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        when = email.utils.parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        return None
    return max(0.0, when.timestamp() - time.time())


def _error_of(resp: httpx.Response) -> Tuple[str, str]:
    """(reason, message) of a Google error body; never echoes headers."""
    try:
        body = resp.json()
    except ValueError:
        return "", (resp.text or "")[:200].replace("\n", " ")
    err = body.get("error") if isinstance(body, dict) else None
    if isinstance(err, dict):
        reasons = [e.get("reason") for e in err.get("errors") or [] if isinstance(e, dict)]
        reason = next((r for r in reasons if r), None) or str(err.get("status") or "")
        return reason, str(err.get("message") or "")[:300]
    if isinstance(err, str):
        return err, str(body.get("error_description") or "")[:300]
    if isinstance(body, dict) and body.get("fakedrive_not_implemented"):
        return "notImplemented", str(body["fakedrive_not_implemented"])
    return "", ""


# -- the client ----------------------------------------------------------------------------------


class Drive:
    """Drive v3 over httpx with yagds's stored login for one account.

    Opening checks the account with about.get (Refused on a mismatch)."""

    def __init__(
        self,
        config_dir: os.PathLike,
        account: str,
        *,
        scope: Optional[str] = None,
        qps: float = 5.0,
        transport: Optional[httpx.BaseTransport] = None,
        sleep: Callable[[float], None] = time.sleep,
        max_retries: int = 8,
        backoff_base: float = 1.0,
        backoff_cap: float = 64.0,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        resumable_threshold: int = RESUMABLE_THRESHOLD,
        page_size: int = 1000,
    ) -> None:
        cfg = Path(config_dir).expanduser()
        settings_path = cfg / "settings.db"
        if not settings_path.is_file():
            raise ToolError(f"no yagds settings.db in {cfg} (wrong --config-dir?)")
        if chunk_size <= 0 or chunk_size % UPLOAD_CHUNK_MULTIPLE:
            raise ToolError("chunk size must be a positive multiple of 262144")
        if qps <= 0:
            raise ToolError("--qps must be positive")
        self.config_dir = cfg.resolve()
        self.wanted = account.strip()
        self.scope = parse_scope(scope)
        self.qps = qps
        self.sleep = sleep
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.backoff_cap = backoff_cap
        self.chunk_size = chunk_size
        self.resumable_threshold = resumable_threshold
        self.page_size = max(1, min(1000, page_size))
        self._rate_lock = threading.Lock()
        self._next_slot = 0.0
        self._root_id: Optional[str] = None
        self.requests_sent = 0

        self.settings = SettingsDB(settings_path)
        matches = [a for a in self.settings.list_accounts() if a.email.lower() == self.wanted.lower()]
        if not matches:
            raise Refused(f"{self.wanted} is not an account in {self.config_dir}")
        self.account = matches[0]
        self.auth = AuthManager(settings_db=self.settings, config_dir=self.config_dir)
        self.endpoints = guard_endpoints(self.auth.endpoints)
        self.drive_api = self.endpoints.drive_api
        self.upload_api = self.endpoints.upload_api

        client_kw: Dict[str, Any] = {} if transport is None else {"trust_env": False, "transport": transport}
        self.http = httpx.Client(timeout=httpx.Timeout(120.0, connect=20.0), follow_redirects=False, **client_kw)

        self.about = self.check_account()

    def close(self) -> None:
        self.http.close()

    def __enter__(self) -> "Drive":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    # -- account ------------------------------------------------------------------------------

    def check_account(self) -> Dict[str, Any]:
        about = self.request("GET", f"{self.drive_api}/about",
                             params={"fields": "user(displayName,emailAddress,permissionId),storageQuota"}).json()
        actual = str((about.get("user") or {}).get("emailAddress") or "")
        if actual.lower() != self.wanted.lower():
            raise Refused(f"the stored login for {self.wanted} acts as {actual or 'an unknown account'}: refusing")
        return about

    # -- HTTP -----------------------------------------------------------------------------------

    def _token(self, refresh_after: Optional[str] = None) -> str:
        try:
            if refresh_after is not None:
                return self.auth.refresh_access_token(self.account.id, token_used=refresh_after)
            return self.auth.get_valid_access_token(self.account.id)
        except AuthError as exc:
            # The message can carry the token endpoint's body; keep only its error code.
            raise ToolError(f"cannot get an access token: {exc.error or exc.status or type(exc).__name__}") from None

    def _throttle(self) -> None:
        with self._rate_lock:
            now = time.monotonic()
            wait = self._next_slot - now
            self._next_slot = max(now, self._next_slot) + 1.0 / self.qps
        if wait > 0:
            self.sleep(wait)

    def _backoff(self, attempt: int, resp: Optional[httpx.Response]) -> None:
        delay = min(self.backoff_cap, self.backoff_base * (2 ** attempt)) + random.uniform(0, self.backoff_base)
        ra = _retry_after(resp) if resp is not None else None
        if ra is not None:
            delay = max(delay, ra)
        self.sleep(delay)

    @staticmethod
    def _retryable(resp: httpx.Response) -> bool:
        if resp.status_code in RETRY_STATUSES:
            return True
        return resp.status_code == 403 and _error_of(resp)[0] in RATE_REASONS

    def request(self, method: str, url: str, *, params: Optional[Dict[str, Any]] = None,
                json_body: Any = None, content: Optional[bytes] = None, headers: Optional[Dict[str, str]] = None,
                ok: Sequence[int] = (200, 201, 204), retry: bool = True, stream: bool = False) -> httpx.Response:
        """One API call with auth, the qps cap and retries. Raises HttpError
        for a status not in `ok`. With stream=True the caller must close it."""
        guard_url(url)
        token = self._token()
        refreshed = False
        attempt = 0
        while True:
            self._throttle()
            hdrs = dict(headers or {})
            hdrs["Authorization"] = f"Bearer {token}"
            self.requests_sent += 1
            try:
                req = self.http.build_request(method, url, params=params, json=json_body, content=content, headers=hdrs)
                resp = self.http.send(req, stream=stream)
            except httpx.TransportError as exc:
                if not retry or attempt >= self.max_retries:
                    raise ToolError(f"{method} failed: {type(exc).__name__}") from None
                self._backoff(attempt, None)
                attempt += 1
                continue
            if resp.status_code in ok:
                return resp
            if stream:
                resp.read()
                resp.close()
            if resp.status_code == 401 and not refreshed:
                token = self._token(refresh_after=token)
                refreshed = True
                continue
            if retry and attempt < self.max_retries and self._retryable(resp):
                self._backoff(attempt, resp)
                attempt += 1
                continue
            reason, message = _error_of(resp)
            raise HttpError(resp.status_code, reason, message)

    def api(self, method: str, path: str, **kw: Any) -> Dict[str, Any]:
        resp = self.request(method, f"{self.drive_api}{path}", **kw)
        return resp.json() if resp.content else {}

    # -- lookups ------------------------------------------------------------------------------

    def root_id(self) -> str:
        if self._root_id is None:
            self._root_id = str(self.api("GET", "/files/root", params={"fields": "id"})["id"])
        return self._root_id

    def get(self, file_id: str, fields: str = FILE_FIELDS) -> Dict[str, Any]:
        return self.api("GET", f"/files/{file_id}", params={"fields": fields})

    def list_query(self, q: str, page_size: Optional[int] = None) -> Iterator[Dict[str, Any]]:
        token: Optional[str] = None
        while True:
            params: Dict[str, Any] = {"q": q, "fields": LIST_FIELDS, "pageSize": page_size or self.page_size}
            if token:
                params["pageToken"] = token
            page = self.api("GET", "/files", params=params)
            yield from page.get("files") or []
            token = page.get("nextPageToken")
            if not token:
                return

    def children(self, parent_id: str, name: Optional[str] = None, trashed: Optional[bool] = False) -> List[Dict[str, Any]]:
        q = f"{q_string(parent_id)} in parents"
        if name is not None:
            q += f" and name = {q_string(name)}"
        if trashed is not None:
            q += f" and trashed = {'true' if trashed else 'false'}"
        items = list(self.list_query(q))
        if name is not None:  # name = '...' may match case-insensitively: keep exact names only
            items = [f for f in items if f.get("name") == name]
        return items

    def resolve(self, path: str, *, include_trashed: bool = False) -> Dict[str, Any]:
        """The item at a My Drive path. Intermediate folders must not be
        trashed; with include_trashed the last component may be."""
        parts = split_path(path)
        if not parts:
            item = self.get("root")
            item["path"] = "/"
            return item
        parent = self.root_id()
        item: Dict[str, Any] = {}
        for i, name in enumerate(parts):
            last = i == len(parts) - 1
            found = self.children(parent, name, trashed=None if (last and include_trashed) else False)
            if last and include_trashed and len(found) > 1:
                found = [f for f in found if f.get("trashed")] or found
            if not found:
                raise ToolError(f"not found: {show(parts[:i + 1])}")
            if len(found) > 1:
                ids = ", ".join(f["id"] for f in found)
                raise ToolError(f"ambiguous: {len(found)} items named {show(parts[:i + 1])} ({ids}); use --id")
            item = found[0]
            if not last and item.get("mimeType") != MIME_GOOGLE_FOLDER:
                raise ToolError(f"not a folder: {show(parts[:i + 1])}")
            parent = item["id"]
        item["path"] = show(parts)
        return item

    def path_of(self, file_id: str) -> Optional[Path_]:
        """The My Drive path of an id (walking parents), or None when the
        item is not in My Drive (shared with me, a shared drive)."""
        root = self.root_id()
        names: List[str] = []
        cur = self.get(file_id, "id,name,parents")
        for _ in range(200):
            if cur["id"] == root:
                return tuple(reversed(names))
            parents = cur.get("parents") or []
            if not parents:
                return None
            names.append(str(cur["name"]))
            if parents[0] == root:
                return tuple(reversed(names))
            cur = self.get(parents[0], "id,name,parents")
        return None

    def target(self, path: Optional[str], file_id: Optional[str], *, include_trashed: bool = False) -> Tuple[Dict[str, Any], Optional[Path_]]:
        """(item, its path) from a path or an --id."""
        if bool(path) == bool(file_id):
            raise ToolError("give a remote path or --id, not both")
        if file_id:
            item = self.get(file_id)
            where = self.path_of(file_id)
            item["path"] = show(where) if where is not None else None
            return item, where
        item = self.resolve(path or "", include_trashed=include_trashed)
        return item, split_path(path or "")

    # -- scope --------------------------------------------------------------------------------

    def check_scope(self, where: Optional[Path_], *, inside: bool = True, what: str = "write") -> None:
        """Refuse a write whose target is not under --scope. inside=True
        (changing an existing item) needs a path strictly below the scope;
        inside=False (a folder to create into) also accepts the scope itself."""
        if self.scope is None:
            raise Refused(f"{what} refused: no --scope given (writes need --scope PATH)")
        if where is None:
            raise Refused(f"{what} refused: the item is not in My Drive, so not under --scope {show(self.scope)}")
        n = len(self.scope)
        if tuple(where[:n]) != self.scope or (inside and len(where) <= n):
            raise Refused(f"{what} refused: {show(where)} is outside --scope {show(self.scope)}")

    # -- tree ---------------------------------------------------------------------------------

    def tree(self, root: Optional[str] = None, method: str = "auto") -> Dict[str, Any]:
        """Every non-trashed item under a folder (My Drive's root by default).

        "flat" lists the whole drive (trashed = false) in pages and rebuilds
        the tree from parents: ~N/1000 requests. "bfs" lists folder by folder.
        "auto" is flat for My Drive's root, bfs for a folder."""
        top = self.root_item(root)
        top_id = top["id"]
        if method == "auto":
            method = "flat" if top_id == self.root_id() else "bfs"
        by_parent: Dict[str, List[Dict[str, Any]]] = {}
        if method == "flat":
            for f in self.list_query("trashed = false"):
                for p in f.get("parents") or []:
                    by_parent.setdefault(p, []).append(f)
        elif method == "bfs":
            pending = [top_id]
            while pending:
                fid = pending.pop()
                kids = list(self.list_query(f"{q_string(fid)} in parents and trashed = false"))
                by_parent[fid] = kids
                pending.extend(k["id"] for k in kids if k.get("mimeType") == MIME_GOOGLE_FOLDER)
        else:
            raise ToolError(f"unknown tree method {method!r}")

        items: List[Dict[str, Any]] = []
        stack: List[Tuple[str, str]] = [(top_id, "")]
        seen = {top_id}
        while stack:
            fid, prefix = stack.pop()
            for f in by_parent.get(fid, []):
                path = f"{prefix}/{f['name']}" if prefix else str(f["name"])
                entry = {
                    "path": path, "name": f["name"], "id": f["id"], "parentId": fid, "mimeType": f.get("mimeType"),
                    "size": int(f["size"]) if f.get("size") is not None else None,
                    "md5Checksum": f.get("md5Checksum"), "modifiedTime": f.get("modifiedTime"),
                }
                items.append(entry)
                if f.get("mimeType") == MIME_GOOGLE_FOLDER and f["id"] not in seen:
                    seen.add(f["id"])
                    stack.append((f["id"], path))
        items.sort(key=lambda e: (e["path"], e["id"]))
        files = [e for e in items if e["mimeType"] != MIME_GOOGLE_FOLDER and not is_google_doc_mime(e["mimeType"])]
        return {
            "root": top.get("path") or top_id, "root_id": top_id, "method": method, "items": items,
            "count": len(items), "files": len(files),
            "folders": sum(1 for e in items if e["mimeType"] == MIME_GOOGLE_FOLDER),
            "google": sum(1 for e in items if is_google_doc_mime(e["mimeType"])),
            "bytes": sum(e["size"] or 0 for e in files),
        }

    def root_item(self, root: Optional[str]) -> Dict[str, Any]:
        """--root: "" / None / "/" / "root" is My Drive; a value starting with
        "/" is a path; otherwise an id is tried first, then a path."""
        if not root or root in ("/", "root"):
            item = self.get(self.root_id(), "id,name,mimeType")
            item["path"] = "/"
            return item
        if not root.startswith("/"):
            try:
                item = self.get(root, "id,name,mimeType")
                if item.get("mimeType") != MIME_GOOGLE_FOLDER:
                    raise ToolError(f"not a folder: {root}")
                where = self.path_of(item["id"])
                item["path"] = show(where) if where is not None else None
                return item
            except HttpError as exc:
                if exc.status not in (400, 404):
                    raise
        item = self.resolve(root)
        if item.get("mimeType") != MIME_GOOGLE_FOLDER:
            raise ToolError(f"not a folder: {root}")
        return item

    # -- writes -------------------------------------------------------------------------------

    def mkdir(self, path: str) -> Dict[str, Any]:
        """Create a folder and any missing parents (mkdir -p)."""
        parts = split_path(path)
        if not parts:
            raise ToolError("mkdir needs a path below My Drive's root")
        self.check_scope(parts, inside=False, what="mkdir")
        parent = self.root_id()
        created = False
        fid = parent
        for i, name in enumerate(parts):
            found = self.children(parent, name)
            folders = [f for f in found if f.get("mimeType") == MIME_GOOGLE_FOLDER]
            if len(folders) > 1:
                raise ToolError(f"ambiguous: {len(folders)} folders named {show(parts[:i + 1])}")
            if folders:
                fid = folders[0]["id"]
            else:
                self.check_scope(parts[:i + 1], inside=False, what="mkdir")
                made = self.api("POST", "/files", params={"fields": FILE_FIELDS},
                                json_body={"name": name, "mimeType": MIME_GOOGLE_FOLDER, "parents": [parent]})
                fid = made["id"]
                created = True
            parent = fid
        return {"id": fid, "path": show(parts), "created": created}

    def _parent_for_new(self, remote_path: str, allow_duplicate: bool) -> Tuple[str, str, Path_]:
        parts = split_path(remote_path)
        if not parts:
            raise ToolError("a file path below My Drive's root is needed")
        self.check_scope(parts, what="create")
        if len(parts) == 1:
            parent = self.root_id()
        else:
            p = self.resolve(show(parts[:-1]))
            if p.get("mimeType") != MIME_GOOGLE_FOLDER:
                raise ToolError(f"not a folder: {show(parts[:-1])}")
            parent = p["id"]
        if not allow_duplicate and self.children(parent, parts[-1]):
            raise ToolError(f"{show(parts)} exists (use update, or --allow-duplicate for a same-named sibling)")
        return parent, parts[-1], parts

    def put(self, local: os.PathLike, remote_path: str, *, allow_duplicate: bool = False) -> Dict[str, Any]:
        src = Path(local)
        if not src.is_file():
            raise ToolError(f"not a regular file: {src}")
        parent, name, parts = self._parent_for_new(remote_path, allow_duplicate)
        meta = {"name": name, "parents": [parent]}
        out = self._upload("POST", f"{self.upload_api}/files", src, meta)
        out["path"] = show(parts)
        return out

    def update(self, local: os.PathLike, remote_path: Optional[str] = None, file_id: Optional[str] = None) -> Dict[str, Any]:
        src = Path(local)
        if not src.is_file():
            raise ToolError(f"not a regular file: {src}")
        item, where = self.target(remote_path, file_id)
        self.check_scope(where, what="update")
        if item.get("mimeType") == MIME_GOOGLE_FOLDER or is_google_doc_mime(item.get("mimeType")):
            raise ToolError(f"{item.get('path') or item['id']} is a folder or a Google-native file: no content to update")
        out = self._upload("PATCH", f"{self.upload_api}/files/{item['id']}", src, {})
        out["path"] = item.get("path")
        if out["id"] != item["id"]:
            raise ToolError(f"update returned another id ({out['id']} for {item['id']})")
        return out

    def _upload(self, method: str, url: str, src: Path, meta: Dict[str, Any]) -> Dict[str, Any]:
        st = src.stat()
        size = st.st_size
        meta = dict(meta, modifiedTime=rfc3339(st.st_mtime))
        mime = mimetypes.guess_type(src.name)[0] or "application/octet-stream"
        local_md5 = md5_file(src)
        if size > self.resumable_threshold:
            res = self._resumable(method, url, src, size, mime, meta)
            kind, chunks = "resumable", res.pop("_chunks")
        else:
            boundary = "yagds-live-" + uuid.uuid4().hex
            body = b"".join([
                f"--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n".encode(),
                json.dumps(meta).encode(),
                f"\r\n--{boundary}\r\nContent-Type: {mime}\r\n\r\n".encode(),
                src.read_bytes(),
                f"\r\n--{boundary}--".encode(),
            ])
            res = self.request(method, url, params={"uploadType": "multipart", "fields": FILE_FIELDS}, content=body,
                               headers={"Content-Type": f"multipart/related; boundary={boundary}"}).json()
            kind, chunks = "multipart", 1
        if src.stat().st_size != size:
            raise ToolError(f"{src} changed size while it was uploaded")
        return {
            "id": res.get("id"), "name": res.get("name"), "size": int(res.get("size") or 0),
            "md5Checksum": res.get("md5Checksum"), "md5_local": local_md5,
            "md5_ok": res.get("md5Checksum") == local_md5, "modifiedTime": res.get("modifiedTime"),
            "upload": kind, "requests": chunks,
        }

    def _resumable(self, method: str, url: str, src: Path, size: int, mime: str, meta: Dict[str, Any]) -> Dict[str, Any]:
        restarts = 0
        while True:
            init = self.request(method, url, params={"uploadType": "resumable", "fields": FILE_FIELDS}, json_body=meta,
                                headers={"X-Upload-Content-Type": mime, "X-Upload-Content-Length": str(size)})
            session = init.headers.get("location")
            if not session:
                raise ToolError("the resumable upload answer carried no session URI")
            guard_url(session)
            try:
                return self._send_chunks(session, src, size)
            except _SessionGone:
                restarts += 1
                if restarts > 2:
                    raise ToolError("the upload session expired three times") from None

    def _send_chunks(self, session: str, src: Path, size: int) -> Dict[str, Any]:
        offset = 0
        puts = 0
        failures = 0
        with open(src, "rb") as f:
            while True:
                f.seek(offset)
                data = f.read(self.chunk_size)
                end = offset + len(data) - 1
                hdr = {"Content-Range": f"bytes {offset}-{end}/{size}"}
                try:
                    resp = self.request("PUT", session, content=data, headers=hdr, ok=(200, 201, 308), retry=False)
                    puts += 1
                except (HttpError, ToolError) as exc:
                    status = getattr(exc, "status", None)
                    if status in (404, 410):
                        raise _SessionGone() from None
                    if status is not None and status not in RETRY_STATUSES and getattr(exc, "reason", "") not in RATE_REASONS:
                        raise
                    failures += 1
                    if failures > self.max_retries:
                        raise
                    self._backoff(failures - 1, None)
                    resp = self._status_query(session, size)
                if resp.status_code in (200, 201):
                    out = resp.json()
                    out["_chunks"] = puts
                    return out
                rng = resp.headers.get("range")
                offset = int(rng.rsplit("-", 1)[1]) + 1 if rng else 0

    def _status_query(self, session: str, size: int) -> httpx.Response:
        try:
            return self.request("PUT", session, content=b"", headers={"Content-Range": f"bytes */{size}"},
                                ok=(200, 201, 308))
        except HttpError as exc:
            if exc.status in (404, 410):
                raise _SessionGone() from None
            raise

    def rename(self, path: Optional[str], file_id: Optional[str], new_name: str, *, allow_duplicate: bool = False) -> Dict[str, Any]:
        if not new_name or "/" in new_name:
            raise ToolError("the new name must be one path component")
        item, where = self.target(path, file_id)
        self.check_scope(where, what="rename")
        assert where is not None
        if not allow_duplicate and any(f["id"] != item["id"] for f in self.children(item["parents"][0], new_name)):
            raise ToolError(f"{new_name!r} exists next to it (use --allow-duplicate)")
        res = self.api("PATCH", f"/files/{item['id']}", params={"fields": FILE_FIELDS}, json_body={"name": new_name})
        return {"id": res["id"], "old_name": item["name"], "name": res["name"], "path": show(where[:-1] + (new_name,))}

    def move(self, path: Optional[str], file_id: Optional[str], dest_folder: str, *, allow_duplicate: bool = False) -> Dict[str, Any]:
        item, where = self.target(path, file_id)
        self.check_scope(where, what="move (source)")
        assert where is not None
        dest_parts = split_path(dest_folder)
        self.check_scope(dest_parts, inside=False, what="move (destination)")
        dest = self.resolve(dest_folder) if dest_parts else {"id": self.root_id(), "mimeType": MIME_GOOGLE_FOLDER}
        if dest.get("mimeType") != MIME_GOOGLE_FOLDER:
            raise ToolError(f"not a folder: {dest_folder}")
        if item.get("mimeType") == MIME_GOOGLE_FOLDER and tuple(dest_parts[:len(where)]) == tuple(where):
            raise ToolError("cannot move a folder into itself")
        if not allow_duplicate and self.children(dest["id"], item["name"]):
            raise ToolError(f"{item['name']!r} exists in {show(dest_parts)} (use --allow-duplicate)")
        old = ",".join(item.get("parents") or [])
        res = self.api("PATCH", f"/files/{item['id']}", params={"fields": FILE_FIELDS, "addParents": dest["id"],
                                                                 "removeParents": old}, json_body={})
        return {"id": res["id"], "from": show(where), "to": show(dest_parts + (item["name"],))}

    def set_trashed(self, path: Optional[str], file_id: Optional[str], trashed: bool) -> Dict[str, Any]:
        item, where = self.target(path, file_id, include_trashed=not trashed)
        self.check_scope(where, what="untrash" if not trashed else "trash")
        res = self.api("PATCH", f"/files/{item['id']}", params={"fields": FILE_FIELDS}, json_body={"trashed": trashed})
        return {"id": res["id"], "path": show(where) if where is not None else None, "trashed": res.get("trashed")}

    def delete_forever(self, path: Optional[str], file_id: Optional[str], yes: bool) -> Dict[str, Any]:
        if not yes:
            raise Refused("delete-forever is permanent: add --yes")
        item, where = self.target(path, file_id, include_trashed=True)
        self.check_scope(where, what="delete-forever")
        self.request("DELETE", f"{self.drive_api}/files/{item['id']}")
        return {"id": item["id"], "path": show(where) if where is not None else None, "deleted": True}

    def mkdoc(self, name: str, kind: str, parent: Optional[str] = None) -> Dict[str, Any]:
        if kind not in DOC_TYPES:
            raise ToolError(f"--type must be one of {sorted(DOC_TYPES)}")
        parent_parts = split_path(parent or "")
        self.check_scope(parent_parts + (name,), what="mkdoc")
        pid = self.resolve(parent)["id"] if parent_parts else self.root_id()
        res = self.api("POST", "/files", params={"fields": FILE_FIELDS},
                       json_body={"name": name, "mimeType": DOC_TYPES[kind], "parents": [pid]})
        return {"id": res["id"], "name": res["name"], "mimeType": res.get("mimeType"), "path": show(parent_parts + (name,))}

    def empty_trash(self, yes: bool) -> Dict[str, Any]:
        if not yes:
            raise Refused("empty-trash is permanent: add --yes")
        if self.scope != ():
            raise Refused("empty-trash empties the whole account's trash: it needs --scope / (all of My Drive)")
        self.request("DELETE", f"{self.drive_api}/files/trash")
        return {"emptied": True}

    # -- reads --------------------------------------------------------------------------------

    def download(self, remote_path: Optional[str], file_id: Optional[str], local: os.PathLike, *, force: bool = False) -> Dict[str, Any]:
        item, _where = self.target(remote_path, file_id)
        if item.get("mimeType") == MIME_GOOGLE_FOLDER or is_google_doc_mime(item.get("mimeType")):
            raise ToolError(f"{item.get('path') or item['id']} is a folder or a Google-native file: no content to download")
        dst = Path(local)
        if dst.exists() and not force:
            raise ToolError(f"{dst} exists (use --force)")
        tmp = dst.with_name(f".{dst.name}.{os.getpid()}.part")
        for attempt in range(self.max_retries + 1):
            h = hashlib.md5()
            n = 0
            try:
                resp = self.request("GET", f"{self.drive_api}/files/{item['id']}", params={"alt": "media"}, stream=True)
                try:
                    with open(tmp, "wb") as out:
                        for block in resp.iter_bytes(MiB):
                            out.write(block)
                            h.update(block)
                            n += len(block)
                finally:
                    resp.close()
                if item.get("md5Checksum") != h.hexdigest():
                    raise ToolError(f"download failed: MD5 checksum mismatch for {dst}")
                break
            except httpx.TransportError:
                if attempt >= self.max_retries:
                    tmp.unlink(missing_ok=True)
                    raise ToolError("download failed: connection errors") from None
                self._backoff(attempt, None)
            except BaseException:
                tmp.unlink(missing_ok=True)
                raise
        os.replace(tmp, dst)
        if item.get("modifiedTime"):
            ts = parse_rfc3339(item["modifiedTime"])
            os.utime(dst, (ts, ts))
        return {"id": item["id"], "path": item.get("path"), "local": str(dst), "size": n,
                "md5Checksum": item.get("md5Checksum"), "md5_local": h.hexdigest(),
                "md5_ok": True}

    def revisions(self, remote_path: Optional[str], file_id: Optional[str]) -> Dict[str, Any]:
        item, _where = self.target(remote_path, file_id)
        revs: List[Dict[str, Any]] = []
        token: Optional[str] = None
        while True:
            params: Dict[str, Any] = {"fields": "nextPageToken,revisions(id,modifiedTime,size,md5Checksum,keepForever)",
                                      "pageSize": 1000}
            if token:
                params["pageToken"] = token
            page = self.api("GET", f"/files/{item['id']}/revisions", params=params)
            for r in page.get("revisions") or []:
                revs.append({k: r.get(k) for k in ("id", "modifiedTime", "size", "md5Checksum", "keepForever")})
            token = page.get("nextPageToken")
            if not token:
                break
        return {"id": item["id"], "path": item.get("path"), "revisions": revs}

    def about_summary(self) -> Dict[str, Any]:
        user = self.about.get("user") or {}
        return {"email": user.get("emailAddress"), "displayName": user.get("displayName"),
                "permissionId": user.get("permissionId"), "storageQuota": self.about.get("storageQuota") or {}}


class _SessionGone(Exception):
    """The resumable session answered 404/410: start a new one."""


# -- CLI -----------------------------------------------------------------------------------------


def parse_size(text: str) -> int:
    t = str(text).strip().upper().rstrip("B").rstrip("I")
    mult = {"K": 1024, "M": MiB, "G": 1024 * MiB}.get(t[-1:], 1)
    return int(float(t[:-1] if t[-1:] in "KMG" else t) * mult)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="remote.py", description=__doc__.split("\n\n")[0])
    ap.add_argument("--config-dir", required=True, help="the yagds config dir holding the signed-in account")
    ap.add_argument("--account", required=True, help="the email the stored login must act as")
    ap.add_argument("--scope", help="My Drive path prefix writes are confined to ('/' = all of My Drive)")
    ap.add_argument("--qps", type=float, default=5.0, help="request rate cap (default 5)")
    ap.add_argument("--chunk-size", default=str(DEFAULT_CHUNK_SIZE), help="resumable chunk size (default 8M)")
    ap.add_argument("--resumable-threshold", default=str(RESUMABLE_THRESHOLD), help="resumable above this size (default 5M)")
    ap.add_argument("--page-size", type=int, default=1000, help="files.list pageSize (default 1000)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    t = sub.add_parser("tree", help="recursive listing of My Drive or a folder")
    t.add_argument("--root", help="folder ID or PATH (default My Drive)")
    t.add_argument("--method", choices=("auto", "flat", "bfs"), default="auto")

    m = sub.add_parser("mkdir", help="create a folder and missing parents")
    m.add_argument("path")

    p = sub.add_parser("put", help="upload a new file")
    p.add_argument("local")
    p.add_argument("remote_path")
    p.add_argument("--allow-duplicate", action="store_true", help="create it even if the name exists (same-named sibling)")

    u = sub.add_parser("update", help="new content for an existing file (same id)")
    u.add_argument("local")
    u.add_argument("remote_path", nargs="?")
    u.add_argument("--id")

    r = sub.add_parser("rename", help="rename in place")
    r.add_argument("remote_path", nargs="?")
    r.add_argument("new_name")
    r.add_argument("--id")
    r.add_argument("--allow-duplicate", action="store_true")

    mv = sub.add_parser("move", help="move into another folder")
    mv.add_argument("remote_path", nargs="?")
    mv.add_argument("dest_folder")
    mv.add_argument("--id")
    mv.add_argument("--allow-duplicate", action="store_true")

    for name in ("trash", "untrash", "delete-forever", "revisions"):
        x = sub.add_parser(name)
        x.add_argument("remote_path", nargs="?")
        x.add_argument("--id")
        if name == "delete-forever":
            x.add_argument("--yes", action="store_true")

    d = sub.add_parser("mkdoc", help="an empty Google Doc, Sheet or Slides")
    d.add_argument("name")
    d.add_argument("--type", required=True, choices=sorted(DOC_TYPES))
    d.add_argument("--parent")

    g = sub.add_parser("get", help="download a file")
    g.add_argument("remote_path", nargs="?")
    g.add_argument("local")
    g.add_argument("--id")
    g.add_argument("--force", action="store_true")

    sub.add_parser("about", help="the signed-in account and its quota")
    e = sub.add_parser("empty-trash", help="permanently empty the account's trash (needs --scope / --yes)")
    e.add_argument("--yes", action="store_true")
    return ap


def run(args: argparse.Namespace, **drive_kw: Any) -> Dict[str, Any]:
    with Drive(args.config_dir, args.account, scope=args.scope, qps=args.qps,
               chunk_size=parse_size(args.chunk_size), resumable_threshold=parse_size(args.resumable_threshold),
               page_size=args.page_size, **drive_kw) as drive:
        c = args.cmd
        if c == "about":
            out = drive.about_summary()
        elif c == "tree":
            out = drive.tree(args.root, args.method)
        elif c == "mkdir":
            out = drive.mkdir(args.path)
        elif c == "put":
            out = drive.put(args.local, args.remote_path, allow_duplicate=args.allow_duplicate)
        elif c == "update":
            out = drive.update(args.local, args.remote_path, args.id)
        elif c == "rename":
            out = drive.rename(args.remote_path, args.id, args.new_name, allow_duplicate=args.allow_duplicate)
        elif c == "move":
            out = drive.move(args.remote_path, args.id, args.dest_folder, allow_duplicate=args.allow_duplicate)
        elif c in ("trash", "untrash"):
            out = drive.set_trashed(args.remote_path, args.id, c == "trash")
        elif c == "delete-forever":
            out = drive.delete_forever(args.remote_path, args.id, args.yes)
        elif c == "mkdoc":
            out = drive.mkdoc(args.name, args.type, args.parent)
        elif c == "get":
            out = drive.download(args.remote_path, args.id, args.local, force=args.force)
        elif c == "revisions":
            out = drive.revisions(args.remote_path, args.id)
        elif c == "empty-trash":
            out = drive.empty_trash(args.yes)
        else:  # pragma: no cover - argparse rejects it
            raise ToolError(f"unknown command {c}")
        out = dict(out)
        out.setdefault("account", drive.about_summary()["email"])
        out["command"] = c
        return out


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        out = run(args)
    except ToolError as exc:
        print(json.dumps({"command": args.cmd, "error": str(exc), "refused": isinstance(exc, Refused)}))
        return exc.exit_code
    except Exception as exc:  # still one JSON line (a local OSError, TestModeViolation, sqlite...)
        print(json.dumps({"command": args.cmd, "error": f"{type(exc).__name__}: {str(exc)[:300]}", "refused": False}))
        return 1
    print(json.dumps(out, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
