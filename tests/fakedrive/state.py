"""In-memory Drive state: users, shared drives, files, permissions, change log.

Every public method takes the store lock. The HTTP handler and the remote
actor API both go through the same operations, so a change made by "another
client" produces exactly the change-log entries an HTTP request would.

Change log model
----------------
Each mutation appends a ChangeRecord with a global sequence number (the
user-corpus page token space) and, for items in a shared drive, a per-drive
sequence number (the driveId page token space). The two spaces never
overlap, so a client that sends a My Drive token with driveId (or the
reverse) gets a 400 instead of silently reading the wrong window.

Each record carries its audience: every user who could see the item before
or after the change. changes.list for a user walks the records after the
token, keeps the latest record per item, and renders the item's CURRENT
state, which is how Drive reports changes. An item that no longer exists or
is no longer visible comes back as removed=true.
"""

from __future__ import annotations

import base64
import hashlib
import json
import random
import threading
import time
import urllib.parse
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

from . import errors as E
from .errors import ApiError, NotImplementedByFake
from .query import compile_query, required_name

FOLDER = "application/vnd.google-apps.folder"
SHORTCUT = "application/vnd.google-apps.shortcut"
GOOGLE_PREFIX = "application/vnd.google-apps."
DOC = "application/vnd.google-apps.document"
SHEET = "application/vnd.google-apps.spreadsheet"
SLIDES = "application/vnd.google-apps.presentation"
DRAWING = "application/vnd.google-apps.drawing"
FORM = "application/vnd.google-apps.form"

EXPORT_FORMATS: Dict[str, List[str]] = {
    DOC: [
        "application/rtf", "application/vnd.oasis.opendocument.text", "text/html", "application/pdf",
        "text/markdown", "application/epub+zip", "application/zip",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document", "text/plain",
    ],
    SHEET: [
        "application/x-vnd.oasis.opendocument.spreadsheet", "text/tab-separated-values", "application/pdf",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "text/csv", "application/zip",
        "application/vnd.oasis.opendocument.spreadsheet",
    ],
    SLIDES: [
        "application/vnd.oasis.opendocument.presentation", "application/pdf",
        "application/vnd.openxmlformats-officedocument.presentationml.presentation", "text/plain",
    ],
    DRAWING: ["image/svg+xml", "image/png", "application/pdf", "image/jpeg"],
    FORM: ["application/zip"],
}
EXPORT_SIZE_LIMIT = 10 * 1024 * 1024

ROLE_RANK = {"reader": 1, "commenter": 2, "writer": 3, "fileOrganizer": 4, "organizer": 5, "owner": 6}
ID_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

CREATE_WRITABLE = {
    "name", "mimeType", "parents", "description", "starred", "modifiedTime", "createdTime",
    "properties", "appProperties", "shortcutDetails", "originalFilename", "folderColorRgb",
    "contentHints", "writersCanShare", "viewedByMeTime", "copyRequiresWriterPermission", "kind",
    "contentRestrictions",
}
UPDATE_WRITABLE = (CREATE_WRITABLE - {"parents", "createdTime", "shortcutDetails"}) | {"trashed"}


# ---------------------------------------------------------------------------
# Time
# ---------------------------------------------------------------------------


class Clock:
    """Injectable clock. Real time plus an offset, or frozen at a value."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._offset = 0.0
        self._frozen: Optional[float] = None

    def now(self) -> float:
        with self._lock:
            base = self._frozen if self._frozen is not None else time.time()
            return base + self._offset

    def advance(self, seconds: float) -> None:
        with self._lock:
            self._offset += seconds

    def freeze(self, at: Optional[float] = None) -> None:
        with self._lock:
            self._frozen = at if at is not None else time.time()
            self._offset = 0.0


def rfc3339(t: float) -> str:
    dt = datetime.fromtimestamp(t, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def parse_rfc3339(s: str) -> float:
    if not isinstance(s, str) or not s:
        raise ValueError(s)
    txt = s.strip()
    if txt.endswith("Z") or txt.endswith("z"):
        txt = txt[:-1] + "+00:00"
    dt = datetime.fromisoformat(txt)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def _truthy(v: Any) -> bool:
    return v is True


_SAME = object()  # sentinel: "the file did not change corpus"


# ---------------------------------------------------------------------------
# Options
# ---------------------------------------------------------------------------


@dataclass
class Options:
    """Behaviour switches. Each is listed in docs/developer/fake-drive-assumptions.md with the
    live check that would settle it. Defaults are the stricter / harder for
    a client choice where the docs are silent."""

    strict_unknown_params: bool = True
    strict_unknown_body_fields: bool = True
    strict_chunk_multiple: bool = True
    strict_all_drives_flags: bool = True
    name_eq_case_insensitive: bool = True
    descendant_changes_on_trash: bool = False
    descendant_changes_on_move: bool = False
    descendant_changes_on_share: bool = False
    descendant_changes_on_delete: bool = False
    rename_bumps_modified_time: bool = False
    upload_session_ttl: float = 7 * 24 * 3600
    access_token_ttl: int = 3599
    auth_code_ttl: float = 600
    upload_complete_status: int = 200
    files_list_default_page_size: int = 100
    # The changes guide: "certain changes are only reflected in the shared
    # drive change log and never in the user's change log". Off (the
    # default), shared-drive file changes reach only that drive's feed
    # (changes.list?driveId=...); the user feed carries changeType=drive
    # entries only. On, they also reach the user feed when both all-drives
    # flags are set, so a client sees the same change twice.
    shared_drive_file_changes_in_user_feed: bool = False
    # The appdata guide: to use the appDataFolder space "you must request
    # access to the https://www.googleapis.com/auth/drive.appdata scope".
    # On (the default), files.list and changes.list naming appDataFolder in
    # `spaces` answer 403 for a token without that scope, even when it holds
    # the full drive scope. Off, such requests succeed (appData is empty).
    appdata_space_requires_appdata_scope: bool = True
    # The files.list reference allows a page to be "incomplete" while a
    # nextPageToken is set. On, every files.list page holds at most half
    # of pageSize items (at least one), so a listing loop that stops on a
    # short page misses items.
    files_list_short_pages: bool = False


# ---------------------------------------------------------------------------
# Entities
# ---------------------------------------------------------------------------


@dataclass
class User:
    email: str
    name: str
    permission_id: str
    root_id: str
    quota_limit: Optional[int] = 15 * 1024 ** 3
    sub: str = ""


@dataclass
class Drive:
    id: str
    name: str
    created: float
    members: Dict[str, str]
    seq_base: int
    seq: int
    hidden: bool = False
    deleted: bool = False


@dataclass
class FileObj:
    id: str
    name: str
    mime: str
    parents: List[str]
    owner: Optional[str]
    drive_id: Optional[str]
    created: float
    modified: float
    version: int = 1
    content: Optional[bytes] = None
    head_rev: Optional[str] = None
    explicitly_trashed: bool = False
    trashed_time: Optional[float] = None
    trashing_user: Optional[str] = None
    starred_by: Set[str] = field(default_factory=set)
    permissions: Dict[str, str] = field(default_factory=dict)
    shared_times: Dict[str, float] = field(default_factory=dict)
    sharing_user: Dict[str, str] = field(default_factory=dict)
    description: Optional[str] = None
    properties: Dict[str, str] = field(default_factory=dict)
    app_properties: Dict[str, str] = field(default_factory=dict)
    shortcut_target: Optional[str] = None
    original_filename: Optional[str] = None
    abusive: bool = False
    deleted: bool = False
    is_root: bool = False
    last_modifying: Optional[str] = None
    order: int = 0

    @property
    def is_folder(self) -> bool:
        return self.mime == FOLDER

    @property
    def is_shortcut(self) -> bool:
        return self.mime == SHORTCUT

    @property
    def is_google(self) -> bool:
        return self.mime.startswith(GOOGLE_PREFIX)

    @property
    def is_blob(self) -> bool:
        return not self.is_google


@dataclass
class ChangeRecord:
    """One entry in the change log.

    A record belongs to one or more corpora: the user corpus (My Drive and
    shared-with-me, `user_corpus`) and/or shared drives (`dseqs`, drive id
    -> that drive's sequence number). A file that moves between corpora is
    recorded in both, so the source feed learns it left and the destination
    feed learns it arrived. Whether an entry reads as removed is decided when
    it is rendered, from the file's current location, so the answer never
    depends on how old the client's page token is."""

    gseq: int
    dseqs: Dict[str, int]
    user_corpus: bool
    kind: str  # "file" or "drive"
    target: str
    time: float
    audience: frozenset


# ---------------------------------------------------------------------------
# Store
# ---------------------------------------------------------------------------


class Store:
    def __init__(self, seed: int = 0, clock: Optional[Clock] = None, options: Optional[Options] = None) -> None:
        self.lock = threading.RLock()
        self.rng = random.Random(seed)
        self.clock = clock or Clock()
        self.options = options or Options()
        self.users: Dict[str, User] = {}
        self.drives: Dict[str, Drive] = {}
        self.files: Dict[str, FileObj] = {}
        self.changes: List[ChangeRecord] = []
        self.gseq = 1000
        self._next_drive_base = 5_000_000
        self._order = 0
        self.base_url = "http://127.0.0.1"
        # Hook installed by the fault injector: (email, file) -> bool.
        # Returns a truthy fault rule when a false removal fires for f.
        self.false_removed_hook: Optional[Callable[[str, FileObj], Any]] = None

    # -- ids ----------------------------------------------------------------

    def _rand(self, n: int, alphabet: str = ID_ALPHABET) -> str:
        return "".join(self.rng.choice(alphabet) for _ in range(n))

    def new_file_id(self) -> str:
        while True:
            fid = "1" + self._rand(32)
            if fid not in self.files:
                return fid

    def new_root_id(self) -> str:
        while True:
            rid = "0A" + self._rand(17, ID_ALPHABET[:62])
            if rid not in self.files and rid not in self.drives:
                return rid

    def new_token(self, prefix: str, n: int = 40) -> str:
        return prefix + self._rand(n)

    # -- users & drives -------------------------------------------------------

    def add_user(self, email: str, name: Optional[str] = None, quota_limit: Optional[int] = 15 * 1024 ** 3) -> User:
        with self.lock:
            if email in self.users:
                return self.users[email]
            root_id = self.new_root_id()
            now = self.clock.now()
            user = User(
                email=email,
                name=name or email.split("@")[0].title(),
                permission_id=self._rand(20, "0123456789"),
                root_id=root_id,
                quota_limit=quota_limit,
                sub=self._rand(21, "0123456789"),
            )
            self.users[email] = user
            root = FileObj(
                id=root_id, name="My Drive", mime=FOLDER, parents=[], owner=email, drive_id=None,
                created=now, modified=now, is_root=True, last_modifying=email,
            )
            self._add_file(root)
            return user

    def user(self, email: str) -> User:
        if email not in self.users:
            raise KeyError(f"no such fake user {email!r}")
        return self.users[email]

    def add_drive(self, name: str, organizer: str, drive_id: Optional[str] = None) -> Drive:
        with self.lock:
            self.user(organizer)
            did = drive_id or self.new_root_id()
            base = self._next_drive_base
            self._next_drive_base += 1_000_000
            now = self.clock.now()
            d = Drive(id=did, name=name, created=now, members={organizer: "organizer"}, seq_base=base, seq=base)
            self.drives[did] = d
            root = FileObj(
                id=did, name="Drive", mime=FOLDER, parents=[], owner=None, drive_id=did,
                created=now, modified=now, is_root=True, last_modifying=organizer,
            )
            self._add_file(root)
            self._record_drive(d, set())
            return d

    def _add_file(self, f: FileObj) -> None:
        self._order += 1
        f.order = self._order
        self.files[f.id] = f

    # -- relationships --------------------------------------------------------

    def _self_and_ancestors(self, f: FileObj) -> Iterable[FileObj]:
        seen = set()
        stack = [f]
        while stack:
            g = stack.pop()
            if g.id in seen:
                continue
            seen.add(g.id)
            yield g
            for pid in g.parents:
                p = self.files.get(pid)
                if p is not None and not p.deleted:
                    stack.append(p)

    def children(self, fid: str) -> List[FileObj]:
        return [f for f in self.files.values() if not f.deleted and fid in f.parents]

    def descendants(self, f: FileObj) -> List[FileObj]:
        out: List[FileObj] = []
        seen = {f.id}
        stack = [f.id]
        while stack:
            pid = stack.pop()
            for c in self.children(pid):
                if c.id in seen:
                    continue
                seen.add(c.id)
                out.append(c)
                stack.append(c.id)
        return out

    def role(self, email: str, f: FileObj) -> Optional[str]:
        if f.deleted:
            return None
        best: Optional[str] = None

        def better(r: Optional[str]) -> None:
            nonlocal best
            if r and (best is None or ROLE_RANK[r] > ROLE_RANK[best]):
                best = r

        if f.drive_id:
            d = self.drives.get(f.drive_id)
            if d is None or d.deleted:
                return None
            better(d.members.get(email))
            for g in self._self_and_ancestors(f):
                better(g.permissions.get(email))
            return best
        for g in self._self_and_ancestors(f):
            if g.owner == email:
                if g is f:
                    return "owner"
                # Owning a folder gives edit access to what others put in
                # it, not ownership: no trash, no delete (files.delete:
                # "Permanently deletes a file owned by the user").
                better("writer")
            better(g.permissions.get(email))
        return best

    def _is_member(self, email: str, drive_id: str) -> bool:
        d = self.drives.get(drive_id)
        return d is not None and not d.deleted and email in d.members

    def visible(self, email: str, f: Optional[FileObj]) -> bool:
        return f is not None and self.role(email, f) is not None

    def is_trashed(self, f: FileObj) -> bool:
        return any(g.explicitly_trashed for g in self._self_and_ancestors(f))

    def shared_with_me(self, email: str, f: FileObj) -> bool:
        return (
            f.drive_id is None
            and f.owner != email
            and email in f.permissions
            and not f.is_root
        )

    def in_my_drive(self, email: str, f: FileObj) -> bool:
        if f.drive_id is not None:
            return False
        root = self.users[email].root_id
        return any(g.id == root for g in self._self_and_ancestors(f))

    def audience(self, f: FileObj) -> Set[str]:
        return {u for u in self.users if self.role(u, f) is not None}

    # -- capabilities -----------------------------------------------------------

    def capabilities(self, email: str, f: FileObj, role: Optional[str] = None) -> Dict[str, bool]:
        role = role or self.role(email, f)
        rk = ROLE_RANK.get(role or "", 0)
        folder = f.is_folder
        in_drive = f.drive_id is not None
        can_edit = rk >= ROLE_RANK["writer"]
        organizer = role == "organizer"
        owner = role == "owner"
        if in_drive:
            can_trash = rk >= ROLE_RANK["fileOrganizer"]
            can_delete = organizer
            can_move_within = rk >= ROLE_RANK["fileOrganizer"]
            can_move_out = organizer
        else:
            can_trash = owner
            can_delete = owner
            can_move_within = can_edit
            can_move_out = owner
        if f.is_root:
            can_trash = can_delete = can_move_within = can_move_out = False
        caps = {
            "canAddChildren": folder and can_edit,
            "canComment": rk >= ROLE_RANK["commenter"],
            "canCopy": (not folder) and rk >= 1,
            "canDelete": can_delete,
            "canDownload": rk >= 1,
            "canEdit": can_edit,
            "canListChildren": folder and rk >= 1,
            "canModifyContent": can_edit and not folder,
            "canMoveItemWithinDrive": can_move_within,
            "canMoveItemOutOfDrive": can_move_out,
            "canMoveChildrenWithinDrive": folder and can_move_within,
            "canMoveChildrenOutOfDrive": folder and can_move_out,
            "canReadRevisions": can_edit,
            "canRemoveChildren": folder and can_edit,
            "canRename": can_edit and not f.is_root,
            "canShare": can_edit,
            "canTrash": can_trash,
            "canUntrash": can_trash,
            "canAddMyDriveParent": False,
            "canRemoveMyDriveParent": (not in_drive) and (not owner) and rk >= 1 and bool(f.parents),
            "canChangeCopyRequiresWriterPermission": can_edit,
            "canChangeViewersCanCopyContent": can_edit,
            "canModifyContentRestriction": can_edit,
            "canReadLabels": rk >= 1,
            "canModifyLabels": can_edit,
            "canAcceptOwnership": False,
        }
        if in_drive:
            caps["canReadDrive"] = rk >= 1
            caps["canDeleteChildren"] = folder and organizer
            caps["canTrashChildren"] = folder and rk >= ROLE_RANK["fileOrganizer"]
            caps["canAddFolderFromAnotherDrive"] = folder and can_edit
        return caps

    # -- rendering --------------------------------------------------------------

    def user_resource(self, email: str, viewer: Optional[str]) -> Dict[str, Any]:
        u = self.users.get(email)
        name = u.name if u else email
        return {
            "kind": "drive#user",
            "displayName": name,
            "photoLink": f"{self.base_url}/_photos/{(u.permission_id if u else 'x')}.png",
            "me": email == viewer,
            "permissionId": u.permission_id if u else "0",
            "emailAddress": email,
        }

    def render_file(self, email: str, f: FileObj) -> Dict[str, Any]:
        role = self.role(email, f)
        out: Dict[str, Any] = {
            "kind": "drive#file",
            "id": f.id,
            "name": f.name,
            "mimeType": f.mime,
            "starred": email in f.starred_by,
            "trashed": self.is_trashed(f),
            "explicitlyTrashed": f.explicitly_trashed,
            "createdTime": rfc3339(f.created),
            "modifiedTime": rfc3339(f.modified),
            "version": str(f.version),
            "spaces": ["drive"],
            "viewedByMe": f.owner == email,
            "hasThumbnail": False,
            "thumbnailVersion": "0",
            "isAppAuthorized": True,
            "writersCanShare": True,
            "copyRequiresWriterPermission": False,
            "viewersCanCopyContent": True,
            "hasAugmentedPermissions": False,
            "capabilities": self.capabilities(email, f, role),
            "webViewLink": f"{self.base_url}/_view/{f.id}",
            "iconLink": f"{self.base_url}/_icons/{f.mime}",
        }
        visible_parents = [p for p in f.parents if self.visible(email, self.files.get(p))]
        if visible_parents:
            out["parents"] = visible_parents
        perms = {e: r for e, r in f.permissions.items()}
        if f.drive_id:
            # files reference: ownedByMe and shared are "Not populated for
            # items in shared drives"; owners is not either.
            out["driveId"] = f.drive_id
            out["teamDriveId"] = f.drive_id
        else:
            out["ownedByMe"] = f.owner == email
            out["shared"] = bool(perms)
            if f.owner:
                out["owners"] = [self.user_resource(f.owner, email)]
        if self.shared_with_me(email, f):
            out["sharedWithMeTime"] = rfc3339(f.shared_times.get(email, f.created))
            if f.sharing_user.get(email):
                out["sharingUser"] = self.user_resource(f.sharing_user[email], email)
        if f.last_modifying:
            out["lastModifyingUser"] = self.user_resource(f.last_modifying, email)
            out["modifiedByMe"] = f.last_modifying == email
            if f.last_modifying == email:
                out["modifiedByMeTime"] = rfc3339(f.modified)
        if f.explicitly_trashed and f.trashed_time is not None:
            out["trashedTime"] = rfc3339(f.trashed_time)
            if f.trashing_user:
                out["trashingUser"] = self.user_resource(f.trashing_user, email)
        if f.description is not None:
            out["description"] = f.description
        if f.properties:
            out["properties"] = dict(f.properties)
        if f.app_properties:
            out["appProperties"] = dict(f.app_properties)
        if ROLE_RANK.get(role or "", 0) >= ROLE_RANK["writer"] and f.drive_id is None:
            plist = []
            if f.owner:
                plist.append(self._perm_resource(f.owner, "owner"))
            for e, r in perms.items():
                plist.append(self._perm_resource(e, r))
            out["permissions"] = plist
            out["permissionIds"] = [p["id"] for p in plist]
        if f.is_blob and not f.is_folder:
            data = f.content or b""
            out["size"] = str(len(data))
            out["quotaBytesUsed"] = str(len(data)) if f.drive_id is None else "0"
            out["md5Checksum"] = hashlib.md5(data).hexdigest()
            out["sha1Checksum"] = hashlib.sha1(data).hexdigest()
            out["sha256Checksum"] = hashlib.sha256(data).hexdigest()
            out["headRevisionId"] = f.head_rev
            out["originalFilename"] = f.original_filename or f.name
            if "." in f.name and not f.name.startswith(".") or f.name.count(".") > 1:
                ext = f.name.rsplit(".", 1)[-1]
                out["fileExtension"] = ext
                parts = f.name.split(".")
                out["fullFileExtension"] = ".".join(parts[1:]) if len(parts) > 1 else ext
            out["webContentLink"] = f"{self.base_url}/_download/{f.id}"
        else:
            out["quotaBytesUsed"] = "0"
        if f.is_google and not f.is_folder and not f.is_shortcut:
            out["size"] = str(len(f.content or b""))
            fmts = EXPORT_FORMATS.get(f.mime, [])
            if fmts:
                # Real export links live on another host (docs.google.com),
                # not under files.export: the fake serves them at its own
                # /_export path (docs/developer/fake-drive-assumptions.md, "exportLinks").
                out["exportLinks"] = {
                    m: f"{self.base_url}/_export/{f.id}?mimeType={urllib.parse.quote(m, safe='')}" for m in fmts
                }
        if f.is_shortcut and f.shortcut_target:
            tgt = self.files.get(f.shortcut_target)
            sd = {"targetId": f.shortcut_target}
            if tgt is not None:
                sd["targetMimeType"] = tgt.mime
            out["shortcutDetails"] = sd
        return out

    def _perm_resource(self, email: str, role: str) -> Dict[str, Any]:
        u = self.users.get(email)
        return {
            "kind": "drive#permission",
            "id": u.permission_id if u else "0",
            "type": "user",
            "emailAddress": email,
            "role": role,
            "displayName": u.name if u else email,
            "deleted": False,
            "pendingOwner": False,
        }

    def render_drive(self, email: str, d: Drive) -> Dict[str, Any]:
        role = d.members.get(email)
        rk = ROLE_RANK.get(role or "", 0)
        org = role == "organizer"
        return {
            "kind": "drive#drive",
            "id": d.id,
            "name": d.name,
            "createdTime": rfc3339(d.created),
            "hidden": d.hidden,
            "themeId": "abacus",
            "colorRgb": "#4285f4",
            "capabilities": {
                "canAddChildren": rk >= 3, "canComment": rk >= 2, "canCopy": rk >= 1,
                "canDeleteDrive": org, "canDownload": rk >= 1, "canEdit": rk >= 3,
                "canListChildren": rk >= 1, "canManageMembers": org, "canReadRevisions": rk >= 3,
                "canRename": rk >= 3, "canRenameDrive": org, "canChangeDriveBackground": org,
                "canShare": rk >= 4, "canDeleteChildren": org, "canTrashChildren": rk >= 4,
                "canResetDriveRestrictions": org,
                "canChangeCopyRequiresWriterPermissionRestriction": org,
                "canChangeDomainUsersOnlyRestriction": org,
                "canChangeDriveMembersOnlyRestriction": org,
                "canChangeSharingFoldersRequiresOrganizerPermissionRestriction": org,
                "canChangeDownloadRestriction": org,
            },
            "restrictions": {
                "adminManagedRestrictions": False, "copyRequiresWriterPermission": False,
                "domainUsersOnly": False, "driveMembersOnly": False,
                "sharingFoldersRequiresOrganizerPermission": False,
            },
        }

    # -- resolution ---------------------------------------------------------------

    def resolve(self, email: str, file_id: str, supports_all: bool, location: str = "fileId") -> FileObj:
        """Look a file up as `email` would see it, 404 otherwise."""
        if file_id == "appDataFolder":
            # The appData alias is real in Drive; the fake does not model it.
            raise NotImplementedByFake(f"appDataFolder alias as {location}")
        fid = self.users[email].root_id if file_id == "root" else file_id
        f = self.files.get(fid)
        if f is None or f.deleted or not self.visible(email, f):
            raise E.file_not_found(file_id, location)
        if f.drive_id and not supports_all:
            raise E.file_not_found(file_id, location)
        return f

    def _require(self, email: str, f: FileObj, cap: str) -> None:
        if not self.capabilities(email, f).get(cap):
            raise E.insufficient_permissions(f.id)

    # -- change recording ---------------------------------------------------------

    def _record(self, f: FileObj, before: Set[str], prev_drive: Any = _SAME) -> None:
        """Record a change to f. `prev_drive` is the drive id (None for My
        Drive) f was in before this operation, when it may have moved."""
        aud = frozenset(before | self.audience(f))
        corpora = {f.drive_id}
        if prev_drive is not _SAME:
            corpora.add(prev_drive)
        self.gseq += 1
        dseqs: Dict[str, int] = {}
        for did in corpora:
            if did is not None and did in self.drives:
                d = self.drives[did]
                d.seq += 1
                dseqs[did] = d.seq
        self.changes.append(
            ChangeRecord(self.gseq, dseqs, None in corpora, "file", f.id, self.clock.now(), aud)
        )

    def _record_drive(self, d: Drive, before: Set[str]) -> None:
        after = set() if d.deleted else set(d.members)
        self.gseq += 1
        d.seq += 1
        self.changes.append(
            ChangeRecord(self.gseq, {d.id: d.seq}, False, "drive", d.id, self.clock.now(),
                         frozenset(before | after))
        )

    def _snap(self, files: Iterable[FileObj]) -> Dict[str, Set[str]]:
        return {f.id: self.audience(f) for f in files}

    def _record_all(
        self, files: Iterable[FileObj], before: Dict[str, Set[str]],
        prev_drives: Optional[Dict[str, Optional[str]]] = None,
    ) -> None:
        for f in files:
            if prev_drives is not None and f.id in prev_drives:
                self._record(f, before.get(f.id, set()), prev_drives[f.id])
            else:
                self._record(f, before.get(f.id, set()))

    # -- content helpers -------------------------------------------------------------

    def _usage(self, email: str) -> int:
        return sum(
            len(f.content or b"")
            for f in self.files.values()
            if not f.deleted and f.owner == email and f.drive_id is None and f.is_blob
        )

    def _check_quota(self, owner: Optional[str], extra: int) -> None:
        if owner is None:
            return
        u = self.users[owner]
        if u.quota_limit is not None and self._usage(owner) + extra > u.quota_limit:
            raise E.preset("storageQuotaExceeded")

    # -- metadata validation -----------------------------------------------------------

    def _check_body(self, meta: Dict[str, Any], writable: Set[str], for_update: bool) -> None:
        from .fields import FILE_SCHEMA

        if not isinstance(meta, dict):
            raise E.bad_request("Invalid JSON payload received.")
        for k in meta:
            if k in writable:
                continue
            if for_update and k == "parents":
                raise E.parents_not_writable()
            if k in FILE_SCHEMA:
                raise E.field_not_writable()
            if self.options.strict_unknown_body_fields:
                raise ApiError(
                    400, "invalid",
                    f'Invalid JSON payload received. Unknown name "{k}": Cannot find field.',
                )
        if "name" in meta and not isinstance(meta["name"], str):
            raise E.invalid_value("name", message="Invalid value for name")
        for tk in ("modifiedTime", "createdTime", "viewedByMeTime"):
            if tk in meta:
                try:
                    parse_rfc3339(meta[tk])
                except (ValueError, TypeError):
                    raise ApiError(400, "invalid", f"Invalid value for: {tk}", location=tk, location_type="parameter")
        if "mimeType" in meta and not isinstance(meta["mimeType"], str):
            raise E.invalid_value("mimeType")
        # proto3 JSON parsing: a bool field takes only true/false, a string
        # field only a string, a map<string,string> only string values.
        for bk in ("trashed", "starred", "writersCanShare", "copyRequiresWriterPermission"):
            if bk in meta and not isinstance(meta[bk], bool):
                raise E.invalid_value(bk, message=f"Invalid value for {bk}")
        for sk in ("description", "originalFilename", "folderColorRgb"):
            if sk in meta and meta[sk] is not None and not isinstance(meta[sk], str):
                raise E.invalid_value(sk, message=f"Invalid value for {sk}")
        for pk in ("properties", "appProperties"):
            if pk in meta and meta[pk] is not None:
                _check_props(meta[pk], pk)

    def _parent_for_create(self, email: str, pid: str, supports_all: bool) -> FileObj:
        p = self.resolve(email, pid, supports_all, location="parents")
        if not p.is_folder:
            raise E.bad_request("The specified parent is not a folder.", location="parents")
        self._require_parent_add(email, p)
        return p

    def _require_parent_add(self, email: str, p: FileObj) -> None:
        if not self.capabilities(email, p).get("canAddChildren"):
            raise E.insufficient_permissions(p.id)

    # -- operations ----------------------------------------------------------------------

    def create(
        self,
        email: str,
        meta: Dict[str, Any],
        content: Optional[bytes] = None,
        media_mime: Optional[str] = None,
        supports_all: bool = False,
        *,
        file_id: Optional[str] = None,
    ) -> FileObj:
        with self.lock:
            meta = dict(meta or {})
            self._check_body(meta, CREATE_WRITABLE, for_update=False)
            parents = meta.get("parents")
            if parents is None:
                parents = ["root"]
            if not isinstance(parents, list) or not all(isinstance(p, str) for p in parents):
                raise E.invalid_value("parents")
            if len(parents) > 1:
                raise ApiError(403, "cannotAddParent", "Increasing the number of parents is not allowed.")
            if len(parents) == 0:
                parents = ["root"]
            parent = self._parent_for_create(email, parents[0], supports_all)
            mime = meta.get("mimeType") or media_mime or "application/octet-stream"
            if mime == FOLDER and content:
                raise E.bad_request("Folders cannot have content.")
            target = None
            if mime == SHORTCUT:
                sd = meta.get("shortcutDetails") or {}
                tid = sd.get("targetId") if isinstance(sd, dict) else None
                if not tid:
                    raise ApiError(400, "required", "Required: shortcutDetails.targetId", location="shortcutDetails.targetId", location_type="other")
                tgt = self.resolve(email, tid, supports_all, location="shortcutDetails.targetId")
                target = tgt.id
                if content:
                    raise E.bad_request("Shortcuts cannot have content.")
            elif "shortcutDetails" in meta:
                raise E.bad_request("shortcutDetails can only be set on shortcuts.")
            now = self.clock.now()
            created = parse_rfc3339(meta["createdTime"]) if "createdTime" in meta else now
            modified = parse_rfc3339(meta["modifiedTime"]) if "modifiedTime" in meta else now
            f = FileObj(
                id=file_id or self.new_file_id(),
                name=meta.get("name", "Untitled"),
                mime=mime,
                parents=[parent.id],
                owner=None if parent.drive_id else email,
                drive_id=parent.drive_id,
                created=created,
                modified=modified,
                description=meta.get("description"),
                properties={k: v for k, v in (meta.get("properties") or {}).items() if v is not None},
                app_properties={k: v for k, v in (meta.get("appProperties") or {}).items() if v is not None},
                shortcut_target=target,
                original_filename=meta.get("originalFilename"),
                last_modifying=email,
            )
            if f.is_blob and not f.is_folder:
                self._check_quota(f.owner, len(content or b""))
                f.content = bytes(content or b"")
                f.head_rev = "0B" + self._rand(40)
            elif f.is_google and not f.is_folder and not f.is_shortcut:
                f.content = bytes(content or b"")
            if meta.get("starred"):
                f.starred_by.add(email)
            self._add_file(f)
            self._record(f, set())
            return f

    def update(
        self,
        email: str,
        file_id: str,
        meta: Optional[Dict[str, Any]] = None,
        *,
        add_parents: Optional[List[str]] = None,
        remove_parents: Optional[List[str]] = None,
        content: Optional[bytes] = None,
        media_mime: Optional[str] = None,
        supports_all: bool = False,
    ) -> FileObj:
        with self.lock:
            meta = dict(meta or {})
            self._check_body(meta, UPDATE_WRITABLE, for_update=True)
            f = self.resolve(email, file_id, supports_all)
            touched: List[FileObj] = [f]
            descendants = self.descendants(f) if f.is_folder else []
            before = self._snap([f] + descendants)
            caps = self.capabilities(email, f)
            changed = False
            now = self.clock.now()
            desc_changes = False

            # Validate everything before mutating anything.
            if "name" in meta and meta["name"] != f.name and not caps["canRename"]:
                raise E.insufficient_permissions(f.id)
            if "trashed" in meta:
                want = meta["trashed"]
                if want and not f.explicitly_trashed and not caps["canTrash"]:
                    raise E.insufficient_permissions(f.id)
                if not want and f.explicitly_trashed and not caps["canUntrash"]:
                    raise E.insufficient_permissions(f.id)
            edit_keys = {"description", "properties", "appProperties", "modifiedTime", "mimeType",
                         "folderColorRgb", "contentHints", "writersCanShare", "copyRequiresWriterPermission",
                         "originalFilename", "contentRestrictions"}
            if edit_keys & set(meta) and not caps["canEdit"]:
                raise E.insufficient_permissions(f.id)
            if "mimeType" in meta and (meta["mimeType"] == FOLDER) != f.is_folder:
                raise E.bad_request("The mimeType of a folder cannot be changed.", location="mimeType")
            if content is not None and not caps["canModifyContent"]:
                raise E.insufficient_permissions(f.id)
            if content is not None and (f.is_folder or f.is_shortcut):
                raise E.bad_request("The file content cannot be set for this file type.")
            new_props = (
                _merge_props(f.properties, meta["properties"]) if meta.get("properties") is not None else None
            )
            new_app_props = (
                _merge_props(f.app_properties, meta["appProperties"], "appProperties")
                if meta.get("appProperties") is not None else None
            )

            new_parents = list(f.parents)
            moving = bool(add_parents or remove_parents)
            if moving:
                adds = []
                for pid in add_parents or []:
                    p = self.resolve(email, pid, supports_all, location="addParents")
                    if not p.is_folder:
                        raise E.bad_request("The specified parent is not a folder.", location="addParents")
                    self._require_parent_add(email, p)
                    if p.id == f.id or any(d.id == p.id for d in descendants):
                        raise E.bad_request("A folder cannot be moved into itself or its descendants.", location="addParents")
                    adds.append(p)
                removes = []
                for pid in remove_parents or []:
                    rid = self.users[email].root_id if pid == "root" else pid
                    removes.append(rid)
                for rid in removes:
                    if rid in new_parents:
                        new_parents.remove(rid)
                for p in adds:
                    if p.id not in new_parents:
                        new_parents.append(p.id)
                if len(new_parents) > 1:
                    if f.drive_id or any(p.drive_id for p in adds):
                        raise ApiError(403, "teamDrivesParentLimit", "A shared drive item must have exactly one parent.")
                    raise ApiError(403, "cannotAddParent", "Increasing the number of parents is not allowed.")
                target_drive = adds[0].drive_id if adds else f.drive_id
                if (f.drive_id or target_drive) and len(new_parents) != 1:
                    raise ApiError(403, "teamDrivesParentLimit", "A shared drive item must have exactly one parent.")
                if adds and removes:
                    if target_drive != f.drive_id:
                        if not caps["canMoveItemOutOfDrive"] and f.drive_id:
                            raise E.insufficient_permissions(f.id)
                        if f.drive_id is None and f.owner != email:
                            raise E.insufficient_permissions(f.id)
                    elif not caps["canMoveItemWithinDrive"]:
                        raise E.insufficient_permissions(f.id)
                elif removes and not adds:
                    # Unparenting: allowed to whoever can remove children of the old parent.
                    for rid in removes:
                        old = self.files.get(rid)
                        if old is not None and rid in f.parents and not (
                            caps["canMoveItemWithinDrive"] or self.capabilities(email, old).get("canRemoveChildren")
                        ):
                            raise E.insufficient_permissions(f.id)
            cross_drive = moving and new_parents != f.parents and bool(adds) and adds[0].drive_id != f.drive_id
            if content is not None:
                # Quota is charged to whoever owns the file after this call.
                if cross_drive:
                    owner_after = None if adds[0].drive_id else email
                else:
                    owner_after = f.owner
                old_len = len(f.content or b"") if owner_after == f.owner else 0
                self._check_quota(owner_after, len(content) - old_len)
            prev_drives = {g.id: g.drive_id for g in [f] + descendants}

            # Mutate. Nothing below may raise: a rejected request must leave
            # the file exactly as it was (no rename, no move, no version bump).
            if "name" in meta and meta["name"] != f.name:
                f.name = meta["name"]
                changed = True
                if self.options.rename_bumps_modified_time and "modifiedTime" not in meta:
                    f.modified = now
            if "description" in meta:
                f.description = meta["description"]
                changed = True
            if new_props is not None:
                f.properties = new_props
                changed = True
            if new_app_props is not None:
                f.app_properties = new_app_props
                changed = True
            if "mimeType" in meta and meta["mimeType"] != f.mime:
                f.mime = meta["mimeType"]
                changed = True
            if "starred" in meta:
                if meta["starred"]:
                    f.starred_by.add(email)
                else:
                    f.starred_by.discard(email)
                changed = True
            if "trashed" in meta:
                want = meta["trashed"]
                if want != f.explicitly_trashed:
                    f.explicitly_trashed = want
                    f.trashed_time = now if want else None
                    f.trashing_user = email if want else None
                    changed = True
                    if self.options.descendant_changes_on_trash:
                        desc_changes = True
            if moving and new_parents != f.parents:
                f.parents = new_parents
                changed = True
                if cross_drive:
                    new_drive = adds[0].drive_id
                    for g in [f] + descendants:
                        g.drive_id = new_drive
                        g.owner = None if new_drive else email
                    desc_changes = True
                elif self.options.descendant_changes_on_move:
                    desc_changes = True
            if content is not None:
                f.content = bytes(content)
                if f.is_blob:
                    f.head_rev = "0B" + self._rand(40)
                changed = True
                if "modifiedTime" not in meta:
                    f.modified = now
            if "modifiedTime" in meta:
                f.modified = parse_rfc3339(meta["modifiedTime"])
                changed = True
            if changed:
                f.version += 1
                f.last_modifying = email
                if desc_changes:
                    for d in descendants:
                        d.version += 1
                    touched.extend(descendants)
                self._record_all(touched, before, prev_drives if cross_drive else None)
            return f

    def delete(self, email: str, file_id: str, supports_all: bool = False) -> None:
        with self.lock:
            f = self.resolve(email, file_id, supports_all)
            self._require(email, f, "canDelete")
            descendants = self.descendants(f) if f.is_folder else []
            before = self._snap([f] + descendants)
            f.deleted = True
            gone = [f]
            survivors = []
            for d in descendants:
                if f.drive_id or d.owner == f.owner:
                    d.deleted = True
                    gone.append(d)
                else:
                    # Items owned by someone else are orphaned, not deleted.
                    d.parents = [p for p in d.parents if p != f.id and not self.files[p].deleted]
                    survivors.append(d)
            self._record(f, before[f.id])
            if self.options.descendant_changes_on_delete:
                for d in gone[1:]:
                    self._record(d, before[d.id])
            # Survivors always get an entry: their parents changed, and
            # users who saw them only through the folder lose them.
            for d in survivors:
                d.version += 1
                self._record(d, before[d.id])

    def copy(self, email: str, file_id: str, meta: Dict[str, Any], supports_all: bool = False) -> FileObj:
        with self.lock:
            src = self.resolve(email, file_id, supports_all)
            if src.is_folder:
                raise ApiError(403, "fileNotCopyable", "Folders cannot be copied.")
            m = dict(meta or {})
            m.setdefault("name", f"Copy of {src.name}")
            m.setdefault("mimeType", src.mime)
            if "parents" not in m:
                vis = [p for p in src.parents if self.visible(email, self.files.get(p))]
                m["parents"] = vis[:1] or ["root"]
            return self.create(email, m, content=src.content, supports_all=supports_all)

    # -- sharing, starring and drives (actor-facing) ---------------------------------------

    def share(self, owner_email: str, file_id: str, with_email: str, role: str) -> FileObj:
        with self.lock:
            if role not in ROLE_RANK or role == "owner":
                raise ValueError(role)
            self.user(with_email)
            f = self.resolve(owner_email, file_id, True)
            if ROLE_RANK.get(self.role(owner_email, f) or "", 0) < ROLE_RANK["writer"]:
                raise E.insufficient_permissions(f.id)
            subtree = [f] + (self.descendants(f) if f.is_folder else [])
            before = self._snap(subtree)
            f.permissions[with_email] = role
            f.shared_times.setdefault(with_email, self.clock.now())
            f.sharing_user[with_email] = owner_email
            f.version += 1
            self._record(f, before[f.id])
            if self.options.descendant_changes_on_share:
                for d in subtree[1:]:
                    self._record(d, before[d.id])
            return f

    def unshare(self, owner_email: str, file_id: str, with_email: str) -> None:
        with self.lock:
            f = self.resolve(owner_email, file_id, True)
            subtree = [f] + (self.descendants(f) if f.is_folder else [])
            before = self._snap(subtree)
            f.permissions.pop(with_email, None)
            f.shared_times.pop(with_email, None)
            f.sharing_user.pop(with_email, None)
            f.starred_by.discard(with_email)
            f.version += 1
            self._record(f, before[f.id])
            if self.options.descendant_changes_on_share:
                for d in subtree[1:]:
                    self._record(d, before[d.id])

    def add_drive_member(self, drive_id: str, email: str, role: str) -> None:
        with self.lock:
            self.user(email)
            d = self.drives[drive_id]
            before = set(d.members)
            files = [f for f in self.files.values() if f.drive_id == drive_id and not f.deleted]
            fbefore = self._snap(files)
            d.members[email] = role
            self._record_drive(d, before)
            if self.options.descendant_changes_on_share:
                self._record_all([f for f in files if not f.is_root], fbefore)

    def remove_drive_member(self, drive_id: str, email: str) -> None:
        with self.lock:
            d = self.drives[drive_id]
            before = set(d.members)
            files = [f for f in self.files.values() if f.drive_id == drive_id and not f.deleted]
            fbefore = self._snap(files)
            d.members.pop(email, None)
            self._record_drive(d, before)
            if self.options.descendant_changes_on_share:
                self._record_all([f for f in files if not f.is_root], fbefore)

    def rename_drive(self, drive_id: str, name: str) -> None:
        with self.lock:
            d = self.drives[drive_id]
            # The root folder's file resource keeps the literal name "Drive";
            # only the drive resource carries the real name.
            d.name = name
            self._record_drive(d, set(d.members))

    def delete_drive(self, drive_id: str) -> None:
        with self.lock:
            d = self.drives[drive_id]
            before = set(d.members)
            d.deleted = True
            for f in self.files.values():
                if f.drive_id == drive_id:
                    f.deleted = True
            self._record_drive(d, before)

    def touch(self, file_id: str, before: Optional[Set[str]] = None) -> None:
        """Record a change for a file whose state a test changed directly."""
        with self.lock:
            f = self.files[file_id]
            f.version += 1
            self._record(f, before if before is not None else set())

    # -- reads ---------------------------------------------------------------------------

    def about(self, email: str) -> Dict[str, Any]:
        u = self.users[email]
        usage = self._usage(email)
        trash = sum(
            len(f.content or b"") for f in self.files.values()
            if not f.deleted and f.owner == email and f.drive_id is None and f.is_blob and self.is_trashed(f)
        )
        quota: Dict[str, str] = {"usage": str(usage), "usageInDrive": str(usage), "usageInDriveTrash": str(trash)}
        if u.quota_limit is not None:
            quota["limit"] = str(u.quota_limit)
        return {
            "kind": "drive#about",
            "user": self.user_resource(email, email),
            "storageQuota": quota,
            "importFormats": {"text/plain": [DOC], "text/csv": [SHEET]},
            "exportFormats": {k: list(v) for k, v in EXPORT_FORMATS.items()},
            "maxImportSizes": {DOC: "10485760", SHEET: "104857600"},
            "maxUploadSize": str(5 * 1024 ** 4),
            "appInstalled": False,
            "folderColorPalette": ["#ac725e", "#d06b64", "#4986e7"],
            "canCreateDrives": True,
            "canCreateTeamDrives": True,
            "driveThemes": [],
            "teamDriveThemes": [],
        }

    def download(self, email: str, file_id: str, supports_all: bool, acknowledge_abuse: bool) -> FileObj:
        with self.lock:
            f = self.resolve(email, file_id, supports_all)
            if f.is_google or f.is_folder:
                raise ApiError(
                    403, "fileNotDownloadable",
                    "Only files with binary content can be downloaded. Use Export with Docs Editors files.",
                    location="alt", location_type="parameter",
                )
            if f.abusive:
                role = self.role(email, f)
                if not acknowledge_abuse or role not in ("owner", "organizer"):
                    raise ApiError(
                        403, "cannotDownloadAbusiveFile",
                        "This file has been identified as malware or spam and cannot be downloaded.",
                    )
            return f

    def export(self, email: str, file_id: str, mime: str, supports_all: bool, size_limit: bool = True) -> bytes:
        """files.export (size_limit: its documented 10 MB limit) or an
        exportLinks URL (size_limit=False)."""
        with self.lock:
            f = self.resolve(email, file_id, supports_all)
            if not f.is_google or f.is_folder or f.is_shortcut:
                raise ApiError(403, "fileNotExportable", "Export only supports Docs Editors files.")
            if mime not in EXPORT_FORMATS.get(f.mime, []):
                raise ApiError(400, "badRequest", "The requested conversion is not supported.",
                               location="mimeType", location_type="parameter")
            data = export_bytes(f.content or b"", mime)
            if size_limit and len(data) > EXPORT_SIZE_LIMIT:
                raise ApiError(403, "exportSizeLimitExceeded", "This file is too large to be exported.")
            return data

    # -- files.list ----------------------------------------------------------------------

    def list_files(self, email: str, p: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            corpora = p.get("corpora") or "user"
            drive_id = p.get("driveId")
            include_all = p.get("includeItemsFromAllDrives", False)
            supports_all = p.get("supportsAllDrives", False)
            if corpora not in ("user", "domain", "drive", "allDrives"):
                raise E.invalid_value("corpora")
            if (corpora == "drive") != bool(drive_id):
                raise E.bad_request(
                    "The driveId parameter must be specified if and only if corpora is set to drive.",
                    location="driveId",
                )
            if self.options.strict_all_drives_flags:
                if include_all and not supports_all:
                    raise E.bad_request(
                        "The includeItemsFromAllDrives parameter can only be set to true when "
                        "supportsAllDrives is also set to true.",
                        location="includeItemsFromAllDrives",
                    )
                if corpora in ("drive", "allDrives") and not include_all:
                    raise E.bad_request(
                        "The includeItemsFromAllDrives parameter must be set to true when corpora is "
                        "set to drive or allDrives.",
                        location="includeItemsFromAllDrives",
                    )
            if drive_id:
                d = self.drives.get(drive_id)
                if d is None or d.deleted or email not in d.members:
                    raise E.drive_not_found(drive_id)
            spaces = parse_spaces(p.get("spaces"))
            page_size = p.get("pageSize")
            if page_size is None:
                page_size = self.options.files_list_default_page_size
            if page_size < 1:
                raise E.invalid_value("pageSize")
            page_size = min(page_size, 1000)
            q = p.get("q")
            root_id = self.users[email].root_id
            pred, _terms = compile_query(q, parse_rfc3339, self.options.name_eq_case_insensitive)
            order_by = p.get("orderBy")
            keyfn = _order_key(order_by, email, self)

            def ok(f: FileObj) -> bool:
                if f.deleted or f.is_root or not self.visible(email, f):
                    return False
                # appDataFolder is a space the fake does not populate.
                if "drive" not in spaces:
                    return False
                if corpora == "drive":
                    return f.drive_id == drive_id
                if f.drive_id and not (include_all and supports_all):
                    return False
                return True

            ctx = _QueryCtx(self, email, root_id)
            matches = []
            # A name lookup (the daemon sends one for every new file) skips
            # the files of other names before the rest of the predicate: the
            # scan is linear in the files of all of Drive, under the store's
            # lock, and 10,000 files in one folder made each lookup 23 ms.
            want = required_name(q)
            name_ci = self.options.name_eq_case_insensitive
            if want is not None and name_ci:
                want = want.lower()
            for f in self.files.values():
                if want is not None and (f.name.lower() if name_ci else f.name) != want:
                    continue
                if not ok(f):
                    continue
                ctx.f = f
                if pred(ctx):
                    matches.append(f)
            matches.sort(key=keyfn)
            sig = hashlib.sha1(json.dumps([q, corpora, drive_id, order_by, include_all, supports_all, list(spaces)]).encode()).hexdigest()[:12]
            offset = 0
            tok = p.get("pageToken")
            if tok:
                offset = _decode_page_token(tok, sig)
            take = max(1, page_size // 2) if self.options.files_list_short_pages else page_size
            page = matches[offset:offset + take]
            out: Dict[str, Any] = {
                "kind": "drive#fileList",
                "incompleteSearch": False,
                "files": [self.render_file(email, f) for f in page],
            }
            if offset + take < len(matches):
                out["nextPageToken"] = _encode_page_token(offset + take, sig)
            return out

    # -- changes -------------------------------------------------------------------------

    def start_page_token(self, email: str, drive_id: Optional[str], supports_all: bool) -> str:
        with self.lock:
            if drive_id:
                if self.options.strict_all_drives_flags and not supports_all:
                    raise E.bad_request(
                        "The driveId parameter is only supported when supportsAllDrives is set to true.",
                        location="driveId",
                    )
                d = self.drives.get(drive_id)
                if d is None or d.deleted or email not in d.members:
                    raise E.drive_not_found(drive_id)
                return str(d.seq + 1)
            return str(self.gseq + 1)

    def list_changes(self, email: str, p: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            token = p.get("pageToken")
            if token is None:
                raise E.required_param("pageToken")
            drive_id = p.get("driveId")
            include_all = p.get("includeItemsFromAllDrives", False)
            supports_all = p.get("supportsAllDrives", False)
            include_removed = p.get("includeRemoved", True)
            corpus_removals = p.get("includeCorpusRemovals", False)
            restrict = p.get("restrictToMyDrive", False)
            spaces = parse_spaces(p.get("spaces"))
            page_size = p.get("pageSize", 100)
            if page_size < 1:
                raise E.invalid_value("pageSize")
            page_size = min(page_size, 1000)
            if self.options.strict_all_drives_flags:
                if include_all and not supports_all:
                    raise E.bad_request(
                        "The includeItemsFromAllDrives parameter can only be set to true when "
                        "supportsAllDrives is also set to true.",
                        location="includeItemsFromAllDrives",
                    )
                if drive_id and not supports_all:
                    raise E.bad_request(
                        "The driveId parameter is only supported when supportsAllDrives is set to true.",
                        location="driveId",
                    )
            try:
                t = int(token)
            except ValueError:
                raise E.invalid_value("pageToken")
            if drive_id:
                d = self.drives.get(drive_id)
                if d is None or d.deleted or email not in d.members:
                    raise E.drive_not_found(drive_id)
                if not (d.seq_base < t <= d.seq + 1):
                    raise E.invalid_value("pageToken")
                current = d.seq

                def seq_of(r: ChangeRecord) -> Optional[int]:
                    return r.dseqs.get(drive_id)
            else:
                if not (1 <= t <= self.gseq + 1):
                    raise E.invalid_value("pageToken")
                current = self.gseq
                flags = include_all and supports_all
                sd_files = flags and self.options.shared_drive_file_changes_in_user_feed and not restrict

                def seq_of(r: ChangeRecord) -> Optional[int]:
                    if r.kind == "drive":
                        return r.gseq if flags and not restrict else None
                    if r.user_corpus or (sd_files and r.dseqs):
                        return r.gseq
                    # A user who reaches a shared drive item only through a
                    # direct share cannot read that drive's feed, so the
                    # item's changes come through the user feed.
                    if flags and not restrict and any(not self._is_member(email, d) for d in r.dseqs):
                        return r.gseq
                    return None

            latest: Dict[Tuple[str, str], Tuple[int, ChangeRecord]] = {}
            for r in self.changes:
                # Every recorded change is in the drive space; the fake keeps
                # nothing in appDataFolder, so a feed without "drive" is empty.
                if "drive" not in spaces:
                    continue
                s = seq_of(r)
                if s is None or s < t:
                    continue
                if email not in r.audience:
                    continue
                latest[(r.kind, r.target)] = (s, r)
            ordered = sorted(latest.values(), key=lambda x: x[0])
            out_changes: List[Dict[str, Any]] = []
            next_token: Optional[str] = None
            considered = 0
            for s, r in ordered:
                # Entries the filters hide still use up the page, so a page
                # can be short (even empty) and still carry a nextPageToken,
                # which both references allow ("may be incomplete").
                if considered >= page_size:
                    next_token = str(s)
                    break
                considered += 1
                entry = self._render_change(
                    email, r, supports_all, include_removed, corpus_removals, restrict, drive_id, include_all,
                )
                if entry is not None:
                    out_changes.append(entry)
            out: Dict[str, Any] = {"kind": "drive#changeList", "changes": out_changes}
            if next_token is not None:
                out["nextPageToken"] = next_token
            else:
                out["newStartPageToken"] = str(current + 1)
            return out

    def _render_change(
        self, email: str, r: ChangeRecord, supports_all: bool, include_removed: bool,
        corpus_removals: bool, restrict: bool, feed_drive: Optional[str] = None, include_all: bool = False,
    ) -> Optional[Dict[str, Any]]:
        if r.kind == "drive":
            d = self.drives.get(r.target)
            present = d is not None and not d.deleted and email in d.members
            if not present and not include_removed:
                return None
            entry = {
                "kind": "drive#change", "changeType": "drive", "type": "teamDrive",
                "time": rfc3339(r.time), "removed": not present,
                "driveId": r.target, "teamDriveId": r.target,
            }
            if present:
                entry["drive"] = self.render_drive(email, d)
                entry["teamDrive"] = self.render_drive(email, d)
            return entry
        f = self.files.get(r.target)
        accessible = f is not None and not f.deleted and self.visible(email, f)
        # Present means "in the corpus this feed covers, right now".
        if feed_drive is not None:
            in_corpus = accessible and f.drive_id == feed_drive
        else:
            in_corpus = accessible and (
                f.drive_id is None
                or (
                    (self.options.shared_drive_file_changes_in_user_feed or not self._is_member(email, f.drive_id))
                    and supports_all and include_all and not restrict
                )
            )
        present = in_corpus
        if present and restrict and not self.in_my_drive(email, f):
            present = False
        false_rule = None
        if present and self.false_removed_hook is not None:
            false_rule = self.false_removed_hook(email, f)
            if false_rule:
                present = False
        if not present and not include_removed:
            return None
        entry: Dict[str, Any] = {
            "kind": "drive#change", "changeType": "file", "type": "file",
            "time": rfc3339(r.time), "removed": not present, "fileId": r.target,
        }
        if feed_drive is not None:
            entry["driveId"] = feed_drive
            entry["teamDriveId"] = feed_drive
        elif present and f.drive_id:
            entry["driveId"] = f.drive_id
            entry["teamDriveId"] = f.drive_id
        # A corpus removal carries the file while the user can still reach
        # it, but a shared-drive item only for a client that supports them.
        reachable = accessible and (f.drive_id is None or supports_all)
        if false_rule and getattr(false_rule, "omit_file", False):
            reachable = False
        if present or (corpus_removals and reachable):
            entry["file"] = self.render_file(email, f)
        return entry

    # -- drives.list ---------------------------------------------------------------------

    def list_drives(self, email: str, page_size: int, page_token: Optional[str]) -> Dict[str, Any]:
        with self.lock:
            ds = sorted(
                (d for d in self.drives.values() if not d.deleted and email in d.members),
                key=lambda d: d.created,
            )
            sig = "drives"
            offset = _decode_page_token(page_token, sig) if page_token else 0
            page = ds[offset:offset + page_size]
            out: Dict[str, Any] = {"kind": "drive#driveList", "drives": [self.render_drive(email, d) for d in page]}
            if offset + page_size < len(ds):
                out["nextPageToken"] = _encode_page_token(offset + page_size, sig)
            return out

    def get_drive(self, email: str, drive_id: str) -> Dict[str, Any]:
        with self.lock:
            d = self.drives.get(drive_id)
            if d is None or d.deleted or email not in d.members:
                raise E.drive_not_found(drive_id)
            return self.render_drive(email, d)

    # -- snapshots for tests --------------------------------------------------------------

    def tree(self, email: str, top: str = "root", include_trashed: bool = False) -> Dict[str, Dict[str, Any]]:
        """Map relative path -> info for everything under `top` visible to email.

        Duplicate names in one folder get " [dup:<id>]" suffixes so nothing is
        silently collapsed; tests that expect no duplicates assert on that."""
        with self.lock:
            top_id = self.users[email].root_id if top == "root" else top
            out: Dict[str, Dict[str, Any]] = {}

            def walk(pid: str, prefix: str) -> None:
                kids = [
                    c for c in self.children(pid)
                    if self.visible(email, c) and (include_trashed or not self.is_trashed(c))
                ]
                names: Dict[str, int] = {}
                for c in kids:
                    names[c.name] = names.get(c.name, 0) + 1
                for c in sorted(kids, key=lambda c: (c.name, c.id)):
                    nm = c.name if names[c.name] == 1 else f"{c.name} [dup:{c.id}]"
                    path = f"{prefix}{nm}"
                    info: Dict[str, Any] = {"id": c.id, "mimeType": c.mime}
                    if c.is_folder:
                        info["type"] = "folder"
                    elif c.is_blob:
                        data = c.content or b""
                        info.update(type="file", size=len(data), md5=hashlib.md5(data).hexdigest(),
                                    modifiedTime=c.modified)
                    else:
                        info["type"] = "google"
                    out[path] = info
                    if c.is_folder:
                        walk(c.id, path + "/")

            walk(top_id, "")
            return out


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _check_props(new: Any, name: str = "properties") -> None:
    if not isinstance(new, dict) or not all(isinstance(v, str) or v is None for v in new.values()):
        raise E.invalid_value(name)


def _merge_props(old: Dict[str, str], new: Any, name: str = "properties") -> Dict[str, str]:
    _check_props(new, name)
    out = dict(old)
    for k, v in new.items():
        if v is None:
            out.pop(k, None)
        else:
            out[k] = v
    return out


def parse_spaces(spaces: Optional[str]) -> Tuple[str, ...]:
    """Split, strip and validate a `spaces` value once. Callers send
    "appDataFolder, drive" (comma then space), so every user of the value
    must work from this list, never from the raw string."""
    out = tuple(s.strip() for s in (spaces or "drive").split(","))
    for s in out:
        if s not in ("drive", "appDataFolder"):
            raise E.invalid_value("spaces")
    return out


def export_bytes(content: bytes, mime: str) -> bytes:
    if mime in ("text/plain", "text/csv", "text/tab-separated-values", "text/markdown"):
        return content
    if mime == "text/html":
        return b"<html><body>" + content + b"</body></html>"
    if mime == "application/pdf":
        return b"%PDF-1.4\n% fakedrive export\n" + content + b"\n%%EOF\n"
    return b"FAKEDRIVE-EXPORT " + mime.encode() + b"\n" + content


def _encode_page_token(offset: int, sig: str) -> str:
    raw = json.dumps({"o": offset, "s": sig}).encode()
    return "~!!~" + base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _decode_page_token(tok: str, sig: str) -> int:
    try:
        if not tok.startswith("~!!~"):
            raise ValueError
        body = tok[4:]
        raw = base64.urlsafe_b64decode(body + "=" * (-len(body) % 4))
        d = json.loads(raw)
        if d.get("s") != sig:
            raise ValueError
        return int(d["o"])
    except (ValueError, KeyError, TypeError, json.JSONDecodeError):
        raise E.invalid_value("pageToken")


ORDER_KEYS = {
    "createdTime", "folder", "modifiedByMeTime", "modifiedTime", "name", "name_natural",
    "quotaBytesUsed", "recency", "sharedWithMeTime", "starred", "viewedByMeTime",
}


def _natural(s: str) -> list:
    import re

    return [int(t) if t.isdigit() else t.lower() for t in re.split(r"(\d+)", s)]


def _order_key(order_by: Optional[str], email: str, store: Store) -> Callable[[FileObj], Any]:
    if not order_by:
        # Real Drive's default order is unspecified; the fake uses id order so
        # nobody relies on insertion or name order.
        return lambda f: f.id
    specs = []
    for part in order_by.split(","):
        bits = part.strip().split()
        if not bits or bits[0] not in ORDER_KEYS or len(bits) > 2 or (len(bits) == 2 and bits[1] != "desc"):
            raise E.invalid_value("orderBy")
        specs.append((bits[0], len(bits) == 2))

    def val(f: FileObj, key: str) -> Any:
        if key == "folder":
            return 0 if f.is_folder else 1
        if key == "name":
            return f.name.lower()
        if key == "name_natural":
            return _natural(f.name)
        if key in ("modifiedTime", "recency", "modifiedByMeTime", "viewedByMeTime"):
            return f.modified
        if key == "createdTime":
            return f.created
        if key == "quotaBytesUsed":
            return len(f.content or b"") if f.is_blob else 0
        if key == "starred":
            return 1 if email in f.starred_by else 0
        if key == "sharedWithMeTime":
            return f.shared_times.get(email, 0.0)
        return 0

    import functools

    def cmp(a: FileObj, b: FileObj) -> int:
        for key, desc in specs:
            va, vb = val(a, key), val(b, key)
            if va != vb:
                r = -1 if va < vb else 1
                if key == "folder":
                    r = r  # folders first already
                return -r if desc else r
        return -1 if a.id < b.id else (1 if a.id > b.id else 0)

    return functools.cmp_to_key(cmp)


class _QueryCtx:
    def __init__(self, store: Store, email: str, root_id: str) -> None:
        self.store = store
        self.email = email
        self.root_id = root_id
        self.f: Optional[FileObj] = None

    def string_term(self, term: str) -> str:
        f = self.f
        if term == "name":
            return f.name
        if term == "mimeType":
            return f.mime
        if term == "shortcutDetails.targetId":
            return f.shortcut_target or ""
        return ""

    def bool_term(self, term: str) -> bool:
        f = self.f
        if term == "trashed":
            return self.store.is_trashed(f)
        if term == "starred":
            return self.email in f.starred_by
        if term == "sharedWithMe":
            return self.store.shared_with_me(self.email, f)
        return False

    def date_term(self, term: str) -> float:
        return self.f.modified if term == "modifiedTime" else self.f.created

    def in_collection(self, term: str, value: str) -> bool:
        f = self.f
        if term == "parents":
            pid = self.root_id if value == "root" else value
            return pid in f.parents
        if value == "me":
            # Not in the term list, but in wide use; treat it as the caller.
            value = self.email
        if term == "owners":
            return f.owner == value
        role = self.store.role(value, f) if value in self.store.users else None
        rk = ROLE_RANK.get(role or "", 0)
        if term == "writers":
            return rk >= ROLE_RANK["writer"]
        if term == "readers":
            return rk >= 1
        return False
