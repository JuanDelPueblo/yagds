"""The `fields` system parameter (partial responses).

Grammar (from Google's "Return specific fields" guide and observed client
usage):

    fields    := selection ("," selection)*
    selection := path [ "(" fields ")" ]
    path      := name ("/" name)*
    name      := identifier | "*"

Whitespace around tokens is ignored, because Google's own samples send
"nextPageToken, files(id, name)".

A parsed selection is a tree: {name: subtree-or-None}. None means "the whole
value". Validation runs the tree against a schema, rejecting unknown names
with 400 invalidParameter the way Drive does ("Invalid field selection x").
"""

from __future__ import annotations

from typing import Any, Dict, Optional

from .errors import ApiError

Tree = Optional[Dict[str, Any]]
LEAF = None  # schema marker: a scalar or opaque value


def _invalid(sel: str) -> ApiError:
    return ApiError(
        400,
        "invalidParameter",
        f"Invalid field selection {sel}",
        location="fields",
        location_type="parameter",
    )


class _Parser:
    def __init__(self, text: str) -> None:
        self.text = text
        self.pos = 0

    def _skip(self) -> None:
        while self.pos < len(self.text) and self.text[self.pos].isspace():
            self.pos += 1

    def _peek(self) -> str:
        self._skip()
        return self.text[self.pos] if self.pos < len(self.text) else ""

    def _name(self) -> str:
        self._skip()
        start = self.pos
        if self._peek() == "*":
            self.pos += 1
            return "*"
        while self.pos < len(self.text) and (self.text[self.pos].isalnum() or self.text[self.pos] in "_.$"):
            self.pos += 1
        if start == self.pos:
            raise _invalid(self.text[start:] or self.text)
        return self.text[start:self.pos]

    def parse_list(self, closing: str = "") -> Dict[str, Any]:
        tree: Dict[str, Any] = {}
        while True:
            path = [self._name()]
            while self._peek() == "/":
                self.pos += 1
                path.append(self._name())
            sub: Tree = None
            if self._peek() == "(":
                self.pos += 1
                sub = self.parse_list(")")
                if self._peek() != ")":
                    raise _invalid(self.text)
                self.pos += 1
            # build nested dict for the path
            node = tree
            for i, part in enumerate(path):
                last = i == len(path) - 1
                if last:
                    node[part] = _merge(node.get(part, _MISSING), sub)
                else:
                    existing = node.get(part, _MISSING)
                    if existing is None:
                        # already selecting whole value; nothing narrower matters
                        break
                    if existing is _MISSING:
                        existing = {}
                        node[part] = existing
                    node = existing
            c = self._peek()
            if c == ",":
                self.pos += 1
                continue
            if c == closing:
                return tree
            raise _invalid(self.text)


class _Missing:
    pass


_MISSING = _Missing()


def _merge(a: Any, b: Tree) -> Tree:
    if a is _MISSING:
        return b
    if a is None or b is None:
        return None
    out = dict(a)
    for k, v in b.items():
        out[k] = _merge(out.get(k, _MISSING), v)
    return out


def parse(text: Optional[str]) -> Tree:
    """Parse a fields string. Returns None for "select everything"."""
    if text is None:
        return None
    if not text.strip():
        raise _invalid(text)
    tree = _Parser(text).parse_list("")
    if tree == {"*": None}:
        return None
    return tree


def validate(tree: Tree, schema: Any, prefix: str = "") -> None:
    """Raise 400 invalidParameter if the tree names a field the schema lacks."""
    if tree is None:
        return
    for name, sub in tree.items():
        if name == "*":
            continue
        if not isinstance(schema, dict) or name not in schema:
            raise _invalid(prefix + name)
        child = schema[name]
        if sub is not None:
            if child is LEAF:
                # sub-selection on a scalar
                raise _invalid(prefix + name)
            validate(sub, child, prefix + name + "/")


def apply(value: Any, tree: Tree) -> Any:
    """Return the partial view of value selected by tree."""
    if tree is None:
        return value
    if isinstance(value, list):
        return [apply(v, tree) for v in value]
    if not isinstance(value, dict):
        return value
    if "*" in tree:
        star = tree["*"]
        out = {k: apply(v, star) for k, v in value.items()}
        for k, sub in tree.items():
            if k != "*" and k in value:
                out[k] = apply(value[k], sub)
        return out
    out = {}
    for k, sub in tree.items():
        if k in value:
            out[k] = apply(value[k], sub)
    return out


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

USER_SCHEMA = {k: LEAF for k in ("kind", "displayName", "photoLink", "me", "permissionId", "emailAddress")}

PERMISSION_SCHEMA = {
    k: LEAF
    for k in (
        "kind", "id", "type", "emailAddress", "domain", "role", "allowFileDiscovery",
        "displayName", "photoLink", "expirationTime", "deleted", "view",
        "pendingOwner", "permissionDetails", "teamDrivePermissionDetails", "inheritedPermissionsDisabled",
    )
}

CAPABILITY_KEYS = (
    "canChangeViewersCanCopyContent", "canMoveChildrenOutOfDrive", "canReadDrive", "canEdit",
    "canCopy", "canComment", "canAddChildren", "canDelete", "canDownload", "canListChildren",
    "canRemoveChildren", "canRename", "canTrash", "canReadRevisions", "canReadTeamDrive",
    "canMoveTeamDriveItem", "canChangeCopyRequiresWriterPermission", "canMoveItemIntoTeamDrive",
    "canUntrash", "canModifyContent", "canMoveItemWithinTeamDrive", "canMoveItemOutOfTeamDrive",
    "canDeleteChildren", "canMoveChildrenOutOfTeamDrive", "canMoveChildrenWithinTeamDrive",
    "canTrashChildren", "canMoveItemOutOfDrive", "canAddMyDriveParent", "canRemoveMyDriveParent",
    "canMoveItemWithinDrive", "canShare", "canMoveChildrenWithinDrive", "canModifyContentRestriction",
    "canAddFolderFromAnotherDrive", "canChangeSecurityUpdateEnabled", "canAcceptOwnership",
    "canReadLabels", "canModifyLabels", "canModifyEditorContentRestriction",
    "canModifyOwnerContentRestriction", "canRemoveContentRestriction",
    "canDisableInheritedPermissions", "canEnableInheritedPermissions",
    "canChangeItemDownloadRestriction", "canStartApproval", "canAccessViaGenAi",
)

FILE_SCHEMA: Dict[str, Any] = {
    k: LEAF
    for k in (
        "kind", "driveId", "fileExtension", "copyRequiresWriterPermission", "md5Checksum",
        "contentHints", "writersCanShare", "viewedByMe", "mimeType", "exportLinks", "parents",
        "thumbnailLink", "iconLink", "shared", "headRevisionId", "webViewLink",
        "webContentLink", "size", "viewersCanCopyContent", "hasThumbnail", "spaces",
        "folderColorRgb", "id", "name", "description", "starred", "trashed", "explicitlyTrashed",
        "createdTime", "modifiedTime", "modifiedByMeTime", "viewedByMeTime", "sharedWithMeTime",
        "quotaBytesUsed", "version", "originalFilename", "ownedByMe", "fullFileExtension",
        "properties", "appProperties", "isAppAuthorized", "teamDriveId", "hasAugmentedPermissions",
        "thumbnailVersion", "trashedTime", "modifiedByMe", "permissionIds", "imageMediaMetadata",
        "videoMediaMetadata", "contentRestrictions", "resourceKey", "linkShareMetadata",
        "labelInfo", "sha1Checksum", "sha256Checksum", "inheritedPermissionsDisabled",
        "downloadRestrictions", "clientEncryptionDetails",
    )
}
FILE_SCHEMA["owners"] = USER_SCHEMA
FILE_SCHEMA["lastModifyingUser"] = USER_SCHEMA
FILE_SCHEMA["sharingUser"] = USER_SCHEMA
FILE_SCHEMA["trashingUser"] = USER_SCHEMA
FILE_SCHEMA["permissions"] = PERMISSION_SCHEMA
FILE_SCHEMA["capabilities"] = {k: LEAF for k in CAPABILITY_KEYS}
FILE_SCHEMA["shortcutDetails"] = {k: LEAF for k in ("targetId", "targetMimeType", "targetResourceKey")}

DRIVE_SCHEMA: Dict[str, Any] = {
    k: LEAF
    for k in (
        "kind", "id", "name", "themeId", "colorRgb", "backgroundImageFile", "backgroundImageLink",
        "createdTime", "hidden", "orgUnitId",
    )
}
DRIVE_SCHEMA["capabilities"] = {
    k: LEAF
    for k in (
        "canAddChildren", "canComment", "canCopy", "canDeleteDrive", "canDownload", "canEdit",
        "canListChildren", "canManageMembers", "canReadRevisions", "canRename", "canRenameDrive",
        "canChangeDriveBackground", "canShare", "canChangeCopyRequiresWriterPermissionRestriction",
        "canChangeDomainUsersOnlyRestriction", "canChangeDriveMembersOnlyRestriction",
        "canChangeSharingFoldersRequiresOrganizerPermissionRestriction", "canResetDriveRestrictions",
        "canDeleteChildren", "canTrashChildren", "canChangeDownloadRestriction",
    )
}
DRIVE_SCHEMA["restrictions"] = {
    k: LEAF
    for k in (
        "copyRequiresWriterPermission", "domainUsersOnly", "driveMembersOnly", "adminManagedRestrictions",
        "sharingFoldersRequiresOrganizerPermission", "downloadRestriction",
    )
}

FILE_LIST_SCHEMA = {"kind": LEAF, "nextPageToken": LEAF, "incompleteSearch": LEAF, "files": FILE_SCHEMA}

CHANGE_SCHEMA = {
    "kind": LEAF, "removed": LEAF, "file": FILE_SCHEMA, "fileId": LEAF, "time": LEAF,
    "driveId": LEAF, "changeType": LEAF, "drive": DRIVE_SCHEMA, "type": LEAF,
    "teamDriveId": LEAF, "teamDrive": DRIVE_SCHEMA,
}
CHANGE_LIST_SCHEMA = {
    "kind": LEAF, "nextPageToken": LEAF, "newStartPageToken": LEAF, "changes": CHANGE_SCHEMA,
}
START_TOKEN_SCHEMA = {"kind": LEAF, "startPageToken": LEAF}
DRIVE_LIST_SCHEMA = {"kind": LEAF, "nextPageToken": LEAF, "drives": DRIVE_SCHEMA}
ABOUT_SCHEMA: Dict[str, Any] = {
    k: LEAF
    for k in (
        "kind", "importFormats", "exportFormats", "maxImportSizes", "maxUploadSize",
        "appInstalled", "folderColorPalette", "driveThemes", "canCreateDrives",
        "canCreateTeamDrives", "teamDriveThemes",
    )
}
ABOUT_SCHEMA["user"] = USER_SCHEMA
ABOUT_SCHEMA["storageQuota"] = {k: LEAF for k in ("limit", "usage", "usageInDrive", "usageInDriveTrash")}

# Default partial responses when no `fields` parameter is sent.
DEFAULT_FILE = {"kind": None, "id": None, "name": None, "mimeType": None}
DEFAULT_DRIVE = {"kind": None, "id": None, "name": None}
DEFAULT_FILE_LIST = {"kind": None, "nextPageToken": None, "incompleteSearch": None, "files": DEFAULT_FILE}
DEFAULT_CHANGE_LIST = {
    "kind": None,
    "nextPageToken": None,
    "newStartPageToken": None,
    "changes": {
        "kind": None, "changeType": None, "time": None, "removed": None, "fileId": None,
        "file": DEFAULT_FILE, "driveId": None, "drive": DEFAULT_DRIVE,
    },
}
DEFAULT_DRIVE_LIST = {"kind": None, "nextPageToken": None, "drives": DEFAULT_DRIVE}
DEFAULT_START_TOKEN = {"kind": None, "startPageToken": None}


def select(value: Any, fields_param: Optional[str], schema: Any, default: Tree) -> Any:
    """Parse, validate and apply a fields parameter, falling back to default."""
    if fields_param is None:
        return apply(value, default)
    tree = parse(fields_param)
    validate(tree, schema)
    return apply(value, tree)
