from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from enum import Enum, IntEnum, IntFlag
from typing import Any, Dict, List, Optional


class SyncFlag(IntFlag):
    """Synchronization flags bitmask tracking sync state and direction."""
    UNSYNCED = 0
    UPLOAD = 1
    DOWNLOAD = 2
    SYNCED = 3  # UPLOAD | DOWNLOAD
    PEG = 4
    PEGGED = 5  # UPLOAD | PEG
    EXT = 8
    BACKUP = 16

    @classmethod
    def is_one_way_syncing(cls, sync_flags: int) -> bool:
        """Return True if node is configured for one-way sync (upload-only or download-only)."""
        if not sync_flags:
            return False
        if not (sync_flags & cls.UPLOAD):
            return True
        if not (sync_flags & cls.DOWNLOAD):
            return True
        return False


class FSFlag(IntFlag):
    """Filesystem item flags."""
    NONE = 0
    TOP = 1
    IGNORED = 2
    BACKEDUP = 4


class CloudFlag(IntFlag):
    """Cloud resource item flags."""
    NONE = 0


class CloudItemType(str, Enum):
    """Cloud resource type discriminator."""
    FOLDER = "F"
    BLOB = "B"
    SPECIAL = "S"
    GOOGLE = "G"


class FSItemType(str, Enum):
    """Filesystem item type discriminator."""
    DIR = "D"
    REG = "R"
    LINK = "L"


class SpecialRootID(IntEnum):
    """Fixed negative node IDs for root containers."""
    MAIN = -1
    SHARED = -2
    TEAM = -3


class ConflictCase(str, Enum):
    """Conflict scenarios detected during synchronization."""
    LOCAL_EDIT_CLOUD_EDIT = "LOCAL_EDIT_CLOUD_EDIT"
    LOCAL_DELETE_CLOUD_EDIT = "LOCAL_DELETE_CLOUD_EDIT"
    LOCAL_EDIT_CLOUD_DELETE = "LOCAL_EDIT_CLOUD_DELETE"


class ConflictResolution(str, Enum):
    """Resolution actions for sync conflicts."""
    ALWAYS_ASK = "ALWAYS_ASK"
    KEEP_LOCAL = "KEEP_LOCAL"
    KEEP_CLOUD = "KEEP_CLOUD"
    RENAME_LOCAL = "RENAME_LOCAL"


# Alias for compatibility with configuration terminology
ConflictResolutionOption = ConflictResolution


@dataclass
class SyncNode:
    """Core synchronization tree node."""
    node_id: int
    parent_id: Optional[int] = None
    sync_flags: SyncFlag = SyncFlag.UNSYNCED

    @property
    def is_two_way_synced(self) -> bool:
        """True if participating in two-way sync or pegged ancestor."""
        return bool(
            (self.sync_flags != SyncFlag.UNSYNCED)
            and (bool(self.sync_flags & SyncFlag.PEG) or bool(self.sync_flags & SyncFlag.SYNCED))
        )

    @property
    def is_l2c_synced(self) -> bool:
        """True if node is local-to-cloud upload only."""
        return bool(
            (self.sync_flags != SyncFlag.UNSYNCED)
            and not (self.sync_flags & SyncFlag.PEG)
            and not (self.sync_flags & SyncFlag.DOWNLOAD)
        )

    @property
    def is_c2l_synced(self) -> bool:
        """True if node is cloud-to-local download only."""
        return bool(
            (self.sync_flags != SyncFlag.UNSYNCED)
            and not (self.sync_flags & SyncFlag.PEG)
            and not (self.sync_flags & SyncFlag.UPLOAD)
        )

    @property
    def is_pegged(self) -> bool:
        """True if pinned selective sync ancestor."""
        return bool(self.sync_flags & SyncFlag.PEG)

    @property
    def is_ext(self) -> bool:
        """True if mounted to an external location."""
        return bool(self.sync_flags & SyncFlag.EXT)


# An adoption conflict has no synced local metadata until its transfer succeeds.
PENDING_ADOPTION_SIZE = -1


@dataclass
class FSItem:
    """Local filesystem item entry corresponding to a sync node."""
    node_id: int
    fs_name: str
    fs_type: str = FSItemType.REG.value
    fs_mtime: float = 0.0
    fs_size: int = 0
    fs_ino: str = ""
    fs_flags: FSFlag = FSFlag.NONE


@dataclass
class CloudItem:
    """Cloud item entry associated with a sync node."""
    node_id: int
    cl_id: str
    cl_name: str
    cl_type: str = CloudItemType.BLOB.value
    cl_mtime: float = 0.0
    cl_size: Optional[int] = None
    cl_mime_type: Optional[str] = None
    cl_checksum: Optional[str] = None
    cl_flags: CloudFlag = CloudFlag.NONE


@dataclass
class SyncChoice:
    """User-configured or inherited selective sync choice."""
    node_id: int
    chosen_sync_flags: SyncFlag = SyncFlag.SYNCED
    chosen_location: Optional[str] = None


@dataclass
class CloudResource:
    """Raw cache of cloud provider metadata (Drive files resource)."""
    cl_id: str
    cl_name: str
    cl_type: str
    cl_mtime: float
    cl_size: Optional[int] = None
    cl_mime_type: Optional[str] = None
    cl_checksum: Optional[str] = None
    props: Dict[str, Any] = field(default_factory=dict)


@dataclass
class Account:
    """Account identity and authentication credentials."""
    id: str
    cloud: str = "gd"
    email: str = ""
    name: str = ""
    photo_url: Optional[str] = None
    read_only: bool = False
    extras: Dict[str, Any] = field(default_factory=dict)
    added_at: Optional[str] = None


@dataclass
class ConflictRecord:
    """Active conflict requiring policy application or user decision."""
    node_id: int
    case: ConflictCase
    resolution: ConflictResolution = ConflictResolution.ALWAYS_ASK
    path: Optional[str] = None
    cl_id: Optional[str] = None
    message: Optional[str] = None
    created_at: float = field(default_factory=time.time)


@dataclass
class ErrorNotice:
    """Error requiring user notice or action."""
    notice_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    node_id: Optional[int] = None
    error_type: str = ""
    message: str = ""
    path: Optional[str] = None
    options: List[str] = field(default_factory=list)
    created_at: float = field(default_factory=time.time)

    @property
    def severity(self) -> str:
        return notice_severity(self.error_type)


# Notice severity from the notice type. INFO: something was
# done, or left alone by design, and nothing waits (the status stays SYNCED).
# ACTION: something is held, or waits for an answer (a prompt: the app status
# is ERROR while one waits). ERROR:
# something failed. A type in neither list is an ERROR.
SEVERITY_INFO = "info"
SEVERITY_ACTION = "action"
SEVERITY_ERROR = "error"
INFO_NOTICES = frozenset((
    "SYMLINK_NOT_SUPPORTED", "LOCAL_DELETE_CLOUD_EDIT", "DOWNLOAD_ONLY_LOCAL_CHANGE",
    "UPLOAD_ONLY_CLOUD_CHANGE", "REMOTE_DELETE_KEPT_LOCAL",
    "GOOGLE_EXPORT_EDITED", "CUSTOM_LOCATION_KEPT", "CUSTOM_LOCATION_REMOVED", "TOP_ITEM_DELETED",
    "TOP_ITEM_EMPTIED", "TOP_ITEM_MOVED", "SHARED_DRIVE_LOST", "READ_ONLY_DELETE", "READ_ONLY_EDIT",
    "READ_ONLY_MOVE", "READ_ONLY_ADD", "WATCH_LIMIT",
))
ACTION_SEVERITY_NOTICES = frozenset((
    "TOP_FOLDER_CONTENT_DELETION", "MISSING_ORIGIN", "REAUTHENTICATE", "INSUFFICIENT_SPACE",
    "INSUFFICIENT_LOCAL_SPACE", "BASE_FOLDER_REFUSED", "TOP_PATH_OVERLAP",
))


def notice_severity(error_type: str) -> str:
    if error_type in INFO_NOTICES:
        return SEVERITY_INFO
    if error_type in ACTION_SEVERITY_NOTICES:
        return SEVERITY_ACTION
    return SEVERITY_ERROR


def severity_counts(notices: List["ErrorNotice"], conflicts: int = 0) -> Dict[str, int]:
    """{info, action, error}: how many notices of each severity; a conflict
    waits for an answer, so it counts as action."""
    out = {SEVERITY_INFO: 0, SEVERITY_ACTION: int(conflicts), SEVERITY_ERROR: 0}
    for n in notices:
        out[n.severity] += 1
    return out


def status_needs_attention(counts: Dict[str, int]) -> bool:
    """The app status is ERROR (a prompt waits) for an
    error or an action-needed notice or a conflict; informational notices
    alone leave it SYNCED or SYNCING."""
    return bool(counts.get(SEVERITY_ERROR) or counts.get(SEVERITY_ACTION))


@dataclass
class ActivityRecord:
    """Activity feed log item."""
    id: Optional[int] = None
    act_type: int = 0
    generated_at: float = field(default_factory=time.time)
    did_at: Optional[float] = None
    parts: Dict[int, str] = field(default_factory=dict)


@dataclass
class ProgressItem:
    """Real-time transfer progress tracking."""
    node_id: Optional[int] = None
    name: str = ""
    direction: str = ""  # 'upload', 'download', or 'scan'
    transferred_bytes: int = 0
    total_bytes: int = 0
    status: str = ""


# Operation events dispatched to changer work / supervisors
@dataclass
class LocalAdd:
    name: str
    consider_move: bool = False
    from_refresh: bool = False


@dataclass
class LocalModify:
    file_info: Optional[Any] = None


@dataclass
class LocalDelete:
    file_info: Optional[Any] = None
    missing_file: bool = False
    # The watcher saw the item renamed away (a MOVED_FROM with no partner),
    # not deleted: its inode still exists somewhere.
    moved_out: bool = False
    # When the delete was observed (time.monotonic()): the watcher read its
    # event, or a scan found the item missing; else when this was made. The
    # index of the ignored folders that decides it must be read after this.
    seen_at: float = field(default_factory=time.monotonic)


@dataclass
class LocalMove:
    name: str
    moved_id: int = 0


@dataclass
class LocalRefresh:
    pass


@dataclass
class LocalIgnore:
    synced_id: Optional[int] = None


@dataclass
class CloudAdd:
    name: str = ""
    cl_node_id: int = 0
    allow_l2c: bool = False


@dataclass
class CloudModify:
    overwrite_local_changes: bool = False


@dataclass
class CloudRename:
    synced_id: int = 0
    new_name: str = ""


@dataclass
class CloudMove:
    new_parent_id: int = 0


@dataclass
class CloudDelete:
    source: str = "CLOUD"


@dataclass
class CloudRefresh:
    recursive: bool = False


@dataclass
class ChoiceChange:
    pass


@dataclass
class ChildrenRefresh:
    """A folder's children were just listed:
    its changer gets a ChoiceChange."""
    parent_id: int


@dataclass
class NodeAdd:
    node_id: int
    parent_id: Optional[int] = None
    sync_flags: SyncFlag = SyncFlag.UNSYNCED
    cl_id: str = ""
    fs_name: str = ""


@dataclass
class NodeUpdate:
    node_id: int
    parent_id: Optional[int] = None
    sync_flags: Optional[SyncFlag] = None


@dataclass
class NodeRemove:
    node_id: int
