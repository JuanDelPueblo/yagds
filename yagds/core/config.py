from __future__ import annotations

import fnmatch
import hashlib
import ipaddress
import json
import logging
import os
import re
import urllib.parse
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional, Set, Tuple, Union

from .models import ConflictCase, ConflictResolution

# Network & concurrency constants
CHUNK_SIZE: int = 524288  # 512 KB upload/download chunk size
LARGE_CHUNK_SIZE: int = 4194304  # 4 MB chunk size for hashing and large streams
MAX_CONCURRENCY: int = 12  # Maximum parallel async transfer tasks
POLL_BACKOFF_MIN: float = 2.0  # Minimum polling backoff delay in seconds
POLL_BACKOFF_MAX: float = 12.0  # Maximum polling backoff delay in seconds
DELETION_TRACKER_DELAY: float = 2.0  # Delay before confirming local deletions in seconds
MTIME_TOLERANCE: float = 1.0  # Filesystem timestamp comparison tolerance in seconds

# Environment variable overrides
ENV_CONFIG_DIR: str = "YAGDS_CONFIG_DIR"
ENV_SOCKET_PATH: str = "YAGDS_SOCKET_PATH"
ENV_CLIENT_ID: str = "YAGDS_CLIENT_ID"
ENV_CLIENT_SECRET: str = "YAGDS_CLIENT_SECRET"

# Default excluded filenames and wildcard patterns
DEFAULT_EXCLUDED_NAMES: Set[str] = {
    "thumbs.db",
    ".ds_store",
    "desktop.ini",
    "icon\r",
    ".appledouble",
    "..namedfork",
    "$recycle.bin",
    ".fseventsd",
    ".spotlight-v100",
    ".trashes",
    ".documentrevisions-v100",
    ".temporaryitems",
    ".dropbox",
    ".dropbox.attr",
    ".dropbox.cache",
}

DEFAULT_EXCLUDED_PATTERNS: Tuple[str, ...] = (
    ".~*-*.yagdsdl",  # yagds's own partial downloads, never a user's file
    ".~lock*",
    "*.tmp",
    "~$*",
    "*.swp",
    "*~",
    "*___jb_tmp___",
    "*___jb_old___",
    ".~$*",
    "._*",
    "*(autosaved)*",
    "#*#",
    "*.asta.bak",
    "*.idlk",
    ".trash-*",
)

# yagds's own partial downloads: ".~<cloud id>-<part>.yagdsdl", where the part
# has no "-" (yagds.transfers.parse_dl_temp_name). A user's file that only
# ends in ".yagdsdl" is not one, and syncs like any other file.
TEMP_DOWNLOAD_REGEX = re.compile(r"^\.~.+-[^-]+\.yagdsdl$")

# Google Workspace MIME Types
MIME_GOOGLE_FOLDER = "application/vnd.google-apps.folder"
MIME_GOOGLE_DOC = "application/vnd.google-apps.document"
MIME_GOOGLE_SHEET = "application/vnd.google-apps.spreadsheet"
MIME_GOOGLE_SLIDES = "application/vnd.google-apps.presentation"
MIME_GOOGLE_DRAWING = "application/vnd.google-apps.drawing"
MIME_GOOGLE_SCRIPT = "application/vnd.google-apps.script"
MIME_GOOGLE_FORM = "application/vnd.google-apps.form"
MIME_GOOGLE_SHORTCUT = "application/vnd.google-apps.shortcut"

MIME_GOOGLE_FUSIONTABLE = "application/vnd.google-apps.fusiontable"
MIME_GOOGLE_MAP = "application/vnd.google-apps.map"
MIME_GOOGLE_NOTE = "application/vnd.google-apps.note"


# ---------------------------------------------------------------------------
# Endpoints and the test-mode guard
# ---------------------------------------------------------------------------

ENV_TEST_MODE: str = "YAGDS_TEST_MODE"

DEFAULT_ENDPOINTS: Dict[str, str] = {
    "drive_api": "https://www.googleapis.com/drive/v3",
    "upload_api": "https://www.googleapis.com/upload/drive/v3",
    "auth": "https://accounts.google.com/o/oauth2/v2/auth",
    "token": "https://oauth2.googleapis.com/token",
    "revoke": "https://oauth2.googleapis.com/revoke",
    "userinfo": "https://www.googleapis.com/oauth2/v3/userinfo",
}

ENDPOINT_ENV: Dict[str, str] = {
    "drive_api": "YAGDS_DRIVE_API_BASE",
    "upload_api": "YAGDS_UPLOAD_API_BASE",
    "auth": "YAGDS_OAUTH_AUTH_URL",
    "token": "YAGDS_OAUTH_TOKEN_URL",
    "revoke": "YAGDS_OAUTH_REVOKE_URL",
    "userinfo": "YAGDS_USERINFO_URL",
}

ENDPOINTS_FILE_NAME = "endpoints.json"


class TestModeViolation(RuntimeError):
    """YAGDS_TEST_MODE=1 is set and a URL does not point at a loopback host."""

    __test__ = False  # not a pytest test class


@dataclass(frozen=True)
class Endpoints:
    drive_api: str
    upload_api: str
    auth: str
    token: str
    revoke: str
    userinfo: str

    def as_dict(self) -> Dict[str, str]:
        return {k: getattr(self, k) for k in DEFAULT_ENDPOINTS}


def is_test_mode() -> bool:
    """Test mode is on for any non-empty value except an explicit off
    ("0", "false", "no", "off"): a typo such as "true" must not turn the
    guard off."""
    v = os.environ.get(ENV_TEST_MODE, "").strip().lower()
    return v not in ("", "0", "false", "no", "off")


def is_loopback_url(url: str) -> bool:
    """True if the URL's host is a loopback address or localhost."""
    try:
        host = urllib.parse.urlsplit(url).hostname
    except ValueError:
        return False
    if not host:
        return False
    host = host.strip("[]").lower()
    if host in ("localhost", "localhost.localdomain", "ip6-localhost"):
        return True
    if ":" in host:
        # A zone id ("%eth0") is only valid on an IPv6 literal.
        host = host.split("%", 1)[0]
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def guard_url(url: str) -> str:
    """Refuse a URL that is not loopback while YAGDS_TEST_MODE=1 is set.

    Every outbound request goes through this check (Drive calls, resumable
    session URIs, OAuth token, userinfo and service-account token URIs)."""
    if is_test_mode() and not is_loopback_url(url):
        raise TestModeViolation(
            f"{ENV_TEST_MODE}=1 is set and refuses a non-loopback endpoint: {url}"
        )
    return url


def get_endpoints(config_dir: Optional[Union[str, Path]] = None) -> Endpoints:
    """Resolve Google endpoints: defaults, then <config_dir>/endpoints.json,
    then YAGDS_* environment variables (highest priority)."""
    values = dict(DEFAULT_ENDPOINTS)
    cfg: Optional[Path] = None
    if config_dir is not None:
        cfg = Path(config_dir)
    elif os.getenv(ENV_CONFIG_DIR):
        cfg = Path(os.getenv(ENV_CONFIG_DIR, "")).expanduser()
    if cfg is not None:
        f = cfg / ENDPOINTS_FILE_NAME
        if f.is_file():
            try:
                data = json.loads(f.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                raise RuntimeError(f"Cannot read {f}: {exc}") from exc
            for k, v in data.items():
                if k in values and isinstance(v, str) and v:
                    values[k] = v
    for k, env in ENDPOINT_ENV.items():
        v = os.environ.get(env)
        if v:
            values[k] = v
    return Endpoints(**{k: v.rstrip("/") for k, v in values.items()})


def guard_endpoints(endpoints: Optional[Endpoints] = None) -> Endpoints:
    """Check every configured endpoint against the test-mode guard."""
    ep = endpoints or get_endpoints()
    for url in ep.as_dict().values():
        guard_url(url)
    return ep


# ---------------------------------------------------------------------------
# Timers and sizes (production defaults; tests override through env)
# ---------------------------------------------------------------------------

def _env_float(name: str, default: float) -> float:
    v = os.environ.get(name)
    if v is None or v == "":
        return default
    try:
        return float(v)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {v!r}") from exc


def _env_int(name: str, default: int) -> int:
    return int(_env_float(name, float(default)))


@dataclass(frozen=True)
class Timings:
    poll_min: float  # first wait after a poll with changes
    poll_max: float  # idle cap
    delete_delay: float  # DeletionTracker window for an inotify delete
    delete_delay_missing: float  # DeletionTracker window for a scan-found missing file
    move_pair_delay: float  # MOVED_FROM waits this long for its MOVED_TO
    scan_delay: float  # sleep before the start-up scan (0: none, the existing behaviour)
    retry_max_wait: float  # cap for 5xx / rate-limit backoff
    retry_jitter: float  # random 0..jitter added to each backoff
    offline_max_wait: float  # cap for transport-error backoff
    work_retry_base: float  # first retry delay of a failed sync work
    work_retry_max: float  # cap of the work retry delay
    token_refresh_margin: float  # refresh an access token this long before expiry
    match_trust_window: float  # trust the DB for name matches this long after a listing
    reapply_interval: float  # re-derive cloud changes not yet applied locally this often (0: never)
    add_delay: float = 1.0  # a new local item settles this long before it is added
    add_delay_from_refresh: float = 2.0  # the same for an item a scan found
    add_delay_for_tmp: float = 10.0  # further wait for a default temporary name ("Untitled Document...")
    skipped_scan_delay: float = 900.0  # the skipped boot scan runs this much later
    feed_lag: float = 900.0  # a folder delete also lists the items modified this long ago or less (0: never)


def get_timings() -> Timings:
    return Timings(
        poll_min=_env_float("YAGDS_POLL_MIN", POLL_BACKOFF_MIN),
        poll_max=_env_float("YAGDS_POLL_MAX", POLL_BACKOFF_MAX),
        delete_delay=_env_float("YAGDS_DELETE_DELAY", DELETION_TRACKER_DELAY),
        delete_delay_missing=_env_float("YAGDS_DELETE_DELAY_MISSING", 4.0),
        move_pair_delay=_env_float("YAGDS_MOVE_PAIR_DELAY", 0.2),
        scan_delay=_env_float("YAGDS_SCAN_DELAY", 0.0),
        retry_max_wait=_env_float("YAGDS_RETRY_MAX_WAIT", 60.0),
        retry_jitter=_env_float("YAGDS_RETRY_JITTER", 2.0),
        offline_max_wait=_env_float("YAGDS_OFFLINE_MAX_WAIT", 40.0),
        work_retry_base=_env_float("YAGDS_WORK_RETRY_BASE", 2.0),
        work_retry_max=_env_float("YAGDS_WORK_RETRY_MAX", 42.0),
        token_refresh_margin=_env_float("YAGDS_TOKEN_REFRESH_MARGIN", 600.0),
        match_trust_window=_env_float("YAGDS_MATCH_TRUST_WINDOW", 300.0),
        reapply_interval=_env_float("YAGDS_REAPPLY_INTERVAL", 300.0),
        add_delay=_env_float("YAGDS_ADD_DELAY", 1.0),
        add_delay_from_refresh=_env_float("YAGDS_ADD_DELAY_SCAN", 2.0),
        add_delay_for_tmp=_env_float("YAGDS_ADD_DELAY_TMP", 10.0),
        skipped_scan_delay=_env_float("YAGDS_SKIPPED_SCAN_DELAY", 900.0),
        feed_lag=_env_float("YAGDS_FEED_LAG", 900.0),
    )


UPLOAD_CHUNK_MULTIPLE = 256 * 1024


def get_download_chunk_size() -> int:
    """Bytes read from the network and written to the temp file per step."""
    n = _env_int("YAGDS_DOWNLOAD_CHUNK_SIZE", CHUNK_SIZE)
    if n <= 0:
        raise ValueError("YAGDS_DOWNLOAD_CHUNK_SIZE must be positive")
    return n


def get_upload_chunk_size() -> int:
    """Bytes per resumable-upload PUT; a multiple of 256 KiB (Drive's rule)."""
    n = _env_int("YAGDS_UPLOAD_CHUNK_SIZE", CHUNK_SIZE)
    if n <= 0 or n % UPLOAD_CHUNK_MULTIPLE:
        raise ValueError("YAGDS_UPLOAD_CHUNK_SIZE must be a positive multiple of 262144")
    return n


def get_list_page_size() -> int:
    n = _env_int("YAGDS_LIST_PAGE_SIZE", 1000)
    return max(1, min(n, 1000))


# ---------------------------------------------------------------------------
# Private files (tokens live in settings.db)
# ---------------------------------------------------------------------------

def ensure_private_dir(path: Path) -> Path:
    """Create `path` (and parents) and make the leaf 0700."""
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        os.chmod(path, 0o700)
    except OSError:
        pass
    return path


def ensure_private_file(path: Path) -> Path:
    """Create `path` if missing with mode 0600, and force 0600 if it exists.
    SQLite creates its -wal/-shm files with the main file's mode.

    An existing file is never opened here: it may be an SQLite database this
    process already has open, and closing any other descriptor of it drops
    the process's POSIX locks on it, SQLite's included. Another connection
    may then take itself for the last one and delete the -wal and -shm
    files under the live one, whose writes no other process sees until it
    closes (and which can corrupt the database)."""
    try:
        fd = os.open(str(path), os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
    except FileExistsError:
        pass
    else:
        os.close(fd)
    os.chmod(path, 0o600)
    for suffix in ("-wal", "-shm", "-journal"):
        side = Path(str(path) + suffix)
        if side.exists():
            try:
                os.chmod(side, 0o600)
            except OSError:
                pass
    return path


def get_config_dir(custom_path: Optional[Union[str, Path]] = None, *, create: bool = True) -> Path:
    """Resolve and return configuration directory path, creating it (0700) if necessary."""
    if custom_path:
        base = Path(custom_path).expanduser().resolve()
    elif os.getenv(ENV_CONFIG_DIR):
        base = Path(os.getenv(ENV_CONFIG_DIR, "")).expanduser().resolve()
    else:
        base = Path.home() / ".config" / "yagds"
    return ensure_private_dir(base) if create else base


def get_socket_path(custom_path: Optional[Union[str, Path]] = None) -> Path:
    """Resolve and return the UNIX domain socket path for daemon IPC."""
    if custom_path:
        return Path(custom_path).expanduser().absolute()
    if os.getenv(ENV_SOCKET_PATH):
        return Path(os.getenv(ENV_SOCKET_PATH, "")).expanduser().absolute()
    uid = os.getuid() if hasattr(os, "getuid") else 1000
    return Path(f"/tmp/yagds-{uid}.sock")


def get_settings_db_path(config_dir: Optional[Path] = None) -> Path:
    """Return the path to the global settings database."""
    base = config_dir or get_config_dir()
    return base / "settings.db"


def get_account_db_path(account_id: str, config_dir: Optional[Path] = None) -> Path:
    """Return the path to an account sync database."""
    base = config_dir or get_config_dir()
    return base / f"data-{account_id}.db"


def get_temp_download_name(cl_id: str) -> str:
    """Generate temporary download filename in format .~<cl_id>-<hash6>.yagdsdl."""
    digest = hashlib.sha256(f"{cl_id}:{os.urandom(8).hex()}".encode("utf-8")).hexdigest()[:6]
    return f".~{cl_id}-{digest}.yagdsdl"


def is_temp_download_file(filename: str) -> bool:
    """Check if a filename is one of yagds's own partial downloads."""
    return bool(TEMP_DOWNLOAD_REGEX.match(filename))


def is_excluded_file(path_or_name: Union[str, Path]) -> bool:
    """Return True if the file or directory matches hardcoded exclusion patterns."""
    name = Path(path_or_name).name.lower()
    if name in DEFAULT_EXCLUDED_NAMES:
        return True
    for pattern in DEFAULT_EXCLUDED_PATTERNS:
        if fnmatch.fnmatch(name, pattern):
            return True
    return False


def is_google_doc_mime(mime_type: Optional[str]) -> bool:
    """Check if a MIME type corresponds to a Google Workspace document."""
    if not mime_type:
        return False
    return mime_type.startswith("application/vnd.google-apps.") and mime_type != MIME_GOOGLE_FOLDER


def get_default_conflict_resolutions() -> Dict[str, str]:
    """Return default conflict resolution policies for all conflict scenarios."""
    return {
        ConflictCase.LOCAL_EDIT_CLOUD_EDIT.value: ConflictResolution.ALWAYS_ASK.value,
        ConflictCase.LOCAL_DELETE_CLOUD_EDIT.value: ConflictResolution.ALWAYS_ASK.value,
        ConflictCase.LOCAL_EDIT_CLOUD_DELETE.value: ConflictResolution.ALWAYS_ASK.value,
    }


# -- app settings (settings.db) -----------------------------------------------------------------

# every known app setting with its default.
# A key stored by an older version that is not here is ignored.
APP_SETTING_DEFAULTS: Dict[str, Any] = {
    "paused": False,
    "skip_local_scan": False,
    "missing_file_behavior": "DELETE",
    "show_symlink_prompts": True,
}


def read_app_setting(settings_db: Any, key: str) -> Any:
    """A stored app setting, read at decision time (so a change made over
    IPC or through the CLI applies at once), else its default. A read that
    fails gives the default."""
    default = APP_SETTING_DEFAULTS.get(key)
    if isinstance(default, dict):
        default = dict(default)
    if settings_db is None:
        return default
    try:
        return settings_db.get_setting(key, default)
    except Exception:
        logging.getLogger(__name__).warning("Could not read the setting %s; using its default", key)
        return default
