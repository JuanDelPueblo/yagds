"""Work-level error classification: which errors a sync work retries, how,
and which notice it raises.

`classify(work, exc)` is pure: it looks only at the work's class and the
exception and returns a `Decision`. `Work.run` (base.py) carries it out and
the notices are posted by `ErrorNoticesMixin` (error_notices.py).

Policy:
- rate limits (403/429 with a rate-limit reason), 503 and network failures
  (timeouts, dropped connections, an unusable proxy) retry for as long as they last, with the
  work backoff (2 s doubling to 42 s), honouring Retry-After, and raise no
  notice (no HttpTimedOutPrompt is ever raised);
- other 5xx: after 3 work retries one notice (UnhandledServerErrorPrompt);
  the work keeps retrying with the capped backoff and the notice clears
  when it succeeds;
- 400: 3 silent retries, then a notice (BadRequestErrorPrompt) and the work
  stops; RETRY runs it again;
- a local permission error: 3 retries, then LocalPermissionErrorPrompt;
- 403 on an upload, move, rename or delete: CloudPermissionErrorPrompt at
  once (a modify keeps the local edit; there is no REVERT);
- 403 on a download: CannotDownloadInfoPrompt (a new item is unsynced first);
- an invalid local name on a download: DownloadInvalidFilenamePrompt (the
  item is unsynced first);
- storage quota: InsufficientSpacePrompt for the account; uploads at least
  as large as the failed one wait for RETRY;
- local disk full: one account notice;
- anything else: 3 retries, then UnhandledErrorPrompt (SYNC_ERROR).
A stopped work changes nothing more: both sides stay as they were.
"""

from __future__ import annotations

import errno
from dataclasses import dataclass
from typing import Any, Optional, Tuple

from .permissions import AccessPreservationError
from ..drive.client import (
    AuthenticationError,
    BadRequestError,
    ChecksumMismatchError,
    LocalFileModifiedError,
    NetworkError,
    PermissionDeniedError,
    RateLimitError,
    ReauthRequiredError,
    ServerError,
    StorageQuotaError,
)

MAX_FILE_WORK_RETRIES = 3  # FileWork.MAX_RETRIES

# Notice types (sync_errors.error_type) raised by a failed work.
SYNC_ERROR = "SYNC_ERROR"  # BadRequest / Unhandled / UnhandledServer error prompts
CLOUD_PERMISSION = "CLOUD_PERMISSION"
LOCAL_PERMISSION = "LOCAL_PERMISSION"
CANNOT_DOWNLOAD = "CANNOT_DOWNLOAD"
DOWNLOAD_INVALID_FILENAME = "DOWNLOAD_INVALID_FILENAME"
INSUFFICIENT_SPACE = "INSUFFICIENT_SPACE"
INSUFFICIENT_LOCAL_SPACE = "INSUFFICIENT_LOCAL_SPACE"

# Notices tied to one work's item: cleared when a later run of that work on
# that item succeeds (the cause is gone).
ITEM_NOTICES = (SYNC_ERROR, CLOUD_PERMISSION, LOCAL_PERMISSION, CANNOT_DOWNLOAD)
# Account-level notices (one per account, path None).
ACCOUNT_NOTICES = (INSUFFICIENT_SPACE, INSUFFICIENT_LOCAL_SPACE)

DOWNLOAD_WORKS = ("AddLocalItem", "ModifyLocalReg")
UPLOAD_WORKS = ("AddCloudItem", "ModifyCloudReg")
INVALID_NAME_ERRNOS = (errno.ENAMETOOLONG, errno.EILSEQ, errno.EINVAL)
NO_SPACE_ERRNOS = (errno.ENOSPC, errno.EDQUOT)
LOCAL_PERMISSION_ERRNOS = (errno.EACCES, errno.EPERM, errno.EROFS)

# What a work does: the cloud action named in the permission notices, and
# the local one named in the local-permission notice.
CLOUD_ACTIONS = {
    "AddCloudItem": "upload", "ModifyCloudReg": "modify", "RemoveCloudItem": "remove",
    "MoveCloudItem": "move",
}
LOCAL_ACTIONS = {
    "AddLocalItem": "create", "ModifyLocalReg": "update", "RemoveLocalItem": "delete",
    "RenameLocalItem": "rename", "MoveLocalItem": "move", "AddCloudItem": "read",
    "ModifyCloudReg": "read",
}


class UploadsPaused(Exception):
    """The cloud is out of space for an upload this large (InsufficientSpace):
    the work waits for RETRY on the account's INSUFFICIENT_SPACE notice."""

    def __init__(self, size: int) -> None:
        super().__init__(f"uploads of {size} bytes or more are paused: the Drive storage quota is exceeded")
        self.size = size


# Decision kinds.
BACKOFF = "backoff"  # retry with backoff for as long as it lasts, no notice
NOTICE_AND_BACKOFF = "notice_and_backoff"  # after `retries`, one notice; keep retrying
RETRY_THEN_STOP = "retry_then_stop"  # after `retries`, a notice and stop
STOP = "stop"  # a notice at once and stop
REAUTH = "reauth"  # the account must log in again: stop quietly (the account posts it)
AUTH_INVALID = "auth_invalid"  # 401 after a refresh: suspend the account and ask to log in
PARK = "park"  # wait for RETRY on an account notice that is already up


@dataclass(frozen=True)
class Decision:
    kind: str
    notice: Optional[str] = None  # notice type
    retries: int = 0
    reason: str = ""  # which handler: bad_request, server, unhandled, cloud_permission, ...


def errno_of(exc: BaseException) -> Optional[int]:
    """The errno of a local OSError, also when it is wrapped (raise ... from)."""
    seen = 0
    cur: Optional[BaseException] = exc
    while cur is not None and seen < 5:
        if isinstance(cur, OSError) and cur.errno is not None:
            return cur.errno
        cur = cur.__cause__ or cur.__context__
        seen += 1
    return None


def classify(work_class: str, exc: BaseException, transient: Tuple[type, ...] = ()) -> Decision:
    """The policy for `exc` raised by a work of class `work_class`.
    `transient` are the engine's own retry-later errors (base.RetryLater):
    retried like a changed local file."""
    if isinstance(exc, AccessPreservationError):
        return Decision(STOP, LOCAL_PERMISSION, reason="preserve_access")
    if isinstance(exc, UploadsPaused):
        return Decision(PARK, INSUFFICIENT_SPACE, reason="space")
    if isinstance(exc, ReauthRequiredError):
        return Decision(REAUTH)
    if isinstance(exc, AuthenticationError):
        return Decision(AUTH_INVALID)
    if isinstance(exc, StorageQuotaError):
        # Before RateLimitError, its base class: a full Drive never clears
        # by waiting.
        return Decision(STOP, INSUFFICIENT_SPACE, reason="space")
    if isinstance(exc, RateLimitError):
        return Decision(BACKOFF, reason="rate_limit")
    if isinstance(exc, ServerError):
        if exc.status_code == 503:
            return Decision(BACKOFF, reason="unavailable")
        return Decision(NOTICE_AND_BACKOFF, SYNC_ERROR, MAX_FILE_WORK_RETRIES, reason="server")
    if isinstance(exc, NetworkError):
        return Decision(BACKOFF, reason="network")
    if isinstance(exc, PermissionDeniedError):
        if work_class in DOWNLOAD_WORKS:
            return Decision(STOP, CANNOT_DOWNLOAD, reason="cannot_download")
        return Decision(STOP, CLOUD_PERMISSION, reason="cloud_permission")
    if isinstance(exc, BadRequestError) or isinstance(exc.__cause__, BadRequestError):
        # Also a refused upload session (local_to_cloud.UploadSession raises
        # RetryLater from the 400).
        return Decision(RETRY_THEN_STOP, SYNC_ERROR, MAX_FILE_WORK_RETRIES, reason="bad_request")
    if isinstance(exc, (LocalFileModifiedError, ChecksumMismatchError) + tuple(transient)):
        from .base import MAX_WORK_RETRIES
        return Decision(RETRY_THEN_STOP, SYNC_ERROR, MAX_WORK_RETRIES, reason="unhandled")
    code = errno_of(exc)
    if code in NO_SPACE_ERRNOS:
        return Decision(STOP, INSUFFICIENT_LOCAL_SPACE, reason="local_space")
    if code in INVALID_NAME_ERRNOS and work_class == "AddLocalItem":
        return Decision(STOP, DOWNLOAD_INVALID_FILENAME, reason="invalid_name")
    if isinstance(exc, PermissionError) or code in LOCAL_PERMISSION_ERRNOS:
        return Decision(RETRY_THEN_STOP, LOCAL_PERMISSION, MAX_FILE_WORK_RETRIES, reason="local_permission")
    return Decision(RETRY_THEN_STOP, SYNC_ERROR, MAX_FILE_WORK_RETRIES, reason="unhandled")


def notice_options(notice: str) -> list:
    """The options of each notice. REPORT (open an error
    report in a browser) has no meaning headless; the SYNC_ERROR family
    offers DISMISS instead (it never changes content). Every one of them
    offers DISMISS: it removes the notice and nothing else (`error
    dismiss-all` skips the five that report retried work)."""
    return {
        SYNC_ERROR: ["RETRY", "DISMISS"],
        CLOUD_PERMISSION: ["RETRY", "DISMISS"],
        LOCAL_PERMISSION: ["RETRY", "DISMISS"],
        CANNOT_DOWNLOAD: ["DISMISS"],
        DOWNLOAD_INVALID_FILENAME: ["RETRY", "UNSYNC", "DISMISS"],
        INSUFFICIENT_SPACE: ["RETRY", "DISMISS"],
        INSUFFICIENT_LOCAL_SPACE: ["RETRY", "DISMISS"],
    }.get(notice, ["RETRY", "DISMISS"])


def short_error(exc: BaseException, limit: int = 200) -> str:
    """The first line of an error, at most `limit` characters (a Drive
    error carries its whole JSON body)."""
    text = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
    text = text.rstrip(" ({")
    return text if len(text) <= limit else text[:limit - 3] + "..."


def notice_message(decision: Decision, work_class: str, name: str, parent: Optional[str], exc: BaseException,
                   size: Any = None) -> str:
    """The notice text (wording)."""
    r = decision.reason
    err = short_error(exc)
    if r == "bad_request":
        return (f"An unexpected error occurred doing {work_class}: the server has received an invalid "
                f"request while syncing {name}.")
    if r == "server":
        return (f"An unexpected server error occurred doing {work_class}. The error message reads: {err}. "
                f"Please retry after a few moments.")
    if r == "cloud_permission":
        action = CLOUD_ACTIONS.get(work_class, "change")
        where = f" to {parent}" if parent and action == "upload" else ""
        return (f"You don't have permission to {action} {name}{where}. "
                f"Please gain the necessary permissions and retry.")
    if r == "cannot_download":
        why = ""
        if getattr(exc, "reason", None) == "cannotDownloadAbusiveFile":
            why = " File is marked as malware or spam and can only be downloaded by the owner."
        return f"Cannot download {name}.{why}"
    if r == "invalid_name":
        return (f"Cannot download {name}: the filename may be too long or contain characters this "
                f"computer does not allow. It is not synced; rename it in Google Drive, then retry.")
    if r == "preserve_access":
        return (f"Couldn't update {name}. Check ownership, permissions and extended attributes, "
                "then retry this file.")
    if r == "local_permission":
        action = LOCAL_ACTIONS.get(work_class, "change")
        where = f" in {parent}" if parent else ""
        return f"Cannot {action} {name}{where}. Please check its permissions and retry."
    if r == "space":
        return ("Unable to sync to Google Drive as storage quota has been exceeded. "
                "Please free up space before retrying.")
    if r == "local_space":
        return (f"Unable to download {name}: there is not enough free space on this computer. "
                f"Please free up space before retrying.")
    return f"An unexpected error occurred doing {work_class} on {name}: {err}"
