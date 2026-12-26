"""The sync engine: per-node changer works, cloud and local event handling,
first sync and the multi-account coordinator.

State model (one node per cloud id):
- `cl_items` of a node holds the LAST-SYNCED cloud state; `fs_items` the
  last-synced local state. A node with a cloud row and no local row is known
  in the cloud but not (yet) on disk.
- A cloud resource whose ancestry does not reach the real My Drive root id
  (stored as the cloud row of node -1) gets no node: it is held in the cache.
- First sync and every start run the same reconcile: a local scan (untracked
  entries are matched by name against cloud children and adopted when the
  content is identical, otherwise reported as a conflict) and a cloud pass
  (cloud nodes without a local row are downloaded, deferring to an untracked
  local item of the same name). Nothing is ever deleted because of a listing.
"""

# This module keeps the coordinator (SyncEngine) and re-exports every name it
# had before the engine was split into the yagds.sync package, so
# `from yagds.sync.engine import X` keeps working.
# ruff: noqa: F401

from __future__ import annotations

import asyncio
import ctypes
from glob import escape as glob_escape
import errno
import hashlib
import json
import logging
import mimetypes
import os
import re
import sqlite3
import stat as statmod
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Union

from ..core.config import (
    LARGE_CHUNK_SIZE,
    MAX_CONCURRENCY,
    MIME_GOOGLE_FOLDER,
    MTIME_TOLERANCE,
    get_account_db_path,
    get_config_dir,
    get_default_conflict_resolutions,
    get_settings_db_path,
    get_timings,
    get_upload_chunk_size,
    is_excluded_file,
    is_temp_download_file,
    read_app_setting,
)
from ..core.db import AccountSyncDB, SettingsDB
from ..core.yaml_config import YagdsConfig
from .fswatcher import (
    DeletionTracker,
    FSEvent,
    LocalFSWatcher,
    MoveTracker,
    TopFolderContentDeletionNotice,
    are_mtimes_different,
    remove_local_item,
    scan_directory,
)
from ..drive.client import (
    AwareChunkedReader,
    BadRequestError,
    ChecksumMismatchError,
    GDClient,
    GDClientError,
    LocalFileModifiedError,
    NetworkError,
    NotFoundError,
    PermissionDeniedError,
    RateLimitError,
    ReauthRequiredError,
    ServerError,
    UploadSessionExpiredError,
)
from ..core.ignore import (
    IgnoreMatcher,
    resolve_collision_name,
    sanitize_fs_name,
    truncate_utf8_name,
)
from ..core.models import (
    Account,
    ChoiceChange,
    CloudAdd,
    CloudDelete,
    CloudItem,
    CloudItemType,
    CloudModify,
    CloudMove,
    CloudRefresh,
    CloudRename,
    ConflictCase,
    ConflictRecord,
    ConflictResolution,
    ErrorNotice,
    FSFlag,
    FSItem,
    PENDING_ADOPTION_SIZE,
    FSItemType,
    LocalAdd,
    LocalDelete,
    LocalIgnore,
    LocalModify,
    LocalMove,
    LocalRefresh,
    NodeAdd,
    NodeRemove,
    NodeUpdate,
    ProgressItem,
    SpecialRootID,
    SyncFlag,
    severity_counts,
)
from ..drive.poller import (
    MAIN_TOP,
    CloudChangePoller,
    attach_held_children,
    cloud_item_from_file,
    is_stale,
    process_resources,
    resolve_parent_node,
    resource_from_file,
)
from .base import (
    _cl_row,
    _is_dir_node,
    _LOCAL_DUP_RE,
    _TEMP_NAME_RE,
    DownloadObsolete,
    escape_q,
    HOLD_CHECK_INTERVAL,
    HOLD_PREFIX,
    INTENT_PREFIX,
    is_vacated_name,
    LIST_RETRIES,
    LMOVE_PREFIX,
    logger,
    MAX_WORK_RETRIES,
    RETRYABLE,
    RetryLater,
    STATE_PREF_LISTED,
    STATE_PREF_ROOT_ID,
    UNAVAILABLE,
    VACATED_NAME_PREFIX,
    Work,
)
from .fsops import (
    _AT_FDCWD,
    _remove_temps,
    _RENAME_NOREPLACE,
    _renameat2,
    fs_differs,
    fs_ino,
    fsync_dir,
    local_presence,
    md5_of,
    place_no_replace,
    rename_no_replace,
)
from .gdocs import (
    GOOGLE_DOC_EXTENSIONS,
    LINK_FILE_EXTENSIONS,
    LINK_FILE_MAX_BYTES,
    read_link_file,
    strip_google_doc_extension,
)
from .conflicts import ANSWERS_BY_CASE, conflict_name, ConflictResolver, ConflictsMixin
from .local_to_cloud import (
    AddCloudItem,
    LocalToCloudMixin,
    ModifyCloudReg,
    MoveCloudItem,
    RemoveCloudItem,
    UPLOAD_SESSION_TTL,
    UploadSession,
)
from .cloud_to_local import (
    _rewatch,
    AddLocalItem,
    CloudToLocalMixin,
    IgnoreLocalItem,
    ModifyLocalReg,
    MoveLocalItem,
    RemoveLocalItem,
    RenameLocalItem,
)
from .reconcile import ListingMixin, ReconcileDir
from .choices import ApplyChildChoicesTask
from .changers import (
    _move_self,
    ChangeSyncedDir,
    ChangeSyncedGDDir,
    ChangeSyncedItem,
    ChangeSyncedReg,
    NoWork,
    SubWorkTracker,
)
from .cloud_updates import CloudUpdatesMixin, HandleCloudUpdates
from .local_events import HandleFSEvents, LocalEventsMixin
from .scan_identity import ScanIdentityMixin
from .adoption import AdoptionMixin
from .boot import BootMixin
from .tops import MountTopGDItem, TopsMixin
from .context import AccountSyncContext

try:
    from .fsops import _libc
except ImportError:  # pragma: no cover - bound only where libc loads
    pass


class SyncEngine:
    """Single-account sync coordinator."""

    ACCOUNT_START_FAILURE = "ACCOUNT_START_FAILED"

    @staticmethod
    def _start_failure_notice_id(account_id: str) -> str:
        return f"account-start:{account_id}"

    @classmethod
    def _startup_failure(cls, notices: List[ErrorNotice]) -> Optional[ErrorNotice]:
        return next((n for n in notices if n.error_type == cls.ACCOUNT_START_FAILURE), None)

    @staticmethod
    def _startup_failure_message(account: Account, exc: Exception) -> str:
        if isinstance(exc, OSError) and exc.errno == errno.EMFILE:
            return (
                f"Couldn't start syncing {account.email}. Too many open files. "
                "Check the open file limit and the inotify limit "
                "(fs.inotify.max_user_instances), then restart yagds."
            )
        return f"Couldn't start syncing {account.email}. {exc}. Restart yagds after fixing the problem."

    def __init__(
        self,
        config_dir: Optional[Union[str, Path]] = None,
        settings_db: Optional[SettingsDB] = None,
        auth_manager: Optional[Any] = None,
        yaml_config: Optional[YagdsConfig] = None,
    ) -> None:
        self.config_dir = Path(config_dir) if config_dir else get_config_dir()
        self.settings_db = settings_db or SettingsDB(get_settings_db_path(self.config_dir))
        self._auth_manager = auth_manager
        self.yaml_config = yaml_config
        self.accounts: Dict[str, AccountSyncContext] = {}
        self._running = False
        self._event_subscribers: List[Callable[[Dict[str, Any]], None]] = []
        self._start_tasks: Dict[str, asyncio.Task] = {}

    @property
    def auth_manager(self) -> Any:
        if self._auth_manager is None:
            from ..drive.auth import AuthManager

            self._auth_manager = AuthManager(config_dir=self.config_dir, settings_db=self.settings_db)
        return self._auth_manager

    def make_client(self, account: Account) -> GDClient:
        return GDClient(auth_manager=self.auth_manager, account_id=account.id, endpoints=self.auth_manager.endpoints)

    def subscribe_events(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        self._event_subscribers.append(callback)

    def _broadcast_event(self, event_data: Dict[str, Any]) -> None:
        for subscriber in self._event_subscribers:
            try:
                subscriber(event_data)
            except Exception as exc:
                logger.debug("Event subscriber failed: %s", exc)

    def add_account_context(self, account: Account, client: Optional[GDClient] = None,
                            root_path: Optional[Union[str, Path]] = None,
                            yaml_config: Any = None) -> AccountSyncContext:
        db_path = get_account_db_path(account.id, self.config_dir)
        db = AccountSyncDB(account_id=account.id, db_path=db_path)
        root = root_path or account.extras.get("sync_dir") or None
        try:
            ctx = AccountSyncContext(account=account, client=client or self.make_client(account), db=db, root_path=root)
        except Exception as exc:
            self._record_start_failure(account, exc, db)
            db.close()
            raise
        ctx.yaml_config = self.yaml_config if yaml_config is None else yaml_config
        ctx.on_account_extras = self._store_account_extras
        ctx.app_setting = lambda key: read_app_setting(self.settings_db, key)
        ctx.ignore_matcher.symlink_prompts = lambda: bool(ctx.app_setting("show_symlink_prompts"))
        ctx.ignore_matcher.bases = lambda: list(ctx.fswatcher._base_paths)
        ctx.progress_listeners.append(
            lambda item: self._broadcast_event({"type": "progress", "account_id": account.id, "item": item.__dict__})
        )
        self.accounts[account.id] = ctx
        return ctx

    def _store_account_extras(self, account_id: str, extras: Dict[str, Any]) -> None:
        try:
            self.settings_db.update_account_extras(account_id, extras)
        except KeyError:
            pass

    async def _start_account(self, ctx: AccountSyncContext, *, reauth: bool = False) -> None:
        """One account failing never stops another."""
        try:
            if reauth:
                await ctx.resume_after_reauth(ctx.account)
            else:
                await ctx.start()
            if ctx.started:
                ctx.db.dismiss_notice(self._start_failure_notice_id(ctx.account.id))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            ctx.state = "failed"
            self._record_start_failure(ctx.account, exc, ctx.db)
            logger.exception("While loading %s", ctx.account.email)

    def _record_start_failure(self, account: Account, exc: Exception, db: AccountSyncDB) -> None:
        try:
            db.add_notice(ErrorNotice(
                notice_id=self._start_failure_notice_id(account.id),
                error_type=self.ACCOUNT_START_FAILURE,
                message=self._startup_failure_message(account, exc),
            ))
        except Exception:
            logger.exception("Could not record the startup failure for %s", account.email)

    def start_account(self, ctx: AccountSyncContext) -> asyncio.Task:
        task = asyncio.create_task(self._start_account(ctx))
        self._start_tasks[ctx.account.id] = task
        return task

    async def start(self) -> None:
        """Start every configured account, each in its own guarded task."""
        if self._running:
            return
        self._running = True
        for acc in self.settings_db.list_accounts():
            if acc.id not in self.accounts and acc.extras.get("sync_dir"):
                try:
                    self.add_account_context(acc)
                except Exception:
                    logger.exception("While loading %s", acc.email)
        for ctx in list(self.accounts.values()):
            if ctx.is_paused:
                continue
            self.start_account(ctx)

    async def attach_account(self, account: Account) -> AccountSyncContext:
        """Start a newly added account, or resume one that logged in again."""
        ctx = self.accounts.get(account.id)
        if ctx is None:
            ctx = self.add_account_context(account)
            self.start_account(ctx)
            return ctx
        ctx.account = account
        if ctx.suspended or ctx.client.auth_failed or not ctx.started:
            task = asyncio.create_task(self._start_account(ctx, reauth=True))
            self._start_tasks[account.id] = task
        return ctx

    async def stop(self) -> None:
        self._running = False
        for t in self._start_tasks.values():
            t.cancel()
        for ctx in self.accounts.values():
            try:
                await ctx.stop()
            except Exception:
                logger.exception("While stopping %s", ctx.account.email)
            ctx.db.close()
        self.accounts.clear()
        self.settings_db.close()

    def _targets(self, account_id: Optional[str]) -> List[AccountSyncContext]:
        """The running contexts a command addresses: every one when no
        account is named, else the one with that id or e-mail (the e-mail
        compared without regard to case, as the account lookup does). An
        account with no running context gives an empty list, never another
        account's."""
        if not account_id:
            return list(self.accounts.values())
        if account_id in self.accounts:
            return [self.accounts[account_id]]
        wanted = account_id.lower()
        return [ctx for ctx in self.accounts.values() if ctx.account.email.lower() == wanted]

    def pause(self, account_id: Optional[str] = None) -> None:
        for ctx in self._targets(account_id):
            ctx.is_paused = True
            ctx.poller.pause_polling()

    def resume(self, account_id: Optional[str] = None) -> None:
        for ctx in self._targets(account_id):
            ctx.is_paused = False
            if not ctx.suspended:
                ctx.poller.resume_polling()
                asyncio.ensure_future(ctx.handle_cloud_updates.replay_deferred())
                if ctx.started:
                    ctx.check_base_paths()  # base_watch.py: a base folder gone or replaced during the pause
                    ctx.refresh_tops()  # a root scan of every mounted base folder
                    asyncio.ensure_future(ctx.reapply_pending())

    def sync_now(self, account_id: Optional[str] = None) -> None:
        for ctx in self._targets(account_id):
            if ctx.suspended or not ctx.started:
                continue
            ctx.poller.trigger_poll_changes()
            ctx.refresh_tops()  # a root scan of every mounted base folder
            asyncio.ensure_future(ctx.reapply_pending())

    def get_status(self, account_id: Optional[str] = None) -> Dict[str, Any]:
        acc_list: List[Dict[str, Any]] = []
        transfers: List[Dict[str, Any]] = []
        for ctx in self._targets(account_id):
            conflicts = ctx.db.list_conflicts()
            errors = ctx.db.list_notices()
            active = [
                {"name": p.name, "direction": p.direction, "transferred_bytes": p.transferred_bytes,
                 "total_bytes": p.total_bytes, "status": p.status}
                for p in ctx.active_transfers.values()
            ]
            transfers.extend(active)
            entry = {
                "account_id": ctx.account.id,
                "email": ctx.account.email,
                "is_paused": ctx.is_paused,
                "suspended": ctx.suspended,
                "state": ctx.state,
                "pending_works": ctx.pending_works(),
                "changer_works": len(ctx.changer_works),
                "poll_cycles": ctx.poller.poll_cycles,
                "base_checks": ctx.base_checks,
                "active_transfers": active,
                "conflicts_count": len(conflicts),
                "errors_count": len(errors),
                "notice_severities": severity_counts(errors, len(conflicts)),
                "sync_dir": str(ctx.root_path),
            }
            failure = self._startup_failure(errors)
            if failure is not None:
                entry["startup_error"] = failure.message
            acc_list.append(entry)

        # Context construction can fail before the account enters `accounts`
        # (inotify_init1 is one example). Keep that configured account visible
        # while its startup-failure notice remains in its sync database.
        represented = {entry["account_id"] for entry in acc_list}
        for account in self.settings_db.list_accounts():
            if account.id in represented:
                continue
            if account_id and account.id != account_id and account.email.lower() != account_id.lower():
                continue
            db = AccountSyncDB(account.id, get_account_db_path(account.id, self.config_dir))
            try:
                errors = db.list_notices()
                failure = self._startup_failure(errors)
                if failure is None:
                    continue
                conflicts = db.list_conflicts()
                acc_list.append({
                    "account_id": account.id,
                    "email": account.email,
                    "is_paused": bool(self.settings_db.get_setting("paused", False)),
                    "suspended": False,
                    "state": "failed",
                    "startup_error": failure.message,
                    "pending_works": 0,
                    "changer_works": 0,
                    "poll_cycles": 0,
                    "base_checks": 0,
                    "active_transfers": [],
                    "conflicts_count": len(conflicts),
                    "errors_count": len(errors),
                    "notice_severities": severity_counts(errors, len(conflicts)),
                    "sync_dir": account.extras.get("sync_dir"),
                })
            finally:
                db.close()
        return {"is_running": self._running, "accounts": acc_list, "active_transfers": transfers}

    async def resolve_conflict(self, node_id: int, resolution: Union[ConflictResolution, str],
                               account_id: Optional[str] = None) -> bool:
        res_enum = ConflictResolution(resolution) if isinstance(resolution, str) else resolution
        if not account_id and sum(1 for ctx in self.accounts.values() if ctx.db.get_conflict(node_id)) > 1:
            # Node ids are per account: with none named, the answer would go to whichever came first.
            raise ValueError(f"Conflict {node_id} exists in more than one account: give account_id")
        for ctx in self._targets(account_id):
            conflict = ctx.db.get_conflict(node_id)
            if not conflict:
                continue
            if (ctx.state == "failed" or (ctx.yaml_config and not ctx.started)
                    or ctx.top_of(node_id) in ctx.ext_halted):
                raise ValueError("Sync is blocked for this folder. Check yagds error list before resolving conflicts.")
            if res_enum not in ANSWERS_BY_CASE.get(conflict.case, ()):
                # Not an answer to this case (KEEP_UNSYNC to an edit/edit
                # conflict, say): refused, the conflict waits as it was.
                offered = ", ".join(r.value for r in ANSWERS_BY_CASE.get(conflict.case, ()))
                raise ValueError(f"{res_enum.value} is not an answer to the {conflict.case.value} conflict "
                                 f"{node_id}: choose one of {offered}")
            if conflict.case == ConflictCase.LOCAL_EDIT_CLOUD_DELETE:
                # (yagds/sync/kept.py): KEEP_CLOUD asks Drive again
                # first; the record goes there, once.
                return await ctx.answer_cloud_delete_conflict(node_id, res_enum)
            ctx.db.delete_conflict(node_id)
            worker = ctx.get_changer_work(node_id, force=True)
            local_p = ctx.get_fs_path(node_id)
            if conflict.case == ConflictCase.LOCAL_EDIT_CLOUD_EDIT and ctx.db.get_fs_item(node_id) is None:
                # Adoption conflict: the untracked local file exists only at
                # conflict.path and has no fs_items row yet.
                adoption_p = Path(conflict.path) if conflict.path else None
                if adoption_p is None or not os.path.lexists(adoption_p):
                    if res_enum == ConflictResolution.KEEP_LOCAL:
                        logger.warning("Local file for adoption conflict %s disappeared before KEEP_LOCAL; "
                                       "leaving cloud copy unchanged", node_id)
                    else:
                        ctx.restore_cloud_version(node_id, allow_l2c=True)
                    return True
                if res_enum == ConflictResolution.RENAME_LOCAL:
                    await ctx.rename_local_conflict(node_id, adoption_p)
                    return True
                node = ctx.db.get_node(node_id)
                if (node is None or node.parent_id is None or not adoption_p.is_file()
                        or adoption_p.is_symlink()):
                    logger.warning("Cannot apply %s to adoption conflict %s at %s",
                                   res_enum.value, node_id, adoption_p)
                    return True
                parent_p = ctx.get_fs_path(node.parent_id)
                holder = ctx.db.find_node_by_fs_name(node.parent_id, adoption_p.name)
                if parent_p != str(adoption_p.parent) or (holder is not None and holder.node_id != node_id):
                    logger.warning("Cannot link %s for adoption conflict %s: parent or name mismatch",
                                   adoption_p, node_id)
                    return True
                st = os.lstat(adoption_p)
                # Sentinel stat (size -1, mtime 0) forces ModifyCloudReg and
                # ModifyLocalReg to treat the file as modified until the
                # upload or download completes and records the real stat.
                ctx.db.add_synced_item(node_id=node_id, fs_item=FSItem(
                    node_id=node_id, fs_name=adoption_p.name, fs_type=FSItemType.REG.value,
                    fs_mtime=0.0, fs_size=PENDING_ADOPTION_SIZE, fs_ino=fs_ino(st),
                ))
                ctx.relink_unsynced(node_id, FSItemType.REG)
                local_p = str(adoption_p)
                worker = ctx.get_changer_work(node_id, force=True)
            elif (conflict.case == ConflictCase.LOCAL_EDIT_CLOUD_EDIT and ctx.db.get_fs_item(node_id) is not None
                    and local_p and not os.path.lexists(local_p)):
                # The local file was deleted while the edit/edit conflict
                # waited: the cloud side is all there is. KEEP_CLOUD (or
                # RENAME_LOCAL) downloads it again; KEEP_LOCAL is the local
                # delete, decided as one (LOCAL_DELETE_CLOUD_EDIT policy).
                if res_enum == ConflictResolution.KEEP_LOCAL:
                    worker.new_op(LocalDelete())
                else:
                    ctx.restore_cloud_version(node_id, allow_l2c=True)
                return True
            if res_enum == ConflictResolution.KEEP_LOCAL:
                if conflict.case == ConflictCase.LOCAL_EDIT_CLOUD_EDIT:
                    ctx.choose_keep_local(node_id)  # this upload must not ask again
                    worker.new_op(LocalModify())
                elif conflict.case == ConflictCase.LOCAL_DELETE_CLOUD_EDIT:
                    ctx.answer_delete_conflict(node_id, res_enum)  # trash the cloud copy, once
            elif res_enum == ConflictResolution.KEEP_CLOUD:
                if conflict.case == ConflictCase.LOCAL_EDIT_CLOUD_EDIT:
                    worker.new_op(CloudModify(overwrite_local_changes=True))
                elif conflict.case == ConflictCase.LOCAL_DELETE_CLOUD_EDIT:
                    ctx.answer_delete_conflict(node_id, res_enum)  # download the cloud version again
            elif res_enum == ConflictResolution.RENAME_LOCAL and local_p and Path(local_p).exists():
                await ctx.rename_local_conflict(node_id, Path(local_p))
            return True
        return False

    def retry_errors(self, account_id: Optional[str] = None) -> None:
        self.sync_now(account_id)

    def retry_notice(self, notice_id: str, account_id: Optional[str] = None) -> bool:
        """RETRY on a notice. The root guards re-run their check: a missing
        base folder re-runs the account start (never creating the folder), an
        empty base folder re-runs the guarded root scan. With `account_id`,
        only that account's notice is answered (notice ids can repeat across
        accounts)."""
        for ctx in self._targets(account_id):
            notice = ctx.db.get_notice(notice_id)
            if notice is None:
                continue
            if notice.error_type == "REAUTHENTICATE":
                return False  # only a new login helps
            ctx.db.dismiss_notice(notice_id)
            if notice.error_type == "MISSING_ORIGIN" and ctx.started and notice.node_id == SpecialRootID.MAIN.value:
                ctx.retry_missing_base()  # gone while running (base_watch.py)
            elif (notice.error_type == "TOP_FOLDER_CONTENT_DELETION" and not ctx.started
                  and notice.node_id == SpecialRootID.MAIN.value):
                asyncio.ensure_future(ctx._reconnect_main())
            elif (ctx.started and notice.error_type in ("MISSING_ORIGIN", "TOP_FOLDER_CONTENT_DELETION",
                                                       "TRASH_UNAVAILABLE")
                  and ctx.is_ext_top(notice.node_id)):
                # A custom location (sync/ext_tops.py): its own mount, guard first.
                asyncio.ensure_future(ctx.retry_top(notice.node_id))
            elif (notice.error_type == "TOP_FOLDER_CONTENT_DELETION" and not ctx.started
                  and ctx.is_ext_top(notice.node_id)):
                self.start_account(ctx)
            elif notice.error_type == "MISSING_ORIGIN" or not ctx.started:
                self.start_account(ctx)
            elif notice.error_type == "TOP_FOLDER_CONTENT_DELETION":
                asyncio.ensure_future(ctx.retry_guard())
            else:
                # The stopped work runs again (sync/error_notices.py); with
                # nothing remembered (after a restart), a rescan re-derives it.
                if not (hasattr(ctx, "retry_work_notice") and ctx.retry_work_notice(notice)):
                    self.sync_now(ctx.account.id)
            return True
        return False

    def set_ignore_rules(self, rules_text: str, account_id: Optional[str] = None) -> None:
        for ctx in self._targets(account_id):
            ctx.db.set_ignore_rules(rules_text)
            ctx.ignore_matcher.update_rules(rules_text)
