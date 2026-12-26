"""Account management, status and notice handling shared by online and offline commands."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional, Set, Tuple

from ..drive import transfers
from ..core.config import get_account_db_path
from ..core.db import AccountSyncDB, SettingsDB
from ..core.models import (
    SEVERITY_ACTION,
    SEVERITY_INFO,
    Account,
    CloudDelete,
    ConflictCase,
    ConflictRecord,
    ConflictResolution,
    ErrorNotice,
    LocalDelete,
    LocalRefresh,
    SpecialRootID,
    severity_counts,
    status_needs_attention,
)
from ..sync.selsync import escape_name

if TYPE_CHECKING:
    from ..drive.auth import AuthManager
    from ..sync.engine import SyncEngine
    from ..sync.context import AccountSyncContext

logger = logging.getLogger("yagds.app.headless")

HALT_TIMEOUT = 4.0  # seconds to wait for cancelled works (pause, remove, quit)
SUPPORTED_CLOUDS = ("gd",)


class CommandError(ValueError):
    """A command was called with arguments it cannot accept."""


# -- arguments ------------------------------------------------------------------------


def resolve_account(settings_db: SettingsDB, identifier: Optional[str]) -> Account:
    """The account with this id (or e-mail); with no identifier, the only
    account. Raises CommandError otherwise."""
    accounts = settings_db.list_accounts()
    if identifier:
        for acc in accounts:
            if acc.id == identifier or acc.email.lower() == str(identifier).lower():
                return acc
        raise CommandError(f"Account '{identifier}' not found")
    if len(accounts) == 1:
        return accounts[0]
    if not accounts:
        raise CommandError("No account has been added")
    raise CommandError("More than one account: give account_id")


def account_dict(acc: Account, initialized: bool = True) -> Dict[str, Any]:
    """An account as get_accounts lists it: id, cloud,
    email, name, photo_url, added_at, quota_info, initialized, plus yagds's
    sync_dir and read_only."""
    quota = acc.extras.get("quota_info") or None
    if isinstance(quota, dict):
        used = quota.get("used_bytes", quota.get("usage_bytes"))
        quota = {"used_bytes": used, "limit_bytes": quota.get("limit_bytes")}
    return {
        "id": acc.id,
        "cloud": acc.cloud,
        "email": acc.email,
        "name": acc.name,
        "photo_url": acc.photo_url,
        "added_at": acc.added_at,
        "quota_info": quota,
        "initialized": initialized,
        "read_only": acc.read_only,
        "sync_dir": acc.extras.get("sync_dir"),
    }


def list_accounts(settings_db: SettingsDB, engine: Optional["SyncEngine"] = None) -> List[Dict[str, Any]]:
    out = []
    for acc in settings_db.list_accounts():
        initialized = True
        if engine is not None:
            ctx = engine.accounts.get(acc.id)
            initialized = ctx is not None and ctx.state != "failed"
        out.append(account_dict(acc, initialized))
    return out


# -- stopping works ---------------------------------------------------------------------


def _cancel_works(ctx: "AccountSyncContext") -> List[asyncio.Task]:
    tasks: List[asyncio.Task] = []
    for w in list(ctx.changer_works.values()):
        for sub in w._subs.get_all():
            sub.cancel()
            task = getattr(sub, "_task", None)
            if task is not None and not task.done():
                tasks.append(task)
    return tasks


async def _wait(tasks: List[asyncio.Task], timeout: float = HALT_TIMEOUT) -> None:
    tasks = [t for t in tasks if not t.done()]
    if tasks:
        _done, pending = await asyncio.wait(tasks, timeout=timeout)
        if pending:
            logger.warning("%d work(s) still running %.0f s after they were cancelled", len(pending), timeout)


async def halt_context(ctx: "AccountSyncContext", timeout: float = HALT_TIMEOUT) -> None:
    """Gate the account (no new work starts), cancel its works and wait for
    them, then stop its watcher, poller and loops."""
    ctx.is_paused = True
    ctx.poller.pause_polling()
    await _wait(_cancel_works(ctx), timeout)
    try:
        await ctx.stop()
    except Exception:
        logger.exception("While stopping %s", ctx.account.email)


async def _cancel_start(engine: "SyncEngine", account_id: str) -> None:
    task = engine._start_tasks.pop(account_id, None)
    if task is not None and not task.done():
        task.cancel()
        await _wait([task])


async def halt_engine(engine: "SyncEngine", timeout: float = HALT_TIMEOUT) -> None:
    """quit / SIGTERM / SIGINT: cancel boots and works and wait for them
    (bounded) before the engine closes the DBs. Transfers are cancelled, not
    drained: an upload keeps its stored session and a download its partial
    temp file, so both resume after the next start."""
    for acc_id in list(engine._start_tasks):
        await _cancel_start(engine, acc_id)
    tasks: List[asyncio.Task] = []
    for ctx in engine.accounts.values():
        ctx.is_paused = True
        ctx.poller.pause_polling()
        tasks.extend(_cancel_works(ctx))
    # The works are cancelled: a checksum they left running in the thread
    # pool gives up now, or the process would wait for it at exit.
    transfers.stopping.set()
    await _wait(tasks, timeout)


# -- pause and resume ----------------------------------------------------------------------


def is_paused(settings_db: SettingsDB) -> bool:
    return bool(settings_db.get_setting("paused", False))


# -- accounts ---------------------------------------------------------------------------------


def purge_account_db(config_dir: Path, account_id: str) -> None:
    """A newly added account starts from an empty sync DB (a purge at setup). A DB left by an earlier removal is deleted, so its rows can
    never be taken for items deleted from the (maybe different) folder."""
    base = get_account_db_path(account_id, config_dir)
    for p in (base, base.with_name(base.name + "-wal"), base.with_name(base.name + "-shm"),
              base.with_name(base.name + "-journal")):
        try:
            p.unlink()
            logger.info("Removed the old sync DB %s", p)
        except FileNotFoundError:
            pass


async def remove_account(engine: Optional["SyncEngine"], settings_db: SettingsDB, identifier: Optional[str]) -> bool:
    """Stop the account's syncing (boot, works, watcher, poller; waits for
    cancelled works), close its DB, then delete its row and tokens. Local
    and cloud files are never touched; the sync DB file stays on disk."""
    if not identifier:
        raise CommandError("Missing 'account_id'")
    acc = resolve_account(settings_db, identifier)
    if engine is not None:
        await _cancel_start(engine, acc.id)
        ctx = engine.accounts.pop(acc.id, None)
        if ctx is not None:
            await halt_context(ctx)
            try:
                ctx.db.close()
            except Exception:
                logger.debug("Closing the DB of %s failed", acc.email, exc_info=True)
    settings_db.remove_account(acc.id)
    logger.info("Account %s removed. No files have been removed.", acc.email)
    return True


def _base_path_error(sync_dir: Path) -> Optional[str]:
    """Why `sync_dir` cannot be a new base folder, or None. Checked before
    anything is written: it must be a folder (or not exist yet, under a
    parent chain of folders), and not the filesystem root."""
    if sync_dir == Path(sync_dir.anchor):
        return f"{sync_dir} cannot be a base folder"
    p = sync_dir
    while True:
        if p.exists() or p.is_symlink():
            if not p.is_dir():
                what = "is not a folder" if p == sync_dir else f"is under {p}, which is not a folder"
                return f"Provided path {sync_dir} {what}"
            if not os.access(p, os.W_OK | os.X_OK):
                return f"Provided path {sync_dir} cannot be written to"
            return None
        if p.parent == p:
            return None
        p = p.parent


async def add_account(
    engine: Optional["SyncEngine"],
    settings_db: SettingsDB,
    auth_mgr: "AuthManager",
    config_dir: Path,
    args: Dict[str, Any],
) -> str:
    """Exchange a code or attach a login completed by the CLI."""
    def refuse(reason: Any) -> str:
        return f"Sorry, an error occurred: {reason}"

    cloud = str(args.get("cloud") or "gd").lower()
    if cloud not in SUPPORTED_CLOUDS:
        return refuse(f"cloud {cloud!r} is not supported")
    path_arg = args.get("path") or args.get("sync_dir")
    chosen: Optional[Path] = None
    if path_arg:
        try:
            chosen = Path(str(path_arg)).expanduser().resolve()
        except (OSError, RuntimeError, ValueError) as exc:
            return refuse(exc)
        problem = _base_path_error(chosen)
        if problem:
            return refuse(problem)

    try:
        if args.get("service_account"):
            account = await asyncio.to_thread(auth_mgr.login_with_service_account, args["service_account"],
                                              store_new=False)
        elif args.get("auth_code"):
            account = await asyncio.to_thread(auth_mgr.login_with_manual_code, str(args["auth_code"]),
                                              None, False)
        elif args.get("account_id"):
            found = settings_db.get_account(str(args["account_id"]))
            if found is None:
                return f"Sorry, an error occurred: account {args['account_id']!r} not found"
            account = found
        else:
            return "Sorry, an error occurred: no auth_code given"
    except Exception as exc:
        logger.warning("Login failed: %s", exc)
        return f"Sorry, an error occurred: {exc}"

    return await finish_login(engine, settings_db, config_dir, account)


async def finish_login(engine: Optional["SyncEngine"], settings_db: SettingsDB,
                       config_dir: Path, account: Account) -> str:
    """Register a new login only after checking the account limit and clearing stale sync state."""
    accounts = settings_db.list_accounts()
    existing = [a for a in accounts if a.id != account.id]
    if existing:
        return (f"Sorry, an error occurred: yagds supports one account at a time "
                f"(already configured: {existing[0].email}). Remove it first with 'yagds account remove'.")

    if accounts:
        if engine is not None:
            await reattach(engine, settings_db, account)
        return f"Account {account.email} is already being synced."

    try:
        if engine is None or account.id not in engine.accounts:
            purge_account_db(config_dir, account.id)
        account.extras["sync_dir"] = ""
        settings_db.add_account(account)  # the commit point
        if engine is not None:
            await engine.attach_account(account)
    except Exception as exc:
        logger.error("Setting up %s failed: %s", account.email, exc)
        await _rollback(engine, settings_db, config_dir, account.id)
        return f"Sorry, an error occurred: {exc}"
    return f"Account {account.email} successfully added!"


async def _rollback(engine: Optional["SyncEngine"], settings_db: SettingsDB, config_dir: Path,
                    account_id: str) -> None:
    """Stop the failed account and remove its credentials and sync database."""
    if engine is not None:
        await _cancel_start(engine, account_id)
        ctx = engine.accounts.pop(account_id, None)
        if ctx is not None:
            await halt_context(ctx)
            try:
                ctx.db.close()
            except Exception:
                logger.debug("Closing the DB of %s failed", account_id, exc_info=True)
    settings_db.remove_account(account_id)
    purge_account_db(config_dir, account_id)
    logger.info("Setup of account %s rolled back", account_id)


async def reattach(engine: "SyncEngine", settings_db: SettingsDB, account: Account) -> None:
    """New tokens for an account the daemon has: unblock it (re-auth). While
    paused, it is marked to boot again on resume."""
    if not is_paused(settings_db):
        await engine.attach_account(account)
        return
    ctx = engine.accounts.get(account.id)
    if ctx is None:
        ctx = engine.add_account_context(account)
        ctx.is_paused = True
        return
    ctx.account = account
    ctx.client.reset_auth()
    for n in ctx.db.list_notices():
        if n.error_type == "REAUTHENTICATE":
            ctx.db.dismiss_notice(n.notice_id)
    if ctx.suspended:
        ctx.suspended = False
        ctx.boot_on_resume = True
    ctx.is_paused = True


def _context(engine: Optional["SyncEngine"], account_id: str) -> Optional["AccountSyncContext"]:
    return engine.accounts.get(account_id) if engine is not None else None


# -- account DBs ---------------------------------------------------------------------------------


@contextlib.contextmanager
def _account_db(engine: Optional["SyncEngine"], config_dir: Path, acc: Account) -> Iterator[AccountSyncDB]:
    """The running account's DB, or the stored one when no daemon runs it."""
    ctx = _context(engine, acc.id)
    if ctx is not None:
        yield ctx.db
        return
    with AccountSyncDB(acc.id, get_account_db_path(acc.id, config_dir)) as acc_db:
        yield acc_db


def _accounts(settings_db: SettingsDB, identifier: Optional[str]) -> List[Account]:
    """The named account, or every account when none is named (notices and
    conflicts are listed across accounts)."""
    if identifier:
        return [resolve_account(settings_db, identifier)]
    return settings_db.list_accounts()


# -- notices and conflicts ----------------------------------------------------------------------

OPTION_TEXTS = {
    "RETRY": "Retry",
    "DISMISS": "Dismiss",
    "UNSYNC": "Unsync",
    "LOGIN": "Login",
    "REPORT": "Report",
    "LOCATE": "Locate",
    "DISMISS_AND_DONT_SHOW_AGAIN": "Dismiss and don't show these prompts in the future",
}
# Option texts that differ by notice.
NOTICE_OPTION_TEXTS = {
    ("TOP_FOLDER_CONTENT_DELETION", "UNSYNC"): "Unsync folder",
    ("MISSING_ORIGIN", "UNSYNC"): "Unsync files",
}
# Account-level prompts are ACTION notices; every other notice is an ERROR.
ACTION_NOTICES = ("REAUTHENTICATE", "INSUFFICIENT_SPACE", "INSUFFICIENT_LOCAL_SPACE")
# Bulk dismiss never answers the base-folder guards.
GUARD_NOTICES = ("TOP_FOLDER_CONTENT_DELETION", "MISSING_ORIGIN")
# Nor the notices of work that failed and is retried: clearing one is a
# deliberate `error choose ID DISMISS`.
RETRIED_WORK_NOTICES = ("CLOUD_PERMISSION", "LOCAL_PERMISSION", "INSUFFICIENT_SPACE", "INSUFFICIENT_LOCAL_SPACE",
                        "DOWNLOAD_INVALID_FILENAME")

# Conflict notices: the options per case and their texts.
CONFLICT_OPTIONS: Dict[str, Tuple[Tuple[str, str], ...]] = {
    ConflictCase.LOCAL_EDIT_CLOUD_EDIT.value: (
        ("KEEP_LOCAL", "Keep local changes and upload"),
        ("KEEP_CLOUD", "Keep cloud changes and download (the local file is kept under a conflict name)"),
        ("RENAME_LOCAL", "Keep both: rename the local file and download the cloud one"),
    ),
    ConflictCase.LOCAL_DELETE_CLOUD_EDIT.value: (
        ("KEEP_LOCAL", "Remove both local and cloud copy of the file"),
        ("KEEP_CLOUD", "Keep cloud changes and download the file locally"),
    ),
    ConflictCase.LOCAL_EDIT_CLOUD_DELETE.value: (
        ("KEEP_LOCAL", "Keep local changes and upload the file to the cloud"),
        ("KEEP_CLOUD", "Remove both local and cloud copy of the file"),
    ),
}
CONFLICT_ID_PREFIX = "conflict:"
TOP_TITLES = {SpecialRootID.MAIN.value: "My Drive"}


def cloud_path_of(acc_db: AccountSyncDB, node_id: Optional[int]) -> Optional[str]:
    """`My Drive/A/b.txt`: the cloud names from the top down, or None. Each
    name is escaped as in a Drive path (a "/" in a name is "\\/";
    selsync.escape_name), so the path names one item and can be pasted."""
    if node_id is None:
        return None
    names: List[str] = []
    nid: Optional[int] = node_id
    for _ in range(4096):
        if nid is None:
            return None
        if nid < 0:
            if nid in TOP_TITLES:
                names.append(TOP_TITLES[nid])
            return "/".join(reversed(names)) if names else None
        cl = acc_db.get_cl_item(nid)
        node = acc_db.get_node(nid)
        if cl is None or node is None:
            return None
        names.append(escape_name(cl.cl_name))
        nid = node.parent_id
    return None


def _option_list(error_type: str, options: List[str]) -> List[Dict[str, str]]:
    return [{"id": o, "text": NOTICE_OPTION_TEXTS.get((error_type, o),
                                                     OPTION_TEXTS.get(o, o.replace("_", " ").title()))}
            for o in options]


def _options_of(n: ErrorNotice) -> List[str]:
    return [str(o).upper() for o in (n.options or [])]


ADD_WORKS = ("AddCloudItem", "AddLocalItem")  # works that run on the parent folder, named after the item


def _work_class_names() -> Set[str]:
    from ..sync.base import Work
    names: Set[str] = set()
    stack = list(Work.__subclasses__())
    while stack:
        c = stack.pop()
        if c.__name__ not in names:
            names.add(c.__name__)
            stack.extend(c.__subclasses__())
    return names


def _notice_path(n: ErrorNotice) -> Optional[str]:
    """The local path a notice is about, as the user sees it. A failed
    work's notice is stored as `<item path>#<work class>` (one notice per
    item and work: sync/error_notices.py); the suffix is not shown. The
    older SYNC_ERROR form `<work's node path>#<work name>` (an add runs on
    the parent folder and is named after the new item) is joined. Any
    other notice's path is the plain path (a '#' in a name stays)."""
    if not n.path:
        return None
    base, sep, frag = n.path.rpartition("#")
    if not sep or not frag or "/" in frag:
        return n.path
    if frag in _work_class_names():
        return base or None
    if n.error_type == "SYNC_ERROR":
        if n.message.split(" ", 1)[0] in ADD_WORKS:
            return str(Path(base) / frag) if base else frag
        return base or None
    return n.path


def notice_dict(acc: Account, n: ErrorNotice, acc_db: AccountSyncDB) -> Dict[str, Any]:
    """A notice: id, type, account_id,
    message, options [{id, text}], is_retriable, is_dismissable, cloud_path,
    path, help_article_url, conflict_case, message_parts, plus yagds's
    notice_id, error_type, node_id, email and created_at."""
    options = _options_of(n)
    return {
        "id": n.notice_id,
        "type": "ACTION" if n.error_type in ACTION_NOTICES else "ERROR",
        "severity": n.severity,
        "account_id": acc.id,
        "message": n.message,
        "options": _option_list(n.error_type, options),
        "is_retriable": "RETRY" in options,
        "is_dismissable": "DISMISS" in options,
        "cloud_path": cloud_path_of(acc_db, n.node_id) if n.node_id is not None and n.node_id >= 0 else None,
        "path": _notice_path(n),
        "help_article_url": None,
        "conflict_case": None,
        "message_parts": None,
        "notice_id": n.notice_id,
        "error_type": n.error_type,
        "node_id": n.node_id,
        "email": acc.email,
        "created_at": n.created_at,
    }


def conflict_dict(acc: Account, c: ConflictRecord, acc_db: AccountSyncDB) -> Dict[str, Any]:
    """A conflict as a CONFLICT notice (shape) plus yagds's
    node_id, case, resolution, cl_id, email and created_at."""
    opts = CONFLICT_OPTIONS.get(c.case.value, ())
    return {
        "id": f"{CONFLICT_ID_PREFIX}{c.node_id}",
        "type": "CONFLICT",
        "severity": SEVERITY_ACTION,
        "account_id": acc.id,
        "message": c.message or f"{c.case.value} conflict",
        "options": [{"id": i, "text": t} for i, t in opts],
        "is_retriable": False,
        "is_dismissable": False,
        "cloud_path": cloud_path_of(acc_db, c.node_id),
        "path": c.path,
        "help_article_url": None,
        "conflict_case": c.case.value,
        "message_parts": None,
        "node_id": c.node_id,
        "case": c.case.value,
        "resolution": c.resolution.value,
        "cl_id": c.cl_id,
        "email": acc.email,
        "created_at": c.created_at,
    }


def get_notices(engine: Optional["SyncEngine"], settings_db: SettingsDB, config_dir: Path,
                identifier: Optional[str] = None) -> Dict[str, List[Dict[str, Any]]]:
    """{"ERROR": [...], "ACTION": [...]}, oldest first.
    Notices are kept in the account DB, so they
    survive a restart (a guard notice is raised again by its next check
    anyway)."""
    out: Dict[str, List[Dict[str, Any]]] = {"ERROR": [], "ACTION": []}
    for acc in _accounts(settings_db, identifier):
        with _account_db(engine, config_dir, acc) as acc_db:
            for n in acc_db.list_notices():
                d = notice_dict(acc, n, acc_db)
                out[d["type"]].append(d)
    return out


def list_errors(engine: Optional["SyncEngine"], settings_db: SettingsDB, config_dir: Path,
                identifier: Optional[str] = None) -> List[Dict[str, Any]]:
    """get_errors (yagds extra): every notice in one flat list, options as
    bare ids."""
    out: List[Dict[str, Any]] = []
    for acc in _accounts(settings_db, identifier):
        with _account_db(engine, config_dir, acc) as acc_db:
            for n in acc_db.list_notices():
                out.append({"account_id": acc.id, "email": acc.email, "notice_id": n.notice_id,
                            "node_id": n.node_id, "error_type": n.error_type, "severity": n.severity,
                            "message": n.message, "path": _notice_path(n), "options": n.options,
                            "created_at": n.created_at})
    return out


def get_conflicts(engine: Optional["SyncEngine"], settings_db: SettingsDB, config_dir: Path,
                  identifier: Optional[str] = None) -> List[Dict[str, Any]]:
    """The conflicts waiting for an answer, as CONFLICT
    notices with their options (answered with choose_notice_option)."""
    out: List[Dict[str, Any]] = []
    for acc in _accounts(settings_db, identifier):
        with _account_db(engine, config_dir, acc) as acc_db:
            for c in acc_db.list_conflicts():
                out.append(conflict_dict(acc, c, acc_db))
    return out


Found = Tuple[Optional[Account], Optional[ErrorNotice], Optional[ConflictRecord]]


def _find_notice(engine: Optional["SyncEngine"], settings_db: SettingsDB, config_dir: Path, notice_id: str,
                 identifier: Optional[str]) -> Found:
    conflict_node: Optional[int] = None
    if notice_id.startswith(CONFLICT_ID_PREFIX):
        try:
            conflict_node = int(notice_id[len(CONFLICT_ID_PREFIX):])
        except ValueError:
            return None, None, None
    found: List[Found] = []
    for acc in _accounts(settings_db, identifier):
        with _account_db(engine, config_dir, acc) as acc_db:
            if conflict_node is not None:
                c = acc_db.get_conflict(conflict_node)
                if c is not None:
                    found.append((acc, None, c))
            else:
                n = acc_db.get_notice(notice_id)
                if n is not None:
                    found.append((acc, n, None))
    if len(found) > 1:
        raise CommandError(f"Notice {notice_id} exists in more than one account: give account_id")
    return found[0] if found else (None, None, None)


def require_context(engine: Optional["SyncEngine"], acc: Account) -> "AccountSyncContext":
    """The account's running sync, or a clear refusal: a command that changes
    something never falls back to another account's."""
    ctx = _context(engine, acc.id)
    if ctx is None:
        if engine is None:
            raise CommandError(f"Account {acc.email} is not running: start the daemon first")
        raise CommandError(f"Account {acc.email} is not running: the daemon runs no sync for it "
                           "(it has no base folder, or the daemon was started without it)")
    return ctx


# RETRY on these notices starts, reconnects or mounts syncing (engine.retry_notice).
BASE_FOLDER_NOTICES = ("MISSING_ORIGIN", "TOP_FOLDER_CONTENT_DELETION", "BASE_FOLDER_REFUSED")


def paused_answer_refusal(ctx: "AccountSyncContext", notice: ErrorNotice, opt: str) -> Optional[str]:
    """Why answering `notice` with `opt` is refused now, or None. While
    syncing is paused, an answer whose handler would start syncing again is
    refused and the notice is kept: RETRY on a base-folder notice (it
    starts, reconnects or mounts), RETRY on any notice of an account that
    has not started (it starts it), and UNSYNC on an emptied base folder's
    notice (it scans and syncs the rest again). UNSYNC on a custom
    location's notice (DB only) and DISMISS stay allowed. Asked by
    choose_notice_option and retry_all."""
    if not ctx.is_paused:
        return None
    if opt == "RETRY" and (notice.error_type in BASE_FOLDER_NOTICES or not ctx.started):
        return ("Syncing is paused, and RETRY on this notice starts syncing again: run yagds resume first. "
                "The notice is kept.")
    if (opt == "UNSYNC" and notice.error_type == "TOP_FOLDER_CONTENT_DELETION"
            and not ctx.is_ext_top(notice.node_id)):
        return ("Syncing is paused, and UNSYNC on this notice starts syncing the rest again: run yagds resume "
                "first. The notice is kept.")
    return None


async def choose_notice_option(engine: Optional["SyncEngine"], settings_db: SettingsDB, config_dir: Path,
                               notice_id: Any, option_id: Any, identifier: Optional[str] = None) -> bool:
    """choose_notice_option(notice_id, option_id): run the option, which
    must be one the notice offers (an error otherwise; nothing changes). An
    unknown notice id replies `true` (it was answered
    or went away meanwhile), unless another account holds it: naming an
    account that has no such notice is an error that says so. DISMISS works without a daemon; the other
    options need it."""
    if notice_id is None or str(notice_id) == "":
        raise CommandError("Missing 'notice_id'")
    if option_id is None or str(option_id).strip() == "":
        raise CommandError("Missing 'option_id'")
    nid = str(notice_id)
    opt = str(option_id).strip().upper()
    acc, notice, conflict = _find_notice(engine, settings_db, config_dir, nid, identifier)
    if acc is None and identifier and _find_notice(engine, settings_db, config_dir, nid, None)[0] is not None:
        # Another account holds it: said, not a silent `true`.
        raise CommandError(f"Notice {nid} not found for {resolve_account(settings_db, identifier).email}")
    if acc is None:
        logger.info("Notice with ID %r does not exist", nid)
        return True

    if conflict is not None:
        offered = [i for i, _t in CONFLICT_OPTIONS.get(conflict.case.value, ())]
        if opt not in offered:
            raise CommandError(f"Option {opt} is not offered by conflict {nid}: choose one of {', '.join(offered)}")
        require_context(engine, acc)
        assert engine is not None
        await engine.resolve_conflict(conflict.node_id, ConflictResolution(opt), account_id=acc.id)
        return True

    assert notice is not None
    offered = _options_of(notice)
    if opt not in offered:
        raise CommandError(f"Option {opt} is not offered by notice {nid}: choose one of {', '.join(offered)}")
    if opt == "DISMISS":
        with _account_db(engine, config_dir, acc) as acc_db:
            acc_db.dismiss_notice(nid)
        return True
    if opt == "DISMISS_AND_DONT_SHOW_AGAIN" and notice.error_type == "SYMLINK_NOT_SUPPORTED":
        # saved false, so later symlinks are
        # dropped silently (read live by every account); the account's
        # symlink notices go with this one.
        settings_db.set_setting("show_symlink_prompts", False)
        with _account_db(engine, config_dir, acc) as acc_db:
            for n in acc_db.list_notices():
                if n.error_type == notice.error_type:
                    acc_db.dismiss_notice(n.notice_id)
        return True
    ctx = require_context(engine, acc)
    assert engine is not None
    why = paused_answer_refusal(ctx, notice, opt)
    if why is not None:
        raise CommandError(why)
    if opt == "RETRY":
        engine.retry_notice(nid, acc.id)
        return True
    if opt == "UNSYNC" and notice.error_type == "DOWNLOAD_INVALID_FILENAME":
        ctx.unsync_invalid_filename(notice)  # it stays unsynced (sync/error_notices.py)
        return True
    if opt == "LOGIN":
        raise CommandError("Log in again with `yagds account add` (the same account); that clears this notice")
    if (opt == "UNSYNC" and notice.error_type in ("TOP_FOLDER_CONTENT_DELETION", "MISSING_ORIGIN")
            and ctx.is_ext_top(notice.node_id)):
        # A custom location whose folder is missing or emptied: it stops
        # being synced, DB only (sync/ext_tops.py); whatever is in the folder
        # stays, nothing changes in the cloud.
        ctx.unsync_ext_top(notice.node_id, f"{notice.error_type} answered UNSYNC")
        ctx.db.dismiss_notice(nid)
        return True
    raise CommandError(f"Option {opt} of {notice.error_type} is not available in yagds yet; "
                       f"the notice is kept (choose another option)")


def retry_all(engine: Optional["SyncEngine"], settings_db: SettingsDB, config_dir: Path,
              identifier: Optional[str] = None) -> bool:
    """Choose RETRY on every notice that offers it (the same
    handler as one RETRY). Nothing stored is replayed: a retry re-checks the
    current state (a guard re-runs its check, a failed operation is derived
    again by a rescan), so an operation whose reason went away is not run.
    While paused, a notice whose RETRY would start syncing again is left
    as it is (paused_answer_refusal)."""
    for acc in _accounts(settings_db, identifier):
        if not identifier and engine is not None and _context(engine, acc.id) is None:
            continue  # no account named: the accounts that run
        ctx = require_context(engine, acc)
        assert engine is not None
        rescan = False
        for n in ctx.db.list_notices():
            if "RETRY" not in _options_of(n):
                continue
            if paused_answer_refusal(ctx, n, "RETRY") is not None:
                continue  # kept: answered after the resume
            if n.error_type == "SYNC_ERROR":
                # One rescan for all of them (what each RETRY would do).
                ctx.db.dismiss_notice(n.notice_id)
                if hasattr(ctx, "retry_work_notice"):
                    ctx.retry_work_notice(n)
                rescan = True
            else:
                engine.retry_notice(n.notice_id, acc.id)
        if rescan:
            engine.sync_now(acc.id)
    return True


def dismiss_all(engine: Optional["SyncEngine"], settings_db: SettingsDB, config_dir: Path,
                identifier: Optional[str] = None) -> bool:
    """Choose DISMISS on every notice that offers it, except
    the two base-folder guards and the five notices of work that failed and
    is retried (RETRIED_WORK_NOTICES), which need a choice of their own.
    Conflicts offer no DISMISS and are never answered in bulk."""
    skipped = GUARD_NOTICES + RETRIED_WORK_NOTICES
    for acc in _accounts(settings_db, identifier):
        with _account_db(engine, config_dir, acc) as acc_db:
            for n in acc_db.list_notices():
                if n.error_type not in skipped and "DISMISS" in _options_of(n):
                    acc_db.dismiss_notice(n.notice_id)
    return True


# -- file status ---------------------------------------------------------------------------------


def _owning_base(engine: Optional["SyncEngine"], settings_db: SettingsDB, config_dir: Path,
                 p: Path) -> Optional[Tuple[Account, int, Path]]:
    """The account, top and base folder whose base folder holds `p` (the
    deepest one if bases nest), or None."""
    from ..sync.selsync import all_bases
    best: Optional[Tuple[Account, int, Path]] = None
    for acc in settings_db.list_accounts():
        with _account_db(engine, config_dir, acc) as acc_db:
            for _acc_id, top, base in all_bases([(acc, acc_db)]):
                real = Path(os.path.realpath(base))
                if (p == real or p.is_relative_to(real)) and (best is None or len(real.parts) > len(best[2].parts)):
                    best = (acc, top, real)
    return best


def file_status(engine: Optional["SyncEngine"], settings_db: SettingsDB, config_dir: Path, raw_path: Any) -> str:
    """get_file_status(full_path): UNKNOWN, SYNCED, SYNCING or ERROR.
    UNKNOWN: the path is outside every base folder, or some
    component of it is not tracked. ERROR: the item has a conflict or a
    notice waiting. SYNCING: work is queued or running on the item or on a
    folder above it, it is being transferred, or it has no cloud copy yet.
    Never raises for a path; a missing argument is an error."""
    if not raw_path:
        raise CommandError("Missing 'full_path'")
    try:
        p = Path(os.path.realpath(os.path.expanduser(str(raw_path))))
        owner = _owning_base(engine, settings_db, config_dir, p)
    except (OSError, ValueError):
        return "UNKNOWN"
    if owner is None:
        return "UNKNOWN"
    acc, top, base = owner
    ctx = engine.accounts.get(acc.id) if engine is not None else None
    with _account_db(engine, config_dir, acc) as acc_db:
        chain = [top]
        node_id = top
        for part in p.relative_to(base).parts:
            child = acc_db.find_node_by_fs_name(node_id, part)
            if child is None:
                return "UNKNOWN"
            node_id = child.node_id
            chain.append(node_id)
        if node_id != top and acc_db.get_fs_item(node_id) is None:
            return "UNKNOWN"
        if acc_db.get_conflict(node_id) is not None:
            return "ERROR"
        if any(n.node_id == node_id and n.severity != SEVERITY_INFO for n in acc_db.list_notices()):
            return "ERROR"  # an informational notice (a symlink left out) is no error of the item
        if ctx is not None:
            for nid in chain:
                w = ctx.changer_works.get(nid)
                if w is not None and len(w._subs):
                    return "SYNCING"
            if p in ctx.active_transfers or str(p) in ctx.active_transfers:
                return "SYNCING"
            if node_id in getattr(ctx.deletion_tracker, "_by_node_id", {}):
                return "SYNCING"
        if node_id != top and acc_db.get_cl_item(node_id) is None:
            return "SYNCING"
    return "SYNCED"


# -- status and progress ------------------------------------------------------------------------


def app_status(engine: Optional["SyncEngine"], settings_db: SettingsDB) -> str:
    """OFFLINE, PAUSED, ERROR, SYNCING or SYNCED, first
    match wins. OFFLINE: a request waits to retry after a
    network error and none has succeeded since. ERROR: some account has an
    error, a notice that waits for an answer or holds something, or a
    conflict (notice severity, models.py; an informational notice alone,
    such as a symlink left out, does not count). SYNCING: some account has work running or
    is still booting. With no daemon: STOPPED (yagds extra)."""
    if engine is None:
        return "STOPPED"
    ctxs = list(engine.accounts.values())
    if any(getattr(ctx.client, "is_offline", False) for ctx in ctxs):
        return "OFFLINE"
    if is_paused(settings_db):
        return "PAUSED"
    for ctx in ctxs:
        if status_needs_attention(severity_counts(ctx.db.list_notices(), len(ctx.db.list_conflicts()))):
            return "ERROR"
    for ctx in ctxs:
        boot = engine._start_tasks.get(ctx.account.id)
        if ctx.pending_works() or ctx.active_transfers or (boot is not None and not boot.done()):
            return "SYNCING"
    return "SYNCED"


def _item(kind: str, ident: int, ctx: "AccountSyncContext", node_type: str, filename: Optional[str],
          path: Optional[str], size: int = 0, done: int = 0) -> Dict[str, Any]:
    return {"id": ident, "type": kind, "account_id": ctx.account.id, "node_type": node_type,
            "filename": filename, "size": size, "transferred_bytes": done, "icon_url": None, "path": path,
            "percent": round(done / size * 100.0, 1) if size > 0 else 0.0}


def progress_items(engine: Optional["SyncEngine"], settings_db: SettingsDB,
                   identifier: Optional[str] = None) -> List[Dict[str, Any]]:
    """What is in progress now, as
    {id, type, account_id, node_type, filename, size, transferred_bytes,
    icon_url} plus yagds's path and percent. Types: UPLOAD and DOWNLOAD
    (file name and byte counters), SCAN (a scan pass of a folder; filename
    = its path, size 0; one per scan pass, which covers the folder's whole
    subtree), REMOVE (a local delete on its way to the cloud; filename = the
    cloud path) and UNSYNC (an unsync removing an item's local copy;
    filename = the cloud path). An item goes away when its work ends."""
    if engine is None:
        return []
    ctxs = list(engine.accounts.values())
    if identifier:
        acc = resolve_account(settings_db, identifier)
        ctxs = [c for c in ctxs if c.account.id == acc.id]
    items: List[Dict[str, Any]] = []
    for ctx in ctxs:
        for key, p in list(ctx.active_transfers.items()):
            items.append(_item("UPLOAD" if p.direction == "upload" else "DOWNLOAD", id(p), ctx, "REGULAR", p.name,
                               str(key), int(p.total_bytes or 0), int(p.transferred_bytes or 0)))
        removals: Dict[int, int] = {}
        for nid, w in list(ctx.changer_works.items()):
            scan = w._subs.get(LocalRefresh)
            if scan is not None:
                path = ctx.get_fs_path(nid)
                items.append(_item("SCAN", id(scan), ctx, "FOLDER", path, path))
            removal = w._subs.get(LocalDelete)
            if removal is not None:
                removals[nid] = id(removal)
            unsync = w._subs.get(CloudDelete)
            if unsync is not None and type(unsync).__name__ == "UnsyncLocalItem":
                # An unsync removing the local copy (selective sync).
                fs = ctx.db.get_fs_item(nid)
                items.append(_item("UNSYNC", id(unsync), ctx,
                                   "FOLDER" if fs is not None and fs.fs_type == "D" else "REGULAR",
                                   cloud_path_of(ctx.db, nid), ctx.get_fs_path(nid)))
        # A local delete still in its delay (deletion tracker) is a removal too.
        for nid, rec in list(getattr(ctx.deletion_tracker, "_by_node_id", {}).items()):
            removals.setdefault(nid, id(rec))
        for nid, ident in removals.items():
            fs = ctx.db.get_fs_item(nid)
            items.append(_item("REMOVE", ident, ctx, "FOLDER" if fs is not None and fs.fs_type == "D" else "REGULAR",
                               cloud_path_of(ctx.db, nid), ctx.get_fs_path(nid)))
    return items
