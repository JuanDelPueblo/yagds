from __future__ import annotations

import asyncio
from datetime import datetime
import json
import logging
import os
from pathlib import Path
import socket
import stat
import time
from typing import Any, Callable, Dict, Iterator, List, Optional, Set, Union

from ..drive.auth import AuthManager
from ..core.config import (
    get_account_db_path,
    get_config_dir,
    get_settings_db_path,
    get_socket_path,
    is_test_mode,
)
from . import headless
from ..core.db import AccountSyncDB, SettingsDB
from ..sync.engine import SyncEngine
from ..core.models import (
    SEVERITY_ACTION,
    SEVERITY_ERROR,
    SEVERITY_INFO,
    Account,
    ConflictResolution,
    severity_counts,
    status_needs_attention,
)

logger = logging.getLogger(__name__)


def offline_conflict_answer(settings_db: Any, acc: Any, node_id: int, resolution: ConflictResolution,
                            get_db: Any) -> Dict[str, Any]:
    """resolve_conflict with no running sync engine: refused, the conflict
    left as it is. An answer is carried out by the daemon (an upload, a
    download, a trash); recording it here alone would drop the question
    and leave both sides as they were."""
    for cand in ([acc] if acc else settings_db.list_accounts()):
        if not cand:
            continue
        with get_db(cand.id) as acc_db:
            if acc_db.get_conflict(node_id):
                return {"success": False, "node_id": node_id, "resolution": resolution.value,
                        "error": f"Conflict {node_id} can be answered only while the daemon runs: "
                                 f"start it, then answer again (nothing was changed)"}
    return {"success": False, "error": f"Conflict {node_id} not found"}


def option_id_arg(args: Dict[str, Any]) -> Any:
    """choose_notice_option's `option_id`; `option` is
    accepted too."""
    return args.get("option_id", args.get("option"))


def is_socket_active(socket_path: Union[str, Path], timeout: float = 1.0) -> bool:
    """Check if a daemon is actively listening on the given UNIX domain socket."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(timeout)
        try:
            sock.connect(str(socket_path))
        except (ConnectionRefusedError, FileNotFoundError):
            return False
        except OSError:
            # A timeout or permission error cannot prove the listener is gone.
            # Never reclaim its socket or fall back to offline writes.
            return True
        return True


def format_bytes_speed(bytes_val: int) -> str:
    """Format bytes into human-readable representation."""
    if bytes_val < 1024:
        return f"{bytes_val} B"
    elif bytes_val < 1048576:
        return f"{bytes_val / 1024:.1f} KB"
    elif bytes_val < 1073741824:
        return f"{bytes_val / 1048576:.1f} MB"
    else:
        return f"{bytes_val / 1073741824:.2f} GB"


def _named_account(settings_db: SettingsDB, ident: Any) -> Optional[Account]:
    """The account an `account_id` names; with none given, the only account
    (else None). An account_id that names no account is an error, not "any
    account"."""
    if ident:
        return headless.resolve_account(settings_db, str(ident))
    accounts = settings_db.list_accounts()
    return accounts[0] if len(accounts) == 1 else None


def _named_account_if_given(settings_db: SettingsDB, ident: Any) -> Optional[Account]:
    """The account an `account_id` names, or None when none is given. One
    that names no account is refused (a filter that would match nothing, or
    every account). The command goes on with the account's own id, not with
    the text the caller sent."""
    if ident:
        return headless.resolve_account(settings_db, str(ident))
    return None


def _account_info(settings_db: SettingsDB, get_db: Callable[[str], AccountSyncDB],
                  args: Dict[str, Any]) -> Dict[str, Any]:
    ident = args.get("account_id") or args.get("email")
    accounts = settings_db.list_accounts()
    if not accounts or (not ident and len(accounts) != 1):
        raise KeyError(f"Account '{ident}' not found")

    acc = headless.resolve_account(settings_db, ident) if ident else accounts[0]
    with get_db(acc.id) as acc_db:
        conflicts = acc_db.list_conflicts()
        errors = acc_db.list_notices()
        ignore_rules = acc_db.get_ignore_rules()

    return {
        "id": acc.id,
        "email": acc.email,
        "name": acc.name,
        "cloud": acc.cloud,
        "added_at": acc.added_at,
        "sync_dir": acc.extras.get("sync_dir"),
        "quota_info": acc.extras.get("quota_info", {}),
        "conflicts_count": len(conflicts),
        "errors_count": len(errors),
        "ignore_rules": ignore_rules,
    }


def list_activities(settings_db: SettingsDB, get_db: Any, ident: Any, limit: Any) -> List[Dict[str, Any]]:
    """get_activities (yagds extra), running daemon and offline alike: the
    recent activity of the named account. Records carry no account and their
    ids repeat from one account to the next, so with several accounts one
    must be named (never "the first")."""
    if not ident and not settings_db.list_accounts():
        return []  # no account: nothing to be ambiguous about
    acc = headless.resolve_account(settings_db, str(ident) if ident else None)
    with get_db(acc.id) as acc_db:
        result = []
        for a in acc_db.list_acts(limit=int(limit)):
            name = a.parts.get(1, "")
            result.append(
                {
                    "id": a.id,
                    "act_type": a.act_type,
                    "name": name,
                    "action": DaemonIPCServer._format_act_type(a.act_type, name),
                    "generated_at": a.generated_at,
                    "formatted_time": datetime.fromtimestamp(a.generated_at).strftime("%Y-%m-%d %H:%M:%S"),
                    "parts": a.parts,
                }
            )
        return result


def stored_status(acc: Account, acc_db: AccountSyncDB, paused: bool, state: Optional[str] = None) -> Dict[str, Any]:
    """One account's entry of get_status read from its stored database: what
    the daemon answers for an account it runs no sync for (`state`
    "not_running"), and what the offline path answers for all of them."""
    conflicts = acc_db.list_conflicts()
    errors = acc_db.list_notices()
    entry: Dict[str, Any] = {
        "account_id": acc.id,
        "email": acc.email,
        "is_paused": paused,
        "active_transfers": [],
        "conflicts_count": len(conflicts),
        "errors_count": len(errors),
        "notice_severities": severity_counts(errors, len(conflicts)),
        "sync_dir": acc.extras.get("sync_dir"),
    }
    failure = next((n for n in errors if n.error_type == "ACCOUNT_START_FAILED"), None)
    if failure is not None:
        entry["state"] = "failed"
        entry["startup_error"] = failure.message
    elif state:
        entry["state"] = state
    return entry


class DaemonIPCServer:
    """
    UNIX domain socket JSON-RPC IPC Server for yagds daemon.
    Routes commands between CLI clients and the running SyncEngine,
    SettingsDB, AccountSyncDB, and AuthManager.
    """

    def __init__(
        self,
        engine: Optional[SyncEngine] = None,
        config_dir: Optional[Union[str, Path]] = None,
        socket_path: Optional[Union[str, Path]] = None,
        settings_db: Optional[SettingsDB] = None,
        auth_manager: Optional[AuthManager] = None,
    ) -> None:
        self.config_dir = Path(config_dir) if config_dir else get_config_dir()
        self._auth_manager = auth_manager
        self.socket_path = (
            Path(socket_path).expanduser().absolute()
            if socket_path
            else (self.config_dir / "daemon.sock" if config_dir else get_socket_path())
        )
        self.engine = engine
        self.settings_db = (
            settings_db
            or (engine.settings_db if engine else SettingsDB(get_settings_db_path(self.config_dir)))
        )
        self._server: Optional[asyncio.AbstractServer] = None
        self._bound_socket: Optional[os.stat_result] = None
        self._running = False
        self._stream_writers: Set[asyncio.StreamWriter] = set()

        if self.engine:
            self.engine.subscribe_events(self._on_engine_event)

    def _on_engine_event(self, event_data: Dict[str, Any]) -> None:
        """Broadcast events from sync engine to connected streaming subscribers."""
        if not self._stream_writers:
            return
        line = (json.dumps(event_data) + "\n").encode("utf-8")
        stale_writers = set()
        for writer in self._stream_writers:
            try:
                writer.write(line)
            except Exception:
                stale_writers.add(writer)
        for dead in stale_writers:
            self._stream_writers.discard(dead)

    async def start(self) -> None:
        """Start listening on the UNIX socket, cleaning up stale sockets if needed."""
        if self._running:
            return

        try:
            entry = self.socket_path.lstat()
        except FileNotFoundError:
            pass
        else:
            if not stat.S_ISSOCK(entry.st_mode):
                raise RuntimeError(f"{self.socket_path} is not a socket. Choose another socket path.")
            if is_socket_active(self.socket_path):
                raise RuntimeError(f"Daemon socket {self.socket_path} is already in use by a running instance.")
            if not os.path.samestat(entry, self.socket_path.lstat()):
                raise RuntimeError(f"Socket path {self.socket_path} changed during startup.")
            self.socket_path.unlink()

        self.socket_path.parent.mkdir(parents=True, exist_ok=True)
        # The socket is created 0600 whatever the umask (only the owner may
        # drive the daemon); the chmod covers filesystems that ignore umask.
        old_umask = os.umask(0o177)
        try:
            self._server = await asyncio.start_unix_server(self._handle_client, path=str(self.socket_path))
        finally:
            os.umask(old_umask)
        os.chmod(self.socket_path, 0o600)
        self._bound_socket = self.socket_path.lstat()
        self._running = True
        logger.info("Daemon IPC server active at %s", self.socket_path)

    async def stop(self) -> None:
        """Cleanly close all client connections and remove the socket file."""
        self._running = False

        for writer in list(self._stream_writers):
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass
        self._stream_writers.clear()

        if self._server:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

        # Only the socket this server bound: a daemon that failed to bind
        # must not remove the running daemon's socket.
        try:
            entry = self.socket_path.lstat()
            if self._bound_socket and stat.S_ISSOCK(entry.st_mode) and os.path.samestat(entry, self._bound_socket):
                self.socket_path.unlink()
        except OSError:
            pass
        logger.info("Daemon IPC server terminated.")

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Process incoming client requests."""
        try:
            line = await reader.readline()
            if not line:
                writer.close()
                await writer.wait_closed()
                return

            try:
                data = json.loads(line.decode("utf-8").strip())
            except Exception as exc:
                err_resp = {"status": "error", "error": f"Invalid JSON format: {exc}"}
                writer.write((json.dumps(err_resp) + "\n").encode("utf-8"))
                await writer.drain()
                writer.close()
                await writer.wait_closed()
                return

            if not isinstance(data, dict):
                data = {"command": str(data)}

            raw_cmd = data.pop("command", None) or data.pop("method", "ping")
            command = str(raw_cmd).lower().replace("-", "_")

            if command == "stream_events":
                self._stream_writers.add(writer)
                init_msg = json.dumps({"type": "connected", "time": time.time()}) + "\n"
                writer.write(init_msg.encode("utf-8"))
                await writer.drain()
                try:
                    while self._running and not writer.is_closing():
                        chunk = await reader.read(1024)
                        if not chunk:
                            break
                finally:
                    self._stream_writers.discard(writer)
                    writer.close()
                    try:
                        await writer.wait_closed()
                    except Exception:
                        pass
                return

            result = await self._dispatch_command(command, data)
            resp_str = json.dumps(result) + "\n"
            writer.write(resp_str.encode("utf-8"))
            await writer.drain()
        except (ConnectionError, BrokenPipeError) as exc:
            # The client went away before it read the answer (it timed out or
            # was interrupted): nothing is wrong on this side.
            logger.debug("IPC client disconnected before the reply was sent: %s", exc)
            return
        except Exception as exc:
            logger.exception("Error executing IPC command: %s", exc)
            try:
                err_resp = {"status": "error", "error": str(exc)}
                writer.write((json.dumps(err_resp) + "\n").encode("utf-8"))
                await writer.drain()
            except Exception:
                pass
        finally:
            if writer not in self._stream_writers:
                try:
                    writer.close()
                    await writer.wait_closed()
                except Exception:
                    pass

    def _get_account_db(self, account_id: str) -> AccountSyncDB:
        """Helper to get an AccountSyncDB instance."""
        db_path = get_account_db_path(account_id, self.config_dir)
        return AccountSyncDB(account_id=account_id, db_path=db_path)

    async def _dispatch_command(self, command: str, args: Dict[str, Any]) -> Any:
        """Route request to the corresponding internal command handler."""
        # Ping / Alive
        if command == "ping":
            from .. import __version__
            return {"alive": True, "version": __version__}
        elif command == "is_alive":
            return True  # is_alive (ping keeps yagds's {alive, version})

        # Status & Progress
        elif command == "get_app_status":
            return headless.app_status(self.engine, self.settings_db)
        elif command == "get_status":
            return self._cmd_get_status(args)
        elif command == "get_progress_items":
            return headless.progress_items(self.engine, self.settings_db, args.get("account_id"))

        # Lifecycle & Engine control
        elif command == "sync_now":
            return self._cmd_sync_now(args)
        elif command == "test_poll_now" and is_test_mode():
            return self._cmd_test_poll_now()

        # File status
        elif command == "get_file_status":
            return headless.file_status(self.engine, self.settings_db, self.config_dir,
                                        args.get("full_path") or args.get("path"))

        # Account management
        elif command == "get_accounts":
            return self._cmd_get_accounts()
        elif command == "add_account":
            return await self._cmd_add_account(args)
        elif command == "get_login_url":
            return self._cmd_get_login_url(args)
        elif command == "remove_account":
            return await self._cmd_remove_account(args)
        elif command == "get_account_info":
            return _account_info(self.settings_db, self._get_account_db, args)

        # Conflicts
        elif command == "get_conflicts":
            return headless.get_conflicts(self.engine, self.settings_db, self.config_dir, args.get("account_id"))
        elif command == "resolve_conflict":
            return await self._cmd_resolve_conflict(args)

        # Errors & Notices
        elif command == "get_notices":
            return headless.get_notices(self.engine, self.settings_db, self.config_dir, args.get("account_id"))
        elif command == "get_errors":
            return headless.list_errors(self.engine, self.settings_db, self.config_dir, args.get("account_id"))
        elif command == "choose_notice_option":
            return await headless.choose_notice_option(self.engine, self.settings_db, self.config_dir,
                                                       args.get("notice_id"), option_id_arg(args),
                                                       args.get("account_id"))
        elif command == "retry_all":
            return headless.retry_all(self.engine, self.settings_db, self.config_dir, args.get("account_id"))
        elif command == "dismiss_all":
            return headless.dismiss_all(self.engine, self.settings_db, self.config_dir, args.get("account_id"))

        # Activities
        elif command == "get_activities":
            return self._cmd_get_activities(args)

        else:
            raise NotImplementedError(f"Unknown command: '{command}'")

    # Command Handler Implementations

    def _cmd_get_status(self, args: Dict[str, Any]) -> Dict[str, Any]:
        """get_status (yagds extra): accounts with their state and pending
        work, transfers, and error counts. get_app_status is the bare status."""
        named = _named_account_if_given(self.settings_db, args.get("account_id"))  # unknown: an error, not every account
        accounts = [named] if named else self.settings_db.list_accounts()
        global_paused = self.settings_db.get_setting("paused", False)

        if self.engine:
            engine_status = self.engine.get_status(account_id=named.id if named else None)
            is_running = engine_status.get("is_running", True)
            acc_list = engine_status.get("accounts", [])
            transfers = engine_status.get("active_transfers", [])
            if named and not acc_list:
                # The daemon runs no sync for this account: its own stored state.
                with self._get_account_db(named.id) as acc_db:
                    acc_list = [stored_status(named, acc_db, global_paused, "not_running")]
        else:
            is_running = False
            acc_list = []
            transfers = []
            for acc in accounts:
                with self._get_account_db(acc.id) as acc_db:
                    acc_list.append(stored_status(acc, acc_db, global_paused))

        total_conflicts = sum(a.get("conflicts_count", 0) for a in acc_list)
        total_errors = sum(a.get("errors_count", 0) for a in acc_list)
        severities = {k: sum(int((a.get("notice_severities") or {}).get(k, 0)) for a in acc_list)
                      for k in (SEVERITY_INFO, SEVERITY_ACTION, SEVERITY_ERROR)}

        if not is_running:
            overall_status = "STOPPED"
        elif status_needs_attention(severities):
            # Errors, notices that hold something or wait for an answer, and
            # conflicts; informational notices alone do not.
            overall_status = "ERROR"
        elif global_paused or (bool(acc_list) and all(a.get("is_paused") for a in acc_list)):
            overall_status = "PAUSED"
        elif transfers:
            overall_status = "SYNCING"
        else:
            overall_status = "SYNCED"

        return {
            "status": overall_status,
            "is_running": is_running,
            "paused": global_paused,
            "accounts": acc_list,
            "active_transfers": transfers,
            "conflicts_count": total_conflicts,
            "errors_count": total_errors,
            "notice_severities": severities,
        }


    def _cmd_sync_now(self, args: Dict[str, Any]) -> Dict[str, Any]:
        """Trigger immediate remote poll and local directory scan (a yagds
        extra). An account_id (id or e-mail) that matches no account is an
        error, never a sync of every account."""
        account_id = args.get("account_id")
        if account_id:
            acc = headless.resolve_account(self.settings_db, account_id)
            account_id = acc.id
            if self.engine:
                headless.require_context(self.engine, acc)  # no sync for it: refused, not another account's
        if self.engine:
            self.engine.sync_now(account_id=account_id)
        return {"success": True}

    def _cmd_test_poll_now(self) -> bool:
        """Test mode only: start a change poll of every running account now.
        The e2e harness counts idle poll cycles with it instead of waiting
        out the poll interval. Nothing else runs: no scan, no re-apply."""
        if self.engine:
            for ctx in self.engine.accounts.values():
                if ctx.started and not ctx.suspended:
                    ctx.poller.trigger_poll_changes()
        return True


    def _cmd_get_accounts(self) -> List[Dict[str, Any]]:
        """id, cloud, email, name, photo_url, added_at,
        quota_info, initialized (plus yagds's sync_dir and read_only)."""
        return headless.list_accounts(self.settings_db, self.engine)

    @property
    def auth_manager(self) -> AuthManager:
        if self._auth_manager is None:
            if self.engine is not None:
                self._auth_manager = self.engine.auth_manager
            else:
                self._auth_manager = AuthManager(config_dir=self.config_dir, settings_db=self.settings_db)
        return self._auth_manager

    def _cmd_get_login_url(self, args: Dict[str, Any]) -> Optional[str]:
        """get_login_url(cloud): the consent URL as a bare string; null
        for a cloud yagds does not support. The user pastes back the URL the
        browser was sent to (or its code) as add_account's auth_code."""
        if str(args.get("cloud") or "gd").lower() not in headless.SUPPORTED_CLOUDS:
            return None
        url, _state = self.auth_manager.get_authorization_url(login_hint=args.get("login_hint"))
        return url

    async def _cmd_add_account(self, args: Dict[str, Any]) -> str:
        """add_account(cloud, auth_code, path): one reply
        string: "Account <email> successfully added!",
        "Account <email> is already being synced." (tokens refreshed), "Chosen
        location <path> is already being synced. ..." or "Sorry, an error
        occurred: <error>". `sync_dir` is accepted for `path`."""
        return await headless.add_account(self.engine, self.settings_db, self.auth_manager, self.config_dir, args)

    async def _cmd_remove_account(self, args: Dict[str, Any]) -> bool:
        """remove_account(account_id): stop its syncing, then delete the
        account and its tokens. No local or cloud file is touched; the sync
        DB stays on disk. Replies `true` once the account has stopped."""
        ident = args.get("account_id") or args.get("email")
        return await headless.remove_account(self.engine, self.settings_db, ident)

    # Conflict Resolution Operations

    async def _cmd_resolve_conflict(self, args: Dict[str, Any]) -> Dict[str, Any]:
        """Resolve a conflict using specified policy option."""
        raw_node = args.get("node_id") or args.get("conflict_id")
        if raw_node is None:
            raise ValueError("Missing 'node_id' or 'conflict_id'")
        node_id = int(raw_node)

        raw_resolution = args.get("resolution", "KEEP_LOCAL").upper()
        res_enum = ConflictResolution(raw_resolution)

        acc = _named_account(self.settings_db, args.get("account_id"))
        acc_id = acc.id if acc else None

        if self.engine:
            if acc:
                headless.require_context(self.engine, acc)
            else:  # none named: an account that is only stored may hold the same node id
                headless._find_notice(self.engine, self.settings_db, self.config_dir, f"conflict:{node_id}", None)
            success = await self.engine.resolve_conflict(node_id, res_enum, account_id=acc_id)
            return {"success": success, "node_id": node_id, "resolution": res_enum.value}
        else:
            return offline_conflict_answer(self.settings_db, acc, node_id, res_enum, self._get_account_db)

    def _cmd_get_activities(self, args: Dict[str, Any]) -> List[Dict[str, Any]]:
        """List recent activity items of the named account (with several accounts, one must be named)."""
        return list_activities(self.settings_db, self._get_account_db, args.get("account_id"), args.get("limit", 50))

    @staticmethod
    def _format_act_type(act_type: int, name: str) -> str:
        """Map activity type integer to human-readable description."""
        if act_type == 1:
            return f"Uploaded '{name}' to cloud"
        elif act_type == 2:
            return f"Uploaded updates for '{name}'"
        elif act_type == 3:
            return f"Downloaded '{name}' to local"
        elif act_type == 4:
            return f"Updated local '{name}' from cloud"
        elif act_type == 5:
            return f"Deleted '{name}'"
        elif act_type == 6:
            return f"Moved or renamed '{name}'"
        return f"Synchronized '{name}'"


DEFAULT_IPC_TIMEOUT = 30.0


def ipc_timeout() -> float:
    """Seconds a CLI command waits for the daemon's reply
    (YAGDS_IPC_TIMEOUT, default 30)."""
    try:
        v = float(os.environ.get("YAGDS_IPC_TIMEOUT") or DEFAULT_IPC_TIMEOUT)
    except ValueError:
        return DEFAULT_IPC_TIMEOUT
    return v if v > 0 else DEFAULT_IPC_TIMEOUT


class DaemonNotAnswering(Exception):
    """The daemon took the command but gave no reply: it did not answer in
    time, or it closed the connection. The CLI prints the
    message as one line and exits non-zero, never a traceback."""


def _not_answering(exc: BaseException, timeout: float) -> DaemonNotAnswering:
    if isinstance(exc, (socket.timeout, TimeoutError, asyncio.TimeoutError)):
        return DaemonNotAnswering(f"the yagds daemon did not answer within {timeout:g} s; it may be busy, "
                                  f"try again")
    return DaemonNotAnswering("the yagds daemon closed the connection without answering; it may be busy or "
                              "have stopped, try again")


class IPCClient:
    """
    Client interface for communicating with DaemonIPCServer over UNIX socket.
    Falls back to direct offline inspection via SettingsDB and AccountSyncDB
    when the background daemon is not running.
    """

    def __init__(
        self,
        socket_path: Optional[Union[str, Path]] = None,
        config_dir: Optional[Union[str, Path]] = None,
    ) -> None:
        self.config_dir = Path(config_dir) if config_dir else get_config_dir()
        self.socket_path = (
            Path(socket_path).expanduser().absolute()
            if socket_path
            else (self.config_dir / "daemon.sock" if config_dir else get_socket_path())
        )
        self._settings_db: Optional[SettingsDB] = None

    @property
    def settings_db(self) -> SettingsDB:
        if self._settings_db is None:
            self._settings_db = SettingsDB(get_settings_db_path(self.config_dir))
        return self._settings_db

    def close(self) -> None:
        """Close cached settings database connection."""
        if self._settings_db is not None:
            try:
                self._settings_db.close()
            except Exception:
                pass
            self._settings_db = None

    def __del__(self) -> None:
        self.close()

    def _auth_manager(self) -> AuthManager:
        return AuthManager(config_dir=self.config_dir, settings_db=self.settings_db)

    def get_account_db(self, account_id: str) -> AccountSyncDB:
        """Get AccountSyncDB for direct offline database queries."""
        db_path = get_account_db_path(account_id, self.config_dir)
        return AccountSyncDB(account_id=account_id, db_path=db_path)

    def is_daemon_running(self, timeout: float = 1.0) -> bool:
        """Check if background daemon is actively listening."""
        return is_socket_active(self.socket_path, timeout=timeout)

    def send_command(self, command: str, **kwargs: Any) -> Any:
        """Send command to running daemon via UNIX socket, or execute offline fallback."""
        if self.is_daemon_running():
            return self._send_command_socket(command, **kwargs)
        return self._execute_offline(command, **kwargs)

    async def send_command_async(self, command: str, **kwargs: Any) -> Any:
        """Asynchronous variant of send_command."""
        if self.is_daemon_running():
            return await self._send_command_socket_async(command, **kwargs)
        return self._execute_offline(command, **kwargs)

    def _send_command_socket(self, command: str, **kwargs: Any) -> Any:
        """Synchronously send JSON payload over UNIX domain socket and parse response."""
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        timeout = ipc_timeout()
        sock.settimeout(timeout)
        try:
            sock.connect(str(self.socket_path))
            payload = json.dumps({"command": command, **kwargs}) + "\n"
            sock.sendall(payload.encode("utf-8"))
            buffer = b""
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                buffer += chunk
                if b"\n" in buffer:
                    break
        except (socket.timeout, TimeoutError, ConnectionError, FileNotFoundError) as exc:
            raise _not_answering(exc, timeout) from exc
        finally:
            sock.close()
        if not buffer.strip():
            raise _not_answering(ConnectionResetError(), timeout)
        try:
            return json.loads(buffer.decode("utf-8").strip())
        except ValueError as exc:
            raise _not_answering(exc, timeout) from exc

    async def _send_command_socket_async(self, command: str, **kwargs: Any) -> Any:
        """Asynchronously send JSON payload over UNIX domain socket and parse response."""
        reader, writer = await asyncio.open_unix_connection(str(self.socket_path))
        try:
            payload = json.dumps({"command": command, **kwargs}) + "\n"
            writer.write(payload.encode("utf-8"))
            await writer.drain()
            line = await reader.readline()
            if not line:
                return None
            return json.loads(line.decode("utf-8").strip())
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    def stream_events(self) -> Iterator[Dict[str, Any]]:
        """Yield real-time event dictionaries from the streaming connection."""
        if not self.is_daemon_running():
            return
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(None)
        try:
            sock.connect(str(self.socket_path))
            payload = json.dumps({"command": "stream_events"}) + "\n"
            sock.sendall(payload.encode("utf-8"))
            f = sock.makefile("r", encoding="utf-8")
            for line in f:
                raw = line.strip()
                if raw:
                    try:
                        yield json.loads(raw)
                    except json.JSONDecodeError:
                        pass
        except (ConnectionRefusedError, FileNotFoundError, BrokenPipeError, OSError):
            return
        finally:
            sock.close()

    def _execute_offline(self, command: str, **kwargs: Any) -> Any:
        """Run commands backed by local state when the daemon is stopped."""
        cmd = command.lower().replace("-", "_")

        # Daemon lifecycle commands cannot run offline
        if cmd in ("pause", "resume", "sync_now", "stream_events", "retry_all", "resolve_conflict"):
            raise RuntimeError(f"Daemon is not running. Command '{command}' requires an active daemon.")

        if cmd == "is_alive":
            return False
        if cmd == "ping":
            from .. import __version__
            return {"alive": False, "status": "stopped", "version": __version__}

        # Offline status
        if cmd == "get_app_status":
            return headless.app_status(None, self.settings_db)

        if cmd == "get_status":
            accounts = self.settings_db.list_accounts()
            named = _named_account(self.settings_db, kwargs.get("account_id"))
            if named is not None:
                accounts = [named]
            paused = self.settings_db.get_setting("paused", False)
            acc_list = []
            for acc in accounts:
                with self.get_account_db(acc.id) as acc_db:
                    acc_list.append(stored_status(acc, acc_db, paused))
            return {
                "status": "STOPPED",
                "is_running": False,
                "paused": paused,
                "accounts": acc_list,
                "active_transfers": [],
                "conflicts_count": sum(a["conflicts_count"] for a in acc_list),
                "errors_count": sum(a["errors_count"] for a in acc_list),
            }

        if cmd == "get_progress_items":
            return []

        if cmd == "get_file_status":
            return headless.file_status(None, self.settings_db, self.config_dir,
                                        kwargs.get("full_path") or kwargs.get("path"))

        if cmd == "get_conflicts":
            return headless.get_conflicts(None, self.settings_db, self.config_dir, kwargs.get("account_id"))

        if cmd == "choose_notice_option":
            option = option_id_arg(kwargs)
            if str(option).strip().upper() not in ("DISMISS", "DISMISS_AND_DONT_SHOW_AGAIN"):
                raise headless.CommandError("Start yagds before choosing this option.")
            return asyncio.run(headless.choose_notice_option(
                None, self.settings_db, self.config_dir, kwargs.get("notice_id"), option, kwargs.get("account_id")))

        if cmd == "dismiss_all":
            return headless.dismiss_all(None, self.settings_db, self.config_dir, kwargs.get("account_id"))

        if cmd == "get_notices":
            return headless.get_notices(None, self.settings_db, self.config_dir, kwargs.get("account_id"))

        if cmd == "get_errors":
            return headless.list_errors(None, self.settings_db, self.config_dir, kwargs.get("account_id"))

        if cmd == "quit":
            return True

        # Offline Accounts (the same code the daemon runs, with no engine)
        if cmd == "get_accounts":
            return headless.list_accounts(self.settings_db)

        if cmd == "remove_account":
            ident = kwargs.get("account_id") or kwargs.get("email")
            return asyncio.run(headless.remove_account(None, self.settings_db, ident))

        if cmd == "get_login_url":
            if str(kwargs.get("cloud") or "gd").lower() not in headless.SUPPORTED_CLOUDS:
                return None
            url, _state = self._auth_manager().get_authorization_url(login_hint=kwargs.get("login_hint"))
            return url

        if cmd == "add_account":
            return asyncio.run(headless.add_account(None, self.settings_db, self._auth_manager(),
                                                    self.config_dir, kwargs))

        if cmd == "get_account_info":
            return _account_info(self.settings_db, self.get_account_db, kwargs)

        # Offline Activities
        if cmd == "get_activities":
            return list_activities(self.settings_db, self.get_account_db, kwargs.get("account_id"),
                                   kwargs.get("limit", 50))

        raise NotImplementedError(f"Command '{command}' is not supported while the daemon is stopped.")
