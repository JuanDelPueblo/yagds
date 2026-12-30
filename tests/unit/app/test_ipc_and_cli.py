"""
End-to-end and integration tests for DaemonIPCServer, IPCClient, and Click CLI commands.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, List
from unittest.mock import MagicMock, patch

from click.testing import CliRunner

from yagds.app.cli import main
from yagds.core.config import get_account_db_path
from yagds.core.db import AccountSyncDB, SettingsDB
from yagds.app.ipc import DaemonIPCServer, IPCClient
from yagds.core.models import (
    Account,
    ErrorNotice,
)
from yagds.sync.engine import SyncEngine


class TestDaemonIPCServerAndClient(unittest.IsolatedAsyncioTestCase):
    """Test IPC communication between DaemonIPCServer and IPCClient over UNIX domain socket."""

    async def asyncSetUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp()
        self.sock_path = Path(self.temp_dir) / "test_ipc.sock"
        self.settings_db_path = Path(self.temp_dir) / "settings.db"
        self.settings_db = SettingsDB(self.settings_db_path)

        # Mock SyncEngine
        self.mock_engine = MagicMock()
        self.mock_engine.is_paused = False
        self.mock_engine.accounts = {}
        self.mock_engine._start_tasks = {}
        self.mock_engine.get_status.return_value = {
            "is_running": True,
            "is_paused": False,
            "active_transfers": [],
            "accounts": [],
        }
        self.server = DaemonIPCServer(
            engine=self.mock_engine,
            settings_db=self.settings_db,
            socket_path=self.sock_path,
            config_dir=self.temp_dir,
        )
        await self.server.start()
        self.client = IPCClient(socket_path=self.sock_path, config_dir=self.temp_dir)

    async def asyncTearDown(self) -> None:
        self.client.close()
        await self.server.stop()
        self.settings_db.close()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    async def test_ipc_lifecycle_and_core_commands(self) -> None:
        """Verify is_daemon_running, get_app_status, pause, resume, sync_now, and file_status over socket."""
        self.assertTrue(self.client.is_daemon_running())

        # Status
        # get_app_status is the bare status; get_status
        # is yagds's summary dict.
        self.assertEqual(await self.client.send_command_async("get_app_status"), "SYNCED")
        status = await self.client.send_command_async("get_status")
        self.assertTrue(status.get("is_running"))
        self.assertEqual(status.get("status"), "SYNCED")

        # Sync-Now
        sync_resp = await self.client.send_command_async("sync_now")
        self.assertTrue(sync_resp.get("success"))
        self.mock_engine.sync_now.assert_called_once()

        # File-Status
        # get_file_status is the bare status; a path outside every base
        # folder is UNKNOWN (not an error).
        fstatus = await self.client.send_command_async("get_file_status", path="/dummy/path.txt")
        self.assertEqual(fstatus, "UNKNOWN")
        self.assertIs(await self.client.send_command_async("is_alive"), True)

    async def test_ipc_accounts_and_notices(self) -> None:
        """Verify account management and notice operations through IPC server."""
        # Add account
        acc = Account(
            id="acc_ipc_1",
            cloud="gd",
            email="ipc_user@example.com",
            name="IPC User",
            extras={"sync_root": "/tmp/ipc_user"},
        )
        self.settings_db.add_account(acc)

        accounts = await self.client.send_command_async("get_accounts")
        self.assertEqual(len(accounts), 1)
        self.assertEqual(accounts[0]["email"], "ipc_user@example.com")

        # Account info
        info = await self.client.send_command_async("get_account_info", account_id="acc_ipc_1")
        self.assertEqual(info.get("email"), "ipc_user@example.com")

        # Setup an account db for notice/conflict tests
        acc_db = AccountSyncDB("acc_ipc_1", get_account_db_path("acc_ipc_1", Path(self.temp_dir)))
        notice = ErrorNotice(notice_id="n_101", error_type="RATE_LIMIT", message="Quota exceeded",
                             options=["RETRY", "DISMISS"])
        acc_db.add_notice(notice)

        notices = await self.client.send_command_async("get_notices", account_id="acc_ipc_1")
        self.assertEqual(notices["ACTION"], [])
        self.assertEqual([n["id"] for n in notices["ERROR"]], ["n_101"])
        self.assertEqual(notices["ERROR"][0]["options"], [{"id": "RETRY", "text": "Retry"},
                                                          {"id": "DISMISS", "text": "Dismiss"}])
        self.assertTrue(notices["ERROR"][0]["is_retriable"] and notices["ERROR"][0]["is_dismissable"])
        flat = await self.client.send_command_async("get_errors", account_id="acc_ipc_1")
        self.assertEqual(flat[0]["notice_id"], "n_101")

        # An option the notice does not offer is refused.
        bad = await self.client.send_command_async("choose_notice_option", notice_id="n_101", option_id="UNSYNC")
        self.assertEqual(bad.get("status"), "error")

        # retry_all needs the account running in the daemon (it is not here).
        retry_res = await self.client.send_command_async("retry_all", account_id="acc_ipc_1")
        self.assertEqual(retry_res.get("status"), "error")

        # dismiss_all answers DISMISS.
        self.assertIs(await self.client.send_command_async("dismiss_all", account_id="acc_ipc_1"), True)
        self.assertEqual(acc_db.list_notices(), [])
        acc_db.close()


class TestStatusWithNoEngine(unittest.TestCase):
    """The server's get_status with no engine reads the stored accounts. An
    account named in another letter case is that account, not nothing."""

    def test_the_account_asked_for_is_found_whatever_the_letter_case(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            settings_db = SettingsDB(Path(tmp) / "settings.db")
            for acc_id, email in (("acc_a", "alice@example.test"), ("acc_b", "bob@example.test")):
                settings_db.add_account(Account(id=acc_id, email=email, name=email, extras={}))
            server = DaemonIPCServer(engine=None, settings_db=settings_db, socket_path=Path(tmp) / "s.sock",
                                     config_dir=tmp)
            try:
                for who in ("bob@example.test", "BOB@Example.Test", "acc_b"):
                    accounts = server._cmd_get_status({"account_id": who})["accounts"]
                    self.assertEqual([a["email"] for a in accounts], ["bob@example.test"], who)
                self.assertEqual(len(server._cmd_get_status({})["accounts"]), 2)
                with self.assertRaisesRegex(ValueError, "Account 'carol@example.test' not found"):
                    server._cmd_get_status({"account_id": "carol@example.test"})
            finally:
                settings_db.close()


class TestClickCLICommands(unittest.TestCase):
    """Test Click CLI commands and option flags using CliRunner and subprocess."""

    def setUp(self) -> None:
        self.runner = CliRunner()
        self.temp_dir = tempfile.mkdtemp()
        self.config_dir = Path(self.temp_dir) / "config"
        self.config_dir.mkdir()
        self.sock_path = self.config_dir / "daemon.sock"

    def tearDown(self) -> None:
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _invoke(self, args: List[str]) -> Any:
        base_args = ["--config-dir", str(self.config_dir), "--socket-path", str(self.sock_path)]
        return self.runner.invoke(main, base_args + args)

    def test_watcher_start_failure_appears_in_status_and_error_list_then_clears(self) -> None:
        """A failed inotify initialization is visible until an account starts successfully."""
        sync_dir = self.config_dir / "sync"
        sync_dir.mkdir()
        settings_db = SettingsDB(self.config_dir / "settings.db")
        account = Account(
            id="acc_start_failure",
            email="watcher@example.test",
            name="Watcher",
            extras={"sync_dir": str(sync_dir)},
        )
        settings_db.add_account(account)
        engine = SyncEngine(config_dir=self.config_dir, settings_db=settings_db)

        async def successful_start(ctx: Any) -> None:
            ctx.fswatcher.start()
            ctx.state = "syncing"
            ctx.started = True

        try:
            with patch.object(engine, "make_client", return_value=MagicMock()):
                with patch("yagds.sync.context.LocalFSWatcher", side_effect=OSError(24, "Too many open files")):
                    with self.assertRaisesRegex(OSError, "Too many open files"):
                        engine.add_account_context(account)
            live_status = engine.get_status()
            self.assertEqual(live_status["accounts"][0]["email"], account.email)
            self.assertEqual(live_status["accounts"][0]["state"], "failed")
            self.assertIn("fs.inotify.max_user_instances", live_status["accounts"][0]["startup_error"])
            status = self._invoke(["status"])
            self.assertEqual(status.exit_code, 0, status.output)
            self.assertIn("watcher@example.test (Google Drive, startup failed)", status.output)

            errors = self._invoke(["error", "list"])
            self.assertEqual(errors.exit_code, 0, errors.output)
            self.assertIn("watcher@example.test", errors.output)
            self.assertIn("fs.inotify.max_user_instances", errors.output)
            self.assertIn("restart yagds", errors.output)

            # A new engine reads the persisted failure and removes it only
            # after the account's first successful start.
            settings_db.close()
            settings_db = SettingsDB(self.config_dir / "settings.db")
            engine = SyncEngine(config_dir=self.config_dir, settings_db=settings_db)

            async def restart_account() -> None:
                with patch("yagds.sync.context.AccountSyncContext.start", new=successful_start):
                    await engine.start()
                    await engine._start_tasks[account.id]

            with patch.object(engine, "make_client", return_value=MagicMock()):
                asyncio.run(restart_account())

            status_after_restart = self._invoke(["status"])
            self.assertEqual(status_after_restart.exit_code, 0, status_after_restart.output)
            self.assertIn("watcher@example.test (Google Drive)", status_after_restart.output)
            self.assertNotIn("startup failed", status_after_restart.output)
            errors_after_restart = self._invoke(["error", "list"])
            self.assertEqual(errors_after_restart.exit_code, 0, errors_after_restart.output)
            self.assertIn("No errors or actions required.", errors_after_restart.output)
        finally:
            if engine.accounts:
                asyncio.run(engine.stop())
            else:
                settings_db.close()

    def test_version_and_completions(self) -> None:
        res_ver = self._invoke(["version"])
        self.assertEqual(res_ver.exit_code, 0)
        self.assertEqual(res_ver.output.strip(), "yagds 1.2.0")

        res_comp = self._invoke(["completions", "bash"])
        self.assertEqual(res_comp.exit_code, 0)
        self.assertIn("_yagds_completion", res_comp.output)

    def test_the_removed_proxy_commands_and_routes_are_unknown(self) -> None:
        for name in ("get" + "-proxy", "set" + "-proxy"):
            res = self._invoke(["config", name, "NONE"])
            self.assertNotEqual(res.exit_code, 0)
            self.assertNotIn("Mode:", res.output)
        client = IPCClient(socket_path=self.sock_path, config_dir=self.config_dir)
        try:
            for name in ("get" + "_proxy", "set" + "_proxy"):
                with self.assertRaisesRegex(NotImplementedError, "not supported while the daemon is stopped"):
                    client.send_command(name, mode="NONE")
        finally:
            client.close()

    def test_minimal_cli_surface(self) -> None:
        import click
        top = sorted(main.commands)
        self.assertEqual(top, [
            "account", "activity", "completions", "conflict", "dry-run", "error",
            "run", "status", "sync-now", "version",
        ])
        for removed in ("start", "quit", "pause", "resume", "config", "selective-sync", "ignore-rules"):
            res = self._invoke([removed])
            self.assertEqual(res.exit_code, 2, (removed, res.output))
        self.assertEqual(sorted(main.commands["account"].commands), ["add", "info", "list", "remove"])
        self.assertIn("--debug", {o for p in main.commands["run"].params if isinstance(p, click.Option) for o in p.opts})

    def test_account_and_export_commands(self) -> None:
        # Account list initially empty
        res_acc_list = self._invoke(["account", "list"])
        self.assertEqual(res_acc_list.exit_code, 0)

        # Seed an account in settings DB
        sdb_path = self.config_dir / "settings.db"
        with SettingsDB(sdb_path) as sdb:
            sdb.add_account(
                Account(
                    id="cli_acc_1",
                    email="cli_user@example.com",
                    name="CLI Tester",
                    extras={"sync_root": str(self.config_dir / "Drive"),
                            # the shape the daemon stores (yagds/sync/boot.py)
                            "quota_info": {"used_bytes": 5 * 1024 ** 3, "limit_bytes": 15 * 1024 ** 3}},
                )
            )

        # Account list with account
        res_acc_list2 = self._invoke(["account", "list"])
        self.assertEqual(res_acc_list2.exit_code, 0)
        self.assertIn("cli_user@example.com", res_acc_list2.output)

        # Account info
        res_info = self._invoke(["account", "info", "cli_user@example.com"])
        self.assertEqual(res_info.exit_code, 0)
        self.assertIn("cli_acc_1", res_info.output)
        self.assertIn("(33.3% used)", res_info.output)

    def _two_accounts(self) -> None:
        with SettingsDB(self.config_dir / "settings.db") as sdb:
            for acc_id, email in (("acc_a", "a@example.com"), ("acc_b", "b@example.com")):
                sdb.add_account(Account(id=acc_id, email=email, name=email,
                                        extras={"sync_root": str(self.config_dir / acc_id)}))

    def test_the_removed_export_option_and_conflict_resolution_commands_are_unknown(self) -> None:
        # Built from parts, so that a search for the old names finds no code left behind.
        self._two_accounts()
        for args in (["export" + "-option"], ["export" + "-option", "pdf", "-a", "a@example.com"]):
            res = self._invoke(args)
            self.assertEqual(res.exit_code, 2, res.output)
            self.assertIn("No such command", res.output)
        res = self._invoke(["conflict", "resol" + "ution", "-a", "a@example.com"])
        self.assertEqual(res.exit_code, 2, res.output)
        self.assertIn("No such command", res.output)
        client = IPCClient(socket_path=self.sock_path, config_dir=self.config_dir)
        try:
            for name in ("get_export" + "_option", "set_export" + "_option", "get_conflict" + "_resolution",
                         "set_conflict" + "_resolution"):
                with self.assertRaisesRegex(NotImplementedError, "not supported while the daemon is stopped"):
                    client.send_command(name, account_id="acc_a")
        finally:
            client.close()

    def test_installed_cli_subprocess_binary(self) -> None:
        script = Path(sys.executable).with_name("yagds")
        res = subprocess.run([script, "--help"], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("yagds", res.stdout.lower())

    def test_module_invocation(self) -> None:
        res = subprocess.run(
            [sys.executable, "-m", "yagds", "--help"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.assertEqual(res.returncode, 0)
        self.assertIn("yagds", res.stdout.lower())


class TestDaemonNotAnswering(unittest.TestCase):
    """Seen against real Drive: a daemon that takes a command and does not answer in
    time, or drops the connection, is one clear line on stderr and a
    non-zero exit for every CLI command, never a traceback."""

    def _serve(self, mode: str) -> Path:
        import socket
        import threading

        d = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        sock_path = d / "d.sock"
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(str(sock_path))
        srv.listen(16)
        held: List[Any] = []

        def run() -> None:
            while True:
                try:
                    conn, _ = srv.accept()
                except OSError:
                    return
                if mode == "drop":
                    conn.settimeout(0.2)
                    try:
                        conn.recv(4096)
                    except OSError:
                        pass
                    conn.close()
                else:
                    held.append(conn)  # read nothing, answer nothing (but answer a bare connect probe)

        listener = threading.Thread(target=run)
        listener.start()

        def close() -> None:
            srv.shutdown(socket.SHUT_RDWR)
            listener.join()
            srv.close()
            for c in held:
                c.close()
        self.addCleanup(close)
        self.dir = d
        return sock_path

    def _cli(self, sock_path: Path, *args: str) -> "subprocess.CompletedProcess[str]":
        env = dict(os.environ, YAGDS_IPC_TIMEOUT="1", HOME=str(self.dir), XDG_CONFIG_HOME=str(self.dir / "c"),
                   XDG_DATA_HOME=str(self.dir / "d"), XDG_RUNTIME_DIR=str(self.dir))
        env["YAGDS_CONFIG_DIR"] = str(self.dir / "cfg")
        return subprocess.run([sys.executable, "-m", "yagds", "--socket-path", str(sock_path), *args],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env, timeout=60)

    def test_timeout_and_dropped_connection_are_one_line(self) -> None:
        for mode, text in (("silent", "the yagds daemon did not answer within 1 s; it may be busy, try again"),
                           ("drop", "the yagds daemon closed the connection without answering")):
            sock_path = self._serve(mode)
            for args in (["status"], ["error", "list"], ["conflict", "list"], ["sync-now"], ["account", "list"]):
                res = self._cli(sock_path, *args)
                with self.subTest(mode=mode, args=args):
                    self.assertNotEqual(res.returncode, 0, res.stdout)
                    self.assertNotIn("Traceback", res.stderr + res.stdout)
                    self.assertIn(text, res.stderr)
                    self.assertEqual(len(res.stderr.strip().splitlines()), 1, res.stderr)


class TestErrorText(unittest.TestCase):
    def test_only_the_quotes_that_wrap_the_whole_message_are_removed(self) -> None:
        from yagds.app.cli import _error_text
        self.assertEqual(_error_text("Unknown setting 'x'"), "Unknown setting 'x'")
        self.assertEqual(_error_text(KeyError("Account 'a' not found")), "Account 'a' not found")
        self.assertEqual(_error_text("'quoted whole'"), "quoted whole")


if __name__ == "__main__":
    unittest.main()
