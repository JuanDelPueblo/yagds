"""Account setup, socket startup and CLI behavior with a stopped daemon."""

import asyncio
import socket
import tempfile
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from click.testing import CliRunner

from yagds.app import headless
from yagds.app.cli import main
from yagds.app.ipc import DaemonIPCServer, IPCClient, is_socket_active
from yagds.core.config import get_account_db_path, get_socket_path
from yagds.core.db import AccountSyncDB, SettingsDB
from yagds.core.models import Account, ConflictCase, ConflictRecord, ErrorNotice, FSFlag, FSItem, SyncFlag
from yagds.drive.auth import AuthManager
from yagds.sync.engine import SyncEngine


def invoke(directory, *args, user_input=None):
    return CliRunner().invoke(main, ["--config-dir", str(directory), *args], input=user_input)


def test_socket_startup(monkeypatch):
    async def check(directory, settings):
        path = directory / "daemon.sock"
        target = directory / "target"
        target.write_text("data")
        path.symlink_to(target)
        monkeypatch.setenv("YAGDS_SOCKET_PATH", str(path))
        assert get_socket_path() == get_socket_path(path) == path
        for entry in (path, target):
            server = DaemonIPCServer(config_dir=directory, socket_path=entry, settings_db=settings)
            with pytest.raises(RuntimeError, match="not a socket"):
                await server.start()
            await server.stop()
            assert target.read_text() == "data"
            assert path.is_symlink()

        path.unlink()
        with socket.socket(socket.AF_UNIX) as stale:
            stale.bind(str(path))
        running = DaemonIPCServer(config_dir=directory, settings_db=settings)
        await running.start()
        try:
            other = DaemonIPCServer(config_dir=directory, settings_db=settings)
            with pytest.raises(RuntimeError, match="already in use"):
                await other.start()
            await other.stop()
            assert is_socket_active(path)
            path.chmod(0)
            with pytest.raises(RuntimeError, match="already in use"):
                await other.start()
            path.chmod(0o600)
            assert is_socket_active(path)
        finally:
            await running.stop()
        assert not path.exists()

    # Unix socket paths have a short length limit.
    with tempfile.TemporaryDirectory() as tmp, SettingsDB(Path(tmp) / "settings.db") as db:
        asyncio.run(check(Path(tmp), db))


@pytest.mark.parametrize("browser", [True, False])
def test_offline_login(tmp_path, monkeypatch, browser):
    identity = {"sub": "first", "email": "first@example.test"}
    tokens = {"access_token": "token", "refresh_token": "refresh"}
    monkeypatch.setattr("yagds.drive.auth._http_request", lambda *a, **kw: identity)
    if browser:
        def login(manager, **kwargs):
            return manager._finish_login_flow(tokens, "oauth2", store_new=kwargs["store_new"])
        monkeypatch.setattr(AuthManager, "login_with_browser", login)
        options = ["--browser"]
    else:
        key = tmp_path / "key.json"
        key.write_text('{"client_email":"first@example.test","private_key":"test"}')
        monkeypatch.setattr(AuthManager, "_exchange_jwt_for_service_account", lambda *a, **kw: tokens)
        options = ["--service-account", str(key)]

    path = get_account_db_path("first", tmp_path)
    path.write_bytes(b"stale")
    result = invoke(tmp_path, "account", "add", *options)
    assert result.exit_code == 0 and "successfully added" in result.output
    assert not path.exists()
    with AccountSyncDB("first", path) as db:
        db.set_sync_pref("saved", True)

    tokens["access_token"] = "refreshed"
    result = invoke(tmp_path, "account", "add", *options)
    assert result.exit_code == 0 and "already being synced" in result.output
    identity.update(sub="second", email="second@example.test")
    tokens["access_token"] = "rejected"
    result = invoke(tmp_path, "account", "add", *options)
    assert result.exit_code == 1 and "one account" in result.output
    with SettingsDB(tmp_path / "settings.db") as db:
        assert [a.id for a in db.list_accounts()] == ["first"]
        assert db.get_account("first").extras["access_token"] == "refreshed"
    with AccountSyncDB("first", path) as db:
        assert db.get_sync_pref("saved") is True


def test_symlink_preference_survives_restart(tmp_path):
    account = Account("a", email="a@example.test")
    link = tmp_path / "symlink"
    link.symlink_to(tmp_path / "missing")

    async def check(first):
        engine = SyncEngine(config_dir=tmp_path)
        if first:
            engine.settings_db.add_account(account)
        ctx = engine.add_account_context(account, client=MagicMock())
        try:
            if first:
                assert ctx.ignore_matcher.is_ignored(link)
                notice, = ctx.db.list_notices()
                assert notice.error_type == "SYMLINK_NOT_SUPPORTED"
                ctx.db.add_notice(ErrorNotice(notice_id="guard", error_type="MISSING_ORIGIN"))
                await headless.choose_notice_option(engine, engine.settings_db, tmp_path, notice.notice_id,
                                                    "DISMISS_AND_DONT_SHOW_AGAIN")
            assert ctx.ignore_matcher.is_ignored(link)
            assert [n.notice_id for n in ctx.db.list_notices()] == ["guard"]
        finally:
            await engine.stop()

    asyncio.run(check(True))
    asyncio.run(check(False))


def test_offline_status_and_notices(tmp_path):
    with SettingsDB(tmp_path / "settings.db") as settings:
        settings.add_account(Account("a", email="a@example.test"))
    with AccountSyncDB("a", get_account_db_path("a", tmp_path)) as db:
        top = db.add_node(-1, SyncFlag.SYNCED | SyncFlag.EXT)
        db.add_synced_item(top, fs_item=FSItem(top, str(tmp_path), fs_type="D", fs_flags=FSFlag.TOP))
        db.add_conflict(ConflictRecord(top, ConflictCase.LOCAL_EDIT_CLOUD_EDIT))
        for name, options in (("info", []), ("first", ["DISMISS"]), ("second", ["DISMISS", "RETRY"])):
            db.add_notice(ErrorNotice(notice_id=name, error_type="SYNC_ERROR", options=options))
        assert invoke(tmp_path, "status", str(tmp_path)).output.strip() == "ERROR"
        assert f"conflict:{top}" in invoke(tmp_path, "conflict", "list").output
        for choice in ("0\n", "1\n", "2\n0\n"):
            result = invoke(tmp_path, "error", "list", "-i", user_input=choice)
            assert result.exit_code == 0, result.output
            if choice == "1\n":
                assert "No actions available" in result.output
            assert len(db.list_notices()) == 3
        result = invoke(tmp_path, "error", "list", "-i", user_input="2\n1\n")
        assert "2. [first]" in result.output and result.exit_code == 0
        assert db.get_notice("first") is None
        assert db.get_notice("second") is not None
        for args in (("error", "choose", "second", "RETRY"), ("error", "retry-all"),
                     ("conflict", "resolve", str(top), "KEEP_LOCAL")):
            result = invoke(tmp_path, *args)
            assert result.exit_code == 1 and "start" in result.output.lower()
        assert invoke(tmp_path, "error", "dismiss-all").exit_code == 0
        assert [n.notice_id for n in db.list_notices()] == ["info"]
        assert db.get_conflict(top) is not None


@pytest.mark.parametrize("failed", ["get_accounts", "get_account_info"])
def test_account_lookup_error(tmp_path, monkeypatch, failed):
    def reply(client, command, **kwargs):
        if command == failed:
            return {"status": "error", "error": "lookup failed"}
        return [{"id": "a", "email": "a@example.test"}]

    monkeypatch.setattr(IPCClient, "send_command", reply)
    monkeypatch.setattr(IPCClient, "is_daemon_running", lambda self: True)
    result = invoke(tmp_path, "account", "info")
    assert result.exit_code == 1
    assert result.output.strip() == "Error: lookup failed"
