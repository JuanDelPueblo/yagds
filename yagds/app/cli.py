from __future__ import annotations

import asyncio
from datetime import datetime
import json
import logging
import os
from pathlib import Path
import re
import signal
import sys
import time
from typing import Any, Dict, List, Optional

import click

from ..drive.auth import AuthError, AuthManager
from ..core.config import (
    TestModeViolation,
    get_config_dir,
    get_endpoints,
    get_settings_db_path,
    get_socket_path,
    guard_endpoints,
)
from . import daemon as daemon_rt
from ..core.db import SettingsDB
from ..sync.engine import SyncEngine
from . import headless
from .ipc import DaemonIPCServer, DaemonNotAnswering, IPCClient, format_bytes_speed

logger = logging.getLogger("yagds.app.cli")


def _output(ctx: click.Context, data: Any, text_fallback: Optional[str] = None) -> None:
    """Helper to emit either formatted JSON or plain human-readable text."""
    if ctx.obj.get("json"):
        click.echo(json.dumps(data, indent=2, default=str))
    elif text_fallback is not None:
        click.echo(text_fallback)


NOT_RUNNING = "yagds doesn't seem to be running. Start it first."
DAEMON_ONLY = ("sync_now", "retry_all")


def _error_text(message: Any) -> str:
    """An error message for the user. The text of a KeyError arrives
    wrapped in one pair of quotes; take that pair off, and no other quote."""
    text = str(message).strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in "'\"":
        text = text[1:-1]
    return text


def _call(client: IPCClient, command: str, **kwargs: Any) -> Any:
    """Run a command on the daemon (or offline, for the commands that work
    without one) and turn an error reply into a CLI error (exit 1)."""
    if command in DAEMON_ONLY and not client.is_daemon_running():
        raise click.ClickException(NOT_RUNNING)
    try:
        res = client.send_command(command, **kwargs)
    except click.ClickException:
        raise
    except Exception as exc:
        raise click.ClickException(_error_text(exc)) from exc
    if isinstance(res, dict) and res.get("status") == "error":
        raise click.ClickException(_error_text(res.get("error")))
    return res


def _resolve_account_arg(
    client: IPCClient,
    account_email: Optional[str],
) -> Optional[Dict[str, Any]]:
    """Resolve account dictionary from identifier or return single configured account."""
    accounts = _call(client, "get_accounts") or []
    if not accounts:
        return None
    if account_email:
        for acc in accounts:
            if acc["email"].lower() == account_email.lower() or acc["id"] == account_email:
                return acc
        raise click.ClickException(f"Account '{account_email}' was not found.")
    if len(accounts) == 1:
        return accounts[0]
    return None


# =============================================================================
# CLI Main Group
# =============================================================================

class _MainGroup(click.Group):
    """The top-level group: a daemon that does not answer (timeout,
    dropped connection) is one line on stderr and exit status 1 for every
    command, never a traceback."""

    def invoke(self, ctx: click.Context) -> Any:
        try:
            return super().invoke(ctx)
        except DaemonNotAnswering as exc:
            raise click.ClickException(str(exc)) from exc


@click.group(cls=_MainGroup, invoke_without_command=False)
@click.option(
    "--config-dir",
    "-c",
    type=click.Path(),
    default=None,
    help="Custom configuration directory.",
)
@click.option(
    "--socket-path",
    "-s",
    type=click.Path(),
    default=None,
    help="Custom IPC domain socket path.",
)
@click.option(
    "--json",
    "json_output",
    is_flag=True,
    default=False,
    help="Output results in JSON format.",
)
@click.pass_context
def main(
    ctx: click.Context,
    config_dir: Optional[str],
    socket_path: Optional[str],
    json_output: bool,
) -> None:
    """yagds - Google Drive synchronization CLI and background engine."""
    ctx.ensure_object(dict)
    cfg_dir = get_config_dir(config_dir, create=ctx.invoked_subcommand != "dry-run")
    try:
        guard_endpoints(get_endpoints(cfg_dir))
    except TestModeViolation as exc:
        raise click.ClickException(str(exc))
    sock_path = (
        Path(socket_path).expanduser().absolute()
        if socket_path
        else (cfg_dir / "daemon.sock" if config_dir else get_socket_path())
    )
    ctx.obj["config_dir"] = cfg_dir
    ctx.obj["socket_path"] = sock_path
    ctx.obj["json"] = json_output
    ctx.obj["client"] = IPCClient(socket_path=sock_path, config_dir=cfg_dir)
    ctx.call_on_close(ctx.obj["client"].close)


# =============================================================================
# Version & Completions
# =============================================================================

@main.command("version", help="Show version information.")
@click.pass_context
def version_cmd(ctx: click.Context) -> None:
    from .. import __version__
    if ctx.obj.get("json"):
        click.echo(json.dumps({"version": __version__}))
    else:
        click.echo(f"yagds {__version__}")


@main.command("completions", help="Generate shell auto-completion script.")
@click.argument("shell", type=click.Choice(["bash", "zsh", "fish"], case_sensitive=False))
def completions_cmd(shell: str) -> None:
    from click.shell_completion import get_completion_class

    comp_cls = get_completion_class(shell.lower())
    if comp_cls:
        comp = comp_cls(main, {}, "yagds", "_YAGDS_COMPLETE")
        click.echo(comp.source())
    else:
        click.echo(f"# Auto-completion for shell '{shell}' is not available.", err=True)


async def _run_foreground_daemon(config_dir: Path, socket_path: Path) -> int:
    """Run sync engine and IPC server in the foreground until SIGTERM/SIGINT."""
    from ..core.yaml_config import ConfigError, load_config

    try:
        cfg = load_config(config_dir)
    except ConfigError as exc:
        sys.stderr.write(f"Configuration error: {exc}\n")
        sys.stderr.flush()
        return 1

    endpoints = guard_endpoints(get_endpoints(config_dir))
    runtime = daemon_rt.DaemonRuntime(config_dir, socket_path)
    if not runtime.acquire():
        sys.stderr.write("Another yagds daemon is already running.\n")
        sys.stderr.flush()
        return 1

    settings_db = SettingsDB(get_settings_db_path(config_dir))
    auth_mgr = AuthManager(config_dir=config_dir, settings_db=settings_db, endpoints=endpoints)
    engine = SyncEngine(config_dir=config_dir, settings_db=settings_db, auth_manager=auth_mgr, yaml_config=cfg)

    for acc in settings_db.list_accounts():
        try:
            engine.add_account_context(acc)
        except Exception:
            logger.exception("While loading %s", acc.email)

    server = DaemonIPCServer(engine=engine, config_dir=config_dir, socket_path=socket_path, auth_manager=auth_mgr)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _sig_handler() -> None:
        stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _sig_handler)
        except (NotImplementedError, AttributeError):
            pass

    try:
        try:
            await server.start()
        except (RuntimeError, OSError) as exc:
            logger.error("Cannot listen on %s: %s; exiting without syncing", socket_path, exc)
            return 1
        await engine.start()
        logger.info("Foreground daemon running.")
        await stop_event.wait()
    finally:
        await server.stop()
        await headless.halt_engine(engine)
        await engine.stop()
        logger.info("clean exit")
        runtime.release()
    return 0


@main.command("dry-run", help="Preview a sync with yagds stopped. Give remote names from config.yaml "
              "or omit them to compare all mapped folders. Files and saved sync state remain unchanged.")
@click.argument("paths", nargs=-1, metavar="[REMOTE]...")
@click.option("-a", "--account", help="Account email or id.")
@click.option("--to", type=click.Path(), help="Preview a new local folder for one My Drive folder.")
@click.option("--show-equal", is_flag=True, help="List matching files in text output.")
@click.pass_context
def dry_run_cmd(ctx: click.Context, paths: tuple[str, ...], account: Optional[str],
                to: Optional[str], show_equal: bool) -> None:
    from .dry_run import dry_run, render

    try:
        report = asyncio.run(dry_run(ctx.obj["config_dir"], account, paths, to))
    except Exception as exc:
        message = _error_text(exc)
        if ctx.obj["json"]:
            _output(ctx, {"error": message})
            ctx.exit(1)
        raise click.ClickException(message) from exc
    _output(ctx, report, None if ctx.obj["json"] else render(report, show_equal))


@main.command("run", help="Run the sync daemon in the foreground.")
@click.option("--debug", "debug", type=int, default=0, show_default=True,
              help="Log level: 0 = INFO, 1 or more = DEBUG.")
@click.pass_context
def run_cmd(ctx: click.Context, debug: int) -> None:
    cfg_dir: Path = ctx.obj["config_dir"]
    sock_path: Path = ctx.obj["socket_path"]
    if debug > 0:
        os.environ["YAGDS_LOG_LEVEL"] = "DEBUG"
    try:
        rc = asyncio.run(_run_foreground_daemon(cfg_dir, sock_path))
    except KeyboardInterrupt:
        rc = 0
    if rc:
        sys.exit(rc)


@main.command("sync-now", help="Trigger immediate remote poll and local rescan.")
@click.option("-a", "--account", "account_email", default=None, help="Target account email.")
@click.pass_context
def sync_now_cmd(ctx: click.Context, account_email: Optional[str]) -> None:
    client: IPCClient = ctx.obj["client"]
    res = _call(client, "sync_now", account_id=account_email)
    _output(ctx, res, "Sync poll and local scan triggered.")


# =============================================================================
# Status
# =============================================================================

def _progress_line(item: Dict[str, Any]) -> str:
    """`<filename> - <verb>[ <transferred> of <size> (<pct>%)]`."""
    kind = str(item.get("type") or "")
    verb = "scanning" if kind == "SCAN" else ("removing" if kind == "REMOVE" else kind.lower() + "ing")
    line = f"{item.get('filename')} - {verb}"
    size = int(item.get("size") or 0)
    if size > 0:
        done = int(item.get("transferred_bytes") or 0)
        line += f" {format_bytes_speed(done)} of {format_bytes_speed(size)} ({done * 100 // size}%)"
    return line


def _status_report(client: IPCClient) -> Dict[str, Any]:
    status = _call(client, "get_status") or {}
    accounts = _call(client, "get_accounts") or []
    account_status = {a.get("account_id"): a for a in status.get("accounts", [])}
    for account in accounts:
        details = account_status.get(account.get("id"), {})
        if details.get("state") == "failed" or details.get("startup_error"):
            account["state"] = "failed"
            account["startup_error"] = details.get("startup_error")
    return {
        "accounts": accounts,
        "status": _call(client, "get_app_status"),
        "notice_severities": status.get("notice_severities") or {},
        "progress_items": _call(client, "get_progress_items") or [],
    }


def _render_status_text(report: Dict[str, Any]) -> str:
    """Accounts, the app status (with a hint on ERROR), then what is in
    progress."""
    accounts = report.get("accounts") or []
    if not accounts:
        return "No accounts added yet. See yagds account add --help."
    lines: List[str] = ["Accounts:"]
    lines.extend(
        f"{a.get('email')} (Google Drive, startup failed)" if a.get("state") == "failed"
        else f"{a.get('email')} (Google Drive)"
        for a in accounts
    )
    lines.append("")
    lines.append(f"Sync status: {report.get('status')}")
    sev = report.get("notice_severities") or {}
    if report.get("status") == "ERROR":
        if sev.get("action"):
            lines.append(f"Action needed: {sev['action']} notice(s) or conflict(s) wait for an answer.")
        lines.append("(See yagds error list or yagds conflict list for details.)")
    elif sev.get("info"):
        lines.append(f"{sev['info']} informational notice(s): see yagds error list.")
    items = report.get("progress_items") or []
    if items:
        lines.append("Syncing files:")
        lines.extend(_progress_line(i) for i in items)
    return "\n".join(lines)


@main.command("status", help="Show the sync status; with PATH, the status of that file or folder: SYNCED, "
              "SYNCING, ERROR or UNKNOWN.")
@click.argument("path", required=False, type=click.Path())
@click.option("--watch", "-w", is_flag=True, default=False,
              help="Continuously watch status updates (not with PATH).")
@click.pass_context
def status_cmd(ctx: click.Context, path: Optional[str], watch: bool) -> None:
    client: IPCClient = ctx.obj["client"]

    if path is not None:
        if watch:
            raise click.UsageError("-w watches the sync status, not a PATH: give one or the other.")
        # The bare status of one item; a path yagds does not know is UNKNOWN.
        if path == "":
            # Names no file, as a path that does not exist (not the current folder).
            _output(ctx, {"path": "", "status": "UNKNOWN"}, "UNKNOWN")
            return
        resolved = str(Path(path).expanduser().resolve())
        res = _call(client, "get_file_status", full_path=resolved)
        _output(ctx, {"path": resolved, "status": res}, str(res))
        return

    if watch:
        try:
            while True:
                report = _status_report(client)
                if ctx.obj.get("json"):
                    click.echo(json.dumps(report))
                else:
                    click.clear()
                    click.echo(_render_status_text(report))
                    click.echo("\n(Press Ctrl+C to exit watch mode)")
                time.sleep(1.5)
        except KeyboardInterrupt:
            return

    report = _status_report(client)
    _output(ctx, report, _render_status_text(report))


# =============================================================================
# Account Command Group
# =============================================================================

@main.group("account", help="Manage Google Drive accounts.")
def account_group() -> None:
    pass


@account_group.command("list", help="List registered accounts.")
@click.pass_context
def account_list_cmd(ctx: click.Context) -> None:
    client: IPCClient = ctx.obj["client"]
    accounts = _call(client, "get_accounts") or []

    if ctx.obj.get("json"):
        click.echo(json.dumps(accounts, indent=2))
        return

    if not accounts:
        click.echo("No accounts added yet. See yagds account add --help.")
        return

    click.echo("Configured Accounts:")
    for acc in accounts:
        sync_dir = f" (sync dir: {acc.get('sync_dir')})" if acc.get("sync_dir") else ""
        click.echo(f"  • {acc.get('email')} [{acc.get('id')}]{sync_dir}")


_ADD_REPLY = re.compile(r"^Account (?P<email>.+?) (?:successfully added!|is already being synced\.)$")


@account_group.command("add", help="Add and authorize a Google Drive account.")
@click.option("--path", "path", type=str, default=None,
              help="Local base folder for the account's files.")
@click.option("--auth-code", default=None, help="Authorization code, or the full URL the browser was sent to.")
@click.option("--headless", "headless_flag", is_flag=True, default=False,
              help="Print the login URL on its own line and read the redirect URL (or code) from stdin.")
@click.option("--print-url", is_flag=True, default=False,
              help="Only print a login URL and exit; finish later with --auth-code.")
@click.option("--browser", is_flag=True, default=False,
              help="Log in through a browser on this machine (loopback redirect).")
@click.option("--client-secrets", type=click.Path(exists=True), default=None, help="Google Cloud client_secrets.json.")
@click.option("--service-account", type=click.Path(exists=True), default=None, help="Service account private key JSON.")
@click.option("--unsynced", is_flag=True, default=False,
              help="Start with nothing in My Drive synced (choose items or custom locations afterwards).")
@click.pass_context
def account_add_cmd(
    ctx: click.Context,
    path: Optional[str],
    auth_code: Optional[str],
    headless_flag: bool,
    print_url: bool,
    browser: bool,
    client_secrets: Optional[str],
    service_account: Optional[str],
    unsynced: bool,
) -> None:
    """add_account through the CLI: get_login_url, the user logs in and
    pastes the code (or the URL the browser was sent to), then add_account
    on the daemon (or here, when no daemon runs). Prints the reply."""
    client: IPCClient = ctx.obj["client"]
    cfg_dir: Path = ctx.obj["config_dir"]

    resolved: Optional[str] = None
    if path:
        try:
            resolved = str(Path(path).expanduser().resolve())
        except (OSError, RuntimeError):
            raise click.ClickException(f'Provided path "{path}" is invalid. Please try again.')
    args: Dict[str, Any] = {"path": resolved}
    if unsynced:
        args["unsynced"] = True

    if client_secrets or service_account or browser:
        # Validate the path before opening the browser.
        problem = headless._base_path_error(Path(resolved)) if resolved else None
        if problem:
            click.echo(f"Sorry, an error occurred: {problem}")
            ctx.exit(1)
        # Only the account ID crosses the socket. Register the login here
        # so a refused account never appears in the daemon's settings.
        settings_db = SettingsDB(get_settings_db_path(cfg_dir))
        auth_mgr = AuthManager(config_dir=cfg_dir, settings_db=settings_db)
        try:
            if client_secrets:
                auth_mgr.load_client_secrets(client_secrets)
            if service_account:
                account_obj = auth_mgr.login_with_service_account(service_account, store_new=False)
            else:
                account_obj = auth_mgr.login_with_browser(open_browser=True, store_new=False)
            reply = asyncio.run(headless.finish_login(None, settings_db, cfg_dir, account_obj))
        except AuthError as exc:
            raise click.ClickException(f"Login failed: {exc}")
        finally:
            settings_db.close()
        if _ADD_REPLY.match(reply) and client.is_daemon_running():
            attached = str(_call(client, "add_account", account_id=account_obj.id))
            if not _ADD_REPLY.match(attached):
                reply = attached
    else:
        if not auth_code:
            url = _call(client, "get_login_url")
            if not url:
                raise click.ClickException("No login URL for Google Drive.")
            if print_url:
                _output(ctx, {"url": url}, url)
                return
            if headless_flag:
                click.echo("Visit this URL in a browser to authorize yagds, then paste the URL the browser")
                click.echo("was redirected to (it starts with http://127.0.0.1) or just its code:")
                click.echo(url)
                auth_code = click.prompt("Redirect URL or code")
            else:
                click.echo(f"Enter the following link in your browser and login: {url}")
                auth_code = click.prompt("Please enter the auth code")
        args["auth_code"] = auth_code

        reply = str(_call(client, "add_account", **args))
    m = _ADD_REPLY.match(reply)
    account: Optional[Dict[str, Any]] = None
    if m:
        for acc in _call(client, "get_accounts") or []:
            if acc.get("email") == m.group("email"):
                account = dict(acc)
    if ctx.obj.get("json"):
        click.echo(json.dumps({"success": m is not None, "message": reply, "account": account}, indent=2))
    else:
        click.echo(reply)
    if m is None:
        ctx.exit(1)


@account_group.command("remove", help="Remove an account (its files stay in the cloud and on this computer).")
@click.argument("email_or_id")
@click.option("--yes", "-y", is_flag=True, default=False, help="Do not ask for confirmation.")
@click.pass_context
def account_remove_cmd(ctx: click.Context, email_or_id: str, yes: bool) -> None:
    client: IPCClient = ctx.obj["client"]
    acc = _resolve_account_arg(client, email_or_id)
    if acc is None:
        raise click.ClickException(f"Account '{email_or_id}' was not found.")
    email = acc["email"]
    if not yes:
        click.confirm(
            f"Remove account {email} from yagds? Your files will remain on the cloud and on this computer.",
            abort=True,
        )
    res = _call(client, "remove_account", account_id=acc["id"])
    _output(ctx, res, f"Account {email} removed.")


@account_group.command("info", help="View account details and storage usage.")
@click.argument("email_or_id", required=False, default=None)
@click.pass_context
def account_info_cmd(ctx: click.Context, email_or_id: Optional[str]) -> None:
    client: IPCClient = ctx.obj["client"]
    target_acc = _resolve_account_arg(client, email_or_id)
    if not target_acc:
        raise click.ClickException("No account found. Provide account email or ID.")

    res = _call(client, "get_account_info", account_id=target_acc["id"])
    if ctx.obj.get("json"):
        click.echo(json.dumps(res, indent=2))
        return

    click.echo(f"Account: {res.get('email')} ({res.get('name', 'Google User')})")
    click.echo(f"Account ID: {res.get('id')}")
    click.echo(f"Sync Directory: {res.get('sync_dir', 'None')}")

    quota = res.get("quota_info") or {}
    # The daemon stores "used_bytes"; a login that no daemon has refreshed
    # yet stores "usage_bytes". A limit of -1 or None means no limit.
    used = quota.get("used_bytes", quota.get("usage_bytes"))
    total = quota.get("limit_bytes")
    if used is not None and total and total > 0:
        pct = (used / total) * 100.0
        click.echo(f"Storage: {format_bytes_speed(used)} of {format_bytes_speed(total)} ({pct:.1f}% used)")
    elif used is not None:
        click.echo(f"Storage: {format_bytes_speed(used)} used (no limit)")

    click.echo(f"Active Conflicts: {res.get('conflicts_count', 0)}")
    click.echo(f"Active Errors: {res.get('errors_count', 0)}")


@main.group("conflict", help="Manage and resolve synchronization conflicts.")
def conflict_group() -> None:
    pass


def _options_text(options: List[Dict[str, Any]]) -> str:
    return ", ".join(f"{o.get('id')} ({o.get('text')})" for o in options)


def _interactive(flag: bool) -> bool:
    """Prompt when asked to (-i), or when stdin is a terminal."""
    if flag:
        return True
    try:
        return sys.stdin.isatty()
    except (AttributeError, ValueError):
        return False


def _choose_interactively(client: IPCClient, items: List[Dict[str, Any]], what: str) -> None:
    """Prompt for a notice to resolve. Pick an
    item (0 quits), then one of its options (0 cancels); the option is sent
    with choose_notice_option by the item's id and the option's name."""
    n = click.prompt(f"Choose {what} to resolve (1 - {len(items)}, 0 to quit)",
                     type=click.IntRange(0, len(items)))
    if n == 0:
        return
    item = items[n - 1]
    options = item.get("options") or []
    if not options:
        click.echo("No actions available for this notice.")
        return
    for i, o in enumerate(options, 1):
        click.echo(f"{i}. {o.get('text') or o.get('id')}")
    k = click.prompt(f"Choose an option (1 - {len(options)}, 0 to cancel)", type=click.IntRange(0, len(options)))
    if k == 0:
        return
    option = options[k - 1]
    _call(client, "choose_notice_option", notice_id=item.get("id"), option_id=option.get("id"),
          account_id=item.get("account_id"))
    click.echo(f"Chose {option.get('id')} for {item.get('id')}.")


@conflict_group.command("list", help="List the conflicts waiting for a decision; with -i (or on a terminal) "
                        "choose one and an option.")
@click.option("-a", "--account", "account_email", default=None)
@click.option("-i", "--interactive", "interactive", is_flag=True, default=False,
              help="Prompt for a conflict and an option.")
@click.pass_context
def conflict_list_cmd(ctx: click.Context, account_email: Optional[str], interactive: bool) -> None:
    client: IPCClient = ctx.obj["client"]
    acc = _resolve_account_arg(client, account_email)
    conflicts = _call(client, "get_conflicts", account_id=acc["id"] if acc else account_email) or []

    if ctx.obj.get("json"):
        click.echo(json.dumps(conflicts, indent=2))
        return

    if not conflicts:
        click.echo("No conflicts.")
        return

    for i, c in enumerate(conflicts, 1):
        path = c.get("path") or c.get("cloud_path") or f"Node {c.get('node_id')}"
        click.echo(f"{i}. [{c.get('id')}] {path} ({c.get('conflict_case')})")
        if c.get("message"):
            click.echo(f"   {c['message']}")
        click.echo(f"   Options: {_options_text(c.get('options') or [])}")
    if _interactive(interactive):
        _choose_interactively(client, conflicts, "a conflict")
        return
    click.echo("Resolve one with: yagds conflict resolve ID OPTION")


@conflict_group.command("resolve", help="Resolve a conflict: ID from 'conflict list' (or its node id) and an "
                                         "option it offers.")
@click.argument("conflict_id")
@click.argument("option")
@click.option("-a", "--account", "account_email", default=None)
@click.pass_context
def conflict_resolve_cmd(ctx: click.Context, conflict_id: str, option: str, account_email: Optional[str]) -> None:
    choice = option.strip().upper()
    if not choice:
        raise click.UsageError("Give the option to choose (see 'yagds conflict list').")
    client: IPCClient = ctx.obj["client"]
    acc = _resolve_account_arg(client, account_email)
    notice_id = conflict_id if conflict_id.startswith("conflict:") else f"conflict:{conflict_id}"
    res = _call(client, "choose_notice_option", notice_id=notice_id, option_id=choice,
                account_id=acc["id"] if acc else account_email)
    _output(ctx, res, f"Conflict {conflict_id} resolved with {choice}.")


# =============================================================================
# Error Command Group
# =============================================================================

@main.group("error", help="Manage and resolve sync errors.")
def error_group() -> None:
    pass


@error_group.command("list", help="List the errors and actions waiting for a choice; with -i (or on a "
                     "terminal) choose one and an option.")
@click.option("-a", "--account", "account_email", default=None)
@click.option("-i", "--interactive", "interactive", is_flag=True, default=False,
              help="Prompt for a notice and an option.")
@click.pass_context
def error_list_cmd(ctx: click.Context, account_email: Optional[str], interactive: bool) -> None:
    client: IPCClient = ctx.obj["client"]
    acc = _resolve_account_arg(client, account_email)
    notices = _call(client, "get_notices", account_id=acc["id"] if acc else account_email) or {}
    ordered = list(notices.get("ACTION", [])) + list(notices.get("ERROR", []))

    if ctx.obj.get("json"):
        click.echo(json.dumps(notices, indent=2))
        return

    if not ordered:
        click.echo("No errors or actions required.")
        return

    for i, n in enumerate(ordered, 1):
        where = f" ({n['path']})" if n.get("path") else ""
        sev = f" ({n['severity']})" if n.get("severity") else ""
        click.echo(f"{i}. [{n.get('id')}] {n.get('type')} {n.get('error_type')}{sev}: {n.get('message')}{where}")
        if n.get("options"):
            click.echo(f"   Options: {_options_text(n.get('options') or [])}")
    choosable = any(n.get("options") for n in ordered)
    if _interactive(interactive) and choosable:
        _choose_interactively(client, ordered, "an error")
        return
    if choosable:
        click.echo("Choose an option with: yagds error choose ID OPTION")


@error_group.command("choose", help="Choose one of a notice's options (ID and option from 'error list').")
@click.argument("notice_id")
@click.argument("option")
@click.option("-a", "--account", "account_email", default=None)
@click.pass_context
def error_choose_cmd(ctx: click.Context, notice_id: str, option: str, account_email: Optional[str]) -> None:
    client: IPCClient = ctx.obj["client"]
    acc = _resolve_account_arg(client, account_email) if account_email else None
    res = _call(client, "choose_notice_option", notice_id=notice_id, option_id=option.upper(),
                account_id=acc["id"] if acc else None)
    _output(ctx, res, f"Chose {option.upper()} for {notice_id}.")


@error_group.command("retry-all", help="Choose Retry on every notice that offers it.")
@click.option("-a", "--account", "account_email", default=None)
@click.pass_context
def error_retry_all_cmd(ctx: click.Context, account_email: Optional[str]) -> None:
    client: IPCClient = ctx.obj["client"]
    acc = _resolve_account_arg(client, account_email) if account_email else None
    res = _call(client, "retry_all", account_id=acc["id"] if acc else None)
    _output(ctx, res, "Retrying every notice that offers Retry.")


@error_group.command("dismiss-all", help="Choose Dismiss on every notice that offers it, except the base-folder "
                                         "notices and the notices of work that failed and is retried (permission, "
                                         "space, invalid file name): those need a choice of their own.")
@click.option("-a", "--account", "account_email", default=None)
@click.pass_context
def error_dismiss_all_cmd(ctx: click.Context, account_email: Optional[str]) -> None:
    client: IPCClient = ctx.obj["client"]
    acc = _resolve_account_arg(client, account_email) if account_email else None
    res = _call(client, "dismiss_all", account_id=acc["id"] if acc else None)
    _output(ctx, res, "Dismissed every notice that offers Dismiss.")


# =============================================================================
# Activity Feed Command
# =============================================================================

@main.command("activity", help="View recent file sync activities.")
@click.option("--limit", "-n", type=int, default=50, help="Number of records to show.")
@click.option("--follow", "-f", is_flag=True, default=False, help="Stream activities in real-time.")
@click.option("-a", "--account", "account_email", default=None)
@click.pass_context
def activity_cmd(ctx: click.Context, limit: int, follow: bool, account_email: Optional[str]) -> None:
    client: IPCClient = ctx.obj["client"]
    acc = _resolve_account_arg(client, account_email)

    if follow:
        # New activity records as they are written (the daemon's activity
        # feed, read every half second); stops when the daemon stops.
        if not client.is_daemon_running():
            raise click.ClickException(NOT_RUNNING)
        seen: set = {a.get("id") for a in (_call(client, "get_activities", account_id=acc["id"] if acc else None,
                                                 limit=limit) or [])}
        click.echo("Following new activity (Ctrl+C to stop).")
        sys.stdout.flush()
        try:
            while client.is_daemon_running():
                acts = _call(client, "get_activities", account_id=acc["id"] if acc else None, limit=limit) or []
                for a in reversed(acts):
                    if a.get("id") in seen:
                        continue
                    seen.add(a.get("id"))
                    ts = datetime.fromtimestamp(a.get("generated_at") or time.time()).strftime("%H:%M:%S")
                    click.echo(f"[{ts}] {a.get('action')}")
                sys.stdout.flush()
                time.sleep(0.5)
        except (KeyboardInterrupt, click.ClickException):
            return
        return

    acts = _call(
        client,
        "get_activities",
        account_id=acc["id"] if acc else None,
        limit=limit,
    ) or []

    if ctx.obj.get("json"):
        click.echo(json.dumps(acts, indent=2))
        return

    if not acts:
        click.echo("No recent activity records.")
        return

    click.echo(f"Recent Activities ({len(acts)}):")
    for a in acts:
        t_str = a.get("formatted_time", "")
        action = a.get("action", "")
        click.echo(f"  [{t_str}] {action}")
