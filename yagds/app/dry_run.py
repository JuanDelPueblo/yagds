"""Build a preview from the YAML configuration and two independent trees.

The saved tree supplies the last sync and the fresh tree resolves today's
Drive names, including moves and duplicate names. Both are in memory.
Never boot either context or dispatch the updates from the listing.
"""

from __future__ import annotations

import fcntl
import json
import sys
import time
from contextlib import contextmanager
from pathlib import Path

from ..core.config import get_account_db_path, get_settings_db_path
from ..core.db import AccountSyncDB, SettingsDB
from ..core.yaml_config import load_config
from ..drive.auth import AuthManager
from ..drive.client import FILE_FIELDS, GDClient, NotFoundError
from ..drive.poller import process_resources
from ..sync.context import AccountSyncContext
from ..sync.mapped_listing import MappedListing
from ..sync.preview import Preview, mapped_moves
from .daemon import LOCK_FILE_NAME
from .headless import resolve_account


@contextmanager
def stopped(config: Path):
    """Use the existing daemon lock without creating or changing its mode."""
    path = config / LOCK_FILE_NAME
    try:
        lock = path.open("rb")
    except FileNotFoundError:
        # Before the first run the daemon has never created this lock.
        yield
        if path.exists():
            raise ValueError("yagds started during the preview. Stop it and try again.")
        return
    with lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("Stop the running yagds service before previewing a sync.") from exc
        yield


class MetadataClient(GDClient):
    """Only allow Drive metadata reads. OAuth refresh uses the settings snapshot."""

    async def _request(self, method, url, **kwargs):
        if method != "GET" or kwargs.get("stream") or (kwargs.get("params") or {}).get("alt") == "media":
            raise RuntimeError("Dry run refused a transfer or write.")
        kwargs.setdefault("max_net_retries", 2)
        return await super()._request(method, url, **kwargs)

    async def list_files(self, **kwargs):
        page = await super().list_files(fields=f"incompleteSearch,nextPageToken,files({FILE_FIELDS})", **kwargs)
        if page.get("incompleteSearch") or "files" not in page or any(not f.get("id") for f in page["files"]):
            raise ValueError("Drive returned an incomplete listing. Run the preview again.")
        return page


class Progress:
    """Limit terminal updates and emit one summary per phase in logs."""

    def __init__(self):
        self.terminal = sys.stderr.isatty()
        self.last = 0
        self.count = 0

    def show(self, message, *, finish=False):
        now = time.monotonic()
        if not finish and (not self.terminal or now - self.last < 0.2):
            return
        self.last = 0 if finish else now
        prefix = "\r\033[K" if self.terminal else ""
        print(prefix + message, file=sys.stderr, end="\n" if finish else "", flush=True)

    def listed(self, count):
        self.count += count
        self.show(f"Listing Drive ({self.count} items)")

    def comparing(self, folder, count, *, finish=False):
        self.show(f"Comparing {_display(folder)} ({count} files checked)", finish=finish)


async def _list_drive(current, saved, cfg, paths, progress):
    progress.listed(0)
    await current.setup_bases()
    listing = MappedListing(current, progress.listed)
    files = await listing.list(cfg.folders, paths)
    if not listing.trusted:
        raise ValueError("Drive changed during the listing. Run the preview again.")
    selected = {fid for name, fid in listing.roots.items() if not paths or name in paths}
    tracked = set()
    for top in saved.ext_tops():
        if saved.cloud_id_of(top) in selected:
            tracked.update(saved.db.get_subtree_cl_ids(top))
    moved = []
    missing = {}
    # An omission from a listing cannot establish a deletion.
    for nid, parent in saved.db.list_synced_nodes():
        fid = saved.cloud_id_of(nid)
        if fid not in files:
            if fid not in tracked:
                continue
            try:
                f = await current.client.get_file(fid)
            except NotFoundError:
                missing[fid] = None
                continue
            if f.get("trashed"):
                missing[fid] = f
                continue
            for parent_id in f.get("parents", []):
                await listing.ancestry(parent_id, files)
            files[fid] = f
        if saved.cloud_id_of(parent) not in files[fid].get("parents", []):
            moved.append(nid)
    process_resources(current.db, files.values())
    progress.show(f"Listed Drive ({sum(map(len, listing.folders.values()))} items)", finish=True)
    return moved, missing


def totals(items):
    counts = dict.fromkeys(("upload", "download", "move", "trash", "conflict", "equal", "blocked",
                            "create", "copy", "upload_bytes", "download_bytes"), 0)
    for item in items:
        action = item["action"]
        counts[action] += 1
        if action in ("upload", "download"):
            counts[action + "_bytes"] += item["size"] or 0
    return counts


async def dry_run(config: Path, account: str | None, paths: tuple[str, ...], to: str | None):
    cfg = load_config(config)
    if to is not None:
        if len(paths) != 1:
            raise ValueError("Give one Drive folder with --to.")
        cfg.folders = {paths[0]: Path(to).expanduser().absolute()}
    for name in paths:
        if name not in cfg.folders:
            raise ValueError(f"Choose a remote folder from config.yaml or give a local path with --to for {name}.")
    if not cfg.folders:
        raise ValueError("Add a folder to config.yaml or give a Drive folder and --to.")
    path = get_settings_db_path(config)
    if not path.is_file():
        raise ValueError("Add an account before running a preview.")
    with stopped(config), SettingsDB(path, in_memory=True) as settings:
        acc = resolve_account(settings, account)
        auth = AuthManager(config_dir=config, settings_db=settings)
        client = MetadataClient(auth_manager=auth, account_id=acc.id)
        db_path = get_account_db_path(acc.id, config)
        try:
            with (AccountSyncDB(acc.id, db_path if db_path.exists() else None, in_memory=True) as saved_db,
                  AccountSyncDB(acc.id, in_memory=True) as current_db):
                saved = AccountSyncContext(acc, client, saved_db)
                current = AccountSyncContext(acc, client, current_db)
                client.on_auth_failure = None
                saved.ignore_matcher.update_rules("\n".join(cfg.ignore))
                saved.ignore_matcher.bases = lambda: list(cfg.folders.values())
                progress = Progress()
                moved, missing = await _list_drive(current, saved, cfg, paths, progress)
                tops = {name: current.resolve_drive_folder(name) for name in cfg.folders}
                # The daemon keys mappings by node. A path and an id can
                # refer to the same folder, in which case the last entry wins.
                selected = {node: name for name, node in tops.items() if node is not None}
                moves = mapped_moves(saved, current, moved, selected, cfg, paths)
                folders = []
                for remote, local in cfg.folders.items():
                    if paths and remote not in paths:
                        continue
                    mode = cfg.folder_mode(remote)
                    preview = Preview(saved, current, remote, local, mode, moves, missing, progress)
                    top = tops[remote]
                    if top is not None and selected[top] != remote:
                        preview.add("blocked", ".", f"Drive folder also mapped as {selected[top]}", folder=True)
                        items = preview.items
                    else:
                        progress.comparing(remote, 0)
                        items = await preview.compare(top)
                        progress.comparing(remote, len(preview.hashes), finish=True)
                    folders.append(dict(remote=remote, local=str(local), mode=mode, items=items, totals=totals(items)))
                return {"account": acc.email, "folders": folders,
                        "totals": totals(i for f in folders for i in f["items"])}
        finally:
            await client._transport.aclose()


def _summary(counts):
    fields = []
    for action, count in counts.items():
        if action.endswith("_bytes") or (not count and action in ("create", "copy", "blocked")):
            continue
        size = f" ({counts[action + '_bytes']} bytes)" if action in ("upload", "download") else ""
        fields.append(f"{action.capitalize()} {count}{size}")
    return "   ".join(fields)


def _display(value: str) -> str:
    # A filename can include a newline or a terminal escape sequence.
    return value if value.isprintable() else json.dumps(value)


def render(report, show_equal):
    lines = [f"Dry run for {_display(report['account'])}"]
    for folder in report["folders"]:
        lines.extend(["", f"{_display(folder['remote'])} ({folder['mode']})", _display(folder["local"])])
        for item in folder["items"]:
            action = item["action"]
            if action == "equal" and not show_equal:
                continue
            label = action.upper()
            if item["side"] and action not in ("upload", "download"):
                label += " " + item["side"].upper()
            path = item["path"]
            if "source_remote" in item:
                path = f"{item['source_remote']}/{path} to {item['destination_remote']}/{item['destination']}"
            elif item["destination"]:
                path += " to " + item["destination"]
            path = _display(path)
            if action in ("upload", "download") and item["size"] is not None:
                path += f" ({item['size']} bytes)"
            if action in ("blocked", "conflict"):
                path += f" ({_display(item['reason'])})"
            lines.append(f"  {label:15} {path}")
        lines.append(_summary(folder["totals"]))
    if len(report["folders"]) > 1:
        lines.extend(["", "Total", _summary(report["totals"])])
    return "\n".join(lines)
