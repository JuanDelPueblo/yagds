"""Helpers for end-to-end tests: snapshot a local tree and the fake drive's
tree in one comparable shape, diff them, and poll for convergence.

A snapshot maps a POSIX relative path to an entry:

    {"type": "folder"}
    {"type": "file", "size": 12, "md5": "...", "mtime": 1700000000.123}

Google Docs types appear in the remote snapshot as {"type": "google"};
how they map to local files is a policy the sync engine decides, so
compare_trees() ignores them unless told otherwise.
"""

from __future__ import annotations

import collections
import fnmatch
import hashlib
import os
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional

Snapshot = Dict[str, Dict[str, object]]


class TreeChanged(Exception):
    """The local tree changed while it was being snapshotted (an entry was
    listed and then vanished or changed type before it could be read).
    Pollers treat this as 'not converged yet'."""


# Download temp files the engine writes next to their target.
DEFAULT_IGNORE_GLOBS = (".~*.yagdsdl",)


def snapshot_local(root: Path, ignore: Iterable[str] = (), with_mtime: bool = True,
                   ignore_globs: Iterable[str] = DEFAULT_IGNORE_GLOBS) -> Snapshot:
    """Walk `root` (not following symlinks) and return its snapshot.

    `ignore` holds path prefixes or exact names (any component) to skip,
    e.g. the engine's own temp-file or metadata directories; `ignore_globs`
    are fnmatch patterns matched against each name."""
    root = Path(root)
    ignore = tuple(ignore)
    globs = tuple(ignore_globs)
    out: Snapshot = {}

    def skipped(rel: str) -> bool:
        parts = rel.split("/")
        if any(fnmatch.fnmatch(parts[-1], g) for g in globs):
            return True
        return any(rel == i or rel.startswith(i.rstrip("/") + "/") or i in parts for i in ignore)

    if not root.is_dir():
        return out

    def walk_error(err: OSError) -> None:
        raise TreeChanged(str(err)) from err

    for dirpath, dirnames, filenames in os.walk(root, onerror=walk_error):
        dirnames.sort()
        base = Path(dirpath)
        for d in list(dirnames):
            rel = (base / d).relative_to(root).as_posix()
            if skipped(rel):
                dirnames.remove(d)
                continue
            out[rel] = {"type": "folder"}
        for name in sorted(filenames):
            p = base / name
            rel = p.relative_to(root).as_posix()
            if skipped(rel):
                continue
            try:
                if p.is_symlink():
                    out[rel] = {"type": "symlink", "target": os.readlink(p)}
                    continue
                data = p.read_bytes()
                entry: Dict[str, object] = {"type": "file", "size": len(data),
                                            "md5": hashlib.md5(data).hexdigest()}
                if with_mtime:
                    entry["mtime"] = p.stat().st_mtime
            except (FileNotFoundError, NotADirectoryError, IsADirectoryError) as err:
                raise TreeChanged(str(err)) from err
            out[rel] = entry
    return out


def snapshot_remote(fake, email: str, top: str = "root", include_trashed: bool = False) -> Snapshot:
    """Snapshot the fake drive as `email` sees it under `top` (an id or "root").

    Duplicate names in one folder show up as "name [dup:<id>]" so they can
    never collapse into one entry."""
    out: Snapshot = {}
    for path, info in fake.tree(email, top, include_trashed).items():
        t = info["type"]
        if t == "file":
            out[path] = {"type": "file", "size": info["size"], "md5": info["md5"], "mtime": info["modifiedTime"]}
        else:
            out[path] = {"type": t}
    return out


@dataclass
class TreeDiff:
    only_local: List[str] = field(default_factory=list)
    only_remote: List[str] = field(default_factory=list)
    different: Dict[str, tuple] = field(default_factory=dict)

    @property
    def empty(self) -> bool:
        return not (self.only_local or self.only_remote or self.different)

    def __str__(self) -> str:
        lines = []
        for p in self.only_local:
            lines.append(f"  only local:  {p}")
        for p in self.only_remote:
            lines.append(f"  only remote: {p}")
        for p, (a, b) in self.different.items():
            lines.append(f"  differs:     {p}\n      local:  {a}\n      remote: {b}")
        return "\n".join(lines) or "  (no differences)"


def compare_trees(
    local: Snapshot,
    remote: Snapshot,
    *,
    compare_mtime: bool = False,
    mtime_tolerance: float = 1.0,
    include_google: bool = False,
    google_link_ext: Optional[str] = None,
) -> TreeDiff:
    """Diff two snapshots by path, type, size and md5 (and mtime if asked).

    With `google_link_ext` (e.g. ".gddoc"), a remote Google-native entry
    "x/Doc" is expected locally as the link file "x/Doc.gddoc"; both are then
    taken out of the comparison."""
    if google_link_ext:
        local = dict(local)
        for path, entry in list(remote.items()):
            if entry["type"] == "google":
                link = path + google_link_ext
                if link in local and local[link]["type"] == "file":
                    local.pop(link)
                    remote = {k: v for k, v in remote.items() if k != path}
    if not include_google:
        remote = {k: v for k, v in remote.items() if v["type"] != "google"}
    diff = TreeDiff()
    for p in sorted(set(local) - set(remote)):
        diff.only_local.append(p)
    for p in sorted(set(remote) - set(local)):
        diff.only_remote.append(p)
    for p in sorted(set(local) & set(remote)):
        a, b = local[p], remote[p]
        if a["type"] != b["type"]:
            diff.different[p] = (a, b)
        elif a["type"] == "file":
            if a["size"] != b["size"] or a["md5"] != b["md5"]:
                diff.different[p] = (a, b)
            elif compare_mtime and abs(float(a["mtime"]) - float(b["mtime"])) > mtime_tolerance:
                diff.different[p] = (a, b)
    return diff


def wait_until(pred: Callable[[], object], timeout: float = 10.0, interval: float = 0.02,
               message: Optional[str] = None) -> object:
    """Poll pred() until it returns something truthy; fail after timeout.
    A TreeChanged raised by pred() (a local snapshot raced with the daemon)
    counts as not yet."""
    deadline = time.monotonic() + timeout
    last = None
    while True:
        try:
            last = pred()
        except TreeChanged:
            last = None
        if last:
            return last
        if time.monotonic() >= deadline:
            raise AssertionError(message or f"condition not met within {timeout}s (last value {last!r})")
        time.sleep(interval)


def wait_for_convergence(local_root: Path, fake, email: str, top: str = "root", timeout: float = 30.0,
                         ignore: Iterable[str] = (), **kw: object) -> None:
    """Poll until the local tree and the drive tree match, then return.
    On timeout the assertion message shows the last diff."""
    holder: Dict[str, TreeDiff] = {}

    def check() -> bool:
        try:
            local = snapshot_local(local_root, ignore)
        except TreeChanged:
            return False  # the daemon moved something mid-walk: go round again
        holder["d"] = compare_trees(local, snapshot_remote(fake, email, top), **kw)
        return holder["d"].empty

    try:
        wait_until(check, timeout=timeout, interval=0.03)
    except AssertionError:
        raise AssertionError(f"trees did not converge within {timeout}s:\n{holder.get('d')}") from None


def write_tree(root: Path, spec: Dict[str, Optional[bytes]]) -> None:
    """Create local files and folders: {"a/b.txt": b"data", "empty_dir/": None}."""
    for rel, data in spec.items():
        p = Path(root) / rel
        if rel.endswith("/") or data is None:
            p.mkdir(parents=True, exist_ok=True)
        else:
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)


def seed_remote(fake, email: str, spec: Dict[str, Optional[bytes]], top: str = "root") -> Dict[str, str]:
    """Create remote files and folders as `email`; returns path -> id."""
    actor = fake.actor(email)
    ids: Dict[str, str] = {}
    for rel, data in spec.items():
        rel = rel.rstrip("/")
        parent_path, _, name = rel.rpartition("/")
        parent = actor.mkdirs(parent_path, top) if parent_path else top
        if data is None:
            ids[rel] = actor.mkdirs(name, parent)
        else:
            ids[rel] = actor.create_file(name, data, parent=parent)
    return ids


# -- trees with duplicate names -------------------------------------------------------------
#
# Drive allows several items with one name in a folder; locally they arrive as
# "name.ext", "name (2).ext", .... The remote
# snapshot marks them "name.ext [dup:<id>]". To compare such trees, both sides
# are reduced to a multiset of entries keyed by the path with those suffixes
# removed from every component.

_REMOTE_DUP = re.compile(r" \[dup:[^\]]+\]$")
_LOCAL_DUP = re.compile(r" \((?:[2-9]|[1-9]\d+)\)(?=(?:\.[^.]*)?$)")


def _strip_dups(path: str, pattern: "re.Pattern[str]") -> str:
    return "/".join(pattern.sub("", part) for part in path.split("/"))


def dup_multiset(snap: Snapshot, side: str) -> "collections.Counter":
    pat = _REMOTE_DUP if side == "remote" else _LOCAL_DUP
    out: collections.Counter = collections.Counter()
    for path, entry in snap.items():
        if entry["type"] == "google":
            continue
        key = (_strip_dups(path, pat), entry["type"], entry.get("size"), entry.get("md5"))
        out[key] += 1
    return out


def compare_trees_dup(local: Snapshot, remote: Snapshot) -> TreeDiff:
    """Like compare_trees (path, type, size, md5) but duplicate names on
    either side are matched as a multiset."""
    a, b = dup_multiset(local, "local"), dup_multiset(remote, "remote")
    diff = TreeDiff()
    for k in sorted((a - b).elements()):
        diff.only_local.append(f"{k[0]} ({k[1]}, {k[3]})")
    for k in sorted((b - a).elements()):
        diff.only_remote.append(f"{k[0]} ({k[1]}, {k[3]})")
    return diff


def write_config(config_dir: Path, folders: Optional[Dict[str, object]] = None,
                 ignore: Optional[List[str]] = None) -> Path:
    """Write `<config_dir>/config.yaml` for declarative folder mappings and ignore rules."""
    import yaml

    data: Dict[str, object] = {}
    if ignore:
        data["ignore"] = list(ignore)
    if folders:
        entries = []
        for drive_path, entry in folders.items():
            if isinstance(entry, dict):
                item: Dict[str, object] = {"remote": drive_path}
                for k, v in entry.items():
                    item[k] = str(v)
                entries.append(item)
            else:
                entries.append({"remote": drive_path, "local": str(entry)})
        data["folders"] = entries
    path = Path(config_dir) / "config.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    text = yaml.safe_dump(data, sort_keys=False) if data else ""
    path.write_text(text, encoding="utf-8")
    return path
