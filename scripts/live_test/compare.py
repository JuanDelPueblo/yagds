#!/usr/bin/env python3
"""Compare a yagds base folder with the Drive tree it syncs.

    python scripts/live_test/compare.py --config-dir DIR --account EMAIL --base LOCAL_BASE
                                 [--remote-root PATH|ID] [--json] [--max-lines N] [--workers N]

Read-only on both sides. The remote tree comes from scripts/live_test/remote.py
(yagds's stored login, about.get account check, paging, retries, --qps).

Names yagds excludes (yagds.config.is_temp_download_file, is_excluded_file):
yagds's in-flight download temp files are skipped. A local item with an
excluded name is never uploaded, so it is not reported as "only local"; a
cloud item with such a name is still downloaded (seen against the fake), so it
is matched like any other and, when absent locally, listed apart instead of
as "only remote".

Matching, folder by folder, the way yagds names local items:
* a remote item's local name is yagds's: its name (a Google-native file
  gets its link extension, .gddoc etc.), through sanitize_fs_name and
  truncate_utf8_name (yagds.ignore);
* same-named siblings arrive locally as "name", "name (2)", ... in an order
  this tool cannot know, so each group is matched by content: files by md5
  and size, folders by the overlap of their children's names, Google-native
  files by the file id inside the link file (yagds.sync.gdocs.read_link_file);
* a matched pair differs when the type, size or md5 differ, or a link file
  holds another id.

Prints a report (text, or one JSON line with --json). Exit status: 0 when
both sides are equal, 1 when they differ, 2 on an error.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

_REPO = Path(__file__).resolve().parents[2]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))
_HERE = str(Path(__file__).resolve().parent)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from yagds.core.config import (  # noqa: E402
    MIME_GOOGLE_FOLDER,
    is_excluded_file,
    is_google_doc_mime,
    is_temp_download_file,
)
from yagds.core.ignore import get_mount_fs_type, sanitize_fs_name, truncate_utf8_name  # noqa: E402
from yagds.sync.gdocs import get_link_extension, is_link_file_name, read_link_file  # noqa: E402

try:  # as a package (tests) or as a script next to remote.py
    from scripts.live_test.remote import Drive, ToolError, md5_file  # noqa: E402
except ImportError:  # pragma: no cover
    from remote import Drive, ToolError, md5_file  # type: ignore  # noqa: E402

_DUP = re.compile(r"^(?P<base>.*) \((?P<n>[2-9]|[1-9]\d+)\)(?P<ext>(\.[^.]*)?)$")


@dataclass
class Local:
    rel: str
    name: str
    kind: str  # "dir", "file", "symlink", "other"
    size: int = 0
    md5: Optional[str] = None
    excluded: bool = False  # a name yagds's local side ignores (is_excluded_file)
    children: Dict[str, "Local"] = field(default_factory=dict)


@dataclass
class Report:
    only_local: List[Dict[str, Any]] = field(default_factory=list)
    only_remote: List[Dict[str, Any]] = field(default_factory=list)
    differing: List[Dict[str, Any]] = field(default_factory=list)
    google: List[Dict[str, Any]] = field(default_factory=list)
    same_names: List[Dict[str, Any]] = field(default_factory=list)
    renamed: List[Dict[str, Any]] = field(default_factory=list)
    remote_excluded: List[Dict[str, Any]] = field(default_factory=list)
    counts: Dict[str, int] = field(default_factory=dict)

    @property
    def equal(self) -> bool:
        return not (self.only_local or self.only_remote or self.differing)


# -- local walk ----------------------------------------------------------------------------------


def walk_local(base: Path, workers: int = 8) -> Tuple[Local, Dict[str, int]]:
    """The local tree under base, md5 of every regular file computed in a
    thread pool. Symlinks are not followed."""
    root = Local("", "", "dir")
    counts = {"local_files": 0, "local_dirs": 0, "local_bytes": 0, "local_skipped": 0, "local_excluded": 0,
              "local_symlinks": 0}
    files: List[Tuple[Local, Path]] = []
    stack: List[Tuple[Path, Local]] = [(base, root)]
    while stack:
        d, node = stack.pop()
        with os.scandir(d) as it:
            entries = sorted(it, key=lambda e: e.name)
        for e in entries:
            if is_temp_download_file(e.name):
                counts["local_skipped"] += 1
                continue
            rel = f"{node.rel}/{e.name}" if node.rel else e.name
            excluded = is_excluded_file(e.name)
            counts["local_excluded"] += excluded
            if e.is_symlink():
                child = Local(rel, e.name, "symlink", excluded=excluded)
                counts["local_symlinks"] += 1
            elif e.is_dir(follow_symlinks=False):
                child = Local(rel, e.name, "dir", excluded=excluded)
                counts["local_dirs"] += 1
                if not excluded:  # yagds never looks inside
                    stack.append((Path(e.path), child))
            elif e.is_file(follow_symlinks=False):
                child = Local(rel, e.name, "file", size=e.stat(follow_symlinks=False).st_size, excluded=excluded)
                counts["local_files"] += 1
                counts["local_bytes"] += child.size
                files.append((child, Path(e.path)))
            else:
                child = Local(rel, e.name, "other", excluded=excluded)
            node.children[e.name] = child

    def hash_one(item: Tuple[Local, Path]) -> None:
        try:
            item[0].md5 = md5_file(item[1])
        except OSError:
            item[0].md5 = None

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        for _ in pool.map(hash_one, files, chunksize=64):
            pass
    return root, counts


# -- matching ------------------------------------------------------------------------------------


def is_folder(r: Dict[str, Any]) -> bool:
    return r.get("mimeType") == MIME_GOOGLE_FOLDER


def is_google(r: Dict[str, Any]) -> bool:
    return is_google_doc_mime(r.get("mimeType"))


class Comparer:
    def __init__(self, base: Path, tree: Dict[str, Any]) -> None:
        self.base = base
        self.fs_type = get_mount_fs_type(base)
        self.by_parent: Dict[str, List[Dict[str, Any]]] = {}
        for item in tree["items"]:
            self.by_parent.setdefault(item["parentId"], []).append(item)
        self.root_id = tree["root_id"]
        self.report = Report()
        self._link_ids: Dict[str, Optional[str]] = {}

    def local_name(self, r: Dict[str, Any], truncate: bool = True) -> str:
        """yagds's local name for a cloud item (SyncContext.local_name_for)."""
        name = str(r["name"])
        if is_google(r):
            ext = get_link_extension(r.get("mimeType") or "")
            if not name.endswith(ext):
                name = f"{name}{ext}"
        name = sanitize_fs_name(name, fs_type=self.fs_type)
        return truncate_utf8_name(name) if truncate else name

    def link_id(self, loc: Local) -> Optional[str]:
        if loc.rel not in self._link_ids:
            data = read_link_file(self.base / loc.rel) if loc.kind == "file" else {}
            self._link_ids[loc.rel] = data.get("file_id")
        return self._link_ids[loc.rel]

    def score(self, r: Dict[str, Any], loc: Local, expected: str) -> Optional[float]:
        bonus = 0.5 if loc.name == expected else 0.0
        if is_folder(r):
            if loc.kind != "dir":
                return None
            theirs = {self.local_name(k) for k in self.by_parent.get(r["id"], [])}
            ours = set(loc.children)
            union = theirs | ours
            return 1.0 + bonus + (50.0 * len(theirs & ours) / len(union) if union else 50.0)
        if loc.kind != "file":
            return None
        if is_google(r):
            return 1.0 + bonus + (100.0 if self.link_id(loc) == r["id"] else 0.0)
        if r.get("size") == loc.size:
            return 1.0 + bonus + (100.0 if r.get("md5Checksum") in (None, loc.md5) else 5.0)
        return 1.0 + bonus

    def run(self, local_root: Local) -> Report:
        stack: List[Tuple[str, str, Local]] = [(self.root_id, "", local_root)]
        while stack:
            folder_id, rpath, loc_dir = stack.pop()
            for r, loc in self.match_dir(folder_id, rpath, loc_dir):
                if is_folder(r) and loc is not None:
                    stack.append((r["id"], self._rp(rpath, r), loc))
        rep = self.report
        for lst in (rep.only_local, rep.only_remote, rep.differing, rep.google, rep.same_names, rep.renamed,
                    rep.remote_excluded):
            lst.sort(key=lambda e: json.dumps(e, sort_keys=True, ensure_ascii=False))
        return rep

    @staticmethod
    def _rp(rpath: str, r: Dict[str, Any]) -> str:
        return f"{rpath}/{r['name']}" if rpath else str(r["name"])

    def match_dir(self, folder_id: str, rpath: str, loc_dir: Local) -> List[Tuple[Dict[str, Any], Optional[Local]]]:
        rep = self.report
        groups: Dict[str, List[Dict[str, Any]]] = {}
        for r in sorted(self.by_parent.get(folder_id, []), key=lambda x: (x["name"], x["id"])):
            groups.setdefault(self.local_name(r), []).append(r)

        # Local names that can stand for a group: its own name, "base (n).ext",
        # and the name before yagds's shortening (a long local name uploaded as is).
        untruncated = {}
        for expected, items in groups.items():
            for r in items:
                full = self.local_name(r, truncate=False)
                if full != expected:
                    untruncated[full] = expected
        cands: Dict[str, List[Local]] = {}
        for name, loc in loc_dir.children.items():
            if name in groups:
                cands.setdefault(name, []).append(loc)
            elif name in untruncated:
                cands.setdefault(untruncated[name], []).append(loc)
            m = _DUP.match(name)
            if m:
                stem = m.group("base") + m.group("ext")
                if stem in groups and stem != name and os.path.splitext(stem) == (m.group("base"), m.group("ext")):
                    cands.setdefault(stem, []).append(loc)

        used: set = set()
        pairs: List[Tuple[Dict[str, Any], Optional[Local]]] = []
        # Plain names first (one remote item, its exact local name), so that
        # a real "a (2).txt" in Drive is never taken by an "a.txt" group.
        order = sorted(groups, key=lambda n: (len(groups[n]) > 1, n))
        for expected in order:
            items = groups[expected]
            options: List[Tuple[float, str, int, Local]] = []
            for i, r in enumerate(items):
                for loc in cands.get(expected, []):
                    if loc.name in used:
                        continue
                    s = self.score(r, loc, expected)
                    if s is not None:
                        options.append((s, loc.name, i, loc))
            options.sort(key=lambda o: (-o[0], o[1], o[2]))
            taken: Dict[int, Local] = {}
            for s, lname, i, loc in options:
                if i in taken or lname in used:
                    continue
                taken[i] = loc
                used.add(lname)
            group_rec = []
            for i, r in enumerate(items):
                loc = taken.get(i)
                pairs.append((r, loc))
                rp = self._rp(rpath, r)
                if loc is None and (is_excluded_file(expected) or is_temp_download_file(expected)):
                    # yagds's local side ignores this name: absent locally is not a difference.
                    rep.remote_excluded.append({"path": rp, "id": r["id"]})
                elif loc is None:
                    rep.only_remote.append({"path": rp, "id": r["id"], "mimeType": r.get("mimeType"),
                                            "expected_local": f"{loc_dir.rel}/{expected}" if loc_dir.rel else expected})
                else:
                    self.compare_pair(rp, r, loc)
                    if len(items) == 1 and loc.name != expected:
                        rep.renamed.append({"path": rp, "id": r["id"], "local": loc.rel})
                group_rec.append({"id": r["id"], "local": loc.rel if loc else None})
            if len(items) > 1:
                rep.same_names.append({"path": self._rp(rpath, items[0]), "count": len(items), "items": group_rec})

        for name, loc in sorted(loc_dir.children.items()):
            if name not in used and not loc.excluded:
                rep.only_local.append({"path": loc.rel, "type": loc.kind, "size": loc.size if loc.kind == "file" else None})
        return pairs

    def compare_pair(self, rp: str, r: Dict[str, Any], loc: Local) -> None:
        rep = self.report
        if is_folder(r):
            return
        if is_google(r):
            fid = self.link_id(loc) if is_link_file_name(loc.name) else None
            status = "ok" if fid == r["id"] else ("not a link file" if fid is None else "link holds another id")
            rep.google.append({"path": rp, "id": r["id"], "local": loc.rel, "status": status})
            if status != "ok" and is_link_file_name(loc.name):
                rep.differing.append({"path": rp, "local": loc.rel, "reason": f"Google file: {status}"})
            return
        if r.get("size") != loc.size or (r.get("md5Checksum") and r["md5Checksum"] != loc.md5):
            rep.differing.append({
                "path": rp, "id": r["id"], "local": loc.rel, "reason": "content",
                "local_size": loc.size, "remote_size": r.get("size"),
                "local_md5": loc.md5, "remote_md5": r.get("md5Checksum"),
            })


def compare(base: Path, tree: Dict[str, Any], workers: int = 8) -> Report:
    local_root, counts = walk_local(base, workers)
    rep = Comparer(base, tree).run(local_root)
    items = tree["items"]
    counts.update({
        "remote_files": tree["files"], "remote_folders": tree["folders"], "remote_google": tree["google"],
        "remote_bytes": tree["bytes"], "remote_excluded": len(rep.remote_excluded),
        "only_local": len(rep.only_local), "only_remote": len(rep.only_remote), "differing": len(rep.differing),
        "same_name_groups": len(rep.same_names), "remote_items": len(items),
    })
    rep.counts = counts
    return rep


def render_text(rep: Report, base: Path, remote_root: str, max_lines: int) -> str:
    out = [f"compare {base} <-> Drive {remote_root}: {'EQUAL' if rep.equal else 'DIFFERENT'}"]
    c = rep.counts
    out.append(f"  local:  {c['local_files']} files, {c['local_dirs']} folders, {c['local_bytes']} bytes "
               f"({c['local_skipped']} skipped by yagds's exclusions, {c['local_symlinks']} symlinks)")
    out.append(f"  remote: {c['remote_files']} files, {c['remote_folders']} folders, {c['remote_google']} Google-native, "
               f"{c['remote_bytes']} bytes ({c['remote_excluded']} with names yagds excludes)")

    def section(title: str, rows: List[Dict[str, Any]], fmt) -> None:
        if not rows:
            return
        out.append(f"{title} ({len(rows)}):")
        for row in rows[:max_lines]:
            out.append("  " + fmt(row))
        if len(rows) > max_lines:
            out.append(f"  ... {len(rows) - max_lines} more (--json for all)")

    section("only local", rep.only_local, lambda e: f"{e['path']}  [{e['type']}]")
    section("only remote", rep.only_remote, lambda e: f"{e['path']}  [{e['id']}] expected locally as {e['expected_local']}")
    section("differing", rep.differing, lambda e: f"{e['path']} <-> {e['local']}: {e['reason']}"
            + (f" (size {e['local_size']} vs {e['remote_size']}, md5 {e['local_md5']} vs {e['remote_md5']})"
               if e["reason"] == "content" else ""))
    section("Google-native files vs link files", rep.google, lambda e: f"{e['path']} -> {e['local']}: {e['status']}")
    section("same-named siblings", rep.same_names,
            lambda e: f"{e['path']} x{e['count']}: " + ", ".join(f"{i['id']} -> {i['local']}" for i in e["items"]))
    section("matched under another local name", rep.renamed, lambda e: f"{e['path']} -> {e['local']}")
    section("remote names yagds excludes", rep.remote_excluded, lambda e: f"{e['path']}  [{e['id']}]")
    return "\n".join(out)


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(prog="compare.py", description=__doc__.split("\n\n")[0])
    ap.add_argument("--config-dir", required=True)
    ap.add_argument("--account", required=True)
    ap.add_argument("--base", required=True, help="the local base folder yagds syncs")
    ap.add_argument("--remote-root", help="Drive folder PATH or ID the base stands for (default My Drive)")
    ap.add_argument("--qps", type=float, default=5.0)
    ap.add_argument("--workers", type=int, default=8, help="md5 threads (default 8)")
    ap.add_argument("--json", action="store_true", help="one JSON line instead of text")
    ap.add_argument("--max-lines", type=int, default=200, help="rows per text section (default 200)")
    args = ap.parse_args(argv)
    base = Path(args.base).expanduser()
    try:
        if not base.is_dir():
            raise ToolError(f"not a folder: {base}")
        with Drive(args.config_dir, args.account, qps=args.qps) as drive:
            tree = drive.tree(args.remote_root)
        rep = compare(base, tree, args.workers)
    except Exception as exc:
        if not isinstance(exc, ToolError):
            exc = ToolError(f"{type(exc).__name__}: {str(exc)[:300]}")
        if args.json:
            print(json.dumps({"error": str(exc)}))
        else:
            print(f"error: {exc}", file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps({
            "equal": rep.equal, "base": str(base), "remote_root": tree["root"], "remote_root_id": tree["root_id"],
            "counts": rep.counts, "only_local": rep.only_local, "only_remote": rep.only_remote,
            "differing": rep.differing, "google": rep.google, "same_names": rep.same_names,
            "renamed": rep.renamed, "remote_excluded": rep.remote_excluded,
        }, ensure_ascii=False))
    else:
        print(render_text(rep, base, tree["root"], args.max_lines))
    return 0 if rep.equal else 1


if __name__ == "__main__":
    sys.exit(main())
