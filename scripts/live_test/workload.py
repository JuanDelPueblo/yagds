#!/usr/bin/env python3
"""Deterministic local test data for a live yagds run.

    python scripts/live_test/workload.py tree  --dir DIR --files N [--depth D] [--seed S]
    python scripts/live_test/workload.py big   --file PATH --size 200M [--seed S] [--force]
    python scripts/live_test/workload.py edit  --file PATH --mode append|overwrite-same-size|truncate|rewrite
                                        [--bytes N] [--seed S]
    python scripts/live_test/workload.py churn --dir DIR --ops N [--seed S] [--delay SECONDS]
    python scripts/live_test/workload.py replay --dir DIR --log FILE [--delay SECONDS]

Everything follows from --seed (random.Random only: no clock, no hash()).
Nothing is written outside the directory given (--dir, or the folder holding
--file): every target is checked to resolve inside it, no symlink is followed
or written through, and files are created with O_EXCL|O_NOFOLLOW.

tree writes many small files with varied names: spaces, unicode, a few
characters illegal on FAT (: ? * < > | "), long names (up to yagds's
MAX_NAME_BYTES, 241 bytes),
dotfiles. Names yagds never syncs (yagds.config.is_excluded_file,
is_temp_download_file) are never generated.

big writes pseudo-random content in 4 MiB chunks (no holes: not sparse) to a
hidden "*.tmp" name yagds ignores, then renames it into place, so a watcher
sees one finished file.

churn prints one JSON line per operation (create, edit, rename, move, delete,
folder_rename, replace = write a temp file and rename it over an existing
one). The lines hold everything needed to redo them: `replay` applies a
saved log to a copy of the starting tree.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import shutil
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

_REPO = Path(__file__).resolve().parents[2]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from yagds.core.config import is_excluded_file, is_temp_download_file  # noqa: E402
from yagds.core.ignore import MAX_NAME_BYTES  # noqa: E402

MiB = 1024 * 1024
CHUNK = 4 * MiB
NAME_MAX_BYTES = MAX_NAME_BYTES  # yagds shortens a longer cloud name (truncate_utf8_name)

WORDS = ("report", "notes", "budget", "photo", "draft", "final", "data", "summary", "plan", "letter", "scan",
         "invoice", "backup", "readme", "todo", "slides", "chart", "log", "image", "music")
UNICODE = ("ünïcödé", "日本語", "Ελληνικά", "русский", "emoji 🙂", "café", "naïve", "Ångström", "中文 文件", "ñandú")
EXTS = (".txt", ".md", ".bin", ".csv", ".json", ".dat", "", ".jpg", ".pdf")
FAT_ILLEGAL = (":", "?", "*", "<", ">", "|", '"')


class Unsafe(Exception):
    """A path that would leave the sandbox or go through a symlink."""


# -- sandbox -------------------------------------------------------------------------------------


class Sandbox:
    """All file operations go through here; each target must lie inside root
    and no existing component below root may be a symlink."""

    def __init__(self, root: os.PathLike, create: bool = False) -> None:
        r = Path(root)
        if create:
            r.mkdir(parents=True, exist_ok=True)
        if r.is_symlink() or not r.is_dir():
            raise Unsafe(f"not a real directory: {r}")
        self.root = r.resolve(strict=True)

    def path(self, rel: str) -> Path:
        parts = [p for p in rel.split("/") if p]
        if not parts or any(p in (".", "..") or "\0" in p for p in parts):
            raise Unsafe(f"bad relative path {rel!r}")
        cur = self.root
        for p in parts:
            cur = cur / p
            if cur.is_symlink():
                raise Unsafe(f"symlink in the way: {rel}")
        if os.path.commonpath([str(self.root), os.path.abspath(cur)]) != str(self.root):
            raise Unsafe(f"outside {self.root}: {rel}")
        return cur

    def rel(self, p: Path) -> str:
        return p.relative_to(self.root).as_posix()

    def write_new(self, rel: str, data: bytes) -> Path:
        p = self.path(rel)
        fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644)
        with os.fdopen(fd, "wb") as f:
            f.write(data)
        return p

    def open_existing(self, rel: str, mode: str = "r+b"):
        p = self.path(rel)
        if not p.is_file():
            raise Unsafe(f"not a regular file: {rel}")
        fd = os.open(p, os.O_RDWR | os.O_NOFOLLOW)
        return os.fdopen(fd, mode)

    def mkdir(self, rel: str) -> Path:
        p = self.path(rel)
        p.mkdir()
        return p

    def rename(self, src: str, dst: str) -> None:
        s, d = self.path(src), self.path(dst)
        os.rename(s, d)

    def remove(self, rel: str) -> None:
        p = self.path(rel)
        if p.is_dir():
            shutil.rmtree(p)  # removes symlinks inside, never follows them
        else:
            p.unlink()

    def listing(self) -> Tuple[List[str], List[str]]:
        """(files, dirs) relative, sorted; symlinks and their targets left out."""
        files: List[str] = []
        dirs: List[str] = []
        for dirpath, dirnames, filenames in os.walk(self.root):
            dirnames[:] = sorted(d for d in dirnames if not os.path.islink(os.path.join(dirpath, d)))
            base = Path(dirpath)
            for d in dirnames:
                dirs.append(self.rel(base / d))
            for f in sorted(filenames):
                p = base / f
                if not p.is_symlink() and p.is_file():
                    files.append(self.rel(p))
        return sorted(files), sorted(dirs)


# -- content and names ---------------------------------------------------------------------------


def content(key: str, size: int) -> bytes:
    """Deterministic pseudo-random bytes for a key (random.Random seeds a
    str through SHA-512, not hash())."""
    return random.Random(key).randbytes(size) if size else b""


def _cut(name: str, ext: str) -> str:
    while len((name + ext).encode("utf-8")) > NAME_MAX_BYTES:
        name = name[:-1]
    return name.rstrip(" ") + ext


def make_name(rng: random.Random, folder: bool = False) -> str:
    """One varied file or folder name; never one yagds excludes."""
    while True:
        roll = rng.random()
        word = rng.choice(WORDS)
        n = rng.randrange(1000)
        ext = "" if folder else rng.choice(EXTS)
        if roll < 0.35:
            name = f"{word}_{n}{ext}"
        elif roll < 0.55:
            name = f"{word} {rng.choice(WORDS)} {n}{ext}"
        elif roll < 0.72:
            name = f"{rng.choice(UNICODE)} {n}{ext}"
        elif roll < 0.80:
            name = f".{word}{n}" + ("" if folder else rng.choice(("", ".rc", ".conf")))
        elif roll < 0.85:
            a, b = rng.sample(FAT_ILLEGAL, 2)
            name = f"{word}{a}{n}{b}x{ext}"
        elif roll < 0.90:
            body = " ".join(rng.choice(WORDS + UNICODE) for _ in range(40))
            name = _cut(f"{body} {n}", ext)
        else:
            name = f"{word.upper()}-{n}{ext.upper()}"
        if not (is_excluded_file(name) or is_temp_download_file(name)) and "/" not in name and name.strip() == name:
            return name


def fresh_name(rng: random.Random, sb: Sandbox, parent: str, folder: bool = False) -> str:
    """A name not yet used in parent (case-insensitively)."""
    pdir = sb.root / parent if parent else sb.root
    taken = {n.casefold() for n in os.listdir(pdir)}
    while True:
        name = make_name(rng, folder)
        if name.casefold() not in taken:
            return name


def join(parent: str, name: str) -> str:
    return f"{parent}/{name}" if parent else name


def tmp_name(name: str) -> str:
    """A short hidden "*.tmp" name next to `name`: yagds excludes *.tmp, so
    it never syncs the half-written file, only the rename into place."""
    return f".wl-{hashlib.md5(name.encode('utf-8')).hexdigest()[:10]}.tmp"


def md5(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


def emit(rec: Dict[str, Any]) -> None:
    print(json.dumps(rec, ensure_ascii=False), flush=True)


# -- tree ----------------------------------------------------------------------------------------


def cmd_tree(dir_: str, files: int, depth: int, seed: int, max_size: int = 4096) -> Dict[str, Any]:
    if max_size < 0:
        raise Unsafe("--max-size must be nonnegative")
    sb = Sandbox(dir_, create=True)
    rng = random.Random(f"tree:{seed}")
    folders = [""]
    n_folders = max(0, min(files // 8, 2000)) if depth > 0 else 0
    for _ in range(n_folders):
        cands = [f for f in folders if (f.count("/") + 1 if f else 0) < depth]
        parent = rng.choice(cands)
        name = fresh_name(rng, sb, parent, folder=True)
        sb.mkdir(join(parent, name))
        folders.append(join(parent, name))
    total = 0
    for i in range(files):
        parent = rng.choice(folders)
        name = fresh_name(rng, sb, parent)
        if max_size < 64:
            size = rng.randrange(max_size + 1)
        else:
            size = rng.choice((0, rng.randrange(1, 64), rng.randrange(64, max_size + 1)))
        sb.write_new(join(parent, name), content(f"tree:{seed}:{i}", size))
        total += size
    return {"op": "tree", "dir": str(sb.root), "files": files, "folders": len(folders) - 1, "bytes": total, "seed": seed}


# -- big -----------------------------------------------------------------------------------------


def parse_size(text: str) -> int:
    t = str(text).strip().upper().rstrip("B").rstrip("I")
    mult = {"K": 1024, "M": MiB, "G": 1024 * MiB}.get(t[-1:], 1)
    return int(float(t[:-1] if t[-1:] in "KMG" else t) * mult)


def _write_stream(f, key: str, size: int) -> str:
    rng = random.Random(key)
    h = hashlib.md5()
    left = size
    while left:
        block = rng.randbytes(min(CHUNK, left))
        f.write(block)
        h.update(block)
        left -= len(block)
    return h.hexdigest()


def cmd_big(file: str, size: int, seed: int, force: bool = False) -> Dict[str, Any]:
    target = Path(file)
    sb = Sandbox(target.parent)
    name = target.name
    dst = sb.path(name)
    if dst.exists() and not force:
        raise Unsafe(f"{dst} exists (use --force)")
    tmp = tmp_name(name)
    tmp_path = sb.path(tmp)
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644)
    try:
        with os.fdopen(fd, "wb") as f:
            digest = _write_stream(f, f"big:{seed}", size)
            f.flush()
            os.fsync(f.fileno())
        sb.rename(tmp, name)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return {"op": "big", "path": str(dst), "size": size, "md5": digest, "seed": seed}


# -- edit ----------------------------------------------------------------------------------------

EDIT_MODES = ("append", "overwrite-same-size", "truncate", "rewrite")


def edit_file(sb: Sandbox, rel: str, mode: str, key: str, nbytes: Optional[int] = None) -> Dict[str, Any]:
    p = sb.path(rel)
    before = p.stat().st_size
    if mode == "append":
        n = 4096 if nbytes is None else nbytes
        with sb.open_existing(rel) as f:
            f.seek(0, os.SEEK_END)
            f.write(content(key, n))
    elif mode == "overwrite-same-size":
        with sb.open_existing(rel) as f:
            f.seek(0)
            _write_stream(f, key, before)
    elif mode == "truncate":
        n = before // 2 if nbytes is None else min(nbytes, before)
        with sb.open_existing(rel) as f:
            f.truncate(n)
    elif mode == "rewrite":
        n = before + 1 if nbytes is None else nbytes
        parent, _, name = rel.rpartition("/")
        tmp = join(parent, tmp_name(name))
        sb.write_new(tmp, content(key, n))
        sb.rename(tmp, rel)
    else:
        raise ValueError(f"unknown mode {mode}")
    data = p.read_bytes()
    return {"mode": mode, "size_before": before, "size": len(data), "md5": md5(data)}


def cmd_edit(file: str, mode: str, seed: int, nbytes: Optional[int]) -> Dict[str, Any]:
    target = Path(file)
    sb = Sandbox(target.parent)
    rec = edit_file(sb, target.name, mode, f"edit:{seed}:{mode}", nbytes)
    return dict({"op": "edit", "path": str(sb.path(target.name)), "seed": seed}, **rec)


# -- churn ---------------------------------------------------------------------------------------

CHURN_WEIGHTS = (("create", 25), ("edit", 18), ("rename", 14), ("move", 10), ("delete", 10),
                 ("folder_rename", 5), ("replace", 10), ("mkdir", 8))


def plan_op(rng: random.Random, sb: Sandbox, i: int, seed: int) -> Dict[str, Any]:
    """Choose operation i from the current tree (sorted listings only)."""
    files, dirs = sb.listing()
    folders = [""] + dirs
    op = rng.choices([w[0] for w in CHURN_WEIGHTS], weights=[w[1] for w in CHURN_WEIGHTS])[0]
    if op in ("edit", "rename", "move", "delete", "replace") and not files:
        op = "create"
    if op == "folder_rename" and not dirs:
        op = "mkdir"
    key = f"churn:{seed}:{i}"
    rec: Dict[str, Any] = {"i": i, "op": op}
    if op == "create":
        parent = rng.choice(folders)
        rec.update(path=join(parent, fresh_name(rng, sb, parent)), size=rng.choice((0, rng.randrange(1, 70000))), key=key)
    elif op == "mkdir":
        parent = rng.choice(folders)
        rec.update(path=join(parent, fresh_name(rng, sb, parent, folder=True)))
    elif op == "edit":
        rec.update(path=rng.choice(files), mode=rng.choice(EDIT_MODES), key=key)
    elif op == "rename":
        src = rng.choice(files)
        parent = src.rpartition("/")[0]
        rec.update(path=src, to=join(parent, fresh_name(rng, sb, parent)))
    elif op == "move":
        src = rng.choice(files)
        dest = rng.choice(folders)
        name = src.rpartition("/")[2]
        taken = {n.casefold() for n in os.listdir(sb.root / dest if dest else sb.root)}
        if name.casefold() in taken:
            name = fresh_name(rng, sb, dest)
        rec.update(path=src, to=join(dest, name))
    elif op == "delete":
        if dirs and rng.random() < 0.1:
            rec.update(path=rng.choice(dirs), type="folder")
        else:
            rec.update(path=rng.choice(files), type="file")
    elif op == "folder_rename":
        src = rng.choice(dirs)
        parent = src.rpartition("/")[0]
        rec.update(path=src, to=join(parent, fresh_name(rng, sb, parent, folder=True)))
    elif op == "replace":
        rec.update(path=rng.choice(files), size=rng.randrange(0, 70000), key=key)
    return rec


def apply_op(sb: Sandbox, rec: Dict[str, Any]) -> Dict[str, Any]:
    op, path = rec["op"], rec["path"]
    if op == "create":
        data = content(rec["key"], rec["size"])
        sb.write_new(path, data)
        return {"md5": md5(data)}
    if op == "mkdir":
        sb.mkdir(path)
        return {}
    if op == "edit":
        res = edit_file(sb, path, rec["mode"], rec["key"])
        return {"size": res["size"], "md5": res["md5"]}
    if op in ("rename", "move", "folder_rename"):
        if sb.path(rec["to"]).exists():
            raise Unsafe(f"{rec['to']} exists")
        sb.rename(path, rec["to"])
        return {}
    if op == "delete":
        sb.remove(path)
        return {}
    if op == "replace":
        parent, _, name = path.rpartition("/")
        tmp = join(parent, tmp_name(name))
        data = content(rec["key"], rec["size"])
        sb.write_new(tmp, data)
        sb.rename(tmp, path)  # rename over the existing file
        return {"md5": md5(data)}
    raise ValueError(f"unknown op {op}")


def cmd_churn(dir_: str, ops: int, seed: int, delay: float = 0.0) -> None:
    sb = Sandbox(dir_)
    rng = random.Random(f"churn:{seed}")
    for i in range(ops):
        rec = plan_op(rng, sb, i, seed)
        rec.update(apply_op(sb, rec))
        emit(rec)
        if delay:
            time.sleep(delay)


def cmd_replay(dir_: str, log: str, delay: float = 0.0) -> None:
    sb = Sandbox(dir_)
    with open(log, encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            rec = json.loads(line)
            got = apply_op(sb, rec)
            if "md5" in rec and got.get("md5") not in (None, rec["md5"]):
                raise Unsafe(f"replay of op {rec['i']} gave other content than the log")
            emit(dict(rec, replayed=True))
            if delay:
                time.sleep(delay)


# -- CLI -----------------------------------------------------------------------------------------


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(prog="workload.py", description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("tree")
    t.add_argument("--dir", required=True)
    t.add_argument("--files", type=int, required=True)
    t.add_argument("--depth", type=int, default=3)
    t.add_argument("--seed", type=int, default=0)
    t.add_argument("--max-size", type=int, default=4096)
    b = sub.add_parser("big")
    b.add_argument("--file", required=True)
    b.add_argument("--size", required=True)
    b.add_argument("--seed", type=int, default=0)
    b.add_argument("--force", action="store_true")
    e = sub.add_parser("edit")
    e.add_argument("--file", required=True)
    e.add_argument("--mode", required=True, choices=EDIT_MODES)
    e.add_argument("--bytes", type=int)
    e.add_argument("--seed", type=int, default=0)
    c = sub.add_parser("churn")
    c.add_argument("--dir", required=True)
    c.add_argument("--ops", type=int, required=True)
    c.add_argument("--seed", type=int, default=0)
    c.add_argument("--delay", type=float, default=0.0)
    r = sub.add_parser("replay")
    r.add_argument("--dir", required=True)
    r.add_argument("--log", required=True)
    r.add_argument("--delay", type=float, default=0.0)
    a = ap.parse_args(argv)
    try:
        if a.cmd == "tree":
            emit(cmd_tree(a.dir, a.files, a.depth, a.seed, a.max_size))
        elif a.cmd == "big":
            emit(cmd_big(a.file, parse_size(a.size), a.seed, a.force))
        elif a.cmd == "edit":
            emit(cmd_edit(a.file, a.mode, a.seed, a.bytes))
        elif a.cmd == "churn":
            cmd_churn(a.dir, a.ops, a.seed, a.delay)
        elif a.cmd == "replay":
            cmd_replay(a.dir, a.log, a.delay)
    except (Unsafe, OSError) as exc:
        emit({"op": a.cmd, "error": str(exc)})
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
