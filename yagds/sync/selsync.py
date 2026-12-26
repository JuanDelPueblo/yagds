"""Parse Drive paths, identify ambiguous names and check local folder overlap."""

from __future__ import annotations

import os
import shlex
import string
import unicodedata
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, List, Optional, Tuple

from ..core.db import AccountSyncDB
from ..core.models import Account, CloudItemType, FSFlag, SpecialRootID, SyncFlag

MAIN = SpecialRootID.MAIN.value
TOPS = (MAIN,)


INSIDE_BASE = "Chosen path is already being synced."
CONTAINS_BASE = "Chosen path contains a syncing location."


class TreeError(ValueError):
    """A tree command was given something it cannot accept; nothing changed."""


def abs_path(value: Any) -> Path:
    if value is None or str(value).strip() == "":
        raise TreeError("Missing path")
    return Path(os.path.abspath(os.path.expanduser(str(value))))


def top_of(db: AccountSyncDB, node_id: int) -> Optional[int]:
    """The top (node with no parent) a node is under, or None."""
    cur: Optional[int] = node_id
    for _ in range(100000):
        node = db.get_node(cur) if cur is not None else None
        if node is None:
            return None
        if node.parent_id is None:
            return cur
        cur = node.parent_id
    return None


def top_base(db: AccountSyncDB, acc: Account, top: int) -> Optional[Path]:
    """The base folder of a top: My Drive's is the account's sync_dir;
    another top's is the absolute path in its TOP row."""
    if top == MAIN:
        d = acc.extras.get("sync_dir")
        return Path(d) if d else None
    fs = db.get_fs_item(top)
    if fs is None or not (fs.fs_flags & FSFlag.TOP) or not os.path.isabs(fs.fs_name):
        return None
    return Path(fs.fs_name)


def check_empty_target(target: Path) -> None:
    if target.is_symlink() or (target.exists() and not target.is_dir()):
        raise TreeError(f"{target} exists and is not a folder")
    if target.is_dir():
        try:
            with os.scandir(target) as it:
                busy = any(True for _ in it)
        except OSError as exc:
            raise TreeError(f"Cannot read {target}: {exc}") from exc
        if busy:
            raise TreeError(f"{target} is not empty; yagds does not merge folders (choose a new or empty folder)")


# -- base folders of every account ------------------------------------------------------------------


def all_bases(accounts: List[Any]) -> List[tuple]:
    """[(account_id, top, path)] for every base folder of every account.
    `accounts` is a list of (Account, AccountSyncDB)."""
    out = []
    for acc, db in accounts:
        for top in TOPS + tuple(db.list_ext_tops()):  # custom locations too
            p = top_base(db, acc, top)
            if p is not None:
                out.append((acc.id, top, Path(os.path.abspath(p))))
    return out


def _path_forms(p: Path) -> List[Path]:
    """The lexical path and, when it differs, the path with every symlink
    resolved (the existing part of it)."""
    forms = [p]
    try:
        real = p.resolve()
    except (OSError, RuntimeError):
        return forms
    if real != p:
        forms.append(real)
    return forms


def overlap_error(path: Path, bases: List[tuple], skip: Optional[tuple] = None,
                  check_contains: bool = True) -> Optional[str]:
    paths = _path_forms(path)
    for acc_id, top, base in bases:
        if skip is not None and (acc_id, top) == skip:
            continue
        base_forms = _path_forms(base)
        if any(p == b or p.is_relative_to(b) for p in paths for b in base_forms):
            return INSIDE_BASE
        if check_contains and any(b.is_relative_to(p) for p in paths for b in base_forms):
            return CONTAINS_BASE
    return None


def is_ext_top(db: AccountSyncDB, nid: int) -> bool:
    node = db.get_node(nid)
    return nid > 0 and node is not None and bool(node.sync_flags & SyncFlag.EXT) and nid in db.list_ext_tops()


def check_folder_target(target: Path) -> None:
    """A new custom location's target: new, or a folder (empty or not)
    that is not a symlink. A populated one is adopted (sync/ext_adopt.py)."""
    if target.is_symlink() or (target.exists() and not target.is_dir()):
        raise TreeError(f"{target} exists and is not a folder")
    if target.is_dir() and not os.access(target, os.R_OK | os.X_OK):
        raise TreeError(f"Cannot read {target}")


def subtree_has_local_rows(db: AccountSyncDB, node_id: int) -> bool:
    stack = [node_id]
    while stack:
        nid = stack.pop()
        if db.get_fs_item(nid) is not None:
            return True
        stack.extend(db.get_cl_children(nid).keys())
    return False


# -- Drive paths ---------------------------------------------------------------------------------
#
# A Drive path names one Drive item by its names, from the top of a tree
# down, separated by "/": "My Drive/Work/Reports", "Shared drives/Team",
# "Shared with me/Budget.xlsx". With no tree name it is in My Drive. A
# first part "id:<Drive file id>" starts from that item ("id:1AbC/2024").
# In a name, "\/" is a "/", "\\" a "\", "\n" and "\t" a line break and a
# tab, and "\xHH" any other control character; any other "\" is an error.
# Names match exactly (case, spaces). Two items with one name are never
# guessed between: the error lists each with an id: form to use instead.

TREE_TITLES = {MAIN: "My Drive"}
TREE_OF_TITLE = {title: tree for tree, title in TREE_TITLES.items()}
ID_PREFIX = "id:"
GOOGLE_KINDS = {
    "application/vnd.google-apps.document": "Google Doc",
    "application/vnd.google-apps.spreadsheet": "Google Sheet",
    "application/vnd.google-apps.presentation": "Google Slides",
    "application/vnd.google-apps.drawing": "Google Drawing",
    "application/vnd.google-apps.form": "Google Form",
}
ESCAPES_TEXT = "write \\/ for a /, \\\\ for a \\, \\n, \\t, or \\xHH for another control character"


class PathError(TreeError):
    """A Drive path that cannot be read, or that names no single item."""


class AmbiguousPathError(PathError):
    """Two or more items match one part of a Drive path. `candidates` are
    their node ids; the message lists the path to give for each."""

    def __init__(self, message: str, candidates: List[int]) -> None:
        super().__init__(message)
        self.candidates = candidates


@dataclass(frozen=True)
class DrivePath:
    """A parsed Drive path: My Drive (MAIN) or the Drive id
    of a first `id:` part (then tree is None), and the names below it."""
    tree: Optional[int]
    cl_id: Optional[str]
    names: tuple


def _is_control(ch: str) -> bool:
    return unicodedata.category(ch) == "Cc"


def escape_name(name: str) -> str:
    """A Drive name as it is written in a Drive path."""
    out: List[str] = []
    for ch in name:
        if ch == "\\":
            out.append("\\\\")
        elif ch == "/":
            out.append("\\/")
        elif ch == "\n":
            out.append("\\n")
        elif ch == "\t":
            out.append("\\t")
        elif _is_control(ch):
            out.append(f"\\x{ord(ch):02x}")
        else:
            out.append(ch)
    return "".join(out)


def _split_drive_path(text: str) -> List[str]:
    """The parts of a Drive path, split at each "/" that is not escaped,
    with the escapes read."""
    parts: List[str] = []
    cur: List[str] = []
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == "/":
            parts.append("".join(cur))
            cur = []
            i += 1
            continue
        if ch != "\\":
            cur.append(ch)
            i += 1
            continue
        nxt = text[i + 1:i + 2]
        if nxt in ("/", "\\"):
            cur.append(nxt)
            i += 2
        elif nxt == "n":
            cur.append("\n")
            i += 2
        elif nxt == "t":
            cur.append("\t")
            i += 2
        elif nxt == "x":
            hh = text[i + 2:i + 4]
            if len(hh) != 2 or any(c not in string.hexdigits for c in hh) or not _is_control(chr(int(hh, 16))):
                raise PathError(f"'\\x{hh}' in '{text}' is not a control character: \\x takes two hex digits "
                                f"of a control character, such as \\x07.")
            cur.append(chr(int(hh, 16)))
            i += 4
        else:
            raise PathError(f"'\\{nxt}' in '{text}' is not an escape: {ESCAPES_TEXT}.")
    parts.append("".join(cur))
    return parts


def parse_drive_path(text: Any) -> DrivePath:
    """Read a Drive path (the grammar above). A trailing "/" is ignored; a
    leading "/" (a local path) and an empty part are errors."""
    raw = "" if text is None else str(text)
    if raw == "":
        raise PathError("Give a Drive path, such as 'My Drive/Documents'.")
    parts = _split_drive_path(raw)
    if parts[0] == "" and len(parts) > 1:
        raise PathError(f"'{raw}' starts with /, like a local path. Give the item's path in Drive, such as "
                        f"'My Drive/Documents'.")
    if len(parts) > 1 and parts[-1] == "":
        parts.pop()
    if any(p == "" for p in parts):
        raise PathError(f"'{raw}' has an empty part (//).")
    first = parts[0]
    if first.startswith(ID_PREFIX):
        cl_id = first[len(ID_PREFIX):]
        if not cl_id:
            raise PathError(f"'{raw}': id: needs the item's Drive id, such as id:1AbCdEf.")
        return DrivePath(None, cl_id, tuple(parts[1:]))
    if first in TREE_OF_TITLE:
        return DrivePath(TREE_OF_TITLE[first], None, tuple(parts[1:]))
    return DrivePath(MAIN, None, tuple(parts))


def drive_path_text(path: DrivePath, folder: bool = False) -> str:
    """The Drive path as it is written: from a tree name or an id: part,
    names escaped; with `folder`, it ends with "/". parse_drive_path reads
    it back to the same path."""
    head = TREE_TITLES[path.tree] if path.cl_id is None and path.tree is not None \
        else ID_PREFIX + escape_name(path.cl_id or "")
    text = "/".join([head, *(escape_name(n) for n in path.names)])
    return text + "/" if folder else text


def _size_text(n: int) -> str:
    if n < 1024:
        return f"{n} bytes" if n != 1 else "1 byte"
    for unit, size in (("KB", 1024), ("MB", 1024 ** 2), ("GB", 1024 ** 3)):
        if n < size * 1024 or unit == "GB":
            return f"{n / size:.1f} {unit}"
    return f"{n} bytes"


def _candidate_details(db: AccountSyncDB, nid: int,
                       local_path_of: Optional[Callable[[int], Optional[str]]]) -> str:
    """What tells one of several same-name items apart: kind, item count or
    size, changed date, and where it is synced."""
    cl = db.get_cl_item(nid)
    out: List[str] = []
    if cl is None:
        return ""
    if cl.cl_type in (CloudItemType.FOLDER.value, CloudItemType.SPECIAL.value):
        count = len(db.get_cl_children(nid))
        out += ["folder", f"{count} item" if count == 1 else f"{count} items"]
    elif cl.cl_type == CloudItemType.GOOGLE.value:
        out.append(GOOGLE_KINDS.get(cl.cl_mime_type or "", "Google file"))
    else:
        out += ["file", _size_text(int(cl.cl_size or 0))]
    if cl.cl_mtime:
        out.append("changed " + datetime.fromtimestamp(cl.cl_mtime).strftime("%Y-%m-%d %H:%M"))
    if db.get_fs_item(nid) is None:
        out.append("not synced")
    else:
        where = local_path_of(nid) if local_path_of is not None else None
        out.append(f"synced in {where}" if where else "synced")
    return ", ".join(out)


def written_path(db: AccountSyncDB, nid: int) -> str:
    """The Drive path of a node, written from its tree (for text only: two
    items with one name have the same path)."""
    names: List[str] = []
    cur: Optional[int] = nid
    for _ in range(100000):
        node = db.get_node(cur) if cur is not None else None
        if node is None:
            break
        if node.parent_id is None:
            if cur in TREE_TITLES:
                return drive_path_text(DrivePath(cur, None, tuple(reversed(names))))
            break
        cl = db.get_cl_item(cur)
        names.append(cl.cl_name if cl else "?")
        cur = node.parent_id
    return "/".join(escape_name(n) for n in reversed(names))


def _rest_matches(db: AccountSyncDB, nid: int, rest: tuple) -> List[int]:
    """Every item that `rest` names below `nid`, by exact names along every
    branch; empty when it names nothing there."""
    cur = [nid]
    for name in rest:
        cur = [c for n in cur for c, cl in db.get_cl_children(n).items() if cl.cl_name == name]
        if not cur:
            return []
    return cur


def _first_missing(db: AccountSyncDB, nid: int, rest: tuple) -> tuple:
    """The names of `rest` below `nid` down to the first that matches nothing."""
    for i in range(len(rest)):
        if not _rest_matches(db, nid, rest[:i + 1]):
            return rest[:i + 1]
    return rest


def ambiguity_message(db: AccountSyncDB, parent: DrivePath, name: str, candidates: List[int],
                      rest: tuple, full: str,
                      local_path_of: Optional[Callable[[int], Optional[str]]] = None) -> Tuple[str, bool]:
    """The error for several items named `name` in `parent`, and whether any
    path is offered. Every path printed under "Use one of these paths" is
    the own id: of an item the requested path means, resolved to the end
    under each candidate, so it names exactly that item whatever else has
    its name; its path in Drive and what tells it apart follow as text. A
    candidate under which the rest names nothing is listed after them as
    text, with no path. It prints no command."""
    rows: List[Tuple[str, str]] = []
    missing: List[str] = []
    for nid in candidates:
        cl = db.get_cl_item(nid)
        cl_id = cl.cl_id if cl else str(nid)
        finals = _rest_matches(db, nid, tuple(rest))
        for f in finals:
            fcl = db.get_cl_item(f)
            text = drive_path_text(DrivePath(None, fcl.cl_id if fcl else str(f), ()))
            rows.append((shlex.quote(text), f"{written_path(db, f)}: {_candidate_details(db, f, local_path_of)}"))
        if not finals:
            what = "/".join(escape_name(n) for n in _first_missing(db, nid, tuple(rest)))
            missing.append(f"  {escape_name(name)} (id {cl_id}): {_candidate_details(db, nid, local_path_of)}; "
                           f"no '{what}' inside")
    here = drive_path_text(parent)
    if rows:
        width = max(len(r[0]) for r in rows)
        lines = [f"Several items are named '{escape_name(name)}' in {here}. Use one of these paths:"]
        lines += [f"  {p.ljust(width)}    {d}".rstrip() for p, d in rows]
        if missing:
            lines.append(f"Also named '{escape_name(name)}', with no item of your path inside:")
    else:
        lines = [f"No item '{full}': several items are named '{escape_name(name)}' in {here}, and none of them "
                 f"holds the rest of the path:"]
    return "\n".join(lines + missing), bool(rows)


def find_drive_item(db: AccountSyncDB, path: DrivePath,
                    local_path_of: Optional[Callable[[int], Optional[str]]] = None) -> int:
    """The node id of the one item `path` names (a tree's root id for a
    tree name alone), or PathError: no such item (with the one item whose
    name differs only in case, if there is one), a file used as a folder,
    or AmbiguousPathError when two or more items match a part. Nothing is
    ever picked from several matches. `local_path_of(node_id)` gives the
    local place shown for a synced candidate."""
    if path.cl_id is not None:
        node = db.get_node_by_cl_id(path.cl_id)
        if node is None:
            raise PathError(f"No item has the id {path.cl_id}.")
        cur = node.node_id
    else:
        if path.tree is None:
            raise PathError("A Drive path needs a tree or an id: part.")
        cur = path.tree
    for i, name in enumerate(path.names):
        here = DrivePath(path.tree, path.cl_id, path.names[:i])
        cl_cur = db.get_cl_item(cur) if cur >= 0 else None
        if cl_cur is not None and cl_cur.cl_type not in (CloudItemType.FOLDER.value, CloudItemType.SPECIAL.value):
            raise PathError(f"'{drive_path_text(here)}' is a file, not a folder.")
        children = db.get_cl_children(cur)
        hits = [nid for nid, cl in children.items() if cl.cl_name == name]
        if not hits:
            msg = f"No item '{drive_path_text(DrivePath(path.tree, path.cl_id, path.names[:i + 1]))}'."
            folded = [cl.cl_name for cl in children.values() if cl.cl_name.casefold() == name.casefold()]
            if len(folded) == 1:
                maybe = DrivePath(path.tree, path.cl_id, path.names[:i] + (folded[0],))
                msg += f" Did you mean '{drive_path_text(maybe)}'?"
            raise PathError(msg)
        if len(hits) > 1:
            hits.sort(key=lambda n: (children[n].cl_mtime or 0.0, children[n].cl_id))
            text, offered = ambiguity_message(db, here, name, hits, path.names[i + 1:], drive_path_text(path),
                                              local_path_of)
            if not offered:
                raise PathError(text)
            raise AmbiguousPathError(text, hits)
        cur = hits[0]
    return cur
