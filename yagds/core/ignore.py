from __future__ import annotations

import logging
import os
import re
import stat
import time
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple, Union

from .config import (
    is_excluded_file,
    is_temp_download_file,
    is_test_mode,
)
from .db import AccountSyncDB
from .models import (
    ErrorNotice,
)

logger = logging.getLogger(__name__)

# Filesystem constants
MAX_NAME_BYTES = 241
INVALID_WINDOWS_CHARS = '\\/:*?"<>|\n' + "".join(chr(i) for i in range(32))
FS_TYPES_NTFS_COMPATIBLE = {"vfat", "ntfs", "exfat", "fuseblk", "msdos", "cifs", "smbfs"}


def get_mount_fs_type(path: Union[str, Path]) -> str:
    """Detect the underlying filesystem type for a given path from /proc/mounts.
    In test mode, YAGDS_TEST_FS_TYPE stands in for the mount's type (the
    tests cannot mount a VFAT or NTFS volume)."""
    forced = os.environ.get("YAGDS_TEST_FS_TYPE")
    if forced and is_test_mode():
        return forced.lower()
    resolved = Path(path).resolve()
    try:
        if not os.path.isfile("/proc/mounts"):
            return "ext4"
        now = time.monotonic()
        read_at = _MOUNTS_CACHE.get("read_at", 0.0)
        if _MOUNTS_CACHE.get("text") is not None and now - read_at < 1.0:
            text = _MOUNTS_CACHE["text"]  # read at most once a second
        else:
            with open("/proc/mounts", "r", encoding="utf-8", errors="replace") as f:
                text = f.read()
            read_at = now
        # Called for every local name: the parsed table (mount points
        # resolved once) and the answers are kept while /proc/mounts is
        # unchanged (a 5,000-item folder spent seconds here).
        if _MOUNTS_CACHE.get("text") != text:
            table = []
            for line in text.splitlines():
                parts = line.split()
                if len(parts) >= 3:
                    try:
                        table.append((parts[1], Path(parts[1]).resolve(), parts[2]))
                    except Exception:
                        continue
            _MOUNTS_CACHE.clear()
            _MOUNTS_CACHE.update(text=text, table=table, answers={})
        _MOUNTS_CACHE["read_at"] = read_at
        answers = _MOUNTS_CACHE["answers"]
        hit = answers.get(resolved)
        if hit is not None:
            return hit
        best_mount = ""
        best_fs = "ext4"
        parents = set(resolved.parents)
        for mount_point, mount_path, fstype in _MOUNTS_CACHE["table"]:
            if resolved == mount_path or mount_path in parents:
                if len(mount_point) > len(best_mount):
                    best_mount = mount_point
                    best_fs = fstype
        if len(answers) > 4096:
            answers.clear()
        answers[resolved] = best_fs.lower()
        return best_fs.lower()
    except Exception:
        return "ext4"


_MOUNTS_CACHE: dict = {}


def sanitize_fs_name(
    name: str,
    fs_type: Optional[str] = None,
    path: Optional[Union[str, Path]] = None,
) -> str:
    """
    Sanitize a filename to be safe for filesystem creation.

    On Linux native filesystems (ext4/apfs/btrfs/xfs), slashes '/' are replaced with '_'.
    On Windows-compatible mounts (vfat, ntfs, exfat, fuseblk), Windows forbidden characters
    and ASCII control characters are replaced with '_'.
    Trailing spaces and dots are stripped to avoid filesystem issues.
    """
    if fs_type is None and path is not None:
        fs_type = get_mount_fs_type(path)
    fs_type_lower = (fs_type or "ext4").lower()

    if fs_type_lower in FS_TYPES_NTFS_COMPATIBLE:
        trans_map = dict.fromkeys(map(ord, INVALID_WINDOWS_CHARS), "_")
    else:
        trans_map = {ord("/"): "_"}

    sanitized = str(name).translate(trans_map).rstrip(" ")
    if not sanitized or sanitized in {".", ".."}:
        sanitized = "_" + sanitized
    return sanitized


def truncate_utf8_name(name: str, max_bytes: int = MAX_NAME_BYTES) -> str:
    """
    Shorten a name longer than max_bytes (UTF-8) like this: name[:n] + '...' + name[-n:], with n
    starting at 119 and decreasing by one until the result fits. Slices are
    by characters and always taken from the original name; the extension is
    not split off (the last n characters keep it).
    """
    if len(name.encode("utf-8")) <= max_bytes:
        return name
    n = 119
    while n > 0:
        candidate = f"{name[:n]}...{name[-n:]}"
        if len(candidate.encode("utf-8")) <= max_bytes:
            return candidate
        n -= 1
    return "..."


def resolve_collision_name(
    parent_path: Union[str, Path],
    name: str,
    existing_names: Optional[Set[str]] = None,
    max_tries: int = 1024,
    own_ino: Optional[Tuple[int, int]] = None,
) -> str:
    """
    Resolve duplicate filename collisions in the same directory up to 1023 tries
    using 'base (2).ext', 'base (3).ext', ... (the counter starts at 1 and the suffix is only added above 1).

    Ensures the resulting name is sanitized, truncated, and does not conflict
    with existing directory contents or the provided existing_names set. A
    candidate held by the entry with `own_ino` ((st_dev, st_ino)) counts as
    free, so an item never collides with itself.
    """
    clean_name = truncate_utf8_name(sanitize_fs_name(name, path=parent_path))
    base, ext = os.path.splitext(clean_name)

    # Helper to check collision against set or filesystem
    existing_lower = {x.lower() for x in existing_names} if existing_names is not None else None

    def exists_check(cand: str) -> bool:
        if existing_names is not None:
            if cand in existing_names:
                return True
            if existing_lower is not None and cand.lower() in existing_lower:
                return True
        full_p = Path(parent_path) / cand
        try:
            st = os.lstat(full_p)
        except (FileNotFoundError, OSError):
            return False
        if own_ino is not None and (st.st_dev, st.st_ino) == tuple(own_ino):
            return False
        return True

    if not exists_check(clean_name):
        return clean_name

    for tries in range(2, max_tries):
        # The suffix goes after truncation (at most 241 + 7 bytes, under
        # NAME_MAX = 255), before the extension.
        candidate = f"{base} ({tries}){ext}"
        if not exists_check(candidate):
            return candidate

    raise RuntimeError(
        f"Cannot resolve filename collision for {name!r} under {parent_path!r} within {max_tries} tries"
    )


class GitWildMatchPattern:
    """Represents a compiled gitignore-style pattern rule."""

    def __init__(self, raw_pattern: str) -> None:
        self.raw = raw_pattern
        self.negated = False
        self.directory_only = False
        self.anchored = False
        self.regex: re.Pattern = re.compile(r"$^")  # default non-matching
        self._parse()

    def _parse(self) -> None:
        line = self.raw.rstrip(" \r\n")
        if not line or line.startswith("#"):
            return

        if line.startswith("!"):
            self.negated = True
            line = line[1:]

        if line.endswith("/"):
            self.directory_only = True
            line = line[:-1]

        if line.startswith("/"):
            self.anchored = True
            line = line[1:]
        elif "/" in line:
            self.anchored = True

        self.pattern_str = line
        self.regex = self._compile(line)

    def _compile(self, pattern: str) -> re.Pattern:
        parts = pattern.split("/")
        if pattern.startswith("**/"):
            rest_regex = "/".join(self._segment_to_regex(p) for p in parts[1:])
            pattern_regex = f"^(?:.+/)?{rest_regex}$"
        elif pattern.endswith("/**"):
            prefix_regex = "/".join(self._segment_to_regex(p) for p in parts[:-1])
            pattern_regex = f"^{prefix_regex}(?:/.*)?$"
        else:
            translated: List[str] = []
            for p in parts:
                if p == "**":
                    translated.append("(?:.+/)?")
                else:
                    translated.append(self._segment_to_regex(p))

            joined = ""
            for seg in translated:
                if seg == "(?:.+/)?":
                    if joined.endswith("/"):
                        joined = joined[:-1] + "/(?:.+/)?"
                    else:
                        joined = (joined + "/" if joined else "") + "(?:.+/)?"
                else:
                    if joined.endswith("/") or joined.endswith("(?:.+/)?"):
                        joined += seg
                    else:
                        joined = (joined + "/" if joined else "") + seg

            if self.anchored:
                pattern_regex = f"^{joined}$"
            else:
                pattern_regex = f"(?:^|/){joined}$"

        return re.compile(pattern_regex)

    @staticmethod
    def _segment_to_regex(seg: str) -> str:
        res: List[str] = []
        i = 0
        n = len(seg)
        while i < n:
            c = seg[i]
            if c == "*":
                res.append("[^/]*")
                i += 1
            elif c == "?":
                res.append("[^/]")
                i += 1
            elif c == "[":
                j = i + 1
                if j < n and seg[j] == "!":
                    j += 1
                if j < n and seg[j] == "]":
                    j += 1
                while j < n and seg[j] != "]":
                    j += 1
                if j < n:
                    bracket_content = seg[i + 1 : j]
                    if bracket_content.startswith("!"):
                        bracket_content = "^" + bracket_content[1:]
                    res.append(f"[{bracket_content}]")
                    i = j + 1
                else:
                    res.append(re.escape(c))
                    i += 1
            else:
                res.append(re.escape(c))
                i += 1
        return "".join(res)


# the second option also
# saves show_symlink_prompts false.
SYMLINK_NOTICE_OPTIONS = ("DISMISS", "DISMISS_AND_DONT_SHOW_AGAIN")


SYMLINK_NOTICE = "SYMLINK_NOT_SUPPORTED"
SYMLINK_NAMES_SHOWN = 5


def symlink_message(path: Any) -> str:
    return f"{path} was not uploaded because syncing symlinks is not supported."


def _symlinks_in(folder: Path) -> List[str]:
    try:
        with os.scandir(folder) as it:
            return sorted(e.name for e in it if e.is_symlink())
    except OSError:
        return []


def symlink_folder_message(folder: Any, names: List[str]) -> str:
    """The text of a folder's symlink notice: the message for one
    symlink, else how many and up to SYMLINK_NAMES_SHOWN names."""
    if len(names) == 1:
        return symlink_message(Path(folder) / names[0])
    shown = ", ".join(names[:SYMLINK_NAMES_SHOWN])
    more = len(names) - SYMLINK_NAMES_SHOWN
    return (f"{len(names)} symlinks in {folder} were not synced because syncing symlinks is not supported: "
            f"{shown}" + (f" and {more} more." if more > 0 else "."))


def post_symlink_notice(db: "AccountSyncDB", link: Any, node_id: Optional[int] = None) -> None:
    """One SYMLINK_NOT_SUPPORTED notice per folder, not one per symlink
    (for example 29 for a node_modules/.bin). Its path is the folder; its
    text counts the folder's symlinks as they are on disk now (so a scan
    that meets the same ones again changes nothing) and names up to five.
    A notice already there for the folder is updated in place (same id,
    same age); a dismissed one is posted again when a symlink is next met,
    as a per-symlink notice was."""
    link = Path(link)
    folder = link.parent
    names = _symlinks_in(folder)
    if link.name not in names:
        names = sorted(names + [link.name])
    message = symlink_folder_message(folder, names)
    for n in db.list_notices():
        if n.error_type == SYMLINK_NOTICE and n.path == str(folder):
            if n.message != message:
                n.message = message
                db.add_notice(n)
            return
    db.add_notice(ErrorNotice(node_id=node_id, error_type=SYMLINK_NOTICE, message=message, path=str(folder),
                              options=list(SYMLINK_NOTICE_OPTIONS)))


class IgnoreMatcher:
    """
    Evaluates file and directory paths against built-in exclusion rules,
    symlink restrictions, and user-configured gitignore pattern lists.
    """

    def __init__(
        self,
        rules_text: str = "",
        db: Optional[AccountSyncDB] = None,
        show_symlink_prompts: bool = True,
    ) -> None:
        self.rules_text = rules_text
        self.db = db
        self.show_symlink_prompts = show_symlink_prompts
        self.rules: List[GitWildMatchPattern] = []
        self._load_rules(rules_text)
        # the account's base folders (set by the engine). Rules
        # match the path relative to the base folder that holds it, so
        # anchored rules ("/top.txt", "A/b.txt") and folder rules apply to
        # the whole path, not only the name.
        self.bases: Optional[Callable[[], Iterable[Path]]] = None
        # show_symlink_prompts, read when a symlink is met (set by the
        # engine to read the stored setting; the constructor value otherwise).
        self.symlink_prompts: Optional[Callable[[], bool]] = None
        self._special_seen: Set[str] = set()

    def _load_rules(self, text: str) -> None:
        self.rules.clear()
        if not text:
            return
        for line in text.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            self.rules.append(GitWildMatchPattern(stripped))

    def update_rules(self, rules_text: str) -> None:
        """Update parsed rules from raw gitignore text."""
        self.rules_text = rules_text
        self._load_rules(rules_text)

    def is_symlink(self, path: Union[str, Path]) -> bool:
        """Return True if path points to a symbolic link via os.lstat."""
        try:
            st = os.lstat(path)
            return stat.S_ISLNK(st.st_mode)
        except (OSError, ValueError):
            return False

    def is_ignored(
        self,
        path: Union[str, Path],
        is_dir: bool = False,
        full_path: Optional[Union[str, Path]] = None,
        sync_root: Optional[Union[str, Path]] = None,
    ) -> bool:
        """
        Check if a file or directory is ignored by built-in filters, symlink check,
        or user-configured gitignore pattern rules.
        """
        p_obj = Path(path)
        name = p_obj.name

        # 1. Built-in temporary and system file exclusions
        if is_temp_download_file(name) or is_excluded_file(name):
            return True

        target_stat_path = full_path or path

        # 1b. Special files: a FIFO, socket or device is never
        # synced (a FIFO is never opened: it would block). Logged once.
        if self._is_special(target_stat_path):
            return True

        # 2. Check for symlinks
        if self.is_symlink(target_stat_path):
            if self.prompts_for_symlinks() and self.db is not None:
                # noticed while not dismissed, however often scans
                # and events look at it; one notice per folder.
                post_symlink_notice(self.db, target_stat_path)
            return True

        # 3. Resolve relative path for gitignore matching
        return self._user_rules_decide(self._rel_path(p_obj, sync_root), is_dir)

    def prompts_for_symlinks(self) -> bool:
        if self.symlink_prompts is not None:
            return self.symlink_prompts()
        return self.show_symlink_prompts

    def _rel_path(self, p_obj: Path, sync_root: Optional[Union[str, Path]] = None) -> str:
        """The path the rules see: relative to `sync_root`, else to the
        innermost base folder that holds it, else the name."""
        if sync_root and p_obj.is_absolute():
            try:
                return p_obj.resolve().relative_to(Path(sync_root).resolve()).as_posix()
            except ValueError:
                return p_obj.name
        if p_obj.is_absolute():
            best: Optional[Path] = None
            if self.bases is not None:
                try:
                    for base in self.bases():
                        base = Path(base)
                        if (base == p_obj or base in p_obj.parents) and (
                                best is None or len(base.parts) > len(best.parts)):
                            best = base
                except Exception:
                    best = None
            if best is not None:
                return p_obj.relative_to(best).as_posix()
            return p_obj.name
        return p_obj.as_posix()

    def ignores_drive_path(self, path: Path, is_dir: bool = False) -> bool:
        """Check a proposed local name without inspecting an existing entry at that path."""
        return (is_temp_download_file(path.name) or is_excluded_file(path.name)
                or self.rules_match(path, is_dir=is_dir))

    def rules_match(self, path: Union[str, Path], is_dir: bool = False) -> bool:
        """The user rules alone (no built-in exclusions, no lstat): used for
        a cloud item's would-be local path."""
        if not self.rules:
            return False
        return self._user_rules_decide(self._rel_path(Path(path)), is_dir)

    def _user_rules_decide(self, rel: str, is_dir: bool) -> bool:
        if not rel or rel == ".":
            return False

        # 4. Check item itself against user rules first (allowing explicit negation)
        item_decision: Optional[bool] = None
        for rule in self.rules:
            if rule.directory_only and not is_dir:
                continue
            if rule.regex.search(rel):
                item_decision = not rule.negated

        if item_decision is False:
            return False
        if item_decision is True:
            return True

        # 5. Check parent directory prefixes (if an ancestor directory is ignored)
        parts = rel.split("/")
        prefix = ""
        for i in range(len(parts) - 1):
            prefix = (prefix + "/" + parts[i]) if prefix else parts[i]
            if self._matches_user_rules(prefix, is_dir=True):
                return True

        return False

    def _is_special(self, path: Union[str, Path]) -> bool:
        try:
            mode = os.lstat(path).st_mode
        except (OSError, ValueError):
            return False
        if stat.S_ISREG(mode) or stat.S_ISDIR(mode) or stat.S_ISLNK(mode):
            return False
        key = str(path)
        if key not in self._special_seen:
            self._special_seen.add(key)
            logger.info("Not syncing %s: it is not a regular file, folder or symlink (a FIFO, socket or device)",
                        key)
        return True

    def is_rule_ignored_dir(self, path: Union[str, Path]) -> bool:
        """A real folder (not a symlink, not a built-in excluded name such as
        a trash folder) that the user's ignore rules match, as `is_ignored`
        matches it."""
        p = Path(path)
        name = p.name
        if not self.rules or not name or is_temp_download_file(name) or is_excluded_file(name):
            return False
        try:
            if not stat.S_ISDIR(os.lstat(p).st_mode):
                return False
        except (OSError, ValueError):
            return False
        return self.rules_match(p, is_dir=True)

    def _matches_user_rules(self, rel_path: str, is_dir: bool) -> bool:
        """Evaluate a relative path against the user rules in sequential order."""
        ignored = False
        for rule in self.rules:
            if rule.directory_only and not is_dir:
                continue
            if rule.regex.search(rel_path):
                if rule.negated:
                    ignored = False
                else:
                    ignored = True
        return ignored


def index_rule_ignored_trees(dirs: Iterable[Path], matcher: IgnoreMatcher,
                             limit: int = 50000) -> Tuple[Dict[str, Tuple[Path, bool]], bool]:
    """where synced items moved into ignored
    folders are. 'dev/ino' -> (path, is_dir) of every file and folder below
    each folder found directly in `dirs` (the watched folders) that the
    user's ignore rules match (`is_rule_ignored_dir`). Symlinks, built-in
    excluded folders and other accounts' base folders are not entered.
    Stops after `limit` entries; the second value says whether it read
    everything."""
    index: Dict[str, Tuple[Path, bool]] = {}
    count = 0
    for d in dirs:
        try:
            with os.scandir(d) as it:
                tops = [Path(e.path) for e in it if e.is_dir(follow_symlinks=False)]
        except OSError:
            continue
        stack = [t for t in tops if matcher.is_rule_ignored_dir(t)]
        while stack:
            cur = stack.pop()
            try:
                with os.scandir(cur) as it:
                    ents = list(it)
            except OSError:
                continue
            for e in ents:
                count += 1
                if count > limit:
                    return index, False
                try:
                    st = e.stat(follow_symlinks=False)
                except OSError:
                    continue
                is_dir = stat.S_ISDIR(st.st_mode)
                if not is_dir and not stat.S_ISREG(st.st_mode):
                    continue
                ep = Path(e.path)
                index[f"{st.st_dev}/{st.st_ino}"] = (ep, is_dir)
                if is_dir:
                    stack.append(ep)
    return index, True
