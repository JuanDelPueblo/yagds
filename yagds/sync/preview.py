"""Compare a mapped folder without scheduling work.

Use Drive ids to join the current listing to the saved tree. Node numbers
are private to each tree. On disk the regular scan plan assigns each entry
to at most one saved row, including moves into newly created directories.
"""
from __future__ import annotations

from collections import defaultdict
from pathlib import Path

from ..core.ignore import index_rule_ignored_trees, resolve_collision_name
from ..core.models import CloudItem, CloudItemType
from ..core.yaml_config import MODE_DOWNLOAD_ONLY, MODE_UPLOAD_ONLY
from ..drive.client import NotFoundError
from ..drive.poller import process_resources
from .adoption import matches_blob, unsuffixed_name
from .cloud_to_local import cloud_content_differs
from .context import AccountSyncContext
from .fsops import require_trash
from .gdocs import is_gdlink_name, is_link_file_name
from .scan_identity import _hash_entries
from .scan_plan import DIR, REG, Entry, Row, decide, join, name_of, parent_of


def mapped_moves(saved, current, moved, names, cfg, paths):
    """Match a move across mappings before either folder treats it as an add or removal."""
    moves = {}
    for nid in moved:
        source_top = saved.ext_top_of(nid)
        if not source_top or source_top == nid:
            continue
        root = current.db.get_node_by_cl_id(saved.cloud_id_of(source_top))
        source = names.get(root.node_id) if root else None
        if not source or cfg.folder_mode(source) == MODE_UPLOAD_ONLY:
            continue
        base = cfg.folders[source].resolve()
        if base != saved.top_base_path(source_top):
            continue
        old = saved.db.get_cl_item(nid)
        node = current.db.get_node_by_cl_id(old.cl_id)
        chain = []
        while node and node.node_id not in names:
            chain.append(current.db.get_cl_item(node.node_id))
            node = current.db.get_node(node.parent_id) if node.parent_id else None
        if not node or not chain:
            continue
        dest = names[node.node_id]
        if dest == source or cfg.folder_mode(dest) == MODE_UPLOAD_ONLY:
            continue
        if paths and source not in paths and dest not in paths:
            continue
        original = saved.get_fs_path(nid)
        if not original:
            continue
        local = Path(original)
        if not local.exists() or local.is_symlink():
            continue
        directory = cfg.folders[dest]
        for parent in reversed(chain[1:]):
            directory /= current.local_name_for(parent, directory)
        name = local.name if old.cl_name == chain[0].cl_name else current.local_name_for(chain[0], directory)
        target = directory / resolve_collision_name(directory, name)
        moves[old.cl_id] = dict(source_remote=source, destination_remote=dest,
                                path=str(local.relative_to(base)),
                                destination=str(target.relative_to(cfg.folders[dest])),
                                report_in=source if not paths or source in paths else dest)
    return moves


class Preview:
    def __init__(self, saved: AccountSyncContext, current: AccountSyncContext,
                 remote: str, local: Path, mode: str, moves: dict, missing: dict, progress):
        self.saved = saved
        self.current = current
        self.remote = remote
        self.moves = moves
        self.missing = missing
        self.progress = progress
        self.held_moves = set()
        self.base = local
        self.upload_only = mode == MODE_UPLOAD_ONLY
        self.download_only = mode == MODE_DOWNLOAD_ONLY
        self.items = []
        self.hashes = {}
        self.reserved = defaultdict(set)
        self.skipped = set()
        self.links = {}
        self.numbered = defaultdict(list)

    def add(self, action: str, path: str, reason: str, cl: CloudItem | None = None,
            side: str | None = None, destination: str | None = None, size: int | None = None,
            folder: bool = False) -> None:
        if cl and cl.cl_type == CloudItemType.FOLDER.value:
            folder = True
        self.items.append(dict(action=action, side=side, path=path, destination=destination,
                               size=size, reason=reason, type="folder" if folder else "file",
                               drive_id=cl.cl_id if cl else None))

    def digest(self, entry: Entry) -> str:
        if entry.path not in self.hashes:
            self.hashes.update(_hash_entries(self.base, [entry]))
            self.progress.comparing(self.remote, len(self.hashes))
        if entry.path not in self.hashes:
            raise OSError(f"Could not read a stable copy of {self.base / entry.path}. Run the preview again.")
        return self.hashes[entry.path]

    async def compare(self, top: int | None) -> list[dict]:
        if top is None:
            self.add("blocked", ".", "Check the Drive folder name or use its id", folder=True)
            return self.items
        fid = self.current.cloud_id_of(top)
        old = self.saved.db.get_node_by_cl_id(fid)
        # A changed local path is a fresh adoption, not a mass deletion.
        existing = (old and self.saved.is_ext_top(old.node_id)
                    and self.saved.top_base_path(old.node_id) == self.base.resolve())
        if self.base.is_symlink() or (self.base.exists() and not self.base.is_dir()):
            self.add("blocked", ".", "Choose a local folder", folder=True)
            return self.items
        if existing and self.saved.top_halted(old.node_id):
            self.add("blocked", ".", "The synced folder is missing or empty", folder=True)
            return self.items
        try:
            require_trash(self.base, preview=True)
        except OSError as exc:
            self.add("blocked", ".", str(exc), folder=True)
            return self.items
        if not self.base.exists():
            self.add("create", ".", "New mapping", self.current.db.get_cl_item(top), "local")
            entries, unknown = [], set()
        else:
            entries, unknown = await self.saved._collect(self.base, self.base, preview=True)
        rows = []
        if existing:
            rows = self.saved._snapshot_rows(old.node_id, "", entries, old.node_id, self.base)
        self.entries = {e.path: e for e in entries}
        self.rows = {r.node_id: r for r in rows}
        self.tracked = {self.saved.cloud_id_of(r.node_id): r for r in rows}
        self.plan = decide("", old.node_id if existing else top, rows, entries, unknown,
                           proof=lambda r, e: bool(r.md5 and self.digest(e) == r.md5))
        self.claimed = set(self.plan.locations.values())
        self.kept_dirs = {r.path for r in rows if r.is_dir and self.saved.is_cloud_delete_kept(r.node_id)
                          and self.plan.locations.get(r.node_id) == r.path}
        self.ignored = {}
        if self.plan.of("gone") and self.saved.ignore_matcher.rules:
            # A move into an ignored subtree must never appear as a Drive trash.
            dirs = {self.base / parent_of(e.path) for e in entries if e.ignored and e.kind == DIR}
            self.ignored, complete = index_rule_ignored_trees(dirs, self.saved.ignore_matcher)
            if not complete:
                raise ValueError(f"Could not check all ignored files under {self.base} for moves.")
        adopting = not existing or self.saved.ext_needs_adoption(old.node_id)
        for e in entries:
            if e.ignored or e.path in self.claimed or e.kind != REG:
                continue
            if e.doc_id:
                self.links[parent_of(e.path), e.doc_id] = e
            if (adopting or not self.download_only) and not is_link_file_name(e.path):
                original = unsuffixed_name(name_of(e.path))
                if original:
                    self.numbered[join(parent_of(e.path), original)].append(e)
        if existing and not (self.download_only or self.upload_only):
            self.project_moves()
        self.folders = {top: ""}
        self.seen = set()
        self.walk(top)
        for row in sorted(rows, key=lambda r: r.path.count("/")):
            if row.node_id not in self.seen and not self.skip(self.plan.locations.get(row.node_id, row.path)):
                await self.removed(row)
        for e in sorted(entries, key=lambda e: e.path):
            if e.ignored or e.path in self.claimed or e.kind not in (REG, DIR) or self.skip(e.path):
                continue
            self.local_add(e)
        return sorted(self.items, key=lambda a: (a["path"], a["action"], a["drive_id"] or ""))

    def project_moves(self):
        """Model the scan before the daemon applies pending Drive deletes.

        Both databases are private snapshots. Only the local snapshot needs
        new names for the removal planner. An incoming move into a deleted
        folder is given back to its original Drive parent instead.
        """
        # RemoveLocalItem gives back only moves that came from outside
        # the tree being removed. A move between two of its descendants
        # is still part of that same trash operation.
        deleted_dirs = {self.plan.locations[r.node_id] for fid, r in self.tracked.items()
                        if r.is_dir and fid in self.missing and r.node_id in self.plan.locations}
        restored = []
        for op in self.plan.of("move"):
            fid = self.saved.cloud_id_of(op.node_id)
            dest = self.saved.cloud_id_of(op.parent_id)
            if dest in self.missing:
                root = parent_of(op.path)
                while parent_of(root) in deleted_dirs:
                    root = parent_of(root)
                source = self.plan.locations.get(self.rows[op.node_id].parent_id, "")
                if source != root and not source.startswith(root + "/"):
                    self.held_moves.add(op.node_id)
                    continue
            if fid not in self.missing:
                continue
            self.saved.db.update_synced_item(node_id=op.node_id, node={"parent_id": op.parent_id},
                                             fs={"fs_name": name_of(op.path)})
            info = self.missing[fid]
            if info and not info.get("explicitlyTrashed", True) and dest not in self.missing:
                # A move out of an indirectly trashed tree restores its
                # children, except those explicitly trashed in Drive.
                restored.append(dict(info, parents=[dest], trashed=False))
        if restored:
            children = defaultdict(list)
            for info in self.missing.values():
                if info and not info.get("explicitlyTrashed", True):
                    for parent in info.get("parents", []):
                        children[parent].append(info)
            visited = {f["id"] for f in restored}
            for f in restored:
                for child in children[f["id"]]:
                    if child["id"] not in visited:
                        visited.add(child["id"])
                        restored.append(dict(child, trashed=False))
            process_resources(self.current.db, restored)

    def skip(self, path: str) -> bool:
        while path:
            if path in self.skipped:
                return True
            path = parent_of(path)
        return False

    def walk(self, top: int) -> None:
        queue = [top]
        while queue:
            parent = queue.pop()
            directory = self.folders[parent]
            children = self.current.db.get_cl_children(parent)
            groups = defaultdict(list)
            for cl in children.values():
                name = self.current.local_name_for(cl, self.base / directory)
                groups[name].append(cl)
            for name, siblings in groups.items():
                path = join(directory, name)
                e = self.entries.get(path)
                # Among duplicate Drive names, match the identical file first.
                if len(siblings) > 1 and e and e.kind == REG and not e.ignored:
                    digest = self.digest(e)
                    siblings.sort(key=lambda c: not matches_blob(c, digest))
                # A literal Drive name takes precedence over a numbered copy.
                candidates = [entry for entry in self.numbered.get(path, ())
                              if name_of(entry.path) not in groups]
                for cl in siblings:
                    sub = self.child(cl, path, self.current.cloud_id_of(parent), candidates)
                    if sub is not None:
                        self.folders[cl.node_id] = sub
                        queue.append(cl.node_id)

    def free(self, path: str) -> str:
        parent = parent_of(path)
        name = name_of(path)
        if path in self.entries or name in self.reserved[parent]:
            name = resolve_collision_name(self.base / parent, name, self.reserved[parent])
        self.reserved[parent].add(name)
        return join(parent, name)

    def mapped_move(self, cl: CloudItem) -> bool:
        move = self.moves.get(cl.cl_id)
        if not move:
            return False
        if self.remote == move["report_in"]:
            self.add("move", move["path"], "Moved between Drive folders", cl, "local", move["destination"])
            self.items[-1].update(source_remote=move["source_remote"], destination_remote=move["destination_remote"])
        return True

    def child(self, cl: CloudItem, path: str, parent_id: str, candidates: list[Entry]) -> str | None:
        if self.mapped_move(cl):
            return None
        row = self.tracked.get(cl.cl_id)
        if row:
            self.seen.add(row.node_id)
        folder = cl.cl_type == CloudItemType.FOLDER.value
        if self.saved.ignore_matcher.ignores_drive_path(self.base / path, is_dir=folder):
            self.skipped.add(path)
            return None
        if row:
            if row.is_dir and self.saved.unmounted_above(row.node_id):
                self.skipped.add(row.path)
                self.add("blocked", row.path, "Storage is not mounted", cl)
                return None
            if self.saved.db.get_conflict(row.node_id):
                self.add("conflict", row.path, "Waiting for a decision", cl)
                return None
            return self.tracked_child(row, cl, path, parent_id)
        e = self.entries.get(path)
        google = cl.cl_type == CloudItemType.GOOGLE.value
        if google and not e:
            link = self.links.get((parent_of(path), cl.cl_id))
            if link and link.path not in self.claimed:
                self.claimed.add(link.path)
                self.add("move", link.path, "Match Google link by id", cl, "local", self.free(path))
                return None
        if e and e.kind == (DIR if folder else REG) and not e.ignored and path not in self.claimed:
            self.claimed.add(path)
            if folder:
                return path
            equal = e.doc_id == cl.cl_id if google else matches_blob(cl, self.digest(e))
            if equal:
                self.add("equal", path, "Matches Drive", cl, size=e.size)
            else:
                self.add("conflict", path, "Same name with different content", cl)
            return None
        if cl.cl_type == CloudItemType.BLOB.value:
            for candidate in candidates:
                if candidate.path not in self.claimed and matches_blob(cl, self.digest(candidate)):
                    self.claimed.add(candidate.path)
                    self.add("equal", candidate.path, "Matches Drive", cl, size=candidate.size)
                    return None
        if self.upload_only:
            self.add("blocked", path, "Upload-only folder", cl, "local")
            return None
        path = self.free(path)
        self.add("create" if folder else "download", path, "Only in Drive", cl, "local", size=cl.cl_size)
        return path if folder else None

    def tracked_child(self, row: Row, cl: CloudItem, target: str, parent_id: str) -> str | None:
        old = self.saved.db.get_cl_item(row.node_id)
        fate = self.plan.fates[row.node_id]
        changed = not row.is_dir and cloud_content_differs(cl, old)
        remote_move = self.saved.cloud_id_of(row.parent_id) != parent_id or cl.cl_name != old.cl_name
        if fate == "gone":
            if row.ino in self.ignored:
                path, _ = self.ignored[row.ino]
                if self.saved.same_item(self.saved.db.get_fs_item(row.node_id), path.lstat(), path):
                    self.skipped.add(row.path)
                    return None
            if self.download_only:
                self.add("blocked", row.path, "Download-only folder", cl, "drive")
            elif row.is_dir:
                self.deleted_folder(cl, row.path)
            elif changed:
                self.add("conflict", row.path, "Deleted locally and edited in Drive", cl)
            else:
                self.add("trash", row.path, "Deleted locally", cl, "drive")
            self.skipped.add(row.path)
            return None
        if fate in ("ignore", "unknown", "with-parent"):
            self.skipped.add(row.path)
            return None
        if fate in ("typechange", "unlink"):
            self.skipped.add(row.path)
            self.add("blocked", row.path, "The local file type or identity changed", cl)
            return None
        actual = self.plan.locations[row.node_id]
        e = self.entries[actual]
        moved = fate in ("hold", "move")
        if remote_move and self.upload_only:
            self.reupload(actual)
            return None
        if row.node_id in self.held_moves or self.in_kept_folder(actual):
            if changed:
                self.add("conflict", actual, "Edited in Drive and moved into a deleted folder locally", cl)
            else:
                self.add("blocked", actual, "Kept locally because the destination was deleted in Drive", cl)
            self.skipped.add(actual)
            return None
        if moved:
            if self.download_only:
                self.add("blocked", actual, "Download-only folder", cl, "drive")
                return None
            self.add("move", row.path, "Moved locally", cl, "drive", actual)
            target = actual
        elif remote_move and actual != target:
            target = self.free(target)
            self.add("move", actual, "Moved in Drive", cl, "local", target)
        else:
            target = join(parent_of(target), name_of(actual))
        if row.is_dir:
            return target
        if cl.cl_type == CloudItemType.GOOGLE.value:
            if e.doc_id != cl.cl_id:
                self.add("blocked", actual, "Changed Google link", cl)
            elif not (moved or remote_move):
                self.add("equal", actual, "Matches Google file id", cl, size=e.size)
            return None
        digest = self.digest(e)
        if matches_blob(cl, digest):
            if not (moved or remote_move):
                self.add("equal", actual, "Matches Drive", cl, size=e.size)
        elif changed:
            if self.upload_only or not matches_blob(old, digest):
                reason = "Drive edit in an upload-only folder" if self.upload_only else "Edited locally and in Drive"
                self.add("conflict", actual, reason, cl)
            else:
                self.add("download", target, "Drive edit", cl, "local", size=cl.cl_size)
        elif fate == "modify" or moved:
            if self.download_only:
                self.add("blocked", actual, "Download-only folder", cl, "drive")
            else:
                self.add("upload", actual, "Local edit", cl, "drive", size=e.size)
        else:
            self.add("blocked", actual, "Content differs without a detectable local edit", cl)
        return None

    def deleted_folder(self, root: CloudItem, path: str) -> None:
        """Restore Drive additions and edits under a locally deleted folder.

        A changed descendant protects its ancestors. Each remaining subtree
        goes to trash in a single operation, as in RemoveCloudItem.
        """
        children = {}
        paths = {root.node_id: path}
        protected = set()
        queue = [root]
        for parent in queue:
            children[parent.node_id] = self.current.db.get_cl_children(parent.node_id)
            for cl in children[parent.node_id].values():
                name = self.current.local_name_for(cl, self.base / paths[parent.node_id])
                paths[cl.node_id] = join(paths[parent.node_id], name)
                row = self.tracked.get(cl.cl_id)
                if not row or self.saved.cloud_id_of(row.parent_id) != parent.cl_id:
                    protected.add(cl.node_id)
                if cl.cl_type == CloudItemType.FOLDER.value:
                    queue.append(cl)
                elif row and cloud_content_differs(cl, self.saved.db.get_cl_item(row.node_id)):
                    protected.add(cl.node_id)
        for parent in reversed(queue):
            if protected.intersection(children[parent.node_id]):
                protected.add(parent.node_id)
        pending = [root]
        while pending:
            cl = pending.pop()
            path = paths[cl.node_id]
            if cl.node_id not in protected:
                self.add("trash", path, "Deleted locally", cl, "drive")
            elif self.saved.ignore_matcher.ignores_drive_path(self.base / path, is_dir=cl.node_id in children):
                # An excluded Drive addition protects its parent but is not downloaded.
                continue
            elif self.upload_only:
                self.add("blocked", path, "Drive changes in an upload-only folder", cl, "local")
            elif cl.node_id in children:
                self.add("create", path, "Restore Drive changes", cl, "local")
                pending.extend(children[cl.node_id].values())
            else:
                self.add("download", path, "Restore Drive change", cl, "local", size=cl.cl_size)

    def reupload(self, path: str) -> None:
        # Upload-only detaches the changed Drive item. The local tree
        # becomes a new upload, including items found by their old inode.
        self.claimed.difference_update([p for p in self.claimed if p == path or p.startswith(path + "/")])
        self.seen.update(r.node_id for r in self.rows.values() if r.path.startswith(path + "/"))

    def in_kept_folder(self, path: str) -> bool:
        parent = parent_of(path)
        while parent:
            if parent in self.kept_dirs:
                return True
            parent = parent_of(parent)
        return False

    def local_add(self, e: Entry) -> None:
        if self.in_kept_folder(e.path):
            self.add("blocked", e.path, "Kept locally because the folder was deleted in Drive", folder=e.kind == DIR)
        elif self.download_only:
            self.add("blocked", e.path, "Download-only folder", side="drive", folder=e.kind == DIR)
        elif e.kind == DIR:
            self.add("create", e.path, "Only on disk", side="drive", folder=True)
        elif is_link_file_name(e.path):
            if e.doc_id and is_gdlink_name(e.path):
                self.add("copy", e.path, "Copy Google file", side="drive")
            else:
                self.add("blocked", e.path, "Unmatched Google link", side="drive")
        else:
            self.add("upload", e.path, "Only on disk", side="drive", size=e.size)

    async def removed(self, row: Row) -> None:
        old = self.saved.db.get_cl_item(row.node_id)
        if not old:
            if self.saved.db.get_conflict(row.node_id):
                self.add("conflict", row.path, "Waiting for a decision")
            return
        if self.mapped_move(old):
            self.skipped.add(row.path)
            return
        if self.saved.unmounted_above(row.node_id):
            self.skipped.add(row.path)
            self.add("blocked", row.path, "Storage is not mounted", old)
            return
        if old.cl_id in self.missing:
            info = self.missing[old.cl_id]
        else:
            try:
                info = await self.current.client.get_file(old.cl_id)
            except NotFoundError:
                info = None
        if info and not info.get("trashed"):
            # Only a confirmed move outside the mapping counts as a removal.
            if self.saved.cloud_id_of(row.parent_id) in info.get("parents", []):
                raise ValueError(f"Drive listing changed for {row.path}. Run the preview again.")
            if not self.current.db.get_node_by_cl_id(old.cl_id):
                raise ValueError(f"Could not locate the Drive parent of {row.path}. Run the preview again.")
        actual = self.plan.locations.get(row.node_id, row.path)
        if self.upload_only:
            self.reupload(actual)
            return
        # The daemon plans a folder's removal before acting. Use just that
        # decision, including edits that prevent trashing a whole folder.
        plan = {}
        self.saved._plan_removal(row.node_id, self.base / actual, plan)
        self.seen.update(plan)
        self.skipped.add(actual)
        trashed = set()
        for nid in reversed(plan):
            child = self.rows[nid]
            cl = self.saved.db.get_cl_item(nid)
            if self.saved.db.get_node(nid).parent_id in trashed:
                trashed.add(nid)
                continue
            path = self.plan.locations.get(nid, actual + child.path[len(row.path):])
            action = plan[nid]
            if action == "trash":
                trashed.add(nid)
                self.add("trash", path, "Removed from Drive folder", cl, "local")
            elif action == "conflict":
                self.add("conflict", path, "Edited locally and deleted in Drive", cl)
            elif action == "upload":
                self.add("upload", path, "Keep local edit", cl, "drive", size=self.entries[path].size)
            elif action == "fail":
                raise OSError(f"Could not inspect {self.base / path}. Run the preview again.")
