"""Resolve configured Drive paths and list their subtrees without an account scan."""

from __future__ import annotations

import asyncio
from collections import deque

from ..core.config import MIME_GOOGLE_FOLDER
from ..core.models import SpecialRootID
from ..drive.client import NotFoundError
from .base import LIST_RETRIES, REFRESHER_WORKERS, escape_q


def children_query(parent):
    return f"trashed = false and '{escape_q(parent)}' in parents"


class MappedListing:
    def __init__(self, ctx, progress=None):
        self.ctx = ctx
        self.root = ctx.cloud_id_of(SpecialRootID.MAIN.value)
        self.routes = {}
        self.roots = {}
        self.folders = {}
        self.progress = progress
        self.trusted = True

    async def ancestry(self, fid, files):
        """Fetch only the chain to My Drive, including for a move out of scope."""
        chain = {}
        while fid != self.root and fid not in files:
            if not fid or fid in chain:
                return False
            try:
                f = await self.ctx.client.get_file(fid)
            except NotFoundError:
                return False
            if f.get("trashed") or not f.get("parents"):
                return False
            chain[fid] = f
            fid = f["parents"][0]
        files.update(chain)
        return True

    async def resolve(self, remotes):
        matches = {}
        for remote in remotes:
            raw = remote.strip()
            if raw.startswith("id:"):
                fid = raw[3:].strip()
                if (fid != self.root and await self.ancestry(fid, self.routes)
                        and self.routes[fid]["mimeType"] == MIME_GOOGLE_FOLDER):
                    self.roots[remote] = fid
                continue
            parent = self.root
            for part in filter(None, raw.split("/")):
                key = parent, part
                if key not in matches:
                    q = (f"{children_query(parent)} and name = '{escape_q(part)}' "
                         f"and mimeType = '{MIME_GOOGLE_FOLDER}'")
                    found, trusted = await self.ctx.list_checked(q)
                    self.trusted &= trusted
                    matches[key] = {f["id"]: f for f in found if f["name"] == part}
                    self.routes.update(matches[key])
                if len(matches[key]) != 1:
                    break  # Preserve all matches for the existing ambiguity notice.
                parent = next(iter(matches[key]))
            else:
                if parent != self.root:
                    self.roots[remote] = parent

    async def _children(self, parent):
        children = {}
        token = None
        while True:
            page = await self.ctx.client.list_files(q=children_query(parent), page_token=token)
            for f in page["files"]:
                children[f["id"]] = f
            if self.progress:
                self.progress(len(page["files"]))
            token = page.get("nextPageToken")
            if not token:
                self.folders[parent] = children
                return

    async def _walk(self, roots):
        # Recompute reachability after each retry. A removed folder's old
        # page must not put its children back in the result.
        pending = deque(sorted(roots))
        reached = set(roots)
        while pending:
            batch = [pending.popleft() for _ in range(min(len(pending), REFRESHER_WORKERS))]
            await asyncio.gather(*(self._children(p) for p in batch if p not in self.folders))
            for parent in batch:
                for fid, f in self.folders[parent].items():
                    if f["mimeType"] == MIME_GOOGLE_FOLDER and fid not in reached:
                        reached.add(fid)
                        pending.append(fid)
        self.folders = {p: items for p, items in self.folders.items() if p in reached}

    async def _changed(self, token):
        """Find both ends of moves, even when neither listing saw the file."""
        owners = {}
        dirty = set()
        for parent, children in self.folders.items():
            for fid in children:
                owners.setdefault(fid, set()).add(parent)
        while token:
            page = await self.ctx.client.list_changes(page_token=token)
            for change in page.get("changes", []):
                if change.get("changeType", "file") != "file":
                    continue
                f = change.get("file") or {}
                fid = change.get("fileId") or f.get("id")
                if not fid:
                    dirty.update(self.folders)
                    continue
                old = owners.get(fid, set())
                # A removal can skip a later item only by shrinking the
                # already returned prefix. Its id must then be in that
                # prefix, even when Drive omits the old parents.
                if change.get("removed") or f.get("trashed"):
                    dirty.update(old)
                    continue
                new = self.folders.keys() & set(f.get("parents", []))
                dirty.update(old ^ new)
                for parent in old & new:
                    before = self.folders[parent][fid]
                    if (before.get("version"), before["name"]) != (f.get("version"), f.get("name")):
                        dirty.add(parent)
            token = page.get("nextPageToken")
        return dirty, page["newStartPageToken"]

    async def list(self, remotes, paths=()):
        await self.resolve(remotes)
        roots = {fid for name, fid in self.roots.items() if not paths or name in paths}
        if roots:
            marker = await self.ctx.client.get_start_page_token()
            for attempt in range(LIST_RETRIES):
                await self._walk(roots)
                # The final feed token also covers the gap before any retry.
                dirty, marker = await self._changed(marker)
                if not dirty:
                    break
                if attempt + 1 == LIST_RETRIES:
                    self.trusted = False
                    break
                for parent in dirty:
                    del self.folders[parent]
        files = self.routes.copy()
        for children in self.folders.values():
            files.update(children)
        return files
