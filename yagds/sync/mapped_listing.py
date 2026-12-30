"""Resolve configured Drive paths and list their subtrees without an account scan."""

from __future__ import annotations

import asyncio
from collections import deque

from ..core.config import MIME_GOOGLE_FOLDER
from ..core.models import SpecialRootID
from ..drive.client import NotFoundError
from .base import LIST_RETRIES, REFRESHER_WORKERS, escape_q

# Bound the length of a Drive query even with long folder IDs.
PARENTS_PER_QUERY = 16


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
        self.lookups = set()
        self.paged = set()
        self.slots = asyncio.Semaphore(REFRESHER_WORKERS)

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
        self.roots.clear()
        self.routes.clear()
        self.lookups.clear()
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
                self.lookups.add(key)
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

    async def _group(self, parents):
        """Share one request only when there is no second page to shift."""
        if len(parents) > 1:
            terms = " or ".join(f"'{escape_q(p)}' in parents" for p in parents)
            async with self.slots:
                page = await self.ctx.client.list_files(q=f"trashed = false and ({terms})")
            if not page.get("nextPageToken"):
                grouped = {p: {} for p in parents}
                for f in page["files"]:
                    for p in f.get("parents", []):
                        if p in grouped:
                            grouped[p][f["id"]] = f
                self.folders.update(grouped)
                self.paged.difference_update(parents)
                if self.progress:
                    self.progress(len(page["files"]))
                return
        # A removal in one folder could shift another folder's results.
        # Discard any partial group and page each parent independently.
        await asyncio.gather(*(self._children(p) for p in parents))

    async def _children(self, parent):
        children = {}
        self.paged.discard(parent)
        token = None
        while True:
            async with self.slots:
                page = await self.ctx.client.list_files(q=children_query(parent), page_token=token)
            for f in page["files"]:
                children[f["id"]] = f
            if self.progress:
                self.progress(len(page["files"]))
            token = page.get("nextPageToken")
            if not token:
                self.folders[parent] = children
                return
            self.paged.add(parent)

    async def _walk(self, roots):
        # Recompute reachability after each retry. A removed folder's old
        # page must not put its children back in the result.
        pending = deque(sorted(roots))
        reached = set(roots)
        while pending:
            limit = REFRESHER_WORKERS * PARENTS_PER_QUERY
            batch = [pending.popleft() for _ in range(min(len(pending), limit))]
            unread = [p for p in batch if p not in self.folders]
            if unread:
                width = PARENTS_PER_QUERY if len(unread) > REFRESHER_WORKERS else 1
                await asyncio.gather(*(self._group(unread[i:i + width]) for i in range(0, len(unread), width)))
            for parent in batch:
                for fid, f in self.folders[parent].items():
                    if f["mimeType"] == MIME_GOOGLE_FOLDER and fid not in reached:
                        reached.add(fid)
                        pending.append(fid)
        self.folders = {p: items for p, items in self.folders.items() if p in reached}

    async def _changed(self, token):
        """Update metadata and identify listings that may have skipped entries."""
        owners = {}
        dirty = set()
        resolve_again = False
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
                    resolve_again = True
                    continue
                removed = change.get("removed") or f.get("trashed")
                parents = set() if removed else set(f.get("parents", []))
                if fid in self.routes or (f.get("mimeType") == MIME_GOOGLE_FOLDER and
                                          any((p, f.get("name")) in self.lookups for p in parents)):
                    resolve_again = True
                old = owners.get(fid, set())
                new = self.folders.keys() & parents
                # Only a removal from the returned prefix can shift an
                # unseen item past the next offset. Its ID identifies the
                # old parent even when Drive no longer supplies parents.
                for parent in old - new:
                    del self.folders[parent][fid]
                    if parent in self.paged:
                        dirty.add(parent)
                for parent in new:
                    children = self.folders[parent]
                    before = children.get(fid)
                    if before and before["name"] != f["name"] and parent in self.paged:
                        dirty.add(parent)
                    # Insertions can duplicate a page entry but cannot
                    # skip one. A content edit doesn't affect page order.
                    children[fid] = f
                if old or new:
                    owners[fid] = new
            token = page.get("nextPageToken")
        return dirty, resolve_again, page["newStartPageToken"]

    async def list(self, remotes, paths=()):
        if not remotes:
            return {}
        marker = await self.ctx.client.get_start_page_token()
        resolve_again = True
        retries = 0
        while True:
            if resolve_again:
                await self.resolve(remotes)
                roots = {fid for name, fid in self.roots.items() if not paths or name in paths}
            await self._walk(roots)
            # The final feed token also covers the gap before any retry.
            dirty, resolve_again, marker = await self._changed(marker)
            if dirty or resolve_again:
                retries += 1
                if retries >= LIST_RETRIES:
                    if resolve_again:
                        raise ValueError("Drive folder paths changed during the listing. Try again.")
                    self.trusted = False
                    break
                for parent in dirty:
                    del self.folders[parent]
                continue
            # A folder added by the feed needs its children read. Drop
            # trees that moved out, even when no pagination retry is due.
            previous = set(self.folders)
            await self._walk(roots)
            if self.folders.keys() <= previous:
                break
        files = self.routes.copy()
        for children in self.folders.values():
            files.update(children)
        return files
