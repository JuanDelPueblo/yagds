"""What a local scan found, decided in one place (pure: no disk, no DB).

A scan pass first collects the whole picture of a subtree: every tracked row
(its recorded place, type, size, mtime and inode)
and every entry on disk (the same). `decide` then settles each tracked item's fate
exactly once and each untracked entry's fate exactly once, and returns the
operations in an order where every destination name is free before
anything is recorded there.

Identity rules:

- An item is identified either by its inode or by its name, never both in
  one pass. Inode evidence is taken first: a folder by type and inode,
  a file by type, inode, size, exact mtime and synced bytes (below),
  or wherever the
  watcher saw it go (a hold, a rename it paired). A Google Docs link file
  can also be found by the file id inside it, and away from its own place
  only by that id: an entry without it, or with another id, is never that
  link file by inode. Nor does another file found by inode take a link
  file's place. A link file's Google file is never trashed or moved
  because of an inode number.
- An item's own place is its recorded name below wherever this pass found
  its folder (folders are found first), or below that folder's own place.
  A file still on its recorded inode at its own place is that item,
  whatever its size, mtime or the id inside it: an edit in place at most.
  When several rows record one inode, only the one at its own place is
  found by it. Both come before any id is read, so a link file edited in
  place to hold another document's id is not that document moved there.
- An item not found by inode falls back to its name: the entry of its type
  at its place (below wherever its parent folder is now), unless the
  inode evidence above put another tracked item there. An inode number
  alone is weak evidence: a filesystem such as ext4 gives a freed number to
  the next new file, so a file saved over item a (a new inode) can hold the
  number item b had before b, too, was saved over or deleted. The entry
  at a's place is a's then, never "a deleted": a name match whose inode
  is another item's recorded one is a modify too (below).
- Away from its own place, a regular file is found by its full match
  (inode, size and mtime) only when its content is proven too:
  `proof(row, entry)`, the entry's MD5 equals the checksum the item last
  synced with (the caller reads the file: a scan pass in the thread pool,
  at any size; a file it did not or could not read is not proven). Inode, size and mtime are not
  enough: a file rewritten with its mtime set back, or a new file on a
  freed number with the same size and mtime, has them all (issue #13).
  Without proof the entry is new (or, at another item's place, that item
  edited) and the item is not found there by it. A file whose cloud item
  has no checksum (an export of a Google file: no `md5`) is found by its
  full match as before, but only as a weak match (below): never at
  another item's place.
- An item the watcher saw renamed away, or with a move in flight, is
  found by inode and type alone ("weak"), and one with only an edit in
  flight (an unseen rename during its upload) only with its synced bytes
  (`proof`: an edited file is found by its name), but only at a place
  no other tracked item holds: its recorded place, or that place below a
  folder this pass found moved. A weak match never takes another item's
  place, so never makes it "gone" (an item saved over keeps its recorded
  inode until its edit is applied, and that number may be reused there).
- Ambiguous evidence (an inode at two paths, two rows with one inode, two
  rows at one name) gives no inode identification to the items involved;
  they fall back to names. Two rows recorded at one name: the one the entry
  there is (by inode, then type, size and mtime) keeps it; the other is
  "unlink"ed: its local link goes and its cloud item is brought down again
  under a name of its own. It is never removed from the cloud for that.
  A name match whose inode differs is reported as a modify, which compares
  checksums before uploading: this may lose a cloud file id (trash and new
  upload) but always converges on content.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple

DIR, REG, LINK, OTHER = "D", "R", "L", "?"

EXACT_MTIME = 0.0005  # an inode match away from home needs the very same mtime
SCAN_MTIME_THRESHOLD = 1.0  # an in-place edit is a change of 1 s or more

# Emission order of the operation kinds.
OP_ORDER = ("typechange", "ignore", "vacate", "hold", "move", "unlink", "gone", "add", "modify")


@dataclass(frozen=True)
class Row:
    """A tracked item as the DB records it. `path` is relative to the base
    folder ("A/a1.txt"); `parent_id` is its parent node."""
    node_id: int
    parent_id: int
    path: str
    is_dir: bool
    size: int = 0
    mtime: float = 0.0
    ino: Optional[str] = None
    in_scope: bool = True
    hold: Optional[Tuple[str, str]] = None  # (path, inode) where the watcher saw it moved
    renamed_away: bool = False  # the watcher saw it renamed away (not deleted)
    doc_id: Optional[str] = None  # cloud id of a Google Doc (its link file names it)
    edit_in_flight: bool = False  # a local edit the watcher saw is still being applied
    md5: Optional[str] = None  # the checksum a file last synced with; None: none


@dataclass(frozen=True)
class Entry:
    """An entry on disk. `kind` is D (folder), R (regular file), L (symlink) or ?."""
    path: str
    kind: str
    size: int = 0
    mtime: float = 0.0
    ino: Optional[str] = None
    doc_id: Optional[str] = None
    ignored: bool = False
    md5: Optional[str] = None  # a file's content, when known (unit tests; the scan passes `proof`)


@dataclass(frozen=True)
class Op:
    """One operation to emit (kinds and their order: OP_ORDER)."""
    kind: str
    node_id: Optional[int] = None
    path: Optional[str] = None  # the entry (move/hold destination, add, modify, ignore), or a gone item's place
    parent_id: Optional[int] = None  # destination parent node (move, add)
    ino: Optional[str] = None
    via: str = ""


@dataclass
class Plan:
    ops: List[Op] = field(default_factory=list)
    fates: Dict[int, str] = field(default_factory=dict)
    need_root: bool = False
    reason: str = ""
    # Include children that moved with a folder and need no move of their own.
    locations: Dict[int, str] = field(default_factory=dict)

    def of(self, kind: str) -> List[Op]:
        return [o for o in self.ops if o.kind == kind]


def parent_of(path: str) -> str:
    return path.rsplit("/", 1)[0] if "/" in path else ""


def name_of(path: str) -> str:
    return path.rsplit("/", 1)[-1]


def join(parent: str, name: str) -> str:
    return f"{parent}/{name}" if parent else name


def _type_ok(r: Row, e: Entry) -> bool:
    return e.kind == (DIR if r.is_dir else REG)


def _same_file(r: Row, e: Entry) -> bool:
    return e.size == r.size and abs(e.mtime - r.mtime) <= EXACT_MTIME


def same_device(a: Optional[str], b: Optional[str]) -> bool:
    """Two inode keys ("<st_dev>/<st_ino>") are on one device, or one of
    them says none."""
    da = a.split("/", 1)[0] if a and "/" in a else None
    db = b.split("/", 1)[0] if b and "/" in b else None
    return da is None or db is None or da == db


def same_content(r: Row, e: Entry) -> bool:
    """The default `proof` of `decide`: the entry's known content is the
    content row `r` last synced with."""
    return bool(r.md5) and e.md5 == r.md5


Proof = Callable[[Row, Entry], bool]


def _under(path: str, roots: Set[str]) -> bool:
    """`path` is one of `roots` or below one."""
    if not roots:
        return False
    p = path
    while True:
        if p in roots:
            return True
        if not p:
            return False
        p = parent_of(p)


def decide(scope: str, scope_node: int, rows: Iterable[Row], entries: Iterable[Entry],
           unlisted: Iterable[str] = (), is_root: bool = True, proof: Proof = same_content) -> Plan:
    """Decide a scan pass over `scope` (relative path, "" for the base
    folder; its node is `scope_node`).

    `rows`: the tracked items below the scope (in_scope), plus items outside
    it that an entry inside it may be (held items, items whose inode is found
    inside). `entries`: everything listed on disk below the scope.
    `unlisted`: folders whose content is unknown (the listing failed, or
    they are ignored and were not descended): nothing below them is decided.

    Outside a root pass, a missing item may have gone anywhere else in the
    tree, and an entry may be an item from outside (other than one the
    watcher saw arrive): the plan then only says `need_root`.

    `proof(row, entry)`: is the regular file `entry` proven by its content
    to be the file `row` (see the module docstring)? It is asked only for
    a file away from its row's own place that has the row's inode, size
    and mtime (or its inode, while only an edit of the row is in flight).
    The pairs checked do not depend on earlier answers."""
    rows = list(rows)
    entries = list(entries)
    plan = Plan()
    unknown_roots = set(unlisted)
    by_path: Dict[str, Entry] = {e.path: e for e in entries}
    ent_by_ino: Dict[str, List[Entry]] = defaultdict(list)
    ent_by_doc: Dict[str, List[Entry]] = defaultdict(list)
    for e in entries:
        if e.ino and e.kind in (DIR, REG):
            ent_by_ino[e.ino].append(e)
        if e.doc_id and e.kind == REG:
            ent_by_doc[e.doc_id].append(e)
    rows_by_ino: Dict[str, List[Row]] = defaultdict(list)
    for r in rows:
        if r.ino:
            rows_by_ino[r.ino].append(r)
    row_of: Dict[int, Row] = {r.node_id: r for r in rows}
    # -- 1. inode evidence (and the watcher's, and link-file ids) ---------------------------------
    found: Dict[int, str] = {}  # node -> the path it is at
    via: Dict[int, str] = {}
    claimed: Dict[str, int] = {}  # entry path -> the node that is there

    def claim(r: Row, path: str, how: str) -> None:
        found[r.node_id] = path
        via[r.node_id] = how
        claimed[path] = r.node_id

    # Holds first: the watcher saw the item arrive there.
    for r in rows:
        if r.hold is None:
            continue
        hp, hino = r.hold
        e = by_path.get(hp)
        if (e is not None and e.ino == hino and _type_ok(r, e) and hp not in claimed
                and len(ent_by_ino.get(hino, [])) == 1):
            claim(r, hp, "hold")
    # Then folders by inode, files still on their own inode at their own
    # place, link files by the id in them, and the other files by inode: the
    # full match first, then the weak matches (inode and type only). A file
    # found by inode never takes the place of a link file still to be placed
    # (its Google file would go), and a weak match never takes any tracked
    # item's place (see the module docstring).

    folder_places: Optional[Dict[int, str]] = None

    def place_of(o: Row) -> str:
        """Where `o` stands if it stayed: its recorded name below wherever
        this pass found its folder, or below that folder's own place."""
        if folder_places is not None and o.node_id in folder_places:
            return folder_places[o.node_id]
        chain: List[Row] = []
        seen: Set[int] = set()
        cur = o
        cache = folder_places
        while True:
            chain.append(cur)
            seen.add(cur.node_id)
            if cur.parent_id in found:
                base = found[cur.parent_id]
                break
            if cache is not None and cur.parent_id in cache:
                base = cache[cur.parent_id]
                break
            above = row_of.get(cur.parent_id)
            if above is None or above.node_id in seen:
                # A cycle's fallback depends on where the walk started.
                if above is not None:
                    cache = None
                base = parent_of(cur.path)
                break
            cur = above
        for item in reversed(chain):
            base = join(base, name_of(item.path))
            if cache is not None and item.is_dir:
                cache[item.node_id] = base
        return base

    def holders() -> Dict[str, Set[int]]:
        """Place -> the items not found yet that stand there."""
        held: Dict[str, Set[int]] = defaultdict(set)
        for o in rows:
            if o.node_id not in found:
                held[o.path].add(o.node_id)
                held[place_of(o)].add(o.node_id)
        return held

    def by_inode(kind: str, home_only: bool = False) -> List[Tuple[Row, Entry]]:
        """Claim the full matches of entries of `kind` (only those at the
        item's own place, with `home_only`); return the weak ones."""
        held_links: Dict[str, Set[int]] = {}
        if kind == REG and not home_only:
            held_links = {p: {n for n in ns if row_of[n].doc_id} for p, ns in holders().items()}
        weak: List[Tuple[Row, Entry]] = []
        # Shallow rows first, so a folder's place is known before its subfolders'.
        for ino, rs in sorted(rows_by_ino.items(), key=lambda kv: min(r.path.count("/") for r in kv[1])):
            es = ent_by_ino.get(ino, [])
            if len(es) != 1:
                continue  # not on disk, or on disk twice (hard links): no inode evidence
            e = es[0]
            if e.kind != kind or e.path in claimed:
                continue
            open_rows = [r for r in rs if r.node_id not in found]
            cands = [r for r in open_rows if _type_ok(r, e)]
            chosen: Optional[Row] = None
            if len(open_rows) == 1 and cands:
                r = cands[0]
                if place_of(r) == e.path:
                    chosen = r  # on its own inode at its own place: an edit in place at most
                elif home_only:
                    pass
                elif r.doc_id and e.doc_id != r.doc_id:
                    pass  # a link file away from home: only its Google file id says it is there
                elif held_links.get(e.path, set()) - {r.node_id}:
                    pass  # a link file's place: never another item's by inode
                elif r.is_dir:
                    chosen = r
                elif _same_file(r, e) and r.md5 and proof(r, e):
                    chosen = r  # its very bytes: it may take another item's place
                elif r.renamed_away:
                    weak.append((r, e))
                elif r.edit_in_flight and r.md5 and proof(r, e):
                    weak.append((r, e))
                elif not r.md5 and (_same_file(r, e) or r.edit_in_flight):
                    weak.append((r, e))  # nothing to compare: never at another item's place
            elif len(open_rows) > 1:
                # Several rows record this inode: only one still at its own
                # place counts, and it is settled before any id is read.
                home = [r for r in cands if place_of(r) == e.path]
                if len(home) == 1:
                    chosen = home[0]
            if chosen is not None:
                claim(chosen, e.path, "ino")
        return weak

    by_inode(DIR)
    # Only file claims remain, so no later match can move an ancestor.
    folder_places = {}
    by_inode(REG, home_only=True)  # an in-place edit is never taken for another link file's id
    for r in rows:
        if r.node_id in found or not r.doc_id:
            continue
        es = ent_by_doc.get(r.doc_id, [])
        if len(es) == 1 and es[0].path not in claimed and _type_ok(r, es[0]):
            claim(r, es[0].path, "doc")
    weak = by_inode(REG)
    if weak:
        held = holders()
        for r, e in [(r, e) for r, e in weak if not held.get(e.path, set()) - {r.node_id}]:
            claim(r, e.path, "ino")  # all judged before any is claimed

    # -- 2. place every in-scope item, folders before what is in them ----------------------------
    loc: Dict[int, str] = {scope_node: scope}
    state: Dict[int, str] = {scope_node: "located"}
    consumed: Set[str] = set()  # entries a type change stands on: neither added nor descended
    children: Dict[int, List[Row]] = defaultdict(list)
    for r in rows:
        if r.in_scope and r.node_id != scope_node:
            children[r.parent_id].append(r)
    # Items from outside the scope found inside it (held items) bring their
    # own content along: walk below them too.
    queue = [scope_node]
    for r in rows:
        if not r.in_scope and r.node_id in found:
            loc[r.node_id] = found[r.node_id]
            state[r.node_id] = "located"
            queue.append(r.node_id)
    seen: Set[int] = set()
    while queue:
        pid = queue.pop(0)
        if pid in seen:
            continue
        seen.add(pid)
        pstate = state.get(pid, "unknown")
        inside_unknown = pstate == "located" and (_under(loc[pid], unknown_roots) or _under(loc[pid], consumed))
        groups: Dict[str, List[Row]] = defaultdict(list)
        for r in children.get(pid, []):
            groups[name_of(r.path)].append(r)
        for name, group in groups.items():
            rest: List[Row] = []
            for r in group:
                if r.node_id in found:
                    loc[r.node_id] = found[r.node_id]
                    state[r.node_id] = "located"
                else:
                    rest.append(r)
            if not rest:
                continue
            if pstate != "located" or inside_unknown:
                for r in rest:
                    state[r.node_id] = "with-parent" if pstate in ("gone", "dup", "with-parent") else "unknown"
                continue
            natural = join(loc[pid], name)
            e = by_path.get(natural)
            if e is None and natural in unknown_roots:
                # Listed but not stat'ed: unknown, never missing.
                for r in rest:
                    state[r.node_id] = "unknown"
                continue

            def score(r: Row, e: Optional[Entry] = e) -> Tuple[int, int, int, int, int]:
                if e is None:
                    return (0, 0, 0, 0, r.node_id)
                return (0 if _type_ok(r, e) else 1, 0 if r.ino and e.ino == r.ino else 1,
                        0 if e.size == r.size else 1,
                        0 if abs(e.mtime - r.mtime) < SCAN_MTIME_THRESHOLD else 1, r.node_id)

            rest.sort(key=score)
            best, dups = rest[0], rest[1:]
            for r in dups:
                # A second row at one name: it lost its place only because
                # another row has it. Its cloud copy is never removed for
                # that: the row's local link goes, and its cloud item comes
                # down again under a name of its own ("unlink").
                state[r.node_id] = "dup"
            if e is not None and natural in claimed:
                holder = row_of.get(claimed[natural])
                if holder is not None and holder.parent_id == pid and name_of(holder.path) == name:
                    # The entry is another row recorded at this same place
                    # (found by inode): the same two-rows case as above.
                    state[best.node_id] = "dup"
                    continue
            if e is None or natural in claimed:
                state[best.node_id] = "gone"
                continue
            # The entry is this item even if its inode is another tracked
            # item's recorded one (see the module docstring): no inode
            # evidence put that item here, and the number may be reused.
            # Taking it for "gone" would trash this item's cloud copy
            # although a file of its own stands at its place.
            if not _type_ok(best, e):
                state[best.node_id] = "typechange"
                consumed.add(natural)
                continue
            claim(best, natural, "name")
            loc[best.node_id] = natural
            state[best.node_id] = "located"
        for r in children.get(pid, []):
            if r.is_dir:
                queue.append(r.node_id)
    for r in rows:
        if r.node_id in state:
            continue
        if r.node_id in found:
            loc[r.node_id] = found[r.node_id]
            state[r.node_id] = "located"
        else:
            state[r.node_id] = "unknown"

    # Tracked folders on disk, by where they are now. `owner` has those on a
    # synced chain up to the scope; `any_dir` also held ones (in a folder not
    # synced yet): an item can be moved into a held folder (its cloud copy
    # exists), but nothing new is added there before it is in place.
    any_dir: Dict[str, int] = {scope: scope_node}
    owner: Dict[str, int] = {scope: scope_node}
    for nid in sorted((n for n, s in state.items() if s == "located" and n != scope_node),
                      key=lambda n: loc[n].count("/")):
        r = row_of[nid]
        if r.is_dir and not by_path[loc[nid]].ignored:
            any_dir[loc[nid]] = nid
            if parent_of(loc[nid]) in owner:
                owner[loc[nid]] = nid

    # -- 3. outside a root pass: is the picture closed? --------------------------------------------
    if not is_root:
        for r in rows:
            if r.in_scope and state.get(r.node_id) in ("gone", "dup"):
                plan.need_root, plan.reason = True, f"{r.path} is not where it was"
                return plan
            if not r.in_scope and r.node_id in found and via.get(r.node_id) != "hold":
                plan.need_root, plan.reason = True, f"{found[r.node_id]} may be {r.path}, moved here"
                return plan
            p = loc.get(r.node_id) if r.in_scope and r.is_dir and state.get(r.node_id) == "located" else None
            if (p is not None and r.node_id != scope_node and state.get(r.parent_id) == "located"
                    and loc.get(r.parent_id) == parent_of(p) and name_of(p) == name_of(r.path)
                    and by_path[p].ino != r.ino and same_device(r.ino, by_path[p].ino)):
                # Another folder at a synced folder's place: the synced one
                # may have moved anywhere in the base folder. Only a root
                # pass, which looks for it everywhere first, gives the row
                # the new folder's inode number (issue #33 review F2).
                plan.need_root, plan.reason = True, f"{p} is on another inode than recorded"
                return plan

    plan.locations = loc

    # -- 4. fates and operations -------------------------------------------------------------------
    ops: Dict[str, List[Op]] = {k: [] for k in OP_ORDER}
    moves: Dict[int, Op] = {}
    slot_of: Dict[Tuple[int, str], List[int]] = defaultdict(list)  # (parent, name) -> rows recorded there
    for r in rows:
        slot_of[(r.parent_id, name_of(r.path))].append(r.node_id)

    for r in rows:
        nid = r.node_id
        if nid == scope_node:
            continue
        st = state.get(nid)
        if st == "typechange":
            plan.fates[nid] = "typechange"
            ops["typechange"].append(Op("typechange", nid, join(loc[r.parent_id], name_of(r.path))))
            continue
        if st == "dup":
            plan.fates[nid] = "unlink"
            ops["unlink"].append(Op("unlink", nid, join(loc[r.parent_id], name_of(r.path)), via="same-path"))
            continue
        if st == "gone":
            plan.fates[nid] = "gone"
            ops["gone"].append(Op("gone", nid, join(loc[r.parent_id], name_of(r.path))))
            continue
        if st != "located":
            plan.fates[nid] = st or "unknown"
            continue
        p = loc[nid]
        e = by_path[p]
        if e.ignored:
            plan.fates[nid] = "ignore"
            ops["ignore"].append(Op("ignore", nid, p))
            continue
        pp = parent_of(p)
        relative = (r.in_scope and state.get(r.parent_id) == "located" and loc.get(r.parent_id) == pp
                    and name_of(p) == name_of(r.path))
        if relative and pp not in owner:
            plan.fates[nid] = "with-parent"  # inside a held folder: it travels with it
            continue
        if relative:
            plan.fates[nid] = "keep"
            if not r.is_dir and (e.size != r.size or abs(e.mtime - r.mtime) >= SCAN_MTIME_THRESHOLD
                                 or (via[nid] == "name" and e.ino != r.ino)):
                plan.fates[nid] = "modify"
                ops["modify"].append(Op("modify", nid, p, via=via[nid]))
            continue
        dest = any_dir.get(pp)
        if dest is not None:
            plan.fates[nid] = "move"
            moves[nid] = Op("move", nid, p, parent_id=dest, ino=e.ino, via=via[nid])
        else:
            plan.fates[nid] = "hold"  # in a folder that is not synced yet
            ops["hold"].append(Op("hold", nid, p, ino=e.ino, via=via[nid]))

    # Names to free first: a gone item whose place holds something now (that
    # would be taken for it), and a held item (its old name may be reused).
    vacated: Set[int] = set()

    def vacate(nid: int, why: str) -> None:
        if nid not in vacated:
            vacated.add(nid)
            ops["vacate"].append(Op("vacate", nid, via=why))

    for o in ops["gone"]:
        if o.path in by_path:
            vacate(o.node_id, "replaced")
    for o in ops["hold"]:
        vacate(o.node_id, "held")

    # Moves, each after whatever still stands at its destination has left.
    done: Set[int] = set()
    visiting: Set[int] = set()

    def visit(nid: int) -> None:
        if nid in done:
            return
        if nid in visiting:
            vacate(nid, "cycle")  # a swap or a rotation: free this one's name first
            return
        visiting.add(nid)
        m = moves[nid]
        for b in slot_of.get((m.parent_id, name_of(m.path)), []):
            if b != nid and b in moves and b not in vacated:
                visit(b)
        visiting.discard(nid)
        if nid not in done:
            done.add(nid)
            ops["move"].append(moves[nid])

    for nid in sorted(moves):
        visit(nid)

    for e in entries:
        if e.path in claimed or e.path in consumed or e.ignored or e.kind == OTHER:
            continue
        pp = parent_of(e.path)
        if pp in owner and not _under(pp, unknown_roots):
            ops["add"].append(Op("add", path=e.path, parent_id=owner[pp]))

    plan.ops = [o for k in OP_ORDER for o in ops[k]]
    return plan
