"""Unit tests of the scan decision (yagds/sync/scan_plan.py), no daemon.

Each case describes the DB (tracked rows) and the disk (entries) with
inode labels, decides, then applies the operations to a simulated DB that
fails if anything is recorded at a name another live row still holds. The
end state says which tracked item each local path is."""

from __future__ import annotations

from typing import Dict, List, Optional, Tuple

import pytest

from yagds.sync.scan_plan import DIR, REG, Entry, Plan, Row, decide, join, name_of, parent_of

ROOT = 1


def _spec(item):
    """Use D:ino for folders and an inode or (inode, size, mtime[, content]) for files."""
    if isinstance(item, str) and item.startswith("D:"):
        return True, item[2:], 0, 0.0
    if isinstance(item, str):
        return False, item, 10, 100.0
    ino, size, mtime = item[:3]
    return False, ino, size, mtime


def _content(item) -> Optional[str]:
    """A file's bytes, as a label: by default the same inode, size and
    mtime are the same bytes (an unedited file); a 4-tuple names others."""
    is_dir, ino, size, mtime = _spec(item)
    if is_dir:
        return None
    if isinstance(item, tuple) and len(item) > 3:
        return item[3]
    return f"c:{ino}:{size}:{mtime}"


class DB:
    """Tracked rows by node id, built from {path: spec}; ids in path order."""

    def __init__(self, tree: Dict[str, object], scope: str = "", scope_node: int = ROOT) -> None:
        self.scope_node = scope_node
        self.nodes: Dict[int, Tuple[int, str]] = {}
        self.info: Dict[int, Tuple[bool, str, int, float]] = {}
        self.md5: Dict[int, Optional[str]] = {}
        self.ids: Dict[str, int] = {scope: scope_node}
        nid = 100
        for path in sorted(tree, key=lambda p: (p.count("/"), p)):
            nid += 1
            self.ids[path] = nid
            self.nodes[nid] = (self.ids[parent_of(path)], name_of(path))
            self.info[nid] = _spec(tree[path])
            self.md5[nid] = _content(tree[path])
        self.scope = scope

    def path(self, nid: int) -> Optional[str]:
        parts = []
        cur = nid
        while cur != self.scope_node:
            if cur not in self.nodes:
                return None
            parent, name = self.nodes[cur]
            parts.append(name)
            cur = parent
        return "/".join([self.scope] + list(reversed(parts)) if self.scope else list(reversed(parts)))

    def rows(self, extra=None) -> List[Row]:
        out = []
        for nid, (parent, _name) in self.nodes.items():
            is_dir, ino, size, mtime = self.info[nid]
            md5 = self.md5[nid] if nid in self.md5 else None if is_dir else f"c:{ino}:{size}:{mtime}"
            kw = {"md5": md5, **(extra or {}).get(nid, {})}
            out.append(Row(nid, parent, self.path(nid), is_dir, size, mtime, ino, **kw))
        return out


def disk(tree: Dict[str, object]) -> List[Entry]:
    out = []
    for path, item in tree.items():
        is_dir, ino, size, mtime = _spec(item)
        out.append(Entry(path, DIR if is_dir else REG, size, mtime, ino, md5=_content(item)))
    return out


def apply(db: DB, plan: Plan) -> Dict[str, str]:
    """Apply the plan to the simulated DB; return {local path: node id label}
    for every live row. Fails if a name is taken when something is recorded."""
    nxt = [10_000]

    def live_at(parent: int, name: str) -> List[int]:
        return [n for n, (p, nm) in db.nodes.items() if p == parent and nm == name]

    def gone(nid: int) -> None:
        for child in [n for n, (p, _) in db.nodes.items() if p == nid]:
            gone(child)
        db.nodes.pop(nid, None)

    for op in plan.ops:
        if op.kind == "vacate":
            parent, _name = db.nodes[op.node_id]
            db.nodes[op.node_id] = (parent, f".vacated-{op.node_id}")
        elif op.kind == "move":
            name = name_of(op.path)
            taken = [n for n in live_at(op.parent_id, name) if n != op.node_id]
            assert not taken, f"move of {op.node_id} to {op.path}: name still held by {taken}"
            db.nodes[op.node_id] = (op.parent_id, name)
        elif op.kind == "gone":
            gone(op.node_id)
        elif op.kind == "unlink":
            # The row's local link goes (its cloud item is brought down
            # again elsewhere): no longer at any local path.
            gone(op.node_id)
        elif op.kind == "add":
            name = name_of(op.path)
            assert not live_at(op.parent_id, name), f"add at {op.path}: name held by {live_at(op.parent_id, name)}"
            nxt[0] += 1
            db.nodes[nxt[0]] = (op.parent_id, name)
    by_id = {v: k for k, v in db.ids.items()}
    out = {}
    for nid in db.nodes:
        p = db.path(nid)
        if p is not None and ".vacated-" not in p:
            out[p] = by_id.get(nid, "new")
    return out


def kinds(plan: Plan) -> List[Tuple[str, Optional[str]]]:
    return [(o.kind, o.path) for o in plan.ops]


def run(before: Dict[str, object], after: Dict[str, object], **kw) -> Tuple[DB, Plan, Dict[str, str]]:
    db = DB(before)
    plan = decide("", ROOT, db.rows(), disk(after), **kw)
    return db, plan, apply(db, plan)


BASE = {"A": "D:iA", "A/a1.txt": "ia1", "A/a2.txt": "ia2", "A/sub": "D:isub", "A/sub/s1.txt": "is1",
        "B": "D:iB", "B/b1.txt": "ib1", "top.txt": "itop", "log.txt": "ilog"}


def test_nothing_changed_emits_nothing():
    _db, plan, end = run(BASE, BASE)
    assert plan.ops == []
    assert set(end) == set(BASE) and all(end[p] == p for p in end)


def test_in_place_edit_and_the_one_second_threshold():
    after = dict(BASE)
    after["top.txt"] = ("itop", 10, 100.5)  # mtime only, under 1 s
    after["log.txt"] = ("ilog", 11, 100.0)  # size
    after["A/a1.txt"] = ("ia1", 10, 101.5)  # mtime by 1.5 s
    _db, plan, _ = run(BASE, after)
    assert sorted(kinds(plan)) == [("modify", "A/a1.txt"), ("modify", "log.txt")]


def test_editor_save_with_a_new_inode_is_a_modify_of_the_same_item():
    after = dict(BASE)
    after["top.txt"] = ("inew", 12, 105.0)
    _db, plan, end = run(BASE, after)
    assert kinds(plan) == [("modify", "top.txt")]
    assert end["top.txt"] == "top.txt"


def test_new_inode_with_the_same_size_and_mtime_is_compared_by_checksum():
    after = dict(BASE)
    after["top.txt"] = ("inew", 10, 100.0)
    _db, plan, _ = run(BASE, after)
    assert [(o.kind, o.via) for o in plan.ops] == [("modify", "name")]


def test_rename_and_move_keep_the_item():
    after = {k: v for k, v in BASE.items() if k not in ("top.txt", "log.txt")}
    after["top-renamed.txt"] = "itop"
    after["B/log.txt"] = "ilog"
    _db, plan, end = run(BASE, after)
    assert sorted(kinds(plan)) == [("move", "B/log.txt"), ("move", "top-renamed.txt")]
    assert end["top-renamed.txt"] == "top.txt" and end["B/log.txt"] == "log.txt"


def test_renamed_and_edited_file_falls_back_to_names():
    after = {k: v for k, v in BASE.items() if k != "top.txt"}
    after["top2.txt"] = ("itop", 99, 200.0)
    _db, plan, end = run(BASE, after)
    assert sorted(kinds(plan)) == [("add", "top2.txt"), ("gone", "top.txt")]
    assert end["top2.txt"] == "new"


def test_folder_rename_moves_only_the_folder():
    after = {("A2" + k[1:] if k.startswith("A") else k): v for k, v in BASE.items()}
    _db, plan, end = run(BASE, after)
    assert kinds(plan) == [("move", "A2")]
    assert end["A2/sub/s1.txt"] == "A/sub/s1.txt"


def test_folder_renamed_and_recreated_with_a_file():
    after = {("A.bak" + k[1:] if k.startswith("A") else k): v for k, v in BASE.items()}
    after["A"] = "D:iA2"
    after["A/fresh.txt"] = "ifresh"
    _db, plan, end = run(BASE, after)
    assert kinds(plan) == [("move", "A.bak"), ("add", "A")]
    assert end["A.bak/a1.txt"] == "A/a1.txt" and end["A"] == "new"


def _renamed(tree, old, new):
    return {(new + k[len(old):] if k == old or k.startswith(old + "/") else k): v for k, v in tree.items()}


def test_folder_renamed_is_a_move():
    after = _renamed(BASE, "B", "B2")
    _db, plan, end = run(BASE, after)
    assert kinds(plan) == [("move", "B2")]
    assert end["B2"] == "B" and end["B2/b1.txt"] == "B/b1.txt"


@pytest.mark.parametrize("inside", ["its-files", "empty", "its-files-edited"])
def test_folder_move_matches_inode_and_type_regardless_of_children(inside):
    before = BASE
    after = _renamed(BASE, "B", "N")
    if inside == "empty":
        del after["N/b1.txt"]
    elif inside == "its-files-edited":
        after["N/b1.txt"] = ("ib1", 13, 900.0)
    db, plan, end = run(before, after)
    assert kinds(plan)[0] == ("move", "N") and ("gone", "B") not in kinds(plan) and ("add", "N") not in kinds(plan)
    assert end["N"] == "B"


def test_folder_renamed_child_edited_is_a_modify_below_the_new_place():
    after = {("A2" + k[1:] if k.startswith("A") else k): v for k, v in BASE.items()}
    after["A2/a1.txt"] = ("ia1", 50, 300.0)
    _db, plan, _ = run(BASE, after)
    assert kinds(plan) == [("move", "A2"), ("modify", "A2/a1.txt")]


def test_rotation_with_a_new_file_at_the_old_name():
    after = dict(BASE)
    after["log.1.txt"] = "ilog"
    after["log.txt"] = ("ilognew", 30, 300.0)
    _db, plan, end = run(BASE, after)
    assert kinds(plan) == [("move", "log.1.txt"), ("add", "log.txt")]
    assert end["log.1.txt"] == "log.txt" and end["log.txt"] == "new"


@pytest.mark.parametrize("depth", [2, 3, 4])
def test_rotation_chain(depth):
    before = {"log.txt": "i0"}
    for i in range(1, depth):
        before[f"log.{i}.txt"] = f"i{i}"
    after = {f"log.{i + 1}.txt": f"i{i}" for i in range(1, depth)}
    after["log.1.txt"] = "i0"
    after["log.txt"] = ("inew", 5, 5.0)
    _db, plan, end = run(before, after)
    assert [k for k, _ in kinds(plan)].count("move") == depth
    assert end["log.txt"] == "new"
    assert end["log.1.txt"] == "log.txt"
    for i in range(1, depth):
        assert end[f"log.{i + 1}.txt"] == f"log.{i}.txt"


def test_rotation_over_the_oldest_generation_replaces_it():
    before = {"log.txt": "i0", "log.1.txt": "i1", "log.2.txt": "i2"}
    after = {"log.2.txt": "i1", "log.1.txt": "i0", "log.txt": ("inew", 5, 5.0)}
    _db, plan, end = run(before, after)
    assert ("gone", "log.2.txt") in kinds(plan) and ("vacate", None) in kinds(plan)
    assert end == {"log.2.txt": "log.1.txt", "log.1.txt": "log.txt", "log.txt": "new"}


@pytest.mark.parametrize("kind", ["files", "folders"])
def test_swap_of_two_tracked_items(kind):
    if kind == "files":
        before = {"a.txt": "ia", "b.txt": "ib"}
        after = {"a.txt": "ib", "b.txt": "ia"}
        x, y = "a.txt", "b.txt"
    else:
        before = {"X": "D:ix", "X/x.txt": "ixx", "Y": "D:iy", "Y/y.txt": "iyy"}
        after = {"X": "D:iy", "X/y.txt": "iyy", "Y": "D:ix", "Y/x.txt": "ixx"}
        x, y = "X", "Y"
    _db, plan, end = run(before, after)
    assert [o.via for o in plan.of("vacate")] == ["cycle"]
    assert end[x] == y and end[y] == x
    if kind == "folders":
        assert end["X/y.txt"] == "Y/y.txt" and end["Y/x.txt"] == "X/x.txt"


def test_rotation_of_three():
    before = {"a": "ia", "b": "ib", "c": "ic"}
    after = {"b": "ia", "c": "ib", "a": "ic"}
    _db, plan, end = run(before, after)
    assert end == {"b": "a", "c": "b", "a": "c"}
    assert len(plan.of("vacate")) == 1


def test_replace_then_move():
    before = {"a.txt": "ia", "b.txt": "ib", "C": "D:iC"}
    # mv a.txt b.txt (replaces b), then mv b.txt C/b.txt
    after = {"C": "D:iC", "C/b.txt": "ia"}
    _db, plan, end = run(before, after)
    assert sorted(kinds(plan)) == [("gone", "b.txt"), ("move", "C/b.txt")]
    assert end["C/b.txt"] == "a.txt"


def test_move_onto_a_tracked_name_replaces_it():
    before = {"a.txt": "ia", "b.txt": "ib"}
    after = {"b.txt": "ia"}
    _db, plan, end = run(before, after)
    assert kinds(plan) == [("vacate", None), ("move", "b.txt"), ("gone", "b.txt")]
    assert end == {"b.txt": "a.txt"}
    assert not plan.of("modify")


def test_file_at_its_own_name_with_another_items_old_inode_is_a_modify():
    """`echo x >> a; mv a b` and `rm a; save b atomically` (the new b gets
    the inode number a just freed, as ext4 does) look the same to a scan.
    b's place holds a file, so b is never taken for deleted (its cloud copy
    trashed): it is a modify, which compares checksums before uploading.
    a is gone."""
    before = {"a.txt": "ia", "b.txt": "ib"}
    after = {"b.txt": ("ia", 99, 500.0)}
    db, plan, end = run(before, after)
    assert kinds(plan) == [("gone", "a.txt"), ("modify", "b.txt")]
    assert [o.node_id for o in plan.of("gone")] == [db.ids["a.txt"]]
    assert end == {"b.txt": "b.txt"}


def test_full_metadata_match_with_other_bytes_does_not_displace_the_item_there():
    """Issue #13, case A: while yagds was stopped, a and b were both
    replaced (no rename of a over b): the new b has a's old inode number,
    size and mtime but other bytes. That is not a renamed over b: b is
    edited at its name, a (a new file at its name) is edited at its name.
    Nothing is gone, so nothing goes to the Drive trash."""
    before = {"a.txt": ("ia", 10, 100.0), "b.txt": ("ib", 10, 101.0)}
    after = {"a.txt": ("inew", 21, 900.0), "b.txt": ("ia", 10, 100.0, "new B data")}
    db, plan, end = run(before, after)
    assert sorted(kinds(plan)) == [("modify", "a.txt"), ("modify", "b.txt")]
    assert end == {"a.txt": "a.txt", "b.txt": "b.txt"}
    # With a's own bytes there it was a renamed over b: a moves, b is gone.
    after["b.txt"] = ("ia", 10, 100.0)
    _db, plan, end = run(before, after)
    assert ("gone", "b.txt") in kinds(plan) and end["b.txt"] == "a.txt"


def test_full_metadata_match_with_other_bytes_at_a_free_name_is_a_new_file():
    """Issue #13, case C: a deleted, a new file with other bytes on its
    freed number, with its size and mtime, at a free name: a new file, and
    a is gone (its Drive file to the Drive trash; the new bytes uploaded as
    a new Drive file, never into a's)."""
    before = {"A": "D:iA", "A/a1.txt": "ia1", "B": "D:iB"}
    after = {"A": "D:iA", "B": "D:iB", "B/a1.txt": ("ia1", 10, 100.0, "XX content")}
    _db, plan, end = run(before, after)
    assert kinds(plan) == [("gone", "A/a1.txt"), ("add", "B/a1.txt")]
    assert end["B/a1.txt"] == "new"


def test_a_file_not_read_is_not_proven():
    """The caller did not read the entry (above the read budget, or it
    cannot be read): `proof` says no, and the file is new where it is."""
    db = DB({"a.txt": "ia"})
    plan = decide("", ROOT, db.rows(), disk({"b.txt": "ia"}), proof=lambda r, e: False)
    assert kinds(plan) == [("gone", "a.txt"), ("add", "b.txt")]


def test_proof_is_asked_only_away_from_home_and_independent_of_its_answers():
    before = {"A": "D:iA", "A/x.txt": "ix", "a.txt": "ia", "b.txt": "ib", "c.txt": "ic"}
    after = {"A2": "D:iA", "A2/x.txt": ("ix", 50, 900.0), "b.txt": "ia", "d.txt": "ic", "c.txt": ("inew", 1, 1.0)}
    for answer in (True, False):
        asked = []
        db = DB(before)
        decide("", ROOT, db.rows(), disk(after), proof=lambda r, e: asked.append((r.path, e.path)) or answer)
        assert sorted(asked) == [("a.txt", "b.txt"), ("c.txt", "d.txt")], answer


def test_a_file_without_a_checksum_is_found_by_stat_only_at_a_free_name():
    """An export of a Google file has no checksum to compare: its inode,
    size and mtime find it as before, but only where no other synced item
    stands (never trashing another item for it)."""
    db = DB({"x.docx": "ix", "y.docx": "iy"})
    rows = db.rows({db.ids["x.docx"]: {"md5": None}, db.ids["y.docx"]: {"md5": None}})
    plan = decide("", ROOT, rows, disk({"z.docx": "ix", "y.docx": "iy"}))
    assert kinds(plan) == [("move", "z.docx")]
    plan = decide("", ROOT, rows, disk({"y.docx": "ix"}))
    assert sorted(kinds(plan)) == [("gone", "x.docx"), ("modify", "y.docx")]


# Files saved over (write a temp file, rename it over the name) while yagds
# was stopped, on a filesystem that reuses inode numbers at once: each new
# file can get the number the previous saved-over file just freed (issues
# #1 and #9: Survey's and Board's link files were trashed in Drive).

def test_chain_of_files_saved_over_with_reused_inodes_keeps_every_item():
    before = {"A": "D:iA", "A/Plan.gddoc": "iP", "A/Deck.gdslides": "iD", "A/Survey.gdform": "iS",
              "A/Board.gdlink": "iB"}
    after = {"A": "D:iA", "A/Plan.gddoc": ("ifresh", 15, 900.0), "A/Deck.gdslides": ("iP", 15, 900.0),
             "A/Survey.gdform": ("iD", 15, 900.0), "A/Board.gdlink": ("iS", 15, 900.0)}
    db, plan, end = run(before, after)
    assert not plan.of("gone") and not plan.of("vacate") and not plan.of("add")
    assert sorted(o.path for o in plan.of("modify")) == sorted(p for p in before if p != "A")
    assert all(end[p] == p for p in before)


def test_two_files_saved_over_each_with_the_others_old_inode_keep_both():
    before = {"a.txt": "ia", "b.txt": "ib"}
    after = {"a.txt": ("ib", 3, 900.0), "b.txt": ("ia", 4, 900.0)}
    _db, plan, end = run(before, after)
    assert sorted(kinds(plan)) == [("modify", "a.txt"), ("modify", "b.txt")]
    assert end == {"a.txt": "a.txt", "b.txt": "b.txt"}


@pytest.mark.parametrize("which", ["file-gets-the-folders", "folder-gets-the-files"])
def test_folder_and_file_recreated_with_each_others_old_inode(which):
    """`rm -r B; mkdir B; write B/b1.txt` (#9): a new file cannot be a
    tracked folder, nor a new folder a tracked file, whatever the number."""
    before = {"B": "D:iB", "B/b1.txt": "ib1"}
    if which == "file-gets-the-folders":
        after = {"B": "D:inewB", "B/b1.txt": ("iB", 16, 900.0)}
    else:
        after = {"B": "D:ib1", "B/b1.txt": ("inew1", 16, 900.0)}
    _db, plan, end = run(before, after)
    assert kinds(plan) == [("modify", "B/b1.txt")]
    assert end == {"B": "B", "B/b1.txt": "B/b1.txt"}


def test_subtree_pass_of_a_recreated_folder_keeps_its_file():
    """The running case of #9: the watcher keeps B (re-created within the
    deletion delay) and scans it; B's old inode is now B/b1.txt's."""
    db = DB({"B": "D:iB", "B/b1.txt": "ib1"})
    b = db.ids["B"]
    rows = [r for r in db.rows() if r.path.startswith("B/")]
    rows.append(Row(b, ROOT, "B", True, 0, 0.0, "iB", in_scope=False))
    plan = decide("B", b, rows, [Entry("B/b1.txt", REG, 16, 900.0, "iB")], is_root=False)
    assert not plan.need_root, plan.reason
    assert kinds(plan) == [("modify", "B/b1.txt")]


def test_other_item_deleted_and_its_inode_reused_at_a_saved_over_name():
    """`rm a; save b atomically`, the new b on a's old inode: b stays."""
    before = {"a.txt": "ia", "b.txt": "ib", "c.txt": "ic"}
    after = {"b.txt": ("ia", 5, 900.0), "c.txt": "ic"}
    db, plan, end = run(before, after)
    assert kinds(plan) == [("gone", "a.txt"), ("modify", "b.txt")]
    assert end == {"b.txt": "b.txt", "c.txt": "c.txt"}


def test_saved_over_item_with_a_change_in_flight_does_not_claim_its_old_inode_elsewhere():
    """A running pass while a's edit (an atomic save) is still being
    uploaded: a's row still has its old inode. b, saved over too, got that
    inode number. a is at home (its place holds a file), so the number at
    b's place is not a: no move of a onto b, and b is not taken for
    deleted."""
    db = DB({"a.txt": "ia", "b.txt": "ib"})
    rows = db.rows({db.ids["a.txt"]: {"edit_in_flight": True}})
    plan = decide("", ROOT, rows, disk({"a.txt": ("inew", 7, 900.0), "b.txt": ("ia", 8, 900.0)}))
    assert sorted(kinds(plan)) == [("modify", "a.txt"), ("modify", "b.txt")]
    assert apply(db, plan) == {"a.txt": "a.txt", "b.txt": "b.txt"}


def test_rotation_seen_by_the_watcher_is_a_move_even_with_a_new_file_at_the_old_name():
    """`mv log log.1; echo >> log.1; touch log` with the rename seen (its
    MOVED_FROM still unpaired): log is at log.1 by inode and type, and the
    new log is added."""
    db = DB({"log.txt": "iL"})
    rows = db.rows({db.ids["log.txt"]: {"renamed_away": True}})
    plan = decide("", ROOT, rows, disk({"log.txt": ("inew", 1, 900.0), "log.1.txt": ("iL", 40, 800.0)}))
    assert kinds(plan) == [("move", "log.1.txt"), ("add", "log.txt")]


def test_link_file_replaced_by_junk_on_another_link_files_inode_and_stat_is_not_that_one():
    """Review F1: Board's link file replaced by junk that sits on Survey's
    old inode with Survey's last-synced size and mtime. Away from its own
    place a link file is only where its Google file id is: no move of
    Survey onto Board, and Board (an invalid link file now) is not gone."""
    db = DB({"Survey.gdform": ("iS", 120, 100.0), "Board.gdlink": ("iB", 130, 101.0)})
    rows = db.rows({db.ids["Survey.gdform"]: {"doc_id": "cl-s"}, db.ids["Board.gdlink"]: {"doc_id": "cl-b"}})
    entries = [Entry("Survey.gdform", REG, 13, 900.0, "inew"), Entry("Board.gdlink", REG, 120, 100.0, "iS")]
    plan = decide("", ROOT, rows, entries)
    assert sorted(kinds(plan)) == [("modify", "Board.gdlink"), ("modify", "Survey.gdform")]
    assert apply(db, plan) == {"Survey.gdform": "Survey.gdform", "Board.gdlink": "Board.gdlink"}


def test_link_files_edited_in_place_stay_even_if_one_now_holds_the_others_id():
    """A.gddoc edited in place to hold B's id, B.gddoc edited in place to
    hold none: both are still on their own inodes at their own names.
    Neither is moved or gone (B's id in A's file is not B moved there)."""
    db = DB({"A.gddoc": ("iA", 60, 100.0), "B.gddoc": ("iB", 61, 101.0)})
    rows = db.rows({db.ids["A.gddoc"]: {"doc_id": "cl-a"}, db.ids["B.gddoc"]: {"doc_id": "cl-b"}})
    entries = [Entry("A.gddoc", REG, 70, 900.0, "iA", doc_id="cl-b"), Entry("B.gddoc", REG, 5, 901.0, "iB")]
    plan = decide("", ROOT, rows, entries)
    assert sorted(kinds(plan)) == [("modify", "A.gddoc"), ("modify", "B.gddoc")]
    assert apply(db, plan) == {"A.gddoc": "A.gddoc", "B.gddoc": "B.gddoc"}


def test_two_link_files_swapped_by_rename_follow_their_ids():
    db = DB({"A.gddoc": ("iA", 60, 100.0), "B.gddoc": ("iB", 61, 101.0)})
    rows = db.rows({db.ids["A.gddoc"]: {"doc_id": "cl-a"}, db.ids["B.gddoc"]: {"doc_id": "cl-b"}})
    entries = [Entry("A.gddoc", REG, 61, 101.0, "iB", doc_id="cl-b"),
               Entry("B.gddoc", REG, 60, 100.0, "iA", doc_id="cl-a")]
    plan = decide("", ROOT, rows, entries)
    assert not plan.of("gone") and not plan.of("modify") and not plan.of("add")
    assert apply(db, plan) == {"A.gddoc": "B.gddoc", "B.gddoc": "A.gddoc"}


def test_link_file_edited_in_place_under_a_moved_folder_is_still_itself():
    """Review F4: unseen, B/Two.gddoc is edited in place so that it holds
    One's id (its own inode, size and mtime), One's link file is deleted
    and B is renamed to Moved. Two is still on its own inode at its own
    name below where this pass found B: it is Two, not One moved there. B
    moves, One is gone (the user deleted its link file), Two stays."""
    db = DB({"A": "D:iA", "A/One.gddoc": ("i1", 60, 100.0), "B": "D:iB", "B/Two.gddoc": ("i2", 61, 101.0)})
    rows = db.rows({db.ids["A/One.gddoc"]: {"doc_id": "cl-one"}, db.ids["B/Two.gddoc"]: {"doc_id": "cl-two"}})
    entries = [Entry("A", DIR, ino="iA"), Entry("Moved", DIR, ino="iB"),
               Entry("Moved/Two.gddoc", REG, 61, 101.0, "i2", doc_id="cl-one")]
    plan = decide("", ROOT, rows, entries)
    assert kinds(plan) == [("move", "Moved"), ("gone", "A/One.gddoc")]
    assert plan.fates[db.ids["B/Two.gddoc"]] == "keep"
    assert apply(db, plan) == {"A": "A", "Moved": "B", "Moved/Two.gddoc": "B/Two.gddoc"}


def test_folder_rows_with_one_inode_are_settled_after_their_parents_whatever_the_row_order():
    """Two folder rows record one inode: X/D (the real one) and Y/D (a
    stale row). X is renamed onto Y's name, unseen, and Y is gone. Y/D on
    disk is X/D below where X is now. Whatever order the rows come in,
    X's place is known before the tie-break between the two D rows runs,
    so the stale row at its recorded path is not taken for the entry and
    the real one is not "gone"."""
    db = DB({"X": "D:iX", "Y": "D:iY", "X/D": "D:iD", "Y/D": "D:iD"})
    rows = list(reversed(db.rows()))  # children first
    plan = decide("", ROOT, rows, disk({"Y": "D:iX", "Y/D": "D:iD"}))
    assert [(o.kind, o.node_id, o.path) for o in plan.of("gone")] == [("gone", db.ids["Y"], "Y")]
    assert plan.fates[db.ids["X/D"]] == "keep" and plan.fates[db.ids["Y/D"]] == "with-parent"
    assert apply(db, plan) == {"Y": "X", "Y/D": "X/D"}


def test_two_rows_with_one_inode_the_one_at_its_own_name_keeps_it_before_any_id():
    """Review F4: X.gddoc and Y.gddoc both record inode ix (Y's row is
    stale). X.gddoc, still on ix at its own name, was edited in place and
    holds Y's id now; Y's link file is gone. The own-name tie-break comes
    before the ids: X is X (edited), and Y's id in X's file is not Y moved
    there. Y is gone."""
    db = DB({"X.gddoc": ("ix", 60, 100.0), "Y.gddoc": ("ix", 61, 101.0)})
    rows = db.rows({db.ids["X.gddoc"]: {"doc_id": "cl-x"}, db.ids["Y.gddoc"]: {"doc_id": "cl-y"}})
    plan = decide("", ROOT, rows, [Entry("X.gddoc", REG, 70, 900.0, "ix", doc_id="cl-y")])
    assert kinds(plan) == [("gone", "Y.gddoc"), ("modify", "X.gddoc")]
    assert apply(db, plan) == {"X.gddoc": "X.gddoc"}


def test_rename_seen_by_the_watcher_never_takes_another_items_place_by_inode_alone():
    """Review: a weak match (inode and type only) onto another tracked
    item's place would make that item "gone". a's inode at b's place with
    other size and mtime: b is edited by name; a, whose place is empty, is
    gone (as when the watcher pairs a rename over b: a's cloud file goes,
    b's gets the bytes)."""
    db = DB({"a.txt": "ia", "b.txt": "ib"})
    rows = db.rows({db.ids["a.txt"]: {"renamed_away": True}})
    plan = decide("", ROOT, rows, disk({"b.txt": ("ia", 30, 900.0)}))
    assert kinds(plan) == [("gone", "a.txt"), ("modify", "b.txt")]
    assert apply(db, plan) == {"b.txt": "b.txt"}


def test_unseen_rotation_during_an_upload_without_birth_times_is_found_by_name():
    """Without a birth time to compare (a filesystem without one), nothing
    holds that inode number (the upload reads by path), and log.1.txt may
    as well hold unrelated bytes on a reused number: stat cannot tell. Its
    bytes are not log's synced ones, so the name decides: log.txt keeps
    its Drive file (the new log becomes its next version) and log.1.txt is
    a new file. Nothing is trashed, and no Drive file gets bytes that are
    not proven to be its own file's."""
    db = DB({"log.txt": "iL"})
    rows = db.rows({db.ids["log.txt"]: {"edit_in_flight": True}})
    for log1 in [("iL", 400, 800.0), ("iL", 10, 100.0, "unrelated bytes")]:
        plan = decide("", ROOT, rows, disk({"log.txt": ("inew", 7, 900.0), "log.1.txt": log1}))
        assert kinds(plan) == [("add", "log.1.txt"), ("modify", "log.txt")]
    plan = decide("", ROOT, rows, disk({"log.txt": ("inew", 7, 900.0), "log.1.txt": "iL"}))
    assert kinds(plan) == [("move", "log.1.txt"), ("add", "log.txt")], "its synced bytes prove it"
def test_weak_match_never_takes_the_place_of_an_item_whose_folder_moved():
    """The place an item holds is below wherever this pass found its folder:
    D moved to E (unseen); a, with an edit in flight, left its place, and
    its old number is at E/b.txt, b's place now. b stays b."""
    db = DB({"D": "D:iD", "D/b.txt": "ib", "a.txt": "ia"})
    rows = db.rows({db.ids["a.txt"]: {"edit_in_flight": True}})
    plan = decide("", ROOT, rows, disk({"E": "D:iD", "E/b.txt": ("ia", 30, 900.0)}))
    assert ("move", "E") in kinds(plan) and ("modify", "E/b.txt") in kinds(plan)
    assert [o.node_id for o in plan.of("gone")] == [db.ids["a.txt"]]
    assert apply(db, plan) == {"E": "D", "E/b.txt": "D/b.txt"}


def test_folder_archived_and_recreated_with_a_file_moved_into_it():
    """Sequence: mkdir new1; mv A new1/A; mkdir A; mv B/b1.txt
    A/b1.txt; write a new, longer B/b1.txt."""
    after = {k: v for k, v in BASE.items() if not k.startswith(("A", "B/"))}
    for k, v in BASE.items():
        if k.startswith("A"):
            after["new1/" + k] = v
    after.update({"new1": "D:inew1", "A": "D:iA2", "A/b1.txt": "ib1", "B/b1.txt": ("ib1new", 40, 300.0)})
    db, plan, end = run(BASE, after)
    assert not plan.of("modify")
    held = {o.node_id: o.path for o in plan.of("hold")}
    assert held == {db.ids["A"]: "new1/A", db.ids["B/b1.txt"]: "A/b1.txt"}
    assert sorted(o.path for o in plan.of("add")) == ["A", "B/b1.txt", "new1"]
    assert end["B/b1.txt"] == "new" and end["A"] == "new"

    # new1 is created; its own pass finds A there (the hold) with its content.
    a = db.ids["A"]
    rows = []
    for r in DB(BASE).rows():
        if r.node_id == a:
            rows.append(Row(a, ROOT, ".vacated-a", True, 0, 0.0, "iA", in_scope=False, hold=("new1/A", "iA")))
        elif r.path.startswith("A/"):
            rows.append(r)
    sub = decide("new1", 9001, rows, [e for e in disk(after) if e.path.startswith("new1/")], is_root=False)
    assert not sub.need_root, sub.reason
    assert kinds(sub) == [("move", "new1/A")]


def test_seed_38_rotation_inside_an_archived_folder():
    before = {"A": "D:iA", "A/log.txt": "i0", "A/log.1.txt": "i1"}
    after = {"new3": "D:in3", "new3/A": "D:iA", "new3/A/log.1.txt": "i0",
             "new3/A/log.txt": ("inew", 5, 5.0), "A": "D:iA2"}
    db, plan, end = run(before, after)
    assert [o.node_id for o in plan.of("hold")] == [db.ids["A"]]
    assert [(o.node_id, o.path) for o in plan.of("move")] == [(db.ids["A/log.txt"], "new3/A/log.1.txt")]
    assert [o.node_id for o in plan.of("gone")] == [db.ids["A/log.1.txt"]]
    assert sorted(o.path for o in plan.of("add")) == ["A", "new3"]
    assert not plan.of("modify")


def test_two_rows_at_one_path_are_deduped_without_a_cloud_delete():
    """Two rows recorded at one local path: the one the entry is keeps the
    name; the other loses its local link ("unlink": brought down again
    under a free name), never "gone" (which would trash its cloud copy)."""
    db = DB({"a.txt": "ia"})
    db.nodes[150] = (ROOT, "a.txt")
    db.info[150] = (False, "ia-old", 3, 1.0)
    plan = decide("", ROOT, db.rows(), disk({"a.txt": "ia"}))
    assert [(o.kind, o.node_id) for o in plan.ops] == [("unlink", 150)]
    assert plan.fates[150] == "unlink" and plan.fates[db.ids["a.txt"]] == "keep"
    assert apply(db, plan) == {"a.txt": "a.txt"}


def test_two_rows_with_one_inode_at_one_path_keep_one():
    db = DB({"a.txt": "ia"})
    db.nodes[150] = (ROOT, "a.txt")
    db.info[150] = db.info[db.ids["a.txt"]]
    plan = decide("", ROOT, db.rows(), disk({"a.txt": "ia"}))
    assert [o.kind for o in plan.ops] == ["unlink"]
    assert not plan.of("gone") and not plan.of("vacate")
    assert len(apply(db, plan)) == 1


def test_two_rows_at_one_path_the_inode_picks_the_one_that_keeps_it():
    """Same size and mtime, different inodes: the row whose inode is the
    entry's keeps the name (else the other would get a modify and upload
    this content over its own cloud file)."""
    db = DB({"a.txt": "ia"})
    db.nodes[99] = (ROOT, "a.txt")  # a lower id: a tie on everything else would pick it
    db.info[99] = (False, "ib", 10, 100.0)
    plan = decide("", ROOT, db.rows(), disk({"a.txt": "ia"}))
    assert [(o.kind, o.node_id) for o in plan.ops] == [("unlink", 99)]
    assert not plan.of("modify")


def test_two_rows_at_one_path_with_nothing_on_disk():
    """Nothing is at the name any more: one row is gone (a delete), the
    other is only unlinked (brought down again), never a second delete."""
    db = DB({"a.txt": "ia", "b.txt": "ib"})
    db.nodes[150] = (ROOT, "a.txt")
    db.info[150] = (False, "ic", 10, 100.0)
    plan = decide("", ROOT, db.rows(), disk({"b.txt": "ib"}))
    assert [(o.kind, o.node_id) for o in plan.ops] == [("unlink", 150), ("gone", db.ids["a.txt"])]


def test_two_folder_rows_at_one_path_children_found_by_inode_move_to_the_kept_one():
    db = DB({"X": "D:iX", "X/f1.txt": "i1"})
    db.nodes[150] = (ROOT, "X")
    db.info[150] = (True, "iY", 0, 0.0)
    db.nodes[151] = (150, "f2.txt")
    db.info[151] = (False, "i2", 10, 100.0)
    after = {"X": "D:iX", "X/f1.txt": "i1", "X/f2.txt": "i2"}
    plan = decide("", ROOT, db.rows(), disk(after))
    assert [(o.kind, o.node_id, o.path) for o in plan.ops] == [("move", 151, "X/f2.txt"), ("unlink", 150, "X")]
    assert plan.of("move")[0].parent_id == db.ids["X"]
    apply(db, plan)
    assert db.nodes[151] == (db.ids["X"], "f2.txt") and 150 not in db.nodes


def test_two_rows_at_one_path_below_the_top_need_a_root_pass():
    db = DB({"A": "D:iA", "A/a.txt": "ia"})
    db.nodes[150] = (db.ids["A"], "a.txt")
    db.info[150] = (False, "ix", 3, 1.0)
    rows = [r for r in db.rows() if r.node_id != db.ids["A"]]
    plan = decide("A", db.ids["A"], rows, [Entry("A/a.txt", REG, 10, 100.0, "ia")], is_root=False)
    assert plan.need_root


def test_hard_link_gives_no_inode_evidence():
    before = {"a.txt": "ia"}
    after = {"a.txt": "ia", "b.txt": "ia"}
    _db, plan, end = run(before, after)
    assert kinds(plan) == [("add", "b.txt")]
    assert end["a.txt"] == "a.txt"


def test_hard_link_after_a_rename_falls_back_to_names():
    before = {"a.txt": "ia"}
    after = {"b.txt": "ia", "c.txt": "ia"}
    _db, plan, _ = run(before, after)
    assert sorted(kinds(plan)) == [("add", "b.txt"), ("add", "c.txt"), ("gone", "a.txt")]


@pytest.mark.parametrize("direction", ["file-to-folder", "folder-to-file"])
def test_type_change_is_only_reported(direction):
    if direction == "file-to-folder":
        before = {"t.txt": "it"}
        after = {"t.txt": "D:inewdir", "t.txt/inner.txt": "iin"}
    else:
        before = {"T": "D:iT", "T/x.txt": "ix"}
        after = {"T": ("inewfile", 3, 3.0)}
    _db, plan, _ = run(before, after)
    assert [o.kind for o in plan.ops] == ["typechange"]


def test_file_moved_away_and_a_folder_made_at_its_name():
    before = {"t.txt": "it"}
    after = {"t2.txt": "it", "t.txt": "D:inewdir"}
    _db, plan, end = run(before, after)
    assert kinds(plan) == [("move", "t2.txt"), ("add", "t.txt")]


def test_deleted_file_is_gone_without_a_vacate():
    after = {k: v for k, v in BASE.items() if k != "top.txt"}
    _db, plan, _ = run(BASE, after)
    assert kinds(plan) == [("gone", "top.txt")]


def test_deleted_folder_with_a_child_moved_out_first():
    after = {k: v for k, v in BASE.items() if not k.startswith("A")}
    after["B/a1.txt"] = "ia1"
    db, plan, end = run(BASE, after)
    assert kinds(plan) == [("move", "B/a1.txt"), ("gone", "A")]
    assert end["B/a1.txt"] == "A/a1.txt"


@pytest.mark.parametrize("new", [("ireused", 99, 100.0), ("ireused", 10, 250.0)], ids=["size", "mtime"])
def test_reused_inode_with_other_size_or_mtime_is_not_a_move(new):
    before = {"a.txt": ("ireused", 10, 100.0)}
    after = {"c.txt": new}
    _db, plan, _ = run(before, after)
    assert sorted(kinds(plan)) == [("add", "c.txt"), ("gone", "a.txt")]


def test_renamed_away_seen_by_the_watcher_takes_inode_and_type_only():
    db = DB({"a.txt": ("ia", 10, 100.0)})
    rows = db.rows({db.ids["a.txt"]: {"renamed_away": True}})
    plan = decide("", ROOT, rows, disk({"b.txt": ("ia", 20, 200.0)}))
    assert kinds(plan) == [("move", "b.txt")]


def test_held_item_still_where_it_was_held():
    db = DB({"top.txt": "itop"})
    db.nodes[db.ids["top.txt"]] = (ROOT, ".vacated-x")
    rows = db.rows({db.ids["top.txt"]: {"hold": ("N/top.txt", "itop")}})
    plan = decide("", ROOT, rows, disk({"N": "D:iN", "N/top.txt": ("itop", 77, 7.0)}))
    assert [(o.kind, o.path) for o in plan.ops] == [("vacate", None), ("hold", "N/top.txt"), ("add", "N")]


def test_google_doc_link_rewritten_and_moved_is_found_by_its_id():
    db = DB({"Plan.gdoc": ("idoc", 50, 1.0), "B": "D:iB"})
    rows = db.rows({db.ids["Plan.gdoc"]: {"doc_id": "cl-plan"}})
    entries = [Entry("B", DIR, ino="iB"), Entry("B/Plan.gdoc", REG, 60, 9.0, "inewlink", doc_id="cl-plan")]
    plan = decide("", ROOT, rows, entries)
    assert [(o.kind, o.path, o.via) for o in plan.ops] == [("move", "B/Plan.gdoc", "doc")]


def test_ignored_tracked_entry_and_untracked_ignored_entry():
    db = DB({"a.txt": "ia"})
    entries = [Entry("a.txt", REG, 10, 100.0, "ia", ignored=True), Entry("b.tmp", REG, 1, 1.0, "ib", ignored=True)]
    plan = decide("", ROOT, db.rows(), entries)
    assert kinds(plan) == [("ignore", "a.txt")]


def test_nothing_below_an_unlisted_folder_is_decided():
    after = {k: v for k, v in BASE.items() if not k.startswith("A/")}
    _db, plan, _ = run(BASE, after, unlisted=["A"])
    assert plan.ops == []


def test_subtree_pass_asks_for_a_root_pass_when_something_is_missing():
    db = DB({"A": "D:iA", "A/a1.txt": "ia1", "A/a2.txt": "ia2"})
    rows = [r for r in db.rows() if r.path.startswith("A/")]
    plan = decide("A", db.ids["A"], rows, [Entry("A/a1.txt", REG, 10, 100.0, "ia1")], is_root=False)
    assert plan.need_root and plan.ops == []


def test_subtree_pass_asks_for_a_root_pass_for_an_item_from_outside():
    outside = Row(500, ROOT, "top.txt", False, 10, 100.0, "itop", in_scope=False)
    plan = decide("A", 7, [outside], [Entry("A/top.txt", REG, 10, 100.0, "itop")], is_root=False)
    assert plan.need_root


def test_subtree_pass_takes_a_held_item_and_its_content():
    held = Row(500, ROOT, ".vacated-500", True, 0, 0.0, "iX", in_scope=False, hold=("N/X", "iX"))
    child = Row(501, 500, ".vacated-500/x.txt", False, 10, 100.0, "ix")
    entries = [Entry("N/X", DIR, ino="iX"), Entry("N/X/x.txt", REG, 10, 100.0, "ix"),
               Entry("N/X/new.txt", REG, 1, 1.0, "inew")]
    plan = decide("N", 7, [held, child], entries, is_root=False)
    assert not plan.need_root
    assert kinds(plan) == [("move", "N/X"), ("add", "N/X/new.txt")]


def test_new_folder_content_is_left_to_the_folder_add():
    after = dict(BASE)
    after.update({"N": "D:iN", "N/x.txt": "ix", "N/deep": "D:id", "N/deep/y.txt": "iy"})
    _db, plan, _ = run(BASE, after)
    assert kinds(plan) == [("add", "N")]


def test_items_moved_into_a_held_folder_are_moves_into_it():
    """Inside a folder that is itself held, a rename is a move within it."""
    before = {"A": "D:iA", "A/x.txt": "ix"}
    after = {"N": "D:iN", "N/A": "D:iA", "N/A/y.txt": "ix"}
    db, plan, _ = run(before, after)
    assert [(o.kind, o.node_id) for o in plan.ops if o.kind in ("hold", "move")] == [
        ("hold", db.ids["A"]), ("move", db.ids["A/x.txt"])]


@pytest.mark.parametrize("seed", range(300))
def test_random_moves_always_end_with_one_row_per_path(seed):
    """Random renames, moves, swaps, deletes and new items: the plan applies
    without a name clash and every row ends at the path holding its inode
    or at its own name, and no item at its own name is taken for deleted
    unless another item was found there by its inode."""
    import random
    rng = random.Random(seed)
    before: Dict[str, object] = {}
    for d in ("A", "B", "A/S"):
        before[d] = f"D:i{d}"
    for i in range(8):
        before[f"{rng.choice(['', 'A/', 'B/', 'A/S/'])}f{i}.txt"] = (f"if{i}", 10 + i, 100.0 + i)
    after = dict(before)
    for _ in range(rng.randint(1, 6)):
        files = [p for p, v in after.items() if not (isinstance(v, str) and v.startswith("D:"))]
        dirs = [""] + [p for p, v in after.items() if isinstance(v, str) and v.startswith("D:")]
        op = rng.choice(["mv", "mv", "swap", "rm", "new", "replace"])
        if op == "mv" and files:
            src = rng.choice(files)
            dst = join(rng.choice(dirs), f"m{rng.randint(0, 9)}.txt")
            if dst not in after:
                after[dst] = after.pop(src)
        elif op == "swap" and len(files) >= 2:
            a, b = rng.sample(files, 2)
            after[a], after[b] = after[b], after[a]
        elif op == "rm" and files:
            after.pop(rng.choice(files))
        elif op == "new":
            after[join(rng.choice(dirs), f"n{rng.randint(0, 9)}.txt")] = (f"inew{rng.random()}", 1, 1.0)
        elif op == "replace" and len(files) >= 2:
            a, b = rng.sample(files, 2)
            after[b] = after.pop(a)
    db = DB(before)
    plan = decide("", ROOT, db.rows(), disk(after))
    end = apply(db, plan)
    ino_of_before = {p: _spec(v)[1] for p, v in before.items()}
    for path, who in end.items():
        assert path in after, (path, who)
        if who != "new":
            # A tracked item is only ever at a path holding its own inode, or
            # at its own name.
            here = _spec(after[path])[1]
            if here != ino_of_before[who]:
                assert path == who, (path, who, here)
    for o in plan.of("modify"):
        assert o.path == db.path(o.node_id), o
    # A file at its own name is never taken for deleted unless another
    # item, found there by its inode, took the name.
    for o in plan.of("gone"):
        if o.path in after:
            assert o.path in end and end[o.path] not in ("new", o.path), (o, end.get(o.path))
    # Every entry on disk is accounted for.
    assert set(end) == set(after), (sorted(set(after) - set(end)), sorted(set(end) - set(after)))


@pytest.mark.parametrize("seed", range(200))
def test_random_saves_over_with_reused_inodes_never_delete_a_file_at_its_name(seed):
    """Files saved over (a new inode), deleted, and folders re-created while
    yagds was stopped, on a filesystem that hands each new file or folder a
    number just freed: every tracked item whose name still holds an entry
    of its type stays at that name, and only deleted items are gone."""
    import random
    rng = random.Random(seed)
    before: Dict[str, object] = {"A": "D:iA", "B": "D:iB"}
    for i in range(8):
        before[f"{rng.choice(['', 'A/', 'B/'])}f{i}.txt"] = (f"if{i}", 10 + i, 100.0 + i)
    after = dict(before)
    freed: List[str] = []
    deleted = set()
    for k in range(rng.randint(1, 8)):
        files = [p for p, v in after.items() if not (isinstance(v, str) and v.startswith("D:"))]
        op = rng.choice(["save", "save", "rm", "rmdir"])
        ino = freed.pop(rng.randrange(len(freed))) if freed and rng.random() < 0.8 else f"ifresh{k}"
        if op == "save" and files:
            f = rng.choice(files)
            freed.append(_spec(after[f])[1])
            after[f] = (ino, 50 + k, 900.0 + k)
        elif op == "rm" and files:
            f = rng.choice(files)
            freed.append(_spec(after.pop(f))[1])
            deleted.add(f)
        elif op == "rmdir":
            # rm -r D; mkdir D; the files written again (each new inode).
            d = rng.choice(["A", "B"])
            gone = [p for p in after if p.startswith(d + "/")]
            freed.extend(_spec(after[p])[1] for p in gone)
            after[d] = "D:" + (freed.pop(rng.randrange(len(freed))) if freed and rng.random() < 0.8
                               else f"ifreshd{k}")
            for p in gone:
                after[p] = (freed.pop(rng.randrange(len(freed))) if freed and rng.random() < 0.8 else f"ifresh{k}{p}",
                            60 + k, 950.0 + k)
    db = DB(before)
    plan = decide("", ROOT, db.rows(), disk(after))
    end = apply(db, plan)
    for path in before:
        if path in after and _spec(after[path])[0] == _spec(before[path])[0]:
            assert end.get(path) == path, (path, end.get(path), kinds(plan))
    assert {o.path for o in plan.of("gone")} <= deleted, kinds(plan)
    assert set(end) == set(after)


@pytest.mark.parametrize("scope", ["", "A"])
def test_a_failed_listing_of_the_scope_itself_decides_nothing(scope):
    """A listing that fails is never an empty folder."""
    db = DB(BASE)
    rows = [r for r in db.rows() if not scope or r.path.startswith(scope + "/")]
    node = ROOT if not scope else db.ids[scope]
    plan = decide(scope, node, rows, [], unlisted=[scope], is_root=not scope)
    assert plan.ops == [] and not plan.need_root


def test_entry_that_cannot_be_stated_is_unknown_not_missing():
    """Listed but not stat'ed (unlisted at its own path): no delete."""
    after = {k: v for k, v in BASE.items() if k not in ("top.txt", "A/sub", "A/sub/s1.txt")}
    _db, plan, _ = run(BASE, after, unlisted=["top.txt", "A/sub"])
    assert plan.ops == []
