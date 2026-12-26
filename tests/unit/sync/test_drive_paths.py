"""The Drive path grammar (yagds/selsync.py, "Drive paths"): the
parser, the written form, the walk over an account database that finds
the one item a path names, the error for an ambiguous name, and
cloud_path_of, whose paths read back to the same item."""

from __future__ import annotations

from datetime import datetime
import shlex
from pathlib import Path
from typing import List, Optional

import pytest

from yagds.core.db import AccountSyncDB
from yagds.app.headless import cloud_path_of
from yagds.core.models import CloudItem, FSItem, FSItemType, SpecialRootID
from yagds.sync.selsync import (
    AmbiguousPathError,
    DrivePath,
    PathError,
    drive_path_text,
    escape_name,
    find_drive_item,
    parse_drive_path,
)

MAIN, SHARED, TEAM = SpecialRootID.MAIN.value, SpecialRootID.SHARED.value, SpecialRootID.TEAM.value
ODD_NAMES = ["a/b", "back\\slash", "line\nbreak", "tab\there", "bell\x07", "del\x7f", " spaces ", "id:x",
             "Shared drives", "naïve ünï", "c1\x85", "\\/", "end\\"]


# -- the parser ------------------------------------------------------------------------------------


@pytest.mark.parametrize("text, expected", [
    ("Documents", DrivePath(MAIN, None, ("Documents",))),
    ("Work/Reports", DrivePath(MAIN, None, ("Work", "Reports"))),
    ("My Drive", DrivePath(MAIN, None, ())),
    ("My Drive/", DrivePath(MAIN, None, ())),
    ("My Drive/Work", DrivePath(MAIN, None, ("Work",))),
    ("My Drive/Shared drives", DrivePath(MAIN, None, ("Shared drives",))),
    ("id:1AbCdEf", DrivePath(None, "1AbCdEf", ())),
    ("id:1AbCdEf/2024/", DrivePath(None, "1AbCdEf", ("2024",))),
    ("My Drive/id:x", DrivePath(MAIN, None, ("id:x",))),
    ("Work/id:x", DrivePath(MAIN, None, ("Work", "id:x"))),
    ("id:1A/id:2B", DrivePath(None, "1A", ("id:2B",))),
    ("Work/", DrivePath(MAIN, None, ("Work",))),
    (" spaced / name ", DrivePath(MAIN, None, (" spaced ", " name "))),
    ("my drive/x", DrivePath(MAIN, None, ("my drive", "x"))),
    ("a\\/b", DrivePath(MAIN, None, ("a/b",))),
    ("a\\\\/b", DrivePath(MAIN, None, ("a\\", "b"))),
    ("a\\/", DrivePath(MAIN, None, ("a/",))),
    ("l\\nb\\tt\\x07\\x7F\\x85", DrivePath(MAIN, None, ("l\nb\tt\x07\x7f\x85",))),
])
def test_the_parser_reads_trees_ids_names_and_escapes(text: str, expected: DrivePath) -> None:
    assert parse_drive_path(text) == expected


@pytest.mark.parametrize("text, match", [
    ("", "Give a Drive path"),
    (None, "Give a Drive path"),
    ("/Work", "starts with /"),
    ("/", "starts with /"),
    ("a//b", "empty part"),
    ("a//", "empty part"),
    ("Work\\", "not an escape"),
    ("Work\\q", "not an escape"),
    ("a\\ b", "not an escape"),
    ("a\\x41", "not a control character"),
    ("a\\x0", "not a control character"),
    ("a\\xzz", "not a control character"),
    ("id:", "Drive id"),
    ("id:/x", "Drive id"),
])
def test_the_parser_refuses_what_it_cannot_read(text: Optional[str], match: str) -> None:
    with pytest.raises(PathError, match=match):
        parse_drive_path(text)


@pytest.mark.parametrize("name", ODD_NAMES)
def test_a_written_name_reads_back_to_the_same_name(name: str) -> None:
    for path in (DrivePath(MAIN, None, ("Work", name)),
                 DrivePath(None, "1AbC", (name, "x"))):
        text = drive_path_text(path)
        assert parse_drive_path(text) == path, text
        assert parse_drive_path(drive_path_text(path, folder=True)) == path
    assert not any(c in escape_name(name) for c in "\n\t\x07\x7f\x85"), "control characters are escaped"
    assert "/" not in escape_name(name).replace("\\/", "")


def test_the_written_form_starts_with_a_tree_and_folders_end_with_a_slash() -> None:
    assert drive_path_text(DrivePath(MAIN, None, ("Work", "a/b"))) == "My Drive/Work/a\\/b"
    assert drive_path_text(DrivePath(MAIN, None, ("id:x",))) == "My Drive/id:x"
    assert drive_path_text(DrivePath(MAIN, None, ("Work",)), folder=True) == "My Drive/Work/"
    assert drive_path_text(DrivePath(None, "1AbC", ("2024",))) == "id:1AbC/2024"


# -- the walk over the account database ----------------------------------------------------------------


@pytest.fixture
def db(tmp_path: Path):
    acc_db = AccountSyncDB("acc", tmp_path / "acc.db")
    yield acc_db
    acc_db.close()


def _item(db: AccountSyncDB, parent: int, cl_id: str, name: str, kind: str = "F", size: Optional[int] = None,
          mtime: float = 0.0, local: bool = False, mime: Optional[str] = None) -> int:
    nid = db.add_node(parent_id=parent)
    fs = FSItem(node_id=nid, fs_name=name, fs_type=FSItemType.DIR.value if kind == "F" else FSItemType.REG.value) \
        if local else None
    db.add_synced_item(node_id=nid, fs_item=fs, cl_item=CloudItem(node_id=nid, cl_id=cl_id, cl_name=name,
                                                                   cl_type=kind, cl_size=size, cl_mtime=mtime,
                                                                   cl_mime_type=mime))
    return nid


T1, T2 = 1_790_000_000.0, 1_795_000_000.0


@pytest.fixture
def tree(db: AccountSyncDB):
    """My Drive/Work/{Reports (twice), Old, old2, todo.txt, Plan (twice, Google Docs)}, each Reports
    with a 2024 folder; Shared drives/Team; odd names at the top."""
    n = {}
    n["Work"] = _item(db, MAIN, "work", "Work", local=True)
    n["R1"] = _item(db, n["Work"], "rep1", "Reports", mtime=T1, local=True)
    n["R2"] = _item(db, n["Work"], "rep2", "Reports", mtime=T2)
    n["R1/2024"] = _item(db, n["R1"], "r1-2024", "2024", local=True)
    n["R2/2024"] = _item(db, n["R2"], "r2-2024", "2024")
    for i in range(3):
        _item(db, n["R1"], f"r1-f{i}", f"f{i}.txt", kind="B", size=10)
    n["Old"] = _item(db, n["Work"], "old", "Old")
    n["todo"] = _item(db, n["Work"], "todo", "todo.txt", kind="B", size=2048, mtime=T1)
    n["P1"] = _item(db, n["Work"], "plan1", "Plan", kind="G", mtime=T1,
                    mime="application/vnd.google-apps.document")
    n["P2"] = _item(db, n["Work"], "plan2", "Plan", kind="G", mtime=T2,
                    mime="application/vnd.google-apps.document")
    n["Team"] = _item(db, TEAM, "drive-team", "Team")
    n["Team/Plans"] = _item(db, n["Team"], "team-plans", "Plans")
    for i, name in enumerate(ODD_NAMES):
        n[name] = _item(db, MAIN, f"odd{i}", name, kind="B", size=1)
    return n


def _find(db: AccountSyncDB, text: str, **kw) -> int:
    return find_drive_item(db, parse_drive_path(text), **kw)


def test_a_path_finds_its_item_by_exact_names(db, tree) -> None:
    assert _find(db, "Work") == tree["Work"]
    assert _find(db, "My Drive/Work/Old/") == tree["Old"]
    assert _find(db, "Work/todo.txt") == tree["todo"]
    assert _find(db, "My Drive") == MAIN
    assert _find(db, "My Drive/id:x") == tree["id:x"]
    assert _find(db, "My Drive/Shared drives") == tree["Shared drives"]
    # A first id: part starts from that item.
    assert _find(db, "id:rep2/2024") == tree["R2/2024"]
    assert _find(db, "id:work/Old") == tree["Old"]
    with pytest.raises(PathError, match="No item has the id nope"):
        _find(db, "id:nope")
    with pytest.raises(PathError, match="No item 'My Drive/id:work'"):
        _find(db, "My Drive/id:work")  # id: after the first part is a name


def test_no_match_is_an_error_that_suggests_the_one_name_differing_in_case(db, tree) -> None:
    with pytest.raises(PathError) as e:
        _find(db, "Work/old")
    assert str(e.value) == "No item 'My Drive/Work/old'. Did you mean 'My Drive/Work/Old'?"
    # Two names that differ only in case from it: no suggestion.
    _item(db, tree["Work"], "old-upper", "OLD")
    with pytest.raises(PathError) as e:
        _find(db, "Work/old")
    assert str(e.value) == "No item 'My Drive/Work/old'."
    with pytest.raises(PathError, match=r"^No item 'My Drive/Work/Nothing'\.$"):
        _find(db, "Work/Nothing/below")
    with pytest.raises(PathError, match="No item 'My Drive/ spaces'"):
        _find(db, " spaces")  # spaces are part of the name
    with pytest.raises(PathError, match=r"^'My Drive/Work/todo\.txt' is a file, not a folder\.$"):
        _find(db, "Work/todo.txt/x")


def test_an_ambiguous_last_part_lists_every_candidate_and_picks_none(db, tree) -> None:
    where = {tree["R1"]: "/home/alice/GoogleDrive/Work/Reports"}
    with pytest.raises(AmbiguousPathError) as e:
        _find(db, "My Drive/Work/Reports", local_path_of=where.get)
    assert e.value.candidates == [tree["R1"], tree["R2"]]
    d1 = datetime.fromtimestamp(T1).strftime("%Y-%m-%d %H:%M")
    d2 = datetime.fromtimestamp(T2).strftime("%Y-%m-%d %H:%M")
    assert str(e.value).splitlines() == [
        "Several items are named 'Reports' in My Drive/Work. Use one of these paths:",
        f"  id:rep1    My Drive/Work/Reports: folder, 4 items, changed {d1}, synced in "
        f"/home/alice/GoogleDrive/Work/Reports",
        f"  id:rep2    My Drive/Work/Reports: folder, 1 item, changed {d2}, not synced",
    ]
    assert "yagds" not in str(e.value), "the hint prints no command"
    with pytest.raises(AmbiguousPathError) as e:
        _find(db, "Work/Plan")
    assert str(e.value).splitlines()[1:] == [
        f"  id:plan1    My Drive/Work/Plan: Google Doc, changed {d1}, not synced",
        f"  id:plan2    My Drive/Work/Plan: Google Doc, changed {d2}, not synced",
    ]
    with pytest.raises(PathError, match="Reports"):
        _find(db, "Work/Reports")  # an AmbiguousPathError is a PathError


def test_an_ambiguous_middle_part_offers_each_item_the_full_path_means(db, tree) -> None:
    with pytest.raises(AmbiguousPathError) as e:
        _find(db, "Work/Reports/2024/")
    lines = str(e.value).splitlines()
    assert lines[0] == "Several items are named 'Reports' in My Drive/Work. Use one of these paths:"
    assert [ln.split("    ")[1].split(":")[0] for ln in lines[1:]] == ["My Drive/Work/Reports/2024"] * 2
    given = [ln.split()[0] for ln in lines[1:]]
    assert given == ["id:r1-2024", "id:r2-2024"]
    # Each line reads back to the 2024 below that candidate, not to Reports.
    assert [_find(db, g) for g in given] == [tree["R1/2024"], tree["R2/2024"]]
    assert "yagds" not in str(e.value)


def test_a_hint_through_a_duplicate_folder_below_the_candidate_still_names_the_item(db, tree) -> None:
    """Under the first Reports two folders are named Branch and only one
    holds Target: the line offered names Target itself, and pastes back to
    it (a path through Branch would be ambiguous again)."""
    b1 = _item(db, tree["R1"], "branch-1", "Branch")
    _item(db, tree["R1"], "branch-2", "Branch")
    target = _item(db, b1, "target", "Target")
    with pytest.raises(AmbiguousPathError) as e:
        _find(db, "Work/Reports/Branch/Target")
    assert _offered(str(e.value)) == ["id:target"]
    assert _each_names_one_item_of_the_full_path(db, str(e.value), "Work/Reports/Branch/Target") == [target]
    assert "My Drive/Work/Reports/Branch/Target: folder" in str(e.value)


def _offered(message: str) -> List[str]:
    """The paths printed under "Use one of these paths", unquoted."""
    lines = message.splitlines()
    if not lines[0].endswith("Use one of these paths:"):
        return []
    out = []
    for ln in lines[1:]:
        if not ln.startswith("  "):
            break
        out.append(shlex.split(ln.strip().split("    ")[0])[0])
    return out


def _each_names_one_item_of_the_full_path(db, message: str, full: str) -> List[int]:
    """Every offered path resolves to exactly one item, and that item is the
    one the full path names (its name is the last part; never an ancestor)."""
    last = parse_drive_path(full).names[-1]
    found = []
    for given in _offered(message):
        nid = _find(db, given)  # raises if it names none or several
        assert db.get_cl_item(nid).cl_name == last, (given, db.get_cl_item(nid).cl_name)
        found.append(nid)
    return found


def test_a_candidate_without_the_rest_of_the_path_is_listed_as_text_not_as_a_path(db, tree) -> None:
    """Two Reports folders, the rest of the path only under the first: only
    the first is offered as a path, resolved to the end; the second is listed
    after it as text, with no path that could act on the Reports folder."""
    q = _item(db, tree["R1/2024"], "r1-q", "q a/b")
    with pytest.raises(AmbiguousPathError) as e:
        _find(db, "Work/Reports/2024/q a\\/b")
    lines = str(e.value).splitlines()
    assert _offered(str(e.value)) == ["id:r1-q"]
    assert _each_names_one_item_of_the_full_path(db, str(e.value), "Work/Reports/2024/q a\\/b") == [q]
    assert lines[2] == "Also named 'Reports', with no item of your path inside:"
    assert lines[3].startswith("  Reports (id rep2): folder, 1 item, changed ")
    assert lines[3].endswith(", not synced; no '2024/q a\\/b' inside")
    assert "id:rep2" not in str(e.value)
    # Under none of them: no path is offered at all.
    with pytest.raises(PathError) as e:
        _find(db, "Work/Reports/nothing")
    assert not isinstance(e.value, AmbiguousPathError)
    lines = str(e.value).splitlines()
    assert lines[0] == ("No item 'My Drive/Work/Reports/nothing': several items are named 'Reports' in "
                        "My Drive/Work, and none of them holds the rest of the path:")
    assert [ln.split(":")[0] for ln in lines[1:]] == ["  Reports (id rep1)", "  Reports (id rep2)"]
    assert _offered(str(e.value)) == [] and "id:" not in str(e.value)


def test_a_rest_that_is_ambiguous_again_is_resolved_to_each_item(db, tree) -> None:
    """Under the first Reports, 2024 is itself two folders: each is offered
    by its own id, so no printed path can be ambiguous again."""
    y2 = _item(db, tree["R1"], "r1-2024-b", "2024")
    with pytest.raises(AmbiguousPathError) as e:
        _find(db, "Work/Reports/2024")
    offered = _offered(str(e.value))
    assert sorted(offered) == sorted(["id:r1-2024", "id:r1-2024-b", "id:r2-2024"])
    found = _each_names_one_item_of_the_full_path(db, str(e.value), "Work/Reports/2024")
    assert sorted(found) == sorted([tree["R1/2024"], y2, tree["R2/2024"]])


def test_an_id_with_shell_characters_is_quoted_and_the_path_beside_it_escaped(db, tree) -> None:
    for r in ("R1", "R2"):
        _item(db, tree[r], f"{r} it's", "it's a/b")
    with pytest.raises(AmbiguousPathError) as e:
        _find(db, "Work/Reports/it's a\\/b")
    rows = [ln.strip().split("    ", 1) for ln in str(e.value).splitlines()[1:]]
    assert [r[0] for r in rows] == ["'id:R1 it'\"'\"'s'", "'id:R2 it'\"'\"'s'"]
    assert all(r[1].startswith("My Drive/Work/Reports/it's a\\/b: ") for r in rows)
    assert [_find(db, shlex.split(r[0])[0]) for r in rows] == [
        db.get_node_by_cl_id("R1 it's").node_id, db.get_node_by_cl_id("R2 it's").node_id]


# -- cloud_path_of --------------------------------------------------------------------------------------


def test_cloud_path_of_escapes_names_so_the_path_reads_back_to_the_item(db, tree) -> None:
    slash = _item(db, tree["Work"], "slashed", "a/b")
    inner = _item(db, slash, "inner", "c.txt", kind="B")
    assert cloud_path_of(db, inner) == "My Drive/Work/a\\/b/c.txt"
    for key in ("Work", "Old", "todo", *ODD_NAMES):
        assert _find(db, cloud_path_of(db, tree[key])) == tree[key], key
    assert _find(db, cloud_path_of(db, inner)) == inner
    assert cloud_path_of(db, None) is None
