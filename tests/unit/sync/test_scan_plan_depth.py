"""Check ancestry work without a machine-dependent time limit."""

from yagds.sync import scan_plan
from yagds.sync.scan_plan import DIR, REG, Entry, Row


def test_recreated_chain_reuses_folder_paths(monkeypatch):
    depth = 256
    rows = []
    entries = []
    for i in range(1, depth + 1):
        path = "/".join(["d"] * i)
        rows.append(Row(i, i - 1, path, True, ino=f"old{i}"))
        entries.append(Entry(path, DIR, ino=f"new{i}"))
    for i in range(30000):
        path = f"{rows[depth - 1].path}/{i}"
        rows.append(Row(depth + i + 1, depth, path, False, ino=str(i)))
        entries.append(Entry(path, REG, ino=str(i)))

    folder_joins = 0
    join = scan_plan.join

    def count_join(parent, name):
        nonlocal folder_joins
        if name == "d":
            folder_joins += 1
        return join(parent, name)

    monkeypatch.setattr(scan_plan, "join", count_join)
    plan = scan_plan.decide("", 0, rows, entries)
    assert not plan.ops
    assert len(plan.fates) == len(rows)
    # Allow a traversal for inode matching and another for name matching.
    assert folder_joins <= 2 * depth


def test_recreated_child_follows_moved_parent():
    rows = [
        Row(1, 0, "a", True, ino="1"),
        Row(2, 1, "a/b", True, ino="2"),
        Row(3, 2, "a/b/x", False, ino="3"),
        Row(4, 2, "a/b/y", False, ino="4"),
    ]
    entries = [
        Entry("new", DIR, ino="1"),
        Entry("new/b", DIR, ino="5"),
        Entry("new/b/x", REG, ino="3"),
        Entry("new/b/y", REG, ino="6"),
    ]
    plan = scan_plan.decide("", 0, rows, entries)
    assert plan.fates == {1: "move", 2: "keep", 3: "keep", 4: "modify"}
    assert [(op.kind, op.path) for op in plan.ops] == [
        ("move", "new"), ("modify", "new/b/y"),
    ]
