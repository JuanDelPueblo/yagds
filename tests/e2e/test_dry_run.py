"""Compare the preview with the next daemon run against the same Drive."""
import json
import os
from pathlib import Path

import pytest

from tests.conftest import ALICE
from tests.e2e.daemon import add_account_headless, run_cli
from tests.e2e.helpers import (
    seed_remote, snapshot_local, snapshot_remote, wait_for_convergence, wait_until, write_config, write_tree,
)


def _add(env, fake):
    add_account_headless(env.env, fake, ALICE, None, cwd=env.home)


def _cli(env, *args):
    return run_cli(env.env, *args, cwd=env.home)


def _state(env, fake):
    # Include stale fragments, file identity, permissions and SQLite side files.
    files = {}
    for root in (env.sync_root, env.yagds_config_dir, env.data_home / "Trash"):
        for p in [root, *root.rglob("*")]:
            if not p.exists():
                continue
            s = p.lstat()
            files[str(p)] = (s.st_ino, s.st_mtime_ns, s.st_mode, p.read_bytes() if p.is_file() else None)
    return files, snapshot_remote(fake, ALICE, include_trashed=True)


def _preview(env, fake, *args):
    before = _state(env, fake)
    fake.clear_log()
    res = _cli(env, "--json", "dry-run", *args)
    assert res.returncode == 0, (res.stderr, res.stdout)
    assert _state(env, fake) == before
    assert not [r for r in fake.requests() if r.path.startswith(("/drive/", "/upload/"))
                and (r.method != "GET" or r.param("alt") == "media")]
    return json.loads(res.stdout)


def _actions(report):
    return sorted((a["action"], a["side"], a["path"], a["destination"])
                  for f in report["folders"] for a in f["items"])


def _downloads(fake):
    return sorted(r.path.split("/")[-1] for r in fake.requests("GET") if r.param("alt") == "media")


def _trees(report, fake, roots):
    def contents(snapshot):
        return {path: info.get("md5", info["type"]) for path, info in snapshot.items()}

    return {f["remote"]: {"local": contents(snapshot_local(Path(f["local"]))),
                          "drive": contents(snapshot_remote(fake, ALICE, top=roots[f["remote"]]))}
            for f in report["folders"]}


def _predicted(report, fake, roots):
    """Apply only the reported operations to the pre-sync snapshots."""
    trees = _trees(report, fake, roots)
    for folder in report["folders"]:
        tree = trees[folder["remote"]]
        for item in folder["items"]:
            path = item["path"]
            action = item["action"]
            if action == "upload":
                tree["drive"][path] = tree["local"][path]
            elif action == "download":
                tree["local"][path] = tree["drive"][path]
            elif action == "trash":
                del tree[item["side"]][path]
            elif action == "move":
                side = tree[item["side"]]
                side[item["destination"]] = side.pop(path)
            else:
                assert action in ("conflict", "equal")
    return trees


def test_first_sync(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"A/": None, "A/equal": b"same", "A/down": b"remote",
                                    "B/": None, "B/conflict": b"THEM"})
    root = env.sync_root
    write_config(env.yagds_config_dir, {"A": root / "A", "B": root / "B"})
    _add(env, fake)
    write_tree(root, {"A/": None, "A/equal": b"same", "A/up": b"local", "B/": None, "B/conflict": b"MINE"})
    os.utime(root / "A/equal", (100, 100))
    fragment = root / "A/.~abc-123abc.yagdsdl"
    fragment.write_bytes(b"partial")
    original = (root / "A/equal").stat()
    report = _preview(env, fake)
    assert report == _preview(env, fake, "-a", ALICE)
    assert _actions(report) == [
        ("conflict", None, "conflict", None), ("download", "local", "down", None),
        ("equal", None, "equal", None), ("upload", "drive", "up", None)]
    assert report["totals"]["upload_bytes"] == 5
    assert report["totals"]["download_bytes"] == 6
    assert _actions(_preview(env, fake, "A")) == _actions(report)[1:]
    text = _cli(env, "dry-run").stdout
    assert "EQUAL" not in text and "down" in text and "conflict" in text
    assert "EQUAL" in _cli(env, "dry-run", "--show-equal").stdout
    predicted = _predicted(report, fake, ids)
    fake.clear_log()
    daemon.start()
    wait_until(lambda: (root / "A/down").exists() and "A/up" in snapshot_remote(fake, ALICE))
    daemon.wait_idle(ALICE, cycles=3)
    assert _trees(report, fake, ids) == predicted
    assert _downloads(fake) == [ids["A/down"]]
    assert len([r for r in fake.requests("POST") if r.path.startswith("/upload/")]) == 1
    assert (root / "A/equal").stat().st_ino == original.st_ino
    assert (root / "A/equal").stat().st_mtime_ns == original.st_mtime_ns
    assert (root / "B/conflict").read_bytes() == b"MINE"
    assert [c["path"] for c in daemon.ipc("get_conflicts", account_id=ALICE)] == [str(root / "B/conflict")]


def test_next_sync(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    names = ["local-move", "cloud-move", "local-delete", "cloud-delete", "local-edit", "cloud-edit", "same"]
    top = fake.actor(ALICE).mkdirs("Files")
    ids = seed_remote(fake, ALICE, {k: b"first" for k in names}, top=top)
    write_config(env.yagds_config_dir, {"Files": env.sync_root})
    root = env.sync_root
    _add(env, fake)
    daemon.start()
    wait_for_convergence(root, fake, ALICE, top=top)
    daemon.wait_idle(ALICE)
    daemon.stop()
    actor = fake.actor(ALICE)
    (root / "local-move").rename(root / "moved")
    (root / "local-delete").unlink()
    (root / "local-edit").write_bytes(b"local change")
    actor.rename(ids["cloud-move"], "renamed")
    actor.trash(ids["cloud-delete"])
    actor.modify(ids["cloud-edit"], b"cloud change")
    report = _preview(env, fake)
    assert _actions(report) == [
        ("download", "local", "cloud-edit", None), ("equal", None, "same", None),
        ("move", "drive", "local-move", "moved"), ("move", "local", "cloud-move", "renamed"),
        ("trash", "drive", "local-delete", None), ("trash", "local", "cloud-delete", None),
        ("upload", "drive", "local-edit", None)]
    predicted = _predicted(report, fake, {"Files": top})
    before = (root / "cloud-move").stat()
    fake.clear_log()
    daemon.start()
    wait_for_convergence(root, fake, ALICE, top=top)
    daemon.wait_idle(ALICE, cycles=3)
    assert _trees(report, fake, {"Files": top}) == predicted
    assert (root / "renamed").stat().st_ino == before.st_ino
    assert (root / "cloud-edit").read_bytes() == b"cloud change"
    assert (env.data_home / "Trash/files/cloud-delete").read_bytes() == b"first"
    assert _downloads(fake) == [ids["cloud-edit"]]
    assert fake.store.files[ids["local-move"]].name == "moved"
    assert fake.store.files[ids["local-delete"]].explicitly_trashed
    assert len([r for r in fake.requests("PATCH") if r.path.startswith("/upload/")]) == 1
    assert not [r for r in fake.requests("POST") if r.path.startswith("/upload/")]


def test_proposed_mapping_and_equal_tree(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    root = env.sync_root
    ids = seed_remote(fake, ALICE, {"Docs/": None, "Docs/sub/a": b"same", "Docs/empty": b""})
    write_tree(root, {"sub/a": b"same", "empty": b""})
    _add(env, fake)
    fake.oauth.expire_all()
    report = _preview(env, fake, "Docs", "--to", str(root))
    assert any(r.method == "POST" and r.path.endswith("/token") for r in fake.requests())
    assert _actions(report) == [("equal", None, "empty", None), ("equal", None, "sub/a", None)]
    assert not list(env.yagds_config_dir.glob("data-*.db"))
    assert not (env.yagds_config_dir / "config.yaml").exists()
    assert not (env.data_home / "Trash").exists()
    write_config(env.yagds_config_dir, {"Docs": root})
    assert report == _preview(env, fake)
    before = _state(env, fake)[0]
    fake.clear_log()
    daemon.start()
    wait_for_convergence(root, fake, ALICE, top=ids["Docs"])
    daemon.wait_idle(ALICE, cycles=3)
    assert not _downloads(fake)
    assert not [r for r in fake.requests() if r.path.startswith(("/drive/", "/upload/")) and r.method != "GET"]
    after = _state(env, fake)[0]
    assert all(after[p] == row for p, row in before.items() if p.startswith(str(root)))
    result = _cli(env, "--json", "dry-run")
    assert result.returncode == 1 and "Stop" in json.loads(result.stdout)["error"]


def test_modes_and_ignore_rules(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    root = env.sync_root
    write_tree(root, {"Backup/up": b"mine", "Mirror/private": b"mine", "Backup/sub/ignore.skip": b"mine"})
    ids = seed_remote(fake, ALICE, {"Mirror/down": b"remote", "Backup/remote": b"remote",
                                    "Backup/sub/": None, "Mirror/exclude.skip": b"ignore"})
    write_config(env.yagds_config_dir, {
        "Backup": {"local": root / "Backup", "mode": "upload-only"},
        "Mirror": {"local": root / "Mirror", "mode": "download-only"},
    }, ignore=["*.skip"])
    _add(env, fake)
    report = _preview(env, fake)
    assert _actions(report) == [("blocked", "drive", "private", None), ("blocked", "local", "remote", None),
                                ("download", "local", "down", None), ("upload", "drive", "up", None)]
    assert [(f["totals"]["upload"], f["totals"]["download"]) for f in report["folders"]] == [(1, 0), (0, 1)]
    fake.clear_log()
    daemon.start()
    wait_until(lambda: "Backup/up" in snapshot_remote(fake, ALICE) and (root / "Mirror/down").exists())
    daemon.wait_idle(ALICE, cycles=3)
    assert _downloads(fake) == [ids["Mirror/down"]]
    assert (root / "Mirror/down").read_bytes() == b"remote"
    assert not (root / "Backup/remote").exists()
    remote = snapshot_remote(fake, ALICE)
    assert "Mirror/private" not in remote and "Backup/sub/ignore.skip" not in remote
    daemon.stop()
    (root / "Mirror/down").write_bytes(b"edited locally")
    up = next(f.id for f in fake.store.files.values() if f.name == "up")
    fake.actor(ALICE).modify(up, b"edited remotely")
    report = _preview(env, fake)
    assert report["totals"]["conflict"] == 1
    assert report["totals"]["upload"] == report["totals"]["download"] == 0
    daemon.start()
    wait_until(lambda: len(daemon.ipc("get_conflicts")) == 1)
    daemon.wait_idle(ALICE, cycles=3)
    assert daemon.ipc("get_conflicts")[0]["path"] == str(root / "Backup/up")
    assert fake.store.files[ids["Mirror/down"]].content == b"remote"
    assert (root / "Backup/up").read_bytes() == b"mine"


def test_guarded_and_missing_folders(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    root = env.sync_root
    ids = seed_remote(fake, ALICE, {"Docs/file": b"abc", "Safe/file": b"abc"})
    write_config(env.yagds_config_dir, {"Docs": root / "Docs", "Safe": root / "Safe"})
    _add(env, fake)
    report = _preview(env, fake)
    assert report["totals"]["create"] == report["totals"]["download"] == 2
    daemon.start()
    wait_for_convergence(root, fake, ALICE)
    daemon.wait_idle(ALICE)
    daemon.stop()
    (root / "Docs/file").unlink()
    fake.actor(ALICE).modify(ids["Safe/file"], b"new")
    report = _preview(env, fake)
    assert _actions(report) == [("blocked", None, ".", None), ("download", "local", "file", None)]
    (root / "Docs").rmdir()
    assert report == _preview(env, fake)
    daemon.start()
    wait_until(lambda: (root / "Safe/file").read_bytes() == b"new")
    daemon.wait_idle(ALICE, cycles=3)
    assert not fake.store.files[ids["Docs/file"]].explicitly_trashed
    assert not (root / "Docs").exists()


def test_ambiguous_path_and_unavailable_trash(isolated_env, fake_drive_e2e):
    env, fake = isolated_env, fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"Docs/": None, "Docs/one": b"first"})
    remote = "id:" + ids["Docs"]
    write_config(env.yagds_config_dir, {"Docs": env.sync_root / "old", remote: env.sync_root / "new"})
    _add(env, fake)
    report = _preview(env, fake)
    assert report["folders"][0]["totals"]["blocked"] == 1
    assert report["totals"]["download"] == 1
    fake.actor(ALICE).create_folder("Docs")
    dest = str(env.sync_root)
    assert _preview(env, fake, "Docs", "--to", dest)["totals"]["blocked"] == 1
    assert _preview(env, fake, remote, "--to", dest)["totals"]["download"] == 1
    trash = env.data_home / "Trash"
    trash.mkdir(parents=True, exist_ok=True)
    trash.chmod(0o777)
    assert _actions(_preview(env, fake, remote, "--to", dest)) == [("blocked", None, ".", None)]


def test_failed_listing_and_invalid_input(isolated_env, fake_drive_e2e):
    env, fake = isolated_env, fake_drive_e2e
    unused = env.home / "unused"
    result = _cli(env, "--config-dir", str(unused), "--json", "dry-run")
    assert result.returncode == 1 and "error" in json.loads(result.stdout)
    assert not unused.exists()
    _add(env, fake)
    write_config(env.yagds_config_dir, {"Docs": env.sync_root})
    fake.add_fault(action="error", status=400, method="GET", path="^/drive/v3/files$", times=None)
    before = _state(env, fake)
    for args in [("typo",), ("--to", str(env.sync_root)), ()]:
        result = _cli(env, "--json", "dry-run", *args)
        assert result.returncode == 1 and set(json.loads(result.stdout)) == {"error"}
        assert _state(env, fake) == before
    assert any(r.status == 400 for r in fake.requests())


def test_protected_deletes_and_nested_moves(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    root, actor = env.sync_root, fake.actor(ALICE)
    top = actor.mkdirs("Sync")
    ids = seed_remote(fake, ALICE, {"sub/edit": b"old", "sub/other": b"other", "hide": b"private",
                                    "both": b"old", "keep": b"old", "move": b"local"}, top=top)
    write_config(env.yagds_config_dir, {"Sync": root}, ignore=["scratch/"])
    _add(env, fake)
    daemon.start()
    wait_for_convergence(root, fake, ALICE, top=top)
    daemon.wait_idle(ALICE)
    daemon.stop()
    (root / "scratch").mkdir()
    (root / "hide").rename(root / "scratch/hide")
    (root / "new").mkdir()
    (root / "move").rename(root / "new/name")
    (root / "sub/edit").unlink()
    (root / "sub/other").unlink()
    (root / "sub").rmdir()
    actor.modify(ids["sub/edit"], b"changed in Drive")
    actor.create_file("draft.tmp", b"ignore", parent=actor.mkdirs("sub", top))
    for name in ("both", "keep"):
        (root / name).write_bytes(b"local change")
    actor.modify(ids["both"], b"remote change")
    actor.trash(ids["keep"])
    report = _preview(env, fake)
    assert _actions(report) == [
        ("conflict", None, "both", None), ("conflict", None, "keep", None),
        ("create", "drive", "new", None), ("create", "local", "sub", None),
        ("download", "local", "sub/edit", None), ("move", "drive", "move", "new/name"),
        ("trash", "drive", "sub/other", None)]
    fake.clear_log()
    daemon.start()
    wait_until(lambda: (root / "sub/edit").exists() and fake.store.files[ids["move"]].name == "name"
               and len(daemon.ipc("get_conflicts")) == 2, timeout=25)
    daemon.wait_idle(ALICE, cycles=3)
    assert _downloads(fake) == [ids["sub/edit"]]
    assert (root / "sub/edit").read_bytes() == b"changed in Drive"
    assert not (root / "sub/draft.tmp").exists()
    assert fake.store.files[ids["sub/other"]].explicitly_trashed
    assert not fake.store.files[ids["hide"]].explicitly_trashed
    assert {c["path"] for c in daemon.ipc("get_conflicts")} == {str(root / n) for n in ("both", "keep")}
    assert not [r for r in fake.requests() if r.path.startswith("/upload/")]


def test_google_links_and_duplicate_names(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    actor = fake.actor(ALICE)
    top = actor.mkdirs("Sync")
    doc = actor.create_google_doc("Report", parent=top)
    first = actor.create_file("same.txt", b"download", parent=top)
    actor.create_file("same.txt", b"local", parent=top)
    root = env.sync_root
    write_tree(root, {"other.gdoc": json.dumps({"resource_id": "document:" + doc, "doc_id": doc}).encode(),
                      "same.txt": b"local"})
    write_config(env.yagds_config_dir, {"Sync": root})
    _add(env, fake)
    report = _preview(env, fake)
    assert _actions(report) == [
        ("download", "local", "same (2).txt", None), ("equal", None, "same.txt", None),
        ("move", "local", "other.gdoc", "Report.gddoc")]
    fake.clear_log()
    daemon.start()
    wait_until(lambda: (root / "same (2).txt").exists() and (root / "Report.gddoc").exists())
    daemon.wait_idle(ALICE, cycles=3)
    assert _downloads(fake) == [first]
    assert (root / "same.txt").read_bytes() == b"local"
    assert not (root / "other.gdoc").exists()


def test_drive_move_between_mappings(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    root = env.sync_root
    ids = seed_remote(fake, ALICE, {"From/note": b"move", "To/": None})
    write_config(env.yagds_config_dir, {"From": root / "From", "To": root / "To"})
    _add(env, fake)
    daemon.start()
    wait_for_convergence(root, fake, ALICE)
    daemon.wait_idle(ALICE)
    daemon.stop()
    old = root / "From/note"
    new = root / "To/note"
    inode = old.stat().st_ino
    fake.actor(ALICE).move(ids["From/note"], ids["To"])
    report = _preview(env, fake)
    for remote in ("From", "To"):
        filtered = _preview(env, fake, remote)
        assert _actions(filtered) == _actions(report)
        item, = filtered["folders"][0]["items"]
        assert (item["source_remote"], item["destination_remote"]) == ("From", "To")
    fake.clear_log()
    daemon.start()
    wait_for_convergence(root, fake, ALICE)
    daemon.wait_idle(ALICE, cycles=3)
    assert new.stat().st_ino == inode and not _downloads(fake)
    assert _actions(report) == [("move", "local", "note", "note")]


def test_upload_only_remote_move_and_delete(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    root = env.sync_root
    files = {"renamed": b"first", "removed": b"second"}
    write_tree(root, files)
    top = fake.actor(ALICE).mkdirs("Backup")
    ids = seed_remote(fake, ALICE, files, top=top)
    write_config(env.yagds_config_dir, {"Backup": {"local": root, "mode": "upload-only"}})
    _add(env, fake)
    daemon.start()
    daemon.wait_idle(ALICE, cycles=3)
    daemon.stop()
    fake.actor(ALICE).rename(ids["renamed"], "away")
    fake.actor(ALICE).trash(ids["removed"])
    report = _preview(env, fake)
    assert _actions(report) == [("upload", "drive", "removed", None), ("upload", "drive", "renamed", None)]
    after = _predicted(report, fake, {"Backup": top})
    fake.clear_log()
    daemon.start()
    wait_until(lambda: set(fake.tree(ALICE, top)) == {"away", "renamed", "removed"}, timeout=20)
    daemon.wait_idle(ALICE, cycles=3)
    assert _trees(report, fake, {"Backup": top}) == after
    assert not _downloads(fake)
    assert fake.tree(ALICE, top)["away"]["id"] == ids["renamed"]


def test_offline_rename_and_drive_delete(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    root, actor = env.sync_root, fake.actor(ALICE)
    top = actor.mkdirs("Sync")
    ids = seed_remote(fake, ALICE, {"before": b"file", "old/": None, "old/child": b"nested",
                                    "anchor": b"unchanged"}, top=top)
    write_config(env.yagds_config_dir, {"Sync": root})
    _add(env, fake)
    daemon.start()
    wait_for_convergence(root, fake, ALICE, top=top)
    daemon.wait_idle(ALICE)
    daemon.stop()
    for old, new in [("before", "after"), ("old", "renamed")]:
        (root / old).rename(root / new)
        actor.trash(ids[old])
    report = _preview(env, fake)
    daemon.start()
    trash = env.data_home / "Trash/files"
    wait_until(lambda: (trash / "after").exists() and (trash / "renamed/child").exists())
    daemon.wait_idle(ALICE, cycles=3)
    assert (trash / "after").read_bytes() == b"file"
    assert (trash / "renamed/child").read_bytes() == b"nested"
    assert set(snapshot_local(root)) == {"anchor"}
    assert _actions(report) == [
        ("equal", None, "anchor", None),
        ("trash", "local", "after", None), ("trash", "local", "renamed", None)]
    assert report["totals"]["trash"] == 2


def test_drive_builtin_exclusions(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    root = env.sync_root
    ids = seed_remote(fake, ALICE, {"Sync/": None, "Sync/desktop.ini": b"remote",
                                    "Sync/cache.tmp": b"temp", "Sync/old~/child": b"backup",
                                    "Sync/regular": b"download"})
    write_tree(root, {"desktop.ini": b"local"})
    write_config(env.yagds_config_dir, {"Sync": root})
    _add(env, fake)
    report = _preview(env, fake)
    assert _actions(report) == [("download", "local", "regular", None)]
    fake.clear_log()
    daemon.start()
    wait_until(lambda: (root / "regular").exists())
    daemon.wait_idle(ALICE, cycles=3)
    assert set(snapshot_local(root)) == {"desktop.ini", "regular"}
    assert (root / "desktop.ini").read_bytes() == b"local"
    assert _downloads(fake) == [ids["Sync/regular"]]
    assert not daemon.ipc("get_conflicts")
    actor = fake.actor(ALICE)
    actor.create_file("later~", b"ignore", parent=ids["Sync"])
    actor.create_file("later", b"normal", parent=ids["Sync"])
    wait_until(lambda: (root / "later").exists())
    daemon.wait_idle(ALICE, cycles=3)
    assert not (root / "later~").exists()


@pytest.mark.parametrize("mode", ["two-way", "download-only", "upload-only"])
def test_numbered_copies_match_existing_duplicates(isolated_env, fake_drive_e2e, daemon, mode):
    env, fake = isolated_env, fake_drive_e2e
    root, actor = env.sync_root, fake.actor(ALICE)
    top = actor.mkdirs("Sync")
    second = actor.create_file("x.txt", b"second", parent=top)
    first = actor.create_file("x.txt", b"first", parent=top)
    write_tree(root, {"x.txt": b"first", "x (2).txt": b"unrelated"})
    write_config(env.yagds_config_dir, {"Sync": {"local": root, "mode": mode}})
    _add(env, fake)
    if mode == "two-way":
        # A suffix alone is insufficient evidence that the local file is a copy.
        assert _actions(_preview(env, fake)) == [
            ("download", "local", "x (3).txt", None), ("equal", None, "x.txt", None),
            ("upload", "drive", "x (2).txt", None)]
    (root / "x (2).txt").write_bytes(b"second")
    report = _preview(env, fake)
    before = snapshot_local(root), fake.tree(ALICE, top)
    fake.clear_log()
    daemon.start()
    daemon.wait_idle(ALICE, cycles=3)
    assert (snapshot_local(root), fake.tree(ALICE, top)) == before
    assert not _downloads(fake)
    assert not [r for r in fake.requests() if r.path.startswith("/upload/")]
    assert _actions(report) == [("equal", None, "x (2).txt", None), ("equal", None, "x.txt", None)]
    assert {i["path"]: i["drive_id"] for i in report["folders"][0]["items"]} == {
        "x.txt": first, "x (2).txt": second}


def test_offline_rename_with_edited_child(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    root, actor = env.sync_root, fake.actor(ALICE)
    top = actor.mkdirs("Sync")
    ids = seed_remote(fake, ALICE, {"old/": None, "old/edit": b"original", "old/clean": b"clean"}, top=top)
    write_config(env.yagds_config_dir, {"Sync": root})
    _add(env, fake)
    daemon.start()
    wait_for_convergence(root, fake, ALICE, top=top)
    daemon.wait_idle(ALICE)
    daemon.stop()
    (root / "old").rename(root / "new")
    (root / "new/edit").write_bytes(b"local edits")
    actor.trash(ids["old"])
    report = _preview(env, fake)
    assert _actions(report) == [
        ("conflict", None, "new/edit", None), ("trash", "local", "new/clean", None)]
    daemon.start()
    daemon.wait_idle(ALICE, cycles=3)
    assert (root / "new/edit").read_bytes() == b"local edits"
    assert (env.data_home / "Trash/files/clean").read_bytes() == b"clean"
    assert [c["path"] for c in daemon.ipc("get_conflicts")] == [str(root / "new/edit")]


def _synced_tree(env, fake, daemon, files):
    top = fake.actor(ALICE).mkdirs("Sync")
    ids = seed_remote(fake, ALICE, files, top=top)
    write_config(env.yagds_config_dir, {"Sync": env.sync_root})
    _add(env, fake)
    daemon.start()
    wait_for_convergence(env.sync_root, fake, ALICE, top=top)
    daemon.wait_idle(ALICE)
    daemon.stop()
    return ids


@pytest.mark.parametrize("folder", [False, True])
def test_move_into_descendant_of_trashed_folder(isolated_env, fake_drive_e2e, daemon, folder):
    env, fake = isolated_env, fake_drive_e2e
    root = env.sync_root
    files = {"old/": None, "old/sub/clean": b"clean", "note": b"keep"}
    if folder:
        files.update({"box/": None, "box/note": files.pop("note")})
    ids = _synced_tree(env, fake, daemon, files)
    source = "box" if folder else "note"
    (root / source).rename(root / "old/sub/moved")
    fake.actor(ALICE).trash(ids["old"])
    report = _preview(env, fake)
    assert _actions(report) == [
        ("blocked", None, "old/sub/moved", None), ("trash", "local", "old/sub/clean", None)]
    daemon.start()
    daemon.wait_idle(ALICE, cycles=6)
    assert (root / ("old/sub/moved/note" if folder else "old/sub/moved")).read_bytes() == b"keep"
    assert (env.data_home / "Trash/files/clean").read_bytes() == b"clean"
    assert not fake.store.is_trashed(fake.store.files[ids[source]])


def test_move_out_of_trashed_parent_restores_only_live_children(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    root, actor = env.sync_root, fake.actor(ALICE)
    ids = _synced_tree(env, fake, daemon, {
        "old/": None, "old/sub/": None, "old/sub/edit": b"before", "old/sub/gone": b"gone"})
    (root / "old/sub").rename(root / "saved")
    actor.trash(ids["old"])
    actor.trash(ids["old/sub/gone"])
    actor.modify(ids["old/sub/edit"], b"after")
    report = _preview(env, fake)
    assert _actions(report) == [
        ("download", "local", "saved/edit", None), ("move", "drive", "old/sub", "saved"),
        ("trash", "local", "old", None), ("trash", "local", "saved/gone", None)]
    fake.clear_log()
    daemon.start()
    daemon.wait_idle(ALICE, cycles=6)
    assert (root / "saved/edit").read_bytes() == b"after"
    assert _downloads(fake) == [ids["old/sub/edit"]]
    assert {p.name for p in (env.data_home / "Trash/files").iterdir()} == {"old", "gone"}
    assert not fake.store.is_trashed(fake.store.files[ids["old/sub"]])


def test_rename_within_deleted_subfolder_counts_one_trash(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    root = env.sync_root
    ids = _synced_tree(env, fake, daemon, {"old/": None, "old/sub/note": b"same", "old/edit": b"before"})
    (root / "old/sub/note").rename(root / "old/sub/renamed")
    (root / "old/edit").write_bytes(b"after")
    fake.actor(ALICE).trash(ids["old"])
    report = _preview(env, fake)
    assert _actions(report) == [("conflict", None, "old/edit", None), ("trash", "local", "old/sub", None)]
    daemon.start()
    daemon.wait_idle(ALICE, cycles=5)
    assert (env.data_home / "Trash/files/sub/renamed").read_bytes() == b"same"
    assert (root / "old/edit").read_bytes() == b"after"


@pytest.mark.parametrize("dest", ["old", "old/other"])
def test_move_within_deleted_tree_counts_one_trash(isolated_env, fake_drive_e2e, daemon, dest):
    env, fake = isolated_env, fake_drive_e2e
    root = env.sync_root
    ids = _synced_tree(env, fake, daemon, {"old/": None, "old/sub/note": b"same", "old/other/": None})
    (root / "old/sub/note").rename(root / dest / "moved")
    fake.actor(ALICE).trash(ids["old"])
    assert _actions(_preview(env, fake)) == [("trash", "local", "old", None)]
    daemon.start()
    daemon.wait_idle(ALICE, cycles=5)
    trash = env.data_home / "Trash/files"
    assert list(trash.iterdir()) == [trash / "old"]
    assert (trash / dest / "moved").read_bytes() == b"same"


@pytest.mark.parametrize("edited", [False, True])
def test_later_preview_of_kept_files(isolated_env, fake_drive_e2e, daemon, edited):
    env, fake = isolated_env, fake_drive_e2e
    root = env.sync_root
    ids = _synced_tree(env, fake, daemon, {"old/": None, "source/note": b"same", "source/stay": b"same"})
    (root / "source/note").rename(root / "old/moved")
    (root / "old/extra").write_bytes(b"extra")
    actor = fake.actor(ALICE)
    actor.trash(ids["old"])
    if edited:
        actor.modify(ids["source/note"], b"after")
    report = _preview(env, fake)
    assert report["totals"]["conflict" if edited else "blocked"] == 1
    fake.clear_log()
    daemon.start()
    daemon.wait_idle(ALICE, cycles=6)
    assert not _downloads(fake)
    assert (root / "old/moved").read_bytes() == b"same"
    conflicts = daemon.ipc("get_conflicts")
    assert [c["cl_id"] for c in conflicts] == ([ids["source/note"]] if edited else [])
    daemon.stop()
    later = _preview(env, fake)
    assert later["totals"]["move"] == later["totals"]["upload"] == 0
    blocked = {i["path"] for i in later["folders"][0]["items"] if i["action"] == "blocked"}
    assert blocked == ({"old/extra"} if edited else {"old/moved", "old/extra"})
    assert later["totals"]["conflict"] == int(edited)
