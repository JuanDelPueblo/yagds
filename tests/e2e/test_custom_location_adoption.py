"""End-to-end: mapped folders in config.yaml pointing at already-populated local
directories are adopted (yagds/sync/ext_adopt.py) with no data loss or
unnecessary transfers.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Dict, List

import pytest

from tests.conftest import ALICE
from tests.e2e.daemon import add_account_headless
from tests.e2e.helpers import seed_remote, wait_for_convergence, wait_until, write_config, write_tree

DOCS = {
    "Documents/": None,
    "Documents/a.txt": b"alpha",
    "Documents/sub/": None,
    "Documents/sub/b.bin": bytes(range(256)) * 40,
    "Documents/sub/deep/": None,
    "Documents/sub/deep/c.txt": b"charlie",
    "Documents/empty/": None,
}
OTHER = {"Other/": None, "Other/o.txt": b"other, never synced", "root.txt": b"top-level, never synced"}


def _writes(fake) -> List[str]:
    return [f"{e.method} {e.path}" for e in fake.requests() if e.method in ("POST", "PATCH", "PUT", "DELETE")
            and e.path.startswith(("/drive/", "/upload/"))]


def _downloads(fake) -> List[str]:
    return [e.path for e in fake.requests("GET") if e.param("alt") == "media"]


def _files(root: Path) -> Dict[str, tuple]:
    out: Dict[str, tuple] = {}
    for p in sorted(root.rglob("*")):
        if p.is_file():
            st = os.stat(p)
            out[p.relative_to(root).as_posix()] = (st.st_ino, st.st_mtime_ns, p.read_bytes())
    return out


def test_identical_files_are_linked_with_no_transfer(isolated_env, fake_drive_e2e, daemon):
    fake, home = fake_drive_e2e, isolated_env.home
    ids = seed_remote(fake, ALICE, {**DOCS, **OTHER})
    write_tree(home, DOCS)
    before = _files(home / "Documents")
    write_config(isolated_env.yagds_config_dir, folders={"Documents": home / "Documents"})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=home)

    daemon.start()
    wait_for_convergence(home / "Documents", fake, ALICE, top=ids["Documents"], ignore=("Plan.gddoc",), timeout=30)
    daemon.wait_idle(ALICE, cycles=3)

    assert _writes(fake) == []
    assert _downloads(fake) == []
    assert _files(home / "Documents") == before


def test_different_files_become_conflicts_and_neither_side_changes(isolated_env, fake_drive_e2e, daemon):
    fake, home = fake_drive_e2e, isolated_env.home
    ids = seed_remote(fake, ALICE, DOCS)
    write_tree(home, {
        **DOCS,
        "Documents/a.txt": b"local alpha",
        "Documents/sub/deep/c.txt": b"local charlie",
    })
    write_config(isolated_env.yagds_config_dir, folders={"Documents": home / "Documents"})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=home)

    daemon.start()
    wait_until(lambda: len(daemon.ipc("get_conflicts")) == 2, timeout=30)
    daemon.wait_idle(ALICE, cycles=3)

    assert _writes(fake) == []
    assert (home / "Documents" / "a.txt").read_bytes() == b"local alpha"
    assert fake.store.files[ids["Documents/a.txt"]].content == b"alpha"
    assert (home / "Documents" / "sub" / "deep" / "c.txt").read_bytes() == b"local charlie"
    assert fake.store.files[ids["Documents/sub/deep/c.txt"]].content == b"charlie"


def test_items_on_one_side_only_are_uploaded_or_downloaded_never_deleted(isolated_env, fake_drive_e2e, daemon):
    fake, home = fake_drive_e2e, isolated_env.home
    ids = seed_remote(fake, ALICE, {**DOCS, "Documents/cloud only.txt": b"from cloud"})
    write_tree(home, {**DOCS, "Documents/local only.txt": b"from local"})
    write_config(isolated_env.yagds_config_dir, folders={"Documents": home / "Documents"})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=home)

    daemon.start()
    wait_for_convergence(home / "Documents", fake, ALICE, top=ids["Documents"], ignore=("Plan.gddoc",), timeout=30)
    daemon.wait_idle(ALICE, cycles=3)

    assert (home / "Documents" / "cloud only.txt").read_bytes() == b"from cloud"
    assert fake.store.files[fake.tree(ALICE, top=ids["Documents"])["local only.txt"]["id"]].content == b"from local"
    assert (home / "Documents" / "a.txt").read_bytes() == b"alpha"
    assert fake.store.files[ids["Documents/a.txt"]].content == b"alpha"


def test_link_files_are_matched_by_the_id_inside_them(isolated_env, fake_drive_e2e, daemon):
    fake, home = fake_drive_e2e, isolated_env.home
    ids = seed_remote(fake, ALICE, DOCS)
    gid = fake.actor(ALICE).create_google_doc("Plan", "hello", parent=ids["Documents"])
    write_tree(home, DOCS)
    link_path = home / "Documents" / "Plan.gddoc"
    link_path.write_text(json.dumps({"url": f"https://docs.google.com/document/d/{gid}",
                                     "file_id": gid, "account_email": ALICE}), encoding="utf-8")
    before = _files(home / "Documents")
    write_config(isolated_env.yagds_config_dir, folders={"Documents": home / "Documents"})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=home)

    daemon.start()
    wait_for_convergence(home / "Documents", fake, ALICE, top=ids["Documents"], ignore=("Plan.gddoc",), timeout=30)
    daemon.wait_idle(ALICE, cycles=3)

    assert _writes(fake) == []
    assert _downloads(fake) == []
    assert _files(home / "Documents") == before


def _setup_adoption_conflict(isolated_env, fake, daemon):
    home = isolated_env.home
    ids = seed_remote(fake, ALICE, {"Documents/": None, "Documents/a.txt": b"cloud alpha"})
    write_tree(home, {"Documents/": None, "Documents/a.txt": b"local alpha"})
    # Match Drive's timestamp exactly so only the contents distinguish the files.
    stamp = 1700000000
    fake.actor(ALICE).modify(ids["Documents/a.txt"], b"cloud alpha", modified_time=stamp)
    os.utime(home / "Documents/a.txt", (stamp, stamp))
    write_config(isolated_env.yagds_config_dir, folders={"Documents": home / "Documents"})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=home)
    daemon.start()
    wait_until(lambda: len(daemon.ipc("get_conflicts")) == 1, timeout=30)
    daemon.wait_idle(ALICE)
    conflict = daemon.ipc("get_conflicts")[0]
    assert conflict["case"] == "LOCAL_EDIT_CLOUD_EDIT"
    fake.clear_log()
    return home / "Documents", ids, conflict


def test_adoption_conflict_keep_local_updates_existing_cloud_file(isolated_env, fake_drive_e2e, daemon):
    fake = fake_drive_e2e
    docs, ids, conflict = _setup_adoption_conflict(isolated_env, fake, daemon)

    daemon.ipc("resolve_conflict", node_id=conflict["node_id"], resolution="KEEP_LOCAL")
    wait_until(lambda: fake.store.files[ids["Documents/a.txt"]].content == b"local alpha", timeout=20)
    daemon.wait_idle(ALICE)

    # Trigger another sync cycle to confirm the conflict does not come back.
    daemon.ipc("sync_now")
    daemon.wait_idle(ALICE, cycles=3)

    assert daemon.ipc("get_conflicts") == []
    tree = fake.tree(ALICE, top=ids["Documents"])
    assert list(tree.keys()) == ["a.txt"]
    assert tree["a.txt"]["id"] == ids["Documents/a.txt"]
    assert fake.store.files[ids["Documents/a.txt"]].content == b"local alpha"
    assert (docs / "a.txt").read_bytes() == b"local alpha"


def test_adoption_conflict_keep_cloud_replaces_local_and_keeps_copy(isolated_env, fake_drive_e2e, daemon):
    fake = fake_drive_e2e
    docs, ids, conflict = _setup_adoption_conflict(isolated_env, fake, daemon)

    daemon.ipc("resolve_conflict", node_id=conflict["node_id"], resolution="KEEP_CLOUD")
    wait_until(lambda: (docs / "a.txt").read_bytes() == b"cloud alpha", timeout=20)
    daemon.wait_idle(ALICE, cycles=3)

    assert daemon.ipc("get_conflicts") == []
    assert daemon.ipc("get_errors", account_id=ALICE) == []
    assert fake.store.files[ids["Documents/a.txt"]].content == b"cloud alpha"
    copies = [p for p in docs.iterdir() if p.name.startswith("a (Conflict ")]
    assert len(copies) == 1
    assert copies[0].read_bytes() == b"local alpha"


def test_adoption_conflict_rename_local_keeps_both_sides(isolated_env, fake_drive_e2e, daemon):
    fake = fake_drive_e2e
    docs, ids, conflict = _setup_adoption_conflict(isolated_env, fake, daemon)

    daemon.ipc("resolve_conflict", node_id=conflict["node_id"], resolution="RENAME_LOCAL")
    wait_until(lambda: (docs / "a.txt").is_file() and (docs / "a.txt").read_bytes() == b"cloud alpha", timeout=20)
    wait_until(lambda: any(name.startswith("a (Conflict ")
                           for name in fake.tree(ALICE, top=ids["Documents"])), timeout=20)
    daemon.wait_idle(ALICE, cycles=3)

    assert daemon.ipc("get_conflicts") == []
    assert fake.store.files[ids["Documents/a.txt"]].content == b"cloud alpha"
    copies = [p for p in docs.iterdir() if p.name.startswith("a (Conflict ")]
    assert len(copies) == 1
    assert copies[0].read_bytes() == b"local alpha"
    tree = fake.tree(ALICE, top=ids["Documents"])
    assert fake.store.files[tree[copies[0].name]["id"]].content == b"local alpha"


@pytest.mark.parametrize("resolution", ["KEEP_LOCAL", "KEEP_CLOUD", "RENAME_LOCAL"])
@pytest.mark.parametrize("new_edit", [False, True])
@pytest.mark.parametrize("shutdown", ["stop", "kill"])
def test_interrupted_adoption_choice(isolated_env, fake_drive_e2e, daemon, resolution, new_edit, shutdown):
    fake = fake_drive_e2e
    docs, ids, conflict = _setup_adoption_conflict(isolated_env, fake, daemon)
    fid = ids["Documents/a.txt"]
    upload = resolution == "KEEP_LOCAL"
    rule = fake.add_fault(action="delay", seconds=3, times=1,
                          method="PATCH" if upload else "GET",
                          path=rf"^/(upload/)?drive/v3/files/{fid}$",
                          query={} if upload else {"alt": "media"})
    daemon.ipc("resolve_conflict", node_id=conflict["node_id"], resolution=resolution)
    wait_until(lambda: rule.fired == 1)
    if shutdown == "kill":
        daemon.kill()
    else:
        daemon.stop()
        assert daemon.proc.returncode == 0
    fake.faults.remove(rule.id)
    if new_edit:
        fake.actor(ALICE).modify(fid, b"newer cloud")
    daemon.start()
    daemon.wait_idle(ALICE, cycles=3)
    daemon.ipc("sync_now")
    daemon.wait_idle(ALICE, cycles=3)
    remote = fake.store.files[fid].content
    local = (docs / "a.txt").read_bytes()
    expected = b"newer cloud" if new_edit else b"cloud alpha"
    conflicts = daemon.ipc("get_conflicts")
    assert not fake.store.is_trashed(fake.store.files[fid])
    if conflicts:
        assert len(conflicts) == 1
        assert conflicts[0]["node_id"] == conflict["node_id"]
        assert remote == expected and local == b"local alpha"
        answer = "KEEP_CLOUD" if new_edit else resolution
        daemon.ipc("resolve_conflict", node_id=conflict["node_id"], resolution=answer)
        daemon.wait_idle(ALICE, cycles=3)
        daemon.ipc("sync_now")
        daemon.wait_idle(ALICE, cycles=3)
    assert not daemon.ipc("get_conflicts")
    assert not daemon.ipc("get_errors", account_id=ALICE)
    assert fake.tree(ALICE, top=ids["Documents"])["a.txt"]["id"] == fid
    if upload and not new_edit:
        expected = b"local alpha"
    else:
        assert [p.read_bytes() for p in docs.glob("a (Conflict *")] == [b"local alpha"]
    assert (docs / "a.txt").read_bytes() == fake.store.files[fid].content == expected
