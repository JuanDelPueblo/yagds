"""Core end-to-end safety suite (hook-free, declarative config.yaml).

Drives `yagds run` against the fake Drive using only `config.yaml` folder
mappings, fake Drive faults (`delay` and HTTP errors), and real POSIX signals
(SIGTERM, SIGKILL). No test-only hooks are used.
"""

from __future__ import annotations

import os
import shutil
import signal
import sqlite3
from typing import Dict, List

import pytest

from tests.conftest import ALICE
from tests.e2e.daemon import add_account_headless
from tests.e2e.helpers import seed_remote, wait_for_convergence, wait_until, write_config


def _start(isolated_env, fake, daemon, tree=None, folder: str = "Sync"):
    """Seed `tree` under My Drive/`folder` and sync it to `isolated_env.sync_root`."""
    full_tree = {f"{folder}/": None}
    for k, v in (tree or {"docs/": None, "docs/a.txt": b"alpha", "top.txt": b"top"}).items():
        full_tree[f"{folder}/{k}"] = v
    raw_ids = seed_remote(fake, ALICE, full_tree)
    ids = {k.removeprefix(f"{folder}/"): v for k, v in raw_ids.items() if k != folder}
    ids["__root__"] = raw_ids[folder]
    write_config(isolated_env.yagds_config_dir, folders={folder: isolated_env.sync_root})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    wait_for_convergence(isolated_env.sync_root, fake, ALICE, top=ids["__root__"], timeout=30)
    daemon.wait_idle(ALICE)
    fake.clear_log()
    return ids


def _trash_contents(isolated_env) -> List[bytes]:
    d = isolated_env.data_home / "Trash" / "files"
    if not d.is_dir():
        return []
    return [p.read_bytes() for p in d.iterdir() if p.is_file()]


def _permanent_deletes(fake) -> list:
    return [e for e in fake.requests("DELETE") if e.path.startswith("/drive/v3/files/")]


def _writes(fake) -> list:
    return [e for e in fake.requests() if e.method in ("POST", "PATCH", "PUT", "DELETE")
            and e.path.startswith(("/drive/", "/upload/"))]


def _notices(daemon, kind: str) -> List[dict]:
    return [n for n in daemon.ipc("get_errors", account_id=ALICE) if n.get("error_type") == kind]


def test_first_sync_downloads_cloud_and_uploads_local(isolated_env, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = seed_remote(fake, ALICE, {"Sync/": None, "Sync/folder/": None, "Sync/folder/cloud.txt": b"from cloud"})
    (root / "local.txt").write_bytes(b"from local")
    write_config(isolated_env.yagds_config_dir, folders={"Sync": root})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    wait_for_convergence(root, fake, ALICE, top=ids["Sync"], timeout=30)
    daemon.wait_idle(ALICE)
    assert (root / "folder" / "cloud.txt").read_bytes() == b"from cloud"
    assert (root / "local.txt").read_bytes() == b"from local"
    assert fake.store.files[fake.tree(ALICE, top=ids["Sync"])["local.txt"]["id"]].content == b"from local"
    assert _permanent_deletes(fake) == []


def test_two_way_edits_and_moves_preserve_drive_ids(isolated_env, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = _start(isolated_env, fake, daemon)

    (root / "docs" / "a.txt").write_bytes(b"alpha edited locally")
    os.rename(root / "docs" / "a.txt", root / "a-moved.txt")
    fake.actor(ALICE).modify(ids["top.txt"], b"top edited in cloud")
    fake.actor(ALICE).rename(ids["top.txt"], "top-renamed.txt")

    wait_for_convergence(root, fake, ALICE, top=ids["__root__"], timeout=30)
    daemon.wait_idle(ALICE)
    snap = fake.tree(ALICE, top=ids["__root__"])
    assert snap["a-moved.txt"]["id"] == ids["docs/a.txt"]
    assert fake.store.files[ids["docs/a.txt"]].content == b"alpha edited locally"
    assert snap["top-renamed.txt"]["id"] == ids["top.txt"]
    assert (root / "top-renamed.txt").read_bytes() == b"top edited in cloud"
    assert _permanent_deletes(fake) == []


def test_deletes_go_to_trash_on_both_sides(isolated_env, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = _start(isolated_env, fake, daemon)

    (root / "docs" / "a.txt").unlink()
    fake.actor(ALICE).trash(ids["top.txt"])

    wait_for_convergence(root, fake, ALICE, top=ids["__root__"], timeout=30)
    daemon.wait_idle(ALICE)
    assert fake.store.is_trashed(fake.store.files[ids["docs/a.txt"]])
    assert not fake.store.files[ids["docs/a.txt"]].deleted
    assert not (root / "top.txt").exists()
    assert b"top" in _trash_contents(isolated_env)
    assert _permanent_deletes(fake) == []


def test_download_md5_mismatch_is_rejected_and_retried(isolated_env, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = _start(isolated_env, fake, daemon)

    rule = fake.add_fault(action="corrupt", method="GET", query={"alt": "media"},
                          path=r"^/drive/v3/files/[^/]+$", times=2)
    bad = fake.actor(ALICE).create_file("corrupt.bin", b"good payload", parent=ids["__root__"])

    wait_until(lambda: (root / "corrupt.bin").exists(), timeout=30)
    daemon.wait_idle(ALICE)
    assert rule.fired == 2
    assert sum(e.path == f"/drive/v3/files/{bad}" and e.param("alt") == "media"
               for e in fake.requests("GET")) >= 3
    assert (root / "corrupt.bin").read_bytes() == b"good payload"


def test_download_never_overwrites_existing_local_file(isolated_env, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = _start(isolated_env, fake, daemon)

    daemon.stop()
    fake.actor(ALICE).create_file("race.txt", b"cloud version", parent=ids["__root__"])
    (root / "race.txt").write_bytes(b"local version")
    daemon.start()

    daemon.wait_idle(ALICE, cycles=3)
    assert daemon.ipc("get_conflicts")
    assert (root / "race.txt").read_bytes() == b"local version"
    remote = fake.tree(ALICE, top=ids["__root__"])["race.txt"]
    assert fake.store.files[remote["id"]].content == b"cloud version"


def test_edit_edit_conflict_preserves_both_sides(isolated_env, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = _start(isolated_env, fake, daemon)

    daemon.stop()
    (root / "top.txt").write_bytes(b"local edit")
    fake.actor(ALICE).modify(ids["top.txt"], b"cloud edit")
    daemon.start()

    wait_until(lambda: len(daemon.ipc("get_conflicts")) == 1, timeout=20)
    daemon.wait_idle(ALICE)
    c = daemon.ipc("get_conflicts")[0]
    assert (root / "top.txt").read_bytes() == b"local edit"
    assert fake.store.files[ids["top.txt"]].content == b"cloud edit"

    assert daemon.ipc("choose_notice_option", notice_id=c["id"], option_id="KEEP_LOCAL") is True
    wait_until(lambda: fake.store.files[ids["top.txt"]].content == b"local edit", timeout=20)
    daemon.wait_idle(ALICE)
    assert daemon.ipc("get_conflicts") == []


def test_missing_and_empty_mapped_folder_guards_halt_syncing(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = _start(isolated_env, fake, daemon)

    # Emptied while stopped.
    daemon.stop()
    away = tmp_path / "away"
    shutil.move(str(root), str(away))
    root.mkdir()
    daemon.start()

    wait_until(lambda: _notices(daemon, "TOP_FOLDER_CONTENT_DELETION"), timeout=20)
    assert _writes(fake) == []
    assert not fake.store.is_trashed(fake.store.files[ids["top.txt"]])

    # Missing while stopped.
    daemon.stop()
    shutil.rmtree(root)
    daemon.start()
    wait_until(lambda: _notices(daemon, "MISSING_ORIGIN"), timeout=20)
    assert _writes(fake) == []
    assert not root.exists(), "daemon must never recreate a missing mapped folder"


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGKILL])
def test_crash_recovery_during_delayed_download(isolated_env, fake_drive_e2e, daemon, sig):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = _start(isolated_env, fake, daemon)

    payload = b"delayed-download-" * 2048
    rule = fake.add_fault(action="delay", seconds=2.0, method="GET", query={"alt": "media"},
                          path=r"^/drive/v3/files/[^/]+$", times=1)
    fid = fake.actor(ALICE).create_file("slow.bin", payload, parent=ids["__root__"])

    wait_until(lambda: rule.fired == 1, timeout=20)
    assert not any(e.path == f"/drive/v3/files/{fid}" and e.param("alt") == "media"
                   for e in fake.requests("GET"))
    assert daemon.proc is not None
    os.kill(daemon.proc.pid, sig)
    daemon.proc.wait(timeout=15)
    daemon.proc = None

    fake.faults.remove(rule.id)
    daemon.start()
    wait_for_convergence(root, fake, ALICE, top=ids["__root__"], timeout=30)
    daemon.wait_idle(ALICE)
    assert (root / "slow.bin").read_bytes() == payload
    assert _permanent_deletes(fake) == []


def test_transient_http_503_retry_and_activity_log(isolated_env, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = _start(isolated_env, fake, daemon)

    rule = fake.add_fault(action="error", preset="backendError", method="POST",
                          path=r"^/upload/drive/v3/files", times=2)
    (root / "retry.txt").write_bytes(b"retried upload")

    wait_for_convergence(root, fake, ALICE, top=ids["__root__"], timeout=30)
    daemon.wait_idle(ALICE)
    assert fake.store.files[fake.tree(ALICE, top=ids["__root__"])["retry.txt"]["id"]].content == b"retried upload"

    assert rule.fired == 2
    db_path = next(isolated_env.yagds_config_dir.glob("data-*.db"))
    with sqlite3.connect(db_path) as conn:
        assert conn.execute(
            "SELECT 1 FROM acts JOIN act_parts USING (id) "
            "WHERE act_type = 1 AND part_key = 1 AND part_content = 'retry.txt'"
        ).fetchone()
    assert (root / "retry.txt").read_bytes() == b"retried upload"


def test_cloud_move_out_trashes_unchanged_and_conflicts_on_edited(isolated_env, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids: Dict[str, str] = seed_remote(fake, ALICE, {
        "Keep/": None, "Keep/clean.txt": b"clean", "Keep/edited.txt": b"original",
        "Archive/": None,
    })
    write_config(isolated_env.yagds_config_dir, folders={"Keep": root})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    wait_for_convergence(root, fake, ALICE, top=ids["Keep"], timeout=30)
    daemon.wait_idle(ALICE)

    # Locally edit one file while offline, then move both into unmapped Archive/.
    daemon.stop()
    (root / "edited.txt").write_bytes(b"local change")
    fake.actor(ALICE).move(ids["Keep/clean.txt"], ids["Archive"])
    fake.actor(ALICE).move(ids["Keep/edited.txt"], ids["Archive"])
    daemon.start()

    wait_until(lambda: not (root / "clean.txt").exists(), timeout=20)
    wait_until(lambda: any(c.get("case") == "LOCAL_EDIT_CLOUD_DELETE" for c in daemon.ipc("get_conflicts")),
               timeout=20)
    daemon.wait_idle(ALICE)

    assert b"clean" in _trash_contents(isolated_env)
    assert not fake.store.is_trashed(fake.store.files[ids["Keep/clean.txt"]])
    assert (root / "edited.txt").read_bytes() == b"local change"
    assert not fake.store.is_trashed(fake.store.files[ids["Keep/edited.txt"]])
    assert _permanent_deletes(fake) == []


def test_nested_mapped_folder_local_delete_trashes_regular_and_link_files(isolated_env, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = seed_remote(fake, ALICE, {
        "LiveTest/": None,
        "LiveTest/Documents/": None,
        "LiveTest/Documents/regular.txt": b"hello",
    })
    doc_id = fake.actor(ALICE).create_google_doc("Notes", "body", parent=ids["LiveTest/Documents"])
    write_config(isolated_env.yagds_config_dir, folders={"LiveTest/Documents": root})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    wait_for_convergence(root, fake, ALICE, top=ids["LiveTest/Documents"], ignore=("Notes.gddoc",), timeout=30)
    wait_until(lambda: (root / "Notes.gddoc").is_file(), timeout=20)
    daemon.wait_idle(ALICE)

    (root / "regular.txt").unlink()
    (root / "Notes.gddoc").unlink()

    wait_until(lambda: fake.store.is_trashed(fake.store.files[ids["LiveTest/Documents/regular.txt"]]), timeout=20)
    wait_until(lambda: fake.store.is_trashed(fake.store.files[doc_id]), timeout=20)
    daemon.wait_idle(ALICE)
    assert _permanent_deletes(fake) == []


def _setup_move_out_edited(isolated_env, fake, daemon):
    root = isolated_env.sync_root
    ids: Dict[str, str] = seed_remote(fake, ALICE, {
        "LiveTest/": None,
        "LiveTest/Docs/": None,
        "LiveTest/Docs/edited.txt": b"original",
        "LiveTest/Outside/": None,
    })
    write_config(isolated_env.yagds_config_dir, folders={"LiveTest/Docs": root})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    wait_for_convergence(root, fake, ALICE, top=ids["LiveTest/Docs"], timeout=30)
    daemon.wait_idle(ALICE)

    daemon.stop()
    fake.clear_log()
    (root / "edited.txt").write_bytes(b"local change")
    fake.actor(ALICE).move(ids["LiveTest/Docs/edited.txt"], ids["LiveTest/Outside"])
    daemon.start()

    wait_until(lambda: any(c.get("case") == "LOCAL_EDIT_CLOUD_DELETE" for c in daemon.ipc("get_conflicts")),
               timeout=20)
    daemon.wait_idle(ALICE)

    moved_id = ids["LiveTest/Docs/edited.txt"]
    leaked = [e for e in _writes(fake) if moved_id in e.path and e.method in ("PATCH", "PUT")]
    assert leaked == []
    assert fake.store.files[moved_id].content == b"original"
    assert not fake.store.is_trashed(fake.store.files[moved_id])
    conflict = next(c for c in daemon.ipc("get_conflicts") if c.get("case") == "LOCAL_EDIT_CLOUD_DELETE")
    return root, ids, conflict


def test_cloud_move_out_edited_keep_cloud_trashes_local(isolated_env, fake_drive_e2e, daemon):
    fake = fake_drive_e2e
    root, ids, conflict = _setup_move_out_edited(isolated_env, fake, daemon)

    daemon.ipc("resolve_conflict", node_id=conflict["node_id"], resolution="KEEP_CLOUD")
    wait_until(lambda: not (root / "edited.txt").exists(), timeout=20)
    daemon.wait_idle(ALICE)

    assert daemon.ipc("get_conflicts") == []
    assert b"local change" in _trash_contents(isolated_env)
    moved = fake.store.files[ids["LiveTest/Docs/edited.txt"]]
    assert moved.content == b"original"
    assert not fake.store.is_trashed(moved)
    assert ids["LiveTest/Outside"] in moved.parents
    assert _permanent_deletes(fake) == []


def test_cloud_move_out_edited_keep_local_uploads_new_copy(isolated_env, fake_drive_e2e, daemon):
    fake = fake_drive_e2e
    root, ids, conflict = _setup_move_out_edited(isolated_env, fake, daemon)

    daemon.ipc("resolve_conflict", node_id=conflict["node_id"], resolution="KEEP_LOCAL")
    wait_until(lambda: "edited.txt" in fake.tree(ALICE, top=ids["LiveTest/Docs"]), timeout=20)
    daemon.wait_idle(ALICE)

    assert daemon.ipc("get_conflicts") == []
    assert (root / "edited.txt").read_bytes() == b"local change"
    new_id = fake.tree(ALICE, top=ids["LiveTest/Docs"])["edited.txt"]["id"]
    assert new_id != ids["LiveTest/Docs/edited.txt"]
    assert fake.store.files[new_id].content == b"local change"
    moved = fake.store.files[ids["LiveTest/Docs/edited.txt"]]
    assert moved.content == b"original"
    assert not fake.store.is_trashed(moved)
    assert ids["LiveTest/Outside"] in moved.parents
    assert _permanent_deletes(fake) == []


@pytest.mark.parametrize("offline", [False, True])
@pytest.mark.parametrize("outside", [False, True])
def test_hard_link_names(isolated_env, fake_drive_e2e, daemon, offline, outside):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = _start(isolated_env, fake, daemon)
    top = ids["__root__"]
    source = root / "docs/a.txt"
    if outside:
        source = isolated_env.home / "outside.txt"
        source.write_bytes(b"outside")
    link = root / "docs/link.txt"
    if offline:
        daemon.stop()
    link.hardlink_to(source)
    if offline:
        daemon.start()

    def settle():
        wait_for_convergence(root, fake, ALICE, top=top, timeout=15)
        daemon.wait_idle(ALICE)
        assert source.samefile(link)
        assert not _trash_contents(isolated_env)

    settle()
    link_id = fake.tree(ALICE, top=top)["docs/link.txt"]["id"]
    assert len([f for f in fake.store.files.values() if f.name == "link.txt"]) == 1
    assert "AttributeError" not in daemon.log_text()
    assert not any((req.body_json or {}).get("trashed") for req in fake.requests("PATCH"))
    link.write_bytes(b"shared edit")
    settle()
    assert fake.store.files[link_id].content == b"shared edit"
    if not outside:
        assert fake.store.files[ids["docs/a.txt"]].content == b"shared edit"
        source.write_bytes(b"second edit")
        settle()
        assert fake.store.files[link_id].content == b"second edit"
        link = link.rename(root / "renamed.txt")
        settle()
        assert fake.tree(ALICE, top=top)["renamed.txt"]["id"] == link_id
    assert not any((req.body_json or {}).get("trashed") for req in fake.requests("PATCH"))
    link.unlink()
    wait_for_convergence(root, fake, ALICE, top=top, timeout=15)
    daemon.wait_idle(ALICE)
    assert source.read_bytes() == (b"shared edit" if outside else b"second edit")
    assert fake.store.files[link_id].explicitly_trashed
    assert not fake.store.files[ids["docs/a.txt"]].explicitly_trashed


def test_drive_edit_replaces_only_one_hard_link(isolated_env, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = _start(isolated_env, fake, daemon)
    source = root / "docs/a.txt"
    link = root / "link.txt"
    link.hardlink_to(source)
    wait_for_convergence(root, fake, ALICE, top=ids["__root__"])
    daemon.wait_idle(ALICE)
    assert source.samefile(link)
    fake.actor(ALICE).modify(ids["docs/a.txt"], b"cloud edit")
    wait_for_convergence(root, fake, ALICE, top=ids["__root__"])
    daemon.wait_idle(ALICE)
    assert source.read_bytes() == b"cloud edit"
    assert link.read_bytes() == b"alpha"


def test_expired_token_recovers_move_and_rename_into_new_folder(isolated_env, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = _start(isolated_env, fake, daemon)
    daemon.stop()
    actor = fake.actor(ALICE)
    fid = ids["docs/a.txt"]
    folder = actor.create_folder("Archive", ids["__root__"])
    actor.move(fid, folder)
    actor.rename(fid, "moved.txt")
    rule = fake.add_fault(action="error", preset="invalidPageToken410", method="GET",
                          path=r"^/drive/v3/changes$", times=1)
    daemon.start()
    wait_until(lambda: rule.fired == 1)
    wait_for_convergence(root, fake, ALICE, top=ids["__root__"], timeout=15)
    daemon.wait_idle(ALICE)
    assert any(req.path == "/drive/v3/files" and req.param("q") == f"trashed = false and '{folder}' in parents"
               for req in fake.requests("GET"))
    assert (root / "Archive/moved.txt").read_bytes() == b"alpha"
    assert fake.tree(ALICE, top=ids["__root__"])["Archive/moved.txt"]["id"] == fid
    assert not _trash_contents(isolated_env)
    assert not _writes(fake)
    assert not daemon.ipc("get_conflicts")


@pytest.mark.parametrize("offline", [False, True])
def test_move_into_ignored_folder_preserves_drive_copy(isolated_env, fake_drive_e2e, daemon, offline):
    fake, root = fake_drive_e2e, isolated_env.sync_root
    ids = seed_remote(fake, ALICE, {
        "Sync/": None, "Sync/moved.txt": b"keep", "Sync/deleted.txt": b"delete", "Sync/anchor": b"anchor",
    })
    write_config(isolated_env.yagds_config_dir, folders={"Sync": root}, ignore=["scratch/"])
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    ignored = root / "scratch" / "nested"
    ignored.mkdir(parents=True)
    daemon.start()
    wait_for_convergence(root, fake, ALICE, top=ids["Sync"], ignore=("scratch",))
    daemon.wait_idle(ALICE)
    if offline:
        daemon.stop()
    target = (root / "moved.txt").rename(ignored / "renamed.txt")
    (root / "deleted.txt").unlink()
    if offline:
        daemon.start()

    # The real deletion must finish before checking that the move was protected.
    wait_until(lambda: fake.store.files[ids["Sync/deleted.txt"]].explicitly_trashed, timeout=20)
    daemon.wait_idle(ALICE)
    daemon.ipc("sync_now")
    daemon.wait_idle(ALICE)
    assert target.read_bytes() == b"keep"
    assert not (root / "moved.txt").exists()
    tree = fake.tree(ALICE, top=ids["Sync"])
    assert set(tree) == {"anchor", "moved.txt"}
    assert tree["moved.txt"]["id"] == ids["Sync/moved.txt"]
    assert fake.store.files[ids["Sync/moved.txt"]].content == b"keep"
    assert not daemon.ipc("get_conflicts")
