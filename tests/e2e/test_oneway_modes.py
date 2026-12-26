"""Hook-free end-to-end tests for download-only and upload-only folder modes."""

from __future__ import annotations

from typing import Dict

from tests.conftest import ALICE
from tests.e2e.daemon import add_account_headless
from tests.e2e.helpers import seed_remote, wait_for_convergence, wait_until, write_config, write_tree


def _live_drive_names(fake, email: str, top: str) -> Dict[str, str]:
    return {name: info["id"] for name, info in fake.tree(email, top=top).items()}


# -- download-only ------------------------------------------------------------------------------


def test_download_only_syncs_cloud_changes_and_blocks_local_changes(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {
        "Mirror/": None,
        "Mirror/a.txt": b"v1",
        "Mirror/sub/": None,
        "Mirror/sub/b.txt": b"b1",
    })
    local = tmp_path / "mirror"
    local.mkdir()
    write_config(
        isolated_env.yagds_config_dir,
        folders={"Mirror": {"local": local, "mode": "download-only"}},
    )
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    wait_for_convergence(local, fake, ALICE, top=ids["Mirror"], timeout=30)
    daemon.wait_idle(ALICE, cycles=2)

    # Cloud add, edit, move, and delete all apply locally.
    c_new = fake.actor(ALICE).create_file("c_new.txt", b"cloud-add", parent=ids["Mirror"])
    fake.actor(ALICE).modify(ids["Mirror/a.txt"], b"v2")
    fake.actor(ALICE).move(ids["Mirror/sub/b.txt"], new_parent=ids["Mirror"])
    fake.actor(ALICE).rename(ids["Mirror/sub/b.txt"], "b_moved.txt")
    wait_until(lambda: (local / "c_new.txt").exists() and (local / "c_new.txt").read_bytes() == b"cloud-add", timeout=20)
    wait_until(lambda: (local / "a.txt").read_bytes() == b"v2", timeout=20)
    wait_until(lambda: (local / "b_moved.txt").exists() and not (local / "sub" / "b.txt").exists(), timeout=20)
    fake.actor(ALICE).trash(c_new)
    wait_until(lambda: not (local / "c_new.txt").exists(), timeout=20)
    daemon.wait_idle(ALICE, cycles=2)

    # Local add, edit, rename/move, and delete never touch Drive and post notices.
    (local / "local_only.txt").write_bytes(b"never-up")
    (local / "a.txt").write_bytes(b"local-edit")
    (local / "b_moved.txt").rename(local / "sub" / "b_local_renamed.txt")
    wait_until(
        lambda: len([n for n in daemon.ipc("get_errors") if n.get("error_type") == "DOWNLOAD_ONLY_LOCAL_CHANGE"]) >= 3,
        timeout=20,
    )
    daemon.wait_idle(ALICE, cycles=3)

    names = _live_drive_names(fake, ALICE, ids["Mirror"])
    assert "local_only.txt" not in names
    assert "b_moved.txt" in names
    assert "sub/b_local_renamed.txt" not in names
    assert fake.store.files[ids["Mirror/a.txt"]].content == b"v2"
    assert (local / "local_only.txt").read_bytes() == b"never-up"
    assert (local / "a.txt").read_bytes() == b"local-edit"

    # Local delete of a remaining tracked cloud file leaves Drive untouched.
    c_del = fake.actor(ALICE).create_file("keep_in_drive.txt", b"safe", parent=ids["Mirror"])
    wait_until(lambda: (local / "keep_in_drive.txt").exists(), timeout=20)
    (local / "keep_in_drive.txt").unlink()
    wait_until(
        lambda: any("keep_in_drive.txt" in (n.get("message") or "")
                    for n in daemon.ipc("get_errors") if n.get("error_type") == "DOWNLOAD_ONLY_LOCAL_CHANGE"),
        timeout=20,
    )
    daemon.wait_idle(ALICE, cycles=3)
    assert fake.store.files[c_del].explicitly_trashed is False
    assert fake.store.files[c_del].content == b"safe"


def test_download_only_adopts_populated_folder_and_skips_local_only_upload(isolated_env, fake_drive_e2e, daemon):
    fake, home = fake_drive_e2e, isolated_env.home
    ids = seed_remote(fake, ALICE, {
        "Mirror/": None,
        "Mirror/same.txt": b"same",
        "Mirror/diff.txt": b"cloud-diff",
        "Mirror/cloud_only.txt": b"from-cloud",
    })
    local = home / "Mirror"
    write_tree(home, {
        "Mirror/same.txt": b"same",
        "Mirror/diff.txt": b"local-diff",
        "Mirror/local_only.txt": b"stay-local",
    })
    write_config(
        isolated_env.yagds_config_dir,
        folders={"Mirror": {"local": local, "mode": "download-only"}},
    )
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=home)
    daemon.start()
    wait_until(lambda: (local / "cloud_only.txt").exists(), timeout=30)
    wait_until(lambda: len(daemon.ipc("get_conflicts")) == 1, timeout=30)
    wait_until(
        lambda: any("local_only.txt" in (n.get("message") or "")
                    for n in daemon.ipc("get_errors") if n.get("error_type") == "DOWNLOAD_ONLY_LOCAL_CHANGE"),
        timeout=30,
    )
    daemon.wait_idle(ALICE, cycles=3)

    names = _live_drive_names(fake, ALICE, ids["Mirror"])
    assert "local_only.txt" not in names
    assert (local / "local_only.txt").read_bytes() == b"stay-local"
    assert (local / "diff.txt").read_bytes() == b"local-diff"
    assert fake.store.files[ids["Mirror/diff.txt"]].content == b"cloud-diff"


def test_mode_switch_on_restart_download_only_to_two_way(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"Docs/": None, "Docs/base.txt": b"base"})
    local = tmp_path / "docs"
    local.mkdir()
    write_config(
        isolated_env.yagds_config_dir,
        folders={"Docs": {"local": local, "mode": "download-only"}},
    )
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    wait_for_convergence(local, fake, ALICE, top=ids["Docs"], timeout=30)
    daemon.wait_idle(ALICE)

    (local / "local_new.txt").write_bytes(b"upload-after-switch")
    wait_until(
        lambda: any("local_new.txt" in (n.get("message") or "")
                    for n in daemon.ipc("get_errors") if n.get("error_type") == "DOWNLOAD_ONLY_LOCAL_CHANGE"),
        timeout=20,
    )
    assert "local_new.txt" not in _live_drive_names(fake, ALICE, ids["Docs"])
    daemon.stop()

    write_config(isolated_env.yagds_config_dir, folders={"Docs": local})
    daemon.start()
    wait_until(lambda: "local_new.txt" in _live_drive_names(fake, ALICE, ids["Docs"]), timeout=30)
    daemon.wait_idle(ALICE, cycles=2)
    wait_for_convergence(local, fake, ALICE, top=ids["Docs"], timeout=30)


# -- upload-only --------------------------------------------------------------------------------


def test_upload_only_syncs_local_operations_with_trash_only_deletes(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"Backup/": None})
    local = tmp_path / "backup"
    local.mkdir()
    write_config(
        isolated_env.yagds_config_dir,
        folders={"Backup": {"local": local, "mode": "upload-only"}},
    )
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    daemon.wait_idle(ALICE, cycles=2)

    # Local add, edit, rename/move, and delete propagate to Drive.
    (local / "sub").mkdir()
    (local / "one.txt").write_bytes(b"first")
    wait_until(lambda: "one.txt" in _live_drive_names(fake, ALICE, ids["Backup"]), timeout=20)
    one_id = _live_drive_names(fake, ALICE, ids["Backup"])["one.txt"]
    assert fake.store.files[one_id].content == b"first"

    (local / "one.txt").write_bytes(b"second")
    wait_until(lambda: fake.store.files[one_id].content == b"second", timeout=20)

    (local / "one.txt").rename(local / "sub" / "moved.txt")
    wait_until(lambda: "sub/moved.txt" in _live_drive_names(fake, ALICE, ids["Backup"]), timeout=20)
    assert _live_drive_names(fake, ALICE, ids["Backup"])["sub/moved.txt"] == one_id

    (local / "sub" / "moved.txt").unlink()
    wait_until(lambda: "sub/moved.txt" not in _live_drive_names(fake, ALICE, ids["Backup"]), timeout=20)
    assert fake.store.files[one_id].explicitly_trashed is True
    assert fake.store.files[one_id].deleted is False
    assert not any(e.method == "DELETE" and e.path.startswith("/drive/") for e in fake.requests())


def test_upload_only_cloud_add_delete_move_out_rename_and_move_within(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"Backup/": None, "Other/": None})
    local = tmp_path / "backup"
    local.mkdir()
    write_config(
        isolated_env.yagds_config_dir,
        folders={"Backup": {"local": local, "mode": "upload-only"}},
    )
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    daemon.wait_idle(ALICE, cycles=2)

    # Seed local authoritative items and let them upload.
    write_tree(local, {
        "del_file.txt": b"keep-del-file",
        "del_dir/inner.txt": b"keep-del-dir",
        "move_out.txt": b"keep-move-out",
        "rename_me.txt": b"keep-rename",
        "move_in.txt": b"keep-move-in",
        "sub/": None,
    })
    wait_for_convergence(local, fake, ALICE, top=ids["Backup"], timeout=30)
    daemon.wait_idle(ALICE, cycles=2)
    initial_names = _live_drive_names(fake, ALICE, ids["Backup"])

    # 1. Cloud add: never downloads and posts notice.
    fake.actor(ALICE).create_file("cloud_only.txt", b"do-not-dl", parent=ids["Backup"])
    wait_until(
        lambda: any("cloud_only.txt" in (n.get("message") or "")
                    for n in daemon.ipc("get_errors") if n.get("error_type") == "UPLOAD_ONLY_CLOUD_CHANGE"),
        timeout=20,
    )
    assert not (local / "cloud_only.txt").exists()

    # 2. Cloud delete (file and folder): local stays intact and is re-uploaded.
    old_del_file = initial_names["del_file.txt"]
    old_del_dir = initial_names["del_dir"]
    fake.actor(ALICE).trash(old_del_file)
    fake.actor(ALICE).trash(old_del_dir)
    wait_until(
        lambda: _live_drive_names(fake, ALICE, ids["Backup"]).get("del_file.txt") not in (None, old_del_file)
        and _live_drive_names(fake, ALICE, ids["Backup"]).get("del_dir/inner.txt") is not None,
        timeout=30,
    )
    assert (local / "del_file.txt").read_bytes() == b"keep-del-file"
    assert (local / "del_dir" / "inner.txt").read_bytes() == b"keep-del-dir"
    assert fake.store.files[old_del_file].explicitly_trashed is True

    # 3. Cloud move out to unmapped Drive folder: local stays, moved Drive copy stays, local re-uploads.
    old_move_out = initial_names["move_out.txt"]
    fake.actor(ALICE).move(old_move_out, new_parent=ids["Other"])
    wait_until(
        lambda: _live_drive_names(fake, ALICE, ids["Backup"]).get("move_out.txt") not in (None, old_move_out),
        timeout=30,
    )
    assert (local / "move_out.txt").read_bytes() == b"keep-move-out"
    assert "move_out.txt" in _live_drive_names(fake, ALICE, ids["Other"])
    assert _live_drive_names(fake, ALICE, ids["Other"])["move_out.txt"] == old_move_out

    # 4. Cloud rename within upload-only folder: local stays, renamed Drive copy stays, local re-uploads.
    old_rename = initial_names["rename_me.txt"]
    fake.actor(ALICE).rename(old_rename, "renamed_in_drive.txt")
    wait_until(
        lambda: _live_drive_names(fake, ALICE, ids["Backup"]).get("rename_me.txt") not in (None, old_rename),
        timeout=30,
    )
    assert (local / "rename_me.txt").read_bytes() == b"keep-rename"
    assert not (local / "renamed_in_drive.txt").exists()
    assert _live_drive_names(fake, ALICE, ids["Backup"])["renamed_in_drive.txt"] == old_rename

    # 5. Cloud move within upload-only folder: local stays, moved Drive copy stays, local re-uploads.
    old_move_in = initial_names["move_in.txt"]
    sub_id = initial_names["sub"]
    fake.actor(ALICE).move(old_move_in, new_parent=sub_id)
    wait_until(
        lambda: _live_drive_names(fake, ALICE, ids["Backup"]).get("move_in.txt") not in (None, old_move_in),
        timeout=30,
    )
    assert (local / "move_in.txt").read_bytes() == b"keep-move-in"
    assert not (local / "sub" / "move_in.txt").exists()
    assert _live_drive_names(fake, ALICE, ids["Backup"])["sub/move_in.txt"] == old_move_in

    # Verify notices are informational and no loop occurs on extra idle poll cycles.
    daemon.wait_idle(ALICE, cycles=3)
    notices = [n for n in daemon.ipc("get_errors") if n.get("error_type") == "UPLOAD_ONLY_CLOUD_CHANGE"]
    assert len(notices) >= 5
    assert all(n["severity"] == "info" for n in notices)
    fake.clear_log()
    status = daemon.wait_idle(ALICE, cycles=3)
    assert status["state"] == "syncing"
    assert not [e for e in fake.requests() if e.method in ("POST", "PATCH", "PUT", "DELETE")
                and e.path.startswith(("/drive/", "/upload/"))]
    assert [n for n in daemon.ipc("get_errors") if n.get("error_type") == "UPLOAD_ONLY_CLOUD_CHANGE"] == notices


def test_upload_only_cloud_edit_opens_conflict_and_keep_local_updates_drive(
    isolated_env, fake_drive_e2e, daemon, tmp_path
):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"Backup/": None})
    local = tmp_path / "backup"
    local.mkdir()
    write_config(
        isolated_env.yagds_config_dir,
        folders={"Backup": {"local": local, "mode": "upload-only"}},
    )
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    daemon.wait_idle(ALICE, cycles=2)

    (local / "note.txt").write_bytes(b"authoritative-local")
    wait_until(lambda: "note.txt" in _live_drive_names(fake, ALICE, ids["Backup"]), timeout=20)
    note_id = _live_drive_names(fake, ALICE, ids["Backup"])["note.txt"]

    fake.actor(ALICE).modify(note_id, b"edited-in-drive")
    wait_until(lambda: len(daemon.ipc("get_conflicts")) == 1, timeout=20)
    daemon.wait_idle(ALICE, cycles=3)

    assert (local / "note.txt").read_bytes() == b"authoritative-local"
    assert fake.store.files[note_id].content == b"edited-in-drive"
    conflict = daemon.ipc("get_conflicts")[0]
    assert conflict["case"] == "LOCAL_EDIT_CLOUD_EDIT"
    assert "upload-only" in (conflict.get("message") or "").lower()

    daemon.ipc("resolve_conflict", node_id=conflict["node_id"], resolution="KEEP_LOCAL")
    wait_until(lambda: fake.store.files[note_id].content == b"authoritative-local", timeout=20)
    daemon.wait_idle(ALICE, cycles=3)
    assert daemon.ipc("get_conflicts") == []
    assert (local / "note.txt").read_bytes() == b"authoritative-local"


def test_upload_only_adopts_populated_folder_and_mode_switch_downloads_cloud_only(
    isolated_env, fake_drive_e2e, daemon
):
    fake, home = fake_drive_e2e, isolated_env.home
    ids = seed_remote(fake, ALICE, {
        "Backup/": None,
        "Backup/same.txt": b"same",
        "Backup/diff.txt": b"cloud-diff",
        "Backup/cloud_only.txt": b"from-cloud",
    })
    local = home / "Backup"
    write_tree(home, {
        "Backup/same.txt": b"same",
        "Backup/diff.txt": b"local-diff",
        "Backup/local_only.txt": b"from-local",
    })
    write_config(
        isolated_env.yagds_config_dir,
        folders={"Backup": {"local": local, "mode": "upload-only"}},
    )
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=home)
    daemon.start()
    wait_until(lambda: "local_only.txt" in _live_drive_names(fake, ALICE, ids["Backup"]), timeout=30)
    wait_until(lambda: len(daemon.ipc("get_conflicts")) == 1, timeout=30)
    wait_until(
        lambda: any("cloud_only.txt" in (n.get("message") or "")
                    for n in daemon.ipc("get_errors") if n.get("error_type") == "UPLOAD_ONLY_CLOUD_CHANGE"),
        timeout=30,
    )
    daemon.wait_idle(ALICE, cycles=3)

    assert not (local / "cloud_only.txt").exists()
    assert (local / "diff.txt").read_bytes() == b"local-diff"
    assert fake.store.files[ids["Backup/diff.txt"]].content == b"cloud-diff"
    daemon.stop()

    # Switch upload-only -> download-only on restart: cloud_only.txt now downloads.
    write_config(
        isolated_env.yagds_config_dir,
        folders={"Backup": {"local": local, "mode": "download-only"}},
    )
    daemon.start()
    wait_until(lambda: (local / "cloud_only.txt").exists(), timeout=30)
    assert (local / "cloud_only.txt").read_bytes() == b"from-cloud"
    assert (local / "diff.txt").read_bytes() == b"local-diff"
