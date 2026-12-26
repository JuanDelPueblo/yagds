"""End-to-end tests for the declarative config.yaml startup reconciler."""

from __future__ import annotations

from tests.conftest import ALICE
from tests.e2e.daemon import add_account_headless, run_cli
from tests.e2e.helpers import seed_remote, wait_for_convergence, wait_until, write_config


def test_multiple_mapped_folders_sync_with_no_my_drive_root(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {
        "Documents/": None, "Documents/doc.txt": b"doc",
        "Music/": None, "Music/song.mp3": b"song",
        "Unmapped/": None, "Unmapped/skip.txt": b"skip",
    })
    docs = tmp_path / "docs"
    music = tmp_path / "music"
    docs.mkdir()
    music.mkdir()
    write_config(isolated_env.yagds_config_dir, folders={"Documents": docs, "Music": music})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)

    daemon.start()
    wait_for_convergence(docs, fake, ALICE, top=ids["Documents"], timeout=30)
    wait_for_convergence(music, fake, ALICE, top=ids["Music"], timeout=30)
    daemon.wait_idle(ALICE)

    assert (docs / "doc.txt").read_bytes() == b"doc"
    assert (music / "song.mp3").read_bytes() == b"song"
    # My Drive base folder is never populated on disk.
    assert not (isolated_env.home / "Google Drive" / "Unmapped").exists()
    assert not list(tmp_path.rglob("skip.txt"))


def test_removing_folder_from_config_detaches_db_only_and_keeps_files(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"Docs/": None, "Docs/a.txt": b"keep me"})
    docs = tmp_path / "docs"
    docs.mkdir()
    write_config(isolated_env.yagds_config_dir, folders={"Docs": docs})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    wait_for_convergence(docs, fake, ALICE, top=ids["Docs"], timeout=30)
    daemon.wait_idle(ALICE)
    daemon.stop()

    # Remove Docs from config.yaml and restart.
    write_config(isolated_env.yagds_config_dir, folders={})
    daemon.start()
    daemon.wait_idle(ALICE, cycles=2)
    assert (docs / "a.txt").read_bytes() == b"keep me"
    assert fake.tree(ALICE, top=ids["Docs"])["a.txt"]["id"] == ids["Docs/a.txt"]

    (docs / "a.txt").write_bytes(b"edited after detach")
    fake.actor(ALICE).create_file("cloud-after.txt", b"c", parent=ids["Docs"])
    daemon.wait_idle(ALICE, cycles=3)

    assert (docs / "a.txt").read_bytes() == b"edited after detach"
    assert not (docs / "cloud-after.txt").exists()
    assert fake.store.files[ids["Docs/a.txt"]].content == b"keep me"


def test_missing_drive_folder_warns_and_never_creates_it(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake = fake_drive_e2e
    local = tmp_path / "missing_drive"
    local.mkdir()
    write_config(isolated_env.yagds_config_dir, folders={"DoesNotExist": local})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    wait_until(lambda: any(n.get("error_type") == "MISSING_ORIGIN" for n in daemon.ipc("get_errors")), timeout=20)
    assert "DoesNotExist" not in fake.tree(ALICE)


def test_changing_local_path_detaches_old_and_adopts_new(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"Docs/": None, "Docs/a.txt": b"alpha"})
    old = tmp_path / "old"
    new = tmp_path / "new"
    old.mkdir()
    new.mkdir()
    (new / "a.txt").write_bytes(b"alpha")
    write_config(isolated_env.yagds_config_dir, folders={"Docs": old})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    wait_for_convergence(old, fake, ALICE, top=ids["Docs"], timeout=30)
    daemon.wait_idle(ALICE)
    daemon.stop()

    write_config(isolated_env.yagds_config_dir, folders={"Docs": new})
    daemon.start()
    daemon.wait_idle(ALICE, cycles=2)
    fake.actor(ALICE).create_file("b.txt", b"beta", parent=ids["Docs"])
    wait_until(lambda: (new / "b.txt").exists(), timeout=20)
    assert (old / "a.txt").read_bytes() == b"alpha"
    assert not (old / "b.txt").exists()


def test_id_prefix_disambiguates_duplicate_drive_folder_names(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake = fake_drive_e2e
    f1 = fake.actor(ALICE).create_folder("Shared")
    f2 = fake.actor(ALICE).create_folder("Shared")
    fake.actor(ALICE).create_file("one.txt", b"1", parent=f1)
    fake.actor(ALICE).create_file("two.txt", b"2", parent=f2)
    local = tmp_path / "picked"
    local.mkdir()
    write_config(isolated_env.yagds_config_dir, folders={f"id:{f2}": local})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    wait_for_convergence(local, fake, ALICE, top=f2, timeout=30)
    assert (local / "two.txt").read_bytes() == b"2"
    assert not (local / "one.txt").exists()
    daemon.wait_idle(ALICE)
    daemon.stop()

    daemon.start()
    daemon.wait_idle(ALICE)
    assert not daemon.ipc("get_errors")
    assert "is not inside My Drive" not in daemon.log_text()
    (local / "after.txt").write_bytes(b"after restart")
    wait_for_convergence(local, fake, ALICE, top=f2, timeout=20)
    daemon.wait_idle(ALICE)
    assert set(fake.tree(ALICE, top=f1)) == {"one.txt"}
    selected = fake.tree(ALICE, top=f2)
    assert set(selected) == {"two.txt", "after.txt"}
    assert fake.store.files[selected["after.txt"]["id"]].content == b"after restart"


def test_ignore_patterns_from_config_yaml(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"Docs/": None, "Docs/keep.txt": b"k"})
    docs = tmp_path / "docs"
    docs.mkdir()
    write_config(isolated_env.yagds_config_dir, folders={"Docs": docs}, ignore=["*.tmp"])
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    wait_for_convergence(docs, fake, ALICE, top=ids["Docs"], timeout=30)
    daemon.wait_idle(ALICE)

    (docs / "scratch.tmp").write_bytes(b"ignored")
    (docs / "upload.txt").write_bytes(b"uploaded")
    wait_until(lambda: "upload.txt" in fake.tree(ALICE, top=ids["Docs"]), timeout=20)
    daemon.wait_idle(ALICE, cycles=3)
    assert "scratch.tmp" not in fake.tree(ALICE, top=ids["Docs"])


def test_invalid_or_overlapping_config_exits_nonzero(isolated_env, tmp_path):
    a = tmp_path / "a"
    b = a / "b"
    b.mkdir(parents=True)
    write_config(isolated_env.yagds_config_dir, folders={"A": a, "B": b})
    res = run_cli(isolated_env.env, "run", cwd=isolated_env.home)
    assert res.returncode != 0
    assert "Configuration error" in res.stderr
