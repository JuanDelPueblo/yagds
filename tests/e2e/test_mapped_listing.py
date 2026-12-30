"""Exercise paginated Drive reads while another client changes the tree."""

import json
from concurrent.futures import ThreadPoolExecutor

import pytest

from tests.conftest import ALICE, BOB
from tests.e2e.helpers import wait_for_convergence, wait_until, write_config
from tests.e2e.test_dry_run import _add, _cli, _preview


def _queries(fake):
    return [r.param("q") for r in fake.requests("GET") if r.path == "/drive/v3/files"]


def _children(parent):
    return f"trashed = false and '{parent}' in parents"


def _during_listing(env, fake, holds):
    with ThreadPoolExecutor() as pool:
        result = pool.submit(_cli, env, "--json", "dry-run")
        for rule, change in holds:
            try:
                wait_until(lambda: rule.holding or result.done())
                assert rule.holding, result.result().stderr
                change()
            finally:
                rule.release()
    res = result.result()
    assert res.returncode == 0, res.stderr
    return json.loads(res.stdout), res.stderr


def test_unrelated_removals_during_multiple_pages(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    actor = fake.actor(ALICE)
    fake.add_user(BOB)
    other = actor.mkdirs("Other")
    unrelated = [actor.create_file(str(i), parent=other) for i in range(2000)]
    top = actor.mkdirs("Parent/Chosen")
    actor.share(top, BOB)
    fake.actor(BOB).create_file("shared", b"shared", parent=top)
    for i in range(6):
        actor.create_file(str(i), b"same", parent=top)
    (env.sync_root / "0").write_bytes(b"same")
    write_config(env.yagds_config_dir, {"Parent/Chosen": env.sync_root})
    _add(env, fake)
    env.env["YAGDS_LIST_PAGE_SIZE"] = "2"
    env.env["YAGDS_CHANGES_PAGE_SIZE"] = "5"
    fake.clear_log()

    def remove_batch():
        for _ in range(10):
            actor.delete(unrelated.pop())

    holds = [(fake.add_fault(action="hold", method="GET", path="^/drive/v3/files$",
                             query={"q": _children(top)}, seconds=20), remove_batch)
             for _ in range(4)]
    report, stderr = _during_listing(env, fake, holds)
    assert report["totals"]["download"] == 6 and report["totals"]["equal"] == 1
    assert "Listed Drive (7 items)" in stderr
    assert "Comparing Parent/Chosen (1 files checked)" in stderr
    assert "\r" not in stderr and len(stderr.splitlines()) == 2
    queries = _queries(fake)
    assert queries.count(_children(top)) == 4
    assert len(queries) == 6
    daemon.start()
    wait_for_convergence(env.sync_root, fake, ALICE, top=top)
    daemon.wait_idle(ALICE)
    assert (env.sync_root / "shared").read_bytes() == b"shared"
    assert all(" in parents" in q and other not in q for q in _queries(fake))


def test_removal_from_returned_page_retries_only_affected_folder(isolated_env, fake_drive_e2e):
    env, fake = isolated_env, fake_drive_e2e
    actor = fake.actor(ALICE)
    top = actor.mkdirs("Chosen")
    child = actor.create_folder("many", top)
    files = [actor.create_file(str(i), parent=child) for i in range(6)]
    write_config(env.yagds_config_dir, {"Chosen": env.sync_root})
    _add(env, fake)
    env.env["YAGDS_LIST_PAGE_SIZE"] = "2"
    rule = fake.add_fault(action="hold", method="GET", path="^/drive/v3/files$",
                          query={"q": _children(child), "pageToken": "*"}, seconds=20)
    # The fake orders pages by ID. Removing the first entry shifts the
    # third past the second page's offset, despite no edit to that entry.
    victim = min(files)
    report, _ = _during_listing(env, fake, [(rule, lambda: actor.delete(victim))])
    assert {i["drive_id"] for i in report["folders"][0]["items"] if i["action"] == "download"} == set(files) - {victim}
    assert _queries(fake).count(_children(top)) == 1
    assert _queries(fake).count(_children(child)) == 6


def test_move_from_unread_child_to_already_listed_parent(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    actor = fake.actor(ALICE)
    top = actor.mkdirs("Chosen")
    child = actor.create_folder("sub", top)
    fid = actor.create_file("note", b"same", parent=child)
    write_config(env.yagds_config_dir, {"Chosen": env.sync_root})
    _add(env, fake)
    daemon.start()
    wait_for_convergence(env.sync_root, fake, ALICE, top=top)
    daemon.wait_idle(ALICE)
    daemon.stop()
    fake.clear_log()
    rule = fake.add_fault(action="hold", method="GET", path="^/drive/v3/files$",
                          query={"q": _children(child)}, seconds=20)
    report, _ = _during_listing(env, fake, [(rule, lambda: actor.move(fid, top))])
    item, = report["folders"][0]["items"]
    assert (item["action"], item["path"], item["destination"]) == ("move", "sub/note", "note")
    assert _queries(fake).count(_children(top)) == 1
    assert _queries(fake).count(_children(child)) == 1
    daemon.start()
    wait_for_convergence(env.sync_root, fake, ALICE, top=top)
    assert (env.sync_root / "note").read_bytes() == b"same"


def test_mapping_added_after_first_listing(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    actor = fake.actor(ALICE)
    actor.mkdirs("First")
    second = actor.mkdirs("Parent/Second")
    actor.create_file("note", b"new", parent=second)
    folders = {"First": env.sync_root / "first"}
    write_config(env.yagds_config_dir, folders)
    _add(env, fake)
    daemon.start()
    daemon.wait_idle(ALICE)
    daemon.stop()
    assert _children(second) not in _queries(fake)
    folders[f"id:{second}"] = env.sync_root / "second"
    write_config(env.yagds_config_dir, folders)
    assert _preview(env, fake, "First")["totals"]["download"] == 0
    assert _children(second) not in _queries(fake)
    daemon.start()
    wait_for_convergence(folders[f"id:{second}"], fake, ALICE, top=second)
    assert (env.sync_root / "second/note").read_bytes() == b"new"


def test_failed_path_lookup_uses_cache_and_retries(isolated_env, fake_drive_e2e, daemon):
    env, fake = isolated_env, fake_drive_e2e
    actor = fake.actor(ALICE)
    first = actor.mkdirs("First")
    other = actor.mkdirs("Other")
    actor.create_file("existing", b"first", parent=first)
    actor.create_file("new", b"second", parent=other)
    folders = {"First": env.sync_root / "first"}
    write_config(env.yagds_config_dir, folders)
    _add(env, fake)
    daemon.start()
    wait_for_convergence(folders["First"], fake, ALICE, top=first)
    daemon.wait_idle(ALICE)
    daemon.stop()
    folders["Other"] = env.sync_root / "other"
    write_config(env.yagds_config_dir, folders)
    outage = fake.add_fault(action="error", path=r"/drive/v3/files$", status=500,
                            reason="backendError", message="unavailable", times=None)
    daemon.env["YAGDS_REAPPLY_INTERVAL"] = "0.5"
    daemon.start()
    assert daemon.wait_idle(ALICE)["state"] == "syncing"
    assert outage.fired and "Using cached mappings" in daemon.log_text()
    assert not any(n["error_type"] == "MISSING_ORIGIN" for n in daemon.ipc("get_errors"))
    assert not folders["Other"].exists()
    actor.create_file("during", b"live", parent=first)
    wait_until(lambda: (folders["First"] / "during").exists())
    fake.faults.remove(outage.id)
    wait_for_convergence(folders["Other"], fake, ALICE, top=other)


@pytest.mark.parametrize("change", ["trash", "rename_ancestor", "during_lookup"])
def test_mapping_changes_during_walk(isolated_env, fake_drive_e2e, change):
    env, fake = isolated_env, fake_drive_e2e
    actor = fake.actor(ALICE)
    parent = actor.mkdirs("Parent")
    top = actor.mkdirs("Parent/Chosen")
    sub = actor.create_folder("sub", top)
    actor.create_file("file", b"same", parent=sub)
    (env.sync_root / "sub").mkdir()
    (env.sync_root / "sub/file").write_bytes(b"same")
    write_config(env.yagds_config_dir, {"Parent/Chosen": env.sync_root})
    _add(env, fake)
    if change == "during_lookup":
        rule = fake.add_fault(action="hold_reply", method="GET", path="^/drive/v3/files$", nth=2, seconds=20)
    else:
        rule = fake.add_fault(action="hold", method="GET", path="^/drive/v3/files$",
                              query={"q": _children(sub)}, seconds=20)

    def remove_mapping():
        if change == "rename_ancestor":
            actor.rename(parent, "Elsewhere")
        else:
            actor.trash(top)

    report, _ = _during_listing(env, fake, [(rule, remove_mapping)])
    item, = report["folders"][0]["items"]
    assert (item["action"], item["path"]) == ("blocked", ".")


@pytest.mark.parametrize("resync", [False, True])
def test_root_trashed_during_daemon_listing(isolated_env, fake_drive_e2e, daemon, resync):
    env, fake = isolated_env, fake_drive_e2e
    actor = fake.actor(ALICE)
    top = actor.mkdirs("Chosen")
    sub = actor.create_folder("sub", top)
    actor.create_file("same", b"same", parent=sub)
    (env.sync_root / "sub").mkdir()
    (env.sync_root / "sub/same").write_bytes(b"same")
    write_config(env.yagds_config_dir, {"Chosen": env.sync_root})
    _add(env, fake)
    if resync:
        daemon.start()
        daemon.wait_idle(ALICE)
        daemon.stop()
        fake.add_fault(action="error", preset="invalidPageToken410", path=r"^/drive/v3/changes$")
    fake.clear_log()
    rule = fake.add_fault(action="hold", method="GET", path="^/drive/v3/files$",
                          query={"q": _children(sub)}, seconds=20)
    daemon.start()
    try:
        wait_until(lambda: rule.holding)
        actor.trash(top)
    finally:
        rule.release()
    daemon.wait_idle(ALICE, cycles=5)
    assert (env.sync_root / "sub/same").read_bytes() == b"same"
    assert not [r for r in fake.requests() if r.path.startswith(("/drive/", "/upload/")) and r.method != "GET"]
    assert daemon.ipc("get_errors")


def test_feed_edits_and_additions_do_not_repeat_listings(isolated_env, fake_drive_e2e):
    env, fake = isolated_env, fake_drive_e2e
    actor = fake.actor(ALICE)
    top = actor.mkdirs("Chosen")
    fid = actor.create_file("editing", b"before", parent=top)
    (env.sync_root / "editing").write_bytes(b"after")
    write_config(env.yagds_config_dir, {"Chosen": env.sync_root})
    _add(env, fake)
    rule = fake.add_fault(action="hold_reply", method="GET", path="^/drive/v3/files$",
                          query={"q": _children(top)}, seconds=20)

    def edit_and_add():
        for i in range(5):
            actor.modify(fid, str(i).encode())
            actor.create_file(str(i), b"added", parent=top)
        actor.modify(fid, b"after")
        child = actor.create_folder("new", top)
        actor.create_file("nested", b"inside", parent=child)

    report, _ = _during_listing(env, fake, [(rule, edit_and_add)])
    assert report["totals"]["equal"] == 1
    assert report["totals"]["download"] == 6
    assert report["totals"]["create"] == 1
    assert _queries(fake).count(_children(top)) == 1
    assert len(_queries(fake)) == 3


def test_small_folders_share_a_request(isolated_env, fake_drive_e2e):
    env, fake = isolated_env, fake_drive_e2e
    actor = fake.actor(ALICE)
    top = actor.mkdirs("Chosen")
    for i in range(12):
        child = actor.create_folder(str(i), top)
        actor.create_file("note", b"same", parent=child)
    write_config(env.yagds_config_dir, {"Chosen": env.sync_root})
    _add(env, fake)
    report = _preview(env, fake)
    paths = {item["path"] for item in report["folders"][0]["items"] if item["action"] == "download"}
    assert paths == {f"{i}/note" for i in range(12)}
    assert len(_queries(fake)) == 3
    assert sum(" or " in q for q in _queries(fake)) == 1


def test_partial_group_is_discarded_before_paging(isolated_env, fake_drive_e2e):
    env, fake = isolated_env, fake_drive_e2e
    actor = fake.actor(ALICE)
    top = actor.mkdirs("Chosen")
    many, *others = [actor.create_folder(str(i), top) for i in range(4)]
    files = [actor.create_file(str(i), parent=many) for i in range(6)]
    for child in others:
        actor.create_file("note", parent=child)
    write_config(env.yagds_config_dir, {"Chosen": env.sync_root})
    _add(env, fake)
    env.env["YAGDS_LIST_PAGE_SIZE"] = "2"
    rule = fake.add_fault(action="hold", method="GET", path="^/drive/v3/files$",
                          query={"q": _children(many), "pageToken": "*"}, seconds=20)
    report, _ = _during_listing(env, fake, [(rule, lambda: actor.delete(min(files)))])
    assert report["totals"]["download"] == 8
    queries = _queries(fake)
    assert sum(" or " in q for q in queries) == 1
    assert queries.count(_children(many)) == 6
    assert all(queries.count(_children(child)) == 1 for child in others)
