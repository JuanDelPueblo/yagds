"""Exercise paginated Drive reads while another client changes the tree."""

import json
from concurrent.futures import ThreadPoolExecutor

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
    assert _queries(fake).count(_children(top)) == 2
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
