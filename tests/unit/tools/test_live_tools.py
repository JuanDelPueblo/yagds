"""Tests for the live-run helper tools (scripts/live_test/): remote.py and
compare.py against the fake Drive, workload.py on local temp dirs.

remote.py and compare.py are pointed at the fake exactly the way yagds is:
the YAGDS_* endpoint variables of the e2e environment (with
YAGDS_TEST_MODE=1, so any non-loopback URL is refused before a connection).
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import httpx
import pytest

from yagds.core.db import SettingsDB
from tests.conftest import ALICE, BOB
import tests.e2e.conftest as _e2e
from tests.e2e.daemon import add_account_headless
from tests.e2e.helpers import compare_trees_dup, seed_remote, snapshot_local, snapshot_remote, wait_until
from scripts.live_test import remote as R

REPO = Path(__file__).resolve().parents[3]
REMOTE = REPO / "scripts" / "live_test" / "remote.py"
COMPARE = REPO / "scripts" / "live_test" / "compare.py"
WORKLOAD = REPO / "scripts" / "live_test" / "workload.py"
KiB = 1024

# The e2e fixtures (a started fake Drive, an isolated HOME, the real daemon).
fake_drive_e2e = _e2e.fake_drive_e2e
isolated_env = _e2e.isolated_env
request_cleanup = _e2e.request_cleanup
daemon = _e2e.daemon


# -- set-up --------------------------------------------------------------------------------------


@pytest.fixture
def live(isolated_env, fake_drive_e2e, monkeypatch):
    """ALICE signed in to a temp yagds config dir (as tests/e2e does), and
    this process's environment pointed at the fake like yagds's."""
    add_account_headless(isolated_env.env, fake_drive_e2e, ALICE, isolated_env.sync_root, cwd=isolated_env.home)
    for k, v in isolated_env.env.items():
        if k.startswith("YAGDS_"):
            monkeypatch.setenv(k, v)
    return isolated_env


def _drive(env, scope=None, sleeps=None, **kw):
    sleep = (lambda s: sleeps.append(s)) if sleeps is not None else (lambda s: None)
    return R.Drive(env.yagds_config_dir, ALICE, scope=scope, sleep=sleep, **kw)


def _cli(env, *args, account=ALICE, script=REMOTE, config_dir=None):
    cmd = [sys.executable, str(script)]
    if script != WORKLOAD:
        cmd += ["--config-dir", str(config_dir or env.yagds_config_dir), "--account", account]
    proc = subprocess.run(cmd + [str(a) for a in args], env=env.env, cwd=str(env.home),
                          capture_output=True, text=True, timeout=120)
    return proc


def _json(proc):
    lines = [ln for ln in proc.stdout.splitlines() if ln.strip()]
    assert len(lines) == 1, (proc.stdout, proc.stderr)
    return json.loads(lines[0])


def _mutations(fake):
    return [(e.method, e.path) for e in fake.requests() if e.method in ("POST", "PATCH", "PUT", "DELETE")
            and e.path.startswith(("/drive/", "/upload/"))]


def _remote_paths(fake, top="root"):
    """fake.tree paths with the [dup:<id>] markers removed, sorted (with repeats)."""
    import re
    return sorted(re.sub(r" \[dup:[^\]]+\]", "", p) for p in fake.tree(ALICE, top))


# -- remote.py: account and scope safety -----------------------------------------------------------


def test_about_reports_the_account_and_refuses_another(live, fake_drive_e2e):
    fake = fake_drive_e2e
    out = _json(p := _cli(live, "about"))
    assert p.returncode == 0
    assert out["email"] == ALICE and "storageQuota" in out and out["command"] == "about"
    assert "token" not in p.stdout.lower() and "bearer" not in (p.stdout + p.stderr).lower()

    # Not an account of this config dir.
    p = _cli(live, "about", account=BOB)
    assert p.returncode == 2 and _json(p)["refused"]

    # The stored login acts as ALICE, but the record claims BOB: about.get decides.
    fake.add_user(BOB, "Bob")
    db = SettingsDB(live.yagds_config_dir / "settings.db")
    acc = db.get_account_by_email(ALICE)
    acc.email = BOB
    db.add_account(acc)
    fake.clear_log()
    for args in (("about",), ("--scope", "/", "mkdir", "/X"), ("tree",)):
        p = _cli(live, *args, account=BOB)
        out = _json(p)
        assert p.returncode == 2 and out["refused"], out
        assert ALICE in out["error"]
    assert _mutations(fake) == []
    # about.get is the only Drive call made before refusing.
    assert {e.path for e in fake.requests() if e.path.startswith("/drive/")} == {"/drive/v3/about"}


def test_writes_are_refused_outside_the_scope(live, fake_drive_e2e, tmp_path):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"T/in.txt": b"in", "Tx/out.txt": b"out", "top.txt": b"top"})
    small = tmp_path / "s.txt"
    small.write_bytes(b"small")
    fake.clear_log()

    p = _cli(live, "mkdir", "/T/new")  # no --scope at all
    assert p.returncode == 2 and "no --scope" in _json(p)["error"]

    refused = [
        ("--scope", "/T", "mkdir", "/Tx/new"),                 # a prefix of the name is not a parent
        ("--scope", "/T", "put", small, "/top2.txt"),
        ("--scope", "/T", "put", small, "/Tx/s.txt"),
        ("--scope", "/T", "trash", "/Tx/out.txt"),
        ("--scope", "/T", "trash", "--id", ids["Tx/out.txt"]),  # --id cannot bypass the scope
        ("--scope", "/T", "rename", "--id", ids["top.txt"], "x.txt"),
        ("--scope", "/T", "move", "/T/in.txt", "/Tx"),          # destination outside
        ("--scope", "/T", "move", "/Tx/out.txt", "/T"),         # source outside
        ("--scope", "/T", "trash", "/T"),                       # the scope folder itself
        ("--scope", "/T", "delete-forever", "--yes", "/top.txt"),
        ("--scope", "/T", "update", small, "/top.txt"),
        ("--scope", "/T", "mkdoc", "D", "--type", "doc"),       # in My Drive's root
        ("--scope", "/T", "empty-trash", "--yes"),              # account-wide: needs --scope /
        ("--scope", "/", "empty-trash"),                        # no --yes
        ("--scope", "/T", "delete-forever", "/T/in.txt"),       # no --yes
    ]
    for args in refused:
        p = _cli(live, *args)
        out = _json(p)
        assert p.returncode == 2 and out["refused"], (args, out)
    assert _mutations(fake) == []

    # The same commands work inside the scope.
    p = _cli(live, "--scope", "/T", "put", small, "/T/s.txt")
    assert p.returncode == 0, p.stdout
    assert _json(p)["md5_ok"]


def test_expired_and_rejected_tokens_are_refreshed_from_the_stored_login(live, fake_drive_e2e):
    """The live shell has no YAGDS_* variables: the refresh token and the
    client id/secret come from settings.db alone."""
    fake = fake_drive_e2e
    env = {k: v for k, v in live.env.items() if k not in ("YAGDS_CLIENT_ID", "YAGDS_CLIENT_SECRET")}
    db = SettingsDB(live.yagds_config_dir / "settings.db")
    acc = db.get_account_by_email(ALICE)

    def about():
        p = subprocess.run([sys.executable, str(REMOTE), "--config-dir", str(live.yagds_config_dir),
                            "--account", ALICE, "about"], env=env, cwd=str(live.home), capture_output=True, text=True)
        token = db.get_account(acc.id).extras["access_token"]
        assert token not in p.stdout + p.stderr and acc.extras["refresh_token"] not in p.stdout + p.stderr
        return p

    # The stored access token has expired: refreshed before the first call.
    db.update_account_extras(acc.id, {"token_expiry": 0})
    fake.clear_log()
    p = about()
    assert p.returncode == 0 and _json(p)["email"] == ALICE, p.stdout + p.stderr
    assert len(fake.requests("POST", r"^/token$")) == 1
    assert [e.status for e in fake.requests("GET", r"^/drive/v3/about$")] == [200]

    # settings.db says the token is valid but Drive rejects it: one refresh on the 401.
    fake.oauth.expire_all()
    fake.clear_log()
    p = about()
    assert p.returncode == 0 and _json(p)["email"] == ALICE, p.stdout + p.stderr
    assert len(fake.requests("POST", r"^/token$")) == 1
    assert [e.status for e in fake.requests("GET", r"^/drive/v3/about$")] == [401, 200]


def test_unexpected_errors_still_print_one_json_line(live, tmp_path):
    p = _cli(live, "--scope", "/", "put", tmp_path / "missing.bin", "/x.bin")
    assert p.returncode == 1 and "not a regular file" in _json(p)["error"]
    p = _cli(live, "about", config_dir=tmp_path / "nowhere")
    assert p.returncode == 1 and "settings.db" in _json(p)["error"]
    assert not (tmp_path / "nowhere").exists()  # the config dir is never created


# -- remote.py: every command ---------------------------------------------------------------------


def test_every_write_command_round_trips(live, fake_drive_e2e, tmp_path):
    fake = fake_drive_e2e
    d = _drive(live, scope="/T")
    try:
        assert d.mkdir("/T/sub/deep") == {"id": d.resolve("/T/sub/deep")["id"], "path": "/T/sub/deep", "created": True}
        assert d.mkdir("/T/sub")["created"] is False

        f = tmp_path / "a.txt"
        f.write_bytes(b"alpha")
        os.utime(f, (1_600_000_000.25, 1_600_000_000.25))
        put = d.put(f, "/T/a.txt")
        assert put["upload"] == "multipart" and put["md5_ok"] and put["modifiedTime"] == "2020-09-13T12:26:40.250Z"
        with pytest.raises(R.ToolError, match="exists"):
            d.put(f, "/T/a.txt")

        # Two same-named siblings: both listed, a path to them is ambiguous.
        f2 = tmp_path / "a2.txt"
        f2.write_bytes(b"second alpha")
        dup = d.put(f2, "/T/a.txt", allow_duplicate=True)
        assert dup["id"] != put["id"]
        listed = [e for e in d.tree("/T")["items"] if e["path"] == "a.txt"]
        assert sorted(e["id"] for e in listed) == sorted([put["id"], dup["id"]])
        with pytest.raises(R.ToolError, match="ambiguous"):
            d.resolve("/T/a.txt")

        # update by --id keeps the id.
        f3 = tmp_path / "a3.txt"
        f3.write_bytes(b"alpha v2, longer")
        up = d.update(f3, file_id=dup["id"])
        assert up["id"] == dup["id"] and up["md5_ok"] and up["size"] == len(b"alpha v2, longer")
        with pytest.raises(R.ToolError, match="ambiguous"):
            d.update(f3, "/T/a.txt")

        ren = d.rename(None, dup["id"], "b.txt")
        assert ren["path"] == "/T/b.txt" and ren["old_name"] == "a.txt"
        mv = d.move("/T/b.txt", None, "/T/sub")
        assert mv == {"id": dup["id"], "from": "/T/b.txt", "to": "/T/sub/b.txt"}
        assert d.resolve("/T/sub/b.txt")["id"] == dup["id"]

        tr = d.set_trashed("/T/sub/b.txt", None, True)
        assert tr["trashed"] is True
        assert "sub/b.txt" not in {e["path"] for e in d.tree("/T")["items"]}
        assert d.set_trashed("/T/sub/b.txt", None, False)["trashed"] is False  # found among trashed items
        assert d.resolve("/T/sub/b.txt")["id"] == dup["id"]

        with pytest.raises(R.Refused):
            d.delete_forever("/T/sub/b.txt", None, yes=False)
        assert d.delete_forever("/T/sub/b.txt", None, yes=True)["deleted"]
        assert dup["id"] not in {info["id"] for info in fake.tree(ALICE, include_trashed=True).values()}

        docs = {k: d.mkdoc(f"{k} one", k, "/T") for k in ("doc", "sheet", "slides")}
        assert docs["doc"]["mimeType"] == "application/vnd.google-apps.document"
        assert docs["sheet"]["mimeType"] == "application/vnd.google-apps.spreadsheet"
        assert docs["slides"]["mimeType"] == "application/vnd.google-apps.presentation"

        got = d.download("/T/a.txt", None, tmp_path / "back.txt")
        assert got["md5_ok"] and (tmp_path / "back.txt").read_bytes() == b"alpha"
        assert (tmp_path / "back.txt").stat().st_mtime == pytest.approx(1_600_000_000.25, abs=0.01)
        with pytest.raises(R.ToolError, match="exists"):
            d.download("/T/a.txt", None, tmp_path / "back.txt")
        with pytest.raises(R.ToolError, match="Google-native"):
            d.download("/T/doc one", None, tmp_path / "doc")
    finally:
        d.close()
    assert sorted(_remote_paths(fake)) == sorted([
        "T", "T/a.txt", "T/sub", "T/sub/deep", "T/doc one", "T/sheet one", "T/slides one"])


def test_cli_commands_print_one_json_line(live, fake_drive_e2e, tmp_path):
    fake = fake_drive_e2e
    src = tmp_path / "f.bin"
    src.write_bytes(b"x" * 3000)
    s = ("--scope", "/T")
    steps = [
        (s + ("mkdir", "/T/A"), lambda o: o["created"]),
        (s + ("put", src, "/T/A/f.bin"), lambda o: o["md5_ok"] and o["size"] == 3000),
        (s + ("update", src, "/T/A/f.bin"), lambda o: o["md5_ok"]),
        (s + ("rename", "/T/A/f.bin", "g.bin"), lambda o: o["path"] == "/T/A/g.bin"),
        (s + ("mkdir", "/T/B"), lambda o: o["created"]),
        (s + ("move", "/T/A/g.bin", "/T/B"), lambda o: o["to"] == "/T/B/g.bin"),
        (s + ("trash", "/T/B/g.bin"), lambda o: o["trashed"] is True),
        (s + ("untrash", "/T/B/g.bin"), lambda o: o["trashed"] is False),
        (s + ("mkdoc", "Sheet one", "--type", "sheet", "--parent", "/T"), lambda o: o["path"] == "/T/Sheet one"),
        (("get", "/T/B/g.bin", tmp_path / "out.bin"), lambda o: o["md5_ok"]),
        (("tree", "--root", "/T"), lambda o: [e["path"] for e in o["items"]] == ["A", "B", "B/g.bin", "Sheet one"]),
        (s + ("delete-forever", "--yes", "/T/B/g.bin"), lambda o: o["deleted"]),
    ]
    for args, check in steps:
        p = _cli(live, *args)
        out = _json(p)
        assert p.returncode == 0 and check(out), (args, out, p.stderr)
        assert out["account"] == ALICE
    assert _remote_paths(fake) == ["T", "T/A", "T/B", "T/Sheet one"]


def test_resumable_put_and_update_in_chunks_survive_a_server_error(live, fake_drive_e2e, tmp_path):
    fake = fake_drive_e2e
    big = tmp_path / "big.bin"
    data = os.urandom(5 * 256 * KiB + 1234)  # 5 full chunks and a short one
    big.write_bytes(data)
    seed_remote(fake, ALICE, {"T/": None})
    fake.clear_log()
    rule = fake.add_fault(action="error", preset="serviceUnavailable", method="PUT", path=r"^/upload/", nth=3, times=1)
    p = _cli(live, "--scope", "/T", "--chunk-size", "256K", "--resumable-threshold", "512K", "put", big, "/T/big.bin")
    out = _json(p)
    assert p.returncode == 0, out
    assert out["upload"] == "resumable" and out["md5_ok"] and out["size"] == len(data)
    assert rule.fired == 1
    puts = fake.requests("PUT", r"^/upload/")
    assert len(puts) >= 7  # 6 chunks, the failed one, a status query
    assert sum(1 for e in fake.requests("POST", r"^/upload/") if e.param("uploadType") == "resumable") == 1
    fid = out["id"]

    data2 = os.urandom(3 * 256 * KiB + 7)
    big.write_bytes(data2)
    d = _drive(live, scope="/T", chunk_size=256 * KiB, resumable_threshold=512 * KiB)
    try:
        up = d.update(big, "/T/big.bin")
    finally:
        d.close()
    assert up["id"] == fid and up["upload"] == "resumable" and up["requests"] == 4
    assert up["md5Checksum"] == hashlib.md5(data2).hexdigest()


@pytest.mark.parametrize("force, valid", [(False, False), (True, False), (True, True)])
def test_download_verifies_before_placement(tmp_path, force, valid):
    d = object.__new__(R.Drive)
    d.max_retries = 0
    d.drive_api = ""
    item = {"id": "file", "mimeType": "text/plain", "md5Checksum": hashlib.md5(b"new").hexdigest()}
    d.target = lambda path, fid: (item, None)
    d.request = lambda *args, **kwargs: httpx.Response(200, content=b"new" if valid else b"wrong")
    dst = tmp_path / "file"
    if force:
        dst.write_bytes(b"original")
    if valid:
        assert d.download(None, "file", dst, force=force)["md5_ok"]
        assert dst.read_bytes() == b"new"
    else:
        with pytest.raises(R.ToolError, match="MD5 checksum mismatch"):
            d.download(None, "file", dst, force=force)
        if force:
            assert dst.read_bytes() == b"original"
        else:
            assert not dst.exists()
    assert not list(tmp_path.glob("*.part"))


def test_tree_root_requires_folder_id(tmp_path):
    from scripts.live_test.compare import compare

    d = object.__new__(R.Drive)
    types = {"file": "text/plain", "folder": R.MIME_GOOGLE_FOLDER}
    d.get = lambda fid, fields: {"id": fid, "mimeType": types[fid]}
    d.path_of = lambda fid: (fid,)
    d.list_query = lambda query: []
    with pytest.raises(R.ToolError, match="not a folder: file"):
        d.tree("file", "bfs")
    assert compare(tmp_path, d.tree("folder", "bfs")).equal


def test_tree_pages_through_listings(live, fake_drive_e2e):
    fake = fake_drive_e2e
    spec = {f"P/f{i:02d}.txt": f"{i}".encode() for i in range(9)}
    spec.update({"P/sub/x.txt": b"x", "P/sub/y.txt": b"yy", "Q/z.txt": b"z"})
    seed_remote(fake, ALICE, spec)
    trashed = fake.actor(ALICE).create_file("gone.txt", b"gone", parent=fake.actor(ALICE).mkdirs("P"))
    fake.actor(ALICE).trash(trashed)
    fake.options.files_list_short_pages = True  # pages may be short while nextPageToken is set
    for method in ("flat", "bfs"):
        fake.clear_log()
        d = _drive(live, page_size=3)
        try:
            t = d.tree(None, method)
        finally:
            d.close()
        assert sorted(e["path"] for e in t["items"]) == _remote_paths(fake), method
        assert t["files"] == 12 and t["folders"] == 3 and t["bytes"] == sum(len(v) for v in spec.values())
        lists = fake.requests("GET", r"^/drive/v3/files$")
        assert len(lists) > 6 and all(e.param("pageSize") == "3" for e in lists)
        assert all("trashed = false" in (e.param("q") or "") for e in lists)


def test_retries_rate_limits_and_server_errors_and_caps_qps(live, fake_drive_e2e):
    fake = fake_drive_e2e
    seed_remote(fake, ALICE, {"A/x.txt": b"x"})
    lst = r"^/drive/v3/files$"
    fake.add_fault(action="error", preset="rateLimit429", method="GET", path=lst, nth=1, times=1, retry_after=7)
    fake.add_fault(action="error", preset="userRateLimitExceeded", method="GET", path=lst, nth=1, times=1)
    fake.add_fault(action="error", preset="rateLimitExceeded", method="GET", path=lst, nth=1, times=1)
    fake.add_fault(action="error", preset="backendError", method="GET", path=lst, nth=1, times=1)
    sleeps: list = []
    d = _drive(live, sleeps=sleeps, qps=1000)
    try:
        assert [e["path"] for e in d.tree(None, "bfs")["items"]] == ["A", "A/x.txt"]
        assert max(sleeps) >= 7  # Retry-After honoured
        assert len([s for s in sleeps if s >= 1]) >= 4
        # A 403 that is not a rate limit is not retried.
        fake.add_fault(action="error", preset="insufficientFilePermissions", method="GET", path=lst, nth=1, times=1)
        n = len(fake.requests("GET", lst))
        with pytest.raises(R.HttpError) as ei:
            d.tree(None, "bfs")
        assert ei.value.status == 403 and len(fake.requests("GET", lst)) == n + 1
    finally:
        d.close()

    # --qps: request starts are spaced 1/qps apart.
    sleeps.clear()
    d = _drive(live, sleeps=sleeps, qps=2)
    try:
        for _ in range(5):
            d.get("root", "id")
    finally:
        d.close()
    assert sum(s for s in sleeps) >= 2.0


def test_revisions_and_empty_trash_requests(live, fake_drive_e2e):
    """The fake does not model revisions.list or emptyTrash (501): check
    the requests sent, and the answer parsing with a mock transport."""
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"T/r.txt": b"r"})
    fake.clear_log()
    p = _cli(live, "revisions", "/T/r.txt")
    out = _json(p)
    assert p.returncode == 1 and "501" in out["error"]
    rev = fake.requests("GET", r"/revisions$")
    assert len(rev) == 1 and rev[0].path == f"/drive/v3/files/{ids['T/r.txt']}/revisions"  # 501 is not retried
    assert "keepForever" in rev[0].param("fields")

    p = _cli(live, "--scope", "/", "empty-trash", "--yes")
    assert p.returncode == 1 and "501" in _json(p)["error"]
    assert [e.method for e in fake.requests(path=r"^/drive/v3/files/trash$")] == ["DELETE"]
    assert not fake.internal_errors

    # Parsing, with paging, against a canned Drive.
    pages = {
        None: {"revisions": [{"id": "1", "modifiedTime": "2024-01-01T00:00:00.000Z", "size": "1",
                              "md5Checksum": "a", "keepForever": False, "extra": 1}], "nextPageToken": "p2"},
        "p2": {"revisions": [{"id": "2", "modifiedTime": "2024-01-02T00:00:00.000Z", "size": "2",
                              "md5Checksum": "b", "keepForever": True}]},
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/about"):
            return httpx.Response(200, json={"user": {"emailAddress": ALICE}, "storageQuota": {}})
        if path.endswith("/files/FID"):
            return httpx.Response(200, json={"id": "FID", "name": "r.txt", "parents": ["ROOT"], "mimeType": "text/plain"})
        if path.endswith("/files/ROOT") or path.endswith("/files/root"):
            return httpx.Response(200, json={"id": "ROOT", "name": "My Drive"})
        if path.endswith("/files/FID/revisions"):
            return httpx.Response(200, json=pages[request.url.params.get("pageToken")])
        return httpx.Response(404, json={"error": {"code": 404, "message": "nope", "errors": [{"reason": "notFound"}]}})

    d = _drive(live, transport=httpx.MockTransport(handler))
    try:
        out = d.revisions(None, "FID")
    finally:
        d.close()
    assert [r["id"] for r in out["revisions"]] == ["1", "2"]
    assert out["revisions"][1] == {"id": "2", "modifiedTime": "2024-01-02T00:00:00.000Z", "size": "2",
                                   "md5Checksum": "b", "keepForever": True}


# -- compare.py after a real daemon sync -----------------------------------------------------------


def _compare(env, *extra, base=None, account=ALICE):
    return subprocess.run([sys.executable, str(COMPARE), "--config-dir", str(env.yagds_config_dir),
                           "--account", account, "--base", str(base or env.sync_root), *extra],
                          env=env.env, cwd=str(env.home), capture_output=True, text=True, timeout=120)


def test_compare_equal_then_unequal_after_a_daemon_sync(live, fake_drive_e2e, daemon):
    fake, root = fake_drive_e2e, live.sync_root
    a = fake.actor(ALICE)
    ids = seed_remote(fake, ALICE, {"T/a.txt": b"aaaa", "T/sub/b.bin": b"b" * 3000, "T/top.txt": b"top", "E/": None})
    t = a.mkdirs("T")
    doc = a.create_google_doc("Doc one", "text", parent=t)
    dups = {a.create_file("dup.txt", b"first dup", parent=t): b"first dup",
            a.create_file("dup.txt", b"second dup, longer", parent=t): b"second dup, longer"}
    d1, d2 = a.create_folder("D", parent=t), a.create_folder("D", parent=t)
    a.create_file("in1.txt", b"1", parent=d1)
    a.create_file("in2.txt", b"2", parent=d2)
    excluded = a.create_file("skip.tmp", b"excluded by yagds", parent=t)
    from tests.e2e.helpers import write_config
    write_config(live.yagds_config_dir, folders={"T": root / "T", "E": root / "E"})
    (root / "T").mkdir(parents=True, exist_ok=True)
    (root / "E").mkdir(parents=True, exist_ok=True)
    daemon.start()
    wait_until(lambda: (root / "T" / "Doc one.gddoc").is_file(), timeout=30)

    def synced():  # the e2e helper's view: blobs and folders, duplicates as multisets
        local = snapshot_local(root, ignore=("T/Doc one.gddoc",))
        remote = snapshot_remote(fake, ALICE)
        remote.pop("T/skip.tmp")
        holder["diff"] = compare_trees_dup(local, remote)
        return holder["diff"].empty

    holder: dict = {}
    try:
        wait_until(synced, timeout=30)
    except AssertionError:
        raise AssertionError(f"no convergence:\n{holder.get('diff')}") from None
    daemon.wait_idle(ALICE)
    assert "dup (2).txt" in os.listdir(root / "T") and "D (2)" in os.listdir(root / "T")

    p = _compare(live, "--json")
    rep = _json(p)
    assert p.returncode == 0 and rep["equal"], rep
    assert rep["google"] == [{"path": "T/Doc one", "id": doc, "local": "T/Doc one.gddoc", "status": "ok"}]
    groups = {g["path"]: g for g in rep["same_names"]}
    assert set(groups) == {"T/dup.txt", "T/D"}
    for item in groups["T/dup.txt"]["items"]:  # each id mapped to the local copy holding its content
        assert (root / item["local"]).read_bytes() == dups[item["id"]]
    assert sorted(i["local"] for i in groups["T/D"]["items"]) == ["T/D", "T/D (2)"]
    assert not (root / "T" / "skip.tmp").exists()
    assert rep["remote_excluded"] == [{"path": "T/skip.tmp", "id": excluded}]
    c = rep["counts"]
    link_size = (root / "T" / "Doc one.gddoc").stat().st_size
    assert c["remote_google"] == 1 and c["remote_excluded"] == 1
    assert c["local_files"] - c["remote_google"] == c["remote_files"] - c["remote_excluded"]
    assert c["local_bytes"] - link_size == c["remote_bytes"] - len(b"excluded by yagds")
    text = _compare(live)
    assert text.returncode == 0 and "EQUAL" in text.stdout and "same-named siblings (2)" in text.stdout

    # Unequal: change the local side while the daemon is stopped.
    daemon.stop()
    (root / "T" / "a.txt").write_bytes(b"AAAA")                       # same size, other md5
    (root / "T" / "sub" / "b.bin").unlink()                           # only remote
    (root / "T" / "local-only.txt").write_bytes(b"new")               # only local
    (root / "T" / ".~x-abcdef.yagdsdl").write_bytes(b"partial")      # yagds temp: skipped
    (root / "T" / "skip.tmp").write_bytes(b"unrelated local temp file")
    link = root / "T" / "Doc one.gddoc"
    link.write_text(link.read_text().replace(doc, "someOtherId"))
    p = _compare(live, "--json")
    rep = _json(p)
    assert p.returncode == 1 and not rep["equal"]
    assert [e["path"] for e in rep["only_local"]] == ["T/local-only.txt"]
    assert [(e["path"], e["id"]) for e in rep["only_remote"]] == [("T/sub/b.bin", ids["T/sub/b.bin"])]
    reasons = {e["path"]: e["reason"] for e in rep["differing"]}
    assert reasons == {"T/a.txt": "content", "T/Doc one": "Google file: link holds another id"}
    assert [e["path"] for e in rep["remote_excluded"]] == ["T/skip.tmp"]
    assert rep["counts"]["local_skipped"] == 1 and rep["counts"]["local_excluded"] == 1
    text = _compare(live)
    assert text.returncode == 1 and "DIFFERENT" in text.stdout and "only remote (1):" in text.stdout

    # Wrong account: refused before anything is listed.
    p = _compare(live, "--json", account=BOB)
    assert p.returncode == 2 and "error" in _json(p)


def test_compare_maps_duplicates_under_a_remote_root(live, fake_drive_e2e, tmp_path):
    """--remote-root and duplicate matching without a daemon: a local tree
    laid out the way yagds names things."""
    fake = fake_drive_e2e
    a = fake.actor(ALICE)
    top = a.mkdirs("Top/inner")
    a.create_file("x.txt", b"one", parent=top)
    a.create_file("x.txt", b"two!", parent=top)
    a.create_file("x (2).txt", b"a real name", parent=top)  # a real Drive name that looks like a counter
    base = tmp_path / "base"
    base.mkdir()
    (base / "x.txt").write_bytes(b"two!")
    (base / "x (3).txt").write_bytes(b"one")
    (base / "x (2).txt").write_bytes(b"a real name")
    p = _compare(live, "--remote-root", "/Top/inner", "--json", base=base)
    rep = _json(p)
    assert p.returncode == 0 and rep["equal"], rep
    (group,) = rep["same_names"]
    assert sorted(i["local"] for i in group["items"]) == ["x (3).txt", "x.txt"]
    (base / "x (3).txt").write_bytes(b"uno")  # same size, other content: still mapped, but differing
    rep = _json(_compare(live, "--remote-root", "/Top/inner", "--json", base=base))
    assert [e["local"] for e in rep["differing"]] == ["x (3).txt"]


# -- workload.py -----------------------------------------------------------------------------------


def _wl(*args):
    env = {k: v for k, v in os.environ.items() if not k.startswith("YAGDS_")}
    return subprocess.run([sys.executable, str(WORKLOAD), *[str(a) for a in args]], env=env,
                          cwd=str(REPO), capture_output=True, text=True, timeout=120)


def _snap(d):
    return snapshot_local(d, with_mtime=False, ignore_globs=())


def _all_paths(top):
    return sorted(str(p.relative_to(top)) for p in Path(top).rglob("*"))


@pytest.mark.parametrize("limit", [0, 1, 63, 64])
def test_workload_tree_small_limits(tmp_path, limit):
    p = _wl("tree", "--dir", tmp_path, "--files", 40, "--max-size", limit)
    assert p.returncode == 0, p.stdout + p.stderr
    sizes = [f.stat().st_size for f in tmp_path.rglob("*") if f.is_file()]
    assert len(sizes) == 40
    assert max(sizes) <= limit


def test_workload_tree_negative_limit(tmp_path):
    p = _wl("tree", "--dir", tmp_path, "--files", 1, "--max-size", -1)
    assert p.returncode == 1
    assert "--max-size must be nonnegative" in json.loads(p.stdout)["error"]


def test_workload_tree_is_deterministic_varied_and_contained(tmp_path):
    from yagds.core.config import is_excluded_file

    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_bytes(b"keep")
    for name in ("a", "b"):
        p = _wl("tree", "--dir", tmp_path / name / "w", "--files", 300, "--depth", 3, "--seed", 7)
        assert p.returncode == 0, p.stdout + p.stderr
        assert _json(p)["files"] == 300
    sa, sb = _snap(tmp_path / "a" / "w"), _snap(tmp_path / "b" / "w")
    assert sa == sb
    files = [k for k, v in sa.items() if v["type"] == "file"]
    assert len(files) == 300 and len([k for k, v in sa.items() if v["type"] == "folder"]) > 5
    names = [k.rsplit("/", 1)[-1] for k in sa]
    assert any(" " in n for n in names) and any(not n.isascii() for n in names)
    assert any(set(n) & set(':?*<>|"') for n in names) and any(n.startswith(".") for n in names)
    assert any(len(n.encode()) > 150 for n in names) and all(len(n.encode()) <= 250 for n in names)
    assert not [n for n in names if is_excluded_file(n)]
    assert max(k.count("/") for k in sa) <= 3
    assert _wl("tree", "--dir", tmp_path / "c", "--files", 300, "--seed", 8).returncode == 0
    assert _snap(tmp_path / "c") != sa
    assert _all_paths(outside) == ["keep.txt"] and (outside / "keep.txt").read_bytes() == b"keep"
    assert sorted(os.listdir(tmp_path)) == ["a", "b", "c", "outside"]


def test_workload_big_and_edit(tmp_path):
    d = tmp_path / "d"
    d.mkdir()
    size = 5 * 1024 * 1024 + 3
    out = [_json(_wl("big", "--file", d / f"big{i}.bin", "--size", size, "--seed", 3)) for i in (1, 2)]
    assert out[0]["md5"] == out[1]["md5"] and out[0]["size"] == size
    st = (d / "big1.bin").stat()
    assert st.st_size == size and st.st_blocks * 512 >= size  # not sparse
    assert hashlib.md5((d / "big1.bin").read_bytes()).hexdigest() == out[0]["md5"]
    assert sorted(os.listdir(d)) == ["big1.bin", "big2.bin"]  # no temp left behind
    assert _wl("big", "--file", d / "big1.bin", "--size", 10).returncode == 1  # exists, no --force
    assert _json(_wl("big", "--file", d / "s.bin", "--size", "1K"))["size"] == 1024

    f = d / "e.bin"
    f.write_bytes(b"0123456789" * 100)
    before = f.read_bytes()
    r = _json(_wl("edit", "--file", f, "--mode", "overwrite-same-size", "--seed", 1))
    assert r["size"] == 1000 and f.read_bytes() != before
    assert _json(_wl("edit", "--file", f, "--mode", "append", "--bytes", 24))["size"] == 1024
    assert _json(_wl("edit", "--file", f, "--mode", "truncate"))["size"] == 512
    ino = f.stat().st_ino
    r = _json(_wl("edit", "--file", f, "--mode", "rewrite", "--bytes", 77))
    assert r["size"] == 77 and f.stat().st_ino != ino  # a new file renamed over the old one
    assert sorted(os.listdir(d)) == ["big1.bin", "big2.bin", "e.bin", "s.bin"]


def test_workload_churn_is_replayable_and_never_leaves_its_dir(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "victim.txt").write_bytes(b"victim")
    runs = []
    for name in ("a", "b", "c"):
        w = tmp_path / name
        assert _wl("tree", "--dir", w, "--files", 40, "--depth", 2, "--seed", 1).returncode == 0
        os.symlink(outside, w / "escape")                       # symlinks out of the sandbox
        os.symlink(outside / "victim.txt", w / "victim-link.txt")
        runs.append(w)
    logs = []
    for w in runs[:2]:
        p = _wl("churn", "--dir", w, "--ops", 250, "--seed", 9)
        assert p.returncode == 0, p.stdout[-2000:] + p.stderr
        logs.append(p.stdout)
    assert logs[0] == logs[1]
    recs = [json.loads(ln) for ln in logs[0].splitlines()]
    assert len(recs) == 250 and [r["i"] for r in recs] == list(range(250))
    assert {r["op"] for r in recs} >= {"create", "edit", "rename", "move", "delete", "folder_rename", "replace"}
    assert _snap(runs[0]) == _snap(runs[1])

    log = tmp_path / "churn.log"
    log.write_text(logs[0])
    p = _wl("replay", "--dir", runs[2], "--log", log)
    assert p.returncode == 0, p.stdout[-2000:] + p.stderr
    assert _snap(runs[2]) == _snap(runs[0])

    assert _all_paths(outside) == ["victim.txt"] and (outside / "victim.txt").read_bytes() == b"victim"
    for w in runs:  # the symlinks themselves were left alone
        assert os.readlink(w / "escape") == str(outside)
    assert _wl("big", "--file", runs[0] / "escape" / "x.bin", "--size", 10).returncode == 1
    assert _wl("edit", "--file", runs[0] / "victim-link.txt", "--mode", "append").returncode == 1
    assert _wl("tree", "--dir", runs[0] / "escape", "--files", 3).returncode == 1
    assert _all_paths(outside) == ["victim.txt"] and (outside / "victim.txt").read_bytes() == b"victim"


def test_workload_sandbox_refuses_escapes(tmp_path):
    from scripts.live_test.workload import Sandbox, Unsafe

    (tmp_path / "w").mkdir()
    os.symlink(tmp_path, tmp_path / "w" / "up")
    sb = Sandbox(tmp_path / "w")
    for bad in ("../x", "a/../../x", "up/x", "", "/"):
        with pytest.raises(Unsafe):
            sb.path(bad)
    assert sb.path("a/b") == (tmp_path / "w" / "a" / "b").resolve()
