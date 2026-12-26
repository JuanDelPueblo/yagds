"""The `spaces` parameter and the appDataFolder space on the fake Drive,
driven over real HTTP with a raw httpx client (not through yagds)."""

from __future__ import annotations

import httpx
import pytest

from tests.conftest import ALICE
from tests.fakedrive import FOLDER

DRIVE = "https://www.googleapis.com/auth/drive"
APPDATA = "https://www.googleapis.com/auth/drive.appdata"
ALL = {"supportsAllDrives": "true", "includeItemsFromAllDrives": "true"}
TWO_SPACES = "appDataFolder, drive"  # the literal value that asks for both spaces


def client(fake, scopes=(DRIVE,)):
    tok = fake.token_for(ALICE, scopes=scopes)
    return httpx.Client(base_url=fake.base_url, headers={"Authorization": f"Bearer {tok}"}, timeout=10)


def names(r):
    assert r.status_code == 200, r.text
    return sorted(f["name"] for f in r.json()["files"])


def root_listing(c, spaces):
    return c.get("/drive/v3/files", params={
        "q": "trashed=false and 'root' in parents", "spaces": spaces, "fields": "*", **ALL,
    })


@pytest.mark.parametrize("spaces", ["drive", "appDataFolder,drive", TWO_SPACES, " drive ,appDataFolder"])
def test_files_list_spaces_are_split_and_stripped(fake_drive, spaces):
    a = fake_drive.actor(ALICE)
    a.create_folder("dir")
    a.create_file("f.txt", b"x")
    with client(fake_drive, scopes=(DRIVE, APPDATA)) as c:
        assert names(root_listing(c, spaces)) == ["dir", "f.txt"]


def test_files_list_appdata_only_space_is_empty(fake_drive):
    fake_drive.actor(ALICE).create_file("f.txt", b"x")
    with client(fake_drive, scopes=(DRIVE, APPDATA)) as c:
        assert names(root_listing(c, "appDataFolder")) == []
        assert root_listing(c, "drive, photos").status_code == 400


def test_appdata_space_without_appdata_scope_is_403(fake_drive):
    """The appData setup request: a drive-only token gets 403,
    which a client can read as "scope not held"."""
    with client(fake_drive, scopes=(DRIVE,)) as c:
        q = ("trashed=false and 'appDataFolder' in parents and name='App Backup' "
             f"and mimeType='{FOLDER}'")
        r = c.get("/drive/v3/files", params={"q": q, "spaces": TWO_SPACES, **ALL})
        assert r.status_code == 403
        assert r.json()["error"]["errors"][0]["reason"] == "insufficientScopes"
        t = c.get("/drive/v3/changes/startPageToken").json()["startPageToken"]
        r = c.get("/drive/v3/changes", params={"pageToken": t, "spaces": TWO_SPACES})
        assert r.status_code == 403
        # the drive space alone is fine with the drive scope
        assert root_listing(c, "drive").status_code == 200
    # holding drive.appdata, the same request succeeds; appData is empty
    with client(fake_drive, scopes=(DRIVE, APPDATA)) as c:
        r = c.get("/drive/v3/files", params={"q": q, "spaces": TWO_SPACES, **ALL})
        assert names(r) == []
    # with the switch off, a drive-only token is let through
    fake_drive.options.appdata_space_requires_appdata_scope = False
    with client(fake_drive, scopes=(DRIVE,)) as c:
        r = c.get("/drive/v3/files", params={"q": q, "spaces": TWO_SPACES, **ALL})
        assert names(r) == []


def test_changes_list_honours_spaces(fake_drive):
    a = fake_drive.actor(ALICE)
    with client(fake_drive, scopes=(DRIVE, APPDATA)) as c:
        t = c.get("/drive/v3/changes/startPageToken").json()["startPageToken"]
        fid = a.create_file("f.txt", b"x")
        for spaces in ("drive", TWO_SPACES):
            body = c.get("/drive/v3/changes", params={"pageToken": t, "spaces": spaces}).json()
            assert [x["fileId"] for x in body["changes"]] == [fid]
        body = c.get("/drive/v3/changes", params={"pageToken": t, "spaces": "appDataFolder"}).json()
        assert body["changes"] == [] and "newStartPageToken" in body


def assert_501(r):
    assert r.status_code == 501, r.text
    assert r.headers["X-Fakedrive-Not-Implemented"] == "1"


@pytest.mark.parametrize("scopes", [(DRIVE,), (DRIVE, APPDATA)])
def test_appdata_alias_is_marked_unmodelled(fake_drive, scopes):
    a = fake_drive.actor(ALICE)
    fid = a.create_file("f.txt", b"x")
    with client(fake_drive, scopes=scopes) as c:
        assert_501(c.get("/drive/v3/files/appDataFolder"))
        assert_501(c.post("/drive/v3/files", json={"name": "App Backup", "mimeType": FOLDER,
                                                   "parents": ["appDataFolder"]}))
        assert_501(c.patch(f"/drive/v3/files/{fid}", params={"addParents": "appDataFolder"}, json={}))
        r = c.post("/upload/drive/v3/files", params={"uploadType": "resumable"},
                   json={"name": "b", "parents": ["appDataFolder"]})
        assert_501(r)
    # nothing was created or moved
    snap = fake_drive.store.files
    assert not any(f.name in ("App Backup", "b") for f in snap.values())
    assert snap[fid].parents == [fake_drive.store.users[ALICE].root_id]
    assert fake_drive.internal_errors == []


def test_files_list_short_pages_switch(fake_drive):
    """With files_list_short_pages on, a page is short yet carries a
    nextPageToken; only a loop that follows the token sees every item."""
    a = fake_drive.actor(ALICE)
    for i in range(7):
        a.create_file(f"f{i}", b"")
    fake_drive.options.files_list_short_pages = True
    with client(fake_drive) as c:
        seen, token, sizes = [], None, []
        while True:
            params = {"q": "'root' in parents", "pageSize": "4", "fields": "nextPageToken,files(name)"}
            if token:
                params["pageToken"] = token
            body = c.get("/drive/v3/files", params=params).json()
            sizes.append(len(body["files"]))
            seen += [f["name"] for f in body["files"]]
            token = body.get("nextPageToken")
            if not token:
                break
        assert sizes[0] == 2 and len(sizes) == 4
        assert sorted(seen) == [f"f{i}" for i in range(7)]


def test_reference_root_listing_with_drive_only_token(fake_drive):
    """A drive-only token listing root children with
    the two-space value gets 403 by default, and with the switch off gets
    both items (not an empty 200)."""
    a = fake_drive.actor(ALICE)
    a.create_folder("dir")
    a.create_file("f.txt", b"x")
    with client(fake_drive, scopes=(DRIVE,)) as c:
        assert root_listing(c, TWO_SPACES).status_code == 403
        assert names(root_listing(c, "drive")) == ["dir", "f.txt"]
        fake_drive.options.appdata_space_requires_appdata_scope = False
        assert names(root_listing(c, TWO_SPACES)) == ["dir", "f.txt"]


def test_switches_and_omit_file_over_control_api(fake_drive):
    base = fake_drive.base_url
    with httpx.Client(base_url=base, timeout=10) as ctl:
        r = ctl.post("/_control/options", json={"appdata_space_requires_appdata_scope": False,
                                                "files_list_short_pages": True})
        assert r.status_code == 200
        assert fake_drive.options.appdata_space_requires_appdata_scope is False
        assert fake_drive.options.files_list_short_pages is True
        assert ctl.get("/_control/options").json()["files_list_short_pages"] is True
        assert ctl.post("/_control/options", json={"no_such_switch": 1}).status_code == 400
        r = ctl.post("/_control/faults", json={"action": "false_removed", "file_id": "x", "omit_file": True})
        assert r.status_code == 200
        rules = ctl.get("/_control/faults").json()
        assert rules[-1]["omit_file"] is True
