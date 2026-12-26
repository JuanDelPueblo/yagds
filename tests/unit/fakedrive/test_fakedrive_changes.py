"""changes.getStartPageToken / changes.list semantics of the fake Drive,
driven over HTTP with a raw client and mutated through the remote actor."""

from __future__ import annotations

import httpx
import pytest

from tests.conftest import ALICE, BOB

ALL = {"supportsAllDrives": "true", "includeItemsFromAllDrives": "true"}
FIELDS = "nextPageToken,newStartPageToken,changes(changeType,removed,fileId,driveId,time,file(id,name,trashed,parents,md5Checksum),drive(id,name))"


def client(fake, email=ALICE):
    return httpx.Client(base_url=fake.base_url, headers={"Authorization": f"Bearer {fake.token_for(email)}"}, timeout=10)


def start(c, **params):
    r = c.get("/drive/v3/changes/startPageToken", params=params)
    assert r.status_code == 200, r.text
    return r.json()["startPageToken"]


def drain(c, token, **params):
    """Follow nextPageToken to the end; return (changes, newStartPageToken)."""
    out = []
    while True:
        q = {"pageToken": token, "fields": FIELDS}
        q.update(params)
        r = c.get("/drive/v3/changes", params=q)
        assert r.status_code == 200, r.text
        body = r.json()
        out += body["changes"]
        if "nextPageToken" in body:
            assert "newStartPageToken" not in body
            token = body["nextPageToken"]
            continue
        assert "newStartPageToken" in body
        return out, body["newStartPageToken"]


def test_start_token_and_empty_list(fake_drive):
    with client(fake_drive) as c:
        t = start(c)
        changes, nxt = drain(c, t)
        assert changes == [] and nxt == t
        r = c.get("/drive/v3/changes")
        assert r.status_code == 400  # pageToken is required


def test_lifecycle_of_a_file(fake_drive):
    a = fake_drive.actor(ALICE)
    with client(fake_drive) as c:
        t = start(c)
        fid = a.create_file("a.txt", b"1")
        changes, t2 = drain(c, t)
        assert [(x["fileId"], x["removed"]) for x in changes] == [(fid, False)]
        assert changes[0]["file"]["name"] == "a.txt" and changes[0]["changeType"] == "file"
        a.rename(fid, "b.txt")
        a.modify(fid, b"22")
        changes, t3 = drain(c, t2)
        # one entry per file, showing its current state
        assert len(changes) == 1 and changes[0]["file"]["name"] == "b.txt"
        a.trash(fid)
        changes, t4 = drain(c, t3)
        assert changes[0]["removed"] is False and changes[0]["file"]["trashed"] is True
        a.delete(fid)
        changes, t5 = drain(c, t4)
        assert changes == [{"changeType": "file", "removed": True, "fileId": fid, "time": changes[0]["time"]}]
        assert int(t5) > int(t4)


def test_change_ordering_follows_latest_change(fake_drive):
    a = fake_drive.actor(ALICE)
    with client(fake_drive) as c:
        t = start(c)
        f1 = a.create_file("1", b"")
        f2 = a.create_file("2", b"")
        a.rename(f1, "1b")
        changes, _ = drain(c, t)
        assert [x["fileId"] for x in changes] == [f2, f1]


def test_paging_next_vs_new_start_token(fake_drive):
    a = fake_drive.actor(ALICE)
    with client(fake_drive) as c:
        t = start(c)
        ids = [a.create_file(f"f{i}", b"") for i in range(5)]
        r = c.get("/drive/v3/changes", params={"pageToken": t, "pageSize": "2"}).json()
        assert len(r["changes"]) == 2 and "nextPageToken" in r and "newStartPageToken" not in r
        changes, _ = drain(c, t, pageSize="2")
        assert [x["fileId"] for x in changes] == ids


def test_invalid_page_tokens(fake_drive):
    with client(fake_drive) as c:
        t = start(c)
        assert c.get("/drive/v3/changes", params={"pageToken": "abc"}).status_code == 400
        assert c.get("/drive/v3/changes", params={"pageToken": str(int(t) + 50)}).status_code == 400
        assert c.get("/drive/v3/changes", params={"pageToken": "0"}).status_code == 400


def test_folder_trash_and_descendants_default_and_knob(fake_drive):
    a = fake_drive.actor(ALICE)
    d = a.create_folder("d")
    child = a.create_file("c", b"", parent=d)
    with client(fake_drive) as c:
        t = start(c)
        a.trash(d)
        changes, t2 = drain(c, t)
        assert [x["fileId"] for x in changes] == [d]  # default: no descendant entries
        fake_drive.options.descendant_changes_on_trash = True
        a.untrash(d)
        changes, _ = drain(c, t2)
        assert {x["fileId"] for x in changes} == {d, child}
        assert all(x["file"]["trashed"] is False for x in changes)


def test_folder_move_descendants_knob(fake_drive):
    a = fake_drive.actor(ALICE)
    d = a.create_folder("d")
    dest = a.create_folder("dest")
    child = a.create_file("c", b"", parent=d)
    with client(fake_drive) as c:
        t = start(c)
        a.move(d, dest)
        changes, t2 = drain(c, t)
        assert [x["fileId"] for x in changes] == [d]
        assert changes[0]["file"]["parents"] == [dest]
        fake_drive.options.descendant_changes_on_move = True
        a.move(d, fake_drive.root_id(ALICE))
        changes, _ = drain(c, t2)
        assert {x["fileId"] for x in changes} == {d, child}


def test_folder_delete_descendants_knob(fake_drive):
    a = fake_drive.actor(ALICE)
    d = a.create_folder("d")
    child = a.create_file("c", b"", parent=d)
    with client(fake_drive) as c:
        t = start(c)
        fake_drive.options.descendant_changes_on_delete = True
        a.delete(d)
        changes, _ = drain(c, t)
        assert {(x["fileId"], x["removed"]) for x in changes} == {(d, True), (child, True)}


def test_losing_access_is_a_removal_and_gaining_access_appears(fake_drive):
    fake_drive.add_user(BOB)
    b = fake_drive.actor(BOB)
    fid = b.create_file("shared.txt", b"x")
    private = b.create_file("private.txt", b"x")
    with client(fake_drive) as c:
        t = start(c)
        b.share(fid, ALICE, "reader")
        b.modify(private, b"y")  # alice never sees this one
        changes, t2 = drain(c, t)
        assert [(x["fileId"], x["removed"]) for x in changes] == [(fid, False)]
        assert "parents" not in changes[0]["file"]
        b.unshare(fid, ALICE)
        changes, t3 = drain(c, t2)
        assert [(x["fileId"], x["removed"]) for x in changes] == [(fid, True)]
        assert "file" not in changes[0]
        changes, _ = drain(c, t2, includeRemoved="false")
        assert changes == []


def test_restrict_to_my_drive_and_corpus_removals(fake_drive):
    fake_drive.add_user(BOB)
    b = fake_drive.actor(BOB)
    fid = b.create_file("shared.txt", b"x")
    with client(fake_drive) as c:
        t = start(c)
        b.share(fid, ALICE, "reader")
        changes, _ = drain(c, t, restrictToMyDrive="true")
        assert changes == [{"changeType": "file", "removed": True, "fileId": fid, "time": changes[0]["time"]}]
        changes, _ = drain(c, t, restrictToMyDrive="true", includeCorpusRemovals="true")
        assert changes[0]["removed"] is True and changes[0]["file"]["id"] == fid


def test_shared_drive_changes_need_flags_and_use_their_own_token_space(fake_drive):
    a = fake_drive.actor(ALICE)
    did = fake_drive.add_shared_drive("Team", ALICE)
    with client(fake_drive) as c:
        t_user = start(c)
        t_drive = start(c, driveId=did, supportsAllDrives="true")
        assert abs(int(t_drive) - int(t_user)) > 1000
        fid = a.create_file("in-drive", b"1", parent=did)
        # shared drive file changes never reach the user feed by default,
        # with or without the flags; only the drive's own feed has them
        changes, _ = drain(c, t_user)
        assert changes == []
        changes, _ = drain(c, t_user, **ALL)
        assert changes == []
        changes, _ = drain(c, t_drive, driveId=did, **ALL)
        assert [(x["fileId"], x["driveId"], x["removed"]) for x in changes] == [(fid, did, False)]
        # tokens from the other space are rejected
        r = c.get("/drive/v3/changes", params={"pageToken": t_user, "driveId": did, **ALL})
        assert r.status_code == 400
        r = c.get("/drive/v3/changes", params={"pageToken": t_drive, **ALL})
        assert r.status_code == 400
        # driveId without supportsAllDrives
        r = c.get("/drive/v3/changes/startPageToken", params={"driveId": did})
        assert r.status_code == 400


def test_drive_changes(fake_drive):
    fake_drive.add_user(BOB)
    did = fake_drive.add_shared_drive("Team", ALICE)
    a = fake_drive.actor(ALICE)
    with client(fake_drive, BOB) as c:
        t = start(c)
        a.add_drive_member(did, BOB, "reader")
        changes, t2 = drain(c, t, **ALL)
        assert [(x["changeType"], x["driveId"], x["removed"]) for x in changes] == [("drive", did, False)]
        assert changes[0]["drive"]["name"] == "Team"
        a.rename_drive(did, "Renamed")
        changes, t3 = drain(c, t2, **ALL)
        assert changes[0]["drive"]["name"] == "Renamed"
        a.remove_drive_member(did, BOB)
        changes, _ = drain(c, t3, **ALL)
        assert [(x["changeType"], x["removed"]) for x in changes] == [("drive", True)]
        assert "drive" not in changes[0]


def test_false_removed_fault_for_shared_drive_item(fake_drive):
    a = fake_drive.actor(ALICE)
    did = fake_drive.add_shared_drive("Team", ALICE)
    with client(fake_drive) as c:
        t = start(c, driveId=did, supportsAllDrives="true")
        fid = a.create_file("still-here", b"1", parent=did)
        fake_drive.add_fault(action="false_removed", file_id=fid)
        changes, _ = drain(c, t, driveId=did, **ALL)
        assert changes[0]["fileId"] == fid and changes[0]["removed"] is True
        r = c.get(f"/drive/v3/files/{fid}", params={"supportsAllDrives": "true", "fields": "trashed"})
        assert r.status_code == 200 and r.json() == {"trashed": False}
        # the rule fired once; the next read is truthful
        changes, _ = drain(c, t, driveId=did, **ALL)
        assert changes[0]["removed"] is False


@pytest.mark.parametrize("omit_file", [False, True])
def test_false_removed_with_corpus_removals(fake_drive, omit_file):
    """A client may send includeCorpusRemovals=true. By default the false
    entry still carries `file` (trashed=false); with omit_file it does not, so
    only a verifying files.get tells the client the item is still there. The
    request log tags the changes.list call with the rule."""
    a = fake_drive.actor(ALICE)
    did = fake_drive.add_shared_drive("Team", ALICE)
    with client(fake_drive) as c:
        t = start(c, driveId=did, supportsAllDrives="true")
        fid = a.create_file("still-here", b"1", parent=did)
        rule = fake_drive.add_fault(action="false_removed", file_id=fid, omit_file=omit_file)
        changes, _ = drain(c, t, driveId=did, includeCorpusRemovals="true", **ALL)
        assert changes[0]["fileId"] == fid and changes[0]["removed"] is True
        if omit_file:
            assert "file" not in changes[0]
        else:
            assert changes[0]["file"]["trashed"] is False
        tagged = [e for e in fake_drive.requests() if e.path == "/drive/v3/changes"]
        assert tagged[-1].fault == f"{rule.id}:false_removed"


@pytest.mark.parametrize("bad", [{"includeItemsFromAllDrives": "true"}, {"spaces": "photos"}, {"pageSize": "0"}])
def test_changes_parameter_validation(fake_drive, bad):
    with client(fake_drive) as c:
        t = start(c)
        r = c.get("/drive/v3/changes", params={"pageToken": t, **bad})
        assert r.status_code == 400


def test_default_change_fields(fake_drive):
    a = fake_drive.actor(ALICE)
    with client(fake_drive) as c:
        t = start(c)
        a.create_file("x", b"")
        body = c.get("/drive/v3/changes", params={"pageToken": t}).json()
        assert set(body) == {"kind", "newStartPageToken", "changes"}
        ch = body["changes"][0]
        assert set(ch) == {"kind", "changeType", "time", "removed", "fileId", "file"}
        assert set(ch["file"]) == {"kind", "id", "name", "mimeType"}


def test_shared_drive_file_changes_in_user_feed_option(fake_drive):
    """Default: a rename inside a shared drive is only in the drive's feed.
    With the option on, it is in the user feed too (when both flags are
    set), so the client sees the same change through two feeds."""
    a = fake_drive.actor(ALICE)
    did = fake_drive.add_shared_drive("SD", ALICE)
    fid = a.create_file("s", b"s", parent=did)
    with client(fake_drive) as c:
        t = start(c)
        td = start(c, driveId=did, supportsAllDrives="true")
        a.rename(fid, "s2")
        changes, _ = drain(c, t, **ALL)
        assert changes == []
        changes, _ = drain(c, td, driveId=did, **ALL)
        assert [(x["fileId"], x["file"]["name"]) for x in changes] == [(fid, "s2")]
        fake_drive.options.shared_drive_file_changes_in_user_feed = True
        changes, _ = drain(c, t, **ALL)
        assert [(x["fileId"], x["driveId"], x["file"]["name"]) for x in changes] == [(fid, did, "s2")]
        # still never without the flags
        assert drain(c, t)[0] == []
        changes, _ = drain(c, td, driveId=did, **ALL)
        assert [x["fileId"] for x in changes] == [fid]


CR = "changeType,removed,fileId,driveId,file(id,driveId,parents)"


def _changes(c, token, **params):
    q = {"pageToken": token, "fields": f"nextPageToken,newStartPageToken,changes({CR})"}
    q.update(params)
    r = c.get("/drive/v3/changes", params=q)
    assert r.status_code == 200, r.text
    assert "nextPageToken" not in r.json()
    return r.json()["changes"]


@pytest.mark.parametrize("token_age", ["before_create", "after_create"])
def test_move_out_of_shared_drive_is_a_removal_in_the_drive_feed(fake_drive, token_age):
    a = fake_drive.actor(ALICE)
    root = fake_drive.root_id(ALICE)
    did = fake_drive.add_shared_drive("SD", ALICE)
    with client(fake_drive) as c:
        t_drive = start(c, driveId=did, supportsAllDrives="true")
        t_user = start(c)
        fid = a.create_file("x", b"x", parent=did)
        if token_age == "after_create":
            t_drive = start(c, driveId=did, supportsAllDrives="true")
            t_user = start(c)
        r = c.patch(f"/drive/v3/files/{fid}", params={"addParents": "root", "removeParents": did,
                                                       "supportsAllDrives": "true"})
        assert r.status_code == 200, r.text
        drive_feed = dict(driveId=did, supportsAllDrives="true", includeItemsFromAllDrives="true")
        ch = _changes(c, t_drive, **drive_feed)
        assert ch == [{"changeType": "file", "removed": True, "fileId": fid, "driveId": did}]
        ch = _changes(c, t_drive, includeCorpusRemovals="true", **drive_feed)
        assert ch[0]["removed"] is True and ch[0]["file"] == {"id": fid, "parents": [root]}
        # the destination (user feed, no flags needed) reports it present
        ch = _changes(c, t_user)
        assert ch == [{"changeType": "file", "removed": False, "fileId": fid,
                       "file": {"id": fid, "parents": [root]}}]


@pytest.mark.parametrize("token_age", ["before_create", "after_create"])
def test_move_into_shared_drive_is_a_removal_in_the_user_feed(fake_drive, token_age):
    a = fake_drive.actor(ALICE)
    did = fake_drive.add_shared_drive("SD", ALICE)
    with client(fake_drive) as c:
        t_user = start(c)
        t_drive = start(c, driveId=did, supportsAllDrives="true")
        fid = a.create_file("x", b"x")
        if token_age == "after_create":
            t_user = start(c)
            t_drive = start(c, driveId=did, supportsAllDrives="true")
        r = c.patch(f"/drive/v3/files/{fid}", params={"addParents": did, "removeParents": "root",
                                                       "supportsAllDrives": "true"})
        assert r.status_code == 200, r.text
        assert c.get(f"/drive/v3/files/{fid}").status_code == 404
        ch = _changes(c, t_user)
        assert ch == [{"changeType": "file", "removed": True, "fileId": fid}]
        # a client that does not support shared drives gets no file attached
        assert "file" not in _changes(c, t_user, includeCorpusRemovals="true")[0]
        ch = _changes(c, t_user, includeCorpusRemovals="true", **ALL)
        assert ch[0]["removed"] is True
        assert ch[0]["file"] == {"id": fid, "driveId": did, "parents": [did]}
        ch = _changes(c, t_drive, driveId=did, **ALL)
        assert ch == [{"changeType": "file", "removed": False, "fileId": fid, "driveId": did,
                       "file": {"id": fid, "driveId": did, "parents": [did]}}]


def test_move_between_shared_drives_reaches_both_drive_feeds(fake_drive):
    a = fake_drive.actor(ALICE)
    d1 = fake_drive.add_shared_drive("one", ALICE)
    d2 = fake_drive.add_shared_drive("two", ALICE)
    folder = a.create_folder("f", parent=d1)
    child = a.create_file("c", b"c", parent=folder)
    with client(fake_drive) as c:
        t1 = start(c, driveId=d1, supportsAllDrives="true")
        t2 = start(c, driveId=d2, supportsAllDrives="true")
        a.move(folder, d2)
        ch = _changes(c, t1, driveId=d1, **ALL)
        assert {(x["fileId"], x["removed"]) for x in ch} == {(folder, True), (child, True)}
        ch = _changes(c, t2, driveId=d2, **ALL)
        assert {(x["fileId"], x["removed"]) for x in ch} == {(folder, False), (child, False)}


def test_filtered_entries_use_up_the_page(fake_drive):
    """A page can hold fewer than pageSize entries (even none) and still
    carry a nextPageToken."""
    fake_drive.add_user(BOB)
    b = fake_drive.actor(BOB)
    f1 = b.create_file("1", b"")
    f2 = b.create_file("2", b"")
    live = fake_drive.actor(ALICE).create_file("live", b"")
    b.share(f1, ALICE, "reader")
    b.share(f2, ALICE, "reader")
    with client(fake_drive) as c:
        t = start(c)
        b.unshare(f1, ALICE)
        b.unshare(f2, ALICE)
        fake_drive.actor(ALICE).rename(live, "live2")
        r = c.get("/drive/v3/changes", params={"pageToken": t, "pageSize": "1", "includeRemoved": "false"}).json()
        assert r["changes"] == [] and "nextPageToken" in r
        changes, _ = drain(c, t, pageSize="1", includeRemoved="false")
        assert [x["fileId"] for x in changes] == [live]


def test_deleting_a_folder_records_the_orphaned_files_of_others(fake_drive):
    fake_drive.add_user(BOB)
    a = fake_drive.actor(ALICE)
    folder = a.create_folder("shared")
    a.share(folder, BOB, "writer")
    bobs = fake_drive.actor(BOB).create_file("bobs.txt", b"bob", parent=folder)
    with client(fake_drive, BOB) as c:
        t = start(c)
        a.delete(folder)
        changes, _ = drain(c, t)
        got = {x["fileId"]: x for x in changes}
        assert got[folder]["removed"] is True
        assert got[bobs]["removed"] is False and "parents" not in got[bobs]["file"]


def test_non_member_with_direct_share_gets_shared_drive_changes_in_user_feed(fake_drive):
    fake_drive.add_user(BOB)
    a = fake_drive.actor(ALICE)
    did = fake_drive.add_shared_drive("SD", ALICE)
    fid = a.create_file("s", b"s", parent=did)
    with client(fake_drive, BOB) as c:
        t = start(c)
        a.share(fid, BOB, "reader")
        changes, t2 = drain(c, t, **ALL)
        assert [(x["fileId"], x["removed"], x["driveId"]) for x in changes] == [(fid, False, did)]
        assert drain(c, t)[0] == []  # never without the flags
        r = c.get("/drive/v3/changes/startPageToken", params={"driveId": did, "supportsAllDrives": "true"})
        assert r.status_code == 404  # not a member: no drive feed
        a.rename(fid, "s2")
        changes, t3 = drain(c, t2, **ALL)
        assert [(x["fileId"], x["file"]["name"]) for x in changes] == [(fid, "s2")]
        a.unshare(fid, BOB)
        changes, _ = drain(c, t3, **ALL)
        assert [(x["fileId"], x["removed"]) for x in changes] == [(fid, True)]


def test_member_sees_move_out_as_unknown_removal_in_user_feed(fake_drive):
    """A drive member who never had the item in their user feed still gets
    a removal there when it moves out to someone's My Drive."""
    fake_drive.add_user(BOB)
    a = fake_drive.actor(ALICE)
    did = fake_drive.add_shared_drive("SD", ALICE)
    a.add_drive_member(did, BOB, "reader")
    fid = a.create_file("s", b"s", parent=did)
    with client(fake_drive, BOB) as c:
        t = start(c)
        td = start(c, driveId=did, supportsAllDrives="true")
        a.move(fid, "root")
        changes, _ = drain(c, t, **ALL)
        assert [(x["fileId"], x["removed"]) for x in changes] == [(fid, True)]
        changes, _ = drain(c, td, driveId=did, **ALL)
        assert [(x["fileId"], x["removed"]) for x in changes] == [(fid, True)]
