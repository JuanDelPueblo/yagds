"""The fake Drive's files, about and drives endpoints, driven over real HTTP
with a raw httpx client (not through yagds)."""

from __future__ import annotations

import hashlib

import httpx
import pytest

from tests.conftest import ALICE, BOB
from tests.fakedrive import DOC, FOLDER, SHORTCUT


def client(fake, email=ALICE, token=None):
    tok = token or fake.token_for(email)
    return httpx.Client(base_url=fake.base_url, headers={"Authorization": f"Bearer {tok}"}, timeout=10)


def err_reason(r):
    return r.json()["error"]["errors"][0]["reason"]


def mkfolder(c, name, parent=None, **params):
    body = {"name": name, "mimeType": FOLDER}
    if parent:
        body["parents"] = [parent]
    r = c.post("/drive/v3/files", json=body, params=params)
    assert r.status_code == 200, r.text
    return r.json()["id"]


def upload(c, name, data, parent=None, mime="application/octet-stream", **params):
    import json

    meta = {"name": name}
    if parent:
        meta["parents"] = [parent]
    boundary = "fakeBOUNDARY"
    body = (
        f"--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{json.dumps(meta)}\r\n"
        f"--{boundary}\r\nContent-Type: {mime}\r\n\r\n"
    ).encode() + data + f"\r\n--{boundary}--".encode()
    r = c.post(
        "/upload/drive/v3/files",
        params=dict(uploadType="multipart", fields="id,name,md5Checksum,size,mimeType,parents", **params),
        content=body,
        headers={"Content-Type": f"multipart/related; boundary={boundary}"},
    )
    assert r.status_code == 200, r.text
    return r.json()


# -- auth ---------------------------------------------------------------------------


def test_requests_without_token_get_401_login_required(fake_drive):
    r = httpx.get(fake_drive.base_url + "/drive/v3/files")
    assert r.status_code == 401
    assert err_reason(r) == "required"
    assert "WWW-Authenticate" in r.headers


def test_invalid_and_expired_tokens_get_401_auth_error(fake_drive):
    r = httpx.get(fake_drive.base_url + "/drive/v3/files", headers={"Authorization": "Bearer nope"})
    assert r.status_code == 401 and err_reason(r) == "authError"
    tok = fake_drive.token_for(ALICE, expires_in=60)
    with client(fake_drive, token=tok) as c:
        assert c.get("/drive/v3/files").status_code == 200
        fake_drive.clock.advance(61)
        r = c.get("/drive/v3/files")
        assert r.status_code == 401 and err_reason(r) == "authError"


def test_revoked_user_tokens_get_401(fake_drive):
    with client(fake_drive) as c:
        assert c.get("/drive/v3/files").status_code == 200
        fake_drive.oauth.revoke_user(ALICE)
        assert c.get("/drive/v3/files").status_code == 401


def test_readonly_scope_cannot_write(fake_drive):
    tok = fake_drive.token_for(ALICE, scopes=("https://www.googleapis.com/auth/drive.readonly",))
    with client(fake_drive, token=tok) as c:
        assert c.get("/drive/v3/files").status_code == 200
        r = c.post("/drive/v3/files", json={"name": "x"})
        assert r.status_code == 403 and err_reason(r) == "insufficientPermissions"


# -- strictness ------------------------------------------------------------------------


def test_unknown_endpoint_is_html_404(fake_drive):
    with client(fake_drive) as c:
        r = c.get("/drive/v3/nonsense")
        assert r.status_code == 404
        assert r.headers["content-type"].startswith("text/html")


def test_real_but_unmodelled_endpoint_is_501_not_google_shaped(fake_drive):
    with client(fake_drive) as c:
        r = c.get("/drive/v3/files/abc/revisions")
        assert r.status_code == 501
        assert r.headers["X-Fakedrive-Not-Implemented"] == "1"
        assert "error" not in r.json()


def test_unknown_query_parameter_is_400(fake_drive):
    with client(fake_drive) as c:
        r = c.get("/drive/v3/files", params={"pagesize": "10"})  # wrong case
        assert r.status_code == 400 and err_reason(r) == "invalid"
        fake_drive.options.strict_unknown_params = False
        assert c.get("/drive/v3/files", params={"pagesize": "10"}).status_code == 200


def test_bad_boolean_and_int_values_are_400(fake_drive):
    with client(fake_drive) as c:
        assert c.get("/drive/v3/files", params={"supportsAllDrives": "yes"}).status_code == 400
        assert c.get("/drive/v3/files", params={"pageSize": "ten"}).status_code == 400
        assert c.get("/drive/v3/files", params={"pageSize": "0"}).status_code == 400


def test_about_requires_fields(fake_drive):
    with client(fake_drive) as c:
        r = c.get("/drive/v3/about")
        assert r.status_code == 400 and err_reason(r) == "required"
        r = c.get("/drive/v3/about", params={"fields": "user(emailAddress,displayName),storageQuota"})
        assert r.status_code == 200
        body = r.json()
        assert body["user"] == {"emailAddress": ALICE, "displayName": "Alice Example"}
        assert set(body["storageQuota"]) >= {"limit", "usage"}
        assert set(body) == {"user", "storageQuota"}


# -- fields ------------------------------------------------------------------------------


def test_default_fields_and_partial_responses(fake_drive):
    with client(fake_drive) as c:
        f = upload(c, "a.txt", b"hello")
        r = c.get(f"/drive/v3/files/{f['id']}")
        assert set(r.json()) == {"kind", "id", "name", "mimeType"}
        r = c.get(f"/drive/v3/files/{f['id']}", params={"fields": "id, md5Checksum ,size"})
        assert r.json() == {"id": f["id"], "md5Checksum": hashlib.md5(b"hello").hexdigest(), "size": "5"}
        r = c.get(f"/drive/v3/files/{f['id']}", params={"fields": "capabilities/canTrash,owners(emailAddress)"})
        assert r.json() == {"capabilities": {"canTrash": True}, "owners": [{"emailAddress": ALICE}]}
        r = c.get("/drive/v3/files", params={"fields": "nextPageToken, files(id, name)"})
        assert r.status_code == 200
        assert r.json()["files"] == [{"id": f["id"], "name": "a.txt"}]
        r = c.get("/drive/v3/files", params={"fields": "*"})
        assert "md5Checksum" in r.json()["files"][0]


def test_invalid_field_selection_is_400(fake_drive):
    with client(fake_drive) as c:
        r = c.get("/drive/v3/files/root", params={"fields": "id,nmae"})
        assert r.status_code == 400 and err_reason(r) == "invalidParameter"
        r = c.get("/drive/v3/files", params={"fields": "files(id"})
        assert r.status_code == 400
        r = c.get("/drive/v3/files/root", params={"fields": "name(x)"})
        assert r.status_code == 400


def test_folders_and_docs_have_no_md5(fake_drive):
    a = fake_drive.actor(ALICE)
    doc = a.create_google_doc("Notes", "hi")
    with client(fake_drive) as c:
        r = c.get(f"/drive/v3/files/{doc}", params={"fields": "md5Checksum,size,exportLinks,headRevisionId"})
        body = r.json()
        assert "md5Checksum" not in body and "headRevisionId" not in body
        assert "text/plain" in body["exportLinks"]
        r = c.get("/drive/v3/files/root", params={"fields": "md5Checksum,size,id,parents"})
        body = r.json()
        assert body["id"] == fake_drive.root_id(ALICE)
        assert "md5Checksum" not in body and "size" not in body and "parents" not in body


# -- create, get, download ---------------------------------------------------------------------


def test_root_alias_resolves_to_opaque_id(fake_drive):
    with client(fake_drive) as c:
        rid = c.get("/drive/v3/files/root", params={"fields": "id"}).json()["id"]
        assert rid != "root" and rid == fake_drive.root_id(ALICE)
        f = upload(c, "x", b"1")
        assert f["parents"] == [rid]
        listing = c.get("/drive/v3/files", params={"q": "'root' in parents", "fields": "files(id)"}).json()
        assert [x["id"] for x in listing["files"]] == [f["id"]]


def test_duplicate_names_allowed_in_one_folder(fake_drive):
    with client(fake_drive) as c:
        a = upload(c, "same.txt", b"1")
        b = upload(c, "same.txt", b"2")
        assert a["id"] != b["id"]
        q = "name = 'same.txt' and trashed = false"
        r = c.get("/drive/v3/files", params={"q": q, "fields": "files(id)"})
        assert {x["id"] for x in r.json()["files"]} == {a["id"], b["id"]}


def test_simple_media_upload_and_download_with_range(fake_drive):
    data = bytes(range(256)) * 40
    with client(fake_drive) as c:
        r = c.post("/upload/drive/v3/files", params={"uploadType": "media", "fields": "id,name,mimeType,size"},
                   content=data, headers={"Content-Type": "image/png"})
        assert r.status_code == 200
        f = r.json()
        assert f["name"] == "Untitled" and f["mimeType"] == "image/png" and f["size"] == str(len(data))
        r = c.get(f"/drive/v3/files/{f['id']}", params={"alt": "media"})
        assert r.status_code == 200 and r.content == data
        r = c.get(f"/drive/v3/files/{f['id']}", params={"alt": "media"}, headers={"Range": "bytes=100-199"})
        assert r.status_code == 206 and r.content == data[100:200]
        assert r.headers["Content-Range"] == f"bytes 100-199/{len(data)}"
        r = c.get(f"/drive/v3/files/{f['id']}", params={"alt": "media"}, headers={"Range": "bytes=10000-"})
        assert r.status_code == 206 and r.content == data[10000:]
        r = c.get(f"/drive/v3/files/{f['id']}", params={"alt": "media"}, headers={"Range": "bytes=-5"})
        assert r.content == data[-5:]
        r = c.get(f"/drive/v3/files/{f['id']}", params={"alt": "media"}, headers={"Range": f"bytes={len(data)}-"})
        assert r.status_code == 416


def test_google_doc_download_requires_export(fake_drive):
    doc = fake_drive.actor(ALICE).create_google_doc("Doc", "body text")
    with client(fake_drive) as c:
        r = c.get(f"/drive/v3/files/{doc}", params={"alt": "media"})
        assert r.status_code == 403 and err_reason(r) == "fileNotDownloadable"
        r = c.get(f"/drive/v3/files/{doc}/export", params={"mimeType": "text/plain"})
        assert r.status_code == 200 and r.content == b"body text"
        r = c.get(f"/drive/v3/files/{doc}/export", params={"mimeType": "image/gif"})
        assert r.status_code == 400
        f = upload(c, "b.bin", b"x")
        r = c.get(f"/drive/v3/files/{f['id']}/export", params={"mimeType": "text/plain"})
        assert r.status_code == 403 and err_reason(r) == "fileNotExportable"


def test_export_links_are_a_separate_endpoint_without_the_size_limit(fake_drive):
    """exportLinks (docs/developer/fake-drive-assumptions.md): a link is not the files.export URL, it
    needs the token, converts the same way, and has no 10 MB limit."""
    big = "x" * (11 * 1024 * 1024)
    doc = fake_drive.actor(ALICE).create_google_doc("Big", big)
    with client(fake_drive) as c:
        links = c.get(f"/drive/v3/files/{doc}", params={"fields": "exportLinks"}).json()["exportLinks"]
        link = links["application/vnd.openxmlformats-officedocument.wordprocessingml.document"]
        assert "/export" not in link.split("?")[0] and "%2B" not in link
        assert "%2B" in links["application/epub+zip"], "the mimeType in a link is URL-encoded"
        r = c.get(f"/drive/v3/files/{doc}/export", params={"mimeType": "text/plain"})
        assert r.status_code == 403 and err_reason(r) == "exportSizeLimitExceeded"
        r = c.get(links["text/plain"].replace(fake_drive.base_url, ""))
        assert r.status_code == 200 and r.content == big.encode()
        r = httpx.get(links["text/plain"])
        assert r.status_code == 401, "an export link needs the access token"


def test_abusive_file_needs_acknowledge_abuse(fake_drive):
    a = fake_drive.actor(ALICE)
    fid = a.create_file("bad.exe", b"MZ")
    a.mark_abusive(fid)
    with client(fake_drive) as c:
        r = c.get(f"/drive/v3/files/{fid}", params={"alt": "media"})
        assert r.status_code == 403 and err_reason(r) == "cannotDownloadAbusiveFile"
        r = c.get(f"/drive/v3/files/{fid}", params={"alt": "media", "acknowledgeAbuse": "true"})
        assert r.status_code == 200 and r.content == b"MZ"


def test_create_sets_modified_time_and_update_preserves_it_on_rename(fake_drive):
    with client(fake_drive) as c:
        r = c.post("/drive/v3/files", json={"name": "t", "modifiedTime": "2020-01-02T03:04:05.678Z"},
                   params={"fields": "id,modifiedTime,version"})
        f = r.json()
        assert f["modifiedTime"] == "2020-01-02T03:04:05.678Z"
        r = c.patch(f"/drive/v3/files/{f['id']}", json={"name": "t2"}, params={"fields": "name,modifiedTime,version"})
        g = r.json()
        assert g["name"] == "t2" and g["modifiedTime"] == f["modifiedTime"]
        assert int(g["version"]) > int(f["version"])
        r = c.post("/drive/v3/files", json={"name": "bad", "modifiedTime": "yesterday"})
        assert r.status_code == 400


def test_read_only_and_unknown_body_fields_rejected(fake_drive):
    with client(fake_drive) as c:
        r = c.post("/drive/v3/files", json={"name": "x", "md5Checksum": "abc"})
        assert r.status_code == 403 and err_reason(r) == "fieldNotWritable"
        r = c.post("/drive/v3/files", json={"name": "x", "colour": "red"})
        assert r.status_code == 400
        fid = c.post("/drive/v3/files", json={"name": "y"}).json()["id"]
        r = c.patch(f"/drive/v3/files/{fid}", json={"parents": ["root"]})
        assert r.status_code == 403 and err_reason(r) == "fieldNotWritable"


# -- moves, trash, delete -------------------------------------------------------------------------


def test_move_with_add_and_remove_parents(fake_drive):
    with client(fake_drive) as c:
        d1 = mkfolder(c, "d1")
        d2 = mkfolder(c, "d2")
        f = upload(c, "f", b"1", parent=d1)
        r = c.patch(f"/drive/v3/files/{f['id']}", params={"addParents": d2, "removeParents": d1, "fields": "parents"})
        assert r.status_code == 200 and r.json()["parents"] == [d2]
        r = c.patch(f"/drive/v3/files/{f['id']}", params={"addParents": d1})
        assert r.status_code == 403 and err_reason(r) == "cannotAddParent"
        r = c.patch(f"/drive/v3/files/{d1}", params={"addParents": d1, "removeParents": fake_drive.root_id(ALICE)})
        assert r.status_code == 400
        r = c.patch(f"/drive/v3/files/{f['id']}", params={"addParents": "nope", "removeParents": d2})
        assert r.status_code == 404


def test_trash_folder_trashes_descendants_implicitly(fake_drive):
    with client(fake_drive) as c:
        d = mkfolder(c, "d")
        f = upload(c, "f", b"1", parent=d)
        r = c.patch(f"/drive/v3/files/{d}", json={"trashed": True}, params={"fields": "trashed,explicitlyTrashed,trashedTime"})
        assert r.json()["trashed"] is True and r.json()["explicitlyTrashed"] is True
        g = c.get(f"/drive/v3/files/{f['id']}", params={"fields": "trashed,explicitlyTrashed"}).json()
        assert g == {"trashed": True, "explicitlyTrashed": False}
        # Without a trashed term, files.list includes trashed items.
        ids = {x["id"] for x in c.get("/drive/v3/files").json()["files"]}
        assert {d, f["id"]} <= ids
        ids = {x["id"] for x in c.get("/drive/v3/files", params={"q": "trashed = false"}).json()["files"]}
        assert not ({d, f["id"]} & ids)


def test_delete_is_204_then_404(fake_drive):
    with client(fake_drive) as c:
        d = mkfolder(c, "d")
        f = upload(c, "f", b"1", parent=d)
        r = c.delete(f"/drive/v3/files/{d}")
        assert r.status_code == 204 and r.content == b""
        assert c.get(f"/drive/v3/files/{f['id']}").status_code == 404
        r = c.get(f"/drive/v3/files/{d}")
        assert r.status_code == 404 and err_reason(r) == "notFound"


# -- listing -----------------------------------------------------------------------------------------


def test_list_paging_and_order(fake_drive):
    with client(fake_drive) as c:
        for i in range(7):
            upload(c, f"file{i:02d}", b"x")
        seen = []
        token = None
        while True:
            params = {"pageSize": "3", "orderBy": "name", "fields": "nextPageToken,files(name)"}
            if token:
                params["pageToken"] = token
            r = c.get("/drive/v3/files", params=params).json()
            seen += [x["name"] for x in r["files"]]
            token = r.get("nextPageToken")
            if not token:
                break
        assert seen == [f"file{i:02d}" for i in range(7)]
        r = c.get("/drive/v3/files", params={"pageToken": "garbage"})
        assert r.status_code == 400
        r = c.get("/drive/v3/files", params={"orderBy": "size"})
        assert r.status_code == 400


def test_query_language(fake_drive):
    with client(fake_drive) as c:
        d = mkfolder(c, "Folder O'Brien")
        upload(c, "HelloWorld.txt", b"1", parent=d, mime="text/plain")
        upload(c, "other.bin", b"2", parent=d)

        def names(q):
            r = c.get("/drive/v3/files", params={"q": q, "fields": "files(name)"})
            assert r.status_code == 200, (q, r.text)
            return sorted(x["name"] for x in r.json()["files"])

        assert names(f"'{d}' in parents and mimeType != 'application/vnd.google-apps.folder'") == ["HelloWorld.txt", "other.bin"]
        assert names("name contains 'Hello'") == ["HelloWorld.txt"]
        assert names("name contains 'World'") == []
        assert names("name = 'Folder O\\'Brien'") == ["Folder O'Brien"]
        assert names(f"'{d}' in parents and (mimeType = 'text/plain' or name = 'nothing') and trashed = false") == ["HelloWorld.txt"]
        assert names(f"'{d}' in parents and not mimeType = 'text/plain'") == ["other.bin"]
        assert names("modifiedTime > '2000-01-01T00:00:00'") == ["Folder O'Brien", "HelloWorld.txt", "other.bin"]
        assert c.get("/drive/v3/files", params={"q": "name = unquoted"}).status_code == 400
        assert c.get("/drive/v3/files", params={"q": "fullText contains 'x'"}).status_code == 400


@pytest.mark.parametrize("q, want", [
    ("name = 'a.txt'", "a.txt"),
    ("trashed = false and '1abc' in parents and name = 'n 1.txt' and mimeType != 'x/y'", "n 1.txt"),
    ("NAME = 'a.txt'", None),  # not a term the fake knows
    ("name = 'O\\'Brien'", "O'Brien"),
    ("name = 'a' or name = 'b'", None),
    ("not name = 'a'", None),
    ("(name = 'a') and trashed = false", None),
    ("name != 'a'", None),
    ("name contains 'a'", None),
    ("mimeType = 'name = x'", None),  # inside a string, not a term
    ("", None),
    (None, None),
])
def test_required_name_of_a_query(q, want):
    from tests.fakedrive.query import required_name

    assert required_name(q) == want


def test_a_name_lookup_returns_what_the_full_query_returns(fake_drive, monkeypatch):
    """files.list skips the files whose name differs from a `name = '...'`
    term of a plain `and` query before it evaluates the rest. That must not
    change an answer: same names in two folders, other cases, a trashed
    copy, a quote, and the case-sensitive option."""
    from tests.fakedrive import state

    with client(fake_drive) as c:
        d1, d2 = mkfolder(c, "D1"), mkfolder(c, "D2")
        for parent in (d1, d2):
            for name in ("a.txt", "A.TXT", "b.txt", "O'Brien"):
                upload(c, name, b"1", parent=parent)
        gone = upload(c, "a.txt", b"2", parent=d1)
        assert c.patch(f"/drive/v3/files/{gone['id']}", json={"trashed": True}).status_code == 200

        def answers():
            out = {}
            for q in (
                f"trashed = false and '{d1}' in parents and name = 'a.txt'",
                f"'{d1}' in parents and name = 'a.txt'",
                "name = 'a.txt'", "name = 'A.TXT'", "name = 'O\\'Brien'", "name = 'nothing'",
                f"name = 'a.txt' and '{d2}' in parents and mimeType != '{FOLDER}'",
                f"'{d1}' in parents and (name = 'a.txt' or name = 'b.txt')",
                f"'{d1}' in parents and not name = 'a.txt'",
                "name = 'a.txt' and name = 'b.txt'",
            ):
                r = c.get("/drive/v3/files", params={"q": q, "fields": "files(id)"})
                assert r.status_code == 200, (q, r.text)
                out[q] = [x["id"] for x in r.json()["files"]]
            return out

        for ci in (True, False):
            fake_drive.options.name_eq_case_insensitive = ci
            fast = answers()
            # a.txt (and A.TXT when the match ignores case); the trashed copy is not listed
            assert len(fast[f"trashed = false and '{d1}' in parents and name = 'a.txt'"]) == (2 if ci else 1)
            with monkeypatch.context() as m:
                m.setattr(state, "required_name", lambda q: None)
                assert answers() == fast, f"name_eq_case_insensitive={ci}"
        fake_drive.options.name_eq_case_insensitive = True


def test_a_name_lookup_does_not_evaluate_the_query_on_files_of_other_names(fake_drive, monkeypatch):
    """Each upload of the daemon looks its name up first; scanning every file
    of Drive with the full predicate made one lookup cost 23 ms at 10,000
    files, under the store's lock, in the test process the daemon's other
    requests wait on. A lookup evaluates the predicate only on files whose
    name matches."""
    from tests.fakedrive import state

    evaluated = []
    real = state.compile_query

    def counting(q, parse_time, name_ci=True):
        pred, terms = real(q, parse_time, name_ci)

        def counted(ctx):
            evaluated.append(ctx.f.name)
            return pred(ctx)
        return counted, terms

    with client(fake_drive) as c:
        d = mkfolder(c, "Big")
        for i in range(60):
            upload(c, f"n{i:03d}.txt", b"", parent=d)
        monkeypatch.setattr(state, "compile_query", counting)
        r = c.get("/drive/v3/files", params={"q": f"trashed = false and '{d}' in parents and name = 'n007.txt'",
                                             "fields": "files(name)"})
        assert [x["name"] for x in r.json()["files"]] == ["n007.txt"]
        assert evaluated == ["n007.txt"]
        evaluated.clear()
        c.get("/drive/v3/files", params={"q": f"'{d}' in parents and name contains 'n00'"})
        assert len(evaluated) >= 60  # no name term to skip on: every file is evaluated


# -- sharing, shared drives, capabilities ---------------------------------------------------------------------


def test_shared_with_me_item_has_no_visible_parent(fake_drive):
    fake_drive.add_user(BOB)
    b = fake_drive.actor(BOB)
    bob_folder = b.create_folder("Bob private")
    fid = b.create_file("for-alice.txt", b"hi", parent=bob_folder)
    b.share(fid, ALICE, "writer")
    with client(fake_drive) as c:
        r = c.get(f"/drive/v3/files/{fid}", params={"fields": "parents,ownedByMe,owners,sharedWithMeTime,capabilities"})
        body = r.json()
        assert "parents" not in body
        assert body["ownedByMe"] is False and body["owners"][0]["emailAddress"] == BOB
        assert "sharedWithMeTime" in body
        assert body["capabilities"]["canEdit"] is True
        assert body["capabilities"]["canTrash"] is False
        r = c.get("/drive/v3/files", params={"q": "sharedWithMe = true", "fields": "files(id)"})
        assert [x["id"] for x in r.json()["files"]] == [fid]
        assert c.get(f"/drive/v3/files/{bob_folder}").status_code == 404
        # A writer cannot trash someone else's My Drive file...
        r = c.patch(f"/drive/v3/files/{fid}", json={"trashed": True})
        assert r.status_code == 403 and err_reason(r) == "insufficientFilePermissions"
        # ...or delete it.
        assert c.delete(f"/drive/v3/files/{fid}").status_code == 403


def test_writer_in_shared_folder_can_unparent_but_not_trash(fake_drive):
    fake_drive.add_user(BOB)
    b = fake_drive.actor(BOB)
    shared = b.create_folder("Team")
    fid = b.create_file("bob.txt", b"x", parent=shared)
    b.share(shared, ALICE, "writer")
    with client(fake_drive) as c:
        caps = c.get(f"/drive/v3/files/{fid}", params={"fields": "capabilities(canTrash,canRemoveChildren,canEdit)"}).json()
        assert caps["capabilities"]["canTrash"] is False
        r = c.patch(f"/drive/v3/files/{fid}", params={"removeParents": shared, "fields": "id"})
        assert r.status_code == 200
    assert fake_drive.store.files[fid].parents == []


def test_shared_drive_items_need_supports_all_drives(fake_drive):
    did = fake_drive.add_shared_drive("Team Drive", ALICE)
    a = fake_drive.actor(ALICE)
    fid = a.create_file("in-drive.txt", b"d", parent=did)
    with client(fake_drive) as c:
        r = c.get(f"/drive/v3/files/{fid}")
        assert r.status_code == 404 and err_reason(r) == "notFound"
        r = c.get(f"/drive/v3/files/{fid}", params={"supportsAllDrives": "true", "fields": "driveId,parents,owners,ownedByMe"})
        body = r.json()
        assert body["driveId"] == did and body["parents"] == [did] and "owners" not in body
        r = c.get(f"/drive/v3/files/{did}", params={"supportsAllDrives": "true", "fields": "id,name,mimeType"})
        assert r.json() == {"id": did, "name": "Drive", "mimeType": FOLDER}
        assert c.post("/drive/v3/files", json={"name": "x", "parents": [did]}).status_code == 404
        r = c.post("/drive/v3/files", json={"name": "x", "parents": [did]}, params={"supportsAllDrives": "true"})
        assert r.status_code == 200
        # listing: shared drive items appear only with both flags
        ids = {x["id"] for x in c.get("/drive/v3/files").json()["files"]}
        assert fid not in ids
        r = c.get("/drive/v3/files", params={"includeItemsFromAllDrives": "true"})
        assert r.status_code == 400
        r = c.get("/drive/v3/files", params={"includeItemsFromAllDrives": "true", "supportsAllDrives": "true"})
        assert fid in {x["id"] for x in r.json()["files"]}
        r = c.get("/drive/v3/files", params={"corpora": "drive", "driveId": did,
                                             "includeItemsFromAllDrives": "true", "supportsAllDrives": "true"})
        assert r.status_code == 200 and fid in {x["id"] for x in r.json()["files"]}
        r = c.get("/drive/v3/files", params={"corpora": "drive", "supportsAllDrives": "true",
                                             "includeItemsFromAllDrives": "true"})
        assert r.status_code == 400
        # shared drive items have exactly one parent
        d2 = c.post("/drive/v3/files", json={"name": "sub", "mimeType": FOLDER, "parents": [did]},
                    params={"supportsAllDrives": "true"}).json()["id"]
        r = c.patch(f"/drive/v3/files/{fid}", params={"addParents": d2, "supportsAllDrives": "true"})
        assert r.status_code == 403 and err_reason(r) == "teamDrivesParentLimit"


def test_shared_drive_contributor_cannot_trash(fake_drive):
    fake_drive.add_user(BOB)
    did = fake_drive.add_shared_drive("D", ALICE)
    fid = fake_drive.actor(ALICE).create_file("x", b"1", parent=did)
    fake_drive.actor(ALICE).add_drive_member(did, BOB, "writer")
    with client(fake_drive, BOB) as c:
        caps = c.get(f"/drive/v3/files/{fid}", params={"supportsAllDrives": "true", "fields": "capabilities"}).json()["capabilities"]
        assert caps["canEdit"] and not caps["canTrash"] and not caps["canDelete"]
        r = c.patch(f"/drive/v3/files/{fid}", json={"trashed": True}, params={"supportsAllDrives": "true"})
        assert r.status_code == 403


def test_shortcut(fake_drive):
    a = fake_drive.actor(ALICE)
    target = a.create_file("t.txt", b"1")
    with client(fake_drive) as c:
        r = c.post("/drive/v3/files", json={"name": "link", "mimeType": SHORTCUT, "shortcutDetails": {"targetId": target}},
                   params={"fields": "id,shortcutDetails,md5Checksum"})
        assert r.status_code == 200
        assert r.json()["shortcutDetails"] == {"targetId": target, "targetMimeType": "application/octet-stream"}
        assert "md5Checksum" not in r.json()


def test_storage_quota_exceeded(fake_drive):
    fake_drive.store.users[ALICE].quota_limit = 10
    with client(fake_drive) as c:
        r = c.post("/upload/drive/v3/files", params={"uploadType": "media"}, content=b"x" * 11,
                   headers={"Content-Type": "text/plain"})
        assert r.status_code == 403 and err_reason(r) == "storageQuotaExceeded"


def test_drives_list_and_get(fake_drive):
    fake_drive.add_user(BOB)
    d1 = fake_drive.add_shared_drive("One", ALICE)
    fake_drive.add_shared_drive("Bob only", BOB)
    with client(fake_drive) as c:
        r = c.get("/drive/v3/drives")
        assert r.json() == {"kind": "drive#driveList", "drives": [{"kind": "drive#drive", "id": d1, "name": "One"}]}
        r = c.get(f"/drive/v3/drives/{d1}", params={"fields": "id,capabilities/canDeleteDrive"})
        assert r.json() == {"id": d1, "capabilities": {"canDeleteDrive": True}}
        assert c.get("/drive/v3/drives/0Anope").status_code == 404
        assert c.get("/drive/v3/drives", params={"pageSize": "101"}).status_code == 400


def test_copy(fake_drive):
    with client(fake_drive) as c:
        f = upload(c, "orig", b"data")
        r = c.post(f"/drive/v3/files/{f['id']}/copy", json={}, params={"fields": "id,name,md5Checksum"})
        assert r.status_code == 200
        assert r.json()["name"] == "Copy of orig" and r.json()["md5Checksum"] == f["md5Checksum"]


def test_tree_snapshot_marks_duplicates(fake_drive):
    a = fake_drive.actor(ALICE)
    d = a.create_folder("d")
    a.create_file("x", b"1", parent=d)
    a.create_file("x", b"2", parent=d)
    a.create_google_doc("g", "t", parent=d, mime_type=DOC)
    tree = fake_drive.tree(ALICE)
    assert tree["d"]["type"] == "folder"
    assert tree["d/g"]["type"] == "google"
    dups = [k for k in tree if k.startswith("d/x [dup:")]
    assert len(dups) == 2


def test_bad_fields_rejected_before_any_mutation(fake_drive):
    a = fake_drive.actor(ALICE)
    fid = a.create_file("f", b"1")
    before = (len(fake_drive.store.files), len(fake_drive.store.changes))
    with client(fake_drive) as c:
        assert c.post("/drive/v3/files", json={"name": "x"}, params={"fields": "nope"}).status_code == 400
        assert c.patch(f"/drive/v3/files/{fid}", json={"name": "y"}, params={"fields": "nope"}).status_code == 400
        assert c.post(f"/drive/v3/files/{fid}/copy", json={}, params={"fields": "nope"}).status_code == 400
        r = c.post("/upload/drive/v3/files", params={"uploadType": "resumable", "fields": "nope"}, json={"name": "z"})
        assert r.status_code == 400 and "Location" not in r.headers
        r = c.post("/upload/drive/v3/files", params={"uploadType": "media", "fields": "nope"}, content=b"q")
        assert r.status_code == 400
    assert (len(fake_drive.store.files), len(fake_drive.store.changes)) == before
    assert fake_drive.store.files[fid].name == "f"


@pytest.mark.parametrize("method,path", [
    ("DELETE", "/drive/v3/files/trash"),
    ("GET", "/drive/v3/files/generateIds"),
    ("POST", "/drive/v3/drives"),
    ("POST", "/batch/drive/v3"),
    ("POST", "/drive/v3/changes/watch"),
])
def test_unmodelled_endpoints_are_501(fake_drive, method, path):
    with client(fake_drive) as c:
        r = c.request(method, path)
        assert r.status_code == 501 and r.headers["X-Fakedrive-Not-Implemented"] == "1"


def test_star_and_role_change_produce_changes(fake_drive):
    fake_drive.add_user(BOB)
    b = fake_drive.actor(BOB)
    fid = b.create_file("s.txt", b"x")
    b.share(fid, ALICE, "reader")
    with client(fake_drive) as c:
        t = c.get("/drive/v3/changes/startPageToken").json()["startPageToken"]
        fake_drive.actor(ALICE).star(fid)
        r = c.get("/drive/v3/changes", params={"pageToken": t, "fields": "newStartPageToken,changes(fileId,file(starred))"}).json()
        assert r["changes"] == [{"fileId": fid, "file": {"starred": True}}]
        r2 = c.get("/drive/v3/files", params={"q": "starred = true", "fields": "files(id)"}).json()
        assert r2["files"] == [{"id": fid}]
        b.set_role(fid, ALICE, "writer")
        r3 = c.get("/drive/v3/changes", params={"pageToken": r["newStartPageToken"],
                                                "fields": "changes(fileId,file(capabilities/canEdit))"}).json()
        assert r3["changes"] == [{"fileId": fid, "file": {"capabilities": {"canEdit": True}}}]
    # starring is per user
    with client(fake_drive, BOB) as cb:
        assert cb.get(f"/drive/v3/files/{fid}", params={"fields": "starred"}).json() == {"starred": False}


def test_folder_owner_cannot_trash_or_delete_a_collaborators_file(fake_drive):
    """Owning the folder gives edit access to what others put in it, not
    ownership (files.delete: "Permanently deletes a file owned by the
    user"). The folder owner can still unparent it."""
    fake_drive.add_user(BOB)
    a = fake_drive.actor(ALICE)
    folder = a.create_folder("shared")
    a.share(folder, BOB, "writer")
    bobs = fake_drive.actor(BOB).create_file("bobs.txt", b"bob", parent=folder)
    with client(fake_drive) as c:
        r = c.get(f"/drive/v3/files/{bobs}", params={
            "fields": "ownedByMe,owners(emailAddress),capabilities(canTrash,canDelete,canEdit,canRemoveMyDriveParent)"})
        assert r.json() == {
            "ownedByMe": False, "owners": [{"emailAddress": BOB}],
            "capabilities": {"canTrash": False, "canDelete": False, "canEdit": True, "canRemoveMyDriveParent": True},
        }
        r = c.patch(f"/drive/v3/files/{bobs}", json={"trashed": True})
        assert r.status_code == 403 and err_reason(r) == "insufficientFilePermissions"
        r = c.delete(f"/drive/v3/files/{bobs}")
        assert r.status_code == 403 and err_reason(r) == "insufficientFilePermissions"
        # rename is an edit, so it is allowed
        assert c.patch(f"/drive/v3/files/{bobs}", json={"name": "renamed.txt"}).status_code == 200
    with client(fake_drive, BOB) as c:
        r = c.get(f"/drive/v3/files/{bobs}", params={"fields": "name,trashed,parents"})
        assert r.json() == {"name": "renamed.txt", "trashed": False, "parents": [folder]}
    with client(fake_drive) as c:
        r = c.patch(f"/drive/v3/files/{bobs}", params={"removeParents": folder, "fields": "id"})
        assert r.status_code == 200
    assert fake_drive.store.files[bobs].parents == [] and not fake_drive.store.files[bobs].deleted


def test_shared_drive_items_leave_out_owned_by_me_and_shared(fake_drive):
    did = fake_drive.add_shared_drive("SD", ALICE)
    fid = fake_drive.actor(ALICE).create_file("x", b"x", parent=did)
    with client(fake_drive) as c:
        body = c.get(f"/drive/v3/files/{fid}", params={"supportsAllDrives": "true", "fields": "*"}).json()
        assert "ownedByMe" not in body and "shared" not in body and "owners" not in body
        assert body["driveId"] == did
        mine = c.get(f"/drive/v3/files/{fake_drive.actor(ALICE).create_file('m', b'')}",
                     params={"fields": "ownedByMe,shared"}).json()
        assert mine == {"ownedByMe": True, "shared": False}


def _state(fake, fid):
    f = fake.store.files[fid]
    return (f.name, list(f.parents), f.version, f.content, dict(f.properties), f.modified)


@pytest.mark.parametrize("body", [
    {"name": "n2.txt", "properties": "x"},
    {"name": "n2.txt", "properties": {"k": 1}},
    {"name": "n2.txt", "appProperties": ["x"]},
    {"name": "n2.txt", "trashed": "false"},
    {"name": "n2.txt", "starred": "false"},
    {"name": "n2.txt", "description": 5},
    {"name": "n2.txt", "modifiedTime": "yesterday"},
])
def test_rejected_metadata_update_changes_nothing(fake_drive, body):
    a = fake_drive.actor(ALICE)
    dest = a.create_folder("dest")
    fid = a.create_file("n1.txt", b"x")
    before = _state(fake_drive, fid)
    with client(fake_drive) as c:
        t = c.get("/drive/v3/changes/startPageToken").json()["startPageToken"]
        r = c.patch(f"/drive/v3/files/{fid}", json=body, params={"addParents": dest, "removeParents": "root"})
        assert r.status_code == 400, r.text
        assert _state(fake_drive, fid) == before
        assert c.get("/drive/v3/files/" + fid, params={"fields": "name,version,starred,trashed"}).json() == {
            "name": "n1.txt", "version": "1", "starred": False, "trashed": False}
        assert c.get("/drive/v3/changes", params={"pageToken": t}).json()["changes"] == []


@pytest.mark.parametrize("body", [{"properties": [1]}, {"appProperties": "x"}, {"starred": "yes"},
                                  {"description": 1}, {"originalFilename": True}])
def test_create_rejects_badly_typed_fields_with_400(fake_drive, body):
    with client(fake_drive) as c:
        r = c.post("/drive/v3/files", json={"name": "x", **body})
        assert r.status_code == 400, r.text
        assert err_reason(r) == "invalid"


def test_properties_round_trip_and_null_deletes(fake_drive):
    with client(fake_drive) as c:
        r = c.post("/drive/v3/files", json={"name": "p", "properties": {"a": "1", "b": None}},
                   params={"fields": "id,properties"})
        assert r.json()["properties"] == {"a": "1"}
        fid = r.json()["id"]
        r = c.patch(f"/drive/v3/files/{fid}", json={"properties": {"a": None, "c": "3"}}, params={"fields": "properties"})
        assert r.json() == {"properties": {"c": "3"}}


def test_me_in_owners_and_bare_boolean_terms(fake_drive):
    fake_drive.add_user(BOB)
    mine = fake_drive.actor(ALICE).create_file("hello mine", b"")
    theirs = fake_drive.actor(BOB).create_file("hello theirs", b"")
    fake_drive.actor(BOB).share(theirs, ALICE, "reader")
    fake_drive.actor(ALICE).star(mine)
    with client(fake_drive) as c:
        def ids(q):
            r = c.get("/drive/v3/files", params={"q": q, "fields": "files(id)"})
            assert r.status_code == 200, r.text
            return {x["id"] for x in r.json()["files"]}

        assert ids("'me' in owners") == {mine}
        assert ids("not 'me' in owners") == {theirs}
        assert ids("'me' in readers") == {mine, theirs}
        assert ids("sharedWithMe and name contains 'hello'") == {theirs}
        assert ids("starred") == {mine}
        assert ids("not starred and (trashed = false)") == {theirs}
        assert ids("(sharedWithMe)") == {theirs}


def test_shared_drive_root_file_is_named_drive_not_the_drive_name(fake_drive):
    """files.get on a shared drive's id returns a folder literally named
    "Drive"; the real name comes only from drives.get. A client that trusts
    the file name would create a local folder called "Drive"."""
    did = fake_drive.add_shared_drive("Team Rocket", ALICE)
    params = {"supportsAllDrives": "true", "fields": "id,name"}
    with client(fake_drive) as c:
        assert c.get(f"/drive/v3/files/{did}", params=params).json()["name"] == "Drive"
        fake_drive.store.rename_drive(did, "Team Magma")
        assert c.get(f"/drive/v3/files/{did}", params=params).json()["name"] == "Drive"
        assert c.get(f"/drive/v3/drives/{did}").json()["name"] == "Team Magma"
