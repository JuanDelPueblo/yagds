"""Resumable, multipart and simple uploads against the fake Drive, over HTTP."""

from __future__ import annotations

import hashlib
import json
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from tests.conftest import ALICE

CHUNK = 256 * 1024


def client(fake, email=ALICE):
    return httpx.Client(base_url=fake.base_url, headers={"Authorization": f"Bearer {fake.token_for(email)}"}, timeout=10)


def start_session(c, meta, length=None, ctype="application/octet-stream", file_id=None, params=None):
    headers = {"Content-Type": "application/json; charset=UTF-8", "X-Upload-Content-Type": ctype}
    if length is not None:
        headers["X-Upload-Content-Length"] = str(length)
    q = {"uploadType": "resumable", "supportsAllDrives": "true", "fields": "id,name,md5Checksum,size,modifiedTime,mimeType,parents"}
    q.update(params or {})
    if file_id:
        r = c.patch(f"/upload/drive/v3/files/{file_id}", params=q, content=json.dumps(meta), headers=headers)
    else:
        r = c.post("/upload/drive/v3/files", params=q, content=json.dumps(meta), headers=headers)
    assert r.status_code == 200, r.text
    assert r.content == b""
    return r.headers["Location"]


def put(url, body, content_range):
    headers = {"Content-Range": content_range} if content_range else {}
    return httpx.put(url, content=body, headers=headers, timeout=10)


def test_resumable_upload_in_chunks(fake_drive):
    data = bytes(range(256)) * (CHUNK * 3 // 256) + b"tail"
    total = len(data)
    with client(fake_drive) as c:
        loc = start_session(c, {"name": "big.bin", "modifiedTime": "2021-05-06T07:08:09.000Z"}, total)
    q = parse_qs(urlsplit(loc).query)
    assert "upload_id" in q and q["uploadType"] == ["resumable"]
    assert loc.startswith(fake_drive.base_url)
    # nothing received yet: status query answers 308 with no Range header
    r = put(loc, b"", f"bytes */{total}")
    assert r.status_code == 308 and "Range" not in r.headers
    r = put(loc, data[:CHUNK], f"bytes 0-{CHUNK - 1}/{total}")
    assert r.status_code == 308 and r.headers["Range"] == f"bytes=0-{CHUNK - 1}"
    r = put(loc, data[CHUNK:3 * CHUNK], f"bytes {CHUNK}-{3 * CHUNK - 1}/{total}")
    assert r.status_code == 308 and r.headers["Range"] == f"bytes=0-{3 * CHUNK - 1}"
    r = put(loc, b"", f"bytes */{total}")
    assert r.status_code == 308 and r.headers["Range"] == f"bytes=0-{3 * CHUNK - 1}"
    r = put(loc, data[3 * CHUNK:], f"bytes {3 * CHUNK}-{total - 1}/{total}")
    assert r.status_code == 200, r.text
    f = r.json()
    assert f["md5Checksum"] == hashlib.md5(data).hexdigest()
    assert f["size"] == str(total)
    assert f["modifiedTime"] == "2021-05-06T07:08:09.000Z"
    # a status query after completion returns the file again
    r = put(loc, b"", f"bytes */{total}")
    assert r.status_code == 200 and r.json()["id"] == f["id"]


def test_unknown_total_then_final_chunk(fake_drive):
    data = b"a" * CHUNK + b"bc"
    with client(fake_drive) as c:
        loc = start_session(c, {"name": "x"})
    r = put(loc, data[:CHUNK], f"bytes 0-{CHUNK - 1}/*")
    assert r.status_code == 308
    r = put(loc, data[CHUNK:], f"bytes {CHUNK}-{len(data) - 1}/{len(data)}")
    assert r.status_code == 200 and r.json()["size"] == str(len(data))


def test_single_put_without_content_range(fake_drive):
    with client(fake_drive) as c:
        loc = start_session(c, {"name": "one"}, 3)
    r = put(loc, b"abc", None)
    assert r.status_code == 200 and r.json()["md5Checksum"] == hashlib.md5(b"abc").hexdigest()


def test_zero_length_resumable_upload(fake_drive):
    with client(fake_drive) as c:
        loc = start_session(c, {"name": "empty"}, 0)
    r = put(loc, b"", "bytes */0")
    assert r.status_code == 200 and r.json()["size"] == "0"


@pytest.mark.parametrize(
    "body_len,crange",
    [
        (100, "bytes 0-99/1000"),          # non-final chunk not a multiple of 256 KiB
        (10, "bytes 0-20/1000"),           # range length != body length
        (10, "bytes=0-9/1000"),            # malformed header
        (10, "bytes 500-509/1000"),        # starts past what the server has
        (10, "bytes 0-9/999"),             # total disagrees with X-Upload-Content-Length
    ],
)
def test_malformed_chunks_rejected(fake_drive, body_len, crange):
    with client(fake_drive) as c:
        loc = start_session(c, {"name": "x"}, 1000)
    r = put(loc, b"z" * body_len, crange)
    assert r.status_code == 400, (crange, r.status_code, r.text)
    # the session is still usable after a rejected chunk
    r = put(loc, b"", "bytes */1000")
    assert r.status_code == 308 and "Range" not in r.headers


def test_chunk_size_check_can_be_relaxed(fake_drive):
    fake_drive.options.strict_chunk_multiple = False
    with client(fake_drive) as c:
        loc = start_session(c, {"name": "x"}, 1000)
    assert put(loc, b"z" * 100, "bytes 0-99/1000").status_code == 308


def test_overlapping_resend_is_accepted(fake_drive):
    data = b"q" * (2 * CHUNK)
    with client(fake_drive) as c:
        loc = start_session(c, {"name": "x"}, len(data))
    assert put(loc, data[:CHUNK], f"bytes 0-{CHUNK - 1}/{len(data)}").status_code == 308
    r = put(loc, data, f"bytes 0-{len(data) - 1}/{len(data)}")
    assert r.status_code == 200 and r.json()["size"] == str(len(data))


def test_session_expiry_gives_404(fake_drive):
    with client(fake_drive) as c:
        loc = start_session(c, {"name": "x"}, 10)
    fake_drive.clock.advance(7 * 24 * 3600 + 1)
    r = put(loc, b"", "bytes */10")
    assert r.status_code == 404
    with client(fake_drive) as c:
        loc = start_session(c, {"name": "y"}, 10)
    fake_drive.uploads.expire_all()
    assert put(loc, b"0123456789", "bytes 0-9/10").status_code == 404


def test_dropped_chunk_then_resume_from_range(fake_drive):
    data = b"r" * (3 * CHUNK)
    with client(fake_drive) as c:
        loc = start_session(c, {"name": "x"}, len(data))
    fake_drive.add_fault(action="drop_request", method="PUT", path=r"^/upload/", after_bytes=2 * CHUNK - 7,
                         persist_bytes=CHUNK)
    with pytest.raises(httpx.HTTPError):
        put(loc, data, f"bytes 0-{len(data) - 1}/{len(data)}")
    r = put(loc, b"", f"bytes */{len(data)}")
    assert r.status_code == 308 and r.headers["Range"] == f"bytes=0-{CHUNK - 1}"
    r = put(loc, data[CHUNK:], f"bytes {CHUNK}-{len(data) - 1}/{len(data)}")
    assert r.status_code == 200 and r.json()["md5Checksum"] == hashlib.md5(data).hexdigest()


def test_short_ack_forces_client_to_honour_range(fake_drive):
    data = b"s" * (2 * CHUNK + 5)
    with client(fake_drive) as c:
        loc = start_session(c, {"name": "x"}, len(data))
    fake_drive.add_fault(action="short_ack", method="PUT", path=r"^/upload/")
    r = put(loc, data, f"bytes 0-{len(data) - 1}/{len(data)}")
    assert r.status_code == 308
    assert r.headers["Range"] == f"bytes=0-{2 * CHUNK - 1}"
    r = put(loc, data[2 * CHUNK:], f"bytes {2 * CHUNK}-{len(data) - 1}/{len(data)}")
    assert r.status_code == 200


def test_resumable_update_with_move_and_modified_time(fake_drive):
    a = fake_drive.actor(ALICE)
    d1, d2 = a.create_folder("d1"), a.create_folder("d2")
    fid = a.create_file("f.txt", b"old", parent=d1)
    with client(fake_drive) as c:
        loc = start_session(
            c, {"modifiedTime": "2022-02-02T02:02:02.000Z"}, 3, file_id=fid,
            params={"addParents": d2, "removeParents": d1, "keepRevisionForever": "true"},
        )
    r = put(loc, b"new", "bytes 0-2/3")
    assert r.status_code == 200
    f = r.json()
    assert f["parents"] == [d2] and f["modifiedTime"] == "2022-02-02T02:02:02.000Z"
    assert f["md5Checksum"] == hashlib.md5(b"new").hexdigest()
    assert f["mimeType"] == "application/octet-stream"


def test_initiation_validates_metadata_and_target(fake_drive):
    with client(fake_drive) as c:
        r = c.post("/upload/drive/v3/files", params={"uploadType": "resumable"}, json={"name": "x", "parents": ["nope"]})
        assert r.status_code == 404
        r = c.patch("/upload/drive/v3/files/nope", params={"uploadType": "resumable"}, json={})
        assert r.status_code == 404
        r = c.post("/upload/drive/v3/files", params={"uploadType": "bogus"}, content=b"x")
        assert r.status_code == 400
        r = c.post("/upload/drive/v3/files", content=b"x")
        assert r.status_code == 400
        r = c.post("/upload/drive/v3/files", params={"uploadType": "resumable"}, json={"name": "x"},
                   headers={"X-Upload-Content-Length": "-1"})
        assert r.status_code == 400


def test_multipart_upload_and_update(fake_drive):
    with client(fake_drive) as c:
        boundary = "b0undary"
        body = (
            f"--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n"
            + json.dumps({"name": "m.txt", "mimeType": "text/plain"})
            + f"\r\n--{boundary}\r\nContent-Type: text/plain\r\n\r\nhello multipart\r\n--{boundary}--"
        ).encode()
        r = c.post("/upload/drive/v3/files", params={"uploadType": "multipart", "fields": "id,name,size,mimeType"},
                   content=body, headers={"Content-Type": f"multipart/related; boundary={boundary}"})
        assert r.status_code == 200, r.text
        f = r.json()
        assert f == {"id": f["id"], "name": "m.txt", "size": str(len(b"hello multipart")), "mimeType": "text/plain"}
        body2 = (
            f"--{boundary}\r\nContent-Type: application/json\r\n\r\n{{}}\r\n"
            f"--{boundary}\r\nContent-Type: text/plain\r\n\r\nv2\r\n--{boundary}--"
        ).encode()
        r = c.patch(f"/upload/drive/v3/files/{f['id']}", params={"uploadType": "multipart", "fields": "size"},
                    content=body2, headers={"Content-Type": f"multipart/related; boundary={boundary}"})
        assert r.status_code == 200 and r.json() == {"size": "2"}
        bad = b"--x\r\nContent-Type: text/plain\r\n\r\nno json part\r\n--x--"
        r = c.post("/upload/drive/v3/files", params={"uploadType": "multipart"}, content=bad,
                   headers={"Content-Type": "multipart/related; boundary=x"})
        assert r.status_code == 400


def test_upload_by_writer_without_edit_rights_fails(fake_drive):
    from tests.conftest import BOB

    fake_drive.add_user(BOB)
    fid = fake_drive.actor(BOB).create_file("ro.txt", b"x")
    fake_drive.actor(BOB).share(fid, ALICE, "reader")
    with client(fake_drive) as c:
        r = c.patch(f"/upload/drive/v3/files/{fid}", params={"uploadType": "resumable"}, json={})
        assert r.status_code == 403
        r = c.patch(f"/upload/drive/v3/files/{fid}", params={"uploadType": "media"}, content=b"y")
        assert r.status_code == 403


def _multipart(meta, data, boundary="qBOUNDARY"):
    body = (
        f"--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{json.dumps(meta)}\r\n"
        f"--{boundary}\r\nContent-Type: text/plain\r\n\r\n"
    ).encode() + data + f"\r\n--{boundary}--".encode()
    return body, {"Content-Type": f"multipart/related; boundary={boundary}"}


def _snapshot(fake, fid):
    f = fake.store.files[fid]
    return (f.name, list(f.parents), f.version, f.content, f.head_rev, f.modified)


@pytest.mark.parametrize("kind", ["multipart", "resumable"])
def test_quota_exceeded_update_changes_nothing(fake_drive, kind):
    a = fake_drive.actor(ALICE)
    dest = a.create_folder("dest")
    fid = a.create_file("n1.txt", b"x")
    fake_drive.store.users[ALICE].quota_limit = 10
    before = _snapshot(fake_drive, fid)
    params = {"addParents": dest, "removeParents": "root"}
    with client(fake_drive) as c:
        t = c.get("/drive/v3/changes/startPageToken").json()["startPageToken"]
        if kind == "multipart":
            body, headers = _multipart({"name": "n3.txt"}, b"y" * 100)
            r = c.patch(f"/upload/drive/v3/files/{fid}", params={"uploadType": "multipart", **params},
                        content=body, headers=headers)
        else:
            loc = start_session(c, {"name": "n3.txt"}, 100, file_id=fid, params=params)
            r = put(loc, b"y" * 100, "bytes 0-99/100")
        assert r.status_code == 403, r.text
        assert r.json()["error"]["errors"][0]["reason"] == "storageQuotaExceeded"
        assert _snapshot(fake_drive, fid) == before
        got = c.get(f"/drive/v3/files/{fid}", params={"fields": "name,version,parents"}).json()
        assert got == {"name": "n1.txt", "version": "1", "parents": [fake_drive.root_id(ALICE)]}
        assert c.get("/drive/v3/changes", params={"pageToken": t}).json()["changes"] == []


def test_quota_counts_against_the_owner_after_a_move_into_a_shared_drive(fake_drive):
    a = fake_drive.actor(ALICE)
    did = fake_drive.add_shared_drive("SD", ALICE)
    fid = a.create_file("n1.txt", b"x")
    fake_drive.store.users[ALICE].quota_limit = 10
    with client(fake_drive) as c:
        body, headers = _multipart({}, b"y" * 100)
        r = c.patch(f"/upload/drive/v3/files/{fid}",
                    params={"uploadType": "multipart", "addParents": did, "removeParents": "root",
                            "supportsAllDrives": "true", "fields": "driveId,size"},
                    content=body, headers=headers)
        assert r.status_code == 200, r.text
        assert r.json() == {"driveId": did, "size": "100"}


def test_content_upload_to_a_folder_is_rejected_without_side_effects(fake_drive):
    a = fake_drive.actor(ALICE)
    d = a.create_folder("d")
    before = _snapshot(fake_drive, d)
    with client(fake_drive) as c:
        body, headers = _multipart({"name": "renamed"}, b"data")
        r = c.patch(f"/upload/drive/v3/files/{d}", params={"uploadType": "multipart"}, content=body, headers=headers)
        assert r.status_code in (400, 403), r.text
    assert _snapshot(fake_drive, d) == before
