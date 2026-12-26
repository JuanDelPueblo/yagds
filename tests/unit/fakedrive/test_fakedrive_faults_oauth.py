"""Fault injection, request log, /_control/ API, OAuth flows and the
standalone `python -m tests.fakedrive` entry point."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from tests.conftest import ALICE

PROJECT = Path(__file__).resolve().parents[3]


def client(fake, email=ALICE):
    return httpx.Client(base_url=fake.base_url, headers={"Authorization": f"Bearer {fake.token_for(email)}"}, timeout=10)


def reason(r):
    return r.json()["error"]["errors"][0]["reason"]


# -- faults -------------------------------------------------------------------------


def test_429_with_and_without_retry_after(fake_drive):
    fake_drive.faults.error("rateLimit429", path=r"^/drive/v3/files$", retry_after=7)
    fake_drive.faults.error("rateLimit429", path=r"^/drive/v3/files$")
    with client(fake_drive) as c:
        r = c.get("/drive/v3/files")
        assert r.status_code == 429 and r.headers["Retry-After"] == "7" and reason(r) == "rateLimitExceeded"
        r = c.get("/drive/v3/files")
        assert r.status_code == 429 and "Retry-After" not in r.headers
        assert c.get("/drive/v3/files").status_code == 200


@pytest.mark.parametrize(
    "preset,status,why",
    [
        ("userRateLimitExceeded", 403, "userRateLimitExceeded"),
        ("rateLimitExceeded", 403, "rateLimitExceeded"),
        ("storageQuotaExceeded", 403, "storageQuotaExceeded"),
        ("backendError", 500, "backendError"),
        ("serviceUnavailable", 503, "backendError"),
        ("authError", 401, "authError"),
        ("invalidPageToken410", 410, "invalid"),
    ],
)
def test_error_presets(fake_drive, preset, status, why):
    fake_drive.faults.error(preset, method="GET")
    with client(fake_drive) as c:
        r = c.get("/drive/v3/files")
        assert r.status_code == status and reason(r) == why
        assert r.json()["error"]["code"] == status


def test_fail_nth_matching_request_for_times(fake_drive):
    fake_drive.faults.error("backendError", method="GET", path=r"^/drive/v3/files/", nth=2, times=2)
    with client(fake_drive) as c:
        rid = fake_drive.root_id(ALICE)
        # non-matching paths are unaffected and do not count
        assert c.get("/drive/v3/files").status_code == 200
        codes = [c.get(f"/drive/v3/files/{rid}").status_code for _ in range(5)]
        assert codes == [200, 500, 500, 200, 200]


def test_query_matching(fake_drive):
    fake_drive.add_fault(action="error", preset="backendError", query={"alt": "media"}, times=None)
    fid = fake_drive.actor(ALICE).create_file("f", b"abc")
    with client(fake_drive) as c:
        assert c.get(f"/drive/v3/files/{fid}").status_code == 200
        assert c.get(f"/drive/v3/files/{fid}", params={"alt": "media"}).status_code == 500
        assert c.get(f"/drive/v3/files/{fid}", params={"alt": "media"}).status_code == 500


def test_dropped_connection(fake_drive):
    fake_drive.add_fault(action="drop", path=r"^/drive/v3/files$")
    with client(fake_drive) as c:
        with pytest.raises(httpx.HTTPError):
            c.get("/drive/v3/files")
        assert c.get("/drive/v3/files").status_code == 200
    assert fake_drive.requests(path=r"^/drive/v3/files$")[0].fault.endswith(":drop")


def test_truncated_download(fake_drive):
    data = os.urandom(100_000)
    fid = fake_drive.actor(ALICE).create_file("big", data)
    fake_drive.add_fault(action="truncate", query={"alt": "media"}, after_bytes=40_000)
    with client(fake_drive) as c:
        with pytest.raises(httpx.HTTPError):
            c.get(f"/drive/v3/files/{fid}", params={"alt": "media"})
        # resume with Range from where the client got to
        r = c.get(f"/drive/v3/files/{fid}", params={"alt": "media"}, headers={"Range": "bytes=40000-"})
        assert r.status_code == 206 and r.content == data[40_000:]


def test_corrupted_download(fake_drive):
    data = os.urandom(10_000)
    fid = fake_drive.actor(ALICE).create_file("big", data)
    rule = fake_drive.add_fault(action="corrupt", query={"alt": "media"}, after_bytes=1234, times=None)
    with client(fake_drive) as c:
        for _ in range(2):
            r = c.get(f"/drive/v3/files/{fid}", params={"alt": "media"})
            assert r.status_code == 200 and len(r.content) == len(data)
            assert r.content != data
            assert r.content[:1234] == data[:1234] and r.content[1235:] == data[1235:]
            assert r.content[1234] == data[1234] ^ 0xFF
        meta = c.get(f"/drive/v3/files/{fid}", params={"fields": "md5Checksum"}).json()
        assert meta["md5Checksum"] == hashlib.md5(data).hexdigest()
    assert rule.fired == 2


def test_slow_response(fake_drive):
    fake_drive.add_fault(action="delay", seconds=0.3, path=r"^/drive/v3/about$")
    with client(fake_drive) as c:
        with pytest.raises(httpx.TimeoutException):
            c.get("/drive/v3/about", params={"fields": "user"}, timeout=0.05)
        t0 = time.monotonic()
        assert c.get("/drive/v3/about", params={"fields": "user"}).status_code == 200
        assert time.monotonic() - t0 < 0.25


def test_hold_waits_for_the_release_and_answers_with_what_changed_meanwhile(fake_drive):
    import threading

    rule = fake_drive.add_fault(action="hold", path=r"^/drive/v3/files$")
    done = threading.Event()
    got = {}

    def ask():
        with client(fake_drive) as c:
            got["names"] = [f["name"] for f in c.get("/drive/v3/files", params={"fields": "files(name)"}).json()["files"]]
        done.set()

    t = threading.Thread(target=ask)
    t.start()
    deadline = time.monotonic() + 5
    while rule.fired < 1 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert rule.fired == 1 and not done.wait(0.3), "the request is held"
    fake_drive.actor(ALICE).create_file("made-while-held", b"x")
    rule.release()
    assert done.wait(5)
    t.join()
    assert got["names"] == ["made-while-held"], "the answer is built after the release"


def test_stopping_the_fake_ends_every_hold_even_of_a_removed_rule(fake_drive):
    """A test that fails before it releases its hold must not leave the
    request held for the hold's whole time (600 s in some tests): stop()
    ends every hold, also of a rule that was removed meanwhile."""
    import threading

    rule = fake_drive.add_fault(action="hold", seconds=600, path=r"^/drive/v3/files$")
    done = threading.Event()

    def ask():
        try:
            with client(fake_drive) as c:
                c.get("/drive/v3/files", params={"fields": "files(name)"})
        except httpx.HTTPError:
            pass  # the server went away: the answer is not what is checked
        done.set()

    t = threading.Thread(target=ask, daemon=True)
    t.start()
    deadline = time.monotonic() + 30
    while rule.holding < 1 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert rule.holding == 1, "the request is not held"
    fake_drive.faults.clear()  # removed: no longer listed, but the request still waits in it
    fake_drive.stop()
    deadline = time.monotonic() + 30
    while rule.holding and time.monotonic() < deadline:
        time.sleep(0.01)
    assert rule.holding == 0 and rule.released_holds == 1, "the hold outlived the fake"
    assert done.wait(30)


def _slow_client(fake):
    """A client that waits for an answer far longer than any hold here: the
    timeouts are backstops, never what a check rests on."""
    return httpx.Client(base_url=fake.base_url, headers={"Authorization": f"Bearer {fake.token_for(ALICE)}"},
                        timeout=120)


def test_hold_reply_applies_the_request_at_once_and_answers_on_the_release(fake_drive):
    import threading

    # Not used up by the first match (times=None): the later request below
    # matches it again and is answered at once, because a release is for good.
    rule = fake_drive.add_fault(action="hold_reply", method="POST", path=r"^/drive/v3/files$", times=None,
                                seconds=600)
    got = {}

    def make():
        with _slow_client(fake_drive) as c:
            r = c.post("/drive/v3/files", json={"name": "made", "mimeType": "application/vnd.google-apps.folder"})
            got["id"] = r.json()["id"]
        got["answered"] = time.monotonic()

    t = threading.Thread(target=make)
    t.start()
    try:
        # The fake itself says that it holds the answer: the request is in
        # the rule's hold, which comes after the request was applied and
        # logged and before anything is sent. A slow answer is not that.
        deadline = time.monotonic() + 120  # a backstop
        while rule.holding != 1 and t.is_alive() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert rule.holding == 1, "the answer is held"
        made = [fid for fid, f in fake_drive.store.files.items() if f.name == "made"]
        assert len(made) == 1, "the request is applied before the answer"
        assert rule.fired == 1 and fake_drive.requests("POST", r"^/drive/v3/files$")[0].status == 200
        assert "answered" not in got and rule.released_holds == 0
        released = time.monotonic()
    finally:
        rule.release()
        t.join(120)
    assert got["answered"] >= released and got["id"] == made[0]
    assert (rule.holding, rule.released_holds, rule.expired_holds) == (0, 1, 0)
    # The fake's own times: the answer was sent only after its hold ended
    # (not sent first and held afterwards, which a slow client could hide).
    first = fake_drive.requests("POST", r"^/drive/v3/files$")[0]
    # The fake notes the time right after the send; the client can have the
    # answer a moment before that line has run.
    deadline = time.monotonic() + 120  # a backstop
    while first.replied is None and time.monotonic() < deadline:
        time.sleep(0.01)
    assert first.replied is not None and first.replied >= rule.hold_ended[0] >= released
    with _slow_client(fake_drive) as c:
        assert c.post("/drive/v3/files", json={"name": "later"}).status_code == 200
    assert rule.fired == 2, "the later request matched the rule and was answered once it was released"
    assert (rule.released_holds, rule.expired_holds) == (2, 0)


def test_hold_reply_gives_up_after_its_seconds(fake_drive):
    rule = fake_drive.add_fault(action="hold_reply", method="GET", path=r"^/drive/v3/about$", seconds=1.0)
    with _slow_client(fake_drive) as c:
        t0 = time.monotonic()
        assert c.get("/drive/v3/about", params={"fields": "user"}).status_code == 200
        # The fake says the hold ran out by itself, and that takes its second.
        assert (rule.holding, rule.released_holds, rule.expired_holds) == (0, 0, 1)
        assert time.monotonic() - t0 >= 1.0


def test_token_revocation_mid_session(fake_drive):
    tokens = fake_drive.issue_tokens(ALICE)
    with httpx.Client(base_url=fake_drive.base_url, headers={"Authorization": f"Bearer {tokens['access_token']}"}) as c:
        assert c.get("/drive/v3/files").status_code == 200
        r = httpx.post(fake_drive.urls["revoke"], data={"token": tokens["refresh_token"]})
        assert r.status_code == 200
        assert c.get("/drive/v3/files").status_code == 401
    r = httpx.post(fake_drive.urls["token"], data={
        "grant_type": "refresh_token", "refresh_token": tokens["refresh_token"],
        "client_id": fake_drive.client_id, "client_secret": fake_drive.client_secret,
    })
    assert r.status_code == 400 and r.json()["error"] == "invalid_grant"


# -- request log -----------------------------------------------------------------------


def test_request_log_records_params_headers_and_body(fake_drive):
    with client(fake_drive) as c:
        c.post("/drive/v3/files", json={"name": "x", "modifiedTime": "2020-01-01T00:00:00.000Z"},
               params={"supportsAllDrives": "true"})
        c.get("/drive/v3/nothing-here")
    creates = fake_drive.requests("POST", r"^/drive/v3/files$")
    assert len(creates) == 1
    e = creates[0]
    assert e.param("supportsAllDrives") == "true"
    assert e.body_json["modifiedTime"] == "2020-01-01T00:00:00.000Z"
    assert e.headers["authorization"].startswith("Bearer ")
    assert e.status == 200 and e.user == ALICE
    assert fake_drive.requests(path="nothing-here")[0].status == 404


# -- control API over HTTP -----------------------------------------------------------------


def test_control_api(fake_drive):
    ctl = fake_drive.urls["control"]
    r = httpx.post(f"{ctl}/users", json={"email": "carol@example.test"})
    assert r.status_code == 200
    tok = httpx.post(f"{ctl}/tokens", json={"email": "carol@example.test"}).json()["access_token"]
    r = httpx.post(f"{ctl}/actor", json={"as": "carol@example.test", "op": "create_file",
                                         "args": {"name": "c.txt", "content_b64": base64.b64encode(b"hi").decode()}})
    fid = r.json()["result"]
    r = httpx.post(f"{ctl}/faults", json={"action": "error", "preset": "backendError", "path": "^/drive/v3/files/"})
    assert r.status_code == 200
    h = {"Authorization": f"Bearer {tok}"}
    assert httpx.get(f"{fake_drive.base_url}/drive/v3/files/{fid}", headers=h).status_code == 500
    assert httpx.get(f"{fake_drive.base_url}/drive/v3/files/{fid}", headers=h).status_code == 200
    log = httpx.get(f"{ctl}/log").json()
    assert [e["status"] for e in log if e["path"] == f"/drive/v3/files/{fid}"] == [500, 200]
    tree = httpx.get(f"{ctl}/tree", params={"email": "carol@example.test"}).json()
    assert tree["c.txt"]["md5"] == hashlib.md5(b"hi").hexdigest()
    httpx.post(f"{ctl}/tokens/expire")
    assert httpx.get(f"{fake_drive.base_url}/drive/v3/files/{fid}", headers=h).status_code == 401
    assert httpx.post(f"{ctl}/actor", json={"as": ALICE, "op": "_require_organizer", "args": {}}).status_code == 400


# -- OAuth --------------------------------------------------------------------------------------


def _pkce():
    verifier = base64.urlsafe_b64encode(os.urandom(40)).decode().rstrip("=")
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
    return verifier, challenge


def _authorize(fake, redirect="http://127.0.0.1:53682/", **extra):
    verifier, challenge = _pkce()
    params = {
        "client_id": fake.client_id, "redirect_uri": redirect, "response_type": "code",
        "scope": "https://www.googleapis.com/auth/drive openid email", "state": "xyz",
        "access_type": "offline", "code_challenge": challenge, "code_challenge_method": "S256",
    }
    params.update(extra)
    r = httpx.get(fake.urls["auth"], params=params, follow_redirects=False)
    return r, verifier


def test_headless_authorization_code_flow_with_pkce(fake_drive):
    r, verifier = _authorize(fake_drive)
    assert r.status_code == 302
    loc = urlsplit(r.headers["Location"])
    assert f"{loc.scheme}://{loc.netloc}{loc.path}" == "http://127.0.0.1:53682/"
    q = parse_qs(loc.query)
    assert q["state"] == ["xyz"]
    code = q["code"][0]
    form = {"grant_type": "authorization_code", "code": code, "redirect_uri": "http://127.0.0.1:53682/",
            "client_id": fake_drive.client_id, "client_secret": fake_drive.client_secret, "code_verifier": verifier}
    r = httpx.post(fake_drive.urls["token"], data=form)
    assert r.status_code == 200, r.text
    tok = r.json()
    assert tok["token_type"] == "Bearer" and tok["expires_in"] == 3599
    assert {"access_token", "refresh_token", "scope", "id_token"} <= set(tok)
    # code is single-use
    r = httpx.post(fake_drive.urls["token"], data=form)
    assert r.status_code == 400 and r.json()["error"] == "invalid_grant"
    # access token works; userinfo answers
    h = {"Authorization": f"Bearer {tok['access_token']}"}
    assert httpx.get(fake_drive.urls["drive_api"] + "/files", headers=h).status_code == 200
    ui = httpx.get(fake_drive.urls["userinfo"], headers=h).json()
    assert ui["email"] == ALICE and ui["email_verified"] is True and "sub" in ui
    # refresh grant mints a new access token and no new refresh token
    r = httpx.post(fake_drive.urls["token"], data={
        "grant_type": "refresh_token", "refresh_token": tok["refresh_token"],
        "client_id": fake_drive.client_id, "client_secret": fake_drive.client_secret,
    })
    assert r.status_code == 200 and "refresh_token" not in r.json()
    assert r.json()["access_token"] != tok["access_token"]


def test_second_consent_without_prompt_gives_no_refresh_token(fake_drive):
    def run(**extra):
        r, verifier = _authorize(fake_drive, **extra)
        code = parse_qs(urlsplit(r.headers["Location"]).query)["code"][0]
        response = httpx.post(fake_drive.urls["token"], data={
            "grant_type": "authorization_code", "code": code, "redirect_uri": "http://127.0.0.1:53682/",
            "client_id": fake_drive.client_id, "client_secret": fake_drive.client_secret, "code_verifier": verifier,
        })
        assert response.status_code == 200
        tokens = response.json()
        assert tokens["access_token"]
        return tokens

    assert "refresh_token" in run()
    assert "refresh_token" not in run()
    assert "refresh_token" in run(prompt="consent")


def test_oauth_errors(fake_drive):
    r, verifier = _authorize(fake_drive)
    code = parse_qs(urlsplit(r.headers["Location"]).query)["code"][0]
    base = {"grant_type": "authorization_code", "code": code, "redirect_uri": "http://127.0.0.1:53682/",
            "client_id": fake_drive.client_id, "client_secret": fake_drive.client_secret}
    r = httpx.post(fake_drive.urls["token"], data=dict(base, code_verifier="wrong"))
    assert r.json()["error"] == "invalid_grant"
    r = httpx.post(fake_drive.urls["token"], data=dict(base, redirect_uri="http://127.0.0.1:1/", code_verifier=verifier))
    assert r.json()["error"] == "redirect_uri_mismatch"
    r = httpx.post(fake_drive.urls["token"], data=dict(base, client_id="other"))
    assert r.status_code == 401 and r.json()["error"] == "invalid_client"
    r = httpx.post(fake_drive.urls["token"], data=dict(base, grant_type="password"))
    assert r.json()["error"] == "unsupported_grant_type"
    # expired code
    r2, v2 = _authorize(fake_drive)
    code2 = parse_qs(urlsplit(r2.headers["Location"]).query)["code"][0]
    fake_drive.clock.advance(601)
    r = httpx.post(fake_drive.urls["token"], data=dict(base, code=code2, code_verifier=v2))
    assert r.json()["error"] == "invalid_grant"
    # non-loopback redirect and denial
    r, _ = _authorize(fake_drive, redirect="https://evil.example/cb")
    assert r.status_code == 400
    fake_drive.oauth.deny_next = 1
    r, _ = _authorize(fake_drive)
    q = parse_qs(urlsplit(r.headers["Location"]).query)
    assert q["error"] == ["access_denied"] and q["state"] == ["xyz"]


def test_refresh_after_access_token_expiry(fake_drive):
    tokens = fake_drive.issue_tokens(ALICE, expires_in=10)
    h = {"Authorization": f"Bearer {tokens['access_token']}"}
    fake_drive.clock.advance(11)
    assert httpx.get(fake_drive.urls["drive_api"] + "/files", headers=h).status_code == 401
    r = httpx.post(fake_drive.urls["token"], data={
        "grant_type": "refresh_token", "refresh_token": tokens["refresh_token"],
        "client_id": fake_drive.client_id, "client_secret": fake_drive.client_secret,
    })
    h = {"Authorization": f"Bearer {r.json()['access_token']}"}
    assert httpx.get(fake_drive.urls["drive_api"] + "/files", headers=h).status_code == 200


# -- standalone -----------------------------------------------------------------------------------


def test_python_dash_m_entry_point(tmp_path):
    env = dict(os.environ, HOME=str(tmp_path), XDG_CONFIG_HOME=str(tmp_path / "cfg"))
    proc = subprocess.Popen(
        [sys.executable, "-m", "tests.fakedrive", "--user", "u@example.test", "--shared-drive", "Team:u@example.test"],
        cwd=PROJECT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, text=True,
    )
    try:
        line = proc.stdout.readline()
        info = json.loads(line)
        tok = info["users"]["u@example.test"]["access_token"]
        r = httpx.get(info["urls"]["drive_api"] + "/drives", headers={"Authorization": f"Bearer {tok}"}, timeout=5)
        assert r.status_code == 200 and r.json()["drives"][0]["name"] == "Team"
    finally:
        proc.terminate()
        proc.wait(timeout=5)


def test_raw_html_error_body_fault(fake_drive):
    fake_drive.add_fault(action="error", status=502, raw_body="<html><body>Bad Gateway</body></html>",
                         path=r"^/drive/v3/about$", retry_after=2)
    with client(fake_drive) as c:
        r = c.get("/drive/v3/about", params={"fields": "user"})
        assert r.status_code == 502
        assert r.headers["content-type"].startswith("text/html")
        assert r.headers["retry-after"] == "2"
        assert r.text == "<html><body>Bad Gateway</body></html>"
        assert c.get("/drive/v3/about", params={"fields": "user"}).status_code == 200


def test_options_over_control_api(fake_drive):
    base = fake_drive.base_url + "/_control/options"
    r = httpx.post(base, json={"shared_drive_file_changes_in_user_feed": True}, timeout=10)
    assert r.status_code == 200 and r.json()["shared_drive_file_changes_in_user_feed"] is True
    assert fake_drive.options.shared_drive_file_changes_in_user_feed is True
    assert httpx.post(base, json={"no_such_option": 1}, timeout=10).status_code == 400


# -- clients that reset the connection ---------------------------------------------


def _rst_close(sock):
    import socket
    import struct

    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    sock.close()


@pytest.mark.parametrize("when", ["before_the_request", "inside_the_request", "before_the_answer"])
def test_a_client_that_resets_its_connection_leaves_no_traceback_and_no_internal_error(fake_drive, capfd, when, monkeypatch):
    """A killed daemon, a fault rule or a test that closes early resets the
    fake's connection. The default `socketserver` error handler printed a
    traceback to `sys.stderr` from the handler thread, at any later moment:
    into the CliRunner output of whatever test then ran (issue #21)."""
    import socket

    from tests.e2e.helpers import wait_until

    server = fake_drive._server
    s = socket.create_connection(("127.0.0.1", fake_drive.port), timeout=10)
    wait_until(lambda: len(server._conns) == 1, message="the fake did not accept the connection")
    if when == "inside_the_request":
        s.sendall(b"GET /drive/v3/about HTTP/1.1\r\nHost: x")
    elif when == "before_the_answer":
        handler = server.RequestHandlerClass
        send = handler._send

        def reset_before_send(request, *args, **kwargs):
            _rst_close(s)
            return send(request, *args, **kwargs)

        monkeypatch.setattr(handler, "_send", reset_before_send)
        s.sendall(f"GET /drive/v3/about HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {fake_drive.token_for(ALICE)}"
                  "\r\n\r\n".encode())
    if when != "before_the_answer":
        _rst_close(s)
    wait_until(lambda: not server._conns, message="the fake did not finish with the connection")
    assert s.fileno() == -1
    out, err = capfd.readouterr()
    assert (out, err) == ("", "")
    assert fake_drive.internal_errors == []


def test_an_error_that_is_not_a_connection_error_still_fails_the_test(fake_drive):
    """Only connection errors are ignored: anything else in the server (not
    the handler) becomes an internal error, which the fixture reports."""
    server = fake_drive._server
    try:
        raise ValueError("boom")
    except ValueError:
        server.handle_error(None, ("127.0.0.1", 1))
    assert len(fake_drive.internal_errors) == 1 and "ValueError: boom" in fake_drive.internal_errors[0]
    fake_drive.internal_errors.clear()
