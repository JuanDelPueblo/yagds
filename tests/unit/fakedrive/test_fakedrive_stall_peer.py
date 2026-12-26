"""Fake Drive: the `stall` fault and the request log's peer_port."""

from __future__ import annotations

import os
import time

import httpx
import pytest

from tests.conftest import ALICE


def _client(fake, **kw):
    return httpx.Client(base_url=fake.base_url, headers={"Authorization": f"Bearer {fake.token_for(ALICE)}"}, **kw)


def test_stall_sends_part_of_the_body_then_nothing(fake_drive):
    data = os.urandom(100_000)
    fid = fake_drive.actor(ALICE).create_file("big", data)
    rule = fake_drive.add_fault(action="stall", query={"alt": "media"}, after_bytes=30_000, seconds=5.0)
    got = bytearray()
    t0 = time.monotonic()
    with _client(fake_drive, timeout=httpx.Timeout(10.0, read=0.5)) as c:
        with pytest.raises(httpx.ReadTimeout):
            with c.stream("GET", f"/drive/v3/files/{fid}", params={"alt": "media"}) as r:
                assert r.status_code == 200 and r.headers["Content-Length"] == str(len(data))
                for piece in r.iter_bytes():
                    got.extend(piece)
        assert time.monotonic() - t0 < 4, "the client gave up on its own read timeout"
        assert bytes(got) == data[:30_000]
        assert rule.fired == 1
        # The next request is served normally and can resume with Range.
        r = c.get(f"/drive/v3/files/{fid}", params={"alt": "media"}, headers={"Range": "bytes=30000-"})
        assert r.status_code == 206 and r.content == data[30_000:]


def test_peer_port_tells_kept_alive_connections_apart(fake_drive):
    with _client(fake_drive, timeout=10) as c:
        for _ in range(3):
            assert c.get("/drive/v3/about", params={"fields": "user"}).status_code == 200
    with _client(fake_drive, timeout=10) as c:
        assert c.get("/drive/v3/about", params={"fields": "user"}).status_code == 200
    ports = [e.peer_port for e in fake_drive.requests("GET", path=r"^/drive/v3/about$")]
    assert len(ports) == 4 and all(ports)
    assert len(set(ports[:3])) == 1, "one client, one kept-alive connection"
    assert ports[3] != ports[0], "a new client opens a new connection"


@pytest.mark.parametrize("sent", [b"", b'{"name": "a.t'])
def test_a_request_whose_body_never_fully_arrives_is_not_applied(fake_drive, sent):
    """A client killed after sending a files.create's headers (and maybe part
    of its body): an HTTP server never hands Drive an incomplete request, so
    nothing is created. Before, the fake read the missing body as {} and
    made an empty file named 'Untitled', which a restarted yagds then
    downloaded (fuzz seed 211, kill mode)."""
    import socket
    from urllib.parse import urlsplit

    u = urlsplit(fake_drive.base_url)
    before = {f.id for f in fake_drive.store.files.values()}
    with socket.create_connection((u.hostname, u.port), timeout=5) as s:
        s.sendall(b"POST /drive/v3/files?fields=id HTTP/1.1\r\nHost: x\r\n"
                  b"Authorization: Bearer " + fake_drive.token_for(ALICE).encode() + b"\r\n"
                  b"Content-Type: application/json\r\nContent-Length: 200\r\n\r\n" + sent)
        s.shutdown(socket.SHUT_WR)
        assert s.recv(100) == b"", "no reply to an incomplete request"
    t0 = time.monotonic()
    while not fake_drive.requests("POST", path=r"^/drive/v3/files$") and time.monotonic() - t0 < 5:
        time.sleep(0.02)
    (entry,) = fake_drive.requests("POST", path=r"^/drive/v3/files$")
    assert "client_gone" in (entry.fault or "")
    assert {f.id for f in fake_drive.store.files.values()} == before
    assert not [f for f in fake_drive.store.files.values() if f.name == "Untitled"]
