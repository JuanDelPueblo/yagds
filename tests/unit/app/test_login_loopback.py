"""The loopback server of `yagds account add --browser` (AuthManager.login_with_browser).

A browser, a prefetch, an antivirus or a port scanner may connect to the
redirect address and close, reset or say nothing. The login must go on to the
real redirect, and nothing but the command's answer may reach stdout or
stderr (a Python traceback there reaches a user, and breaks a script that
reads `yagds --json account add`).

The server handles one connection at a time in one thread of its own, started
before the browser is opened. After the login (success, timeout, error or
Ctrl-C) nothing of it may stay alive."""

from __future__ import annotations

import http.server
import socket
import socketserver
import struct
import threading
import time
import urllib.parse
from typing import Callable, List

import httpx
import pytest

from tests.conftest import ALICE
from tests.e2e.helpers import wait_until
from yagds.drive import auth
from yagds.core.config import Endpoints
from yagds.core.db import SettingsDB


def rst_close(sock: socket.socket) -> None:
    """Close with a reset (RST) instead of a FIN."""
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    sock.close()


class Browser:
    """Plays the user's browser: gets the login URL from `webbrowser.open`."""

    def __init__(self) -> None:
        self.url_ready = threading.Event()
        self.url = ""
        self.redirect_host_port = ("127.0.0.1", 0)
        self.handled: List[int] = []  # connections the server finished with
        self._lock = threading.Lock()

    def open(self, url: str) -> bool:
        self.url = url
        redirect = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["redirect_uri"][0]
        parts = urllib.parse.urlsplit(redirect)
        self.redirect_host_port = (parts.hostname, parts.port)
        self.url_ready.set()
        return True

    def connect(self) -> socket.socket:
        return socket.create_connection(self.redirect_host_port, timeout=10)

    def consent(self) -> str:
        r = httpx.get(self.url, follow_redirects=False, timeout=10)
        assert r.status_code == 302
        return r.headers["location"]

    def wait_handled(self, n: int) -> None:
        wait_until(lambda: len(self.handled) >= n, timeout=10, message=f"the server finished fewer than {n} connections")


def manager(fake_drive, tmp_path):
    urls = fake_drive.urls
    endpoints = Endpoints(drive_api=urls["drive_api"], upload_api=urls["upload_api"], auth=urls["auth"],
                          token=urls["token"], revoke=urls["revoke"], userinfo=urls["userinfo"])
    db = SettingsDB(tmp_path / "settings.db")
    mgr = auth.AuthManager(client_id=fake_drive.client_id, client_secret=fake_drive.client_secret,
                           config_dir=tmp_path, settings_db=db, endpoints=endpoints)
    return mgr, db


SERVERS: List[auth._LoopbackServer] = []  # every login server of this test, in order


@pytest.fixture(autouse=True)
def _record_servers(monkeypatch):
    """Keep the login servers, to check their listening socket afterwards. (A new
    connection to the port is not a check: under parallel tests another
    process may have taken the same ephemeral port by then.)"""
    SERVERS.clear()
    real_init = auth._LoopbackServer.__init__

    def recording_init(self, *a, **kw):
        real_init(self, *a, **kw)
        SERVERS.append(self)

    monkeypatch.setattr(auth._LoopbackServer, "__init__", recording_init)
    yield
    SERVERS.clear()


def assert_nothing_of_the_server_is_left(browser: "Browser") -> None:
    """After the login: no thread of the server is alive and its listening socket
    is closed."""
    mine = [srv for srv in SERVERS if srv.server_address[1] == browser.redirect_host_port[1]]
    assert len(mine) == 1, mine
    assert mine[0].socket.fileno() == -1, "the listening socket is still open"
    assert not mine[0]._thread.is_alive()


@pytest.fixture
def login(fake_drive, tmp_path, monkeypatch):
    """Run login_with_browser in a thread against the fake; returns (browser, result)."""
    fake_drive.oauth.consent_user = ALICE
    browser = Browser()
    monkeypatch.setattr(auth.webbrowser, "open", browser.open)
    # TCPServer.shutdown_request runs when a connection's handling is over
    # (after handle_error).
    real_shutdown_request = socketserver.TCPServer.shutdown_request

    def counted(self, request):
        real_shutdown_request(self, request)
        if self.server_address[1] == browser.redirect_host_port[1]:  # not the fake's connections
            with browser._lock:
                browser.handled.append(1)

    monkeypatch.setattr(socketserver.TCPServer, "shutdown_request", counted)
    mgr, db = manager(fake_drive, tmp_path)
    result: dict = {}

    def run() -> None:
        try:
            result["account"] = mgr.login_with_browser(timeout=15.0, open_browser=True)
        except BaseException as exc:  # noqa: BLE001 - handed to the test
            result["error"] = exc

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    assert browser.url_ready.wait(10)
    try:
        yield browser, result
    finally:
        thread.join(30)
        db.close()
    assert not thread.is_alive()
    assert_nothing_of_the_server_is_left(browser)


def finish(browser: Browser, result: dict) -> None:
    """Send the real redirect and wait for the login to end."""
    with httpx.Client(timeout=10) as c:
        assert c.get(browser.consent()).status_code == 200
    wait_until(lambda: result, timeout=15, message='the login did not end')
    assert "error" not in result, result.get("error")
    assert result["account"].email == ALICE


def no_output(capfd) -> None:
    out, err = capfd.readouterr()  # the fds, and with them sys.stdout and sys.stderr
    assert (out, err) == ("", ""), (out, err)


def hostile_reset_before_the_request(b: Browser) -> None:
    rst_close(b.connect())


def hostile_reset_after_part_of_the_request(b: Browser) -> None:
    s = b.connect()
    s.sendall(b"GET /?code=x HTTP/1.1\r\nHost: 127.0.0")
    rst_close(s)


def hostile_close_without_a_word(b: Browser) -> None:
    """A guard, not a reproduction: a plain close (EOF) was silent in the old code too."""
    b.connect().close()


@pytest.mark.parametrize("hostile", [
    hostile_reset_before_the_request,
    hostile_reset_after_part_of_the_request,
    hostile_close_without_a_word,
])
def test_a_connection_that_resets_or_closes_early_prints_nothing_and_the_login_goes_on(
        login, capfd, hostile: Callable[[Browser], None]):
    browser, result = login
    for _ in range(3):
        hostile(browser)
    browser.wait_handled(3)
    finish(browser, result)
    no_output(capfd)


def test_a_silent_open_connection_does_not_block_the_real_redirect_and_is_closed(login, capfd, monkeypatch):
    browser, result = login
    monkeypatch.setattr(auth, "LOGIN_CONNECTION_TIMEOUT", 0.3)
    silent = browser.connect()  # a speculative connection: no request, no close
    try:
        finish(browser, result)
        # The server dropped the silent connection (EOF or reset) before it ended.
        silent.settimeout(5)
        try:
            assert silent.recv(1) == b""
        except ConnectionResetError:
            pass
    finally:
        silent.close()
    no_output(capfd)


def test_a_browser_that_goes_away_before_the_answer_is_written_still_completes_the_login(
        login, capfd, monkeypatch):
    browser, result = login

    real_send_response = http.server.BaseHTTPRequestHandler.send_response

    def reset_on_write(self, *a, **kw):
        if self.server.server_address[1] == browser.redirect_host_port[1]:  # not the fake's answers
            raise ConnectionResetError(104, "Connection reset by peer")
        return real_send_response(self, *a, **kw)

    monkeypatch.setattr(http.server.BaseHTTPRequestHandler, "send_response", reset_on_write)
    location = browser.consent()
    try:
        httpx.get(location, timeout=10)
    except httpx.HTTPError:
        pass  # the server hung up without an answer
    wait_until(lambda: result, timeout=15, message='the login did not end')
    assert "error" not in result, result.get("error")
    assert result["account"].email == ALICE
    no_output(capfd)


def test_a_real_reset_right_after_the_redirect_was_sent_still_completes_the_login(login, capfd):
    """A guard with a real reset. Whether the old code fails depends on whether its
    write of the answer happens after the reset arrived, so it is not a
    reproduction; the one above forces that write error."""
    browser, result = login
    location = browser.consent()
    path = location.split(f":{browser.redirect_host_port[1]}", 1)[1]
    s = browser.connect()
    s.sendall(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".encode())
    rst_close(s)  # before the answer is read
    wait_until(lambda: result, timeout=15, message='the login did not end')
    assert "error" not in result, result.get("error")
    assert result["account"].email == ALICE
    no_output(capfd)


def test_an_unexpected_error_in_the_handler_fails_the_login_at_once_and_names_it(login, monkeypatch):
    browser, result = login

    def boom(self):
        raise ValueError("boom in the handler")

    monkeypatch.setattr(auth._LoopbackHandler, "do_GET", boom)
    s = browser.connect()
    s.sendall(b"GET /?code=x HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
    wait_until(lambda: result, timeout=5, message="the login did not fail promptly (its timeout is 15 s)")  # not a time-out
    s.close()
    error = result.get("error")
    assert isinstance(error, auth.AuthError), result
    assert "ValueError" in str(error) and "boom in the handler" in str(error) and "timed out" not in str(error)


def test_a_login_nobody_completes_times_out_and_leaves_nothing_open(fake_drive, tmp_path, monkeypatch):
    browser = Browser()
    monkeypatch.setattr(auth.webbrowser, "open", browser.open)
    mgr, db = manager(fake_drive, tmp_path)
    try:
        with pytest.raises(auth.AuthError, match="timed out after 0.3 seconds"):
            mgr.login_with_browser(timeout=0.3)
    finally:
        db.close()
    assert_nothing_of_the_server_is_left(browser)


def test_ctrl_c_during_the_login_leaves_nothing_open(fake_drive, tmp_path, monkeypatch):
    browser = Browser()

    def interrupted(url):
        browser.open(url)
        raise KeyboardInterrupt

    monkeypatch.setattr(auth.webbrowser, "open", interrupted)
    mgr, db = manager(fake_drive, tmp_path)
    try:
        with pytest.raises(KeyboardInterrupt):
            mgr.login_with_browser(timeout=30)
    finally:
        db.close()
    assert_nothing_of_the_server_is_left(browser)


def test_an_unexpected_error_while_the_answer_is_written_fails_the_login_and_names_it(login, capfd, monkeypatch):
    """Rule: a client's connection error while the answer page is written does not
    fail the login (the redirect arrived); any other exception is a bug in
    yagds's own handler and fails the login, named, instead of going on to the
    token exchange with it unseen. Nothing reaches stdout or stderr."""
    browser, result = login

    real_send_response = http.server.BaseHTTPRequestHandler.send_response

    def broken_page(self, *a, **kw):
        if self.server.server_address[1] == browser.redirect_host_port[1]:  # not the fake's answers
            raise RuntimeError("bug writing the answer page")
        return real_send_response(self, *a, **kw)

    monkeypatch.setattr(http.server.BaseHTTPRequestHandler, "send_response", broken_page)
    location = browser.consent()
    try:
        httpx.get(location, timeout=10)
    except httpx.HTTPError:
        pass  # the server hung up without an answer
    wait_until(lambda: result, timeout=5, message="the login did not fail promptly (its timeout is 15 s)")
    error = result.get("error")
    assert isinstance(error, auth.AuthError), result
    assert "RuntimeError" in str(error) and "bug writing the answer page" in str(error) and "timed out" not in str(error)
    no_output(capfd)


def test_the_redirect_is_answered_while_the_browser_opener_is_still_running(
        fake_drive, tmp_path, monkeypatch, capfd):
    """An opener that runs in the foreground and waits for the confirmation page
    must get it: the server answers, and has the redirect, while
    `webbrowser.open` is still inside its call (it returns only once it has the
    page); the login then completes."""
    fake_drive.oauth.consent_user = ALICE
    browser = Browser()
    opener: dict = {"status": None, "served": None, "returned": False, "error": None}

    def foreground_opener(url: str) -> bool:
        browser.open(url)
        try:
            opener["status"] = httpx.get(browser.consent(), timeout=5).status_code  # blocks until the page arrives
            # Still inside the call: the serving thread has the redirect and has answered.
            server = SERVERS[-1]
            opener["served"] = server.answered.wait(5) and server.redirect_url is not None
        except BaseException as exc:  # noqa: BLE001 - reported by the test
            opener["error"] = exc
        finally:
            opener["returned"] = True
        return True

    monkeypatch.setattr(auth.webbrowser, "open", foreground_opener)
    mgr, db = manager(fake_drive, tmp_path)
    result: dict = {}

    def run() -> None:
        try:
            result["account"] = mgr.login_with_browser(timeout=15.0)
        except BaseException as exc:  # noqa: BLE001 - handed to the test
            result["error"] = exc

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    try:
        wait_until(lambda: result, timeout=15, message="the login did not end")
        # The opener got its page, and the server had answered while the opener was
        # still inside its call. (`login_with_browser` itself returns after the
        # opener does: the same thread calls both.)
        assert opener["status"] == 200 and opener["served"] is True and opener["error"] is None, opener
        assert "error" not in result, result.get("error")
        assert result["account"].email == ALICE
    finally:
        thread.join(30)
        db.close()
    assert not thread.is_alive()
    assert_nothing_of_the_server_is_left(browser)
    no_output(capfd)


def test_a_request_that_completes_after_the_login_deadline_is_not_accepted(fake_drive, tmp_path, monkeypatch):
    """The request is in flight (its last line missing) when the deadline passes.
    The login fails with the timeout message, as on main, even though the
    request is completed afterwards. The setup (consent, connection, the first
    part of the request) is done inside the opener: the login's time starts
    only after the opener returns, so no setup step races the clock."""
    fake_drive.oauth.consent_user = ALICE
    browser = Browser()
    timeout = 0.5
    partial: dict = {}
    real_set_deadline = auth._LoopbackServer.set_deadline

    def recording_set_deadline(self, deadline: float) -> None:
        real_set_deadline(self, deadline)
        partial["deadline"] = deadline  # the one the server really has

    monkeypatch.setattr(auth._LoopbackServer, "set_deadline", recording_set_deadline)

    def opener(url: str) -> bool:
        browser.open(url)
        location = browser.consent()
        path = location.split(f":{browser.redirect_host_port[1]}", 1)[1]
        partial["sock"] = browser.connect()
        partial["sock"].sendall(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n".encode())  # the blank line is missing
        return True

    monkeypatch.setattr(auth.webbrowser, "open", opener)
    mgr, db = manager(fake_drive, tmp_path)
    result: dict = {}

    def run() -> None:
        try:
            result["account"] = mgr.login_with_browser(timeout=timeout)
        except BaseException as exc:  # noqa: BLE001 - handed to the test
            result["error"] = exc

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    try:
        wait_until(lambda: "deadline" in partial and time.monotonic() > partial["deadline"] + 0.3,
                   timeout=10, message="the clock did not pass the deadline the server has")
        try:
            partial["sock"].sendall(b"\r\n")  # the request completes, after the deadline
        except OSError:
            pass  # the server already dropped the connection
        thread.join(30)
    finally:
        if "sock" in partial:
            partial["sock"].close()
        db.close()
    assert not thread.is_alive()
    error = result.get("error")
    assert isinstance(error, auth.AuthError) and str(error) == f"Authorization timed out after {timeout} seconds.", result
    assert_nothing_of_the_server_is_left(browser)


def test_the_server_does_not_accept_a_request_after_the_deadline():
    """The check at the moment a request completes (the thread that closes the
    login may not have run yet)."""
    server = auth._LoopbackServer(("127.0.0.1", 0), "http://127.0.0.1:1/")
    try:
        assert server.accept_redirect("/?code=a")
        server.redirect_url = None
        server.set_deadline(time.monotonic() - 1)
        assert not server.accept_redirect("/?code=b")
        assert server.redirect_url is None
        assert server.connection_timeout() <= 0.001
    finally:
        server.close()


def login_with_requests_inside_the_opener(fake_drive, tmp_path, monkeypatch, make_paths):
    """Run a login whose browser opener (which runs in the foreground) makes
    several requests to the redirect server before it returns. `make_paths(path,
    state)` gives the request targets. Returns (result, [HTTP status of each])."""
    fake_drive.oauth.consent_user = ALICE
    browser = Browser()
    statuses: List[object] = []

    def opener(url: str) -> bool:
        browser.open(url)
        location = browser.consent()
        path = location.split(f":{browser.redirect_host_port[1]}", 1)[1]
        state = urllib.parse.parse_qs(urllib.parse.urlsplit(location).query)["state"][0]
        for target in make_paths(path, state):
            try:  # a read timeout of its own: a hang is a failure, not a stuck test
                statuses.append(httpx.get(f"http://127.0.0.1:{browser.redirect_host_port[1]}{target}", timeout=5).status_code)
            except httpx.HTTPError as exc:
                statuses.append(exc)
        return True

    monkeypatch.setattr(auth.webbrowser, "open", opener)
    mgr, db = manager(fake_drive, tmp_path)
    try:
        try:
            result = {"account": mgr.login_with_browser(timeout=15.0)}
        except auth.AuthError as exc:
            result = {"error": exc}
    finally:
        db.close()
    assert_nothing_of_the_server_is_left(browser)
    return result, statuses


def test_a_second_request_inside_a_foreground_opener_is_answered_too(fake_drive, tmp_path, monkeypatch, capfd):
    """On main both requests get the confirmation page. The server keeps
    answering until the login is closed, not only until the first redirect."""
    result, statuses = login_with_requests_inside_the_opener(
        fake_drive, tmp_path, monkeypatch, lambda path, state: [path, path])
    assert statuses == [200, 200], statuses
    assert "error" not in result, result.get("error")
    assert result["account"].email == ALICE
    no_output(capfd)


def test_the_first_redirect_wins_over_a_later_one_that_carries_an_error(fake_drive, tmp_path, monkeypatch, capfd):
    """Both requests are read and answered (inside the opener, so the login is not
    closed in between); the stored URL is the first one's, the code."""
    result, statuses = login_with_requests_inside_the_opener(
        fake_drive, tmp_path, monkeypatch,
        lambda path, state: [path, f"/?error=access_denied&state={state}"])
    assert statuses == [200, 200], statuses
    assert "error" not in result, result.get("error")
    assert result["account"].email == ALICE
    no_output(capfd)


def test_close_joins_a_serving_thread_that_has_already_ended():
    """However the two threads are scheduled, `close()` joins: the interrupted
    join below must not depend on the thread still running."""
    server = auth._LoopbackServer(("127.0.0.1", 0), "http://127.0.0.1:1/")
    server.start()
    with server._lock:
        server._closed = True
    server._thread.join()  # the serving thread has ended
    assert not server._thread.is_alive()

    def interrupted(timeout=None):
        raise KeyboardInterrupt

    server._thread.join = interrupted  # type: ignore[method-assign]
    with pytest.raises(KeyboardInterrupt):
        server.close()
    assert server.socket.fileno() == -1


def test_ctrl_c_during_the_join_in_close_leaves_the_listener_closed_and_the_thread_ended():
    server = auth._LoopbackServer(("127.0.0.1", 0), "http://127.0.0.1:1/")
    server.start()
    real_join = server._thread.join
    calls: List[object] = []

    def first_call_interrupted(timeout=None):
        calls.append(timeout)
        if len(calls) == 1:
            raise KeyboardInterrupt
        return real_join(timeout)

    server._thread.join = first_call_interrupted  # type: ignore[method-assign]
    try:
        with pytest.raises(KeyboardInterrupt):
            server.close()
        assert server.socket.fileno() == -1
        assert not server._thread.is_alive()  # joined once more, with a bound
        assert len(calls) == 2 and calls[1] is not None, calls
    finally:
        server._thread.join = real_join  # type: ignore[method-assign]
        real_join()


def test_after_an_unexpected_error_the_listener_is_closed_at_once_and_the_login_names_the_error(
        fake_drive, tmp_path, monkeypatch):
    """The serving thread ends after an unexpected error in the handler. An opener
    that requests the page again must be refused at once, not wait for the
    listener nobody serves (for ever, without a read timeout), and the login ends
    with the named error."""
    real_send_response = http.server.BaseHTTPRequestHandler.send_response

    def broken_page(self, *a, **kw):
        if isinstance(self.server, auth._LoopbackServer):
            raise RuntimeError("bug writing the answer page")
        return real_send_response(self, *a, **kw)

    monkeypatch.setattr(http.server.BaseHTTPRequestHandler, "send_response", broken_page)
    result, statuses = login_with_requests_inside_the_opener(
        fake_drive, tmp_path, monkeypatch, lambda path, state: [path, path])
    assert len(statuses) == 2 and all(isinstance(x, httpx.HTTPError) for x in statuses), statuses
    assert not isinstance(statuses[1], httpx.TimeoutException), statuses  # refused or reset, not 5 s of waiting
    error = result.get("error")
    assert isinstance(error, auth.AuthError) and "RuntimeError" in str(error) and "bug writing the answer page" in str(error), result
