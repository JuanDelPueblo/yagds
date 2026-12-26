"""Shared fixtures.

The autouse network guard makes every test fail closed: any attempt to
resolve or connect to a non-loopback address (googleapis.com included)
raises immediately, so no test can reach real Google by accident.
"""

from __future__ import annotations

import ipaddress
import socket
from typing import Any

import pytest

ALICE = "alice@example.test"
BOB = "bob@example.test"

_LOCAL_NAMES = {"localhost", "localhost.localdomain", "ip6-localhost"}


def _is_local_host(host: Any) -> bool:
    if host is None:
        return True
    if isinstance(host, bytes):
        host = host.decode("ascii", "replace")
    host = str(host).strip("[]")
    if host in _LOCAL_NAMES or host == "":
        return True
    try:
        return ipaddress.ip_address(host.split("%")[0]).is_loopback
    except ValueError:
        return False


class ExternalNetworkBlocked(OSError):
    pass


@pytest.fixture(autouse=True)
def _no_external_network(monkeypatch: pytest.MonkeyPatch) -> None:
    real_getaddrinfo = socket.getaddrinfo
    real_connect = socket.socket.connect
    real_connect_ex = socket.socket.connect_ex

    def guarded_getaddrinfo(host: Any, *a: Any, **kw: Any) -> Any:
        if not _is_local_host(host):
            raise ExternalNetworkBlocked(f"test tried to resolve non-loopback host {host!r}")
        return real_getaddrinfo(host, *a, **kw)

    def _check(sock: socket.socket, address: Any) -> None:
        if sock.family in (socket.AF_INET, socket.AF_INET6):
            host = address[0] if isinstance(address, tuple) else address
            if not _is_local_host(host):
                raise ExternalNetworkBlocked(f"test tried to connect to non-loopback address {address!r}")

    def guarded_connect(self: socket.socket, address: Any) -> Any:
        _check(self, address)
        return real_connect(self, address)

    def guarded_connect_ex(self: socket.socket, address: Any) -> Any:
        _check(self, address)
        return real_connect_ex(self, address)

    monkeypatch.setattr(socket, "getaddrinfo", guarded_getaddrinfo)
    monkeypatch.setattr(socket.socket, "connect", guarded_connect)
    monkeypatch.setattr(socket.socket, "connect_ex", guarded_connect_ex)


@pytest.fixture(autouse=True)
def _isolated_home(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point HOME, the XDG dirs, the yagds config dir and the socket path
    at a fresh temporary directory, so no in-process test can read or write
    the invoking user's real ~/.config/yagds (or any other real dotfile)."""
    home = tmp_path_factory.mktemp("home")
    for sub in (".config", ".cache", ".local/share", ".local/state", "run"):
        (home / sub).mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(home / ".config"))
    monkeypatch.setenv("XDG_CACHE_HOME", str(home / ".cache"))
    monkeypatch.setenv("XDG_DATA_HOME", str(home / ".local/share"))
    monkeypatch.setenv("XDG_STATE_HOME", str(home / ".local/state"))
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(home / "run"))
    monkeypatch.setenv("YAGDS_CONFIG_DIR", str(home / ".config" / "yagds"))
    monkeypatch.setenv("YAGDS_SOCKET_PATH", str(home / "run" / "yagds.sock"))


@pytest.fixture
def fake_drive():
    """A running fake Drive with one user (ALICE). Fails the test if the
    fake hit an internal error while serving."""
    from tests.fakedrive import FakeDrive

    fake = FakeDrive(seed=1234)
    fake.add_user(ALICE, "Alice Example")
    fake.start()
    try:
        yield fake
    finally:
        fake.stop()
    assert not fake.internal_errors, "fake drive internal errors:\n" + "\n".join(fake.internal_errors)


# -- one temp root per test session -------------------------------------------------
# Several pytest sessions run on this machine at once (parallel agents, each
# in its own worktree). pytest's default numbered basetemp is shared per user
# and each session prunes all but the newest three, so one session can remove
# or reuse another's directories. Every session therefore gets its own root,
# named after its process id and removed when the session ends (the system
# temp dir is often RAM-backed, and a session can write a gigabyte). Set
# YAGDS_KEEP_TMP=1 to keep it for debugging. A session that was killed
# cannot clean up, so each new session first removes roots of this suite
# whose process no longer exists; it never touches anything else.

_ROOT_PREFIX = "yagds-pytest-pid"


def _remove_dead_session_roots(tmp: str) -> None:
    import os
    import shutil

    try:
        names = os.listdir(tmp)
    except OSError:
        return
    for name in names:
        if not name.startswith(_ROOT_PREFIX):
            continue
        pid = name[len(_ROOT_PREFIX):].split("-", 1)[0]
        if not pid.isdigit() or os.path.exists(f"/proc/{pid}"):
            continue
        path = os.path.join(tmp, name)
        try:
            if os.lstat(path).st_uid == os.getuid() and not os.path.islink(path):
                shutil.rmtree(path, ignore_errors=True)
        except OSError:
            pass


def pytest_configure(config: Any) -> None:
    if hasattr(config, "workerinput") or config.option.basetemp:
        return  # an xdist worker (the controller chose), or chosen by the caller
    import os
    import tempfile

    tmp = tempfile.gettempdir()
    _remove_dead_session_roots(tmp)
    root = tempfile.mkdtemp(prefix=f"{_ROOT_PREFIX}{os.getpid()}-", dir=tmp)
    config.option.basetemp = root + "/t"
    config._yagds_basetemp_root = root


def pytest_sessionfinish(session: Any, exitstatus: int) -> None:
    import os

    root = getattr(session.config, "_yagds_basetemp_root", None)
    if root and not os.environ.get("YAGDS_KEEP_TMP"):
        import shutil

        shutil.rmtree(root, ignore_errors=True)
