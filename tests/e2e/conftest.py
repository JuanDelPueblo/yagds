"""Fixtures for end-to-end tests: a fake Drive, an isolated HOME/XDG
environment, a sync root and the real daemon (`daemon`, see daemon.py).

`IsolatedEnv.env` is the environment every yagds subprocess gets. Besides
HOME and the XDG dirs it carries:

* YAGDS_CONFIG_DIR, YAGDS_SOCKET_PATH (a short path: AF_UNIX limit),
  YAGDS_CLIENT_ID, YAGDS_CLIENT_SECRET;
* YAGDS_DRIVE_API_BASE, YAGDS_UPLOAD_API_BASE, YAGDS_OAUTH_AUTH_URL,
  YAGDS_OAUTH_TOKEN_URL, YAGDS_OAUTH_REVOKE_URL, YAGDS_USERINFO_URL,
  pointing at the fake;
* YAGDS_TEST_MODE=1, with which yagds refuses to start or send a request
  to any non-loopback endpoint;
* fast timers (FAST_TIMINGS); production defaults are unchanged;
* PYTHONPATH starting with tests/e2e/netguard, whose sitecustomize.py
  blocks every non-loopback DNS lookup and socket connection in the child;
* HTTP(S)_PROXY / ALL_PROXY pointing at a closed loopback port with
  NO_PROXY=127.0.0.1,localhost, so a request to a real host fails closed.
"""

from __future__ import annotations

import os
import shutil
import socket
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Dict

import pytest

from tests.conftest import ALICE
from tests.fakedrive import FakeDrive


NETGUARD_DIR = Path(__file__).resolve().parent / "netguard"
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _closed_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@dataclass
class IsolatedEnv:
    home: Path
    config_home: Path
    cache_home: Path
    data_home: Path
    state_home: Path
    runtime_dir: Path
    yagds_config_dir: Path
    socket_path: Path
    sync_root: Path
    env: Dict[str, str]


@pytest.fixture
def fake_drive_e2e():
    """A fake Drive with ALICE, separate from the unit-level fixture so
    e2e tests can tune options before start."""
    fake = FakeDrive(seed=4242)
    fake.add_user(ALICE, "Alice Example")
    fake.start()
    try:
        yield fake
    finally:
        fake.stop()
    assert not fake.internal_errors, "fake drive internal errors:\n" + "\n".join(fake.internal_errors)


@pytest.fixture
def request_cleanup():
    items: list = []
    yield items
    for fn in reversed(items):
        fn()


# Fast timers for tests (production defaults are unchanged; see yagds/config.py).
FAST_TIMINGS = {
    "YAGDS_POLL_MIN": "0.1",
    "YAGDS_POLL_MAX": "0.2",
    "YAGDS_DELETE_DELAY": "0.15",
    "YAGDS_DELETE_DELAY_MISSING": "0.25",
    "YAGDS_MOVE_PAIR_DELAY": "0.1",
    "YAGDS_RETRY_MAX_WAIT": "0.3",
    "YAGDS_RETRY_JITTER": "0.05",
    "YAGDS_OFFLINE_MAX_WAIT": "0.3",
    "YAGDS_WORK_RETRY_BASE": "0.1",
    "YAGDS_WORK_RETRY_MAX": "0.5",
    "YAGDS_ADD_DELAY": "0",
    "YAGDS_ADD_DELAY_SCAN": "0",
    "YAGDS_ADD_DELAY_TMP": "0",
    "YAGDS_LOG_LEVEL": "DEBUG",
}


@pytest.fixture
def isolated_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fake_drive_e2e: FakeDrive,
                 request_cleanup: list) -> IsolatedEnv:
    real_home = os.path.expanduser("~")
    home = tmp_path / "home"
    dirs = {
        "config_home": home / ".config",
        "cache_home": home / ".cache",
        "data_home": home / ".local" / "share",
        "state_home": home / ".local" / "state",
        "runtime_dir": tmp_path / "run",
    }
    for d in dirs.values():
        d.mkdir(parents=True)
    dirs["runtime_dir"].chmod(0o700)
    cfg = dirs["config_home"] / "yagds"
    cfg.mkdir()
    # AF_UNIX paths are limited to ~108 bytes; pytest's tmp_path can be longer.
    short = Path(tempfile.mkdtemp(prefix="gds-"))
    request_cleanup.append(lambda: shutil.rmtree(short, ignore_errors=True))
    sock = short / "d.sock"
    sync_root = tmp_path / "sync" / "Google Drive"
    sync_root.mkdir(parents=True)
    dead = f"http://127.0.0.1:{_closed_port()}"
    urls = fake_drive_e2e.urls

    env = {
        k: v for k, v in os.environ.items()
        if not k.startswith(("YAGDS_", "XDG_", "GOOGLE_")) and k.upper() not in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY")
    }
    env.update({
        "HOME": str(home),
        "XDG_CONFIG_HOME": str(dirs["config_home"]),
        "XDG_CACHE_HOME": str(dirs["cache_home"]),
        "XDG_DATA_HOME": str(dirs["data_home"]),
        "XDG_STATE_HOME": str(dirs["state_home"]),
        "XDG_RUNTIME_DIR": str(dirs["runtime_dir"]),
        "YAGDS_CONFIG_DIR": str(cfg),
        "YAGDS_SOCKET_PATH": str(sock),
        "YAGDS_CLIENT_ID": fake_drive_e2e.client_id,
        "YAGDS_CLIENT_SECRET": fake_drive_e2e.client_secret,
        "YAGDS_DRIVE_API_BASE": urls["drive_api"],
        "YAGDS_UPLOAD_API_BASE": urls["upload_api"],
        "YAGDS_OAUTH_AUTH_URL": urls["auth"],
        "YAGDS_OAUTH_TOKEN_URL": urls["token"],
        "YAGDS_OAUTH_REVOKE_URL": urls["revoke"],
        "YAGDS_USERINFO_URL": urls["userinfo"],
        "HTTP_PROXY": dead, "HTTPS_PROXY": dead, "ALL_PROXY": dead,
        "http_proxy": dead, "https_proxy": dead, "all_proxy": dead,
        "NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost",
        # sitecustomize.py in netguard/ blocks non-loopback sockets in every child.
        "PYTHONPATH": os.pathsep.join(
            [str(NETGUARD_DIR), str(PROJECT_ROOT)] + ([os.environ["PYTHONPATH"]] if os.environ.get("PYTHONPATH") else [])
        ),
        "YAGDS_TEST_NETGUARD": "1",
        # e2e runs carry this; yagds refuses to start with it set if any
        # endpoint is not loopback.
        "YAGDS_TEST_MODE": "1",
    })
    env.update(FAST_TIMINGS)
    assert env["HOME"] != real_home
    for k in ("HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME",
              "XDG_RUNTIME_DIR", "YAGDS_CONFIG_DIR", "YAGDS_SOCKET_PATH"):
        monkeypatch.setenv(k, env[k])
    for k in ("YAGDS_CLIENT_ID", "YAGDS_CLIENT_SECRET"):
        monkeypatch.setenv(k, env[k])
    return IsolatedEnv(
        home=home, yagds_config_dir=cfg, socket_path=sock, sync_root=sync_root, env=env, **dirs,
    )


@pytest.hookimpl(hookwrapper=True, tryfirst=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    rep = outcome.get_result()
    setattr(item, "rep_" + rep.when, rep)


@pytest.fixture
def daemon(request, isolated_env: IsolatedEnv, tmp_path: Path):
    """The real yagds daemon for this test (not started yet: call .start()).
    Always killed at the end; its log is printed when the test failed."""
    from tests.e2e.daemon import Daemon

    d = Daemon(isolated_env.env, isolated_env.socket_path, tmp_path / "daemon.log", cwd=isolated_env.home)
    yield d
    try:
        # Killed, not asked to quit: the test is over and nothing checks how
        # this daemon exits (tests of a clean quit do their own stop).
        d.kill()
    finally:
        rep = getattr(request.node, "rep_call", None)
        if rep is not None and rep.failed:
            print(f"\n----- daemon log, change polls left out; full log: {d.log_path} -----\n{d.log_digest(120)}")
