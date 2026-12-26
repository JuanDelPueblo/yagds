"""Drive the REAL yagds daemon and CLI as subprocesses.

`Daemon` starts `python -m yagds run` with the isolated
environment (HOME/XDG dirs in tmp, a per-test socket, YAGDS_TEST_MODE=1,
the netguard and fast timers), talks to it over its IPC socket, and always
kills it at the end. Its log goes to a file that the fixture prints when a
test fails.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, Optional, Sequence

import httpx

from tests.e2e.helpers import wait_until

PROJECT_ROOT = Path(__file__).resolve().parents[2]


class IPCError(RuntimeError):
    pass


class Daemon:
    def __init__(self, env: Dict[str, str], socket_path: Path, log_path: Path, cwd: Path) -> None:
        self.env = env
        self.socket_path = socket_path
        self.log_path = log_path
        self.cwd = cwd
        self.proc: Optional[subprocess.Popen] = None
        self._log_f: Any = None
        self.starts = 0

    # -- lifecycle -------------------------------------------------------------------

    def start(self, timeout: float = 20.0) -> "Daemon":
        """Start `yagds run` in the foreground, redirecting stderr to log_path."""
        assert self.proc is None or self.proc.poll() is not None, "daemon already running"
        self._log_f = open(self.log_path, "ab")
        self._log_f.write(f"\n===== daemon start #{self.starts + 1} =====\n".encode())
        self._log_f.flush()
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "yagds", "run"],
            env=self.env, cwd=str(self.cwd), stdout=self._log_f, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, start_new_session=True,
        )
        self.starts += 1

        def alive() -> bool:
            if self.proc is not None and self.proc.poll() is not None:
                raise AssertionError(f"daemon exited with {self.proc.returncode}:\n{self.log_tail()}")
            try:
                return bool(self.ipc("ping").get("alive"))
            except (OSError, IPCError, ValueError):
                return False

        wait_until(alive, timeout=timeout, interval=0.01, message=f"daemon did not answer on {self.socket_path}")
        return self

    def stop(self, timeout: float = 15.0) -> None:
        """Send SIGTERM to the daemon; SIGKILL if it does not exit in time."""
        if self.proc is None or self.proc.poll() is not None:
            self._close_log()
            return
        try:
            os.killpg(self.proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.kill()
        self._close_log()

    def kill(self) -> None:
        """SIGKILL, as a crash would."""
        if self.proc is not None and self.proc.poll() is None:
            os.killpg(self.proc.pid, signal.SIGKILL)
            self.proc.wait(timeout=10)
        self._close_log()

    def _close_log(self) -> None:
        if self._log_f is not None:
            self._log_f.close()
            self._log_f = None

    def log_text(self) -> str:
        try:
            return self.log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return ""

    def log_tail(self, lines: int = 200) -> str:
        return "\n".join(self.log_text().splitlines()[-lines:])

    def log_digest(self, lines: int = 120) -> str:
        """The log without the routine change polls (successful GET
        .../changes), which are most of an idle daemon's log: the last
        `lines` lines that say something. The full log stays at log_path."""
        keep = [ln for ln in self.log_text().splitlines()
                if not ("httpx" in ln and "/changes?" in ln and '200 OK' in ln)]
        return "\n".join(ln[:400] for ln in keep[-lines:])

    # -- IPC -------------------------------------------------------------------------

    def ipc(self, command: str, timeout: float = 30.0, **kwargs: Any) -> Any:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        try:
            sock.connect(str(self.socket_path))
            sock.sendall((json.dumps({"command": command, **kwargs}) + "\n").encode())
            buf = b""
            while b"\n" not in buf:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                buf += chunk
        finally:
            sock.close()
        if not buf:
            raise IPCError(f"no reply to {command}")
        data = json.loads(buf.decode())
        if isinstance(data, dict) and data.get("status") == "error":
            raise IPCError(data.get("error"))
        return data

    def account_status(self, email: str, timeout: float = 30.0) -> Dict[str, Any]:
        for acc in self.ipc("get_status", timeout=timeout).get("accounts", []):
            if acc.get("email") == email:
                return acc
        raise AssertionError(f"no account {email} in daemon status")

    def wait_idle(self, email: str, timeout: float = 30.0, cycles: int = 2) -> Dict[str, Any]:
        """Request additional poll cycles and wait for pending work to drain."""
        deadline = time.monotonic() + timeout
        base: Optional[int] = None
        last: Dict[str, Any] = {}
        while time.monotonic() < deadline:
            last = self.account_status(email, timeout=120.0)  # a deadline load cannot reach
            if last.get("pending_works", 1) == 0 and last.get("state") in ("syncing", "suspended"):
                if last.get("state") == "suspended":
                    return last
                done = int(last.get("poll_cycles", 0))
                if base is None:
                    base = done
                elif done >= base + cycles:
                    return last
                self.ipc("test_poll_now", timeout=120.0)
            else:
                base = None
            time.sleep(0.02)
        raise AssertionError(f"account {email} not idle within {timeout}s: {last}\n{self.log_tail(80)}")


def run_cli(env: Dict[str, str], *args: str, input: Optional[str] = None, timeout: float = 60.0,
            cwd: Optional[Path] = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "yagds", *args], env=env, input=input, capture_output=True, text=True,
        timeout=timeout, cwd=str(cwd) if cwd else None,
    )


def _cli_json(res: Any, what: str) -> Dict[str, Any]:
    """The JSON answer of an in-process CLI call: its stdout only. click's
    `Result.output` also holds stderr, and a thread of this process (a leftover
    handler of a fake Drive, for one) may write to `sys.stderr` while the
    runner has swapped it."""
    assert res.exit_code == 0, f"{what} failed ({res.exit_code}):\n{res.output}"
    return json.loads(res.stdout[res.stdout.index("{"):])


def add_account_headless(env: Dict[str, str], fake: Any, email: str, sync_dir: Optional[Path] = None,
                         cwd: Optional[Path] = None, extra_args: Sequence[str] = ()) -> Dict[str, Any]:
    """Authorize the account through the CLI with consent from the fake Drive."""
    import contextlib

    from click.testing import CliRunner

    from yagds.app.cli import main

    fake.oauth.consent_user = email
    runner = CliRunner(env=env)
    with contextlib.chdir(cwd) if cwd else contextlib.nullcontext():
        res = runner.invoke(main, ["--json", "account", "add", "--print-url"])
        url = _cli_json(res, "account add --print-url")["url"]
        redirect = consent(url)
        args = ["--json", "account", "add", "--auth-code", redirect, *extra_args]
        if sync_dir is not None:
            args.extend(["--path", str(sync_dir)])
        res = runner.invoke(main, args)
    account = _cli_json(res, "account add")["account"]
    assert account and account.get("email") == email, res.output
    return account


def consent(auth_url: str) -> str:
    """Follow the fake's consent page; returns the loopback redirect URL."""
    r = httpx.get(auth_url, follow_redirects=False, timeout=10)
    assert r.status_code == 302, (r.status_code, r.text)
    return r.headers["location"]
