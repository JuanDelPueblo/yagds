"""Foreground daemon runtime: single-instance flock lock, private config
directory permissions (0700/0600), and stderr logging for systemd journald.
"""

from __future__ import annotations

import errno
import fcntl
import logging
import os
import stat
import sys
from pathlib import Path
from typing import List, Optional

logger = logging.getLogger("yagds.app.daemon")

LOCK_FILE_NAME = "daemon.lock"
LOG_FORMAT = "%(levelname)-8s %(asctime)s [%(name)s %(module)s:%(funcName)s:%(lineno)s] %(message)s"


def make_private(config_dir: Path) -> None:
    """Make the config directory 0700 and regular files directly in it private
    (group and other bits cleared)."""
    try:
        os.chmod(config_dir, 0o700)
    except OSError as exc:
        logger.warning("Could not make %s private: %s", config_dir, exc)
    try:
        entries = list(os.scandir(config_dir))
    except OSError:
        return
    for entry in entries:
        try:
            st = entry.stat(follow_symlinks=False)
            if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid():
                continue
            mode = stat.S_IMODE(st.st_mode)
            if mode & 0o077:
                os.chmod(entry.path, mode & 0o700)
        except OSError:
            continue


def _lock_paths(config_dir: Path, socket_path: Optional[Path]) -> List[Path]:
    paths = [config_dir / LOCK_FILE_NAME]
    if socket_path is not None:
        paths.append(socket_path.with_name(socket_path.name + ".lock"))
    return paths


def _try_lock(path: Path) -> Optional[int]:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(path), os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        os.fchmod(fd, 0o600)
    except OSError:
        pass
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return fd
    except OSError as exc:
        os.close(fd)
        if exc.errno in (errno.EAGAIN, errno.EACCES):
            return None
        raise




def setup_logging(level_name: Optional[str] = None) -> None:
    """Configure root logging to stderr (captured by systemd journald)."""
    name = (level_name or os.environ.get("YAGDS_LOG_LEVEL") or "INFO").upper()
    level = getattr(logging, name, logging.INFO)
    root = logging.getLogger()
    root.setLevel(level)
    for h in list(root.handlers):
        root.removeHandler(h)
    handler = logging.StreamHandler(sys.stderr)
    handler.setLevel(level)
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    root.addHandler(handler)
    # Keep httpx from logging full query strings at DEBUG unless asked.
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.INFO)


class DaemonRuntime:
    """Holds the single-instance flock for the lifetime of `yagds run`."""

    def __init__(self, config_dir: Path, socket_path: Optional[Path] = None) -> None:
        self.config_dir = Path(config_dir)
        self.socket_path = Path(socket_path) if socket_path is not None else None
        self._fds: List[int] = []

    def acquire(self) -> bool:
        """Make config_dir private, take the exclusive flock, and configure
        stderr logging. Returns False if another daemon already holds the lock."""
        self.config_dir.mkdir(parents=True, exist_ok=True)
        make_private(self.config_dir)
        fds: List[int] = []
        for path in _lock_paths(self.config_dir, self.socket_path):
            fd = _try_lock(path)
            if fd is None:
                for open_fd in fds:
                    os.close(open_fd)
                return False
            fds.append(fd)
        self._fds = fds
        setup_logging()
        logger.info("yagds daemon starting (PID %d, config %s)", os.getpid(), self.config_dir)
        return True

    def release(self) -> None:
        """Close the flock file descriptors."""
        for fd in self._fds:
            try:
                os.close(fd)
            except OSError:
                pass
        self._fds.clear()
