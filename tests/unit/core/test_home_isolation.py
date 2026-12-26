"""The in-process tests must never touch the invoking user's real HOME."""

from __future__ import annotations

import os
import pwd
from pathlib import Path

from yagds.core import config


def test_in_process_tests_use_a_temporary_home() -> None:
    real_home = Path(pwd.getpwuid(os.getuid()).pw_dir).resolve()
    assert Path.home().resolve() != real_home
    cfg = config.get_config_dir().resolve()
    assert real_home not in cfg.parents and cfg != real_home
    assert real_home not in config.get_socket_path().parents
