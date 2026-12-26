"""Declarative YAML configuration loader for yagds.

Reads `<config_dir>/config.yaml` using `yaml.safe_load`:

    ignore:
      - "*.tmp"
      - ".git/"

    folders:
      - remote: Documents
        local: ~/Documents

      - remote: Work/Projects
        local: ~/Projects

      - remote: Backups
        local: ~/Backups
        mode: download-only

      - remote: ServerBackup
        local: ~/ServerBackup
        mode: upload-only
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Tuple

import yaml

CONFIG_FILENAME = "config.yaml"

MODE_TWO_WAY = "two-way"
MODE_DOWNLOAD_ONLY = "download-only"
MODE_UPLOAD_ONLY = "upload-only"
VALID_MODES = frozenset((MODE_TWO_WAY, MODE_DOWNLOAD_ONLY, MODE_UPLOAD_ONLY))
_ALLOWED_TOP_KEYS = frozenset(("ignore", "folders"))
_ALLOWED_FOLDER_KEYS = frozenset(("remote", "local", "mode"))


class ConfigError(ValueError):
    """Invalid or conflicting configuration in config.yaml."""


@dataclass
class YagdsConfig:
    ignore: List[str] = field(default_factory=list)
    folders: Dict[str, Path] = field(default_factory=dict)
    folder_modes: Dict[str, str] = field(default_factory=dict)

    def folder_mode(self, drive_path: str) -> str:
        return self.folder_modes.get(drive_path, MODE_TWO_WAY)


def _check_no_overlaps(folders: Dict[str, Path]) -> None:
    resolved: List[Tuple[str, Path]] = []
    for drive_path, local_path in folders.items():
        real = Path(os.path.realpath(str(local_path)))
        for other_drive, other_real in resolved:
            if real == other_real:
                raise ConfigError(
                    f"Folders {drive_path!r} and {other_drive!r} map to the same local path: {real}"
                )
            if real in other_real.parents:
                raise ConfigError(
                    f"Local path for {other_drive!r} ({other_real}) is inside {drive_path!r} ({real})"
                )
            if other_real in real.parents:
                raise ConfigError(
                    f"Local path for {drive_path!r} ({real}) is inside {other_drive!r} ({other_real})"
                )
        resolved.append((drive_path, real))


def load_config(config_dir: Path) -> YagdsConfig:
    """Load and validate `<config_dir>/config.yaml`.

    A missing or empty file returns an empty configuration. Syntax errors,
    invalid field types, duplicate remote entries, and overlapping local
    folder paths raise `ConfigError`.
    """
    path = Path(config_dir) / CONFIG_FILENAME
    if not path.exists():
        return YagdsConfig()
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise ConfigError(f"Could not read {path}: {exc}") from exc
    try:
        data = yaml.safe_load(raw.decode("utf-8"))
    except (UnicodeDecodeError, yaml.YAMLError) as exc:
        raise ConfigError(f"Invalid YAML in {path}: {exc}") from exc

    if data is None:
        return YagdsConfig()
    if not isinstance(data, dict):
        raise ConfigError(f"Top-level value in {path} must be a mapping")

    unknown_keys = sorted(set(data.keys()) - _ALLOWED_TOP_KEYS)
    if unknown_keys:
        raise ConfigError(
            f"Unknown top-level key(s) in {path}: {', '.join(str(k) for k in unknown_keys)}"
        )

    raw_ignore = data.get("ignore")
    if raw_ignore is None:
        ignore: List[str] = []
    else:
        if not isinstance(raw_ignore, list) or not all(isinstance(x, str) for x in raw_ignore):
            raise ConfigError(f"ignore in {path} must be a list of strings")
        ignore = [x for x in raw_ignore if x.strip()]

    raw_folders = data.get("folders")
    folders: Dict[str, Path] = {}
    folder_modes: Dict[str, str] = {}
    if raw_folders is not None:
        if not isinstance(raw_folders, list):
            raise ConfigError(f"folders in {path} must be a list of mappings")
        for idx, entry in enumerate(raw_folders):
            if not isinstance(entry, dict):
                raise ConfigError(f"folders[{idx}] in {path} must be a mapping")
            unknown_entry_keys = sorted(set(entry.keys()) - _ALLOWED_FOLDER_KEYS)
            if unknown_entry_keys:
                raise ConfigError(
                    f"Unknown key(s) in folders[{idx}] of {path}: "
                    f"{', '.join(str(k) for k in unknown_entry_keys)}"
                )
            if "remote" not in entry:
                raise ConfigError(f"folders[{idx}] in {path} is missing required key 'remote'")
            remote_raw = entry["remote"]
            if not isinstance(remote_raw, str) or not remote_raw.strip():
                raise ConfigError(f"folders[{idx}].remote in {path} must be a non-empty string")
            remote = remote_raw.strip()
            if remote in folders:
                raise ConfigError(f"Duplicate remote folder {remote!r} in {path}")

            if "local" not in entry:
                raise ConfigError(f"Folder {remote!r} in {path} is missing required key 'local'")
            local_raw = entry["local"]
            if not isinstance(local_raw, str) or not local_raw.strip():
                raise ConfigError(f"Local path for {remote!r} in {path} must be a non-empty string")
            local_path = Path(local_raw).expanduser()
            if not local_path.is_absolute():
                raise ConfigError(f"Local path for {remote!r} in {path} must be absolute or start with ~")

            if "mode" in entry:
                mode_raw = entry["mode"]
                if not isinstance(mode_raw, str) or mode_raw not in VALID_MODES:
                    allowed = ", ".join(sorted(VALID_MODES))
                    raise ConfigError(
                        f"Invalid mode {mode_raw!r} for folder {remote!r} in {path}; "
                        f"expected one of: {allowed}"
                    )
                mode = mode_raw
            else:
                mode = MODE_TWO_WAY

            folders[remote] = local_path
            folder_modes[remote] = mode

    _check_no_overlaps(folders)
    return YagdsConfig(ignore=ignore, folders=folders, folder_modes=folder_modes)
