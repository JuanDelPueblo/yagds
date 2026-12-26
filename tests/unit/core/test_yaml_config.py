"""Unit tests for yagds.core.yaml_config."""

from __future__ import annotations

from pathlib import Path

import pytest

from yagds.core.yaml_config import ConfigError, YagdsConfig, load_config


def test_missing_config_returns_empty(tmp_path: Path) -> None:
    cfg = load_config(tmp_path)
    assert cfg == YagdsConfig(ignore=[], folders={}, folder_modes={})


def test_empty_and_comment_only_config_returns_empty(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text("# just a comment\n\n  # another comment\n", encoding="utf-8")
    assert load_config(tmp_path) == YagdsConfig(ignore=[], folders={}, folder_modes={})


def test_valid_config_loads_and_expands_tilde(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    monkeypatch.setenv("HOME", str(fake_home))
    (tmp_path / "config.yaml").write_text(
        "ignore:\n"
        '  - "*.tmp"\n'
        '  - ".git/"\n'
        '  - "   "\n\n'
        "folders:\n"
        "  - remote: Documents\n"
        "    local: ~/Documents\n"
        "  - remote: Work/Projects\n"
        "    local: /tmp/projects\n"
        "  - remote: id:1AbCdEfGhIjKlMnOp\n"
        "    local: ~/Shared-Name\n",
        encoding="utf-8",
    )
    cfg = load_config(tmp_path)
    assert cfg.ignore == ["*.tmp", ".git/"]
    assert cfg.folders == {
        "Documents": fake_home / "Documents",
        "Work/Projects": Path("/tmp/projects"),
        "id:1AbCdEfGhIjKlMnOp": fake_home / "Shared-Name",
    }
    assert cfg.folder_mode("Documents") == "two-way"
    assert cfg.folder_mode("id:1AbCdEfGhIjKlMnOp") == "two-way"


def test_null_ignore_and_folders_return_empty(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text("ignore:\nfolders:\n", encoding="utf-8")
    assert load_config(tmp_path) == YagdsConfig(ignore=[], folders={}, folder_modes={})


def test_folder_modes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    monkeypatch.setenv("HOME", str(fake_home))
    (tmp_path / "config.yaml").write_text(
        "folders:\n"
        "  - remote: Docs\n"
        "    local: ~/Docs\n"
        "  - remote: Backups\n"
        "    local: ~/Backups\n"
        "    mode: download-only\n"
        "  - remote: ServerBackup\n"
        "    local: ~/ServerBackup\n"
        "    mode: upload-only\n"
        "  - remote: ExplicitTwoWay\n"
        "    local: /tmp/two-way\n"
        "    mode: two-way\n",
        encoding="utf-8",
    )
    cfg = load_config(tmp_path)
    assert cfg.folders == {
        "Docs": fake_home / "Docs",
        "Backups": fake_home / "Backups",
        "ServerBackup": fake_home / "ServerBackup",
        "ExplicitTwoWay": Path("/tmp/two-way"),
    }
    assert cfg.folder_mode("Docs") == "two-way"
    assert cfg.folder_mode("Backups") == "download-only"
    assert cfg.folder_mode("ServerBackup") == "upload-only"
    assert cfg.folder_mode("ExplicitTwoWay") == "two-way"
    assert cfg.folder_mode("Unset") == "two-way"


def test_invalid_yaml_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text("folders: [\n  unclosed", encoding="utf-8")
    with pytest.raises(ConfigError, match="Invalid YAML"):
        load_config(tmp_path)


def test_non_mapping_root_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text("- item1\n- item2\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="must be a mapping"):
        load_config(tmp_path)


def test_unknown_top_level_key_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text("bogus:\n  foo: bar\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="Unknown top-level key"):
        load_config(tmp_path)


def test_non_list_ignore_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text('ignore: "*.tmp"\n', encoding="utf-8")
    with pytest.raises(ConfigError, match="list of strings"):
        load_config(tmp_path)


def test_non_string_ignore_entry_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text("ignore:\n  - 123\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="list of strings"):
        load_config(tmp_path)


def test_non_list_folders_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text("folders:\n  Docs: /tmp/docs\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="list of mappings"):
        load_config(tmp_path)


def test_non_dict_folder_item_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text("folders:\n  - /tmp/docs\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="must be a mapping"):
        load_config(tmp_path)


def test_folder_missing_remote_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text("folders:\n  - local: /tmp/docs\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="missing required key 'remote'"):
        load_config(tmp_path)


def test_folder_missing_local_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text("folders:\n  - remote: Docs\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="missing required key 'local'"):
        load_config(tmp_path)


def test_duplicate_remote_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text(
        "folders:\n"
        "  - remote: Docs\n"
        "    local: /tmp/docs1\n"
        "  - remote: Docs\n"
        "    local: /tmp/docs2\n",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="Duplicate remote folder"):
        load_config(tmp_path)


def test_folder_unknown_key_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text(
        "folders:\n"
        "  - remote: Backups\n"
        "    local: /tmp/backups\n"
        "    mode: download-only\n"
        "    extra: true\n",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="Unknown key"):
        load_config(tmp_path)


def test_folder_invalid_mode_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text(
        "folders:\n"
        "  - remote: Backups\n"
        "    local: /tmp/backups\n"
        "    mode: mirror\n",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="Invalid mode"):
        load_config(tmp_path)


def test_folder_null_mode_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text(
        "folders:\n"
        "  - remote: Backups\n"
        "    local: /tmp/backups\n"
        "    mode: null\n",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="Invalid mode"):
        load_config(tmp_path)


def test_relative_local_path_raises_config_error(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text(
        "folders:\n"
        "  - remote: A\n"
        "    local: relative/path\n",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="absolute"):
        load_config(tmp_path)


def test_overlapping_local_paths_raise_config_error(tmp_path: Path) -> None:
    a = tmp_path / "a"
    b = a / "sub"
    b.mkdir(parents=True)
    (tmp_path / "config.yaml").write_text(
        "folders:\n"
        f"  - remote: A\n    local: \"{a}\"\n"
        f"  - remote: B\n    local: \"{b}\"\n",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="inside"):
        load_config(tmp_path)
