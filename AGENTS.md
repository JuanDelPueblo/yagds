# AGENTS.md

Instructions for coding agents working in this repository.

## Scope

yagds is a Linux foreground daemon and CLI that syncs explicitly mapped Google Drive folders in real time. Each mapping has its own sync mode. It requires Python 3.12 or later, uses Linux inotify and FreeDesktop trash, and depends only on `click`, `httpx`, and `PyYAML`.

Design boundaries:

- Support one Google account and My Drive only. The My Drive root (`SpecialRootID.MAIN` in `yagds/core/models.py`) exists only in the database and is never watched or synced to disk.
- Load folder mappings and ignore rules from `~/.config/yagds/config.yaml` using `PyYAML` (`yagds/core/yaml_config.py`).
- Allow mapped folders on different filesystems.
- Adopt already-populated local folders safely through `yagds/sync/ext_adopt.py`.
- Save native Google Docs files as JSON link files only through `yagds/sync/gdocs.py`.
- Support `two-way` (default), `download-only`, and `upload-only` per folder. Preserve the direction checks in `yagds/sync/oneway.py` during adoption, normal sync, and mode changes on restart. See [Folder sync modes](docs/user-guide.md#folder-sync-modes) and [the end-to-end tests](tests/e2e/test_oneway_modes.py).
- Run as a foreground process (`yagds run`) managed by the static systemd user unit at `contrib/yagds.service`.
- Keep the CLI limited to `account add`, `account list`, `account remove`, `account info`, `dry-run`, `run`, `status`, `activity`, `conflict`, `error`, `sync-now`, `version`, and `completions`.

## Setup

```sh
python -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
```

## Checks

Run lint and tests before committing any change:

```sh
ruff check yagds tests scripts
python -m pytest -q -n 16
```

- Ruff checks `F` rules (Pyflakes).
- Run pytest as a normal user, not root, because permission tests fail as root.
- Do not add tests that reach the network or touch the real home directory.
- Do not add test-only hooks (`crash_point`, `fail_point`, `fail_errno_point`, `test_pause`, `hold_point`, or `armed_hold`) to `yagds/`. End-to-end tests drive the real `yagds run` process against the fake Drive using only fake Drive faults (`delay`, HTTP errors) and real `SIGTERM` or `SIGKILL`.
- Leave `tests/fakedrive/` frozen unless a real Google Drive run proves a gap.

## Package layout

```text
yagds/
  __init__.py, __main__.py
  app/     cli.py, dry_run.py, ipc.py, headless.py, daemon.py
  core/    config.py, yaml_config.py, models.py, db.py, ignore.py
  drive/   auth.py, client.py, transfers.py, poller.py
  sync/    engine.py, fswatcher.py, selsync.py, boot.py, ext_tops.py,
           ext_adopt.py, tops.py, base_watch.py, choices.py,
           cloud_updates.py, local_events.py, local_to_cloud.py,
           cloud_to_local.py, changers.py, scan_plan.py,
           scan_identity.py, preview.py, conflicts.py, kept.py, fsops.py,
           gdocs.py, oneway.py, base.py, errors.py, error_notices.py,
           adoption.py, gdlink_add.py, inflight.py, reconcile.py, context.py

tests/
  conftest.py
  unit/
    app/, core/, drive/, fakedrive/, sync/, tools/
  e2e/
  fakedrive/
```

## Safety and limits

Read [docs/safety.md](docs/safety.md) and [docs/known-limits.md](docs/known-limits.md) before changing sync logic.

Preserve these data-loss invariants:

- Trash-only deletes on both sides (FreeDesktop trash locally and Drive trash remotely, never permanent `DELETE`).
- MD5 checksum verification before placing downloaded files.
- `renameat2(RENAME_NOREPLACE)` (`place_no_replace` in `yagds/sync/fsops.py`) when placing new downloads.
- In `two-way` mode, cloud moves out of synced folders trash unchanged local copies and raise `LOCAL_EDIT_CLOUD_DELETE` for edited local copies.
- In `download-only` mode, local changes must never propagate to Drive. In `upload-only` mode, cloud changes must never overwrite, move, or delete local files. Cancel pending transfers in the disallowed direction when a folder changes mode.
- Missing and empty mapped-folder guards halt syncing and never recreate missing folders.
- `unmounted_above` protects unmounted nested filesystems from appearing deleted.
- Conflicts never destroy either side without user resolution.

Do not open speculative fix loops for the accepted POSIX limits listed in `docs/safety.md` unless reproduced in real daily use.

## Commit messages

Write a capitalized one-line subject with no trailing period, followed by a wrapped body describing what changed and what verification ran.
