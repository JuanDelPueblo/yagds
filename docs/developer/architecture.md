# Architecture

Read this page before changing the sync engine. Safety rules live in [../safety.md](../safety.md); this document shows how processes, modules, storage, and sync operations fit together.

## Processes and threads

yagds runs as two kinds of process:

- **The CLI** (`yagds` or `python -m yagds`, implemented in `yagds/app/cli.py`) sends one JSON request over a Unix socket and prints the reply. When the daemon is stopped, offline execution in `yagds/app/ipc.py` uses SQLite for account management, status, activity, conflict and error listings, and notice dismissal. Sync actions require a running daemon.
- **The daemon** (`yagds run`) runs in the foreground on a single `asyncio` event loop. The IPC server, change poller, inotify reader, and per-item sync works all run on that loop. A work is an async task that performs one change on one item with its own retry policy (`Work` in `yagds/sync/base.py`). Blocking filesystem calls (hashing, directory scans, download writes and fsyncs, and upload reads) run in the default thread pool via `asyncio.to_thread` or `run_in_executor`.

The SQLite wrappers (`SettingsDB` and `AccountSyncDB` in `yagds/core/db.py`) protect their connection with a `threading.RLock`. The account database uses `PRAGMA synchronous = FULL`, so each standalone commit calls `fsync`. Bulk operations (listing pages, change pages, and multi-row updates) run inside `AccountSyncDB.batch()` to group writes into one commit without holding the batch across an `await`.

During `yagds account add --browser`, the CLI starts a short-lived loopback HTTP server thread (`yagds/drive/auth.py`) to receive the OAuth redirect.

### Dry runs

The optional `yagds dry-run` command runs with the daemon stopped. The command in `yagds/app/dry_run.py` takes a shared lock if the daemon lock file exists. It copies the idle SQLite databases into memory and refuses pending journals, since an immutable SQLite reader cannot see changes in a write-ahead log. Before the first sync it builds an empty account database in memory. Token refreshes update only the settings copy.

The preview, first sync and recovery after an expired change token use `yagds/sync/mapped_listing.py`. Path lookups match folder names under each parent. ID lookups follow the parent chain to My Drive. Only the selected subtrees get full child listings, regardless of file ownership. On restart, yagds resolves the configured paths again so a new mapping can reach folders that have never appeared in the change feed.

If Drive returns an error during a path lookup on restart, the daemon uses cached mappings and retries at the next periodic check or when you run `yagds sync-now`. A failed lookup does not establish that a folder is missing.

A change token taken before path resolution covers the whole walk. A change to a mapped folder or its ancestors triggers a fresh lookup. The listing incorporates content edits and new children directly from the feed. This also catches a move from an unread folder into one already listed. A new folder needs a listing of its children.

A query can cover up to 16 parents. If the result spans multiple pages, yagds discards the partial group and lists each parent separately. With offset paging, a removal can skip an unseen item only if it shrinks the prefix already returned. The removed ID then identifies which folder to read again even when the feed omits its former parent. An omitted synced item still requires an individual metadata check before removal.

The comparison in `yagds/sync/preview.py` joins the saved tree to a fresh Drive listing by Drive ID. The trees have independent node numbers. The preview uses the regular scan planner to identify local moves and the removal planner to check local edits before predicting a trash operation. The scanner skips fragment cleanup and the trash check skips creation and write probes. Neither context starts watchers or dispatches sync work.

### Startup sequence

1. `yagds run` loads and validates `<config_dir>/config.yaml` using `load_config` (`yagds/core/yaml_config.py`). Invalid YAML, unknown keys, duplicate remote entries, relative paths, or overlapping local paths stop startup before touching any database.
2. `DaemonRuntime.acquire` (`yagds/app/daemon.py`) sets private permissions (`0700` on the config directory, `0600` bits stripped for regular files directly inside it), acquires exclusive `flock` locks on `<config_dir>/daemon.lock` and `<socket>.lock`, and configures stderr logging for `journald`.
3. `_run_foreground_daemon` opens `settings.db`, creates `SyncEngine` and one `AccountSyncContext` for the configured account, binds the Unix IPC socket (`0600`), and starts the engine.
4. `BootMixin._start_locked` (`yagds/sync/boot.py`) performs the initial Drive listing (or catch-up poll plus cache replay on restarts), runs `reconcile_config_folders` (`yagds/sync/ext_tops.py`) to apply `ignore` and reconcile `folders`, mounts all mapped folders, and starts polling.

## Module layout

### `yagds/app/`

- `cli.py`: Click commands and output formatting.
- `ipc.py`: `DaemonIPCServer`, `IPCClient`, and the offline command dispatcher.
- `headless.py`: Shared logic called by both the IPC server and offline commands.
- `daemon.py`: Single-instance `flock` locking, private directory permissions, and stderr logging.

### `yagds/core/`

- `config.py`: Constants, default exclusions, Google API endpoints, timing defaults read from `YAGDS_*` environment variables, and test-mode loopback guards (`guard_url`, `guard_endpoints`).
- `yaml_config.py`: `PyYAML` (`yaml.safe_load`) loader and overlap validator for `config.yaml`.
- `models.py`: Sync flags, enums, dataclasses, operation types, and notice severities.
- `db.py`: `SettingsDB` and `AccountSyncDB` SQLite schemas and queries.
- `ignore.py`: `.gitignore`-syntax ignore matching, filesystem name sanitization and truncation, and symlink notices.

### `yagds/drive/`

- `auth.py`: OAuth 2.0 loopback PKCE flow, service account login, token storage, and refresh.
- `client.py`: Async Google Drive v3 client built on `httpx` only, with retries, rate-limit backoff, 401 refresh, resumable uploads, and streamed downloads with MD5 checks.
- `transfers.py`: Partial download naming (`.~<cl_id>-<part>.yagdsdl`), stall timeouts, and concurrency limits.
- `poller.py`: `CloudChangePoller` and `process_resources` for turning Drive API responses into sync-tree updates.

### `yagds/sync/`

`AccountSyncContext` (`context.py`) holds all runtime state for the account and inherits mixins from the modules below.

- `engine.py`: `SyncEngine` coordinator and re-exports.
- `fswatcher.py`: `LocalFSWatcher` (Linux inotify via `ctypes`), `DeletionTracker`, and `MoveTracker`.
- `selsync.py`: Drive path parsing and overlap validation helpers.
- `base.py`: Logger (`yagds.engine`), retry limits, `sync_prefs` marker prefixes, `RetryLater`, and `Work`.
- `errors.py`, `error_notices.py`: Error classification and user-facing notices.
- `fsops.py`: MD5 hashing, inode keys, `fs_differs`, `rename_no_replace` / `place_no_replace` (`renameat2` with `RENAME_NOREPLACE`), `fsync_dir`, and FreeDesktop `move_to_trash`.
- `gdocs.py`, `gdlink_add.py`: Link-file extensions, JSON link content mapping, and matching or copying newly added local link files.
- `conflicts.py`: `ConflictResolver`, conflict copy names, and conflict notices.
- `local_to_cloud.py`: `AddCloudItem`, `ModifyCloudReg` (with `UploadSession`), `RemoveCloudItem`, and `MoveCloudItem`.
- `cloud_to_local.py`: `AddLocalItem`, `ModifyLocalReg`, `RemoveLocalItem`, `RenameLocalItem`, `MoveLocalItem`, and `IgnoreLocalItem`.
- `kept.py`: Local content preserved by a cloud delete (`LOCAL_EDIT_CLOUD_DELETE` conflicts and un-synced notices).
- `reconcile.py`: Checked Drive listings and initial listing.
- `choices.py`: Sync flags, database-only unsyncing, and cloud-move-out routing.
- `oneway.py`: Download-only gates kept intact for future folder-mode wiring.
- `tops.py`: Mapped-folder mounting, `refresh_tops`, and `gate_local_delete`.
- `ext_tops.py`: Custom-location lifecycle, `resolve_drive_folder`, and `reconcile_config_folders`.
- `ext_adopt.py`: Comparison pass for adopting populated local folders before syncing goes live.
- `base_watch.py`: Missing mapped-folder handling, `unmounted_above`, and `drive_write_ok` / `write_guard`.
- `changers.py`: Per-node changer queues (`ChangeSyncedDir`, `ChangeSyncedGDDir`, `ChangeSyncedReg`).
- `cloud_updates.py`: `HandleCloudUpdates` batching and dispatch.
- `local_events.py`: `HandleFSEvents` routing for watcher and scan events.
- `scan_plan.py`: Pure decision logic for a scan pass (no disk or database access).
- `scan_identity.py`: Scan runner (`run_scan`, `LocalScan`) that lists disk off the event loop and emits operations.
- `adoption.py`: Free local names, local renames, and matching untracked items to cloud entries.
- `inflight.py`: `FifoSemaphore` and in-flight local-add tracking.
- `boot.py`: `BootMixin` startup, cache replay, and shutdown support.
- `context.py`: `AccountSyncContext` state and database helper methods.

## Database model

The configuration directory (`~/.config/yagds`, `--config-dir`, or `YAGDS_CONFIG_DIR`) contains two WAL-mode SQLite databases:

- `settings.db` stores the single account record (tokens and credentials in `extras`).
- `data-<account id>.db` stores the sync tree using `PRAGMA synchronous = FULL`.

Key tables in `data-<account id>.db`:

| Table | Contents |
|---|---|
| `nodes` | `node_id`, `parent_id`, and `sync_flags`. `SpecialRootID.MAIN` (`-1`) is the virtual My Drive root, always `PEGGED` with no `fs_items` row. |
| `fs_items` | Last-synced local state (`fs_name`, `fs_type`, `fs_mtime`, `fs_size`, `fs_ino`, `fs_flags`). |
| `cl_items` | Last-synced cloud state (`cl_id`, `cl_name`, `cl_type`, `cl_mtime`, `cl_size`, `cl_mime_type`, `cl_checksum`). |
| `cl_resources`, `cl_parents` | Cache of Drive metadata and parent links. |
| `cl_change_tokens` | Change-feed page token for My Drive. |
| `cl_extras` | Per-resource metadata such as resumable upload session URIs (`ul-sess-...`). |
| `sync_choices`, `sync_prefs` | Sync-state flags and in-flight move/adoption markers. |
| `conflicts`, `sync_errors` | Open conflicts and notices persisted across restarts. |
| `acts`, `act_parts` | Activity log shown by `yagds activity`. |

`fs_items` and `cl_items` record the last-synced state of each side, not live state. Changes are computed as differences from those rows, and workers update the rows only after completing the transfer or metadata update.

## IPC protocol

The daemon listens on `--socket-path`, `YAGDS_SOCKET_PATH`, or `/tmp/yagds-<uid>.sock` with mode `0600`. Each request is one JSON line (`{"command": "<name>", ...}`), and the server replies with one JSON line before closing the connection. Errors return `{"status": "error", "error": "<message>"}`. `stream_events` keeps the connection open to stream engine events.

To list all dispatched IPC commands:

```sh
grep -E 'command (==|in) ' yagds/app/ipc.py | grep -oE '"[a-z_]+"' | sort -u
```

## Sync flow

- **Cloud to local:** `CloudChangePoller` fetches `changes.list` using adaptive backoff (`YAGDS_POLL_MIN` 2 s to `YAGDS_POLL_MAX` 12 s). `process_resources` updates `cl_resources` and emits `NodeAdd`, `NodeUpdate`, or `NodeRemove`. `HandleCloudUpdates` compares against `cl_items` and queues `Cloud*` operations on the node's changer. Downloads stream into `.~<cl_id>-<part>.yagdsdl`, resume via `Range`, verify MD5 (or size), fsync, and place new files using `place_no_replace`.
- **Local to cloud:** `LocalFSWatcher` listens for inotify events, pairs `IN_MOVED_FROM`/`IN_MOVED_TO` cookies within `YAGDS_MOVE_PAIR_DELAY` (0.2 s), delays deletes for `YAGDS_DELETE_DELAY` (2 s), and settles new files for `YAGDS_ADD_DELAY` (1 s). Periodic or triggered scans use `scan_identity.py` and `scan_plan.py` to catch changes missed while stopped or unwatched. Uploads use resumable sessions in chunks of `YAGDS_UPLOAD_CHUNK_SIZE` (512 KiB).
- **Cloud move out of synced folders:** When a synced file moves in Drive into an unmapped folder, `selsync_cloud_delete` queues `RemoveLocalItem(..., move_out=True)`, which verifies the parent via `files.get` and calls `apply_cloud_delete` to trash unchanged local copies or raise `LOCAL_EDIT_CLOUD_DELETE` for edited copies.

## Safety enforcement map

| Rule | Enforced in |
|---|---|
| Single daemon instance | `DaemonRuntime.acquire` (`yagds/app/daemon.py`) |
| Loopback-only requests in test mode | `guard_url`, `guard_endpoints` (`yagds/core/config.py`) |
| Trash-only deletes locally and remotely | `move_to_trash` (`yagds/sync/fsops.py`), `RemoveCloudItem` (`yagds/sync/local_to_cloud.py`) |
| MD5 download check before placement | `GDClient._download_file` (`yagds/drive/client.py`) |
| No overwrite on new download | `place_no_replace` / `rename_no_replace` (`yagds/sync/fsops.py`) |
| Missing and empty mapped-folder guards | `yagds/sync/tops.py`, `yagds/sync/base_watch.py` |
| Unmounted nested filesystem guard | `unmounted_above` (`yagds/sync/base_watch.py`) |
| Populated folder adoption | `yagds/sync/ext_adopt.py` |
| Download-only gates | `yagds/sync/oneway.py` |
