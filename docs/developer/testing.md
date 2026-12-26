# Testing

yagds uses two automated test layers (unit tests and hook-free end-to-end tests against a local fake Drive) plus optional live test scripts for real Google Drive accounts.

An autouse fixture in `tests/conftest.py` blocks all non-loopback DNS lookups and socket connections with `ExternalNetworkBlocked`. The end-to-end harness enforces the same guard in every subprocess it spawns, and `_isolated_home` redirects `HOME`, XDG directories, `YAGDS_CONFIG_DIR`, and `YAGDS_SOCKET_PATH` into temporary folders.

## Running checks

```sh
ruff check yagds tests scripts
python -m pytest -q -n 16
python -m pytest -q tests/unit/core/test_yaml_config.py
python -m pytest -q -n 4 tests/e2e/
```

Set `YAGDS_KEEP_TMP=1` to keep the session temporary directory after a run for inspection.

## Optional local checks

Run the [large library benchmark](benchmark.md) to measure local indexing and restart costs. To inspect six suspected differences between the simulator and Google Drive, run the following command from the repository root.

```sh
.venv/bin/python scripts/probe_fake_drive.py
```

Each line reports a separate local observation and how to compare it with Drive. These probes require no credentials and cannot establish live behavior.

## Organizing tests

Group unit tests by the component they exercise and end-to-end tests by observable behavior. Extend an existing module when it covers the same subject. Use classes to group related scenarios and fixtures for shared setup. Parameterize variations that follow the same steps. Each case must run independently. Assert outcomes directly when the exact wording of a message is incidental.

## Unit tests (`tests/unit/`)

- `tests/unit/app/`: IPC server, CLI surface, offline command limits, and loopback OAuth login.
- `tests/unit/core/`: SQLite schema and queries, YAML configuration loader and validation, FreeDesktop trash behavior, and home-directory isolation.
- `tests/unit/drive/`: Change poller, backoff, feed coalescing, and resource processing.
- `tests/unit/fakedrive/`: Raw HTTP contract tests for the fake Drive server.
- `tests/unit/sync/`: Pure scan planner (`scan_plan.py`), inotify watcher and coalescing, in-flight registries, conflict logic, and Drive path parsing.
- `tests/unit/tools/`: End-to-end helper checks and live-test script checks.

## End-to-end tests (`tests/e2e/`)

End-to-end tests launch the real `yagds run` command with `config.yaml` folder mappings against `tests/fakedrive/`. They use no in-engine test hooks: only fake Drive faults (`delay`, `corrupt`, HTTP errors) and real `SIGTERM` or `SIGKILL` signals.

- `test_recovery.py` covers interrupted uploads, lost connections, sign-in recovery, file attributes and returning storage.
- `test_core_safety.py`: First sync, two-way edits and moves, trash-only deletes on both sides, MD5 mismatch retry, no-overwrite download placement, edit/edit conflicts, missing and empty mapped-folder guards, `SIGTERM`/`SIGKILL` crash recovery during delayed downloads, HTTP 503 retry with activity logging, and cloud move-out handling.
- `test_config_reconciler.py`: Multiple mapped folders with no My Drive root on disk, detaching removed mappings without deleting local files, warning on missing Drive folders without creating them, changing a local path to detach and re-adopt, `id:<drive_id>` disambiguation, `ignore` rules, and non-zero exit on invalid or overlapping `config.yaml`.
- `test_custom_location_adoption.py`: Adopting populated local directories (linking identical files with no transfer, raising conflicts on differences, uploading/downloading one-sided items, and matching Google Docs link files by ID).
- `test_gdocs.py`: Native Google Docs link-file and shortcut download behavior.

See [e2e-tests.md](e2e-tests.md) for fixture and helper details.

## The fake Drive (`tests/fakedrive/`)

`tests/fakedrive/` is a standard-library HTTP server simulating Google Drive v3 and OAuth on a loopback port. It is frozen: update it only when a real Google Drive test demonstrates a mismatch.

To run it standalone for manual checks:

```sh
python -m tests.fakedrive --port 8765 --user test@example.test
```

## Live test mode

`YAGDS_TEST_MODE=1` restricts every outbound request URL to loopback hosts (`guard_url` in `yagds/core/config.py`) and confines local trash operations to `$XDG_DATA_HOME/Trash`. Never set `YAGDS_TEST_MODE` when talking to real Google Drive.

## Live test scripts (`scripts/live_test/`)

The scripts in `scripts/live_test/` (`env.sh`, `remote.py`, `compare.py`, `workload.py`) support testing against a dedicated Google test account. Use them only with an account that holds no important data.

1. Set `YAGDS_LIVE_ACCOUNT` and an absolute `YAGDS_LIVE_DIR`, then source `scripts/live_test/env.sh`.
2. Authorize the account with `g account add --headless`.
3. Write `$YAGDS_LIVE_DIR/config/config.yaml` mapping a test Drive folder to a local directory.
4. Run `g run` in a terminal, exercise edits and transfers using `r` (`remote.py`) and `c` (`compare.py`), and stop with `Ctrl-C`.
5. Remove the test account with `g account remove <email> -y` when finished.

Never share `settings.db`, `client_secrets.json`, or OAuth redirect URLs.
