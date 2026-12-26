# End-to-end test harness

End-to-end tests in `tests/e2e/` launch the real `yagds run` process against `tests/fakedrive/` inside an isolated temporary home directory. No test-only hooks exist inside `yagds/`.

## Fixtures

Every test automatically receives the network guard and `_isolated_home` from `tests/conftest.py`. Test user addresses are imported as `from tests.conftest import ALICE, BOB`.

Fixtures provided by `tests/e2e/conftest.py`:

| Fixture | Purpose |
|---|---|
| `fake_drive_e2e` | Started `FakeDrive(seed=4242)` with user `ALICE`. Fails at teardown if `fake.internal_errors` is non-empty. |
| `isolated_env` | `IsolatedEnv` containing `home`, XDG paths, `yagds_config_dir`, `socket_path`, `sync_root`, and `env` with loopback URLs, `FAST_TIMINGS`, `NO_PROXY=127.0.0.1,localhost`, and `YAGDS_TEST_MODE=1`. |
| `daemon` | `Daemon` wrapper (not started until `.start()` is called). Cleaned up at teardown; prints a log digest on test failure. |

## Daemon wrapper (`tests/e2e/daemon.py`)

- `daemon.start(timeout=20.0)` launches `python -m yagds run` with stderr redirected to `daemon.log`, waits for IPC `ping`, and raises if the process exits early.
- `daemon.stop(timeout=15.0)` sends `SIGTERM` to the process group and falls back to `SIGKILL` if the process does not exit in time.
- `daemon.kill()` sends `SIGKILL` to simulate an abrupt crash.
- `daemon.ipc(command, timeout=30.0, **kwargs)` sends one JSON command line over the Unix socket and returns the decoded response. It raises `IPCError` on error responses.
- `daemon.wait_idle(email, timeout=30.0, cycles=2)` waits until `pending_works` is zero, state is `syncing` or `suspended`, and `cycles` additional poll cycles complete (triggered immediately via `test_poll_now`).
- `run_cli(env, *args, input=None, timeout=60.0, cwd=None)` invokes `python -m yagds` and returns a `CompletedProcess`.
- `add_account_headless(env, fake, email, sync_dir=None, cwd=None)` completes OAuth against the fake Drive without creating a My Drive base folder.

## Helpers (`tests/e2e/helpers.py`)

- `write_config(config_dir, folders=None, ignore=None)` writes `<config_dir>/config.yaml`.
- `seed_remote(fake, email, spec, top="root")` populates Drive folders and files and returns `{relative_path: file_id}`.
- `write_tree(root, spec)` creates local files and directories from a dict spec.
- `snapshot_local(root, ignore=(), with_mtime=True)` and `snapshot_remote(fake, email, top="root")` capture tree states for comparison.
- `compare_trees(local, remote, ...)` returns a `TreeDiff` (`.empty`, `.only_local`, `.only_remote`, `.different`).
- `wait_until(pred, timeout=10.0, interval=0.02, message=None)` polls a predicate until truthy.
- `wait_for_convergence(local_root, fake, email, top="root", timeout=30.0, ignore=(), **kw)` waits until local and remote trees match.

## Fake Drive faults and actor

Use `fake.actor(email)` to simulate remote Drive clients (`create_folder`, `create_file`, `create_google_doc`, `create_shortcut`, `modify`, `rename`, `move`, `trash`, `untrash`, `delete`).

Use `fake.add_fault(action=..., method=..., path=..., times=...)` to inject server and network faults:

- `error`: return a preset error (for example `backendError`, `rateLimit429`, `notFound`) or custom status.
- `delay`: pause before responding normally.
- `corrupt`: invert one byte in the response body while preserving status and length.
- `drop`, `drop_request`, `truncate`, `stall`: simulate connection failures.
- `hold`, `hold_reply`: block a request until `rule.release()` is called.
- `short_ack`: acknowledge only up to the previous 256 KiB boundary on resumable uploads.

Inspect outbound requests with `fake.requests(method=None, path=None)` and clear them between test phases with `fake.clear_log()`.

## Fast timers

`FAST_TIMINGS` in `tests/e2e/conftest.py` speeds up polling (`YAGDS_POLL_MIN=0.1`, `YAGDS_POLL_MAX=0.2`), delete delays (`YAGDS_DELETE_DELAY=0.15`, `YAGDS_DELETE_DELAY_MISSING=0.25`), move pairing (`YAGDS_MOVE_PAIR_DELAY=0.1`), retry waits (`YAGDS_RETRY_MAX_WAIT=0.3`, `YAGDS_WORK_RETRY_BASE=0.1`, `YAGDS_WORK_RETRY_MAX=0.5`), and add settle delays (`0`).

## Reading the account database in tests

Open `data-<account id>.db` read-only when the daemon may still be running:

```python
import sqlite3

db = next(isolated_env.yagds_config_dir.glob("data-*.db"))
con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
con.row_factory = sqlite3.Row
```

## Proxy isolation

`tests/e2e/conftest.py` points `HTTP_PROXY`, `HTTPS_PROXY`, and `ALL_PROXY` at a closed loopback port while setting `NO_PROXY=127.0.0.1,localhost` and `no_proxy=127.0.0.1,localhost`. `httpx` connects directly to the loopback fake Drive and fails closed on any non-loopback address.
