# Contributing

Read [architecture.md](architecture.md) before modifying the sync engine and [testing.md](testing.md) before writing tests.

## Setup

Install Python 3.12 or later on Linux, then create a virtual environment and install test dependencies:

```sh
python -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
```

The `test` extra installs `pytest`, `pytest-xdist`, and `ruff`.

## Checks

Run both checks before committing any change:

```sh
ruff check yagds tests scripts
python -m pytest -q -n 16
```

Run tests as a normal user, never root. Root ignores file permissions, which breaks permission-failure tests. Ruff checks `F` rules (Pyflakes).

## Test rules

- Never add test-only hooks (`crash_point`, `fail_point`, `fail_errno_point`, `test_pause`, `hold_point`, or `armed_hold`) to `yagds/`.
- Keep end-to-end tests in `tests/e2e/` driving the real `yagds run` process against `tests/fakedrive/`, using only fake Drive faults (`delay`, HTTP errors) and real `SIGTERM` or `SIGKILL` signals.
- Wait on real conditions with `wait_until`, `wait_for_convergence`, or `daemon.wait_idle` instead of fixed sleeps.
- Do not add tests that access the network or the real home directory.
- Keep unit tests grouped under `tests/unit/` matching the package domain (`app/`, `core/`, `drive/`, `fakedrive/`, `sync/`, `tools/`).
- Leave `tests/fakedrive/` frozen unless a real Google Drive run proves a gap.

## Safety rules

Review [../safety.md](../safety.md) when changing sync, trash, placement, conflict, or guard code. Any change that alters a data-loss rule must explain why in the commit message, update `docs/safety.md`, and include a test covering the new behavior.

## Commit messages

Use a capitalized one-line subject with no trailing period, followed by a wrapped body explaining what changed and what verification ran.
