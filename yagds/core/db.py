from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple, Union

from .config import (
    _env_float,
    ensure_private_file,
    get_account_db_path,
    get_default_conflict_resolutions,
    get_settings_db_path,
    is_test_mode,
)
from .models import (
    Account,
    ActivityRecord,
    CloudFlag,
    CloudItem,
    CloudItemType,
    CloudResource,
    ConflictCase,
    ConflictRecord,
    ConflictResolution,
    ErrorNotice,
    FSFlag,
    FSItem,
    FSItemType,
    SpecialRootID,
    SyncChoice,
    SyncFlag,
    SyncNode,
)


def _snapshot(path: Path, dest: sqlite3.Connection) -> None:
    """Copy an idle database without creating SQLite journal or shared memory files.

    An immutable connection cannot see uncheckpointed transactions. Refuse
    a pending journal instead of silently using an older sync baseline.
    """
    def version():
        for suffix in ("-wal", "-journal"):
            try:
                size = Path(str(path) + suffix).stat().st_size
            except FileNotFoundError:
                continue
            if size:
                raise ValueError(f"{path.name} has pending changes. Close yagds before previewing.")
        st = path.stat()
        return st.st_ino, st.st_size, st.st_mtime_ns

    before = version()
    source = sqlite3.connect(path.absolute().as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        source.backup(dest)
    finally:
        source.close()
    if before != version():
        raise ValueError(f"{path.name} changed. Run the preview again.")


class SettingsDB:
    """Manages global configuration and registered account identities in settings.db."""

    def __init__(self, db_path: Optional[Union[str, Path]] = None, *, in_memory: bool = False) -> None:
        self.in_memory = in_memory
        self.path = Path(db_path or ":memory:") if in_memory else Path(db_path or get_settings_db_path())
        if not in_memory:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            # Tokens must be private before SQLite opens the file.
            ensure_private_file(self.path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(":memory:" if in_memory else str(self.path),
                                     check_same_thread=False, timeout=self.LOCK_WAIT)
        self._conn.row_factory = sqlite3.Row
        if in_memory and db_path:
            _snapshot(self.path, self._conn)
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self._conn:
            self._conn.execute("PRAGMA journal_mode = WAL;")
            self._conn.execute("PRAGMA synchronous = NORMAL;")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS accounts (
                    id TEXT NOT NULL PRIMARY KEY,
                    cloud TEXT NOT NULL,
                    email TEXT NOT NULL,
                    name TEXT NOT NULL,
                    photo_url TEXT,
                    read_only BOOLEAN NOT NULL DEFAULT 0,
                    extras JSON NOT NULL,
                    added_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    encoded_value BLOB
                );
                """
            )

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except Exception:
                pass

    def __del__(self) -> None:
        self.close()

    def __enter__(self) -> SettingsDB:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    # Account CRUD
    def add_account(self, account: Account) -> None:
        """Insert or update an account."""
        with self._lock, self._conn:
            extras_json = json.dumps(account.extras)
            self._conn.execute(
                """
                INSERT INTO accounts (id, cloud, email, name, photo_url, read_only, extras, added_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, COALESCE(?, CURRENT_TIMESTAMP))
                ON CONFLICT(id) DO UPDATE SET
                    cloud = excluded.cloud,
                    email = excluded.email,
                    name = excluded.name,
                    photo_url = excluded.photo_url,
                    read_only = excluded.read_only,
                    extras = excluded.extras;
                """,
                (
                    account.id,
                    account.cloud,
                    account.email,
                    account.name,
                    account.photo_url,
                    1 if account.read_only else 0,
                    extras_json,
                    account.added_at,
                ),
            )

    def get_account(self, account_id: str) -> Optional[Account]:
        """Retrieve an account by its unique provider ID."""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT id, cloud, email, name, photo_url, read_only, extras, added_at FROM accounts WHERE id = ?",
                (account_id,),
            )
            row = cursor.fetchone()
            if not row:
                return None
            return Account(
                id=row["id"],
                cloud=row["cloud"],
                email=row["email"],
                name=row["name"],
                photo_url=row["photo_url"],
                read_only=bool(row["read_only"]),
                extras=json.loads(row["extras"]) if row["extras"] else {},
                added_at=row["added_at"],
            )

    def get_account_by_email(self, email: str) -> Optional[Account]:
        """Retrieve an account by email."""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT id, cloud, email, name, photo_url, read_only, extras, added_at FROM accounts WHERE email = ?",
                (email,),
            )
            row = cursor.fetchone()
            if not row:
                return None
            return Account(
                id=row["id"],
                cloud=row["cloud"],
                email=row["email"],
                name=row["name"],
                photo_url=row["photo_url"],
                read_only=bool(row["read_only"]),
                extras=json.loads(row["extras"]) if row["extras"] else {},
                added_at=row["added_at"],
            )

    def list_accounts(self) -> List[Account]:
        """List all configured accounts."""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT id, cloud, email, name, photo_url, read_only, extras, added_at FROM accounts ORDER BY added_at ASC"
            )
            accounts = []
            for row in cursor.fetchall():
                accounts.append(
                    Account(
                        id=row["id"],
                        cloud=row["cloud"],
                        email=row["email"],
                        name=row["name"],
                        photo_url=row["photo_url"],
                        read_only=bool(row["read_only"]),
                        extras=json.loads(row["extras"]) if row["extras"] else {},
                        added_at=row["added_at"],
                    )
                )
            return accounts

    def remove_account(self, account_id: str) -> bool:
        """Remove an account by ID."""
        with self._lock, self._conn:
            cursor = self._conn.execute("DELETE FROM accounts WHERE id = ?", (account_id,))
            return cursor.rowcount > 0

    def update_account_extras(self, account_id: str, extras: Dict[str, Any]) -> None:
        """Merge updates into an account's extras JSON object."""
        with self._lock, self._conn:
            existing = self.get_account(account_id)
            if not existing:
                raise KeyError(f"Account {account_id} not found")
            merged = {**existing.extras, **extras}
            self._conn.execute(
                "UPDATE accounts SET extras = ? WHERE id = ?",
                (json.dumps(merged), account_id),
            )

    # Global Settings Key-Value
    def get_setting(self, key: str, default: Any = None) -> Any:
        """Retrieve and JSON-decode a setting value."""
        with self._lock:
            cursor = self._conn.execute("SELECT encoded_value FROM settings WHERE key = ?", (key,))
            row = cursor.fetchone()
            if not row or row["encoded_value"] is None:
                return default
            return json.loads(row["encoded_value"].decode("utf-8"))

    def set_setting(self, key: str, value: Any) -> None:
        """Store a JSON-encoded setting value."""
        encoded = json.dumps(value).encode("utf-8")
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO settings (key, encoded_value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET encoded_value = excluded.encoded_value",
                (key, encoded),
            )

    LOCK_WAIT = 30.0  # the connection's timeout (sqlite3.connect)

    def get_all_settings(self) -> Dict[str, Any]:
        """Return all global settings as a dictionary."""
        with self._lock:
            cursor = self._conn.execute("SELECT key, encoded_value FROM settings")
            result = {}
            for row in cursor.fetchall():
                if row["encoded_value"] is not None:
                    result[row["key"]] = json.loads(row["encoded_value"].decode("utf-8"))
            return result

    def remove_setting(self, key: str) -> bool:
        """Delete a setting key."""
        with self._lock, self._conn:
            cursor = self._conn.execute("DELETE FROM settings WHERE key = ?", (key,))
            return cursor.rowcount > 0


# sync_prefs key of a recorded local move not yet applied in the cloud:
# MOVE_RECORD_PREFIX<node id> -> {"parent": the folder it left, "name": ...}
# (sync/base.py LMOVE_PREFIX).
MOVE_RECORD_PREFIX = "lmove:"


class _AccountConnection(sqlite3.Connection):
    """The account DB connection. `with conn:` ends a transaction (commit
    or rollback), except inside AccountSyncDB.batch(): there it is a
    savepoint (released, or rolled back on an exception), and the batch
    commits once at its end.

    Test mode only (YAGDS_TEST_COMMIT_DELAY): every commit takes this much
    longer, as a commit with synchronous=FULL does on a real disk (an
    fsync), where tests run on tmpfs. It shows code that commits once per
    row on the event loop."""

    commit_delay = 0.0
    batch_depth = 0

    def __enter__(self) -> "_AccountConnection":
        if self.batch_depth:
            self.execute("SAVEPOINT yagds_item")
            return self
        return super().__enter__()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        if self.batch_depth:
            if self.in_transaction:  # SQLite may have rolled the whole transaction back on an error
                if exc_type is not None:
                    self.execute("ROLLBACK TO yagds_item")
                self.execute("RELEASE yagds_item")
            return False
        res = super().__exit__(exc_type, exc, tb)
        if exc_type is None:
            self.slow_commit()
        return res

    def slow_commit(self) -> None:
        if self.commit_delay > 0:
            time.sleep(self.commit_delay)


def _account_connect(path: str) -> _AccountConnection:
    conn = sqlite3.connect(path, check_same_thread=False, timeout=30.0, factory=_AccountConnection)
    if is_test_mode():
        conn.commit_delay = _env_float("YAGDS_TEST_COMMIT_DELAY", 0.0)  # type: ignore[attr-defined]
    return conn  # type: ignore[return-value]


class AccountSyncDB:
    """Manages the full sync state, filesystem cache, cloud cache, and choices for an account."""

    def __init__(self, account_id: str, db_path: Optional[Union[str, Path]] = None, *,
                 in_memory: bool = False) -> None:
        self.account_id = account_id
        self.path = Path(db_path or ":memory:") if in_memory else Path(db_path or get_account_db_path(account_id))
        if not in_memory:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            ensure_private_file(self.path)
        self._lock = threading.RLock()
        self._conn = _account_connect(":memory:" if in_memory else str(self.path))
        self._conn.row_factory = sqlite3.Row
        if in_memory:
            self._conn.execute("PRAGMA temp_store = MEMORY")
            if db_path:
                _snapshot(self.path, self._conn)
        self._init_schema()

    @contextmanager
    def batch(self) -> Iterator[None]:
        """Run many writes as one transaction: one commit (one fsync, with
        synchronous=FULL) at the end instead of one per write. For loops
        on the event loop that write a row or more per item (a listing
        page, a change page). Each write inside is a savepoint, so one that
        fails rolls back alone, as it would on its own. The lock is held
        throughout, so no other thread commits or rolls back part of it.
        What was written is committed at the end even when an exception
        leaves the batch, as separate commits would have been.

        Never hold a batch across an await, a hand-off to a thread or a
        change on disk or in Drive: those must see their record committed
        (the order of record and act is a safety rule). Nested batches
        join the outer one."""
        with self._lock:
            conn = self._conn
            if conn.batch_depth:
                conn.batch_depth += 1
                try:
                    yield
                finally:
                    conn.batch_depth -= 1
                return
            if not conn.in_transaction:
                conn.execute("BEGIN")
            conn.batch_depth = 1
            try:
                yield
            finally:
                conn.batch_depth = 0
                if conn.in_transaction:
                    try:
                        conn.commit()
                    except BaseException:
                        conn.rollback()
                        raise
                    conn.slow_commit()


    def _init_schema(self) -> None:
        with self._lock, self._conn:
            self._conn.execute("PRAGMA journal_mode = WAL;")
            # FULL: a commit is durable when it returns. With NORMAL a power
            # cut can roll back a committed rename or delete record while
            # the disk already shows it, and the next scan would then take
            # the old name as missing (a cloud delete) and the new one as new.
            self._conn.execute("PRAGMA synchronous = FULL;")
            self._conn.execute("PRAGMA foreign_keys = ON;")

            # 1. Unified hierarchy nodes
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS nodes (
                    node_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    parent_id INTEGER REFERENCES nodes(node_id) ON DELETE RESTRICT,
                    sync_flags INT NOT NULL
                );
                """
            )
            self._conn.execute("CREATE INDEX IF NOT EXISTS nodes_parent_id ON nodes (parent_id);")

            # 2. Local filesystem items
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS fs_items (
                    node_id INTEGER PRIMARY KEY REFERENCES nodes(node_id) ON DELETE CASCADE,
                    fs_name TEXT NOT NULL,
                    fs_type TEXT NOT NULL,
                    fs_mtime REAL NOT NULL,
                    fs_size INTEGER NOT NULL,
                    fs_ino TEXT NOT NULL,
                    fs_flags INTEGER NOT NULL DEFAULT 0
                );
                """
            )
            self._conn.execute("CREATE INDEX IF NOT EXISTS fs_items_fs_flags ON fs_items (fs_flags);")
            self._conn.execute("CREATE INDEX IF NOT EXISTS fs_items_fs_name ON fs_items (fs_name);")
            self._conn.execute("CREATE INDEX IF NOT EXISTS fs_items_fs_ino ON fs_items (fs_ino);")

            # 3. Synchronized cloud items
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS cl_items (
                    node_id INTEGER PRIMARY KEY REFERENCES nodes(node_id) ON DELETE CASCADE,
                    cl_id TEXT NOT NULL,
                    cl_name TEXT NOT NULL,
                    cl_type TEXT NOT NULL,
                    cl_mtime REAL NOT NULL,
                    cl_size INTEGER,
                    cl_mime_type TEXT,
                    cl_checksum TEXT,
                    cl_flags INTEGER NOT NULL DEFAULT 0
                );
                """
            )
            self._conn.execute("CREATE INDEX IF NOT EXISTS cl_items_cl_id ON cl_items (cl_id);")
            self._conn.execute("CREATE INDEX IF NOT EXISTS cl_items_cl_name ON cl_items (cl_name);")
            self._conn.execute("CREATE INDEX IF NOT EXISTS cl_items_cl_type ON cl_items (cl_type);")

            # 4. Selective sync choices
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS sync_choices (
                    node_id INTEGER PRIMARY KEY REFERENCES nodes(node_id) ON DELETE CASCADE,
                    chosen_sync_flags INT NOT NULL,
                    chosen_location TEXT
                );
                """
            )

            # 5. Sync preferences (export options, ignore rules, conflict resolutions)
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS sync_prefs (
                    key TEXT PRIMARY KEY,
                    encoded_value BLOB
                );
                """
            )

            # 6. Raw cloud resource cache (Drive files)
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS cl_resources (
                    props JSON NOT NULL,
                    cl_id TEXT NOT NULL PRIMARY KEY,
                    cl_name TEXT NOT NULL,
                    cl_type TEXT NOT NULL,
                    cl_mtime REAL NOT NULL,
                    cl_size INTEGER,
                    cl_mime_type TEXT,
                    cl_checksum TEXT
                );
                """
            )

            # 7. Cloud parent mappings
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS cl_parents (
                    cl_id TEXT NOT NULL REFERENCES cl_resources(cl_id) ON DELETE CASCADE,
                    parent_id TEXT NOT NULL,
                    PRIMARY KEY(cl_id, parent_id)
                );
                """
            )
            self._conn.execute("CREATE INDEX IF NOT EXISTS cl_parents_parent_id ON cl_parents (parent_id);")

            # 8. Cloud folder refresh timestamps
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS cl_refreshes (
                    parent_id TEXT NOT NULL PRIMARY KEY,
                    refresh_time REAL NOT NULL
                );
                """
            )

            # 9. Cloud change tokens (pageToken)
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS cl_change_tokens (
                    top_id TEXT NOT NULL PRIMARY KEY,
                    change_token TEXT NOT NULL
                );
                """
            )

            # 10. Cloud extra key-value storage (upload sessions, last sync revisions)
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS cl_extras (
                    cl_id TEXT NOT NULL REFERENCES cl_resources(cl_id) ON DELETE CASCADE,
                    key TEXT NOT NULL,
                    value JSON NOT NULL,
                    PRIMARY KEY(cl_id, key)
                );
                """
            )

            # 11. Conflicts
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS conflicts (
                    node_id INTEGER PRIMARY KEY REFERENCES nodes(node_id) ON DELETE CASCADE,
                    case_name TEXT NOT NULL,
                    resolution TEXT NOT NULL,
                    path TEXT,
                    cl_id TEXT,
                    message TEXT,
                    created_at REAL NOT NULL
                );
                """
            )

            # 12. Sync errors / Notices
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS sync_errors (
                    notice_id TEXT PRIMARY KEY,
                    node_id INTEGER,
                    error_type TEXT NOT NULL,
                    message TEXT NOT NULL,
                    path TEXT,
                    options JSON NOT NULL,
                    created_at REAL NOT NULL
                );
                """
            )

            # 13. Activities feed
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS acts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    act_type INTEGER NOT NULL,
                    generated_at REAL NOT NULL,
                    did_at REAL
                );
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS act_parts (
                    id INTEGER NOT NULL,
                    part_key INTEGER NOT NULL,
                    part_content TEXT,
                    PRIMARY KEY(id, part_key)
                );
                """
            )
            self._conn.execute("CREATE INDEX IF NOT EXISTS act_parts_part_content ON act_parts (part_content);")

            # Initialize special root containers if they do not exist
            special_roots = [
                (SpecialRootID.MAIN.value, SyncFlag.PEGGED.value),
                (SpecialRootID.SHARED.value, SyncFlag.UNSYNCED.value),
                (SpecialRootID.TEAM.value, SyncFlag.UNSYNCED.value),
            ]
            for root_id, flags in special_roots:
                self._conn.execute(
                    """
                    INSERT INTO nodes (node_id, parent_id, sync_flags)
                    VALUES (?, NULL, ?)
                    ON CONFLICT(node_id) DO NOTHING;
                    """,
                    (root_id, flags),
                )
        self.normalise_root_flags()

    def change_count(self) -> int:
        """Rows inserted, updated or deleted through this connection so far
        (a cheap 'has anything been written since' check for caches)."""
        with self._lock:
            try:
                return self._conn.total_changes
            except sqlite3.ProgrammingError:
                return -1

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except Exception:
                pass

    def __del__(self) -> None:
        self.close()

    def __enter__(self) -> AccountSyncDB:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    # --- Node Operations ---
    def add_node(
        self,
        parent_id: Optional[int],
        sync_flags: SyncFlag = SyncFlag.UNSYNCED,
        node_id: Optional[int] = None,
    ) -> int:
        """Create a new node in the sync hierarchy."""
        with self._lock, self._conn:
            if node_id is not None:
                self._conn.execute(
                    "INSERT INTO nodes (node_id, parent_id, sync_flags) VALUES (?, ?, ?)",
                    (node_id, parent_id, int(sync_flags)),
                )
                return node_id
            cursor = self._conn.execute(
                "INSERT INTO nodes (parent_id, sync_flags) VALUES (?, ?)",
                (parent_id, int(sync_flags)),
            )
            return int(cursor.lastrowid)

    def get_node(self, node_id: int) -> Optional[SyncNode]:
        """Fetch node record by its node_id."""
        with self._lock:
            cursor = self._conn.execute(
                "SELECT node_id, parent_id, sync_flags FROM nodes WHERE node_id = ?",
                (node_id,),
            )
            row = cursor.fetchone()
            if not row:
                return None
            return SyncNode(
                node_id=row["node_id"],
                parent_id=row["parent_id"],
                sync_flags=SyncFlag(row["sync_flags"]),
            )

    def get_node_by_cl_id(self, cl_id: str) -> Optional[SyncNode]:
        """Locate sync node by remote cloud ID."""
        with self._lock:
            cursor = self._conn.execute(
                """
                SELECT n.node_id, n.parent_id, n.sync_flags
                FROM nodes n
                JOIN cl_items c ON n.node_id = c.node_id
                WHERE c.cl_id = ?
                """,
                (cl_id,),
            )
            row = cursor.fetchone()
            if not row:
                return None
            return SyncNode(
                node_id=row["node_id"],
                parent_id=row["parent_id"],
                sync_flags=SyncFlag(row["sync_flags"]),
            )

    def get_node_children(self, parent_id: int) -> List[SyncNode]:
        """Return all direct child nodes for a parent."""
        with self._lock:
            cursor = self._conn.execute(
                # A custom-location top (EXT) is independent of its cloud
                # parent: never one of its children.
                "SELECT node_id, parent_id, sync_flags FROM nodes WHERE parent_id = ? AND (sync_flags & 8) = 0",
                (parent_id,),
            )
            return [
                SyncNode(
                    node_id=row["node_id"],
                    parent_id=row["parent_id"],
                    sync_flags=SyncFlag(row["sync_flags"]),
                )
                for row in cursor.fetchall()
            ]

    def delete_node(self, node_id: int) -> bool:
        """Delete node and cascading tables."""
        with self._lock, self._conn:
            self._unname_move_sources([node_id])
            cursor = self._conn.execute("DELETE FROM nodes WHERE node_id = ?", (node_id,))
            return cursor.rowcount > 0

    def _unname_move_sources(self, ids: Iterable[int]) -> None:
        """Inside the transaction that deletes the node rows `ids`: a
        recorded local move (sync pref MOVE_RECORD_PREFIX<node>) whose
        source folder (its "parent") is one of them no longer names it. The
        move is then sent from wherever the item's cloud copy is
        (sync/local_to_cloud.py MoveCloudItem), and the write guard and the
        replay have no gone node to refuse it on (sync/base_watch.py
        `drive_write_ok`). Every deletion of node rows goes through here
        (delete_node, delete_subtree, forget_subtree). A drive or shared
        item that stops being synced takes the items moved out of it with
        it first (sync/tops.py `_drop_drive`), so this never lets out a
        move from a folder that was refused."""
        gone = set(ids)
        if not gone:
            return
        # A range on the primary key (an index search, not a scan of every
        # pref): this runs for every deletion of rows, thousands in a row
        # for a large folder deleted in Drive.
        lo = MOVE_RECORD_PREFIX
        hi = MOVE_RECORD_PREFIX[:-1] + chr(ord(MOVE_RECORD_PREFIX[-1]) + 1)
        rows = self._conn.execute("SELECT key, encoded_value FROM sync_prefs WHERE key >= ? AND key < ?",
                                  (lo, hi)).fetchall()
        for row in rows:
            try:
                mk = json.loads(row["encoded_value"].decode("utf-8")) if row["encoded_value"] is not None else None
            except (ValueError, UnicodeDecodeError):
                continue
            if isinstance(mk, dict) and mk.get("parent") in gone:
                mk = {k: v for k, v in mk.items() if k != "parent"}
                self._conn.execute("UPDATE sync_prefs SET encoded_value = ? WHERE key = ?",
                                   (json.dumps(mk).encode("utf-8"), row["key"]))

    # --- Synced Item CRUD & Transactions ---
    def add_synced_item(
        self,
        node_id: int,
        fs_item: Optional[FSItem] = None,
        cl_item: Optional[CloudItem] = None,
    ) -> None:
        """Associate local filesystem and/or cloud records with a sync node."""
        with self._lock, self._conn:
            if fs_item:
                self._conn.execute(
                    """
                    INSERT INTO fs_items (node_id, fs_name, fs_type, fs_mtime, fs_size, fs_ino, fs_flags)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(node_id) DO UPDATE SET
                        fs_name = excluded.fs_name,
                        fs_type = excluded.fs_type,
                        fs_mtime = excluded.fs_mtime,
                        fs_size = excluded.fs_size,
                        fs_ino = excluded.fs_ino,
                        fs_flags = excluded.fs_flags;
                    """,
                    (
                        node_id,
                        fs_item.fs_name,
                        fs_item.fs_type,
                        fs_item.fs_mtime,
                        fs_item.fs_size,
                        fs_item.fs_ino,
                        int(fs_item.fs_flags),
                    ),
                )
            if cl_item:
                self._conn.execute(
                    """
                    INSERT INTO cl_items (node_id, cl_id, cl_name, cl_type, cl_mtime, cl_size, cl_mime_type, cl_checksum, cl_flags)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(node_id) DO UPDATE SET
                        cl_id = excluded.cl_id,
                        cl_name = excluded.cl_name,
                        cl_type = excluded.cl_type,
                        cl_mtime = excluded.cl_mtime,
                        cl_size = excluded.cl_size,
                        cl_mime_type = excluded.cl_mime_type,
                        cl_checksum = excluded.cl_checksum,
                        cl_flags = excluded.cl_flags;
                    """,
                    (
                        node_id,
                        cl_item.cl_id,
                        cl_item.cl_name,
                        cl_item.cl_type,
                        cl_item.cl_mtime,
                        cl_item.cl_size,
                        cl_item.cl_mime_type,
                        cl_item.cl_checksum,
                        int(cl_item.cl_flags),
                    ),
                )

    def update_synced_item(
        self,
        node_id: int,
        fs: Optional[Dict[str, Any]] = None,
        cl: Optional[Dict[str, Any]] = None,
        node: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Atomically update filesystem, cloud, and node properties in a single transaction."""
        with self._lock, self._conn:
            if node:
                clauses = []
                values = []
                for k, v in node.items():
                    clauses.append(f"{k} = ?")
                    values.append(int(v) if isinstance(v, (SyncFlag, int)) else v)
                values.append(node_id)
                self._conn.execute(f"UPDATE nodes SET {', '.join(clauses)} WHERE node_id = ?", values)

            if fs:
                # Check if fs_items row exists
                cur = self._conn.execute("SELECT 1 FROM fs_items WHERE node_id = ?", (node_id,))
                if cur.fetchone():
                    clauses = []
                    values = []
                    for k, v in fs.items():
                        clauses.append(f"{k} = ?")
                        values.append(int(v) if isinstance(v, (FSFlag, int)) else v)
                    values.append(node_id)
                    self._conn.execute(f"UPDATE fs_items SET {', '.join(clauses)} WHERE node_id = ?", values)
                else:
                    self._conn.execute(
                        """
                        INSERT INTO fs_items (node_id, fs_name, fs_type, fs_mtime, fs_size, fs_ino, fs_flags)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            node_id,
                            fs.get("fs_name", ""),
                            fs.get("fs_type", FSItemType.REG.value),
                            fs.get("fs_mtime", 0.0),
                            fs.get("fs_size", 0),
                            fs.get("fs_ino", ""),
                            int(fs.get("fs_flags", FSFlag.NONE)),
                        ),
                    )

            if cl:
                cur = self._conn.execute("SELECT 1 FROM cl_items WHERE node_id = ?", (node_id,))
                if cur.fetchone():
                    clauses = []
                    values = []
                    for k, v in cl.items():
                        clauses.append(f"{k} = ?")
                        values.append(int(v) if isinstance(v, (CloudFlag, int)) else v)
                    values.append(node_id)
                    self._conn.execute(f"UPDATE cl_items SET {', '.join(clauses)} WHERE node_id = ?", values)
                else:
                    self._conn.execute(
                        """
                        INSERT INTO cl_items (node_id, cl_id, cl_name, cl_type, cl_mtime, cl_size, cl_mime_type, cl_checksum, cl_flags)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            node_id,
                            cl.get("cl_id", ""),
                            cl.get("cl_name", ""),
                            cl.get("cl_type", CloudItemType.BLOB.value),
                            cl.get("cl_mtime", 0.0),
                            cl.get("cl_size"),
                            cl.get("cl_mime_type"),
                            cl.get("cl_checksum"),
                            int(cl.get("cl_flags", CloudFlag.NONE)),
                        ),
                    )

    def delete_synced_item_from_fs(self, node_id: int) -> None:
        """Evict item from local filesystem tracking and reset sync_flags to UNSYNCED."""
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM fs_items WHERE node_id = ?", (node_id,))
            self._conn.execute(
                "UPDATE nodes SET sync_flags = ? WHERE node_id = ?",
                (int(SyncFlag.UNSYNCED), node_id),
            )


    def delete_subtree(self, node_id: int) -> None:
        """Delete a node and every descendant node (children first)."""
        with self._lock, self._conn:
            order: List[int] = []
            stack = [node_id]
            while stack:
                nid = stack.pop()
                order.append(nid)
                # A custom-location top below (EXT) is not deleted with its
                # cloud parent: its own work decides (sync/ext_tops.py).
                cur = self._conn.execute("SELECT node_id FROM nodes WHERE parent_id = ? AND (sync_flags & 8) = 0",
                                         (nid,))
                stack.extend(int(r["node_id"]) for r in cur.fetchall())
            # A custom-location top still below (its cloud folder is alive
            # elsewhere) stays, detached from the rows that go.
            for nid in order:
                self._conn.execute("UPDATE nodes SET parent_id = NULL WHERE parent_id = ? AND (sync_flags & 8) != 0",
                                   (nid,))
            self._unname_move_sources(order)
            for nid in reversed(order):
                for table in ("fs_items", "cl_items", "sync_choices", "conflicts"):
                    self._conn.execute(f"DELETE FROM {table} WHERE node_id = ?", (nid,))
                self._conn.execute("DELETE FROM nodes WHERE node_id = ?", (nid,))

    def forget_subtree(self, node_id: int, pref_prefixes: Tuple[str, ...] = ()) -> List[str]:
        """forget_removed's DB part in one transaction (one
        commit per row, each an fsync, held the event loop for minutes on a
        13,000-item folder): every node from `node_id` down (custom
        locations below it stay, detached, as in delete_subtree) loses its
        rows, its sync prefs `<prefix><node id>`, and, below `node_id`, its
        cached resource and refresh time. Returns the cloud ids, `node_id`'s
        first when it has one."""
        sub = ("WITH RECURSIVE sub(id) AS (SELECT ? UNION ALL SELECT n.node_id FROM nodes n JOIN sub "
               "ON n.parent_id = sub.id WHERE (n.sync_flags & 8) = 0) ")
        with self._lock, self._conn:
            ids = [int(r[0]) for r in self._conn.execute(sub + "SELECT id FROM sub", (node_id,)).fetchall()]
            cl = {int(r[0]): str(r[1]) for r in self._conn.execute(
                sub + "SELECT c.node_id, c.cl_id FROM sub JOIN cl_items c ON c.node_id = sub.id", (node_id,))
                if r[1]}
            self._conn.execute("CREATE TEMP TABLE IF NOT EXISTS forget_ids (id INTEGER PRIMARY KEY)")
            self._conn.execute("DELETE FROM forget_ids")
            self._conn.executemany("INSERT OR IGNORE INTO forget_ids (id) VALUES (?)", [(i,) for i in ids])
            for prefix in pref_prefixes:
                self._conn.executemany("DELETE FROM sync_prefs WHERE key = ?", [(f"{prefix}{i}",) for i in ids])
            self._unname_move_sources(ids)
            self._conn.execute("UPDATE nodes SET parent_id = NULL WHERE parent_id IN (SELECT id FROM forget_ids) "
                               "AND (sync_flags & 8) != 0")
            for table in ("fs_items", "cl_items", "sync_choices", "conflicts"):
                self._conn.execute(f"DELETE FROM {table} WHERE node_id IN (SELECT id FROM forget_ids)")
            # Children first (parent_id references nodes): deepest last in `ids`.
            self._conn.executemany("DELETE FROM nodes WHERE node_id = ?", [(i,) for i in reversed(ids)])
            below = [(c,) for n, c in cl.items() if n != node_id]
            for stmt in ("DELETE FROM cl_parents WHERE cl_id = ?", "DELETE FROM cl_extras WHERE cl_id = ?",
                         "DELETE FROM cl_resources WHERE cl_id = ?", "DELETE FROM cl_refreshes WHERE parent_id = ?"):
                self._conn.executemany(stmt, below)
            self._conn.execute("DELETE FROM forget_ids")
        top = cl.get(node_id)
        return ([top] if top else []) + [c for n, c in cl.items() if n != node_id]

    def list_synced_nodes(self) -> List[tuple]:
        """(node_id, parent_id) of every non-special node with a local and a cloud row."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT n.node_id, n.parent_id FROM nodes n JOIN fs_items f ON n.node_id = f.node_id "
                "JOIN cl_items c ON n.node_id = c.node_id WHERE n.node_id > 0")
            return [(int(r["node_id"]), r["parent_id"]) for r in cur.fetchall()]

    def delete_fs_item(self, node_id: int) -> None:
        """Forget the local side of a node (the cloud row stays)."""
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM fs_items WHERE node_id = ?", (node_id,))

    def delete_cl_item(self, node_id: int) -> None:
        """Forget the cloud side of a node (the local row stays): its cloud
        copy is gone and the local copy was kept (yagds/sync/kept.py)."""
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM cl_items WHERE node_id = ?", (node_id,))


    def get_fs_item(self, node_id: int) -> Optional[FSItem]:
        """Fetch filesystem item entry by node_id."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT node_id, fs_name, fs_type, fs_mtime, fs_size, fs_ino, fs_flags FROM fs_items "
                "WHERE node_id = ?",
                (node_id,),
            )
            row = cur.fetchone()
            if not row:
                return None
            return FSItem(
                node_id=row["node_id"],
                fs_name=row["fs_name"],
                fs_type=row["fs_type"],
                fs_mtime=row["fs_mtime"],
                fs_size=row["fs_size"],
                fs_ino=row["fs_ino"],
                fs_flags=FSFlag(row["fs_flags"]),
            )

    def find_fs_by_ino(self, fs_ino: str) -> List[int]:
        """Nodes whose local row records this "dev/ino" (normally one)."""
        if not fs_ino:
            return []
        with self._lock:
            cur = self._conn.execute("SELECT node_id FROM fs_items WHERE fs_ino = ?", (fs_ino,))
            return [int(r["node_id"]) for r in cur.fetchall()]

    def get_fs_children(self, parent_id: int) -> Dict[int, FSItem]:
        """Fetch all children of a parent that exist on the local filesystem."""
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT f.node_id, f.fs_name, f.fs_type, f.fs_mtime, f.fs_size, f.fs_ino, f.fs_flags
                FROM nodes n
                JOIN fs_items f ON n.node_id = f.node_id
                WHERE n.parent_id = ? AND (f.fs_flags & 1) = 0
                """,
                (parent_id,),
            )
            result = {}
            for row in cur.fetchall():
                result[row["node_id"]] = FSItem(
                    node_id=row["node_id"],
                    fs_name=row["fs_name"],
                    fs_type=row["fs_type"],
                    fs_mtime=row["fs_mtime"],
                    fs_size=row["fs_size"],
                    fs_ino=row["fs_ino"],
                    fs_flags=FSFlag(row["fs_flags"]),
                )
            return result

    def get_cl_item(self, node_id: int) -> Optional[CloudItem]:
        """Fetch cloud item entry by node_id."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT node_id, cl_id, cl_name, cl_type, cl_mtime, cl_size, cl_mime_type, cl_checksum, cl_flags FROM cl_items WHERE node_id = ?",
                (node_id,),
            )
            row = cur.fetchone()
            if not row:
                return None
            return CloudItem(
                node_id=row["node_id"],
                cl_id=row["cl_id"],
                cl_name=row["cl_name"],
                cl_type=row["cl_type"],
                cl_mtime=row["cl_mtime"],
                cl_size=row["cl_size"],
                cl_mime_type=row["cl_mime_type"],
                cl_checksum=row["cl_checksum"],
                cl_flags=CloudFlag(row["cl_flags"]),
            )

    def get_cl_children(self, parent_id: int) -> Dict[int, CloudItem]:
        """Fetch all children of a parent that have associated cloud items."""
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT c.node_id, c.cl_id, c.cl_name, c.cl_type, c.cl_mtime, c.cl_size, c.cl_mime_type, c.cl_checksum, c.cl_flags
                FROM nodes n
                JOIN cl_items c ON n.node_id = c.node_id
                WHERE n.parent_id = ?
                """,
                (parent_id,),
            )
            result = {}
            for row in cur.fetchall():
                result[row["node_id"]] = CloudItem(
                    node_id=row["node_id"],
                    cl_id=row["cl_id"],
                    cl_name=row["cl_name"],
                    cl_type=row["cl_type"],
                    cl_mtime=row["cl_mtime"],
                    cl_size=row["cl_size"],
                    cl_mime_type=row["cl_mime_type"],
                    cl_checksum=row["cl_checksum"],
                    cl_flags=CloudFlag(row["cl_flags"]),
                )
            return result

    def subtree_cloud_state(self, node_id: int) -> Tuple[List[sqlite3.Row], List[Tuple[str, str]]]:
        """The cloud side of a subtree in two queries, for deciding a local
        delete without a request per folder. First: every node from
        `node_id` down (custom locations below it not entered) with its
        parent, effective flags, whether it has a local row, its last-synced
        cloud row (`cl_*`, NULL when none) and its cached cloud resource
        (`r_*`, `r_cached` 0 when not cached). Second: (parent cloud id,
        child cloud id) for every cached resource whose cached parent is a
        folder of the subtree."""
        sub = ("WITH RECURSIVE sub(id) AS (SELECT ? UNION ALL SELECT n.node_id FROM nodes n JOIN sub "
               "ON n.parent_id = sub.id WHERE (n.sync_flags & ?) = 0) ")
        args = (node_id, int(SyncFlag.EXT))
        with self._lock:
            rows = self._conn.execute(
                sub + "SELECT n.node_id, n.parent_id, COALESCE(sc.chosen_sync_flags, n.sync_flags) AS flags, "
                "f.node_id IS NOT NULL AS has_fs, c.cl_id, c.cl_type, c.cl_mtime, c.cl_checksum, "
                "r.cl_id IS NOT NULL AS r_cached, r.cl_mtime AS r_mtime, r.cl_checksum AS r_checksum "
                "FROM sub JOIN nodes n ON n.node_id = sub.id "
                "LEFT JOIN sync_choices sc ON sc.node_id = n.node_id "
                "LEFT JOIN fs_items f ON f.node_id = n.node_id "
                "LEFT JOIN cl_items c ON c.node_id = n.node_id "
                "LEFT JOIN cl_resources r ON r.cl_id = c.cl_id", args).fetchall()
            kids = self._conn.execute(
                sub + "SELECT p.parent_id, p.cl_id FROM sub JOIN cl_items c ON c.node_id = sub.id "
                "JOIN cl_parents p ON p.parent_id = c.cl_id JOIN cl_resources r ON r.cl_id = p.cl_id",
                args).fetchall()
        return list(rows), [(str(k[0]), str(k[1])) for k in kids]

    def get_cl_children_without_fs(self, parent_id: int) -> Dict[int, CloudItem]:
        """The children of a parent that have a cloud item and no local row
        (get_cl_children filtered in SQL: in a folder of thousands of synced
        files this returns the few unsynced ones without a query per child)."""
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT c.node_id, c.cl_id, c.cl_name, c.cl_type, c.cl_mtime, c.cl_size, c.cl_mime_type, c.cl_checksum, c.cl_flags
                FROM nodes n
                JOIN cl_items c ON n.node_id = c.node_id
                LEFT JOIN fs_items f ON f.node_id = n.node_id
                WHERE n.parent_id = ? AND f.node_id IS NULL
                """,
                (parent_id,),
            )
            return {
                row["node_id"]: CloudItem(
                    node_id=row["node_id"], cl_id=row["cl_id"], cl_name=row["cl_name"], cl_type=row["cl_type"],
                    cl_mtime=row["cl_mtime"], cl_size=row["cl_size"], cl_mime_type=row["cl_mime_type"],
                    cl_checksum=row["cl_checksum"], cl_flags=CloudFlag(row["cl_flags"]),
                )
                for row in cur.fetchall()
            }

    def get_misplaced_cl_children(self, parent_cl_id: str, parent_node_id: int) -> List[int]:
        """Synced items (with a local row) whose cached cloud parents include
        the folder `parent_cl_id` but whose node still hangs under another
        parent: a cloud move into that folder that was not applied locally
        (yet). One query, for the folder's reconcile."""
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT n.node_id
                FROM cl_parents p
                JOIN cl_items c ON c.cl_id = p.cl_id
                JOIN nodes n ON n.node_id = c.node_id
                JOIN fs_items f ON f.node_id = n.node_id
                WHERE p.parent_id = ? AND n.node_id > 0 AND n.parent_id IS NOT NULL AND n.parent_id != ?
                """,
                (parent_cl_id, parent_node_id),
            )
            return [int(row["node_id"]) for row in cur.fetchall()]

    def subtree_not_synced_both_ways(self, node_id: int) -> List[int]:
        """The topmost nodes below `node_id` with a cloud row that have no
        local row, or whose effective flags are UNSYNCED or download-only
        (DOWNLOAD without UPLOAD or PEG; oneway.py `is_c2l`), in one
        recursive query; nothing below such a node is returned."""
        eff = "COALESCE(sc.chosen_sync_flags, n.sync_flags)"
        flagged = f"(f.node_id IS NULL OR {eff} = 0 OR (({eff} & 2) != 0 AND ({eff} & 5) = 0))"
        rows_of = ("FROM nodes n JOIN cl_items c ON c.node_id = n.node_id "
                   "LEFT JOIN fs_items f ON f.node_id = n.node_id "
                   "LEFT JOIN sync_choices sc ON sc.node_id = n.node_id")
        with self._lock:
            cur = self._conn.execute(
                f"WITH RECURSIVE sub(node_id, flagged) AS ("
                f" SELECT n.node_id, {flagged} {rows_of} WHERE n.parent_id = ?"
                f" UNION ALL"
                f" SELECT n.node_id, {flagged} FROM sub s JOIN nodes n ON n.parent_id = s.node_id"
                f" JOIN cl_items c ON c.node_id = n.node_id LEFT JOIN fs_items f ON f.node_id = n.node_id"
                f" LEFT JOIN sync_choices sc ON sc.node_id = n.node_id WHERE s.flagged = 0"
                f") SELECT node_id FROM sub WHERE flagged = 1", (node_id,))
            return [int(r["node_id"]) for r in cur.fetchall()]

    def get_subtree_cl_ids(self, node_id: int) -> List[str]:
        """The cloud ids of `node_id` and of every node below it."""
        with self._lock:
            cur = self._conn.execute(
                """
                WITH RECURSIVE sub(id) AS (
                    SELECT ? UNION ALL SELECT n.node_id FROM nodes n JOIN sub ON n.parent_id = sub.id
                )
                SELECT c.cl_id FROM sub JOIN cl_items c ON c.node_id = sub.id WHERE c.cl_id IS NOT NULL
                """,
                (node_id,),
            )
            return [str(row["cl_id"]) for row in cur.fetchall()]

    def get_misplaced_in_cl_folders(self, cl_ids: List[str]) -> List[int]:
        """Synced items (with a local row) whose cached cloud parents include
        one of the folders `cl_ids` while their node does not hang under
        that folder's node, or that folder has no node any more (it was
        removed): get_misplaced_cl_children for a set of folders, which may
        be gone from the tree."""
        out: List[int] = []
        seen = set()
        with self._lock:
            for i in range(0, len(cl_ids), 500):
                chunk = cl_ids[i:i + 500]
                cur = self._conn.execute(
                    f"""
                    SELECT DISTINCT n.node_id
                    FROM cl_parents p
                    JOIN cl_items c ON c.cl_id = p.cl_id
                    JOIN nodes n ON n.node_id = c.node_id
                    JOIN fs_items f ON f.node_id = n.node_id
                    LEFT JOIN cl_items pc ON pc.cl_id = p.parent_id
                    WHERE p.parent_id IN ({",".join("?" * len(chunk))})
                      AND n.node_id > 0 AND n.parent_id IS NOT NULL
                      AND (pc.node_id IS NULL OR pc.node_id != n.parent_id)
                    """,
                    chunk,
                )
                for row in cur.fetchall():
                    nid = int(row["node_id"])
                    if nid not in seen:
                        seen.add(nid)
                        out.append(nid)
        return out

    def find_node_by_fs_name(self, parent_id: int, fs_name: str) -> Optional[SyncNode]:
        """Find a child node of parent_id matching a given filesystem name."""
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT n.node_id, n.parent_id, n.sync_flags
                FROM nodes n
                JOIN fs_items f ON n.node_id = f.node_id
                WHERE n.parent_id = ? AND f.fs_name = ?
                """,
                (parent_id, fs_name),
            )
            row = cur.fetchone()
            if not row:
                return None
            return SyncNode(
                node_id=row["node_id"],
                parent_id=row["parent_id"],
                sync_flags=SyncFlag(row["sync_flags"]),
            )

    def get_full_fs_path(self, node_id: int) -> Optional[str]:
        """Reconstruct full local filesystem path by traversing ancestor nodes."""
        with self._lock:
            segments: List[str] = []
            curr_id: Optional[int] = node_id
            while curr_id is not None:
                fs_item = self.get_fs_item(curr_id)
                if not fs_item:
                    return None
                segments.append(fs_item.fs_name)
                node = self.get_node(curr_id)
                if not node:
                    break
                curr_id = node.parent_id
            segments.reverse()
            # If top is absolute path, join correctly
            return str(Path(*segments))

    def find_node_by_path(self, path: Union[str, Path], top_node_id: int = SpecialRootID.MAIN.value) -> Optional[SyncNode]:
        """Traverse the hierarchy to locate a node by relative or absolute filesystem path."""
        p = Path(path)
        parts = p.parts
        curr_node = self.get_node(top_node_id)
        if not curr_node:
            return None

        # Check if top node has an absolute path in fs_items
        top_fs = self.get_fs_item(top_node_id)
        if top_fs and top_fs.fs_name and p.is_absolute():
            try:
                rel = p.relative_to(top_fs.fs_name)
                parts = rel.parts
            except ValueError:
                pass

        for part in parts:
            if not part or part == "/":
                continue
            child = self.find_node_by_fs_name(curr_node.node_id, part)
            if not child:
                return None
            curr_node = child
        return curr_node

    # --- Selective Sync Choices ---
    def set_sync_choice(self, node_id: int, choice: SyncChoice) -> None:
        """Record or update a selective sync choice."""
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO sync_choices (node_id, chosen_sync_flags, chosen_location)
                VALUES (?, ?, ?)
                ON CONFLICT(node_id) DO UPDATE SET
                    chosen_sync_flags = excluded.chosen_sync_flags,
                    chosen_location = excluded.chosen_location;
                """,
                (node_id, int(choice.chosen_sync_flags), choice.chosen_location),
            )

    def get_sync_choice(self, node_id: int) -> Optional[SyncChoice]:
        """Fetch selective sync choice for a node."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT node_id, chosen_sync_flags, chosen_location FROM sync_choices WHERE node_id = ?",
                (node_id,),
            )
            row = cur.fetchone()
            if not row:
                return None
            return SyncChoice(
                node_id=row["node_id"],
                chosen_sync_flags=SyncFlag(row["chosen_sync_flags"]),
                chosen_location=row["chosen_location"],
            )

    def list_sync_choices(self) -> List[SyncChoice]:
        """Return all staged selective sync choices."""
        with self._lock:
            cur = self._conn.execute("SELECT node_id, chosen_sync_flags, chosen_location FROM sync_choices")
            return [
                SyncChoice(
                    node_id=row["node_id"],
                    chosen_sync_flags=SyncFlag(row["chosen_sync_flags"]),
                    chosen_location=row["chosen_location"],
                )
                for row in cur.fetchall()
            ]

    def commit_choice(self, node_id: int, sync_flags: SyncFlag) -> None:
        """Apply a selective sync choice to the node and remove the staged choice."""
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE nodes SET sync_flags = ? WHERE node_id = ?",
                (int(sync_flags), node_id),
            )
            self._conn.execute("DELETE FROM sync_choices WHERE node_id = ?", (node_id,))

    def effective_flags(self, node_id: int) -> SyncFlag:
        """The node's pending chosen flags if it has a pending choice, else
        its committed flags ("effective flags"). UNSYNCED for
        an unknown node."""
        with self._lock:
            row = self._conn.execute("SELECT chosen_sync_flags FROM sync_choices WHERE node_id = ?",
                                     (node_id,)).fetchone()
            if row is not None:
                return SyncFlag(row["chosen_sync_flags"])
            row = self._conn.execute("SELECT sync_flags FROM nodes WHERE node_id = ?", (node_id,)).fetchone()
            return SyncFlag(row["sync_flags"]) if row is not None else SyncFlag.UNSYNCED


    def get_auto_sync_partial(self) -> bool:
        """AUTO_SYNC_PARTIAL: new cloud children of a partially synced (PEG)
        folder below a top are synced. True when never written."""
        return bool(self.get_sync_pref("AUTO_SYNC_PARTIAL", True))

    def get_download_new_root_children(self) -> bool:
        """My Drive's root is virtual and DB-only: new top-level cloud items
        are never downloaded automatically."""
        return False

    def new_child_flags(self, parent_id: int) -> SyncFlag:
        """The flags a newly discovered cloud child of `parent_id` gets from
        its parent: under a
        PEG parent, SYNCED when the parent has DOWNLOAD, or when it is not a
        top and AUTO_SYNC_PARTIAL is on, else UNSYNCED; under a parent with
        UPLOAD or DOWNLOAD, the parent's flags without EXT; else UNSYNCED."""
        with self._lock:
            parent = self.get_node(parent_id)
            if parent is None:
                return SyncFlag.UNSYNCED
            p = self.effective_flags(parent_id)
            if p & SyncFlag.PEG:
                if p & SyncFlag.DOWNLOAD or (parent.parent_id is not None and self.get_auto_sync_partial()):
                    return SyncFlag.SYNCED
                return SyncFlag.UNSYNCED
            if p & (SyncFlag.DOWNLOAD | SyncFlag.UPLOAD):
                return SyncFlag(int(p) & ~int(SyncFlag.EXT))
            return SyncFlag.UNSYNCED

    def normalise_root_flags(self) -> None:
        """My Drive's root is virtual and DB-only: always PEGGED (no DOWNLOAD)."""
        with self._lock, self._conn:
            self._conn.execute("UPDATE nodes SET sync_flags = ? WHERE node_id = ? AND sync_flags != ?",
                               (int(SyncFlag.PEGGED), SpecialRootID.MAIN.value, int(SyncFlag.PEGGED)))

    def stage_sync_choices(self, pending: Dict[int, SyncFlag], commits: Dict[int, SyncFlag]) -> None:
        """In one transaction: write the pending choices (sync_choices) and
        commit the others (nodes.sync_flags, dropping any pending row)."""
        with self._lock, self._conn:
            for nid, flags in pending.items():
                self._conn.execute(
                    "INSERT INTO sync_choices (node_id, chosen_sync_flags, chosen_location) VALUES (?, ?, NULL) "
                    "ON CONFLICT(node_id) DO UPDATE SET chosen_sync_flags = excluded.chosen_sync_flags",
                    (nid, int(flags)))
            for nid, flags in commits.items():
                self._conn.execute("UPDATE nodes SET sync_flags = ? WHERE node_id = ?", (int(flags), nid))
                self._conn.execute("DELETE FROM sync_choices WHERE node_id = ?", (nid,))

    def add_ext_top(self, node_id: int, fs_item: FSItem, flags: SyncFlag, commits: Dict[int, SyncFlag]) -> None:
        """In one transaction: the TOP row of a custom-location folder, its
        committed flags (with EXT) and the commits of its descendants; every
        pending choice of these nodes goes."""
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO fs_items (node_id, fs_name, fs_type, fs_mtime, fs_size, fs_ino, fs_flags) "
                "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(node_id) DO UPDATE SET fs_name = excluded.fs_name, "
                "fs_type = excluded.fs_type, fs_mtime = excluded.fs_mtime, fs_size = excluded.fs_size, "
                "fs_ino = excluded.fs_ino, fs_flags = excluded.fs_flags",
                (node_id, fs_item.fs_name, fs_item.fs_type, fs_item.fs_mtime, fs_item.fs_size, fs_item.fs_ino,
                 int(fs_item.fs_flags)))
            for nid, f in [(node_id, flags)] + list(commits.items()):
                self._conn.execute("UPDATE nodes SET sync_flags = ? WHERE node_id = ?", (int(f), nid))
                self._conn.execute("DELETE FROM sync_choices WHERE node_id = ?", (nid,))

    def list_ext_tops(self) -> List[int]:
        """Node ids of the custom-location tops (committed EXT with a TOP
        row: a cloud folder synced to a local folder of its own)."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT n.node_id FROM nodes n JOIN fs_items f ON n.node_id = f.node_id "
                "WHERE (n.sync_flags & 8) != 0 AND (f.fs_flags & 1) != 0 AND n.node_id > 0 ORDER BY n.node_id")
            return [int(r["node_id"]) for r in cur.fetchall()]

    def unsync_node(self, node_id: int) -> None:
        """Unsync a node in one transaction:
        forget the local row, commit UNSYNCED and drop the pending choice.
        The cloud row stays (the item stays browsable and re-selectable)."""
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM fs_items WHERE node_id = ?", (node_id,))
            self._conn.execute("UPDATE nodes SET sync_flags = 0 WHERE node_id = ?", (node_id,))
            self._conn.execute("DELETE FROM sync_choices WHERE node_id = ?", (node_id,))

    def peg_ancestors(self, node_id: int) -> None:
        """Walk up ancestor tree setting PEG flag until an already-pegged ancestor is found."""
        with self._lock, self._conn:
            curr = self.get_node(node_id)
            while curr and curr.parent_id is not None:
                parent = self.get_node(curr.parent_id)
                if not parent:
                    break
                if parent.sync_flags & SyncFlag.PEG:
                    break
                new_flags = parent.sync_flags | SyncFlag.PEG
                self._conn.execute(
                    "UPDATE nodes SET sync_flags = ? WHERE node_id = ?",
                    (int(new_flags), parent.node_id),
                )
                curr = parent

    # --- Cloud Resource Cache & Metadata ---
    def save_cl_resource(self, resource: CloudResource, parent_ids: Optional[List[str]] = None) -> None:
        """Upsert a raw cloud resource and update its parent links."""
        with self._lock, self._conn:
            props_json = json.dumps(resource.props)
            self._conn.execute(
                """
                INSERT INTO cl_resources (props, cl_id, cl_name, cl_type, cl_mtime, cl_size, cl_mime_type, cl_checksum)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(cl_id) DO UPDATE SET
                    props = excluded.props,
                    cl_name = excluded.cl_name,
                    cl_type = excluded.cl_type,
                    cl_mtime = excluded.cl_mtime,
                    cl_size = excluded.cl_size,
                    cl_mime_type = excluded.cl_mime_type,
                    cl_checksum = excluded.cl_checksum;
                """,
                (
                    props_json,
                    resource.cl_id,
                    resource.cl_name,
                    resource.cl_type,
                    resource.cl_mtime,
                    resource.cl_size,
                    resource.cl_mime_type,
                    resource.cl_checksum,
                ),
            )
            if parent_ids is not None:
                self._conn.execute("DELETE FROM cl_parents WHERE cl_id = ?", (resource.cl_id,))
                for pid in parent_ids:
                    self._conn.execute(
                        "INSERT OR IGNORE INTO cl_parents (cl_id, parent_id) VALUES (?, ?)",
                        (resource.cl_id, pid),
                    )

    def get_cl_resource(self, cl_id: str) -> Optional[CloudResource]:
        """Fetch cached cloud resource by cl_id."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT props, cl_id, cl_name, cl_type, cl_mtime, cl_size, cl_mime_type, cl_checksum FROM cl_resources WHERE cl_id = ?",
                (cl_id,),
            )
            row = cur.fetchone()
            if not row:
                return None
            return CloudResource(
                cl_id=row["cl_id"],
                cl_name=row["cl_name"],
                cl_type=row["cl_type"],
                cl_mtime=row["cl_mtime"],
                cl_size=row["cl_size"],
                cl_mime_type=row["cl_mime_type"],
                cl_checksum=row["cl_checksum"],
                props=json.loads(row["props"]) if row["props"] else {},
            )

    def get_cl_resource_children(self, parent_id: str) -> List[CloudResource]:
        """Return all cloud resources attached to a given cloud parent_id."""
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT r.props, r.cl_id, r.cl_name, r.cl_type, r.cl_mtime, r.cl_size, r.cl_mime_type, r.cl_checksum
                FROM cl_resources r
                JOIN cl_parents p ON r.cl_id = p.cl_id
                WHERE p.parent_id = ?
                """,
                (parent_id,),
            )
            return [
                CloudResource(
                    cl_id=row["cl_id"],
                    cl_name=row["cl_name"],
                    cl_type=row["cl_type"],
                    cl_mtime=row["cl_mtime"],
                    cl_size=row["cl_size"],
                    cl_mime_type=row["cl_mime_type"],
                    cl_checksum=row["cl_checksum"],
                    props=json.loads(row["props"]) if row["props"] else {},
                )
                for row in cur.fetchall()
            ]

    def list_cl_resource_ids(self) -> List[str]:
        """Every cloud id held in the resource cache."""
        with self._lock:
            cur = self._conn.execute("SELECT cl_id FROM cl_resources")
            return [row["cl_id"] for row in cur.fetchall()]

    def delete_cl_resource(self, cl_id: str, with_refresh: bool = False) -> None:
        """Remove cloud resource and its parent references (and, with
        `with_refresh`, its folder refresh time: delete_cl_refresh in the
        same transaction)."""
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM cl_parents WHERE cl_id = ?", (cl_id,))
            self._conn.execute("DELETE FROM cl_extras WHERE cl_id = ?", (cl_id,))
            self._conn.execute("DELETE FROM cl_resources WHERE cl_id = ?", (cl_id,))
            if with_refresh:
                self._conn.execute("DELETE FROM cl_refreshes WHERE parent_id = ?", (cl_id,))

    def get_cl_parents(self, cl_id: str) -> List[str]:
        """Get list of cloud parent IDs for a resource."""
        with self._lock:
            cur = self._conn.execute("SELECT parent_id FROM cl_parents WHERE cl_id = ?", (cl_id,))
            return [row["parent_id"] for row in cur.fetchall()]


    def set_change_token(self, top_id: str, token: str) -> None:
        """Store Google Drive changes.list pageToken for a sync root."""
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO cl_change_tokens (top_id, change_token)
                VALUES (?, ?)
                ON CONFLICT(top_id) DO UPDATE SET change_token = excluded.change_token;
                """,
                (top_id, token),
            )

    def delete_change_token(self, top_id: str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM cl_change_tokens WHERE top_id = ?", (top_id,))

    def get_change_token(self, top_id: str) -> Optional[str]:
        """Retrieve stored Google Drive pageToken."""
        with self._lock:
            cur = self._conn.execute("SELECT change_token FROM cl_change_tokens WHERE top_id = ?", (top_id,))
            row = cur.fetchone()
            return row["change_token"] if row else None

    def set_cl_refresh_time(self, parent_id: str, timestamp: float) -> None:
        """Update folder refresh timestamp."""
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO cl_refreshes (parent_id, refresh_time)
                VALUES (?, ?)
                ON CONFLICT(parent_id) DO UPDATE SET refresh_time = excluded.refresh_time;
                """,
                (parent_id, timestamp),
            )

    def delete_cl_refresh(self, parent_id: str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM cl_refreshes WHERE parent_id = ?", (parent_id,))

    def save_cl_resources_bulk(self, items: List[tuple]) -> None:
        """Upsert many (CloudResource, parent_ids) pairs in one transaction."""
        with self._lock, self._conn:
            for resource, parent_ids in items:
                self._conn.execute(
                    """
                    INSERT INTO cl_resources (props, cl_id, cl_name, cl_type, cl_mtime, cl_size, cl_mime_type, cl_checksum)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(cl_id) DO UPDATE SET
                        props = excluded.props, cl_name = excluded.cl_name, cl_type = excluded.cl_type,
                        cl_mtime = excluded.cl_mtime, cl_size = excluded.cl_size,
                        cl_mime_type = excluded.cl_mime_type, cl_checksum = excluded.cl_checksum;
                    """,
                    (json.dumps(resource.props), resource.cl_id, resource.cl_name, resource.cl_type,
                     resource.cl_mtime, resource.cl_size, resource.cl_mime_type, resource.cl_checksum),
                )
                self._conn.execute("DELETE FROM cl_parents WHERE cl_id = ?", (resource.cl_id,))
                for pid in parent_ids:
                    self._conn.execute("INSERT OR IGNORE INTO cl_parents (cl_id, parent_id) VALUES (?, ?)",
                                       (resource.cl_id, pid))

    def get_cl_refresh_time(self, parent_id: str) -> Optional[float]:
        """Retrieve last refresh timestamp for a folder."""
        with self._lock:
            cur = self._conn.execute("SELECT refresh_time FROM cl_refreshes WHERE parent_id = ?", (parent_id,))
            row = cur.fetchone()
            return row["refresh_time"] if row else None

    def set_cl_extra(self, cl_id: str, key: str, value: Any) -> None:
        """Store auxiliary metadata key-value per cloud ID."""
        with self._lock, self._conn:
            val_json = json.dumps(value)
            self._conn.execute(
                """
                INSERT INTO cl_extras (cl_id, key, value)
                VALUES (?, ?, ?)
                ON CONFLICT(cl_id, key) DO UPDATE SET value = excluded.value;
                """,
                (cl_id, key, val_json),
            )

    def get_cl_extra(self, cl_id: str, key: str, default: Any = None) -> Any:
        """Retrieve auxiliary metadata key-value."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT value FROM cl_extras WHERE cl_id = ? AND key = ?",
                (cl_id, key),
            )
            row = cur.fetchone()
            if not row or row["value"] is None:
                return default
            return json.loads(row["value"])

    def delete_cl_extra(self, cl_id: str, key: str) -> None:
        """Remove auxiliary metadata entry."""
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM cl_extras WHERE cl_id = ? AND key = ?", (cl_id, key))

    # --- Sync Preferences ---
    def get_sync_pref(self, key: str, default: Any = None) -> Any:
        """Read and JSON-decode sync preference from sync_prefs."""
        with self._lock:
            cur = self._conn.execute("SELECT encoded_value FROM sync_prefs WHERE key = ?", (key,))
            row = cur.fetchone()
            if not row or row["encoded_value"] is None:
                return default
            return json.loads(row["encoded_value"].decode("utf-8"))

    def set_sync_pref(self, key: str, value: Any) -> None:
        """Store JSON-encoded sync preference."""
        encoded = json.dumps(value).encode("utf-8")
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO sync_prefs (key, encoded_value)
                VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET encoded_value = excluded.encoded_value;
                """,
                (key, encoded),
            )

    def list_sync_prefs(self, prefix: str) -> Dict[str, Any]:
        """All sync preferences whose key starts with `prefix`."""
        with self._lock:
            cur = self._conn.execute("SELECT key, encoded_value FROM sync_prefs WHERE key >= ? AND key < ?",
                                     (prefix, prefix + "\uffff"))
            return {r["key"]: json.loads(r["encoded_value"].decode("utf-8")) for r in cur.fetchall()
                    if r["encoded_value"] is not None}

    def delete_sync_pref(self, key: str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM sync_prefs WHERE key = ?", (key,))

    def get_ignore_rules(self) -> str:
        """Return gitignore-syntax ignore rules text."""
        return self.get_sync_pref("IGNORE_RULES", "")

    def set_ignore_rules(self, rules: str) -> None:
        """Update gitignore-syntax ignore rules text."""
        self.set_sync_pref("IGNORE_RULES", rules)

    def get_conflict_resolution(self) -> Dict[str, str]:
        """Return conflict resolution policy dictionary."""
        defaults = get_default_conflict_resolutions()
        saved = self.get_sync_pref("CONFLICT_RESOLUTION_OPTION", {})
        return {**defaults, **saved}

    def set_conflict_resolution(self, resolutions: Dict[str, str]) -> None:
        """Update conflict resolution policies."""
        current = self.get_conflict_resolution()
        current.update(resolutions)
        self.set_sync_pref("CONFLICT_RESOLUTION_OPTION", current)

    # --- Conflicts ---
    def add_conflict(self, conflict: ConflictRecord) -> None:
        """Insert or update a conflict record."""
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO conflicts (node_id, case_name, resolution, path, cl_id, message, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(node_id) DO UPDATE SET
                    case_name = excluded.case_name,
                    resolution = excluded.resolution,
                    path = excluded.path,
                    cl_id = excluded.cl_id,
                    message = excluded.message,
                    created_at = excluded.created_at;
                """,
                (
                    conflict.node_id,
                    conflict.case.value if isinstance(conflict.case, ConflictCase) else conflict.case,
                    conflict.resolution.value if isinstance(conflict.resolution, ConflictResolution) else conflict.resolution,
                    conflict.path,
                    conflict.cl_id,
                    conflict.message,
                    conflict.created_at,
                ),
            )

    def get_conflict(self, node_id: int) -> Optional[ConflictRecord]:
        """Fetch active conflict by node_id."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT node_id, case_name, resolution, path, cl_id, message, created_at FROM conflicts WHERE node_id = ?",
                (node_id,),
            )
            row = cur.fetchone()
            if not row:
                return None
            return ConflictRecord(
                node_id=row["node_id"],
                case=ConflictCase(row["case_name"]),
                resolution=ConflictResolution(row["resolution"]),
                path=row["path"],
                cl_id=row["cl_id"],
                message=row["message"],
                created_at=row["created_at"],
            )

    def list_conflicts(self) -> List[ConflictRecord]:
        """List all pending conflicts."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT node_id, case_name, resolution, path, cl_id, message, created_at FROM conflicts ORDER BY created_at ASC"
            )
            return [
                ConflictRecord(
                    node_id=row["node_id"],
                    case=ConflictCase(row["case_name"]),
                    resolution=ConflictResolution(row["resolution"]),
                    path=row["path"],
                    cl_id=row["cl_id"],
                    message=row["message"],
                    created_at=row["created_at"],
                )
                for row in cur.fetchall()
            ]

    def resolve_conflict(self, node_id: int, resolution: ConflictResolution) -> None:
        """Update resolution state for a conflict."""
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE conflicts SET resolution = ? WHERE node_id = ?",
                (resolution.value, node_id),
            )

    def delete_conflict(self, node_id: int) -> bool:
        """Remove resolved conflict."""
        with self._lock, self._conn:
            cur = self._conn.execute("DELETE FROM conflicts WHERE node_id = ?", (node_id,))
            return cur.rowcount > 0

    # --- Error Notices ---
    def add_notice(self, notice: ErrorNotice) -> None:
        """Record an error notice."""
        with self._lock, self._conn:
            opts_json = json.dumps(notice.options)
            self._conn.execute(
                """
                INSERT INTO sync_errors (notice_id, node_id, error_type, message, path, options, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(notice_id) DO UPDATE SET
                    node_id = excluded.node_id,
                    error_type = excluded.error_type,
                    message = excluded.message,
                    path = excluded.path,
                    options = excluded.options,
                    created_at = excluded.created_at;
                """,
                (
                    notice.notice_id,
                    notice.node_id,
                    notice.error_type,
                    notice.message,
                    notice.path,
                    opts_json,
                    notice.created_at,
                ),
            )

    def get_notice(self, notice_id: str) -> Optional[ErrorNotice]:
        """Fetch error notice by notice_id."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT notice_id, node_id, error_type, message, path, options, created_at FROM sync_errors WHERE notice_id = ?",
                (notice_id,),
            )
            row = cur.fetchone()
            if not row:
                return None
            return ErrorNotice(
                notice_id=row["notice_id"],
                node_id=row["node_id"],
                error_type=row["error_type"],
                message=row["message"],
                path=row["path"],
                options=json.loads(row["options"]) if row["options"] else [],
                created_at=row["created_at"],
            )

    def list_notices(self) -> List[ErrorNotice]:
        """List all pending error notices."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT notice_id, node_id, error_type, message, path, options, created_at FROM sync_errors ORDER BY created_at ASC"
            )
            return [
                ErrorNotice(
                    notice_id=row["notice_id"],
                    node_id=row["node_id"],
                    error_type=row["error_type"],
                    message=row["message"],
                    path=row["path"],
                    options=json.loads(row["options"]) if row["options"] else [],
                    created_at=row["created_at"],
                )
                for row in cur.fetchall()
            ]

    def dismiss_notice(self, notice_id: str) -> bool:
        """Dismiss an error notice."""
        with self._lock, self._conn:
            cur = self._conn.execute("DELETE FROM sync_errors WHERE notice_id = ?", (notice_id,))
            return cur.rowcount > 0


    # --- Activity Feed ---
    def add_act(self, act_type: int, parts: Dict[int, str], did_at: Optional[float] = None) -> int:
        """Insert activity record and associated templated parts."""
        with self._lock, self._conn:
            cur = self._conn.execute(
                "INSERT INTO acts (act_type, generated_at, did_at) VALUES (?, ?, ?)",
                (act_type, time.time(), did_at),
            )
            act_id = int(cur.lastrowid)
            for key, content in parts.items():
                self._conn.execute(
                    "INSERT INTO act_parts (id, part_key, part_content) VALUES (?, ?, ?)",
                    (act_id, int(key), content),
                )
            return act_id

    def list_acts(self, limit: int = 50) -> List[ActivityRecord]:
        """List recent activity records with resolved parts."""
        with self._lock:
            cur = self._conn.execute(
                "SELECT id, act_type, generated_at, did_at FROM acts ORDER BY id DESC LIMIT ?",
                (limit,),
            )
            records = []
            for row in cur.fetchall():
                act_id = row["id"]
                parts_cur = self._conn.execute(
                    "SELECT part_key, part_content FROM act_parts WHERE id = ?",
                    (act_id,),
                )
                parts = {p_row["part_key"]: p_row["part_content"] for p_row in parts_cur.fetchall()}
                records.append(
                    ActivityRecord(
                        id=act_id,
                        act_type=row["act_type"],
                        generated_at=row["generated_at"],
                        did_at=row["did_at"],
                        parts=parts,
                    )
                )
            return records

    def clear_acts(self) -> None:
        """Clear activity history."""
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM act_parts")
            self._conn.execute("DELETE FROM acts")
