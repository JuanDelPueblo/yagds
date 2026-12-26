"""Opt-in local library benchmark. See docs/developer/benchmark.md."""

import argparse
import hashlib
import sys
import tempfile
from collections import Counter
from pathlib import Path
from time import perf_counter

from yagds.app.cli import _render_status_text, _status_report
from yagds.app.ipc import IPCClient
from yagds.core.config import get_account_db_path
from yagds.core.db import AccountSyncDB
from yagds.core.models import Account, CloudItem, CloudItemType, FSItem, SpecialRootID, SyncFlag
from yagds.sync.scan_identity import _hash_entries, _list_dir, fs_ino
from yagds.sync.scan_plan import DIR, Entry, Row, decide


def generate(base, count):
    manifest = {}
    for i in range(count):
        path = f"group{i // 10000}/folder{i // 100}/{i}.txt"
        data = f"file {i}\n".encode()
        target = base / path
        if i % 100 == 0:
            target.parent.mkdir(parents=True)
        target.write_bytes(data)
        manifest[path] = data
    return manifest


def change(base, manifest):
    batch = min(100, len(manifest) // 3)
    for i, path in enumerate(list(manifest)[:3 * batch]):
        if i < batch:
            manifest[path] += b"edited\n"
            (base / path).write_bytes(manifest[path])
        elif i < 2 * batch:
            dest = f"group0/moved{i}.txt"
            (base / path).rename(base / dest)
            manifest[dest] = manifest.pop(path)
        else:
            (base / path).unlink()
            del manifest[path]
    return Counter(modify=batch, move=batch, gone=batch)


def scan(base, prefix=""):
    listing = _list_dir(str(base / prefix))
    if listing is None:
        raise OSError(f"Cannot list {prefix}")
    for name, kind, size, mtime, ino, _ in listing:
        path = prefix + name
        yield Entry(path, kind, size, mtime, ino)
        if kind == DIR:
            yield from scan(base, path + "/")


def tracked(db, parent, prefix=""):
    cloud = db.get_cl_children(parent)
    for node, item in db.get_fs_children(parent).items():
        path = prefix + item.fs_name
        remote = cloud[node]
        if remote.cl_name != item.fs_name:
            raise ValueError(f"Name mismatch at {path}")
        yield Row(node, parent, path, item.fs_type == DIR, item.fs_size,
                  item.fs_mtime, item.fs_ino, md5=remote.cl_checksum)
        if item.fs_type == DIR:
            yield from tracked(db, node, path + "/")


def record(db, base, node, entry):
    name = Path(entry.path).name
    local = FSItem(node, name, entry.kind, entry.mtime, entry.size, entry.ino)
    remote = CloudItem(node, str(node), name)
    if entry.kind == DIR:
        remote.cl_type = CloudItemType.FOLDER.value
    else:
        remote.cl_checksum = _hash_entries(base, [entry])[entry.path]
        remote.cl_size = entry.size
    db.add_synced_item(node, local, remote)


def index(db, base):
    with db.batch():
        top = db.add_node(SpecialRootID.MAIN.value, SyncFlag.SYNCED)
        record(db, base, top, Entry(base.name, DIR, ino=fs_ino(base.stat())))
        folders = {"": top}
        for entry in scan(base):
            parent = folders[entry.path.rpartition("/")[0]]
            node = db.add_node(parent, SyncFlag.SYNCED)
            record(db, base, node, entry)
            if entry.kind == DIR:
                folders[entry.path] = node
    return top


def rescan(db, base, top):
    entries = {entry.path: entry for entry in scan(base)}

    def proof(row, entry):
        return _hash_entries(base, [entry])[entry.path] == row.md5

    plan = decide("", top, list(tracked(db, top)), entries.values(), proof=proof)
    with db.batch():
        for op in plan.ops:
            if op.kind == "gone":
                db.delete_node(op.node_id)
            elif op.kind in ("move", "modify"):
                if op.kind == "move":
                    db.update_synced_item(op.node_id, node={"parent_id": op.parent_id})
                record(db, base, op.node_id, entries[op.path])
    return Counter(op.kind for op in plan.ops)


def verify(db, base, top, manifest, folders):
    expected = folders.union(manifest)
    actual = {str(p.relative_to(base)) for p in base.rglob("*")}
    if actual != expected:
        raise ValueError(f"Disk paths differ by {len(actual ^ expected)} entries")
    rows = {row.path: row for row in tracked(db, top)}
    if rows.keys() != expected or len(db.list_synced_nodes()) != len(expected) + 1:
        raise ValueError("Index paths or counts differ")
    for path, data in manifest.items():
        if (base / path).read_bytes() != data or rows[path].md5 != hashlib.md5(data).hexdigest():
            raise ValueError(f"Content mismatch at {path}")


def benchmark(directory, count):
    base = directory / "library"
    manifest = generate(base, count)
    folders = {str(p) for path in manifest for p in Path(path).parents if p != Path(".")}
    client = IPCClient(config_dir=directory)
    client.settings_db.add_account(Account("bench", email="bench@example.invalid"))
    client.close()
    db_path = get_account_db_path("bench", directory)
    measurements = {}
    for phase in ("initial", "restart", "changes"):
        expected = change(base, manifest) if phase == "changes" else Counter()
        start = perf_counter()
        with AccountSyncDB("bench", db_path) as db:
            if phase == "initial":
                top = index(db, base)
                ops = Counter()
            else:
                ops = rescan(db, base, top)
        elapsed = perf_counter() - start
        start = perf_counter()
        client = IPCClient(config_dir=directory)
        try:
            report = _status_report(client)
            _render_status_text(report)
        finally:
            client.close()
        latency = (perf_counter() - start) * 1000
        peak = int(Path("/proc/self/status").read_text().split("VmHWM:")[1].split()[0]) / 1024
        print(f"{phase}: {elapsed:.3f} s, peak {peak:.1f} MiB, status {latency:.2f} ms", flush=True)
        if len(report["accounts"]) != 1 or ops != expected:
            raise ValueError(f"{phase}: accounts={len(report['accounts'])}, {ops=} {expected=}")
        with AccountSyncDB("bench", db_path) as db:
            verify(db, base, top, manifest, folders)
        print(f"Verified {len(manifest)} files", flush=True)
        measurements[phase] = dict(files=len(manifest), seconds=elapsed, peak_mib=peak, status_ms=latency)
    return measurements


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--files", type=int, default=100_000)
    args = parser.parse_args()
    if args.files < 3:
        parser.error("Specify at least 3 files")
    try:
        with tempfile.TemporaryDirectory(prefix="yagds-library-") as directory:
            benchmark(Path(directory), args.files)
    except Exception as exc:
        print(f"Benchmark failed: {exc!r}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
