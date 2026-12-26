import pytest

from scripts.bench_library import benchmark, generate, index, verify
from yagds.core.db import AccountSyncDB


def test_library_smoke(tmp_path):
    results = benchmark(tmp_path, 300)
    assert {phase: m["files"] for phase, m in results.items()} == {
        "initial": 300, "restart": 300, "changes": 200,
    }
    for measurement in results.values():
        assert measurement["seconds"] > 0
        assert measurement["peak_mib"] > 0
        assert measurement["status_ms"] > 0


def test_library_detects_corruption(tmp_path):
    base = tmp_path / "library"
    manifest = generate(base, 3)
    with AccountSyncDB("bench", tmp_path / "bench.db") as db:
        top = index(db, base)
        (base / next(iter(manifest))).write_bytes(b"broken\n")
        with pytest.raises(ValueError, match="Content mismatch"):
            verify(db, base, top, manifest, {"group0", "group0/folder0"})
