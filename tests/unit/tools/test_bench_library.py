import pytest

from scripts.bench_library import benchmark, generate, index, verify
from yagds.core.db import AccountSyncDB


def test_library_smoke(tmp_path, capsys):
    benchmark(tmp_path, 300)
    output = capsys.readouterr().out
    assert output.count("Verified 300 files") == 2
    assert "Verified 200 files" in output
    assert output.count("status ") == 3


def test_library_detects_corruption(tmp_path):
    base = tmp_path / "library"
    manifest = generate(base, 3)
    with AccountSyncDB("bench", tmp_path / "bench.db") as db:
        top = index(db, base)
        (base / next(iter(manifest))).write_bytes(b"broken\n")
        with pytest.raises(ValueError, match="Content mismatch"):
            verify(db, base, top, manifest, {"group0", "group0/folder0"})
