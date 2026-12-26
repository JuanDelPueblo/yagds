"""Server safety checks on remount and explicit user operations."""

import pytest

from yagds.core.models import ConflictCase, ConflictRecord, ConflictResolution, SyncFlag
from yagds.sync.engine import SyncEngine
from .test_oneway_modes import _add_synced_file


def test_returning_mapping_rechecks_trash(make_ctx, monkeypatch):
    ctx, db, folder, _, top = make_ctx(SyncFlag.SYNCED)
    with monkeypatch.context() as patch:
        def unavailable(base):
            assert base == folder
            raise OSError("Missing trash")

        patch.setattr("yagds.sync.tops.require_trash", unavailable)
        assert not ctx.mount_top(top, scan=False)
        assert not ctx.fswatcher_watches(top)
        assert top in ctx.ext_halted
        assert [n.error_type for n in db.list_notices()] == ["TRASH_UNAVAILABLE"]
    assert ctx.mount_top(top, scan=False)
    assert not db.list_notices()
    assert top not in ctx.ext_halted


@pytest.mark.anyio
@pytest.mark.parametrize("failed", [True, False])
async def test_blocked_conflict_does_not_rename_or_clear(make_ctx, tmp_path, failed):
    ctx, db, folder, _, top = make_ctx(SyncFlag.SYNCED)
    nid = _add_synced_file(db, top, folder, "data", b"edit", "data-id", SyncFlag.SYNCED)
    db.add_conflict(ConflictRecord(node_id=nid, case=ConflictCase.LOCAL_EDIT_CLOUD_EDIT,
                                   resolution=ConflictResolution.ALWAYS_ASK, path=str(folder / "data"),
                                   cl_id="data-id", message="local edit"))
    if failed:
        ctx.state = "failed"
    else:
        ctx.ext_halted.add(top)
    engine = SyncEngine(config_dir=tmp_path)
    engine.accounts[ctx.account.id] = ctx
    try:
        with pytest.raises(ValueError, match="blocked"):
            await engine.resolve_conflict(nid, ConflictResolution.RENAME_LOCAL)
        assert db.get_conflict(nid)
        assert (folder / "data").read_bytes() == b"edit"
    finally:
        engine.settings_db.close()
