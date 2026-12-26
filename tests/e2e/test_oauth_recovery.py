"""Exercise access token expiry and revoked grants in a running daemon."""

import time

import pytest

from tests.conftest import ALICE
from tests.e2e.daemon import add_account_headless
from tests.e2e.helpers import seed_remote, wait_for_convergence, wait_until, write_config


@pytest.mark.parametrize("revoked", [False, True], ids=["refresh", "reauthorize"])
def test_pending_edit_after_access_token_expiry(isolated_env, fake_drive_e2e, daemon, tmp_path, revoked):
    fake = fake_drive_e2e
    ids = seed_remote(fake, ALICE, {"Work/": None, "Work/edit.txt": b"original"})
    local = tmp_path / "work"
    local.mkdir()
    write_config(isolated_env.yagds_config_dir, folders={"Work": {"local": local}})

    def login():
        return add_account_headless(isolated_env.env, fake, ALICE, cwd=isolated_env.home)

    account = login()
    daemon.start()
    wait_for_convergence(local, fake, ALICE, top=ids["Work"])
    daemon.wait_idle(ALICE)
    before = fake.tree(ALICE, top=ids["Work"])
    fake.clear_log()
    edit = local / "edit.txt"
    # Wait until the edit reaches Drive so a background poll cannot refresh
    # the token before the upload starts.
    upload = fake.add_fault(action="hold", method="PATCH", path="^/upload/", seconds=30)
    try:
        edit.write_bytes(b"pending local edit")
        wait_until(lambda: upload.holding == 1, timeout=20)
        if revoked:
            fake.oauth.revoke_user(ALICE)
        else:
            fake.oauth.expire_all()
    finally:
        upload.release()
    assert upload.expired_holds == 0
    wait_until(lambda: any(r.status == 401 for r in fake.requests("PATCH", "^/upload/")))

    def login_required():
        return any(e["error_type"] == "REAUTHENTICATE" for e in daemon.ipc("get_errors"))

    if revoked:
        wait_until(login_required)
        assert daemon.account_status(ALICE)["state"] == "suspended"
        # Observe several poll intervals while another change is waiting.
        fake.actor(ALICE).create_file("incoming.txt", b"remote", parent=ids["Work"])
        time.sleep(0.5)
        assert edit.read_bytes() == b"pending local edit"
        assert fake.tree(ALICE, top=ids["Work"])["edit.txt"] == before["edit.txt"]
        assert [r.status for r in fake.requests("POST", "^/token$")] == [400]
        diagnostics = daemon.log_text() + str(daemon.ipc("get_errors")) + str(daemon.ipc("get_status"))
        for secret in [fake.client_secret, *fake.oauth.access, *fake.oauth.refresh]:
            assert secret not in diagnostics
        assert login()["id"] == account["id"]

    wait_for_convergence(local, fake, ALICE, top=ids["Work"])
    assert daemon.wait_idle(ALICE)["state"] == "syncing"
    assert not login_required()
    assert edit.read_bytes() == b"pending local edit"
    if revoked:
        assert (local / "incoming.txt").read_bytes() == b"remote"
    else:
        assert [r.status for r in fake.requests("POST", "^/token$")] == [200]
    assert fake.tree(ALICE, top=ids["Work"])["edit.txt"]["id"] == ids["Work/edit.txt"]
    # A resumable edit opens a session and sends one chunk.
    writes = [r.method for r in fake.requests(path="^/upload/") if 200 <= r.status < 300]
    assert writes == ["PATCH", "PUT"]
