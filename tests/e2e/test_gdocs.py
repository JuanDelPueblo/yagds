"""End-to-end: Google Docs, Sheets, Slides and other native Google files as link files."""

from __future__ import annotations

import json

from tests.conftest import ALICE
from tests.e2e.daemon import add_account_headless
from tests.e2e.helpers import wait_until, write_config

GA = "application/vnd.google-apps."
DOC, SHEET, SLIDES, DRAWING = GA + "document", GA + "spreadsheet", GA + "presentation", GA + "drawing"
FORM, SCRIPT = GA + "form", GA + "script"


def test_native_google_files_download_as_link_files(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake = fake_drive_e2e
    actor = fake.actor(ALICE)
    folder = actor.create_folder("Docs")
    doc_id = actor.create_google_doc("Report", "hello", parent=folder, mime_type=DOC)
    sheet_id = actor.create_google_doc("Budget", "1,2", parent=folder, mime_type=SHEET)
    slides_id = actor.create_google_doc("Deck", "slide", parent=folder, mime_type=SLIDES)
    draw_id = actor.create_google_doc("Sketch", "", parent=folder, mime_type=DRAWING)
    form_id = actor.create_google_doc("Survey", "", parent=folder, mime_type=FORM)
    script_id = actor.create_google_doc("Macro", "", parent=folder, mime_type=SCRIPT)

    local = tmp_path / "docs"
    local.mkdir()
    write_config(isolated_env.yagds_config_dir, folders={"Docs": local})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()

    expected = {
        "Report.gddoc": doc_id,
        "Budget.gdsheet": sheet_id,
        "Deck.gdslides": slides_id,
        "Sketch.gddraw": draw_id,
        "Survey.gdform": form_id,
        "Macro.gdscript": script_id,
    }
    wait_until(lambda: all(
        (local / name).is_file() and json.loads((local / name).read_text())["file_id"] == fid
        for name, fid in expected.items()
    ), timeout=30)
    daemon.wait_idle(ALICE)
    assert {p.name for p in local.iterdir()} == set(expected)
    for name, fid in expected.items():
        p = local / name
        assert p.is_file(), f"missing link file {name}"
        data = json.loads(p.read_text(encoding="utf-8"))
        assert list(data.keys()) == ["url", "file_id", "account_email"]
        assert data["file_id"] == fid
        assert data["account_email"] == ALICE

    # No Google native file is ever fetched with alt=media.
    media = [e.path for e in fake.requests("GET") if e.param("alt") == "media"]
    assert media == []
    # Nothing is written back to Drive.
    writes = [e for e in fake.requests() if e.method in ("POST", "PATCH", "PUT", "DELETE")
              and e.path.startswith(("/drive/", "/upload/"))]
    assert writes == []


def test_shortcut_downloads_as_gdlink_without_downloading_target(isolated_env, fake_drive_e2e, daemon, tmp_path):
    fake = fake_drive_e2e
    actor = fake.actor(ALICE)
    folder = actor.create_folder("Links")
    target = actor.create_file("real.txt", b"secret payload")
    sc_id = actor.create_shortcut("Alias", target, parent=folder)

    local = tmp_path / "links"
    local.mkdir()
    write_config(isolated_env.yagds_config_dir, folders={"Links": local})
    add_account_headless(isolated_env.env, fake, ALICE, None, cwd=isolated_env.home)
    daemon.start()
    link = local / "Alias.gdlink"
    wait_until(lambda: link.is_file() and json.loads(link.read_text())["file_id"] == sc_id, timeout=30)
    daemon.wait_idle(ALICE)

    data = json.loads(link.read_text(encoding="utf-8"))
    assert data["file_id"] == sc_id
    assert data["account_email"] == ALICE
    assert not (local / "real.txt").exists()
    assert [e.path for e in fake.requests("GET") if e.param("alt") == "media"] == []
