"""Google Docs: link-file extensions, MIME-to-extension mapping, link-file
content, and reading link files.

This module is the single boundary deciding how a Google native file maps to a
local file. Office export conversion can be added back behind these helpers
without changing the sync workers.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from ..core.config import (
    MIME_GOOGLE_DOC,
    MIME_GOOGLE_DRAWING,
    MIME_GOOGLE_FORM,
    MIME_GOOGLE_FUSIONTABLE,
    MIME_GOOGLE_MAP,
    MIME_GOOGLE_NOTE,
    MIME_GOOGLE_SCRIPT,
    MIME_GOOGLE_SHEET,
    MIME_GOOGLE_SHORTCUT,
    MIME_GOOGLE_SLIDES,
)

# Link files: a native Google file kept as a link is "<name>.gd<sub-type>".
# Any Google type not listed is a "link".
GOOGLE_LINK_SUBTYPES: Dict[str, str] = {
    MIME_GOOGLE_DOC: "doc",
    MIME_GOOGLE_DRAWING: "draw",
    MIME_GOOGLE_FORM: "form",
    MIME_GOOGLE_FUSIONTABLE: "table",
    MIME_GOOGLE_SLIDES: "slides",
    MIME_GOOGLE_SCRIPT: "script",
    MIME_GOOGLE_SHEET: "sheet",
    MIME_GOOGLE_SHORTCUT: "link",
    MIME_GOOGLE_NOTE: "note",
    MIME_GOOGLE_MAP: "map",
}


def get_link_extension(mime_type: str) -> str:
    """The link-file extension of a Google type: '.gd' + its sub-type."""
    return ".gd" + GOOGLE_LINK_SUBTYPES.get(mime_type or "", "link")


# The link files yagds writes: "<name>.gd<sub-type>".
GDLINK_EXTENSIONS: Tuple[str, ...] = (
    ".gddoc", ".gddraw", ".gdform", ".gdtable", ".gdslides", ".gdscript", ".gdsheet", ".gdlink", ".gdnote", ".gdmap",
)
# Link files written by other clients, read but never written: the Google
# Drive desktop names and the names
# earlier yagds versions wrote (.gsite).
COMPAT_LINK_EXTENSIONS: Tuple[str, ...] = (
    ".gdoc", ".gdraw", ".gform", ".gtable", ".gslides", ".gscript", ".gsheet", ".glink", ".gnote", ".gmap",
    ".gsite",
)
LINK_FILE_EXTENSIONS: Tuple[str, ...] = GDLINK_EXTENSIONS + COMPAT_LINK_EXTENSIONS
GOOGLE_DOC_EXTENSIONS: Tuple[str, ...] = LINK_FILE_EXTENSIONS


def is_gdlink_name(name: str) -> bool:
    """A name with one of the link-file extensions (.gd*): a new
    one is a request to copy the document it links to."""
    return os.path.splitext(name)[1].lower() in GDLINK_EXTENSIONS


def is_link_file_name(name: str) -> bool:
    """A name with any known link-file extension (yagds's or another client's)."""
    return os.path.splitext(name)[1].lower() in LINK_FILE_EXTENSIONS


def strip_google_doc_extension(filename: str) -> str:
    """Strip Google doc link extension when computing cloud item title."""
    lower = filename.lower()
    for ext in GOOGLE_DOC_EXTENSIONS:
        if lower.endswith(ext):
            return filename[: -len(ext)]
    return filename


def google_cloud_name(local_name: str) -> str:
    """The cloud name of a Google file from its local name: the last
    extension removed, whatever it is."""
    stem, ext = os.path.splitext(local_name)
    return stem if ext and stem else local_name


def link_file_content(url: str, file_id: str, account_email: str) -> bytes:
    """The link file: keys url, file_id, account_email in that
    order, Python's default JSON separators, no trailing newline, UTF-8."""
    return json.dumps({"url": url, "file_id": file_id, "account_email": account_email}).encode("utf-8")


def link_url(file_id: str, props: Optional[Dict[str, Any]] = None) -> str:
    """The resource's webViewLink, else the shareable URL built from its id."""
    view = (props or {}).get("webViewLink")
    if isinstance(view, str) and view:
        return view
    return f"https://drive.google.com/open?id={file_id}"


LINK_FILE_MAX_BYTES = 64 * 1024


def _file_id_of(data: Dict[str, Any]) -> Optional[str]:
    """The compatibility parser's id: doc_id, else file_id, else the part of
    resource_id after its first ':' (Google Drive desktop writes
    "document:<id>")."""
    for key in ("doc_id", "file_id"):
        v = data.get(key)
        if isinstance(v, str) and v:
            return v
    rid = data.get("resource_id")
    if isinstance(rid, str) and ":" in rid:
        tail = rid.split(":", 1)[1]
        if tail:
            return tail
    return None


def read_link_file(path: Path) -> Dict[str, Any]:
    """The JSON of a Google Docs link file, or {}. "file_id" is set to the
    id the compatibility parser finds (any client's link file). Never reads
    more than LINK_FILE_MAX_BYTES: a large local file with a doc's name is
    not a link file and must not be loaded into memory (bounded-memory rule)."""
    try:
        with open(path, "rb") as f:
            raw = f.read(LINK_FILE_MAX_BYTES + 1)
    except OSError:
        return {}
    if len(raw) > LINK_FILE_MAX_BYTES:
        return {}
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    fid = _file_id_of(data)
    if fid:
        data["file_id"] = fid
    else:
        data.pop("file_id", None)
    return data


def resource_props(db: Any, cl_id: str) -> Optional[Dict[str, Any]]:
    """The cached resource of a cloud item (webViewLink, exportLinks), or None."""
    try:
        res = db.get_cl_resource(cl_id)
    except Exception:
        return None
    return res.props if res is not None else None
