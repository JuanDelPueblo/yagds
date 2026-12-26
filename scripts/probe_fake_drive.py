"""Run with .venv/bin/python scripts/probe_fake_drive.py from the repository root.

Each JSON line describes a fresh local fixture. Only the upload uses HTTP
(loopback). Store errors describe exceptions before any HTTP rendering.
Compare outcomes only with equivalent disposable Drive fixtures and roles.
"""

import json
from pathlib import Path
import sys
from threading import Event, Thread, current_thread

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tests.fakedrive import ApiError, FakeDrive
from tests.fakedrive.state import Store

OWNER = "owner@example.test"
READER = "reader@example.test"
OTHER = "other@example.test"


def orphan(store, result):
    file = store.create(OWNER, {"name": "orphan"})
    store.update(OWNER, file.id, remove_parents=file.parents.copy())
    store.share(OWNER, file.id, READER, "reader")
    root = store.user(READER).root_id
    result["before"] = file.parents.copy()
    store.update(READER, file.id, add_parents=[root])
    result["reader_root_added"] = root in file.parents


def move(store, result):
    user = store.user(OWNER)
    user.quota_limit = 1
    drive = store.add_drive("Source", OWNER)
    file = store.create(
        OWNER, {"name": "blob", "parents": [drive.id]}, b"ab", supports_all=True
    )
    result["before"] = store.about(OWNER)["storageQuota"]
    store.update(
        OWNER,
        file.id,
        add_parents=[user.root_id],
        remove_parents=[drive.id],
        supports_all=True,
    )
    result["after"] = store.about(OWNER)["storageQuota"]
    result["in_destination"] = user.root_id in file.parents and file.owner == OWNER


def revoke(store, result):
    file = store.create(OWNER, {"name": "shared"})
    for email in (READER, OTHER):
        store.share(OWNER, file.id, email, "reader")
    result["before"] = store.role(OTHER, file)
    store.unshare(READER, file.id, OTHER)
    result["after"] = store.role(OTHER, file)


def concurrent_quota(store, result):
    started, resume = Event(), Event()

    class Files(dict):
        def values(self):
            iterator = iter(super().values())
            yield next(iterator)
            if current_thread() is worker and not started.is_set():
                started.set()
                if not resume.wait(5):
                    raise TimeoutError("Quota iteration was not released")
            yield from iterator

    store.files = Files(store.files)

    def query():
        observe(concurrent_result, lambda: store.about(OWNER)["storageQuota"])

    concurrent_result = {}
    worker = Thread(target=query, daemon=True)
    worker.start()
    try:
        if not started.wait(5):
            raise TimeoutError("Quota iteration did not start")
        result["created"] = store.create(OWNER, {"name": "during"}, b"x").id
    finally:
        resume.set()
        worker.join(6)
        result["query"] = concurrent_result
    if worker.is_alive():
        raise TimeoutError("Quota query did not finish")


def token(store, result):
    # The fake's token prefix followed by URL-safe base64 for [].
    result["page"] = store.list_files(OWNER, {"pageToken": "~!!~W10"})


def upload(store, result):
    with FakeDrive() as fake, httpx.Client(trust_env=False, timeout=5) as client:
        fake.add_user(OWNER)
        client.headers["Authorization"] = "Bearer " + fake.token_for(OWNER)
        response = client.post(
            fake.urls["upload_api"] + "/files?uploadType=resumable",
            json={"name": "chunk"},
        )
        result["init_http"] = response.status_code
        if not response.is_success:
            result["body"] = response.text
            return
        url = response.headers["Location"]
        for step, span in (("gap", "1-1/2"), ("retry", "0-0/1")):
            response = client.put(
                url, headers={"Content-Range": "bytes " + span}, content=b"x"
            )
            result[step] = {
                "range": span,
                "http": response.status_code,
                "body": response.text,
            }


def observe(result, action):
    try:
        value = action()
        if value is not None:
            result["returned"] = value
    except ApiError as exc:
        result["simulator_api_error"] = str(exc)
    except Exception as exc:
        result["local_exception"] = f"{type(exc).__name__}: {exc}"


CASES = [
    (
        orphan,
        "Does files.update allow a reader to add their My Drive root to an orphan? Check parents as the owner.",
    ),
    (
        move,
        "Does files.update reject moving a shared drive file larger than the organizer's remaining My Drive quota? Check ownership and about.get usage.",
    ),
    (
        revoke,
        "Does permissions.delete allow a reader to remove another direct reader? Check the other reader's access.",
    ),
    (
        concurrent_quota,
        "Does about.get return a quota or an HTTP error during files.create? Server iteration timing cannot be matched remotely.",
    ),
    (
        token,
        "Check the files.list HTTP response for an invalid pageToken. Drive tokens are opaque, so the decoded shape is simulator-specific.",
    ),
    (
        upload,
        "After a rejected gap in a resumable PUT, does the same session accept a corrected total, reject it, or expire? Compare both HTTP responses.",
    ),
]


def run(probe, result):
    store = Store()
    for email in (OWNER, READER, OTHER):
        store.add_user(email)
    probe(store, result)


if __name__ == "__main__":
    for probe, comparison in CASES:
        result = {}
        observe(result, lambda: run(probe, result))
        print(
            json.dumps(
                {
                    "case": probe.__name__,
                    "observed": result,
                    "source": "loopback HTTP" if probe is upload else "local Store",
                    "compare": comparison,
                    "parity": "unconfirmed",
                }
            )
        )
