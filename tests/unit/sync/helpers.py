"""Shared setup for sync component tests."""

import hashlib
from pathlib import Path

from yagds.core.db import AccountSyncDB
from yagds.core.models import CloudItem, CloudItemType, CloudResource, FSItem, FSItemType, SyncFlag


def add_synced_file(db: AccountSyncDB, parent_id: int, local_dir: Path, name: str, data: bytes,
                     cl_id: str, flags: SyncFlag) -> int:
    p = local_dir / name
    p.write_bytes(data)
    st = p.stat()
    md5 = hashlib.md5(data).hexdigest()
    nid = db.add_node(parent_id=parent_id, sync_flags=flags)
    db.add_synced_item(
        node_id=nid,
        cl_item=CloudItem(
            node_id=nid,
            cl_id=cl_id,
            cl_name=name,
            cl_type=CloudItemType.BLOB.value,
            cl_mtime=st.st_mtime,
            cl_size=len(data),
            cl_checksum=md5,
        ),
        fs_item=FSItem(
            node_id=nid,
            fs_name=name,
            fs_type=FSItemType.REG.value,
            fs_mtime=st.st_mtime,
            fs_size=len(data),
            fs_ino=f"{st.st_dev}/{st.st_ino}",
        ),
    )
    db.save_cl_resource(
        CloudResource(
            cl_id=cl_id,
            cl_name=name,
            cl_type=CloudItemType.BLOB.value,
            cl_mtime=st.st_mtime,
            cl_size=len(data),
            cl_checksum=md5,
            props={"id": cl_id, "name": name, "md5Checksum": md5, "parents": ["top-id"]},
        ),
        parent_ids=["top-id"],
    )
    return nid
