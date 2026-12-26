"""The remote actor: mutate the fake drive the way another Drive client
(the web UI, a phone, a collaborator) would.

Every method goes through the same Store operations the HTTP handler uses,
with the same permission checks, so each one produces the change-log
entries a real client's request would. Methods return plain ids so they
work over the /_control/actor HTTP API too.
"""

from __future__ import annotations

from typing import Optional

from .state import DOC, FOLDER, SHORTCUT, Store, rfc3339


class RemoteActor:
    def __init__(self, store: Store, email: str) -> None:
        store.user(email)
        self.store = store
        self.email = email

    # -- creation -----------------------------------------------------------------

    def create_folder(self, name: str, parent: str = "root", modified_time: Optional[float] = None) -> str:
        meta = {"name": name, "mimeType": FOLDER, "parents": [parent]}
        if modified_time is not None:
            meta["modifiedTime"] = rfc3339(modified_time)
        return self.store.create(self.email, meta, supports_all=True).id

    def create_file(
        self,
        name: str,
        content: bytes = b"",
        parent: str = "root",
        mime_type: str = "application/octet-stream",
        modified_time: Optional[float] = None,
    ) -> str:
        meta = {"name": name, "mimeType": mime_type, "parents": [parent]}
        if modified_time is not None:
            meta["modifiedTime"] = rfc3339(modified_time)
        return self.store.create(self.email, meta, content=content, supports_all=True).id

    def create_google_doc(self, name: str, text: str = "", parent: str = "root", mime_type: str = DOC) -> str:
        meta = {"name": name, "mimeType": mime_type, "parents": [parent]}
        return self.store.create(self.email, meta, content=text.encode(), supports_all=True).id

    def create_shortcut(self, name: str, target_id: str, parent: str = "root") -> str:
        meta = {"name": name, "mimeType": SHORTCUT, "parents": [parent], "shortcutDetails": {"targetId": target_id}}
        return self.store.create(self.email, meta, supports_all=True).id

    def create_shared_drive(self, name: str) -> str:
        return self.store.add_drive(name, self.email).id

    def mkdirs(self, path: str, parent: str = "root") -> str:
        """Create a/b/c folder chain (reusing existing folders by name); return the last id."""
        cur = parent
        for part in [p for p in path.split("/") if p]:
            with self.store.lock:
                pid = self.store.resolve(self.email, cur, True).id
                existing = [
                    c for c in self.store.children(pid)
                    if c.name == part and c.is_folder and not self.store.is_trashed(c)
                ]
            cur = existing[0].id if existing else self.create_folder(part, cur)
        return cur

    # -- modification -------------------------------------------------------------

    def modify(self, file_id: str, content: bytes, modified_time: Optional[float] = None) -> None:
        meta = {}
        if modified_time is not None:
            meta["modifiedTime"] = rfc3339(modified_time)
        self.store.update(self.email, file_id, meta, content=content, supports_all=True)

    def rename(self, file_id: str, new_name: str) -> None:
        self.store.update(self.email, file_id, {"name": new_name}, supports_all=True)

    def move(self, file_id: str, new_parent: str, old_parent: Optional[str] = None) -> None:
        with self.store.lock:
            f = self.store.resolve(self.email, file_id, True)
            removes = [old_parent] if old_parent else list(f.parents)
        self.store.update(self.email, file_id, {}, add_parents=[new_parent], remove_parents=removes, supports_all=True)

    def unparent(self, file_id: str, parent: str) -> None:
        self.store.update(self.email, file_id, {}, remove_parents=[parent], supports_all=True)

    def set_modified_time(self, file_id: str, when: float) -> None:
        self.store.update(self.email, file_id, {"modifiedTime": rfc3339(when)}, supports_all=True)

    def trash(self, file_id: str) -> None:
        self.store.update(self.email, file_id, {"trashed": True}, supports_all=True)

    def untrash(self, file_id: str) -> None:
        self.store.update(self.email, file_id, {"trashed": False}, supports_all=True)

    def delete(self, file_id: str) -> None:
        self.store.delete(self.email, file_id, supports_all=True)

    def star(self, file_id: str) -> None:
        self.store.update(self.email, file_id, {"starred": True}, supports_all=True)

    def unstar(self, file_id: str) -> None:
        self.store.update(self.email, file_id, {"starred": False}, supports_all=True)

    # -- sharing ---------------------------------------------------------------------

    def share(self, file_id: str, with_email: str, role: str = "writer") -> None:
        """Share an item with another user (it shows up in their Shared with me)."""
        self.store.share(self.email, file_id, with_email, role)

    def set_role(self, file_id: str, with_email: str, role: str) -> None:
        self.store.share(self.email, file_id, with_email, role)

    def unshare(self, file_id: str, with_email: str) -> None:
        self.store.unshare(self.email, file_id, with_email)

    def add_drive_member(self, drive_id: str, member: str, role: str = "writer") -> None:
        self._require_organizer(drive_id)
        self.store.add_drive_member(drive_id, member, role)

    def remove_drive_member(self, drive_id: str, member: str) -> None:
        self._require_organizer(drive_id)
        self.store.remove_drive_member(drive_id, member)

    def rename_drive(self, drive_id: str, name: str) -> None:
        self._require_organizer(drive_id)
        self.store.rename_drive(drive_id, name)

    def delete_drive(self, drive_id: str) -> None:
        self._require_organizer(drive_id)
        self.store.delete_drive(drive_id)

    def _require_organizer(self, drive_id: str) -> None:
        d = self.store.drives[drive_id]
        if d.members.get(self.email) != "organizer":
            raise PermissionError(f"{self.email} is not an organizer of {drive_id}")

    # -- test-only state tweaks --------------------------------------------------------

    def mark_abusive(self, file_id: str) -> None:
        with self.store.lock:
            f = self.store.resolve(self.email, file_id, True)
            f.abusive = True
