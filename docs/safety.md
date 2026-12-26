# Safety rules

yagds enforces a narrow set of rules to prevent data loss on disk and in Google Drive. It distinguishes these rules from accepted POSIX limits that are not worth adding heavy complexity to eliminate.

## Data-loss rules

- **Hard links.** Each synced name has a separate Drive file. Editing shared content in place through a synced name updates all synced names. Removing a name trashes only its Drive file. Names outside synced folders are not tracked. Replacing a file, including downloading a Drive edit, can break the local link.
- **Trash-only deletes on both sides.** Locally, yagds moves deleted files and folders to the FreeDesktop trash on the item's filesystem using `move_to_trash` in `yagds/sync/fsops.py`. If the move fails, the item remains on disk. In Google Drive, yagds moves items to Drive trash and never sends a permanent `DELETE` request. yagds unlinks only its own partial download files (`.~<id>-<code>.yagdsdl`).
- **Check trash before syncing.** Check each mapping separately. Wait for missing storage or writable trash without blocking other mappings. Recheck returning mounts before scanning them.
- **Preserve access on replacement.** Before replacing a regular file, verify its ownership, ordinary permissions, access control list and extended attributes in the `user.*` namespace, including Samba's `user.DOSATTRIB`. If any of these cannot be preserved, leave the original in place and report a retryable error for that file.
- **Verify local state before trashing.** The local removal worker (`RemoveLocalItem` in `yagds/sync/cloud_to_local.py`) confirms each Drive delete with `files.get` and checks that the local copy still matches its last-synced state before moving it to trash. Locally edited content is kept on disk.
- **Verify downloads before placement.** The Drive client (`yagds/drive/client.py`) compares downloaded bytes against Drive's MD5 checksum (or file size when Drive supplies no checksum) before placing the file. Corrupted downloads are discarded and retried.
- **Never overwrite on new download.** `AddLocalItem` places new files using `renameat2(RENAME_NOREPLACE)` via `place_no_replace` in `yagds/sync/fsops.py`, so a local file created at the same path cannot be silently replaced.
- **Protect edited files moved out of synced folders.** When a synced file moves in Drive into an unmapped folder, yagds moves an unchanged local copy to the FreeDesktop trash while Drive preserves the moved file. If the local file was modified, yagds preserves it on disk and records a `LOCAL_EDIT_CLOUD_DELETE` conflict.
- **Halt on missing or empty mapped folders.** If a mapped folder is missing or becomes empty while yagds tracks items inside it, yagds halts that folder and posts a notice instead of treating its contents as deleted. It never recreates a missing mapped folder.
- **Guard unmounted nested filesystems.** `unmounted_above` in `yagds/sync/base_watch.py` detects when a previously mounted child filesystem is no longer mounted and pauses that subtree instead of trashing its cloud copies.
- **Preserve both sides on conflict.** A cloud edit does not overwrite a local edit, and a local edit does not overwrite a newer cloud edit. The default conflict policy is `ALWAYS_ASK`.
- **Detach without deleting local files.** Removing an entry from `folders` in `config.yaml` detaches it in the database only (`unsync_ext_top` in `yagds/sync/ext_tops.py`). All local files remain untouched.
- **Adopt populated folders without overwriting.** When a `folders` entry points at a directory that already contains files, `yagds/sync/ext_adopt.py` compares them with Drive first. Identical files are linked with no transfer, differing files become conflicts, and one-sided items are uploaded or downloaded without deleting anything.
- **Never create missing Drive folders.** If a `remote` Drive path or `id:<drive_id>` entry in `folders` is missing, trashed, not a folder, or ambiguous, yagds logs a warning and posts a notice without creating anything in Drive.
- **Keep one-way gates intact.** `yagds/sync/oneway.py` prevents `download-only` items from modifying Google Drive and prevents `upload-only` items from modifying, overwriting, renaming, moving, or trashing local files because of Google Drive changes.

## Accepted POSIX limits

These tradeoffs are accepted unless reproduced as real problems in daily use:

- **Sub-second check-to-request races.** A file or folder can change locally in the short window between checking local state and sending a Drive API request.
- **Inode reuse without birth times across a crash.** yagds identifies local files using `(inode, type, size, mtime)` and content hashes instead of `statx` birth times.
- **Moves into ignored folders during folder deletion.** When a folder delete overlaps with moving a file into an ignored folder, yagds relies on normal watcher and scan handling rather than extra cross-directory tracking.
