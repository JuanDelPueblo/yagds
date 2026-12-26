# User guide

Install yagds and sign in to your Google account using the [README](../README.md) first. After that, use this guide to pick folders, check sync status, handle conflicts, and fix common issues.

## Choosing which folders to sync

yagds reads `~/.config/yagds/config.yaml` when it starts. It accepts two top-level keys: `ignore` for files you want to skip, and `folders` for the Google Drive folders you want to sync to your computer.

```yaml
ignore:
  - "*.tmp"
  - ".git/"

folders:
  - remote: Documents
    local: ~/Documents

  - remote: Work/Projects
    local: ~/Projects

  - remote: id:1AbCdEfGhIjKlMnOp
    local: ~/Shared-Name-Folder

  - remote: Backups
    local: ~/Backups
    mode: download-only

  - remote: ServerBackup
    local: ~/ServerBackup
    mode: upload-only
```

- Each entry under `folders` pairs a `remote` folder path inside your My Drive with a `local` folder on your computer. You can use `~` for your home directory or a full path like `/mnt/media/Music`.
- For nested folders in Google Drive, separate folder names with `/`, such as `Work/Projects`.
- If two folders in Google Drive share the exact same name in the same location, set `remote` to `id:<folder_id>` (the ID from the end of the folder's URL in your browser) to pick the right one.
- Synced folders on your computer cannot overlap: no folder can equal, contain, or sit inside another synced folder.
- Synced folders can live on different drives or partitions.
- Google Drive folders listed in `config.yaml` must already exist. If a folder is missing, trashed, not a folder, or ambiguous, yagds logs a warning and posts an alert instead of creating a new folder in Google Drive.

### Folder sync modes

Each folder defaults to `two-way` sync. To use a one-way mode, add `mode` to that folder entry:

- `two-way` (default): changes made on your computer and in Google Drive both sync to the other side.
- `download-only`: Google Drive is the source. Files added, edited, renamed, moved, or trashed in Google Drive apply to your computer. Local changes never reach Google Drive: new or edited local files stay on your computer with an informational alert, and locally renamed, moved, or deleted items are detached from sync while keeping the Google Drive copy untouched.
- `upload-only`: your computer is the source. Files added, edited, renamed, moved, or deleted on your computer sync to Google Drive (deletes go to Google Drive trash). Remote changes never alter, rename, move, or delete your local files: new Google Drive files are not downloaded and post an informational alert; deleted, moved, or renamed Google Drive items are detached (leaving moved or renamed Drive items intact) and your local copy is uploaded again; direct edits in Google Drive open a conflict waiting for your decision instead of overwriting your local file.

### Adding, changing, or removing folders

- **Adding a folder that already has files:** yagds compares what is on your computer with Google Drive before transferring anything. Identical files are matched without re-uploading, and files that differ on both sides become conflicts for you to review. One-sided items follow the folder's mode: `two-way` uploads local-only files and downloads cloud-only files, `download-only` downloads cloud-only files and leaves local-only files on your computer with an alert, and `upload-only` uploads local-only files and leaves cloud-only files on Google Drive with an alert.
- **Changing a folder's mode:** Update `mode` in `config.yaml` and restart yagds. Switching modes cancels pending transfers in the direction that is no longer active and applies the new mode on the next scan and check.
- **Removing a folder:** Delete its entry from `folders`. yagds stops syncing that folder and leaves all of your files on both your computer and Google Drive untouched.
- **Changing a local folder path:** Update `local` for that entry in `folders`. yagds stops syncing the old location (leaving those files alone in place) and starts matching the new location.

After editing `config.yaml`, restart the service so your changes take effect:

```sh
systemctl --user restart yagds.service
```

## Everyday use

If you run yagds as a background service:

- Start it now and whenever you log in: `systemctl --user enable --now yagds.service`
- Restart it after editing `config.yaml`: `systemctl --user restart yagds.service`
- Stop it for now: `systemctl --user stop yagds.service`
- Turn off automatic startup: `systemctl --user disable --now yagds.service`

You can also run yagds directly in a terminal with `yagds run`. Press `Ctrl+C` to stop it.

### Checking status and activity

| Command | What it does |
|---|---|
| `yagds status` | Show your account, overall sync status, and active transfers. Add `-w` to refresh automatically. |
| `yagds status PATH` | Check the sync status of one local file or folder. |
| `yagds activity` | Show recent uploads, downloads, moves, and deletes. Add `-n 50` to see more entries or `-f` to watch new entries live. |
| `yagds sync-now` | Check Google Drive and your synced folders right away instead of waiting for the next automatic check. |
| `yagds version` | Print the installed version of yagds. |

What the status words mean:

- `SYNCED`: everything is up to date.
- `SYNCING`: yagds is starting up, scanning folders, or transferring files.
- `ERROR`: a conflict or alert needs your attention, or a problem occurred.
- `OFFLINE`: yagds cannot reach Google Drive right now.
- `STOPPED`: yagds is not currently running.

When yagds is stopped, you can manage accounts, check status (including a path), view activity, and list conflicts and errors using the last saved data. Use `yagds error choose ID DISMISS` or `yagds error dismiss-all` to dismiss eligible notices. Start the daemon before resolving conflicts, retrying transfers, or requesting a sync.

If `yagds status` shows "startup failed" next to your account, run `yagds error list` to see the cause. The alert clears when the account starts successfully.

## What syncs (and what does not)

yagds syncs regular files, folders, and shortcut link files for Google Docs files inside your chosen folders.

### Google Docs, Sheets, and Slides

Google-native files are saved as small link files containing the link and file ID so you can open them in your browser:

- Google Docs: `.gddoc`
- Google Sheets: `.gdsheet`
- Google Slides: `.gdslides`
- Other Google files (Drawings, Forms, shortcuts, and more): `.gddraw`, `.gdform`, `.gdlink`, and similar extensions

Renaming, moving, or deleting a link file renames, moves, or trashes the matching item in Google Drive. Editing the text inside a link file does not upload anything to Google Drive.

### Ignored and special files

- Add patterns under `ignore` in `config.yaml` using `.gitignore` syntax (for example, `"*.tmp"` or `"build/"`). Quote patterns that start with `*` so YAML reads them as text. Patterns match relative to each synced folder. If a file that already synced later matches a new ignore rule, it stays on both sides and stops syncing.
- Symbolic links are skipped and never followed. yagds posts an informational alert when it finds one.
- Common temporary and system metadata files (such as `Thumbs.db`, `.DS_Store`, `desktop.ini`, `*.tmp`, and `*.swp`) are skipped automatically.
- Characters that are not allowed in filenames on your computer are replaced with `_` locally while keeping the original name in Google Drive. If two items in the same Google Drive folder share the exact same name, the second one appears locally with `(2)` added.

## How your files stay safe

- **Deletes go to Trash:** Deleting a file on your computer moves the Google Drive copy to Drive trash, and trashing a file in Google Drive moves your local copy to Trash on your computer. yagds never permanently deletes your files.
- **Conflicting edits are preserved:** If a file changes on both your computer and Google Drive before syncing, yagds keeps both versions and waits for you to choose what to do.
- **Missing or unplugged folders pause syncing:** If a synced folder disappears, suddenly becomes empty, or sits on a drive that is unplugged, yagds pauses that folder and posts an alert instead of deleting files from Google Drive.

For the technical safety contract, see [safety.md](safety.md).

## Resolving conflicts and alerts

When a file needs a decision, yagds waits for you instead of guessing.

### Conflicts

1. List open conflicts:

   ```sh
   yagds conflict list
   ```

   Pass `-i` to pick a conflict and answer interactively.

2. Resolve one directly with the ID and option shown in the list:

   ```sh
   yagds conflict resolve ID OPTION
   ```

Common options:

- `KEEP_LOCAL`: keep the version on your computer and upload it to Google Drive.
- `KEEP_CLOUD`: replace the version on your computer with the version from Google Drive.
- `RENAME_LOCAL`: rename your local version so you can keep both files side by side.

If the service stops while applying a first-sync conflict choice, you may see the conflict again after restart. Check both versions before choosing again. A Drive edit made during the interruption may have changed the file.

### Alerts and errors

- List open alerts: `yagds error list` (add `-i` to answer interactively).
- Choose an action on one alert: `yagds error choose ID OPTION`.
- Retry all alerts that offer a retry option: `yagds error retry-all`.
- Clear all dismissible alerts: `yagds error dismiss-all`.

## Managing your Google account

yagds supports one Google account at a time and syncs from My Drive only.

- **Sign in:** `yagds account add --browser` opens your web browser so you can approve access.
- **View account:** `yagds account list` shows which account is connected.
- **Check storage and counts:** `yagds account info` shows how much Google Drive storage is used and how many conflicts or alerts are open.
- **Disconnect:** `yagds account remove EMAIL` removes the saved sign-in from yagds without deleting files on your computer or in Google Drive.

If Google asks you to sign in again, run `yagds account add --browser` with the same Google account. To switch to a different account, remove the current one first.

## Common problems

- **Missing or empty folder alert:** Check that the folder exists on your computer (and that its drive is plugged in or mounted) and still has its files. Then run `yagds error retry-all`. yagds never recreates a missing synced folder automatically.
- **Sign-in expired:** Run `yagds account add --browser` again using the same Google account.
- **Configuration error on startup:** Open `~/.config/yagds/config.yaml` and check for typos, indentation mistakes, unknown keys, duplicate remote folders, relative local paths, or two synced folders that overlap.
- **Sync won't start because trash is unavailable.** Every configured folder needs writable trash on its filesystem. Run `yagds error list` to find the affected path. On a separate drive, ask an administrator to create the indicated `.Trash-<uid>` directory at the drive's mount point. The account running yagds must own it and have exclusive access (mode `0700`). Restart yagds after fixing access.
- **A folder paused after a Drive update.** If yagds can't preserve a file's permissions, it leaves the original in place and pauses only that folder mapping. Run `yagds error list` to identify the file. Check that the account running yagds can apply the same owner, group and access control list to the replacement, then restart yagds.
- **Viewing recent logs:** When running under systemd, run `journalctl --user -u yagds.service` to see recent messages and errors.
- **Uninstalling:** Run `make uninstall` from the repository folder to remove yagds and the background service. Your synced files and `~/.config/yagds/` remain intact.

For scripting and advanced options such as JSON output, custom config folders, or headless sign-in, run `yagds --help` or `yagds <command> --help`.
