# Known limits

This page lists what yagds does not support yet or leaves out by design.

- **One Google account at a time.** You can sign in again to refresh your connected account, but adding a second account is refused until you remove the current one.
- **My Drive only.** Shared drives, Shared with me, and Starred items are not synced.
- **Chosen folders only.** yagds does not sync your whole My Drive automatically. Only the folders listed under `folders` in `~/.config/yagds/config.yaml` sync to your computer.
- **Shortcut link files for Google Docs.** Google Docs, Sheets, Slides, and similar Google files appear as small link files (such as `.gddoc`, `.gdsheet`, and `.gdslides`) rather than exported Office files (`.docx`, `.xlsx`, `.pptx`).
- **Command delays on busy disks.** During large Drive listings and updates, yagds saves changes to the account database in batches. Commands such as `yagds status` can take longer to respond while the disk finishes writing a batch.
