# Fake Drive assumptions

`tests/fakedrive/` is a frozen local implementation of the Google Drive v3 REST API and Google OAuth, built from Google's public documentation using only the Python standard library. This document records behaviors where the public documentation is silent or ambiguous.

Update a row only when a real Google Drive test confirms or contradicts the fake's behavior. Do not add speculative behaviors to `tests/fakedrive/` without evidence from real Google Drive.

Status values:

- **Unconfirmed**: not yet verified against real Google Drive.
- **Confirmed**: verified against real Google Drive.
- **Differs**: real Google Drive behaved differently; the row notes how.
- **Fault**: synthetic fault injected for testing.

## Checking an assumption

Use a dedicated test Google account and OAuth client with no important data. Send raw HTTP requests (`curl` or `httpx`) and record status, headers, and response body before updating `tests/fakedrive/` or this file.

## Errors and strictness

| Assumption | Switch | Status |
|---|---|---|
| Unknown query parameter returns 400 `invalid`. | `strict_unknown_params` | Unconfirmed |
| Badly typed JSON fields return 400 `invalid` without coercion. | | Unconfirmed |
| Unknown JSON body field returns 400; read-only fields such as `md5Checksum` or `size` return 403 `fieldNotWritable`. | `strict_unknown_body_fields` | Unconfirmed |
| Unknown paths and wrong methods on real paths return HTML 404. | | Unconfirmed |
| Error bodies include a top-level `status` string for 404, 403 rate limits, 429, and 5xx. | | Unconfirmed |
| Missing token returns 401 `required`; invalid or expired token returns 401 `authError`. | | Unconfirmed |
| 5xx responses use reason `backendError`; rate limits use domain `usageLimits`. | | Unconfirmed |

## Downloads, uploads, and changes

| Assumption | Switch | Status |
|---|---|---|
| `Range: bytes=a-` returns 206 with the remaining bytes. | | Confirmed |
| Content update, rename, and move preserve the Drive file ID. | | Confirmed |
| Content updates retain the previous content as a revision. | | Confirmed |
| An interrupted resumable upload can resume from its stored session URI after a process restart. | | Confirmed |
| `corrupt` fault inverts one body byte while keeping status and length, caught by MD5 verification. | | Fault |
| `stall` fault stops sending bytes after `after_bytes` while keeping the connection open. | | Fault |
| Bulk remote creates appear immediately in `changes.list`. | | Differs: after large bulk uploads, real Drive `changes.list` lagged by several minutes. |
| Non-final resumable chunks not divisible by 256 KiB return 400. | `strict_chunk_multiple` | Unconfirmed |
| Final resumable chunk returns 200. | `upload_complete_status` | Confirmed |
| Trashing a folder emits a change entry for the folder only, not each descendant. | `descendant_changes_on_trash` | Unconfirmed |
| Moving a folder emits a change entry for the folder only. | `descendant_changes_on_move` | Unconfirmed |
| `name = 'x'` in `q` is case-insensitive. | `name_eq_case_insensitive` | Unconfirmed |
| `files.list` may return fewer than `pageSize` entries with a `nextPageToken`. | `files_list_short_pages` | Unconfirmed |
| `alt=media` on native Google Docs files returns 403 `fileNotDownloadable`. | | Unconfirmed |

## OAuth

| Assumption | Switch | Status |
|---|---|---|
| Refresh token is issued on first offline consent and afterward only with `prompt=consent`. | | Unconfirmed |
| Token requests without `client_secret` are accepted. | | Unconfirmed |
| Refresh-grant responses omit `refresh_token`. | | Unconfirmed |
| Reused or expired authorization codes return 400 `invalid_grant`. | | Unconfirmed |
| `expires_in` is 3599 seconds. | `access_token_ttl` | Confirmed |

## Known gaps and unmodeled endpoints

- Create-session `upload_id` is accepted on any `/upload` path.
- `HEAD` and `OPTIONS` return the standard library's 501 response.
- Unmodeled endpoints (revisions, permissions API, comments, `files.watch`, `changes.watch`, `generateIds`, `emptyTrash`, labels, batch requests, and Drive v2) return 501 with `X-Fakedrive-Not-Implemented`.
