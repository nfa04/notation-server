# Notation Server API (phase 1a)

All endpoints are under `/api`. Bodies are JSON unless noted. Binary values (keys, keybags,
tokens) are URL-safe base64 without padding. Timestamps are unix seconds. Errors have the form

```json
{"error": "code", "message": "words"}
```

| Status | `error` | Meaning |
|---|---|---|
| 400 | `bad_path`, `bad_username`, `bad_auth_key`, `bad_keybag`, `keybag_too_large`, `move_into_itself`, `body_read_failed` | the request is wrong |
| 401 | `unauthorized`, `invalid_credentials` | no token, a bad or revoked token, a disabled account; a wrong key or unknown user (the two look the same) |
| 403 | `invalid_invite` | invite unknown, used, expired or made for another name (not told apart) |
| 404 | `not_found` | |
| 409 | `username_taken`, `path_is_file`, `path_is_directory` | |
| 412 | `precondition_failed` | `If-Match` / `If-None-Match` / `base_version` did not hold |
| 413 | `file_too_large` | over `MAX_FILE_BYTES` |
| 429 | `rate_limited` | `Retry-After` says how many seconds |
| 507 | `quota_exceeded` | the write would take the account over its quota |

## Authentication

Every endpoint except `/info`, `/health`, `/auth/register` and `/auth/login` needs
`Authorization: Bearer <device_token>`. A token belongs to one device of one account and can be
revoked.

### `GET /api/info`
```json
{"name": "notation-server", "version": "0.0.1", "edit_format_version": 1,
 "features": ["accounts", "invites", "devices", "keybag", "store"],
 "registration": "invite", "max_file_bytes": 67108864}
```

### `GET /api/health`
`ok` (plain text), for container health checks.

### `POST /api/auth/register`
```json
{"invite": "<invite token>", "username": "alice", "auth_key": "<43 chars>",
 "mode": "blind", "keybag": "<base64, at most 64 KiB>", "device_name": "Pixel"}
```
`username`: 3 to 32 characters of `a-z 0-9 . _ -` (lower-cased by the server). `auth_key` is the
32-byte key the client derives from the password. `mode` is `blind` or `transparent`; the
invite is used up only when the account is made. Answer (200), also for login:
```json
{"device_token": "...", "device_id": "uuid", "account_id": "uuid",
 "username": "alice", "mode": "blind", "is_admin": false}
```
The token is shown once.

### `POST /api/auth/login`
`{"username", "auth_key", "device_name"}` gives the same answer as register with a new device.

### `POST /api/auth/logout`
Revokes the calling device's token. 204.

### `GET /api/keybag`, `PUT /api/keybag`
`GET` answers `{"keybag": "<base64>", "version": 1}`. `PUT` takes
`{"keybag": "<base64>", "base_version": 1}` and answers `{"version": 2}`; 412 when
`base_version` is no longer the stored version (someone else changed it). Registration stores
version 1; an account made by `admin create --auth-key-stdin` starts with an empty keybag at version 0.

### `GET /api/devices`
`{"devices": [{"id", "name", "created_at", "last_seen", "current"}]}` (revoked ones are not listed).

### `DELETE /api/devices/{id}`
Revokes one of your own devices. 204, or 404 when it is not yours or already revoked.

## Store

Mirrors the app's `CloudFolder` contract. Paths are `dir/name`, `/` between segments. A path
may not be empty (except as a directory: the root), start with `/`, contain `.`/`..`, an empty
segment, a backslash, NUL or another control character, or be longer than 1024 bytes (255 per
segment). Directories exist while a file is below them. The account is always the one of the
token; there is no way to name another.

An ETag is the SHA-256 of a file's content (hex); the header form is quoted (`ETag: "..."`).
The ETag of a directory is a hash of everything below it and changes when anything does.

### `GET /api/store/list?dir=<path>`
`dir` defaults to the root. `{"dir": "a", "entries": [{"name", "type": "file"|"dir", "size", "etag"}]}`
sorted by name; empty when there is no such directory (`CloudFolder.list`).

### `GET /api/store/stamps?dir=<path>`
`{"stamps": {"": "<etag of dir>", "<entry name>": "<etag>"}}` for the directory and every entry
directly in it (`CloudFolder.stamps`). An entry that is not in the map does not exist; the
key `""` is missing when the directory does not exist.

### `GET /api/store/file/{path}`
The file's bytes (`application/octet-stream`, `ETag`). 404 when there is none
(`CloudFolder.read` returns null). `If-None-Match: "<etag>"` gives 304 when unchanged.

### `PUT /api/store/file/{path}`
Body: the bytes. Replaces the file atomically, making the directories on the way
(`CloudFolder.write`). Answer: `{"etag", "size"}` and the `ETag` header.
- `If-Match: "<etag>"` writes only when the file still has that ETag, else 412
  (`writeIfMatch`); `If-Match: *` only when it exists; `If-None-Match: *` only when it does
  not (create only).
- 409 `path_is_file` when a directory on the way is a file, 409 `path_is_directory` when the
  path is a directory.
- 413 over the file size limit (also checked while streaming, whatever `Content-Length` says),
  507 over the quota.

### `DELETE /api/store/file/{path}`
Removes the file, or the directory with everything below it. 204, also when there is nothing
(`CloudFolder.delete`). With `If-Match: "<etag>"` (a file's ETag, or a directory's from `stamps`
under its name) it removes only when that still holds, else 412 (`deleteIfMatch`); a missing
entry with an `If-Match` is 412 too.

### `POST /api/store/move`
`{"from": "a/x", "to": "b/y"}`: moves a file or a directory (`CloudFolder.move`) without
reading it; the directories on the way are made, what is at `to` is replaced, nothing happens
when `from` is gone (204). A path inside the other is 400 `move_into_itself`.

## Rate limits

`register` and `login` take one token from a bucket for the client address and one for the
username (default 30 and 10 per minute, burst of the same size; `RATE_IP_PER_MIN`,
`RATE_ACCOUNT_PER_MIN`). Behind a reverse proxy set `TRUST_PROXY=1` so the address comes from the
last `X-Forwarded-For` entry.

## Configuration

`DATABASE_URL` (required), `DATA_DIR` (default `data`), `BIND` (default `127.0.0.1:8080`),
`MAX_FILE_BYTES` (64 MiB), `DEFAULT_QUOTA_BYTES` (5 GiB), `TRUST_PROXY`, `RATE_IP_PER_MIN`,
`RATE_ACCOUNT_PER_MIN`. Migrations run at start.

## Admin commands

```
notation-server serve
notation-server admin create <username> [--expires 7d]     # prints a one-time admin invite for that name
notation-server admin create <username> --auth-key-stdin [--mode blind]   # makes the admin now
notation-server invite create [--expires 7d]
notation-server user list
notation-server user set-quota <username> 5G
notation-server user disable <username> [--enable]
notation-server backup                                      # says what to back up
```
