# Notation Server API (phase 1a + device-sync rooms + admin + sharing)

All endpoints are under `/api`. Bodies are JSON unless noted. Binary values (keys, keybags,
tokens) are URL-safe base64 without padding. Timestamps are unix seconds. Errors have the form

```json
{"error": "code", "message": "words"}
```

| Status | `error` | Meaning |
|---|---|---|
| 400 | `bad_ttl`, `bad_registration`, `bad_quota`, `bad_limit`, `empty_patch`, `confirm_required`, `confirm_mismatch` (admin API), `bad_path`, `bad_role`, `bad_mode`, `bad_share_key`, `bad_wrapped_key`, `wrapped_key_required`, `self_share`, `short_query`, `bad_username`, `bad_auth_key`, `bad_keybag`, `keybag_too_large`, `move_into_itself`, `body_read_failed` | the request is wrong |
| 401 | `unauthorized`, `invalid_credentials` | no token, a bad or revoked token, a disabled account; a wrong key or unknown user (the two look the same) |
| 403 | `invalid_invite` | invite unknown, used, expired or made for another name (not told apart) |
| 403 | `registration_closed` | an admin closed registration (`/admin/settings`) |
| 403 | `share_read_only` | a change through a `read` share |
| 403 | `forbidden` | an `/api/admin` route with the token of an ordinary account |
| 404 | `not_found` | |
| 404 | `no_such_person` | `POST /shares`: the username is unknown or disabled |
| 409 | `mode_fixed`, `self_protected`, `last_admin` (admin API), `room_open`, `username_taken`, `path_is_file`, `path_is_directory` | |
| 412 | `precondition_failed` | `If-Match` / `If-None-Match` / `base_version` did not hold |
| 413 | `file_too_large` | over `MAX_FILE_BYTES` |
| 429 | `rate_limited` | `Retry-After` says how many seconds; also a full room or too many open sockets (WebSocket routes) |
| 507 | `quota_exceeded` | the write would take the account over its quota |

## Authentication

Every endpoint except `/info`, `/health`, `/auth/register` and `/auth/login` needs
`Authorization: Bearer <device_token>`. A token belongs to one device of one account and can be
revoked.

### `GET /api/info`
```json
{"name": "notation-server", "version": "0.0.1", "edit_format_version": 1,
 "features": ["accounts", "invites", "devices", "keybag", "store", "sync_rooms", "live_rooms", "blind_rooms", "sealed_shares", "shared_rooms", "password_change"],
 "registration": "invite", "max_file_bytes": 67108864}
```

`registration` is `invite` or `closed` (the runtime setting, see `/admin/settings`). `features` also lists `web_app` when the server serves a web build (`WEB_DIR`).

### `GET /api/health`
`ok` (plain text), for container health checks.

### `POST /api/auth/register`
```json
{"invite": "<invite token>", "username": "alice", "auth_key": "<43 chars>",
 "mode": "blind", "keybag": "<base64, at most 64 KiB>", "device_name": "Pixel",
 "share_public_key": "<optional 32-byte X25519 public key, base64url>"}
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

### `POST /api/account/password`
Changes the password. Body: `{"old_auth_key": "<base64url 32 bytes>", "new_auth_key": "<base64url 32
bytes>", "keybag": "<base64, at most 64 KiB>", "base_version": 1, "revoke_other_devices": true}`.
The keys are the Argon2id-derived auth keys the client sends at login; `keybag` is the keybag wrapped
again under the new password (opaque to the server, blind accounts included). The server checks
`old_auth_key` the way login does (401 `invalid_credentials` when wrong), then replaces the auth key
hash (under a new salt) and the keybag (version + 1) in one transaction. `base_version` is optional:
when given and no longer the stored keybag version, the answer is 412 and nothing changes.
`revoke_other_devices` defaults to true: every other device token of the account is revoked and
their open WebSockets close at once; the calling device stays signed in. Rate limited like login
(429). Answers `{"version": 2, "revoked_devices": 1}`. Advertised as `"password_change"` in
`/api/info` features.

### `GET /api/account/share-key`, `PUT /api/account/share-key`
`GET` answers `{"share_public_key": "<32-byte X25519 public key>"}` or 404 if none is set yet.
`PUT` takes `{"share_public_key": "<base64url 32 bytes>"}` and answers 204 (or 400 `bad_share_key`).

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
- 409 `room_open` when a transparent live room is open for that note (see below): while a room is
  open the host worker owns the file, and a store write would be silently overwritten by its next
  save. The same 409 answers a `DELETE` or a `move` that touches the note (or a directory around
  it). Retry after the last peer has left (the room closes at once, the note is written, then the
  store is free again).

### `DELETE /api/store/file/{path}`
Removes the file, or the directory with everything below it. 204, also when there is nothing
(`CloudFolder.delete`). With `If-Match: "<etag>"` (a file's ETag, or a directory's from `stamps`
under its name) it removes only when that still holds, else 412 (`deleteIfMatch`); a missing
entry with an `If-Match` is 412 too.

### `POST /api/store/move`
`{"from": "a/x", "to": "b/y"}`: moves a file or a directory (`CloudFolder.move`) without
reading it; the directories on the way are made, what is at `to` is replaced, nothing happens
when `from` is gone (204). A path inside the other is 400 `move_into_itself`.

## Sharing between accounts

An owner shares a folder of their own store (`place`, a path inside it such as
`Notation Shares/Physics (Notation 3fa9c1)`) with another account as `read` or `write`. The grantee
must accept before the share can be used. The files stay in the owner's store and count against the
**owner's** quota. Both transparent and blind owners may share: blind owners (and sealed shares)
include an opaque `wrapped_key` (64..=512 bytes, wrapped to the grantee's X25519 share public key).
Recipients may be of either mode.

A share is a JSON object
```json
{"id": "uuid", "place": "Notation Shares/Physics (Notation 3fa9c1)", "owner": "alice",
 "grantee": {"id": "uuid", "username": "bob"}, "role": "write", "accepted": false,
 "created_at": 1760000000, "sealed": false, "wrapped_key": "<optional base64url>"}
```

### `GET /api/people?q=<text>`
`{"people": [{"id", "username", "share_public_key"}]}` (with `"share_public_key"` when set): enabled
accounts whose username starts with `q` (case insensitive), at most 10, never the caller, ordered by
name. `q` is at least 2 characters (400 `short_query`). Rate limited per address and per account. When
the admin turns `people_search` off, only an exact username matches.

### `GET /api/people/{username}/share-key`
Answers `{"id", "username", "share_public_key"}` for an enabled account, 404 `no_such_person` when
unknown/disabled, or 404 `not_found` if that account has not published a share public key yet.

### `POST /api/shares`
`{"place", "username", "role", "wrapped_key"?}` gives the share (200). It creates the share, or,
when the owner already shares this place with this person, changes its role (and updates
`wrapped_key` if given; the id and the acceptance stay).
`place` is validated like a store path, a trailing `/` is dropped, and it may not be the whole
store (400 `bad_path`); `role` is `read` or `write` (400 `bad_role`). `wrapped_key`, when present,
must decode to 64..=512 bytes (400 `bad_wrapped_key`) and is required for `blind` owners (400
`wrapped_key_required`). 400 `self_share`; 404 `no_such_person` (unknown or disabled).

### `GET /api/shares?place=<place>`
`{"shares": [share]}` the caller owns, for one place or (without `place`) all of them.

### `GET /api/shares/incoming`
`{"shares": [share + "name"]}` where the caller is the grantee, pending and accepted; `name` is the
last segment of `place`. Shares of a disabled owner are not listed.

### `PATCH /api/shares/{id}`
`{"role"}` gives the share. Owner only (anyone else: 404). A change takes effect at once.

### `DELETE /api/shares/{id}`
204. The owner unshares, the grantee leaves; anyone else gets 404. `DELETE /api/shares?place=<place>`
(204) removes every share of that place the caller owns.

### `POST /api/shares/{id}/accept`
Gives the share. Grantee only, idempotent (anyone else: 404).

### The shared store: `/api/store/shared/{id}/...`
For an **accepted** share, as the grantee: `GET list?dir=`, `GET stamps?dir=`, `GET/PUT/DELETE
file/{path}` and `POST move` with exactly the semantics of the plain store routes above
(`If-Match`, `If-None-Match`, `ETag`, `MAX_FILE_BYTES`, 409 `room_open` while a note has an open
live room, 409 `path_is_file`/`path_is_directory`), but **every path is relative to the place** and
cannot leave it (`..`, absolute paths, backslashes and empty segments are 400 `bad_path`, also when
percent-encoded). `list` answers `dir` relative to the place. The place itself cannot be removed or
moved through the share. Writes are stored in the owner's store (the owner's normal routes see the
same files with the same ETags) and are charged to the owner's quota (507 `quota_exceeded` when the
owner is full, whatever the grantee's own quota).

- Role `read`: only `list`, `stamps` and `GET file`; everything else is 403 `share_read_only`.
- A pending, unknown, malformed, someone else's, ended or left share, or one whose owner or grantee
  is disabled, is 404 `not_found` (the owner is not "someone else's": the owner uses the plain
  store).
- Shares are bound to the **path**: if the owner renames, moves or deletes the place in their own
  store, the share keeps naming the old path (it then lists nothing, or the grantee's writes
  recreate the folder). The app is expected to unshare or re-share when it moves a shared folder.
- Deleting an account removes the shares it owns and the ones it received.

## Device-sync and live rooms (WebSocket)

Members of the server only. The wire protocol is the one of the app's signalling servers
(`tool/signaling/README.md` in the app repository), so the app's `ServerSyncRoom` and live-session
transport work against `<server>/api` as their signalling address. The server relays text
frames and keeps nothing: no log, no storage; room names, tokens, addresses and frames are never
logged. A room exists only while a device is in it or on its way in.

**Token.** A WebSocket upgrade needs a device token, in one of two ways (checked before the
upgrade: a bad token is an ordinary HTTP 401, no WebSocket):

1. `Authorization: Bearer <device_token>` (apps, tools).
2. `Sec-WebSocket-Protocol: notation-token.<device_token>` for browsers, which cannot set headers on
   a WebSocket (`new WebSocket(url, ["notation-token.<token>"])`). The server answers with that same
   subprotocol, as the handshake requires.

A `?token=` query is **not** accepted on purpose (URLs end up in proxy logs and browser history). A
revoked token, a disabled account or a token that does not exist is 401; a token of any member
works for any room (the token says "member of this server"; the room's secret is the key below).
Anything that is not a WebSocket upgrade, or has a room name that is not 32 lowercase hex digits,
is 404.

**Revocation.** An open WebSocket (sync, live, transparent and blind rooms, shared rooms) is closed
with code 1008 and reason `revoked` as soon as its device is revoked (logout, `DELETE /api/devices/{id}`,
the admin API, a password change that revokes other devices) or its account is disabled or deleted
through the admin API. A shared room (`/api/shared-room`, `/api/shared-blind-room`) is also closed
that way when its share is removed, left or set to `read`, or when the owner's account is disabled
or deleted through the admin API. Changes made with the `admin` command line run in another process and are
refused at the next connect only.

### `GET /api/sync/{room}` (WebSocket)

`{room}` is the first 16 bytes of the SHA-256 of an Ed25519 public key, as 32 hex digits.

1. The server sends `{"s":"challenge","n":"<32 hex random digits>"}` (a new one per connection).
2. Within 8 seconds the device answers `{"s":"auth","k":"<base64 public key, 32 bytes>","g":"<base64
   signature, 64 bytes>"}`, the signature over the UTF-8 text `uninotes-sync-v1|<room>|<n>`.
3. If `SHA-256(k)[0..16]` is the room and the signature holds, the server answers `{"s":"ready"}`.
   Otherwise (also: nothing in 8 seconds, a first frame that is not the proof) it closes with 1008.
4. From then on text frames go to every other proven device of the room, never back to the sender;
   a device that has not proven itself neither hears nor is heard. At most 8 proven devices (the 9th
   is closed with 1013 after its proof); at most 16 devices still proving themselves (more: HTTP 429).
5. A text frame that is exactly `ping` is answered with `pong` and not relayed. The app pings every
   20 s. A proven device that sent no text frame for 70 s is closed (1001).
6. When a proven device leaves, the others get `{"s":"left"}` (not which one).
7. `{"s":"ice"}` is answered to the sender only with `{"s":"ice","none":"unconfigured"}`: this server
   has no TURN relay.

### `GET /api/live/{room}` (WebSocket)

A plain relay, no proof. `{room}` is 32 lowercase hex digits. The 9th device of a room gets HTTP 429
and no WebSocket. Text frames go to every other device, unchanged; `ping` is answered with `pong`;
`{"s":"ice"}` is answered like above. A device that sent nothing (not even a protocol pong) for 90 s
is closed. No `left` notice, as in the reference servers.

## Transparent live rooms (WebSocket)

For **transparent** accounts only (the server can read their notes; see security.md). The server
is the session host: the host worker (`host_worker/`, the app's own host code) hosts one headless
session per open note, and this server only authenticates peers and carries frames. `/api/info`
lists `transparent_rooms` in `features` only while a worker is usable (configured, same
`edit_format_version`, and it does start).

Version 1 admits only the **owner's own devices**: the room is keyed by the account and the note's
path in that account's store; sharing between accounts is a later phase.

### `GET /api/room/{path}` (WebSocket)

`{path}` is a store path of a note of the caller's account (`notes/a.uninote`, percent-encoded as
in any URL; it goes through `StorePath` like every store path). Token: as for the other rooms
(`Authorization: Bearer`, or the `notation-token.<token>` subprotocol, echoed back).
Checks, in this order (all before the upgrade, as plain HTTP answers):

| | |
|---|---|
| not a WebSocket upgrade | 404 |
| no/bad/revoked token | 401 |
| account is blind | 409 `blind_account` |
| bad path (`..`, absolute, empty segment, ...), bad `note_id` | 400 `bad_path`, `bad_note_id` |
| no worker, wrong edit format, benched after crashes, restarting, server has no room secret | 503 `host_unavailable` (the message says which). A blind-mode relay fallback comes in phase 3 |
| no such note (and no `create=1`) | 404 |
| account has no quota left | 507 `quota_exceeded` |
| the worker refuses the note (unreadable, not a note) | 422 `bad_note`, `note_unreadable`, `open_failed` |
| 32 sockets of the account open already (all rooms together), room has 8 peers, worker at its room limit | 429 |

Query: `create=1` makes an empty note when there is none (the worker writes it when the room
closes), `note_id=<id>` is its id (`[A-Za-z0-9._:-]{1,128}`). The first peer opens the room on the
worker; later peers of the same note join it.

**Frames.** One session message per **binary** WebSocket frame, both ways (the app's `PeerChannel`
carries `Uint8List` messages), sealed with keys derived from the room secret; the server never
interprets them. A text frame, a binary frame over 1 MiB, or more than 200 frames in a second
closes the connection with 1008. Protocol-level pings every 25 s; a peer that sends nothing (not
even a pong) for 90 s is closed with 1001. A peer with 256 frames waiting is too slow: closed with
1013. Frames reach the worker only after this admission.

**Close codes from the server:** 1008 policy (above, or a write that exceeded the quota/file size
limit: the room is ended), 1013 try again (worker crashed or restarting, room closed, host ended
the room, too slow), 1001 going away (idle, or the host ended that peer's link), normal close
when the client closes.

**Life of a room.** First peer: `open_room` (path `<account_id>/<path>` relative to the worker's
root, `create`, `note_id`, `host_name` = username, `host_uid` = `server:<account_id>`, the room
secret), then `peer_joined`. Each later peer: `peer_joined`. A peer leaving: `peer_left`; the last
one also `close_room`; the worker writes the note and answers `saved`, then `room_closed`. After
each `saved` (also the debounced saves while peers are in) the server hashes the file and updates
its size, ETag and the quota use in PostgreSQL in one transaction that locks the account row, so
the store API sees the new file. A write that would exceed the quota or `MAX_FILE_BYTES` is not
recorded and ends the room (peers closed with 1008, nothing sensitive logged); the bytes the worker
had already written stay on disk ahead of the metadata until the next successful save (the same
caveat as a failed database write after a store `PUT`).

**Worker crash.** Every account has a worker process of its own. When it dies, all peers of that
account's rooms are closed with 1013 and the rooms forgotten; the worker restarts with
a growing delay (1 s, 2 s, ... up to 60 s). Clients reconnect; the first one opens the room again
from the last file the worker wrote. Within the delay the endpoint answers 503; after 5 crashes in
a row the account's worker is benched for 5 minutes (`room-invite` offers blind mode meanwhile). When
workers do not even start 5 times in a row, that holds for all accounts and `/api/info` stops listing
`transparent_rooms`. A worker without rooms exits after a minute; the next room starts one again.
Sessions do not resume across a restart (the worker holds the live state).

### `GET /api/room-invite?path=<path>&edit_format=<u32>&share=<id>&mode=<blind|transparent>`

What a device of the owner (or an accepted `write` grantee when `share=<id>` is set) needs to join
the live room of a note.

- When `share=<id>` is set, `path` is relative to the shared place, the caller must be an accepted
  `write` grantee (pending/unknown/disabled shares answer 404; `read` shares answer 403 `share_read_only`),
  and returned `room_path` points to `/api/shared-room/{id}/{rel}` or `/api/shared-blind-room/{id}/{rel}`.
- **Blind owners** or **`mode=blind`** receive a blind-mode invite (`mode: "blind"`, no `secret` —
  clients derive the room encryption key locally). Invalid `mode` answers 400 `bad_mode`.
- **Transparent owners** verify the note exists (404 if missing). When the host worker is usable and matches `edit_format` (if given), the answer has `mode: "transparent"` and `room_path: "/api/room/<path>"` (or `/api/shared-room/{id}/{rel}`). When the worker is unavailable or `edit_format` does not match the server's `edit_format_version`, it falls back to blind mode (`mode: "blind"`, `fallback: true`, `fallback_reason`: `"version_mismatch"` or `"worker_unavailable"`, `room_path: "/api/blind-room/<path>"` or `/api/shared-blind-room/{id}/{rel}`) and still includes `secret` so participants share a key. The fallback reason is recorded in `/api/admin/stats` (`blind_fallback`).

### `GET /api/shared-room/{id}/{path}` (WebSocket)
Joins the owner's transparent live room at `<place>/<path>` for an accepted `write` grantee
(`403 share_read_only` for `read`, `404` otherwise, `409 blind_account` if the owner is blind).

```json
{
  "mode": "transparent",
  "path": "notes/a.uninote",
  "secret": "<32 bytes, URL-safe base64 without padding>",
  "room_path": "/api/room/notes/a.uninote",
  "frames": "binary",
  "token_subprotocol_prefix": "notation-token."
}
```

`secret` is the session secret of the app's `SessionInvite` (32 bytes; the app derives the
message keys from it with HKDF as for any invite). The client builds the WebSocket address as
`wss://<server>` + `room_path`. The secret is
`HMAC-SHA256(server_secret, "<account_id>|<path>")`: stable for a note (so every device of the
owner, and the server after a restart, get the same one) and different per note and per account.

## Blind live rooms (WebSocket)

### `GET /api/blind-room/{path}`, `GET /api/shared-blind-room/{id}/{path}` (WebSocket)

Sequencing relay with an op log, client-uploaded sealed snapshots, and a collection watermark. Used
by blind accounts (which derive the session key locally from their cloud key), by transparent
accounts when the host worker falls back to blind mode, and by accepted `write` grantees joining a
shared note's blind room (`403 share_read_only` for `read`, `404` otherwise).

**Framing.** Every binary WebSocket frame has a 4-byte big-endian `header_len` (`1..=65536`), a
UTF-8 JSON header of `header_len` bytes, and optional opaque sealed payload bytes (the server never
inspects, decrypts, or logs payloads).

- **Client -> Server:**
  - `hello` (`peer_id`, optional `resume_token`, `last_seq`): first frame within 8 s.
  - `op` (optional `client_seq`) + sealed payload: server assigns monotonic `seq`, stores in `blind_room_ops`, sends `ack` to sender and `op` to others.
  - `ephemeral` + sealed payload: relayed to other peers without sequencing or persistence (wet ink, page presence, peer info).
  - `seen` (`seq`): updates this peer's seen sequence; when `min(seen_seq)` across connected peers advances, the server broadcasts `watermark` (`seq`).
  - `snapshot` (`seq`) + sealed payload (up to `MAX_FILE_BYTES`): written atomically to `DATA_DIR/blind_rooms/<account_id>/<room_id>.snap`; prunes `blind_room_ops` with `seq <= snapshot_seq`; replies `snapshot_ok` and broadcasts `snapshot_saved`.
  - `bye`: clean leave.
- **Server -> Client:** `snapshot`, `op`, `welcome` (`peer_id`, `resume_token`, `seq`, `snapshot_seq`, `peers`, `watermark`, `need_snapshot`), `ack`, `ephemeral`, `peer_joined`, `peer_left`, `watermark`, `snapshot_ok`, `snapshot_saved`, `error`.

### Limits (both)

| | |
|---|---|
| frame size | 65 536 bytes of UTF-8; a larger one closes with 1008 |
| frame type | text only; a binary frame closes with 1008 |
| rate | 60 frames in one second; the 61st closes with 1008 |
| slow consumer | each device has a queue of 64 frames; one that falls further behind (or whose socket does not take a write within 10 s) is closed with 1013 and the others never wait for it |
| sockets per account | `MAX_SOCKETS_PER_ACCOUNT` (default 32, all rooms together); more: HTTP 429 |
| liveness | the server sends WebSocket ping frames every 25 s |

## Admin API

Everything under `/api/admin` needs the device token of an **admin** account (`is_admin`): no
token or a bad one is 401, the token of an ordinary account is 403 `forbidden`. The flag is read
from the database on every request, so demoting or disabling an admin takes effect at once. Ids are
the UUIDs the server made (`account_id`, device ids, invite ids). Every change is written to the
audit log (see below). The same changes are available on the command line (`user set-quota`,
`user disable`, `invite create`), which share this code and are audited with no actor.

### Users

`GET /api/admin/users` gives `{"users": [user]}`, oldest first, with
```json
{"id": "uuid", "username": "alice", "mode": "blind", "is_admin": false, "disabled": false,
 "quota_bytes": 5368709120, "used_bytes": 1234, "created_at": 1700000000,
 "last_seen": 1700000500, "device_count": 2}
```
`used_bytes` is the sum of the file metadata, `last_seen` the latest of any device (null if none
ever), `device_count` counts devices that are not revoked. Nothing secret is in it (no hashes,
tokens or keybags).

`GET /api/admin/users/{id}` is the same object plus `file_count` and `devices`:
`[{"id", "name", "created_at", "last_seen", "revoked_at"}]` (revoked ones last). 404 for an unknown id.

`PATCH /api/admin/users/{id}` takes any of `{"quota_bytes": n, "disabled": bool, "is_admin": bool}`
and answers the changed account in the detail form above. An empty body is 400 `empty_patch`; a
negative quota 400 `bad_quota`. Rules, all 409 and nothing is applied when one is hit:

- `self_protected`: an admin may not disable or demote themselves (their own quota is fine).
- `last_admin`: the change would leave no enabled admin.
- `mode_fixed`: `mode` is not changeable. A body that names a different mode than the account's
  is refused (naming the same one is ignored). Converting a blind account to a transparent one
  (or back) would need the owner's client to open the keybag and seal it again, and the notes
  already stored would have to be re-sealed too; that conversion is not built. To change mode, the
  user makes a new account.

Disabling revokes no token: every request of a disabled account is refused (401) and works again
when the account is enabled. Open WebSockets are not closed by it.

`DELETE /api/admin/users/{id}/devices/{device_id}` revokes one device of that user (204; 404 when
the device is not that user's or is already revoked).

`DELETE /api/admin/users/{id}?confirm=<username>` deletes the account: its rows (devices, keybag,
file metadata) in one transaction, then its files under `DATA_DIR/store/<id>`. 400
`confirm_required` / `confirm_mismatch` when the name is missing or wrong (nothing happens), 409
`self_protected` for the admin's own account and `last_admin` for the last enabled admin, 404 for an
unknown id. Answer: `{"deleted": true, "files_removed": true}`; `files_removed` is false when the
rows are gone but the directory could not be removed (the server logs it; remove it by hand). The
name becomes free for a new registration, which starts empty. Invites the account made or used stay
(their links to it are cleared); the audit log keeps its id.

### Invites

`POST /api/admin/invites` with `{"username": "alice", "grants_admin": false, "ttl_days": 7}` (all
optional; `username` binds the invite to that name, `ttl_days` is 1 to 365, default 7) answers 201
```json
{"id": "uuid", "invite": "<token>", "username": "alice", "grants_admin": false, "expires_at": 1700600000}
```
The token is shown **only here** (`Cache-Control: no-store`); the server keeps only its hash.
`GET /api/admin/invites` gives `{"invites": [{"id", "username", "grants_admin", "created_at",
"expires_at", "used", "used_at", "created_by"}]}`, newest first, never a token. `DELETE
/api/admin/invites/{id}` removes an invite, used or not (204; 404 if unknown): it can no longer be
used.

### Stats

`GET /api/admin/stats`
```json
{"version": "0.0.1", "edit_format_version": 1, "uptime_secs": 3600, "users": 12, "shares": 4,
 "total_bytes": 123456, "live_rooms": 1, "sync_rooms": 3, "transparent_rooms": 0,
 "blind_rooms": 1, "blind_fallback": null,
 "worker": {"state": "ready", "usable": true, "benched": false, "version": "0.1.0",
            "edit_format_version": 1, "reason": null, "processes": 1, "confined": true}}
```
`live_rooms` and `sync_rooms` are the blind rooms with someone in them, `transparent_rooms` the ones
the host worker hosts. `worker.state` is `not_configured`, `idle` (not started yet), `ready`, `down`
(crashed, restarting; `ready` as long as any account's worker runs) or `refused` (its edit format differs); `benched` is true while it waits out a
crash streak; `version` and `edit_format_version` are what the worker said in its last hello;
`reason` says why no room can be offered, when none can. `processes` is the number of workers running (one
for each account with a room open); `confined` says whether the kernel holds a worker to its account's
files (null until one was started; see security.md).

### Settings

`GET /api/admin/settings` and `PUT /api/admin/settings` (the keys named in the body are changed,
the others stay; the answer is all of them):
```json
{"registration": "invite", "default_quota_bytes": 5368709120, "people_search": true}
```
- `registration`: `invite` (a valid invite is needed) or `closed` (nobody can register, even with a
  valid invite; the invite is not used up and works again once registration is `invite`). Logins,
  and accounts made on the command line with `admin create --auth-key-stdin`, are not affected.
  `/api/info` reports it. 400 `bad_registration` for anything else.
- `default_quota_bytes`: the quota of accounts made from now on; existing accounts keep theirs.
- `people_search` (boolean, default true): whether `GET /api/people` finds accounts by the start of
  a name. When false only an exact username matches (people must be told the name).

Until an admin sets them, the values come from the environment (`DEFAULT_QUOTA_BYTES`, `invite`).
They are stored in the `settings` table and read at start.

### Audit log

`GET /api/admin/audit?limit=100` (1 to 1000; more is clamped, 400 `bad_limit` for nonsense) gives
`{"entries": [{"id", "at", "actor", "actor_username", "action", "target", "target_username"}]}`,
newest first. `actor` is the admin's account id (null for the command line); `target` is the id of
what was changed (a setting's name for settings). The usernames are looked up while the accounts
exist and are null after. Actions: `user.set_quota`, `user.disable`, `user.enable`,
`user.make_admin`, `user.remove_admin`, `user.delete`, `device.revoke`, `invite.create`,
`invite.delete`, `settings.update`, and (written by the accounts themselves, target is the share's id, no place and no name) `share.create`, `share.update` (role changed), `share.accept`, `share.remove` (the owner unshared), `share.leave` (the grantee left). A request that changes nothing or is refused writes nothing.
No address and no values (not the quota, not the invite) are recorded. The log is kept until you
trim the table yourself.

## Rate limits

`register` and `login` take one token from a bucket for the client address and one for the
username (default 30 and 10 per minute, burst of the same size; `RATE_IP_PER_MIN`,
`RATE_ACCOUNT_PER_MIN`). Behind a reverse proxy set `TRUST_PROXY=1` so the address comes from the
last `X-Forwarded-For` entry.

## Configuration

`DATABASE_URL` (required), `DATA_DIR` (default `data`), `BIND` (default `127.0.0.1:8080`),
`MAX_FILE_BYTES` (64 MiB), `DEFAULT_QUOTA_BYTES` (5 GiB), `TRUST_PROXY`, `RATE_IP_PER_MIN`,
`RATE_ACCOUNT_PER_MIN`, `MAX_SOCKETS_PER_ACCOUNT` (32). Migrations run at start. `DEFAULT_QUOTA_BYTES` is only the starting value of the `default_quota_bytes` setting.

Host worker: `HOST_WORKER_BIN` (path of the `host_worker` executable; without it transparent rooms
answer 503 and are not listed in `/api/info`), `HOST_WORKER_EAGER=1` (try it at server start so
a version mismatch shows in `/api/info` at once, instead of at the first room),
`HOST_WORKER_MAX_ROOMS` (64, of all accounts together), `HOST_WORKER_SANDBOX` (`auto`: where the kernel
cannot confine a worker to its account's files, rooms are hosted with a warning; `require`: not at all). A worker is started as `host_worker --root <DATA_DIR>/store
--max-rooms N`. `DATA_DIR/server_secret` (32 random bytes, mode 0600, made on first start) is the
secret the room secrets are derived from; back it up with `DATA_DIR`.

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
