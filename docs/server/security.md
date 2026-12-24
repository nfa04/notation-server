# Security model (phase 1a + device-sync rooms + sharing)

## What the server sees

| | Blind account | Transparent account |
|---|---|---|
| Username, device names, times | yes | yes |
| File paths, sizes, modification times | yes | yes |
| File contents | **no** (sealed by the app before upload) | **yes** (stored as the app writes them) |
| Keybag | opaque bytes | opaque bytes; an admin reset needs the content-readable mode of phase 2+ |
| Password | never | never |

The server stores whatever bytes it is sent. Whether they are sealed is the app's business:
in a blind account it seals, in a transparent account it does not, so the server (and its
admin) can read the notes. Sign-up and the docs must say so plainly. Paths are not hidden in
either mode (the folder layout is part of the sync design).

## Accounts and tokens

- The client derives a 256-bit key from the password with Argon2id and sends only that key
  (`auth_key`). The server never sees the password.
- The server stores `HMAC-SHA256(salt, auth_key)` with a random 16-byte salt per account, not a
  slow hash: the input is already the output of a slow function and has 256 bits, so there is
  nothing to brute-force, and a fast keyed hash keeps login cheap under attack. A database copy
  does not allow a login (the server needs the key itself). Verification is constant time; an
  unknown user costs the same work as a wrong key and gets the same answer.
- The client must use a separate derivation for the key that wraps the keybag, so the server's
  `auth_key` cannot open it. The Argon2 salt must be known before login: it is derived from the
  server's random `kdf_salt` (public, in `/api/info`, made by migration 0006) and the user name, not from the
  address, so one account opens from every address of the server.
- Device tokens and invite tokens are 256 random bits from the operating system. Only their
  SHA-256 is stored; lookups compare the stored hash in constant time. A token can be revoked
  (logout, `DELETE /devices/{id}`); disabling an account stops all its tokens at once.
- Registration needs an invite: one use, expiry, optionally bound to a username, optionally
  granting admin. Invalid, used and expired invites give the same answer. An admin can close
  registration altogether (`/api/admin/settings`).

## Isolation

- Every handler that touches account data takes the `Authorized` extractor and reads only the
  account id inside it. No route has an account id in its path or body.
- `StorePath` rejects empty paths, absolute paths, empty segments, `.`/`..`, backslashes, NUL and
  control characters. On disk, the directory is also resolved and checked to lie inside
  `DATA_DIR/store/<account_id>` (a symlink out of it is refused).
- Tests cover every store endpoint with another account's token and with none, path
  traversal attempts, and quota and conditional-write races.

## Sharing between accounts

- An owner shares a folder of their own store with another account (`read` or `write`); the
  grantee must accept. Files stay in the owner's directory, are charged to the owner's quota, and
  keep the owner's ETags.
- **Transparent vs. sealed sharing.** A transparent owner's files are readable by the server anyway,
  so sharing them adds no new exposure (`wrapped_key` is optional). A blind owner's files are
  client-encrypted, so the server requires an opaque `wrapped_key` (`400 wrapped_key_required`,
  64..=512 bytes) encrypted to the grantee's X25519 share public key (`accounts.share_public_key`);
  the server stores and delivers `wrapped_key` without ever holding the private key or share key.
- **Shared live rooms.** Accepted `write` grantees can join the owner's transparent live room via
  `/api/shared-room/{id}/{path}` or blind relay via `/api/shared-blind-room/{id}/{path}`
  (`/api/room-invite?share={id}`). `read` grantees are rejected with `403 share_read_only`, and
  pending, ended, or foreign shares answer `404`. The share is checked when the socket opens; an
  open shared-room socket is closed (1008 `revoked`) as soon as the share is removed, left or set
  to `read`, or the owner's account is disabled or deleted, so a grantee cannot keep writing
  through a room opened before the change. The socket subscribes to these events before the
  share is checked, so a change in between is not missed.
- **What a grantee can do:** list, read, and (role `write`) create, overwrite, move and delete
  files **below the place only**, and leave the share. **What they cannot:** see anything outside
  the place or the owner's other shares, remove or move the place itself, change the role, share
  it onward, see who else has the share (only the owner lists grantees), or use more than the
  owner's quota allows. Role `read` gets 403 `share_read_only` on every change.
- **Paths.** The shared routes parse the relative path as a `StorePath` on its own (so `..`,
  absolute, backslash, empty segments and control characters are refused), then join it below the
  place and validate the result again, before the same on-disk containment check as the plain
  store. The id in the URL selects a share row; the row is looked up with the caller's own account
  id as grantee, so a guessed id of someone else's share is a 404, the same as an unknown one (no
  existence leak, and no difference between pending, ended and foreign shares).
- **Changes re-check the share.** A write, delete or move re-checks, inside the transaction that
  holds the owner's lock, that the share is still accepted and writable and that neither account is
  disabled, so ending a share stops a write already on its way. Live rooms are covered by the
  socket closing described under *Shared live rooms*.
- Disabling an account blocks its shares at once (a disabled owner's shares answer 404 for the
  grantee); deleting an account deletes the shares it owns or received (foreign key cascade).
- **People search** reveals usernames of enabled accounts (prefix, at least 2 characters, 10 at
  most, rate limited, never the caller). An admin can turn the prefix search off
  (`people_search`), leaving exact-name lookup only. Disabled accounts are never listed.
- The audit log records `share.create`, `share.update`, `share.accept`, `share.remove`,
  `share.leave` with the share's id only: no place, no names, no content.
- Shares follow the path: renaming or deleting the place in the owner's store leaves the share
  naming the old path.

## Storage

- Writes go to a temporary file in `DATA_DIR/tmp`, are synced and renamed into place; readers see
  the old or the new file, never half of one. Leftover temporary files are removed at start.
- Quota and file metadata are updated in a PostgreSQL transaction that holds a lock on the
  account row, so parallel writes cannot together exceed the quota. If the database fails
  after the rename, the file on disk is ahead of the metadata until its next write; usage is
  always computed from the metadata, never from the disk.

## Admin API

- Every `/api/admin` handler takes the `AdminAuthorized` extractor, which wraps `Authorized` and
  then requires `is_admin`, read from the database on every request (a demotion, or disabling
  the account, applies to the next request). None: 401. Ordinary account: 403 `forbidden`. Tests
  send every admin route with no token, a malformed token, an ordinary token and an admin token.
- An admin is a powerful account but not a reader: the API shows usage and metadata, never file
  contents, keybags, hashes or tokens. In a transparent account the server could read notes
  anyway (see the top); in a blind one it cannot, and an admin cannot either.
- Safety rules (409): an admin cannot disable, demote or delete themselves, and nothing can
  remove the last enabled admin (checked under row locks, so two admins cannot do it to each other
  at once). The mode of an account cannot be changed (`mode_fixed`): converting needs the owner's
  client to re-seal the keybag and the notes.
- Deleting an account needs `?confirm=<username>`; rows go in one transaction, then the account's
  directory is removed. Other accounts' rows and directories are not touched; the isolation tests
  run again after a deletion.
- Invite tokens are shown once, when created (`no-store`); only their hash is stored, so the list
  shows ids, bound names, expiry and use, never tokens.
- Audit log (`audit_log`): actor account id, action, target id, time. No address and no content or
  values. Written in the same transaction as the change, so a change without its line cannot happen.
  Admin routes are not rate limited; they sit behind a device token that only an admin has.

## Rate limits and privacy

- `register` and `login`: token buckets per client address and per username, kept in memory
  only. Addresses are never written to the log or the database.
- The server logs no tokens, keys, file names or contents. Database errors are logged without
  request data.

## Rooms

- A WebSocket needs a valid device token, checked before the upgrade (header, or the
  `notation-token.<token>` subprotocol for browsers; never the URL). Tokens are compared as for the
  rest of the API; the proof of `/sync` rooms uses constant-time comparison and `verify_strict`.
- Room membership is by knowledge of the profile's key (Ed25519 proof against the room name), not by
  account: the server never learns the profile secret and cannot tell which account's device it is
  relaying for beyond the token. Frames are sealed by the devices; the server relays them blindly.
- Room names, tokens, addresses and frames are never logged. Rooms live in memory only and vanish
  with their last device.
- Bounded everything: 8 devices per room, 16 still proving, 65 536-byte text frames, 60 frames/s,
  64-frame queue per device (a slow one is closed, never waited for), 32 sockets per account.

## Transparent rooms and the host worker

**Transparent means the server can read.** A transparent account's notes are plain files, and a
live room's session runs on the server: the host worker opens the note, merges the guests' edits
and writes the file. The server operator (and anyone who gets into the server) can read those
notes and every live edit. Blind accounts never reach this code: `/api/room/...` answers 409
`blind_account`.

- **Admission.** Rust admits a peer (valid device token, transparent account, a note in the
  caller's own store, per-account socket cap, frame size and rate limits) before the worker hears
  of it. Only frames of admitted peers are passed on, labelled with a random peer id the server
  made; a client cannot name another peer or room. The room is keyed by the token's account and
  the `StorePath`-checked path, so another account's note is unreachable (404/400); v1 admits no
  one but the owner's devices.
- **What the worker can touch.** Every account with a room open has a worker process of its own
  (it exits a minute after the account's last room closed). It is a child process of the server,
  the same unprivileged user, started with an empty environment (only `PATH`, `TMPDIR`), `--root
  DATA_DIR/store` and that as its working directory, killed when the server exits
  (`kill_on_drop`). It reads and writes only the paths the server names (`<account_id>/<path>`,
  validated by `StorePath`; the worker also refuses paths that leave its root through a symlink).
  The kernel holds it to that (Landlock, `worker/sandbox.rs`): whatever code a worker runs, it can
  open, list and change files only in `DATA_DIR/store/<its account>`, and read its program, the
  system's libraries and time zones. Refused are the other accounts' files, `server_secret`, the
  blind rooms, the server's environment, memory and open files, and making symbolic links
  anywhere. (`/proc` can be read, not listed: programs need `/proc/self/maps` to start; Landlock
  itself forbids looking into processes outside of the sandbox.) The
  server also ignores what a worker says about a note of another account. So a worker taken over by
  a crafted note or message has that one account's notes (all of them, not only the open one) and
  the secrets of its open rooms. It has no database access and no tokens.
- **What the sandbox does not do.** It limits files, not the network, signals to processes of the
  same user, memory or CPU. The command lines of other processes can be read by who guesses their
  number (the server puts no secret there). A worker can ask for the size and times of a file whose exact path it
  knows and change its mode. Linux before 6.2 cannot refuse emptying (`truncate`) a file whose exact
  path is known. **Without Landlock** (Linux before 5.13, a kernel without it, a container profile
  that forbids it) the accounts still have separate processes, but each could read every account's
  files: the server logs a warning at each start of a worker and `/api/admin/stats` says
  `"confined": false`. `HOST_WORKER_SANDBOX=require` starts no worker then: joining answers 503
  and, after 5 failed starts, rooms fall back to blind mode. `notation-server check-worker` tells
  which it is.
- **Limits.** A worker's memory and CPU
  caps are the container's or the service manager's (`MemoryMax=`, `--memory`); the server limits
  rooms (`HOST_WORKER_MAX_ROOMS`, of all accounts together), peers per room (8) and frame sizes. Its stderr goes to the
  server's stderr: the worker logs no note content (keep it that way when changing it).
- **Secrets.** `server_secret` (`DATA_DIR/server_secret`, 32 random bytes, mode 0600, created on
  first start; the server warns when it is readable by others) never leaves the server. A room's
  session secret is `HMAC-SHA256(server_secret, "<account_id>|<path>")`: it is given to the
  worker in `open_room` and to the owner's own devices by `GET /api/room-invite` (a valid device
  token of the account is required). Anyone who holds `server_secret` can join every transparent
  room; rotating it (delete the file, restart) changes every invite and ends nothing else.
  Secrets, tokens, frames, note paths and room names are never logged.
- **Version check & fallback.** The worker's `hello` must carry the server's `edit_format_version`; a worker
  that differs is refused (it is never used again until the server restarts) and `/api/room/...`
  answers 503 `host_unavailable`. `GET /api/room-invite` falls back to blind mode (`/api/blind-room/...`)
  and surfaces `blind_fallback` in `/api/admin/stats` so the admin is notified.
- **Crashes.** A dead worker closes the peers of its account with 1013; it restarts with a growing
  delay and is benched for 5 minutes after 5 crashes in a row. Other accounts notice nothing. Only
  a worker that does not even start counts for all of them. A room whose write cannot be accounted (over
  the quota) is ended.
- **Store consistency.** While a room is open, store writes, deletes and moves of that note (or a
  directory around it) answer 409 `room_open`, so a store write cannot silently be overwritten by
  the room's next save.

## Blind rooms (`/api/blind-room/{path}`)

- **Zero content visibility.** The server sees only JSON headers (`t`, `seq`, `peer_id`, `client_seq`)
  and opaque sealed byte payloads. Op-log rows (`blind_room_ops`) and snapshots
  (`DATA_DIR/blind_rooms/<account_id>/<room_id>.snap`) hold only client-sealed ciphertext.
- **Account isolation.** Rooms are keyed by `(account_id, path)` from the verified device token.
  Deleting an account deletes its `blind_rooms`/`blind_room_ops` rows via foreign key cascade and
  removes `DATA_DIR/blind_rooms/<account_id>`.

## Hardening

- **Memory zeroization:** `AuthKey`, `DeviceToken`, `InviteToken`, and `ServerSecret` zeroize their
  in-memory secret material on drop (`zeroize`).
- **Supply chain:** CI runs `cargo audit` (advisories) and `cargo deny check` (`deny.toml` license,
  ban, and source checks) on every push.
- **Parser fuzzing:** `rust/notation_server/fuzz/` provides libFuzzer targets (`store_path`,
  `blind_frame`, `worker_frame`, `keybag_and_auth`), and `tests/hardening.rs` exercises 2,000+
  adversarial inputs deterministically alongside a full cross-account/auth isolation matrix and a
  step-by-step `0001`→`0005` SQL migration upgrade test.

## Not in this phase

TLS (run behind a reverse proxy such as Caddy), converting an account between blind and transparent, and the wire-format vectors with the app.
