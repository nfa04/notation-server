# Security model (phase 1a + device-sync rooms)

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
  `auth_key` cannot open it. The Argon2 salt must be known before login; the planned rule is a
  salt derived from the server address and username (client side, phase 1b vectors).
- Device tokens and invite tokens are 256 random bits from the operating system. Only their
  SHA-256 is stored; lookups compare the stored hash in constant time. A token can be revoked
  (logout, `DELETE /devices/{id}`); disabling an account stops all its tokens at once.
- Registration needs an invite: one use, expiry, optionally bound to a username, optionally
  granting admin. Invalid, used and expired invites give the same answer.

## Isolation

- Every handler that touches account data takes the `Authorized` extractor and reads only the
  account id inside it. No route has an account id in its path or body.
- `StorePath` rejects empty paths, absolute paths, empty segments, `.`/`..`, backslashes, NUL and
  control characters. On disk, the directory is also resolved and checked to lie inside
  `DATA_DIR/store/<account_id>` (a symlink out of it is refused).
- Tests cover every store endpoint with another account's token and with none, path
  traversal attempts, and quota and conditional-write races.

## Storage

- Writes go to a temporary file in `DATA_DIR/tmp`, are synced and renamed into place; readers see
  the old or the new file, never half of one. Leftover temporary files are removed at start.
- Quota and file metadata are updated in a PostgreSQL transaction that holds a lock on the
  account row, so parallel writes cannot together exceed the quota. If the database fails
  after the rename, the file on disk is ahead of the metadata until its next write; usage is
  always computed from the metadata, never from the disk.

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

## Not in this phase

TLS (run behind a reverse proxy such as Caddy), server-hosted live sessions (the `/live` relay is only a signalling relay), sharing between
accounts, the admin HTTP API, and the wire-format vectors with the app.
