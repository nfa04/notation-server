# Host worker protocol (version 1)

The Rust server starts the Dart host worker (`host_worker/`) once and talks to it over its stdin and stdout. The worker hosts one
headless live session for each open transparent note, with the app's own session engine (`packages/notation_content`:
`HostDesk`, `SessionHub`, `Replica`, the note file reader and writer). The guests run the app's guest code; the server only carries
their sealed frames to the worker and back.

stdout carries nothing but frames. Everything the worker would print goes to stderr (log it, never parse it).

## Command line

```
host_worker --root <store dir> [--max-frame-bytes N] [--max-rooms N]
host_worker --version
```

`--root` (or `NOTATION_WORKER_ROOT`) is the only place the worker reads or writes. Every `path` the server names is relative to it. The server starts one worker for each account with a room open; the kernel lets it reach only `<root>/<account>` (see security.md, "What the worker can touch"), so the worker must not need any other file at run time beyond its program and the system's libraries.

## Framing

```
frame   = length payload
length  = 4 bytes, unsigned, big endian (the length of payload)
payload = header_length header body
header_length = 4 bytes, unsigned, big endian
header  = UTF-8 JSON object, at most 16 KiB
body    = the rest of the payload (binary, may be empty)
```

Both directions use it. A frame over the cap (`--max-frame-bytes`, default 64 MiB) is thrown away as it arrives, without being kept,
and answered with `error` `frame_too_large`; the stream goes on with the next frame. A payload that is not a message (short, header
not JSON, no `t`, wrong `v`) is answered with `error` `bad_message` and dropped. The worker ends only on `shutdown` or at the end of
its input.

The header always has `v` (the protocol version, 1; a message with a higher one is refused) and `t` (the type). Unknown fields are
ignored. Ids (`room`, `peer`) match `[A-Za-z0-9._:-]{1,128}`.

## Server to worker

| `t` | Header fields | Body | What the worker does |
|---|---|---|---|
| `hello` | `protocol`, `server_version` (optional) | | nothing (the worker has said its own hello already) |
| `open_room` | `room`, `path`, `secret`, `create` (bool, default false), `note_id`, `host_name`, `host_uid` | the note file (optional) | opens the note and starts a host session; answers `room_opened` or `error` |
| `peer_joined` | `room`, `peer` | | a guest's socket is up and authenticated: the worker makes a link for it |
| `frame` | `room`, `peer` | one sealed session message | gives it to that guest's link |
| `peer_left` | `room`, `peer` | | the guest's socket closed |
| `save` | `room` | | writes the note now if it changed |
| `close_room` | `room` | | ends the session (guests are told), writes the note, answers `room_closed` |
| `shutdown` | | | closes every room (each is written), answers `bye`, then exits 0 |

`path` is `dir/name` with `/`: no empty segment, no `.` or `..`, no backslash or control character, not absolute, at most 1024 bytes.
The worker also refuses a path whose existing part is a symbolic link out of the root (`bad_path`). `secret` is the 32-byte secret of
the session's invite, URL-safe base64 (padding optional); the guests' session keys are derived from it (see `SessionInvite`), so the
server (transparent mode) must hold it, and give the same secret to the guests in the invite. If the body is given it is the note;
otherwise the worker reads `path`; if that does not exist and `create` is true an empty note (with `note_id`) is made and kept.

Admission: the worker lets in every guest that proves it holds the secret (its first message is sealed with it). The server's own
authentication and access checks come before `peer_joined`. There is no "host approves" step in a server room.

## Worker to server

| `t` | Header fields | Body | Meaning |
|---|---|---|---|
| `hello` | `protocol`, `edit_format_version`, `worker_version` | | first message after start. A client's note model newer than `edit_format_version` must not be hosted: use the blind fallback |
| `room_opened` | `room` | | |
| `frame` | `room`, `peer` | one sealed session message | to be written to that guest's socket |
| `close_peer` | `room`, `peer`, `reason` | | close that guest's socket (the host ended its link, or the room is full) |
| `saved` | `room`, `path`, `size` | | the note was written atomically (temp file + rename in the same directory); update file metadata |
| `room_closed` | `room`, `reason` (`closed`, `crashed`, `shutdown`) | | |
| `error` | `code`, `message`, `room` and `peer` when they apply | | see below |
| `bye` | | | last message, before exit on `shutdown` or end of input |

Error codes: `bad_message`, `unknown_type`, `frame_too_large`, `input`, `internal`, `bad_path`, `bad_secret`, `bad_note`,
`note_unreadable`, `open_failed`, `room_exists`, `too_many_rooms`, `no_such_room`, `no_such_peer`, `write_failed`, `room_crashed`,
`close_failed`. An error never ends the worker. `room_crashed` is followed by `room_closed` with reason `crashed`; the file on disk is
then the last good write, and the server may open the room again.

## Saving

A change from a guest marks the note dirty. It is written 2 s after the last change, and at the latest 10 s after the first change
not yet written; also when the last guest leaves, on `save`, `close_room` and `shutdown`. A note nobody changed is not rewritten.
The pages and the strokes of a page are written in order of page number and stroke id (arrival order differs between devices), so
the same note always gives the same file. Everything else in the file that the worker does not edit (PDFs, theme image, AI rows,
ink readings, sounds, properties, study data) is read and written back as it was.

## Crash isolation

Each room runs in a zone of its own: an error nobody catches inside a room ends that room (`room_crashed`), not the worker. An
exception while handling a message for a room ends that room the same way. A killed worker process (it takes only its own account's rooms with it) is the server's to restart; rooms
are then opened again from the stored files.

## Not done yet

- PDF notes: the PDF is kept in the file, but is not offered to joining guests, and page arrangements from guests are not applied.
- Pictures sent by guests are kept in memory and written into the file; they are not offered back by path.
- Locked (encrypted) notes are refused with `bad_note`.
- The sodium cipher: `dart compile exe` refuses packages with build hooks, so the worker is built with `dart build cli`, which bundles
  `lib/libsodium.so` next to the executable (`bundle/bin/host_worker`, `bundle/lib/libsodium.so`). Without the library the package
  falls back to its pure Dart cipher (slower, same format).
