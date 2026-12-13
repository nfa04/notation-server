# Notation Server

A self-hostable, multi-account server for [Notation](https://github.com/nfa04/notation): sync storage (blind or transparent per
account), live editing with the server as the session host, sharing between accounts, and the web app.

Status: phase 1a (server base) and the device-sync rooms are built: accounts with invite-only registration, per-device
tokens, keybag storage, the file store API (the app's `CloudFolder` contract), quotas, rate limits
and an admin CLI, plus the `/api/sync/<room>` and `/api/live/<room>` WebSocket rooms of the app's
signalling protocol (members only). Phase 2b adds the transparent live rooms (`/api/room/<note path>`, `/api/room-invite`): the server supervises the Dart host worker and carries peers' frames to it, for the owner's own devices (set `HOST_WORKER_BIN`). Sharing between accounts, the blind-mode fallback and the web app come in later phases. See
[docs/PLAN.md](docs/PLAN.md), [docs/server/api.md](docs/server/api.md) and
[docs/server/security.md](docs/server/security.md).

- `rust/notation_server/`: the network server (Rust; PostgreSQL for metadata).
- `host_worker/`: the Dart worker that hosts sessions for transparent accounts with the app's own code.

Licence: GNU AGPL v3 or later, the same as the app.

## Running (development)

```
export DATABASE_URL=postgres://user:password@localhost/notation
export DATA_DIR=./data
cargo run -- admin create alice      # prints a one-time admin invite
cargo run -- serve
```

Tests that need PostgreSQL run when `DATABASE_URL` points at a throwaway database (each test
makes a schema of its own) and are skipped otherwise: `cargo test --workspace --locked`.
Before pushing: `cargo fmt --all`, `cargo clippy --workspace --all-targets --locked -- -D warnings`.
