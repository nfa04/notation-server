# Notation Server

A self-hostable, multi-account server for [Notation](https://github.com/nfa04/notation): sync storage (blind or transparent per
account), live editing with the server as the session host, sharing between accounts, and the web app.

Status: planning. See [docs/PLAN.md](docs/PLAN.md).

- `rust/notation_server/`: the network server (Rust; PostgreSQL for metadata).
- `host_worker/`: the Dart worker that hosts sessions for transparent accounts with the app's own code.

Licence: GNU AGPL v3 or later, the same as the app.
