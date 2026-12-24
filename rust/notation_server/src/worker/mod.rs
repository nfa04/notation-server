//! The host worker: the Dart process that hosts live sessions for transparent accounts.
//!
//! * [`codec`]: the framed stdin/stdout protocol (`docs/server/worker-protocol.md`).
//! * [`launch`]: how a worker is started (a child process; pipes in tests).
//! * [`host`]: the supervisor (hello and version check, restart with backoff) and the registry of
//!   rooms and peers; frames reach the worker only through an admitted [`host::PeerSession`].
//! * [`meta`]: the room secret and the file metadata of notes the worker writes.
//! * [`ws`]: the WebSocket of a peer of a transparent room.

pub mod codec;
pub mod host;
pub mod launch;
pub mod meta;
pub mod ws;

pub use host::{
    BackupFile, JoinError, JoinRequest, PeerOut, PeerSession, SavedEvent, SavedFn, SavedOutcome,
    Unavailable, WorkerConfig, WorkerStatus, Workers,
};
pub use launch::{BoxFuture, Launched, Launcher, ProcessLauncher};
pub use meta::ServerSecret;
