//! The supervisor of one account's host worker and the registry of the rooms it hosts.
//!
//! Every account has a worker process of its own, which can reach only that account's files (see
//! [`super::sandbox`]); [`super::pool::Workers`] keeps one [`Supervisor`] for each. A supervisor
//! starts its worker when the first room needs it, checks its `hello` (the edit-format version must
//! equal the server's), restarts it with a growing delay when it dies, gives up for a while when it
//! keeps dying, and lets it exit when no room was open for a while. Peers (WebSockets that the
//! server has admitted) join a room through [`Supervisor::join`]; their frames reach the worker
//! only through a [`PeerSession`], which exists only for an admitted peer.
//!
//! What a worker says is believed only about its own account.
//!
//! When the worker dies, every peer is closed with 1013 and the rooms are forgotten; the clients
//! reconnect, and the first of them opens the room again on the restarted worker from the file the
//! worker last wrote.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::sync::{OwnedSemaphorePermit, mpsc, watch};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use super::codec::{self, DEFAULT_MAX_FRAME_BYTES, Message, Read};
use super::launch::{BoxFuture, Launched, Launcher};
use super::pool::Shared;
use crate::ids::{AccountId, StorePath, hex, random_bytes};

/// Tuning of the supervisor (tests shorten the times).
#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub edit_format_version: u32,
    pub server_version: &'static str,
    /// How long a started worker has to say hello.
    pub hello_timeout: Duration,
    /// How long opening a room (or waiting for a closing one) may take.
    pub open_timeout: Duration,
    /// The delay before the first restart; it doubles with each crash in a row.
    pub backoff_base: Duration,
    pub backoff_max: Duration,
    /// After this many crashes in a row the worker is not started for `cooldown`.
    pub max_crashes: u32,
    pub cooldown: Duration,
    /// A worker that ran this long was healthy: the crash count starts again.
    pub stable_after: Duration,
    /// The largest frame accepted from the worker.
    pub max_frame: usize,
    /// Messages waiting to be written to the worker.
    pub queue_to_worker: usize,
    /// Rooms open at once, of all accounts together.
    pub max_rooms: usize,
    /// A worker without a room for this long is told to exit.
    pub idle_after: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            edit_format_version: crate::EDIT_FORMAT_VERSION,
            server_version: env!("CARGO_PKG_VERSION"),
            hello_timeout: Duration::from_secs(10),
            open_timeout: Duration::from_secs(30),
            backoff_base: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
            max_crashes: 5,
            cooldown: Duration::from_secs(300),
            stable_after: Duration::from_secs(60),
            max_frame: DEFAULT_MAX_FRAME_BYTES,
            queue_to_worker: 1024,
            max_rooms: 64,
            idle_after: Duration::from_secs(60),
        }
    }
}

/// A note the worker has written.
#[derive(Clone, Debug)]
pub struct SavedEvent {
    pub account: AccountId,
    pub path: StorePath,
    pub size: u64,
    pub backup: Option<Arc<BackupFile>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SavedOutcome {
    Recorded,
    /// The write could not be accounted (over the quota or the file size limit): the room is ended.
    Refused,
    /// The database failed; nothing more can be done here.
    Failed,
}

pub type SavedFn = Arc<dyn Fn(SavedEvent) -> BoxFuture<'static, SavedOutcome> + Send + Sync>;

/// Why no room can be offered right now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unavailable {
    NotConfigured,
    VersionMismatch,
    CrashedTooOften,
    Restarting,
    StartFailed,
    OpenTimeout,
    NoServerSecret,
}

impl Unavailable {
    pub fn message(self) -> &'static str {
        match self {
            Self::NotConfigured => "the host worker is not configured on this server",
            Self::VersionMismatch => "the host worker does not match this server's edit format",
            Self::CrashedTooOften => "the host worker keeps crashing; try again later",
            Self::Restarting => "the host worker is restarting; try again in a moment",
            Self::StartFailed => "the host worker could not be started",
            Self::OpenTimeout => "the host worker did not open the room in time",
            Self::NoServerSecret => "the server has no room secret",
        }
    }
}

/// Why joining a room failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinError {
    Unavailable(Unavailable),
    /// The room already has the most peers it may have.
    RoomFull,
    /// The worker refused the note (`bad_note`, `note_unreadable`, ...); the code is the worker's.
    Note(&'static str),
    /// The worker is at its room limit.
    Busy,
    /// The path is too long for the worker.
    BadPath,
}

impl From<Unavailable> for JoinError {
    fn from(u: Unavailable) -> Self {
        Self::Unavailable(u)
    }
}

/// What a room is opened from.
pub struct JoinRequest {
    pub account: AccountId,
    pub path: StorePath,
    pub secret: [u8; 32],
    pub create: bool,
    pub note_id: Option<String>,
    pub host_name: String,
    pub host_uid: String,
    pub max_peers: usize,
    /// Frames a peer may have waiting before it is closed as too slow.
    pub queue: usize,
    pub max_bytes: Option<u64>,
    pub backup: Option<Arc<BackupFile>>,
}

/// What the worker (or the supervisor) tells a peer to do.
#[derive(Debug, PartialEq, Eq)]
pub enum PeerOut {
    Frame(Vec<u8>),
    Close { code: u16, reason: &'static str },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RoomState {
    Opening,
    Open,
    Closing,
    /// Removed from the registry.
    Gone,
    Failed(JoinError),
}

struct PeerSlot {
    tx: mpsc::Sender<PeerOut>,
    kick: CancellationToken,
}

struct Room {
    account: AccountId,
    path: StorePath,
    state: watch::Sender<RoomState>,
    peers: HashMap<String, PeerSlot>,
    #[allow(dead_code)]
    backup: Option<Arc<BackupFile>>,
    /// Its place among the rooms the server may have open (given back when the room is dropped).
    _place: OwnedSemaphorePermit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// Not started yet (or never needed).
    Idle,
    Ready,
    Down,
}

struct State {
    phase: Phase,
    generation: u64,
    control_tx: Option<mpsc::Sender<Message>>,
    frame_tx: Option<mpsc::Sender<Message>>,
    crashes: u32,
    retry_at: Option<Instant>,
    ready_since: Option<Instant>,
    stopping: bool,
    rooms: HashMap<String, Room>,
    pending_closed: HashMap<String, Vec<tokio::sync::oneshot::Sender<()>>>,
    /// Ends the running worker when cancelled (its process is killed).
    dead: Option<CancellationToken>,
    /// When a room was last asked for or closed.
    last_used: Instant,
}

/// The worker of one account (of none for the probe that only learns the worker's version).
pub(super) struct Supervisor {
    account: Option<AccountId>,
    cfg: WorkerConfig,
    launcher: Arc<dyn Launcher>,
    saved: SavedFn,
    shared: Arc<Shared>,
    state: Mutex<State>,
    start_lock: tokio::sync::Mutex<()>,
}

/// `<account>:<24 hex digits of SHA-256(path)>`: matches the worker's id grammar.
fn room_id(account: AccountId, path: &StorePath) -> String {
    let digest = Sha256::digest(path.as_str().as_bytes());
    format!("{account}:{}", &hex(&digest)[..24])
}

fn lock_state(m: &Mutex<State>) -> MutexGuard<'_, State> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Temporary backup of a note's last valid on-disk contents. Deleted automatically once
/// both the room and every in-flight `SavedEvent` referencing it have been dropped.
#[derive(Debug)]
pub struct BackupFile(PathBuf);

impl BackupFile {
    pub fn new(path: PathBuf) -> Arc<Self> {
        Arc::new(Self(path))
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for BackupFile {
    fn drop(&mut self) {
        let path = std::mem::take(&mut self.0);
        if path.as_os_str().is_empty() {
            return;
        }
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn_blocking(move || {
                let _ = std::fs::remove_file(path);
            });
        } else {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Sends control messages in order without waiting.
fn post(tx: mpsc::Sender<Message>, msgs: Vec<Message>) {
    for m in msgs {
        match tx.try_send(m) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                tracing::warn!("the control channel to the host worker is full; message dropped");
                return;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => return,
        }
    }
}

fn room_msg(kind: &str, room: &str) -> Message {
    Message::new(kind, json!({ "room": room }), Vec::new())
}

fn peer_msg(kind: &str, room: &str, peer: &str) -> Message {
    Message::new(kind, json!({ "room": room, "peer": peer }), Vec::new())
}

/// Tells a peer to close; when its queue is full it is kicked instead (it closes as too slow).
fn tell_close(slot: &PeerSlot, code: u16, reason: &'static str) {
    if slot.tx.try_send(PeerOut::Close { code, reason }).is_err() {
        slot.kick.cancel();
    }
}

impl Supervisor {
    pub(super) fn new(
        account: Option<AccountId>,
        cfg: WorkerConfig,
        launcher: Arc<dyn Launcher>,
        saved: SavedFn,
        shared: Arc<Shared>,
    ) -> Arc<Self> {
        Arc::new(Self {
            account,
            cfg,
            launcher,
            saved,
            shared,
            state: Mutex::new(State {
                phase: Phase::Idle,
                generation: 0,
                control_tx: None,
                frame_tx: None,
                crashes: 0,
                retry_at: None,
                ready_since: None,
                stopping: false,
                rooms: HashMap::new(),
                pending_closed: HashMap::new(),
                dead: None,
                last_used: Instant::now(),
            }),
            start_lock: tokio::sync::Mutex::new(()),
        })
    }

    /// Whether this account's worker is usable now or soon (it is not benched for crashing).
    pub(super) fn availability(&self) -> Result<(), Unavailable> {
        let s = lock_state(&self.state);
        if s.stopping {
            return Err(Unavailable::Restarting);
        }
        let benched = s.phase == Phase::Down
            && s.crashes >= self.cfg.max_crashes
            && s.retry_at.is_some_and(|t| t > Instant::now());
        if benched {
            Err(Unavailable::CrashedTooOften)
        } else {
            Ok(())
        }
    }

    pub(super) fn is_ready(&self) -> bool {
        lock_state(&self.state).phase == Phase::Ready
    }

    pub(super) fn is_down(&self) -> bool {
        lock_state(&self.state).phase == Phase::Down
    }

    /// Whether a room is open (or opening, or closing) for exactly this note.
    pub(super) fn is_open(&self, path: &StorePath) -> bool {
        let s = lock_state(&self.state);
        s.rooms.values().any(|r| r.path == *path)
    }

    /// Whether a room is open for this note or for any note below it (if `path` is a directory).
    pub(super) fn is_open_within(&self, path: &StorePath) -> bool {
        let s = lock_state(&self.state);
        s.rooms.values().any(|r| path.contains(&r.path))
    }

    pub(super) fn room_count(&self) -> usize {
        lock_state(&self.state).rooms.len()
    }

    pub(super) fn peer_count(&self, path: &StorePath) -> usize {
        let s = lock_state(&self.state);
        s.rooms
            .values()
            .find(|r| r.path == *path)
            .map_or(0, |r| r.peers.len())
    }

    fn check(&self) -> Result<Option<(mpsc::Sender<Message>, u64)>, Unavailable> {
        let mut s = lock_state(&self.state);
        if s.stopping {
            return Err(Unavailable::Restarting);
        }
        s.last_used = Instant::now();
        match s.phase {
            Phase::Ready => match &s.control_tx {
                Some(tx) => Ok(Some((tx.clone(), s.generation))),
                None => Err(Unavailable::Restarting),
            },
            Phase::Idle => Ok(None),
            Phase::Down => match s.retry_at {
                Some(t) if t > Instant::now() => {
                    if s.crashes >= self.cfg.max_crashes {
                        Err(Unavailable::CrashedTooOften)
                    } else {
                        Err(Unavailable::Restarting)
                    }
                }
                _ => Ok(None),
            },
        }
    }

    pub(super) async fn ensure_ready(
        self: &Arc<Self>,
    ) -> Result<(mpsc::Sender<Message>, u64), Unavailable> {
        if let Some(ready) = self.check()? {
            return Ok(ready);
        }
        let _one_at_a_time = self.start_lock.lock().await;
        if let Some(ready) = self.check()? {
            return Ok(ready);
        }
        // (a few starts at a time: many accounts coming back at once must not make each other late)
        let _turn = self.shared.start_turn().await;
        self.shared.availability()?;
        self.start().await
    }

    /// Records a failed start or an exit: the delay before the next start.
    fn mark_down(&self, s: &mut State) {
        if s.ready_since
            .take()
            .is_some_and(|t| t.elapsed() >= self.cfg.stable_after)
        {
            s.crashes = 0;
        }
        s.crashes = s.crashes.saturating_add(1);
        let wait = if s.crashes >= self.cfg.max_crashes {
            self.cfg.cooldown
        } else {
            let shift = (s.crashes - 1).min(16);
            self.cfg
                .backoff_base
                .saturating_mul(1u32 << shift)
                .min(self.cfg.backoff_max)
        };
        s.retry_at = Some(Instant::now() + wait);
        s.phase = Phase::Down;
        s.control_tx = None;
        s.frame_tx = None;
        s.dead = None;
    }

    async fn start(self: &Arc<Self>) -> Result<(mpsc::Sender<Message>, u64), Unavailable> {
        let failed = |this: &Self| {
            let mut s = lock_state(&this.state);
            this.mark_down(&mut s);
            this.shared.start_failed(&this.cfg);
            Unavailable::StartFailed
        };
        let Ok(Launched {
            mut reader,
            writer,
            guard,
            confined,
        }) = self.launcher.launch(self.account).await
        else {
            tracing::error!("the host worker could not be launched");
            return Err(failed(self.as_ref()));
        };
        let hello = timeout(self.cfg.hello_timeout, async {
            match codec::read_message(&mut reader, self.cfg.max_frame).await {
                Ok(Read::Message(m)) if m.kind() == "hello" => Some(m),
                _ => None,
            }
        })
        .await
        .ok()
        .flatten();
        let Some(hello) = hello else {
            tracing::error!("the host worker did not say hello");
            return Err(failed(self.as_ref()));
        };
        let theirs = hello.number("edit_format_version");
        let matches = theirs == Some(u64::from(self.cfg.edit_format_version));
        let version = hello.str("worker_version").map(str::to_owned);
        self.shared.said_hello(version, theirs, confined, matches);
        if !matches {
            tracing::error!(
                worker = ?theirs,
                server = self.cfg.edit_format_version,
                "the host worker's edit format differs from the server's: it is not used"
            );
            return Err(Unavailable::VersionMismatch);
        }
        let (control_tx, control_rx) = mpsc::channel::<Message>(self.cfg.queue_to_worker.max(1024));
        let (frame_tx, frame_rx) = mpsc::channel::<Message>(256);
        let dead = CancellationToken::new();
        let generation = {
            let mut s = lock_state(&self.state);
            if s.stopping {
                return Err(Unavailable::Restarting);
            }
            s.dead = Some(dead.clone());
            s.last_used = Instant::now();
            s.generation += 1;
            s.phase = Phase::Ready;
            s.control_tx = Some(control_tx.clone());
            s.frame_tx = Some(frame_tx);
            s.ready_since = Some(Instant::now());
            s.retry_at = None;
            s.generation
        };
        let greeting = Message::new(
            "hello",
            json!({
                "protocol": codec::PROTOCOL_VERSION,
                "server_version": self.cfg.server_version,
            }),
            Vec::new(),
        );
        post(control_tx.clone(), vec![greeting]);
        tokio::spawn(write_loop(control_rx, frame_rx, writer, dead.clone()));
        tokio::spawn(Arc::clone(self).idle_loop(generation, dead.clone()));
        tokio::spawn(Arc::clone(self).read_loop(reader, guard, generation, dead));
        Ok((control_tx, generation))
    }

    /// Lets the worker exit once it had no room for `idle_after`. That is no crash: the next room
    /// starts a worker again.
    async fn idle_loop(self: Arc<Self>, generation: u64, dead: CancellationToken) {
        let tick = (self.cfg.idle_after / 4).max(Duration::from_millis(10));
        loop {
            tokio::select! {
                () = dead.cancelled() => return,
                () = tokio::time::sleep(tick) => {}
            }
            let tx = {
                let mut s = lock_state(&self.state);
                if s.generation != generation || s.phase != Phase::Ready || s.stopping {
                    return;
                }
                let busy = !s.rooms.is_empty() || !s.pending_closed.is_empty();
                if busy || s.last_used.elapsed() < self.cfg.idle_after {
                    continue;
                }
                s.phase = Phase::Idle;
                s.crashes = 0;
                s.ready_since = None;
                s.frame_tx = None;
                s.dead = None;
                s.control_tx.take()
            };
            if let Some(tx) = tx {
                post(tx, vec![Message::new("shutdown", json!({}), Vec::new())]);
            }
            tokio::select! {
                () = dead.cancelled() => {}
                () = tokio::time::sleep(Duration::from_secs(10)) => dead.cancel(),
            }
            return;
        }
    }

    async fn read_loop(
        self: Arc<Self>,
        mut reader: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
        guard: Box<dyn Send>,
        generation: u64,
        dead: CancellationToken,
    ) {
        let (saved_tx, mut saved_rx) = mpsc::unbounded_channel::<SavedEvent>();
        let me = Arc::clone(&self);
        tokio::spawn(async move {
            while let Some(ev) = saved_rx.recv().await {
                let (account, path) = (ev.account, ev.path.clone());
                if (me.saved)(ev).await == SavedOutcome::Refused {
                    me.refuse(generation, account, &path);
                }
            }
        });
        loop {
            let next = tokio::select! {
                n = codec::read_message(&mut reader, self.cfg.max_frame) => n,
                () = dead.cancelled() => break,
            };
            match next {
                Ok(Read::Message(m)) => {
                    if m.kind() == "bye" {
                        break;
                    }
                    self.dispatch(generation, m, &saved_tx);
                }
                Ok(Read::Dropped(why)) => {
                    tracing::warn!(?why, "a frame from the host worker was dropped");
                }
                Ok(Read::End) | Err(_) => break,
            }
        }
        dead.cancel();
        drop(guard);
        self.worker_exited(generation);
    }

    fn dispatch(&self, generation: u64, m: Message, saved: &mpsc::UnboundedSender<SavedEvent>) {
        let room = m.str("room").unwrap_or("").to_owned();
        let peer = m.str("peer").unwrap_or("").to_owned();
        match m.kind() {
            "room_opened" => self.room_opened(generation, &room),
            "frame" => self.deliver(generation, &room, &peer, m.body),
            "close_peer" => {
                let reason = m.str("reason").unwrap_or("");
                let (code, why) = if reason.contains("full") {
                    (1013, "room full")
                } else {
                    (1001, "closed by the host")
                };
                self.close_peer(generation, &room, &peer, code, why);
            }
            "saved" => {
                let found = {
                    let s = lock_state(&self.state);
                    s.rooms
                        .get(&room)
                        .map(|r| (r.account, r.path.clone(), r.backup.clone()))
                };
                let located = found.or_else(|| {
                    // (a room that was let go of already: the path names the note, but a worker
                    // is not believed about the files of any account but its own)
                    let (account, path) = locate(m.str("path")?)?;
                    if Some(account) != self.account {
                        tracing::warn!("a host worker reported a note that is not its account's");
                        return None;
                    }
                    Some((account, path, None))
                });
                if let Some((account, path, backup)) = located {
                    let size = m.number("size").unwrap_or(0);
                    let _ = saved.send(SavedEvent {
                        account,
                        path,
                        size,
                        backup,
                    });
                }
            }
            "room_closed" => self.room_closed(generation, &room),
            "error" => self.worker_error(generation, &m, &room),
            _ => {}
        }
    }

    fn room_opened(&self, generation: u64, room: &str) {
        let mut s = lock_state(&self.state);
        if s.generation != generation {
            return;
        }
        let tx = s.control_tx.clone();
        let Some(r) = s.rooms.get_mut(room) else {
            return;
        };
        if *r.state.borrow() != RoomState::Opening {
            return;
        }
        if r.peers.is_empty() {
            // Everybody gave up while it opened: close it again.
            r.state.send_replace(RoomState::Closing);
            if let Some(tx) = tx {
                post(tx, vec![room_msg("close_room", room)]);
            }
        } else {
            r.state.send_replace(RoomState::Open);
        }
    }

    fn deliver(&self, generation: u64, room: &str, peer: &str, body: Vec<u8>) {
        let s = lock_state(&self.state);
        if s.generation != generation {
            return;
        }
        let Some(slot) = s.rooms.get(room).and_then(|r| r.peers.get(peer)) else {
            return;
        };
        if slot.tx.try_send(PeerOut::Frame(body)).is_err() {
            // Too far behind: it is closed (as too slow) and the others never wait for it.
            slot.kick.cancel();
        }
    }

    fn close_peer(&self, generation: u64, room: &str, peer: &str, code: u16, why: &'static str) {
        let s = lock_state(&self.state);
        if s.generation != generation {
            return;
        }
        if let Some(slot) = s.rooms.get(room).and_then(|r| r.peers.get(peer)) {
            tell_close(slot, code, why);
        }
    }

    fn room_closed(&self, generation: u64, room: &str) {
        let mut s = lock_state(&self.state);
        if s.generation != generation {
            return;
        }
        if let Some(waiters) = s.pending_closed.remove(room) {
            for w in waiters {
                let _ = w.send(());
            }
        }
        s.last_used = Instant::now();
        if let Some(r) = s.rooms.remove(room) {
            for slot in r.peers.values() {
                tell_close(slot, 1013, "room closed");
            }
            r.state.send_replace(RoomState::Gone);
        }
    }

    fn worker_error(&self, generation: u64, m: &Message, room: &str) {
        let code = m.str("code").unwrap_or("");
        if room.is_empty() || m.str("peer").is_some_and(|p| !p.is_empty()) {
            tracing::debug!(code, "the host worker reported an error for a peer");
            return;
        }
        let mut s = lock_state(&self.state);
        if s.generation != generation {
            return;
        }
        let Some(r) = s.rooms.get(room) else {
            return;
        };
        let state = *r.state.borrow();
        if state == RoomState::Opening {
            let failure = match code {
                "bad_note" => JoinError::Note("bad_note"),
                "note_unreadable" => JoinError::Note("note_unreadable"),
                "too_many_rooms" => JoinError::Busy,
                "bad_path" | "bad_secret" => JoinError::Note("bad_note"),
                _ => JoinError::Note("open_failed"),
            };
            tracing::warn!(code, "the host worker could not open a room");
            if let Some(r) = s.rooms.remove(room) {
                r.state.send_replace(RoomState::Failed(failure));
            }
        } else if code == "room_crashed" {
            tracing::warn!("a room crashed in the host worker");
            if let Some(r) = s.rooms.remove(room) {
                for slot in r.peers.values() {
                    tell_close(slot, 1013, "room crashed");
                }
                r.state.send_replace(RoomState::Gone);
            }
        } else {
            tracing::debug!(code, "the host worker reported an error for a room");
        }
    }

    /// A write that cannot be accounted for ends its room: the peers are closed with 1008.
    fn refuse(&self, generation: u64, account: AccountId, path: &StorePath) {
        let id = room_id(account, path);
        let mut s = lock_state(&self.state);
        if s.generation != generation {
            return;
        }
        let tx = s.control_tx.clone();
        let Some(r) = s.rooms.get_mut(&id) else {
            return;
        };
        for slot in r.peers.values() {
            tell_close(slot, 1008, "quota exceeded");
        }
        if *r.state.borrow() != RoomState::Closing {
            r.state.send_replace(RoomState::Closing);
            if let Some(tx) = tx {
                let msg = Message::new(
                    "close_room",
                    json!({ "room": id, "discard": true }),
                    Vec::new(),
                );
                post(tx, vec![msg]);
            }
        }
    }

    fn worker_exited(&self, generation: u64) {
        let mut s = lock_state(&self.state);
        if s.generation != generation || s.phase != Phase::Ready {
            return;
        }
        if s.stopping {
            s.phase = Phase::Idle;
            s.control_tx = None;
            s.frame_tx = None;
            s.dead = None;
        } else {
            tracing::error!("a host worker exited; its rooms are closed");
            self.mark_down(&mut s);
        }
        for waiters in std::mem::take(&mut s.pending_closed).into_values() {
            for w in waiters {
                let _ = w.send(());
            }
        }
        for r in std::mem::take(&mut s.rooms).into_values() {
            for slot in r.peers.values() {
                tell_close(slot, 1013, "host restarting");
            }
            r.state
                .send_replace(RoomState::Failed(JoinError::Unavailable(
                    Unavailable::Restarting,
                )));
        }
    }

    /// The account is deleted: force-closes its rooms without saving them to disk, waits briefly
    /// for the worker to acknowledge `room_closed`, then ends the worker for good, so that nothing
    /// is written any more when the directory is removed.
    pub(super) async fn drop_account(&self) {
        let (tx, closed_waiters, room_ids) = {
            let mut s = lock_state(&self.state);
            s.stopping = true;
            let ids: Vec<String> = s.rooms.keys().cloned().collect();
            let mut waiters = Vec::with_capacity(ids.len());
            for id in &ids {
                if let Some(r) = s.rooms.remove(id) {
                    for slot in r.peers.values() {
                        tell_close(slot, 1008, "revoked");
                    }
                    r.state.send_replace(RoomState::Gone);
                }
                let (wtx, wrx) = tokio::sync::oneshot::channel();
                s.pending_closed.entry(id.clone()).or_default().push(wtx);
                waiters.push(wrx);
            }
            (s.control_tx.clone(), waiters, ids)
        };
        if let Some(tx) = tx {
            // (a worker that reads nothing any more must not hold up the deletion)
            let _ = timeout(Duration::from_secs(2), async {
                for id in room_ids {
                    let msg = Message::new(
                        "close_room",
                        json!({ "room": id, "discard": true }),
                        Vec::new(),
                    );
                    let _ = tx.send(msg).await;
                }
            })
            .await;
        }
        if !closed_waiters.is_empty() {
            let _ = timeout(Duration::from_secs(2), async {
                for wrx in closed_waiters {
                    let _ = wrx.await;
                }
            })
            .await;
        }
        let dead = lock_state(&self.state).dead.take();
        if let Some(dead) = dead {
            dead.cancel();
            let end = Instant::now() + Duration::from_secs(2);
            while Instant::now() < end && self.is_ready() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }

    /// Asks the worker to write every room and exit, and waits a little for it.
    pub(super) async fn shutdown(&self) {
        let tx = {
            let mut s = lock_state(&self.state);
            s.stopping = true;
            s.control_tx.clone()
        };
        let Some(tx) = tx else {
            return;
        };
        let _ = tx
            .send(Message::new("shutdown", json!({}), Vec::new()))
            .await;
        let end = Instant::now() + Duration::from_secs(10);
        while Instant::now() < end && lock_state(&self.state).phase == Phase::Ready {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Takes a place in the room of this note, opening the room on the worker if this is the first.
    /// The caller has authenticated the peer and checked its access to `req.path`.
    pub(super) async fn join(self: &Arc<Self>, req: JoinRequest) -> Result<PeerSession, JoinError> {
        let mut backup = req.backup;
        let relative = format!("{}/{}", req.account, req.path);
        if relative.len() > 1024 {
            return Err(JoinError::BadPath);
        }
        let room = room_id(req.account, &req.path);
        for _ in 0..4 {
            let (tx, generation) = self.ensure_ready().await?;
            let peer = hex(&random_bytes::<8>().map_err(|_| Unavailable::StartFailed)?);
            let (peer_tx, peer_rx) = mpsc::channel(req.queue.max(1));
            let kick = CancellationToken::new();
            let slot = PeerSlot {
                tx: peer_tx,
                kick: kick.clone(),
            };
            enum Role {
                Opener(watch::Receiver<RoomState>),
                Joiner(watch::Receiver<RoomState>),
                WaitClosed(watch::Receiver<RoomState>),
                Restarted,
            }
            let role = {
                let mut s = lock_state(&self.state);
                if s.generation != generation || s.phase != Phase::Ready || s.stopping {
                    Role::Restarted
                } else {
                    match s.rooms.get_mut(&room) {
                        None => {
                            let Some(place) = self.shared.room_place() else {
                                return Err(JoinError::Busy);
                            };
                            let (state, rx) = watch::channel(RoomState::Opening);
                            let mut peers = HashMap::new();
                            peers.insert(peer.clone(), slot);
                            s.rooms.insert(
                                room.clone(),
                                Room {
                                    account: req.account,
                                    path: req.path.clone(),
                                    state,
                                    peers,
                                    backup: backup.take(),
                                    _place: place,
                                },
                            );
                            Role::Opener(rx)
                        }
                        Some(r) => {
                            let current = *r.state.borrow();
                            if current == RoomState::Closing {
                                Role::WaitClosed(r.state.subscribe())
                            } else if r.peers.len() >= req.max_peers {
                                return Err(JoinError::RoomFull);
                            } else {
                                r.peers.insert(peer.clone(), slot);
                                Role::Joiner(r.state.subscribe())
                            }
                        }
                    }
                }
            };
            let (mut watcher, opener) = match role {
                Role::Restarted => continue,
                Role::WaitClosed(mut rx) => {
                    let waited = timeout(
                        self.cfg.open_timeout,
                        rx.wait_for(|s| matches!(s, RoomState::Gone | RoomState::Failed(_))),
                    )
                    .await;
                    if waited.is_err() {
                        self.abandon(generation, &room);
                    }
                    continue;
                }
                Role::Opener(rx) => (rx, true),
                Role::Joiner(rx) => (rx, false),
            };
            // From here on the peer is registered: dropping the session unregisters it.
            let session = PeerSession {
                host: Arc::clone(self),
                room: room.clone(),
                peer: peer.clone(),
                generation,
                rx: peer_rx,
                kick,
            };
            if opener {
                let mut header = json!({
                    "room": room,
                    "path": relative,
                    "secret": base64_url(&req.secret),
                    "create": req.create,
                    "host_name": req.host_name,
                    "host_uid": req.host_uid,
                });
                if let (Some(id), Some(obj)) = (&req.note_id, header.as_object_mut()) {
                    obj.insert("note_id".into(), json!(id));
                }
                if let (Some(max_bytes), Some(obj)) = (req.max_bytes, header.as_object_mut()) {
                    obj.insert("max_bytes".into(), json!(max_bytes));
                }
                let open = Message::new("open_room", header, Vec::new());
                if tx.send(open).await.is_err() {
                    return Err(Unavailable::Restarting.into());
                }
            }
            let state = match timeout(
                self.cfg.open_timeout,
                watcher.wait_for(|s| *s != RoomState::Opening),
            )
            .await
            {
                Ok(Ok(s)) => *s,
                Ok(Err(_)) => RoomState::Gone,
                Err(_) => {
                    self.abandon(generation, &room);
                    return Err(Unavailable::OpenTimeout.into());
                }
            };
            match state {
                RoomState::Open => {}
                RoomState::Failed(e) => return Err(e),
                RoomState::Gone | RoomState::Closing | RoomState::Opening => {
                    // The room went away while we waited (a crash, or the last peer left): again.
                    drop(session);
                    continue;
                }
            }
            if tx
                .send(peer_msg("peer_joined", &room, &peer))
                .await
                .is_err()
            {
                return Err(Unavailable::Restarting.into());
            }
            return Ok(session);
        }
        Err(Unavailable::Restarting.into())
    }

    /// Forgets a room that did not answer in time and tells the worker to drop it.
    fn abandon(&self, generation: u64, room: &str) {
        let mut s = lock_state(&self.state);
        if s.generation != generation {
            return;
        }
        let tx = s.control_tx.clone();
        if let Some(r) = s.rooms.remove(room) {
            for slot in r.peers.values() {
                tell_close(slot, 1013, "room did not open");
            }
            r.state.send_replace(RoomState::Gone);
            if let Some(tx) = tx {
                post(tx, vec![room_msg("close_room", room)]);
            }
        }
    }

    fn peer_gone(&self, generation: u64, room: &str, peer: &str) {
        let mut s = lock_state(&self.state);
        if s.generation != generation {
            return;
        }
        let tx = s.control_tx.clone();
        let Some(r) = s.rooms.get_mut(room) else {
            return;
        };
        if r.peers.remove(peer).is_none() {
            return;
        }
        let state = *r.state.borrow();
        let mut out = vec![peer_msg("peer_left", room, peer)];
        if r.peers.is_empty() && state == RoomState::Open {
            r.state.send_replace(RoomState::Closing);
            out.push(room_msg("close_room", room));
        }
        if let Some(tx) = tx
            && state != RoomState::Opening
        {
            post(tx, out);
        }
    }

    fn frame_target(
        &self,
        generation: u64,
        room: &str,
        peer: &str,
    ) -> Option<mpsc::Sender<Message>> {
        let s = lock_state(&self.state);
        if s.generation != generation {
            return None;
        }
        let r = s.rooms.get(room)?;
        if *r.state.borrow() != RoomState::Open || !r.peers.contains_key(peer) {
            return None;
        }
        s.frame_tx.clone()
    }
}

/// The note a `saved` message for a closed room names: `<account uuid>/<path>`.
fn locate(relative: &str) -> Option<(AccountId, StorePath)> {
    let (account, path) = relative.split_once('/')?;
    let account = AccountId::from_uuid(uuid::Uuid::parse_str(account).ok()?);
    Some((account, StorePath::parse(path).ok()?))
}

fn base64_url(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

async fn write_loop(
    mut control_rx: mpsc::Receiver<Message>,
    mut frame_rx: mpsc::Receiver<Message>,
    mut writer: Box<dyn tokio::io::AsyncWrite + Send + Unpin>,
    dead: CancellationToken,
) {
    loop {
        let msg = tokio::select! {
            biased;
            () = dead.cancelled() => break,
            c = control_rx.recv() => match c {
                Some(m) => m,
                None => break,
            },
            f = frame_rx.recv() => match f {
                Some(m) => m,
                None => break,
            },
        };
        if codec::write_message(&mut writer, &msg).await.is_err() {
            // The worker is gone; the reader notices and restarts.
            dead.cancel();
            break;
        }
    }
}

/// An admitted peer's place in a room. Frames go to the worker through it; dropping it leaves the
/// room (the last peer leaving closes the room on the worker, which then writes the note).
pub struct PeerSession {
    host: Arc<Supervisor>,
    room: String,
    peer: String,
    generation: u64,
    rx: mpsc::Receiver<PeerOut>,
    kick: CancellationToken,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SendError {
    /// The room or the worker is gone.
    Gone,
}

impl PeerSession {
    /// The next thing to do for this peer; None when the room is gone.
    pub async fn recv(&mut self) -> Option<PeerOut> {
        self.rx.recv().await
    }

    /// Cancelled when the peer fell too far behind and has to be closed.
    pub fn kicked(&self) -> CancellationToken {
        self.kick.clone()
    }

    /// Passes one sealed session message from this peer to the worker.
    pub async fn send(&self, body: Vec<u8>) -> Result<(), SendError> {
        let tx = self
            .host
            .frame_target(self.generation, &self.room, &self.peer)
            .ok_or(SendError::Gone)?;
        let msg = Message::new(
            "frame",
            json!({ "room": self.room, "peer": self.peer }),
            body,
        );
        tx.send(msg).await.map_err(|_| SendError::Gone)
    }
}

impl Drop for PeerSession {
    fn drop(&mut self) {
        self.host.peer_gone(self.generation, &self.room, &self.peer);
    }
}
