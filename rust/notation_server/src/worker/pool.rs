//! The host workers of all accounts: one process for each account that has a room open.
//!
//! A worker takes in what guests send and reads the note files, so it is the part of the server
//! that a crafted note or message would try to take over. With a process for each account, confined
//! to that account's directory (see [`super::sandbox`]), such a worker has neither the files nor the
//! open notes of anybody else, and one that crashes takes only its own account's rooms with it.
//!
//! What concerns the worker program itself is kept for all accounts together ([`Shared`]): whether
//! its version fits, whether it starts at all, and how many rooms may be open.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};
use tokio::task::JoinSet;

use super::host::{
    JoinError, JoinRequest, PeerSession, SavedFn, Supervisor, Unavailable, WorkerConfig,
};
use super::launch::Launcher;
use crate::ids::{AccountId, StorePath};

/// Workers that may be starting at the same time.
const STARTS_AT_ONCE: usize = 2;

#[derive(Default)]
struct Program {
    /// The worker's edit format differs: never used (until the server restarts).
    refused: bool,
    /// Starts in a row that did not come to a `hello`, of any account.
    failed_starts: u32,
    retry_at: Option<Instant>,
    /// What a worker said in its last `hello`.
    version: Option<String>,
    edit_format: Option<u64>,
    confined: Option<bool>,
}

/// What the supervisors of all accounts share.
pub(super) struct Shared {
    program: Mutex<Program>,
    starts: Semaphore,
    rooms: Arc<Semaphore>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Shared {
    fn new(max_rooms: usize) -> Arc<Self> {
        Arc::new(Self {
            program: Mutex::new(Program::default()),
            starts: Semaphore::new(STARTS_AT_ONCE),
            rooms: Arc::new(Semaphore::new(max_rooms.min(Semaphore::MAX_PERMITS))),
        })
    }

    /// Whether the worker program can be used at all.
    pub(super) fn availability(&self) -> Result<(), Unavailable> {
        let p = lock(&self.program);
        if p.refused {
            Err(Unavailable::VersionMismatch)
        } else if p.retry_at.is_some_and(|t| t > Instant::now()) {
            Err(Unavailable::CrashedTooOften)
        } else {
            Ok(())
        }
    }

    pub(super) async fn start_turn(&self) -> Option<SemaphorePermit<'_>> {
        self.starts.acquire().await.ok()
    }

    /// A place for one more room, or None when the server has as many open as it may.
    pub(super) fn room_place(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.rooms).try_acquire_owned().ok()
    }

    /// A worker did not come up. That is not the account's doing (it was sent nothing yet), so
    /// after too many in a row no account's worker is started for a while.
    pub(super) fn start_failed(&self, cfg: &WorkerConfig) {
        let mut p = lock(&self.program);
        p.failed_starts = p.failed_starts.saturating_add(1);
        if p.failed_starts >= cfg.max_crashes {
            p.retry_at = Some(Instant::now() + cfg.cooldown);
        }
    }

    pub(super) fn said_hello(
        &self,
        version: Option<String>,
        edit_format: Option<u64>,
        confined: bool,
        matches: bool,
    ) {
        let mut p = lock(&self.program);
        p.version = version;
        p.edit_format = edit_format;
        p.confined = Some(confined);
        p.failed_starts = 0;
        p.retry_at = None;
        p.refused = !matches;
    }
}

/// What the admin API shows of the workers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerStatus {
    /// `not_configured`, `idle`, `ready`, `down` or `refused`.
    pub state: &'static str,
    pub usable: bool,
    /// Failed to start too often and waiting before the next try.
    pub benched: bool,
    pub worker_version: Option<String>,
    pub edit_format_version: Option<u64>,
    /// Why no room can be offered, when none can.
    pub reason: Option<&'static str>,
    /// Worker processes running now (one for each account with a room open or just closed).
    pub processes: usize,
    /// Whether the kernel holds a worker to its account's files; None until one was started.
    pub confined: Option<bool>,
}

struct Accounts {
    workers: HashMap<AccountId, Arc<Supervisor>>,
    stopping: bool,
}

pub struct Workers {
    cfg: WorkerConfig,
    launcher: Option<Arc<dyn Launcher>>,
    saved: SavedFn,
    shared: Arc<Shared>,
    accounts: Mutex<Accounts>,
}

impl Workers {
    /// Starts workers with `launcher`; None means no worker is configured.
    pub fn new(
        cfg: WorkerConfig,
        launcher: Option<Arc<dyn Launcher>>,
        saved: SavedFn,
    ) -> Arc<Self> {
        let shared = Shared::new(cfg.max_rooms);
        Arc::new(Self {
            cfg,
            launcher,
            saved,
            shared,
            accounts: Mutex::new(Accounts {
                workers: HashMap::new(),
                stopping: false,
            }),
        })
    }

    fn supervisor(
        &self,
        account: Option<AccountId>,
        launcher: &Arc<dyn Launcher>,
    ) -> Arc<Supervisor> {
        Supervisor::new(
            account,
            self.cfg.clone(),
            Arc::clone(launcher),
            Arc::clone(&self.saved),
            Arc::clone(&self.shared),
        )
    }

    fn of(&self, account: AccountId) -> Option<Arc<Supervisor>> {
        lock(&self.accounts).workers.get(&account).cloned()
    }

    fn all(&self) -> Vec<Arc<Supervisor>> {
        lock(&self.accounts).workers.values().cloned().collect()
    }

    /// Whether rooms can be offered on this server now or soon: a worker is configured, fits this
    /// version and does start. (This is what `/api/info` advertises.)
    pub fn availability(&self) -> Result<(), Unavailable> {
        if self.launcher.is_none() {
            return Err(Unavailable::NotConfigured);
        }
        if lock(&self.accounts).stopping {
            return Err(Unavailable::Restarting);
        }
        self.shared.availability()
    }

    /// The same for the rooms of one account, whose own worker may be benched for crashing.
    pub fn availability_for(&self, account: AccountId) -> Result<(), Unavailable> {
        self.availability()?;
        self.of(account).map_or(Ok(()), |s| s.availability())
    }

    pub fn usable(&self) -> bool {
        self.availability().is_ok()
    }

    /// A snapshot for the admin API.
    pub fn status(&self) -> WorkerStatus {
        let availability = self.availability();
        let all = self.all();
        let processes = all.iter().filter(|s| s.is_ready()).count();
        let state = match availability {
            Err(Unavailable::NotConfigured) => "not_configured",
            Err(Unavailable::VersionMismatch) => "refused",
            Err(_) => "down",
            Ok(()) if processes > 0 => "ready",
            Ok(()) if all.iter().any(|s| s.is_down()) => "down",
            Ok(()) => "idle",
        };
        let p = lock(&self.shared.program);
        WorkerStatus {
            state,
            usable: availability.is_ok(),
            benched: availability == Err(Unavailable::CrashedTooOften),
            worker_version: p.version.clone(),
            edit_format_version: p.edit_format,
            reason: availability.err().map(Unavailable::message),
            processes,
            confined: p.confined,
        }
    }

    /// Starts a worker that belongs to no account (and may read no notes) and lets it exit again,
    /// so that its version, and whether it can be confined, are known before the first room.
    pub async fn warm_up(&self) {
        if let Err(e) = self.availability() {
            tracing::warn!(reason = ?e, "the host worker is not usable");
            return;
        }
        let Some(launcher) = &self.launcher else {
            return;
        };
        let probe = self.supervisor(None, launcher);
        if let Err(e) = probe.ensure_ready().await {
            tracing::warn!(reason = ?e, "the host worker is not usable");
        }
        probe.shutdown().await;
    }

    /// Whether a room is open (or opening, or closing) for exactly this note.
    pub fn is_open(&self, account: AccountId, path: &StorePath) -> bool {
        self.of(account).is_some_and(|s| s.is_open(path))
    }

    /// Whether a room is open for this note or for any note below it (if `path` is a directory).
    pub fn is_open_within(&self, account: AccountId, path: &StorePath) -> bool {
        self.of(account).is_some_and(|s| s.is_open_within(path))
    }

    pub fn room_count(&self) -> usize {
        self.all().iter().map(|s| s.room_count()).sum()
    }

    pub fn peer_count(&self, account: AccountId, path: &StorePath) -> usize {
        self.of(account).map_or(0, |s| s.peer_count(path))
    }

    /// Takes a place in the room of this note, opening the room on the account's worker if this is
    /// the first. The caller has authenticated the peer and checked its access to `req.path`.
    pub async fn join(&self, req: JoinRequest) -> Result<PeerSession, JoinError> {
        self.availability()?;
        let Some(launcher) = &self.launcher else {
            return Err(Unavailable::NotConfigured.into());
        };
        // (no worker is started for a room there is no place for)
        if self.shared.rooms.available_permits() == 0 && !self.is_open(req.account, &req.path) {
            return Err(JoinError::Busy);
        }
        let supervisor = {
            let mut a = lock(&self.accounts);
            if a.stopping {
                return Err(Unavailable::Restarting.into());
            }
            let made = a
                .workers
                .entry(req.account)
                .or_insert_with(|| self.supervisor(Some(req.account), launcher));
            Arc::clone(made)
        };
        supervisor.join(req).await
    }

    /// Ends the rooms and the worker of a deleted account without saving anything.
    pub async fn drop_account_rooms(&self, account: AccountId) {
        let gone = lock(&self.accounts).workers.remove(&account);
        if let Some(s) = gone {
            s.drop_account().await;
        }
    }

    /// Asks every worker to write its rooms and exit, and waits a little for them.
    pub async fn shutdown(&self) {
        lock(&self.accounts).stopping = true;
        let mut ending = JoinSet::new();
        for s in self.all() {
            ending.spawn(async move { s.shutdown().await });
        }
        while ending.join_next().await.is_some() {}
    }
}
