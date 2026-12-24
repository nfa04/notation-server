//! Application state and the router.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use axum::Router;
use axum::extract::{ConnectInfo, FromRequestParts};
use axum::http::request::Parts;
use axum::routing::get;
use sqlx::PgPool;

use crate::blind::BlindRooms;
use crate::config::Config;
use crate::ratelimit::RateLimiter;
use crate::revocation::Revocations;
use crate::rooms::hub::AccountSockets;
use crate::rooms::{Limits, Rooms};
use crate::routes;
use crate::settings::{Settings, SettingsCell};
use crate::worker::meta::record_saved;
use crate::worker::{
    BoxFuture, Launcher, ProcessLauncher, SavedFn, ServerSecret, WorkerConfig, Workers,
};

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub cfg: Arc<Config>,
    pub ip_limiter: Arc<RateLimiter>,
    pub account_limiter: Arc<RateLimiter>,
    pub rooms: Arc<Rooms>,
    pub blind_rooms: Arc<BlindRooms>,
    /// The host worker and the transparent rooms it hosts.
    pub workers: Arc<Workers>,
    /// Set when a transparent room fell back to blind mode (e.g. worker version mismatch).
    pub blind_fallback: Arc<Mutex<Option<&'static str>>>,
    /// The secret the live-room secrets are derived from; None until `serve` (or a test) sets it,
    /// and then transparent rooms answer 503.
    pub server_secret: Option<Arc<ServerSecret>>,
    /// Runtime settings (registration, default quota); `load_settings` reads the stored ones.
    pub settings: Arc<SettingsCell>,
    /// Closes open WebSockets of accounts and devices that were just revoked.
    pub revocations: Arc<Revocations>,
    /// Caps concurrent store uploads per account.
    pub upload_slots: Arc<AccountSockets>,
    /// When this process started (for the admin stats).
    pub started: Instant,
}

impl AppState {
    pub fn new(db: PgPool, cfg: Config) -> Self {
        let limits = Limits {
            max_sockets_per_account: cfg.max_sockets_per_account,
            ..Limits::default()
        };
        let workers = default_workers(&db, &cfg);
        let blind_rooms = BlindRooms::new(
            db.clone(),
            cfg.blind_rooms_dir(),
            cfg.tmp_dir(),
            cfg.max_file_bytes,
            limits.clone(),
        );
        Self {
            db,
            rooms: Rooms::new(limits),
            blind_rooms,
            workers,
            blind_fallback: Arc::new(Mutex::new(None)),
            server_secret: None,
            settings: Arc::new(SettingsCell::new(Settings::defaults(&cfg))),
            revocations: Arc::new(Revocations::new()),
            upload_slots: AccountSockets::new(4),
            started: Instant::now(),
            ip_limiter: Arc::new(RateLimiter::per_minute(cfg.rate_ip_per_min)),
            account_limiter: Arc::new(RateLimiter::per_minute(cfg.rate_account_per_min)),
            cfg: Arc::new(cfg),
        }
    }

    pub fn record_fallback(&self, reason: &'static str) {
        let mut guard = self
            .blind_fallback
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = Some(reason);
    }

    pub fn fallback_reason(&self) -> Option<&'static str> {
        *self
            .blind_fallback
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub fn with_server_secret(mut self, secret: ServerSecret) -> Self {
        self.server_secret = Some(Arc::new(secret));
        self
    }

    /// Reads the stored settings into memory (at start; until then the defaults apply).
    pub async fn load_settings(&self) -> Result<(), crate::error::ApiError> {
        let stored = crate::settings::load(&self.db, &self.cfg).await?;
        self.settings.set(stored);
        Ok(())
    }

    /// The same state with another worker supervisor (tests use a fake worker).
    pub fn with_workers(mut self, workers: Arc<Workers>) -> Self {
        self.workers = workers;
        self
    }

    /// Whether transparent rooms can be offered (`transparent_rooms` in `/api/info`).
    pub fn transparent_rooms_usable(&self) -> bool {
        self.server_secret.is_some() && self.workers.usable()
    }

    /// The same state with other room limits (tests shorten the times).
    pub fn with_room_limits(mut self, limits: Limits) -> Self {
        self.blind_rooms = BlindRooms::new(
            self.db.clone(),
            self.cfg.blind_rooms_dir(),
            self.cfg.tmp_dir(),
            self.cfg.max_file_bytes,
            limits.clone(),
        );
        self.rooms = Rooms::new(limits);
        self
    }
}

/// The supervisor of `HOST_WORKER_BIN` (or one that is never usable when it is not set).
fn default_workers(db: &PgPool, cfg: &Config) -> Arc<Workers> {
    let launcher = cfg.host_worker_bin.as_ref().and_then(|bin| {
        if bin.is_file() {
            let launcher = ProcessLauncher {
                bin: bin.clone(),
                root: cfg.store_dir(),
                max_rooms: cfg.host_worker_max_rooms,
                require_sandbox: cfg.host_worker_require_sandbox,
            };
            Some(Arc::new(launcher) as Arc<dyn Launcher>)
        } else {
            tracing::warn!("HOST_WORKER_BIN is set but is not a file: no transparent rooms");
            None
        }
    });
    let pool = db.clone();
    let shared = Arc::new(cfg.clone());
    let saved: SavedFn = Arc::new(move |ev| -> BoxFuture<'static, _> {
        let (pool, cfg) = (pool.clone(), Arc::clone(&shared));
        Box::pin(async move { record_saved(&pool, &cfg, &ev).await })
    });
    let worker_cfg = WorkerConfig {
        max_rooms: cfg.host_worker_max_rooms as usize,
        ..WorkerConfig::default()
    };
    Workers::new(worker_cfg, launcher, saved)
}

/// The address of the client, for rate limiting only (kept in memory, never logged or stored).
pub struct ClientIp(pub String);

impl FromRequestParts<AppState> for ClientIp {
    type Rejection = Infallible;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        if state.cfg.trust_proxy {
            // The last entry of the last header is the one the proxy we trust added.
            if let Some(ip) = parts
                .headers
                .get_all("x-forwarded-for")
                .into_iter()
                .next_back()
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.rsplit(',').next())
                .map(str::trim)
                .and_then(|s| s.parse::<std::net::IpAddr>().ok())
            {
                return Ok(Self(ip.to_string()));
            }
        }
        let ip = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map_or_else(|| "unknown".to_owned(), |c| c.0.ip().to_string());
        Ok(Self(ip))
    }
}

pub fn router(state: AppState) -> Router {
    let api = Router::new()
        .route("/info", get(routes::info::info))
        .route("/health", get(routes::info::health))
        .merge(routes::account::routes())
        .merge(routes::rooms::routes())
        .nest("/admin", routes::admin::routes())
        .nest("/store", routes::store::routes())
        .merge(routes::shares::routes())
        .fallback(api_not_found);
    let app = Router::new().nest("/api", api);
    // The web app answers everything that is not `/api` (never shadowing it).
    let app = match &state.cfg.web_dir {
        Some(dir) => app.fallback_service(crate::web::web_router(dir)),
        None => app,
    };
    app.with_state(state)
}

/// An unknown path under `/api` is a JSON 404, never the web app's index page.
async fn api_not_found() -> crate::error::ApiError {
    crate::error::ApiError::NotFound
}
