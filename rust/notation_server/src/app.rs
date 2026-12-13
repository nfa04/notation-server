//! Application state and the router.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::extract::{ConnectInfo, FromRequestParts};
use axum::http::request::Parts;
use axum::routing::get;
use sqlx::PgPool;

use crate::config::Config;
use crate::ratelimit::RateLimiter;
use crate::rooms::{Limits, Rooms};
use crate::routes;

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub cfg: Arc<Config>,
    pub ip_limiter: Arc<RateLimiter>,
    pub account_limiter: Arc<RateLimiter>,
    pub rooms: Arc<Rooms>,
}

impl AppState {
    pub fn new(db: PgPool, cfg: Config) -> Self {
        let limits = Limits {
            max_sockets_per_account: cfg.max_sockets_per_account,
            ..Limits::default()
        };
        Self {
            db,
            rooms: Rooms::new(limits),
            ip_limiter: Arc::new(RateLimiter::per_minute(cfg.rate_ip_per_min)),
            account_limiter: Arc::new(RateLimiter::per_minute(cfg.rate_account_per_min)),
            cfg: Arc::new(cfg),
        }
    }

    /// The same state with other room limits (tests shorten the times).
    pub fn with_room_limits(mut self, limits: Limits) -> Self {
        self.rooms = Rooms::new(limits);
        self
    }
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
            // The last entry is the one the proxy we trust added.
            if let Some(ip) = parts
                .headers
                .get("x-forwarded-for")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.rsplit(',').next())
            {
                return Ok(Self(ip.trim().to_owned()));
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
        .nest("/store", routes::store::routes());
    Router::new().nest("/api", api).with_state(state)
}
