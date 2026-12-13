//! `GET /api/sync/{room}` and `GET /api/live/{room}`: WebSocket upgrades for members only.
//!
//! The device token comes either in the `Authorization: Bearer <token>` header (apps, tools) or,
//! for browsers, which cannot set headers on a WebSocket, as a subprotocol:
//! `Sec-WebSocket-Protocol: notation-token.<token>`. The server echoes that subprotocol back. A
//! `?token=` query is deliberately not accepted: URLs end up in proxy logs and browser history.

use axum::Router;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::http::header::AUTHORIZATION;
use axum::response::Response;
use axum::routing::get;

use crate::app::AppState;
use crate::auth::authorize_token;
use crate::error::ApiError;
use crate::rooms::valid_room;
use crate::rooms::ws::{Kind, open};

type Upgrade = WebSocketUpgradeRejection;

/// The subprotocol prefix a browser puts the token behind.
pub const TOKEN_PROTOCOL_PREFIX: &str = "notation-token.";

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/sync/{room}", get(sync))
        .route("/live/{room}", get(live))
}

async fn sync(
    state: State<AppState>,
    room: Path<String>,
    headers: HeaderMap,
    ws: Result<WebSocketUpgrade, Upgrade>,
) -> Result<Response, ApiError> {
    connect(Kind::Sync, state, room, headers, ws).await
}

async fn live(
    state: State<AppState>,
    room: Path<String>,
    headers: HeaderMap,
    ws: Result<WebSocketUpgrade, Upgrade>,
) -> Result<Response, ApiError> {
    connect(Kind::Live, state, room, headers, ws).await
}

async fn connect(
    kind: Kind,
    State(state): State<AppState>,
    Path(room): Path<String>,
    headers: HeaderMap,
    ws: Result<WebSocketUpgrade, Upgrade>,
) -> Result<Response, ApiError> {
    // Anything that is not a WebSocket upgrade to a room name of 32 hex digits is a 404.
    let Ok(ws) = ws else {
        return Err(ApiError::NotFound);
    };
    if !valid_room(&room) {
        return Err(ApiError::NotFound);
    }
    let (token, protocol) = find_token(&headers, &ws).ok_or(ApiError::Unauthorized)?;
    let who = authorize_token(&state, &token).await?;
    Ok(open(
        &state.rooms,
        kind,
        ws,
        &room,
        who.account.id,
        protocol,
    ))
}

/// The token of the request and, when it came as a subprotocol, that subprotocol (to echo).
fn find_token(headers: &HeaderMap, ws: &WebSocketUpgrade) -> Option<(String, Option<String>)> {
    if let Some(header) = headers.get(AUTHORIZATION) {
        let raw = header.to_str().ok()?.strip_prefix("Bearer ")?;
        return Some((raw.to_owned(), None));
    }
    ws.requested_protocols().find_map(|p| {
        let p = p.to_str().ok()?;
        let token = p.strip_prefix(TOKEN_PROTOCOL_PREFIX)?;
        Some((token.to_owned(), Some(p.to_owned())))
    })
}
