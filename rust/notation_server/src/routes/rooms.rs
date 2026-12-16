//! `GET /api/sync/{room}` and `GET /api/live/{room}`: WebSocket upgrades for members only.
//!
//! The device token comes either in the `Authorization: Bearer <token>` header (apps, tools) or,
//! for browsers, which cannot set headers on a WebSocket, as a subprotocol:
//! `Sec-WebSocket-Protocol: notation-token.<token>`. The server echoes that subprotocol back. A
//! `?token=` query is deliberately not accepted: URLs end up in proxy logs and browser history.

use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::extract::{Path, Query, State};
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, HeaderValue};
use axum::response::Response;
use axum::routing::get;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::app::AppState;
use crate::auth::{Authorized, Mode, authorize_token};
use crate::blind::ws::run_blind_peer;
use crate::error::ApiError;
use crate::ids::StorePath;
use crate::rooms::valid_room;
use crate::rooms::ws::{Kind, open};
use crate::routes::store::check_shape;
use crate::storemeta::{fetch_file, quota_left};
use crate::worker::ws::run_peer;
use crate::worker::{JoinError, JoinRequest, Unavailable};

type Upgrade = WebSocketUpgradeRejection;

/// The subprotocol prefix a browser puts the token behind.
pub const TOKEN_PROTOCOL_PREFIX: &str = "notation-token.";

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/sync/{room}", get(sync))
        .route("/live/{room}", get(live))
        .route("/room/{*path}", get(room))
        .route("/blind-room/{*path}", get(blind_room))
        .route("/room-invite", get(invite))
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

#[derive(Deserialize)]
struct RoomQuery {
    /// `1`: make the note (empty) if there is none yet.
    create: Option<String>,
    /// The note's id, given when it is made.
    note_id: Option<String>,
}

fn unavailable(u: Unavailable) -> ApiError {
    ApiError::HostUnavailable(u.message())
}

fn join_error(e: JoinError) -> ApiError {
    match e {
        JoinError::Unavailable(u) => unavailable(u),
        JoinError::RoomFull | JoinError::Busy => ApiError::RateLimited {
            retry_after_secs: 5,
        },
        JoinError::Note(code) => ApiError::Unprocessable(code),
        JoinError::BadPath => ApiError::BadRequest("bad_path"),
    }
}

/// What both transparent-room endpoints check first: the account is transparent, the path is a
/// store path, the server has a room secret and the worker is usable.
fn admit_note(state: &AppState, who: &Authorized, raw: &str) -> Result<StorePath, ApiError> {
    if who.account.mode != Mode::Transparent {
        return Err(ApiError::Conflict("blind_account"));
    }
    let path = StorePath::parse(raw).map_err(|_| ApiError::BadRequest("bad_path"))?;
    if state.server_secret.is_none() {
        return Err(unavailable(Unavailable::NoServerSecret));
    }
    state.workers.availability().map_err(unavailable)?;
    Ok(path)
}

fn secret_of(state: &AppState, who: &Authorized, path: &StorePath) -> Result<[u8; 32], ApiError> {
    let server = state
        .server_secret
        .as_ref()
        .ok_or_else(|| unavailable(Unavailable::NoServerSecret))?;
    server.room_secret(who.account.id, path)
}

/// `GET /api/room/{path}` (WebSocket): the live room of the note at `path` in the caller's own
/// store. Only the owner's devices are admitted (sharing between accounts is a later phase).
async fn room(
    State(state): State<AppState>,
    Path(raw): Path<String>,
    Query(q): Query<RoomQuery>,
    headers: HeaderMap,
    ws: Result<WebSocketUpgrade, Upgrade>,
) -> Result<Response, ApiError> {
    let Ok(ws) = ws else {
        return Err(ApiError::NotFound);
    };
    let (token, protocol) = find_token(&headers, &ws).ok_or(ApiError::Unauthorized)?;
    let who = authorize_token(&state, &token).await?;
    let path = admit_note(&state, &who, &raw)?;
    let create = matches!(q.create.as_deref(), Some("1" | "true"));
    let note_id = match q.note_id {
        Some(id) if !valid_id(&id) => return Err(ApiError::BadRequest("bad_note_id")),
        other => other,
    };
    let account = who.account.id.as_uuid();
    {
        let mut conn = state.db.acquire().await?;
        let exists = fetch_file(&mut conn, account, path.as_str())
            .await?
            .is_some();
        if !exists {
            if !create {
                return Err(ApiError::NotFound);
            }
            check_shape(&mut conn, account, &path).await?;
        }
    }
    if quota_left(&state.db, account)
        .await?
        .is_none_or(|left| left <= 0)
    {
        return Err(ApiError::QuotaExceeded);
    }
    let secret = secret_of(&state, &who, &path)?;
    let limits = state.rooms.limits.clone();
    let busy = || ApiError::RateLimited {
        retry_after_secs: 5,
    };
    let permit = state
        .rooms
        .sockets
        .acquire(who.account.id)
        .map_err(|_| busy())?;
    let request = JoinRequest {
        account: who.account.id,
        path,
        secret,
        create,
        note_id,
        host_name: who.account.username.clone(),
        host_uid: format!("server:{}", who.account.id),
        max_peers: limits.max_peers,
        queue: limits.room_queue,
    };
    let session = state.workers.join(request).await.map_err(join_error)?;
    let max = limits.room_frame_bytes.saturating_mul(4);
    let ws = ws.max_message_size(max).max_frame_size(max);
    let ws = match protocol {
        Some(p) if HeaderValue::from_str(&p).is_ok() => ws.protocols([p]),
        _ => ws,
    };
    Ok(ws.on_upgrade(move |socket| run_peer(socket, session, permit, limits)))
}

/// `GET /api/blind-room/{path}` (WebSocket): the blind-mode sequencing relay for `path` in the
/// caller's own account. Used by blind accounts and by transparent accounts when the host worker
/// falls back to blind mode.
async fn blind_room(
    State(state): State<AppState>,
    Path(raw): Path<String>,
    headers: HeaderMap,
    ws: Result<WebSocketUpgrade, Upgrade>,
) -> Result<Response, ApiError> {
    let Ok(ws) = ws else {
        return Err(ApiError::NotFound);
    };
    let (token, protocol) = find_token(&headers, &ws).ok_or(ApiError::Unauthorized)?;
    let who = authorize_token(&state, &token).await?;
    let path = StorePath::parse(&raw).map_err(|_| ApiError::BadRequest("bad_path"))?;
    let limits = state.rooms.limits.clone();
    let busy = || ApiError::RateLimited {
        retry_after_secs: 5,
    };
    let permit = state
        .rooms
        .sockets
        .acquire(who.account.id)
        .map_err(|_| busy())?;
    let max = usize::try_from(state.blind_rooms.max_file_bytes())
        .unwrap_or(usize::MAX)
        .saturating_add(crate::blind::codec::MAX_HEADER_BYTES);
    let ws = ws.max_message_size(max).max_frame_size(max);
    let ws = match protocol {
        Some(p) if HeaderValue::from_str(&p).is_ok() => ws.protocols([p]),
        _ => ws,
    };
    let blind_rooms = Arc::clone(&state.blind_rooms);
    let account = who.account.id;
    Ok(ws.on_upgrade(move |socket| {
        run_blind_peer(socket, blind_rooms, account, path, permit, limits)
    }))
}

/// A note id or any other id the worker takes: `[A-Za-z0-9._:-]{1,128}`.
fn valid_id(s: &str) -> bool {
    (1..=128).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

#[derive(Deserialize)]
struct InviteQuery {
    path: String,
    edit_format: Option<u32>,
}

/// `GET /api/room-invite?path=`: what a device of the owner needs to join the live room of a note.
async fn invite(
    State(state): State<AppState>,
    who: Authorized,
    Query(q): Query<InviteQuery>,
) -> Result<Json<Value>, ApiError> {
    let path = StorePath::parse(&q.path).map_err(|_| ApiError::BadRequest("bad_path"))?;
    if who.account.mode == Mode::Blind {
        return Ok(Json(json!({
            "mode": "blind",
            "path": path.as_str(),
            "room_path": format!("/api/blind-room/{}", encode_path(path.as_str())),
            "frames": "binary",
            "token_subprotocol_prefix": TOKEN_PROTOCOL_PREFIX,
        })));
    }

    {
        let mut conn = state.db.acquire().await?;
        let row = fetch_file(&mut conn, who.account.id.as_uuid(), path.as_str()).await?;
        if row.is_none() {
            return Err(ApiError::NotFound);
        }
    }

    let secret = secret_of(&state, &who, &path)?;
    let client_mismatch = q
        .edit_format
        .is_some_and(|v| v != crate::EDIT_FORMAT_VERSION);
    let worker_err = state.workers.availability().err();
    if !client_mismatch && worker_err.is_none() {
        return Ok(Json(json!({
            "mode": "transparent",
            "path": path.as_str(),
            "secret": URL_SAFE_NO_PAD.encode(secret),
            "room_path": format!("/api/room/{}", encode_path(path.as_str())),
            "frames": "binary",
            "token_subprotocol_prefix": TOKEN_PROTOCOL_PREFIX,
        })));
    }

    let reason = if client_mismatch || matches!(worker_err, Some(Unavailable::VersionMismatch)) {
        "version_mismatch"
    } else {
        "worker_unavailable"
    };
    state.record_fallback(reason);
    tracing::warn!(
        reason = reason,
        "transparent room falling back to blind mode"
    );
    Ok(Json(json!({
        "mode": "blind",
        "fallback": true,
        "fallback_reason": reason,
        "path": path.as_str(),
        "secret": URL_SAFE_NO_PAD.encode(secret),
        "room_path": format!("/api/blind-room/{}", encode_path(path.as_str())),
        "frames": "binary",
        "token_subprotocol_prefix": TOKEN_PROTOCOL_PREFIX,
    })))
}

/// Percent-encodes each segment of a store path (the `/` between segments stays).
fn encode_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for b in path.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'/') {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_are_percent_encoded_per_byte() {
        assert_eq!(encode_path("a/b c.uninote"), "a/b%20c.uninote");
        assert_eq!(encode_path("ü/#?"), "%C3%BC/%23%3F");
        assert_eq!(encode_path("x-y_z.~/q"), "x-y_z.~/q");
    }

    #[test]
    fn ids_follow_the_workers_grammar() {
        assert!(valid_id("abc.DEF_1:2-3"));
        assert!(!valid_id(""));
        assert!(!valid_id("a b"));
        assert!(!valid_id(&"a".repeat(129)));
    }
}
