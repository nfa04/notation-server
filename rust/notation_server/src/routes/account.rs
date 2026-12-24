//! Registration, login, logout, devices and the keybag.

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use sqlx::PgConnection;
use uuid::Uuid;

use crate::app::{AppState, ClientIp};
use crate::auth::{
    AuthKey, Authorized, Mode, NewAccount, clean_device_name, insert_account, insert_device,
    normalise_username,
};
use crate::db::unix_now;
use crate::error::ApiError;
use crate::ids::InviteToken;
use crate::settings::Registration;

const MAX_KEYBAG_BYTES: usize = 64 * 1024;

/// used_at, expires_at, grants_admin, bound username
type InviteRow = (Option<i64>, i64, bool, Option<String>);
/// id, salt, hash, mode, is_admin, disabled
type LoginRow = (Uuid, Vec<u8>, Vec<u8>, String, bool, bool);

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/auth/register", post(register))
        .route("/auth/login", post(login))
        .route("/auth/logout", post(logout))
        .route("/keybag", get(get_keybag).put(put_keybag))
        .route("/account/password", post(change_password))
        .route("/account/share-key", get(get_share_key).put(put_share_key))
        .route("/devices", get(list_devices))
        .route("/devices/{id}", delete(revoke_device))
}

fn limit(state: &AppState, ip: &str, username: &str) -> Result<(), ApiError> {
    state
        .ip_limiter
        .check(&format!("ip:{ip}"))
        .and_then(|()| state.account_limiter.check(&format!("user:{username}")))
        .map_err(|retry_after_secs| ApiError::RateLimited { retry_after_secs })
}

pub fn decode_keybag(s: &str) -> Result<Vec<u8>, ApiError> {
    let raw = URL_SAFE_NO_PAD
        .decode(s)
        .map_err(|_| ApiError::BadRequest("bad_keybag"))?;
    if raw.len() > MAX_KEYBAG_BYTES {
        return Err(ApiError::BadRequest("keybag_too_large"));
    }
    Ok(raw)
}

/// Validates and decodes a URL-safe base64 X25519 share public key (must be 32 bytes).
pub fn decode_share_public_key(s: &str) -> Result<Vec<u8>, ApiError> {
    let raw = URL_SAFE_NO_PAD
        .decode(s)
        .map_err(|_| ApiError::BadRequest("bad_share_key"))?;
    if raw.len() != 32 {
        return Err(ApiError::BadRequest("bad_share_key"));
    }
    Ok(raw)
}

#[derive(Serialize)]
struct SessionResponse {
    device_token: String,
    device_id: Uuid,
    account_id: Uuid,
    username: String,
    mode: Mode,
    is_admin: bool,
}

#[derive(Deserialize)]
struct RegisterRequest {
    invite: String,
    username: String,
    auth_key: String,
    mode: Mode,
    keybag: String,
    device_name: Option<String>,
    share_public_key: Option<String>,
}

async fn register(
    State(state): State<AppState>,
    ClientIp(ip): ClientIp,
    Json(req): Json<RegisterRequest>,
) -> Result<Json<SessionResponse>, ApiError> {
    let username = normalise_username(&req.username).ok_or(ApiError::BadRequest("bad_username"))?;
    limit(&state, &ip, &username)?;
    let settings = state.settings.get();
    if settings.registration == Registration::Closed {
        return Err(ApiError::Forbidden("registration_closed"));
    }
    let key = AuthKey::parse(&req.auth_key).ok_or(ApiError::BadRequest("bad_auth_key"))?;
    let keybag = decode_keybag(&req.keybag)?;
    let share_public_key = req
        .share_public_key
        .as_deref()
        .map(decode_share_public_key)
        .transpose()?;
    let invite = InviteToken::parse(&req.invite).ok_or(ApiError::Forbidden("invalid_invite"))?;
    let device_name = clean_device_name(req.device_name.as_deref());

    let mut tx = state.db.begin().await?;
    let row: Option<InviteRow> = sqlx::query_as(
        "SELECT used_at, expires_at, grants_admin, username FROM invites \
         WHERE token_hash = $1 FOR UPDATE",
    )
    .bind(invite.hash().as_bytes())
    .fetch_optional(&mut *tx)
    .await?;
    let (used_at, expires_at, grants_admin, bound) =
        row.ok_or(ApiError::Forbidden("invalid_invite"))?;
    if used_at.is_some()
        || expires_at <= unix_now()
        || bound.as_deref().is_some_and(|b| b != username)
    {
        return Err(ApiError::Forbidden("invalid_invite"));
    }
    let quota = settings.default_quota_bytes;
    let account = insert_account(
        &mut tx,
        &NewAccount {
            username: &username,
            key: &key,
            mode: req.mode,
            is_admin: grants_admin,
            quota_bytes: quota,
            keybag: &keybag,
            keybag_version: 1,
            share_public_key: share_public_key.as_deref(),
        },
    )
    .await?;
    sqlx::query("UPDATE invites SET used_by = $2, used_at = $3 WHERE token_hash = $1")
        .bind(invite.hash().as_bytes())
        .bind(account.as_uuid())
        .bind(unix_now())
        .execute(&mut *tx)
        .await?;
    let (device, token) = insert_device(&mut tx, account, &device_name).await?;
    tx.commit().await?;
    Ok(Json(SessionResponse {
        device_token: token.expose().to_owned(),
        device_id: device.as_uuid(),
        account_id: account.as_uuid(),
        username,
        mode: req.mode,
        is_admin: grants_admin,
    }))
}

#[derive(Deserialize)]
struct LoginRequest {
    username: String,
    auth_key: String,
    device_name: Option<String>,
}

async fn login(
    State(state): State<AppState>,
    ClientIp(ip): ClientIp,
    Json(req): Json<LoginRequest>,
) -> Result<Json<SessionResponse>, ApiError> {
    let Some(username) = normalise_username(&req.username) else {
        state
            .ip_limiter
            .check(&format!("ip:{ip}"))
            .map_err(|retry_after_secs| ApiError::RateLimited { retry_after_secs })?;
        return Err(ApiError::InvalidCredentials);
    };
    limit(&state, &ip, &username)?;
    let key = AuthKey::parse(&req.auth_key).ok_or(ApiError::BadRequest("bad_auth_key"))?;
    let row: Option<LoginRow> = sqlx::query_as(
        "SELECT id, auth_salt, auth_hash, mode, is_admin, disabled FROM accounts WHERE username = $1",
    )
    .bind(&username)
    .fetch_optional(&state.db)
    .await?;
    // An unknown name costs the same work as a wrong key.
    let (salt, hash) = row.as_ref().map_or((vec![0u8; 16], vec![0u8; 32]), |r| {
        (r.1.clone(), r.2.clone())
    });
    let good = key.verify(&salt, &hash);
    let (id, _, _, mode, is_admin, disabled) = row.ok_or(ApiError::InvalidCredentials)?;
    if !good || disabled {
        return Err(ApiError::InvalidCredentials);
    }
    let mode = Mode::parse(&mode).ok_or(ApiError::Internal)?;
    let mut conn = state.db.acquire().await?;
    let (device, token) = insert_device(
        &mut conn,
        crate::ids::AccountId::from_uuid(id),
        &clean_device_name(req.device_name.as_deref()),
    )
    .await?;
    Ok(Json(SessionResponse {
        device_token: token.expose().to_owned(),
        device_id: device.as_uuid(),
        account_id: id,
        username,
        mode,
        is_admin,
    }))
}

pub(crate) async fn revoke(
    conn: &mut PgConnection,
    account: Uuid,
    device: Uuid,
) -> Result<bool, sqlx::Error> {
    let n = sqlx::query(
        "UPDATE devices SET revoked_at = $3 WHERE id = $1 AND account_id = $2 AND revoked_at IS NULL",
    )
    .bind(device)
    .bind(account)
    .bind(unix_now())
    .execute(conn)
    .await?
    .rows_affected();
    Ok(n > 0)
}

async fn logout(State(state): State<AppState>, auth: Authorized) -> Result<StatusCode, ApiError> {
    let mut conn = state.db.acquire().await?;
    revoke(
        &mut conn,
        auth.account.id.as_uuid(),
        auth.device_id.as_uuid(),
    )
    .await?;
    state.revocations.device(auth.device_id.as_uuid());
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Serialize)]
struct DeviceView {
    id: Uuid,
    name: String,
    created_at: i64,
    last_seen: Option<i64>,
    current: bool,
}

async fn list_devices(
    State(state): State<AppState>,
    auth: Authorized,
) -> Result<Json<serde_json::Value>, ApiError> {
    let rows: Vec<(Uuid, String, i64, Option<i64>)> = sqlx::query_as(
        "SELECT id, name, created_at, last_seen FROM devices \
         WHERE account_id = $1 AND revoked_at IS NULL ORDER BY created_at, id",
    )
    .bind(auth.account.id.as_uuid())
    .fetch_all(&state.db)
    .await?;
    let devices: Vec<DeviceView> = rows
        .into_iter()
        .map(|(id, name, created_at, last_seen)| DeviceView {
            current: id == auth.device_id.as_uuid(),
            id,
            name,
            created_at,
            last_seen,
        })
        .collect();
    Ok(Json(serde_json::json!({ "devices": devices })))
}

async fn revoke_device(
    State(state): State<AppState>,
    auth: Authorized,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let mut conn = state.db.acquire().await?;
    if revoke(&mut conn, auth.account.id.as_uuid(), id).await? {
        state.revocations.device(id);
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound)
    }
}

#[derive(Serialize, Deserialize)]
struct KeybagBody {
    keybag: String,
    version: i64,
}

async fn get_keybag(
    State(state): State<AppState>,
    auth: Authorized,
) -> Result<Json<KeybagBody>, ApiError> {
    let row: Option<(Vec<u8>, i64)> =
        sqlx::query_as("SELECT bytes, version FROM keybags WHERE account_id = $1")
            .bind(auth.account.id.as_uuid())
            .fetch_optional(&state.db)
            .await?;
    let (bytes, version) = row.ok_or(ApiError::NotFound)?;
    Ok(Json(KeybagBody {
        keybag: URL_SAFE_NO_PAD.encode(bytes),
        version,
    }))
}

#[derive(Deserialize)]
struct PutKeybag {
    keybag: String,
    base_version: i64,
}

/// Replaces the keybag if `base_version` is still the stored version; answers with the new version.
async fn put_keybag(
    State(state): State<AppState>,
    auth: Authorized,
    Json(req): Json<PutKeybag>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let bytes = decode_keybag(&req.keybag)?;
    let row: Option<(i64,)> = sqlx::query_as(
        "UPDATE keybags SET bytes = $2, version = version + 1 \
         WHERE account_id = $1 AND version = $3 RETURNING version",
    )
    .bind(auth.account.id.as_uuid())
    .bind(bytes)
    .bind(req.base_version)
    .fetch_optional(&state.db)
    .await?;
    let (version,) = row.ok_or(ApiError::PreconditionFailed)?;
    Ok(Json(serde_json::json!({ "version": version })))
}

#[derive(Serialize, Deserialize)]
struct ShareKeyBody {
    share_public_key: String,
}

async fn get_share_key(
    State(state): State<AppState>,
    auth: Authorized,
) -> Result<Json<ShareKeyBody>, ApiError> {
    let row: Option<(Option<Vec<u8>>,)> =
        sqlx::query_as("SELECT share_public_key FROM accounts WHERE id = $1")
            .bind(auth.account.id.as_uuid())
            .fetch_optional(&state.db)
            .await?;
    let bytes = row.and_then(|(b,)| b).ok_or(ApiError::NotFound)?;
    Ok(Json(ShareKeyBody {
        share_public_key: URL_SAFE_NO_PAD.encode(bytes),
    }))
}

async fn put_share_key(
    State(state): State<AppState>,
    auth: Authorized,
    Json(req): Json<ShareKeyBody>,
) -> Result<StatusCode, ApiError> {
    let bytes = decode_share_public_key(&req.share_public_key)?;
    sqlx::query("UPDATE accounts SET share_public_key = $2 WHERE id = $1")
        .bind(auth.account.id.as_uuid())
        .bind(bytes)
        .execute(&state.db)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

fn default_true() -> bool {
    true
}

#[derive(Deserialize)]
struct ChangePassword {
    old_auth_key: String,
    new_auth_key: String,
    /// The keybag wrapped again under the new password (opaque to the server).
    keybag: String,
    /// When given, the change is refused (412) unless this is still the stored keybag version.
    base_version: Option<i64>,
    /// Revoke every other device of the account and close their sockets (default: yes).
    #[serde(default = "default_true")]
    revoke_other_devices: bool,
}

/// `POST /api/account/password`: proves the old auth key, then swaps the auth key hash (under a new
/// salt) and the keybag in one transaction. Rate limited like login. The calling device stays
/// signed in; the others are revoked unless `revoke_other_devices` is false.
async fn change_password(
    State(state): State<AppState>,
    ClientIp(ip): ClientIp,
    auth: Authorized,
    Json(req): Json<ChangePassword>,
) -> Result<Json<serde_json::Value>, ApiError> {
    limit(&state, &ip, &auth.account.username)?;
    let old = AuthKey::parse(&req.old_auth_key).ok_or(ApiError::BadRequest("bad_auth_key"))?;
    let new = AuthKey::parse(&req.new_auth_key).ok_or(ApiError::BadRequest("bad_auth_key"))?;
    let keybag = decode_keybag(&req.keybag)?;
    let account = auth.account.id.as_uuid();

    let mut tx = state.db.begin().await?;
    let row: Option<(Vec<u8>, Vec<u8>)> =
        sqlx::query_as("SELECT auth_salt, auth_hash FROM accounts WHERE id = $1 FOR UPDATE")
            .bind(account)
            .fetch_optional(&mut *tx)
            .await?;
    let (salt, hash) = row.ok_or(ApiError::Unauthorized)?;
    if !old.verify(&salt, &hash) {
        return Err(ApiError::InvalidCredentials);
    }
    let new_salt = crate::ids::random_bytes::<16>()?;
    let new_hash = new.hash_with(&new_salt)?;
    sqlx::query("UPDATE accounts SET auth_salt = $2, auth_hash = $3 WHERE id = $1")
        .bind(account)
        .bind(new_salt.as_slice())
        .bind(new_hash)
        .execute(&mut *tx)
        .await?;
    let version: Option<(i64,)> = sqlx::query_as(
        "UPDATE keybags SET bytes = $2, version = version + 1 \
         WHERE account_id = $1 AND ($3::bigint IS NULL OR version = $3) RETURNING version",
    )
    .bind(account)
    .bind(keybag)
    .bind(req.base_version)
    .fetch_optional(&mut *tx)
    .await?;
    let (version,) = version.ok_or(ApiError::PreconditionFailed)?;
    let revoked: Vec<(Uuid,)> = if req.revoke_other_devices {
        sqlx::query_as(
            "UPDATE devices SET revoked_at = $3 \
             WHERE account_id = $1 AND id <> $2 AND revoked_at IS NULL RETURNING id",
        )
        .bind(account)
        .bind(auth.device_id.as_uuid())
        .bind(unix_now())
        .fetch_all(&mut *tx)
        .await?
    } else {
        Vec::new()
    };
    tx.commit().await?;
    for (device,) in &revoked {
        state.revocations.device(*device);
    }
    Ok(Json(serde_json::json!({
        "version": version,
        "revoked_devices": revoked.len(),
    })))
}
