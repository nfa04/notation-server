//! The admin API under `/api/admin`: users, invites, settings, stats and the audit log. Every
//! handler takes [`AdminAuthorized`] first, so a request without a token is 401 and one from an
//! ordinary account is 403 `forbidden` before anything else is looked at. Every change writes a
//! line to the audit log in the same transaction (see `admin::audit`).

use std::collections::HashMap;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{delete, get};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::EDIT_FORMAT_VERSION;
use crate::admin::{self, AccountPatch, SettingsPatch};
use crate::app::AppState;
use crate::auth::{AdminAuthorized, normalise_username};
use crate::error::ApiError;
use crate::settings::Registration;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/users", get(list_users))
        .route(
            "/users/{id}",
            get(get_user).patch(patch_user).delete(delete_user),
        )
        .route("/users/{id}/devices/{device_id}", delete(revoke_device))
        .route("/invites", get(list_invites).post(create_invite))
        .route("/invites/{id}", delete(delete_invite))
        .route("/stats", get(stats))
        .route("/settings", get(get_settings).put(put_settings))
        .route("/audit", get(audit_log))
}

async fn list_users(
    State(state): State<AppState>,
    _admin: AdminAuthorized,
) -> Result<Json<Value>, ApiError> {
    let users = admin::list_users(&state.db).await?;
    Ok(Json(json!({ "users": users })))
}

#[derive(Serialize)]
struct UserDetail {
    #[serde(flatten)]
    user: admin::UserRow,
    file_count: i64,
    devices: Vec<admin::DeviceRow>,
}

async fn user_detail(state: &AppState, id: Uuid) -> Result<UserDetail, ApiError> {
    let user = admin::get_user(&state.db, id)
        .await?
        .ok_or(ApiError::NotFound)?;
    Ok(UserDetail {
        file_count: admin::file_count(&state.db, id).await?,
        devices: admin::devices_of(&state.db, id).await?,
        user,
    })
}

async fn get_user(
    State(state): State<AppState>,
    _admin: AdminAuthorized,
    Path(id): Path<Uuid>,
) -> Result<Json<UserDetail>, ApiError> {
    Ok(Json(user_detail(&state, id).await?))
}

#[derive(Deserialize)]
struct PatchUser {
    quota_bytes: Option<i64>,
    disabled: Option<bool>,
    is_admin: Option<bool>,
    /// Only accepted when it is the mode the account already has.
    mode: Option<String>,
}

async fn patch_user(
    State(state): State<AppState>,
    AdminAuthorized(me): AdminAuthorized,
    Path(id): Path<Uuid>,
    Json(req): Json<PatchUser>,
) -> Result<Json<UserDetail>, ApiError> {
    let current = admin::get_user(&state.db, id)
        .await?
        .ok_or(ApiError::NotFound)?;
    // Converting blind <-> transparent would need the keybag sealed again by the owner's client.
    if req.mode.as_deref().is_some_and(|m| m != current.mode) {
        return Err(ApiError::Conflict("mode_fixed"));
    }
    let patch = AccountPatch {
        quota_bytes: req.quota_bytes,
        disabled: req.disabled,
        is_admin: req.is_admin,
    };
    if patch.quota_bytes.is_none() && patch.disabled.is_none() && patch.is_admin.is_none() {
        return Err(ApiError::BadRequest("empty_patch"));
    }
    if !admin::change_account(&state.db, Some(me.account.id), id, patch).await? {
        return Err(ApiError::NotFound);
    }
    if req.disabled == Some(true) {
        state.revocations.account(id);
    }
    Ok(Json(user_detail(&state, id).await?))
}

async fn revoke_device(
    State(state): State<AppState>,
    AdminAuthorized(me): AdminAuthorized,
    Path((id, device_id)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode, ApiError> {
    let mut tx = state.db.begin().await?;
    if !super::account::revoke(&mut tx, id, device_id).await? {
        return Err(ApiError::NotFound);
    }
    admin::audit(
        &mut tx,
        Some(me.account.id),
        "device.revoke",
        Some(&device_id.to_string()),
    )
    .await?;
    tx.commit().await?;
    state.revocations.device(device_id);
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_user(
    State(state): State<AppState>,
    AdminAuthorized(me): AdminAuthorized,
    Path(id): Path<Uuid>,
    Query(q): Query<HashMap<String, String>>,
) -> Result<Json<Value>, ApiError> {
    let store = state.cfg.store_dir();
    admin::delete_account_rows(
        &state.db,
        me.account.id,
        id,
        q.get("confirm").map(String::as_str),
    )
    .await?;
    state.revocations.account(id);
    let account = crate::ids::AccountId::from_uuid(id);
    state.workers.drop_account_rooms(account).await;
    state.blind_rooms.drop_account_rooms(account).await;
    let done = admin::remove_account_files(&store, id).await;
    Ok(Json(
        json!({ "deleted": true, "files_removed": done.files_removed }),
    ))
}

#[derive(Deserialize)]
struct NewInvite {
    username: Option<String>,
    #[serde(default)]
    grants_admin: bool,
    ttl_days: Option<i64>,
}

const DEFAULT_TTL_DAYS: i64 = 7;
const MAX_TTL_DAYS: i64 = 365;

async fn create_invite(
    State(state): State<AppState>,
    AdminAuthorized(me): AdminAuthorized,
    Json(req): Json<NewInvite>,
) -> Result<impl IntoResponse, ApiError> {
    let bound = match req.username.as_deref() {
        Some(name) => Some(normalise_username(name).ok_or(ApiError::BadRequest("bad_username"))?),
        None => None,
    };
    let days = req.ttl_days.unwrap_or(DEFAULT_TTL_DAYS);
    if !(1..=MAX_TTL_DAYS).contains(&days) {
        return Err(ApiError::BadRequest("bad_ttl"));
    }
    let mut tx = state.db.begin().await?;
    let (id, token) = admin::insert_invite(
        &mut tx,
        days * 86_400,
        req.grants_admin,
        bound.as_deref(),
        Some(me.account.id),
    )
    .await?;
    admin::audit(
        &mut tx,
        Some(me.account.id),
        "invite.create",
        Some(&id.to_string()),
    )
    .await?;
    let expires_at: (i64,) = sqlx::query_as("SELECT expires_at FROM invites WHERE id = $1")
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    // The token is shown this once; it must not be cached anywhere on the way.
    let no_store = [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))];
    Ok((
        StatusCode::CREATED,
        no_store,
        Json(json!({
            "id": id,
            "invite": token.expose(),
            "username": bound,
            "grants_admin": req.grants_admin,
            "expires_at": expires_at.0,
        })),
    ))
}

async fn list_invites(
    State(state): State<AppState>,
    _admin: AdminAuthorized,
) -> Result<Json<Value>, ApiError> {
    let invites = admin::list_invites(&state.db).await?;
    Ok(Json(json!({ "invites": invites })))
}

async fn delete_invite(
    State(state): State<AppState>,
    AdminAuthorized(me): AdminAuthorized,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let mut tx = state.db.begin().await?;
    if !admin::delete_invite(&mut tx, Some(me.account.id), id).await? {
        return Err(ApiError::NotFound);
    }
    tx.commit().await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn stats(
    State(state): State<AppState>,
    _admin: AdminAuthorized,
) -> Result<Json<Value>, ApiError> {
    let (users, total_bytes) = admin::totals(&state.db).await?;
    let w = state.workers.status();
    let shares = admin::share_count(&state.db).await?;
    Ok(Json(json!({
        "shares": shares,
        "version": env!("CARGO_PKG_VERSION"),
        "edit_format_version": EDIT_FORMAT_VERSION,
        "uptime_secs": state.started.elapsed().as_secs(),
        "users": users,
        "total_bytes": total_bytes,
        "live_rooms": state.rooms.live.room_count(),
        "sync_rooms": state.rooms.sync.room_count(),
        "transparent_rooms": state.workers.room_count(),
        "blind_rooms": state.blind_rooms.room_count(),
        "blind_fallback": state.fallback_reason(),
        "worker": {
            "state": w.state,
            "usable": w.usable,
            "benched": w.benched,
            "version": w.worker_version,
            "edit_format_version": w.edit_format_version,
            "reason": w.reason,
            "processes": w.processes,
            "confined": w.confined,
        },
    })))
}

fn settings_json(s: crate::settings::Settings) -> Value {
    json!({
        "registration": s.registration.as_str(),
        "default_quota_bytes": s.default_quota_bytes,
        "people_search": s.people_search,
    })
}

async fn get_settings(State(state): State<AppState>, _admin: AdminAuthorized) -> Json<Value> {
    Json(settings_json(state.settings.get()))
}

#[derive(Deserialize)]
struct PutSettings {
    registration: Option<String>,
    default_quota_bytes: Option<i64>,
    people_search: Option<bool>,
}

/// Changes the settings that are named (the others stay); answers all of them.
async fn put_settings(
    State(state): State<AppState>,
    AdminAuthorized(me): AdminAuthorized,
    Json(req): Json<PutSettings>,
) -> Result<Json<Value>, ApiError> {
    let registration = match req.registration.as_deref() {
        Some(r) => Some(Registration::parse(r).ok_or(ApiError::BadRequest("bad_registration"))?),
        None => None,
    };
    if registration.is_none() && req.default_quota_bytes.is_none() && req.people_search.is_none() {
        return Err(ApiError::BadRequest("empty_patch"));
    }
    let patch = SettingsPatch {
        registration,
        default_quota_bytes: req.default_quota_bytes,
        people_search: req.people_search,
    };
    let now =
        admin::update_settings(&state.db, state.settings.get(), Some(me.account.id), patch).await?;
    state.settings.set(now);
    Ok(Json(settings_json(now)))
}

async fn audit_log(
    State(state): State<AppState>,
    _admin: AdminAuthorized,
    Query(q): Query<HashMap<String, String>>,
) -> Result<Json<Value>, ApiError> {
    let limit = match q.get("limit") {
        Some(v) => v
            .parse::<i64>()
            .ok()
            .filter(|n| *n >= 1)
            .ok_or(ApiError::BadRequest("bad_limit"))?,
        None => 100,
    };
    let lines = admin::audit_lines(&state.db, limit).await?;
    Ok(Json(json!({ "entries": lines })))
}
