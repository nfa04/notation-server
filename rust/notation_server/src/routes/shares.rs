//! Sharing between accounts: the people search, share keys, the shares API and the shared store routes.
//!
//! An owner shares a folder of their own store (`place`) with another account as `read` or `write`;
//! blind owners wrap the share key for the grantee's X25519 share public key (`wrapped_key`), and
//! the grantee accepts first. The files stay in the owner's store and count against the owner's
//! quota. The shared store routes (`/api/store/shared/{id}/...`) work on the owner's files below
//! `place` only: every path is relative to the place, validated as a [`StorePath`] on its own and
//! joined below the place, so it cannot leave it. A share that is pending, unknown, someone else's,
//! ended, or whose owner or grantee is disabled answers 404 without saying which; the grantee of a
//! `read` share gets 403 `share_read_only` on every change.

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::PgConnection;
use uuid::Uuid;

use crate::admin::audit;
use crate::app::{AppState, ClientIp};
use crate::auth::{Authorized, Mode, normalise_username};
use crate::db::unix_now;
use crate::error::ApiError;
use crate::ids::{AccountId, StorePath};
use crate::routes::store::{
    ShareGuard, list_entries, move_path, parse_rel_dir, parse_rel_path, read_file, remove_path,
    stamps_of, write_file,
};
use crate::storemeta::like_prefix;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/people", get(people))
        .route("/people/{username}/share-key", get(person_share_key))
        .route("/shares", get(list_owned).post(create).delete(remove_place))
        .route("/shares/incoming", get(incoming))
        .route(
            "/shares/{id}",
            axum::routing::patch(patch_role).delete(remove_one),
        )
        .route("/shares/{id}/accept", post(accept))
        .route("/store/shared/{id}/list", get(shared_list))
        .route("/store/shared/{id}/stamps", get(shared_stamps))
        .route(
            "/store/shared/{id}/file/{*path}",
            get(shared_read).put(shared_write).delete(shared_remove),
        )
        .route("/store/shared/{id}/move", post(shared_move))
}

const MAX_PEOPLE: i64 = 10;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Read,
    Write,
}

impl Role {
    fn parse(s: &str) -> Result<Self, ApiError> {
        match s {
            "read" => Ok(Self::Read),
            "write" => Ok(Self::Write),
            _ => Err(ApiError::BadRequest("bad_role")),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

/// The place as stored: no trailing slash, a valid store path, never the whole store.
fn parse_place(s: &str) -> Result<StorePath, ApiError> {
    let trimmed = s.trim_end_matches('/');
    let place = StorePath::parse(trimmed).map_err(|_| ApiError::BadRequest("bad_path"))?;
    if place.is_root() {
        return Err(ApiError::BadRequest("bad_path"));
    }
    Ok(place)
}

/// id, place, owner name, owner mode, grantee id, grantee name, role, accepted, created_at, wrapped_key
type ShareRow = (
    Uuid,
    String,
    String,
    String,
    Uuid,
    String,
    String,
    bool,
    i64,
    Option<Vec<u8>>,
);

const SHARE_SELECT: &str = "SELECT s.id, s.place, o.username, o.mode, g.id, g.username, s.role, s.accepted, s.created_at, s.wrapped_key \
     FROM shares s JOIN accounts o ON o.id = s.owner_id JOIN accounts g ON g.id = s.grantee_id";

fn share_json(r: &ShareRow) -> Value {
    let sealed = r.3 == Mode::Blind.as_str() || r.9.is_some();
    let mut v = json!({
        "id": r.0,
        "place": r.1,
        "owner": r.2,
        "grantee": { "id": r.4, "username": r.5 },
        "role": r.6,
        "accepted": r.7,
        "created_at": r.8,
        "sealed": sealed,
    });
    if let Some(wk) = &r.9 {
        v["wrapped_key"] = Value::String(URL_SAFE_NO_PAD.encode(wk));
    }
    v
}

async fn fetch_share(conn: &mut PgConnection, id: Uuid) -> Result<ShareRow, ApiError> {
    sqlx::query_as::<_, ShareRow>(&format!("{SHARE_SELECT} WHERE s.id = $1"))
        .bind(id)
        .fetch_optional(conn)
        .await?
        .ok_or(ApiError::NotFound)
}

fn parse_id(s: &str) -> Result<Uuid, ApiError> {
    Uuid::parse_str(s).map_err(|_| ApiError::NotFound)
}

fn limit_people(state: &AppState, ip: &str, account: AccountId) -> Result<(), ApiError> {
    state
        .ip_limiter
        .check(&format!("ip:{ip}"))
        .and_then(|()| state.account_limiter.check(&format!("people:{account}")))
        .map_err(|retry_after_secs| ApiError::RateLimited { retry_after_secs })
}

async fn rotate_room_key_epoch(conn: &mut PgConnection, owner: Uuid) -> Result<(), ApiError> {
    sqlx::query("UPDATE accounts SET room_key_epoch = room_key_epoch + 1 WHERE id = $1")
        .bind(owner)
        .execute(conn)
        .await?;
    Ok(())
}

// ---------------------------------------------------------------- people

#[derive(Deserialize)]
struct PeopleQuery {
    q: Option<String>,
}

async fn people(
    State(state): State<AppState>,
    ClientIp(ip): ClientIp,
    auth: Authorized,
    Query(q): Query<PeopleQuery>,
) -> Result<Json<Value>, ApiError> {
    limit_people(&state, &ip, auth.account.id)?;
    let text = q.q.unwrap_or_default().trim().to_lowercase();
    if text.chars().count() < 2 {
        return Err(ApiError::BadRequest("short_query"));
    }
    let me = auth.account.id.as_uuid();
    let rows: Vec<(Uuid, String, Option<Vec<u8>>)> = if state.settings.get().people_search {
        sqlx::query_as(
            "SELECT id, username, share_public_key FROM accounts \
             WHERE NOT disabled AND id <> $1 AND username LIKE $2 \
             ORDER BY username LIMIT $3",
        )
        .bind(me)
        .bind(like_prefix(&text))
        .bind(MAX_PEOPLE)
        .fetch_all(&state.db)
        .await?
    } else {
        sqlx::query_as(
            "SELECT id, username, share_public_key FROM accounts WHERE NOT disabled AND id <> $1 AND username = $2",
        )
        .bind(me)
        .bind(&text)
        .fetch_all(&state.db)
        .await?
    };
    let people: Vec<Value> = rows
        .into_iter()
        .map(|(id, username, share_public_key)| {
            let mut v = json!({ "id": id, "username": username });
            if let Some(pk) = share_public_key {
                v["share_public_key"] = Value::String(URL_SAFE_NO_PAD.encode(pk));
            }
            v
        })
        .collect();
    Ok(Json(json!({ "people": people })))
}

async fn person_share_key(
    State(state): State<AppState>,
    ClientIp(ip): ClientIp,
    auth: Authorized,
    Path(username): Path<String>,
) -> Result<Json<Value>, ApiError> {
    limit_people(&state, &ip, auth.account.id)?;
    let name = normalise_username(&username).ok_or(ApiError::NotFound)?;
    let row: Option<(Uuid, String, Option<Vec<u8>>)> = sqlx::query_as(
        "SELECT id, username, share_public_key FROM accounts WHERE username = $1 AND NOT disabled",
    )
    .bind(&name)
    .fetch_optional(&state.db)
    .await?;
    let (id, username, Some(pk)) = row.ok_or(ApiError::NotFound)? else {
        return Err(ApiError::NotFound);
    };
    Ok(Json(json!({
        "id": id,
        "username": username,
        "share_public_key": URL_SAFE_NO_PAD.encode(pk),
    })))
}

// ---------------------------------------------------------------- shares

#[derive(Deserialize)]
struct CreateShare {
    place: String,
    username: String,
    role: String,
    wrapped_key: Option<String>,
}

async fn create(
    State(state): State<AppState>,
    ClientIp(ip): ClientIp,
    auth: Authorized,
    Json(req): Json<CreateShare>,
) -> Result<Json<Value>, ApiError> {
    limit_people(&state, &ip, auth.account.id)?;
    let place = parse_place(&req.place)?;
    let role = Role::parse(&req.role)?;
    let wrapped_key = match req.wrapped_key.as_deref() {
        Some(s) => {
            let bytes = URL_SAFE_NO_PAD
                .decode(s)
                .map_err(|_| ApiError::BadRequest("bad_wrapped_key"))?;
            if !(64..=512).contains(&bytes.len()) {
                return Err(ApiError::BadRequest("bad_wrapped_key"));
            }
            Some(bytes)
        }
        None => None,
    };
    if auth.account.mode == Mode::Blind && wrapped_key.is_none() {
        return Err(ApiError::BadRequest("wrapped_key_required"));
    }
    let name = normalise_username(&req.username).ok_or(ApiError::NotFoundWith("no_such_person"))?;
    if name == auth.account.username {
        return Err(ApiError::BadRequest("self_share"));
    }
    let mut tx = state.db.begin().await?;
    let grantee: Option<(Uuid,)> =
        sqlx::query_as("SELECT id FROM accounts WHERE username = $1 AND NOT disabled")
            .bind(&name)
            .fetch_optional(&mut *tx)
            .await?;
    let (grantee,) = grantee.ok_or(ApiError::NotFoundWith("no_such_person"))?;
    if grantee == auth.account.id.as_uuid() {
        return Err(ApiError::BadRequest("self_share"));
    }
    let (id, inserted): (Uuid, bool) = sqlx::query_as(
        "INSERT INTO shares (id, owner_id, place, grantee_id, role, accepted, created_at, wrapped_key) \
         VALUES ($1, $2, $3, $4, $5, FALSE, $6, $7) \
         ON CONFLICT (owner_id, place, grantee_id) DO UPDATE SET \
             role = EXCLUDED.role, \
             wrapped_key = COALESCE(EXCLUDED.wrapped_key, shares.wrapped_key) \
         RETURNING id, (xmax = 0)",
    )
    .bind(Uuid::new_v4())
    .bind(auth.account.id.as_uuid())
    .bind(place.as_str())
    .bind(grantee)
    .bind(role.as_str())
    .bind(unix_now())
    .bind(wrapped_key.as_deref())
    .fetch_one(&mut *tx)
    .await?;
    let action = if inserted {
        "share.create"
    } else {
        "share.update"
    };
    audit(
        &mut tx,
        Some(auth.account.id),
        action,
        Some(&id.to_string()),
    )
    .await?;
    let row = fetch_share(&mut tx, id).await?;
    if !inserted && role != Role::Write {
        rotate_room_key_epoch(&mut tx, auth.account.id.as_uuid()).await?;
    }
    tx.commit().await?;
    if !inserted && role != Role::Write {
        // Live rooms joined through this share were write rooms: end them.
        state.revocations.share(id);
    }
    Ok(Json(share_json(&row)))
}

#[derive(Deserialize)]
struct PlaceQuery {
    place: Option<String>,
}

async fn list_owned(
    State(state): State<AppState>,
    auth: Authorized,
    Query(q): Query<PlaceQuery>,
) -> Result<Json<Value>, ApiError> {
    let me = auth.account.id.as_uuid();
    let rows: Vec<ShareRow> = match q.place {
        Some(p) => {
            let place = parse_place(&p)?;
            sqlx::query_as(&format!(
                "{SHARE_SELECT} WHERE s.owner_id = $1 AND s.place = $2 ORDER BY g.username, s.id"
            ))
            .bind(me)
            .bind(place.as_str())
            .fetch_all(&state.db)
            .await?
        }
        None => {
            sqlx::query_as(&format!(
                "{SHARE_SELECT} WHERE s.owner_id = $1 ORDER BY s.place, g.username, s.id"
            ))
            .bind(me)
            .fetch_all(&state.db)
            .await?
        }
    };
    let shares: Vec<Value> = rows.iter().map(share_json).collect();
    Ok(Json(json!({ "shares": shares })))
}

async fn incoming(
    State(state): State<AppState>,
    auth: Authorized,
) -> Result<Json<Value>, ApiError> {
    let rows: Vec<ShareRow> = sqlx::query_as(&format!(
        "{SHARE_SELECT} WHERE s.grantee_id = $1 AND NOT o.disabled ORDER BY s.created_at DESC, s.id"
    ))
    .bind(auth.account.id.as_uuid())
    .fetch_all(&state.db)
    .await?;
    let shares: Vec<Value> = rows
        .iter()
        .map(|r| {
            let mut v = share_json(r);
            let name = r.1.rsplit('/').next().unwrap_or("");
            v["name"] = Value::String(name.to_owned());
            v
        })
        .collect();
    Ok(Json(json!({ "shares": shares })))
}

#[derive(Deserialize)]
struct PatchShare {
    role: String,
}

async fn patch_role(
    State(state): State<AppState>,
    auth: Authorized,
    Path(id): Path<String>,
    Json(req): Json<PatchShare>,
) -> Result<Json<Value>, ApiError> {
    let id = parse_id(&id)?;
    let role = Role::parse(&req.role)?;
    let mut tx = state.db.begin().await?;
    let n = sqlx::query("UPDATE shares SET role = $3 WHERE id = $1 AND owner_id = $2")
        .bind(id)
        .bind(auth.account.id.as_uuid())
        .bind(role.as_str())
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if n == 0 {
        return Err(ApiError::NotFound);
    }
    audit(
        &mut tx,
        Some(auth.account.id),
        "share.update",
        Some(&id.to_string()),
    )
    .await?;
    let row = fetch_share(&mut tx, id).await?;
    if role != Role::Write {
        rotate_room_key_epoch(&mut tx, auth.account.id.as_uuid()).await?;
    }
    tx.commit().await?;
    if role != Role::Write {
        // Live rooms joined through this share were write rooms: end them.
        state.revocations.share(id);
    }
    Ok(Json(share_json(&row)))
}

/// The owner unshares, the grantee leaves; anyone else gets 404.
async fn remove_one(
    State(state): State<AppState>,
    auth: Authorized,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let id = parse_id(&id)?;
    let me = auth.account.id.as_uuid();
    let mut tx = state.db.begin().await?;
    let gone: Option<(Uuid,)> = sqlx::query_as(
        "DELETE FROM shares WHERE id = $1 AND (owner_id = $2 OR grantee_id = $2) RETURNING owner_id",
    )
    .bind(id)
    .bind(me)
    .fetch_optional(&mut *tx)
    .await?;
    let (owner,) = gone.ok_or(ApiError::NotFound)?;
    let action = if owner == me {
        "share.remove"
    } else {
        "share.leave"
    };
    audit(
        &mut tx,
        Some(auth.account.id),
        action,
        Some(&id.to_string()),
    )
    .await?;
    rotate_room_key_epoch(&mut tx, owner).await?;
    tx.commit().await?;
    state.revocations.share(id);
    Ok(StatusCode::NO_CONTENT)
}

/// The owner removes every share of one place.
async fn remove_place(
    State(state): State<AppState>,
    auth: Authorized,
    Query(q): Query<PlaceQuery>,
) -> Result<StatusCode, ApiError> {
    let place = parse_place(q.place.as_deref().ok_or(ApiError::BadRequest("bad_path"))?)?;
    let mut tx = state.db.begin().await?;
    let gone: Vec<(Uuid,)> =
        sqlx::query_as("DELETE FROM shares WHERE owner_id = $1 AND place = $2 RETURNING id")
            .bind(auth.account.id.as_uuid())
            .bind(place.as_str())
            .fetch_all(&mut *tx)
            .await?;
    for (id,) in &gone {
        audit(
            &mut tx,
            Some(auth.account.id),
            "share.remove",
            Some(&id.to_string()),
        )
        .await?;
    }
    if !gone.is_empty() {
        rotate_room_key_epoch(&mut tx, auth.account.id.as_uuid()).await?;
    }
    tx.commit().await?;
    for (id,) in gone {
        state.revocations.share(id);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn accept(
    State(state): State<AppState>,
    auth: Authorized,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let id = parse_id(&id)?;
    let mut tx = state.db.begin().await?;
    let row: Option<(bool,)> = sqlx::query_as(
        "SELECT s.accepted FROM shares s JOIN accounts o ON o.id = s.owner_id \
         WHERE s.id = $1 AND s.grantee_id = $2 AND NOT o.disabled FOR UPDATE OF s",
    )
    .bind(id)
    .bind(auth.account.id.as_uuid())
    .fetch_optional(&mut *tx)
    .await?;
    let (accepted,) = row.ok_or(ApiError::NotFound)?;
    if !accepted {
        sqlx::query("UPDATE shares SET accepted = TRUE WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        audit(
            &mut tx,
            Some(auth.account.id),
            "share.accept",
            Some(&id.to_string()),
        )
        .await?;
    }
    let row = fetch_share(&mut tx, id).await?;
    tx.commit().await?;
    Ok(Json(share_json(&row)))
}

// ---------------------------------------------------------------- the shared store

/// What an accepted share gives the grantee: the owner, the place and whether writing is allowed.
pub(crate) struct Resolved {
    pub(crate) owner: AccountId,
    pub(crate) owner_mode: Mode,
    pub(crate) owner_username: String,
    pub(crate) place: StorePath,
    pub(crate) write: bool,
    pub(crate) guard: ShareGuard,
}

/// Finds the share for the calling account (the grantee), or 404 when it is unknown, someone
/// else's, pending, or either account is disabled.
pub(crate) async fn resolve(
    state: &AppState,
    auth: &Authorized,
    id: &str,
) -> Result<Resolved, ApiError> {
    let id = parse_id(id)?;
    let me = auth.account.id.as_uuid();
    let row: Option<(Uuid, String, String, String, String)> = sqlx::query_as(
        "SELECT s.owner_id, o.mode, o.username, s.place, s.role FROM shares s \
         JOIN accounts o ON o.id = s.owner_id JOIN accounts g ON g.id = s.grantee_id \
         WHERE s.id = $1 AND s.grantee_id = $2 AND s.accepted AND NOT o.disabled AND NOT g.disabled",
    )
    .bind(id)
    .bind(me)
    .fetch_optional(&state.db)
    .await?;
    let (owner, owner_mode, owner_username, place, role) = row.ok_or(ApiError::NotFound)?;
    // A stored place that is not a valid path cannot happen; treat it as an error, not a path.
    let place = StorePath::parse(&place).map_err(|_| ApiError::Internal)?;
    Ok(Resolved {
        owner: AccountId::from_uuid(owner),
        owner_mode: Mode::parse(&owner_mode).ok_or(ApiError::Internal)?,
        owner_username,
        place,
        write: Role::parse(&role).map_err(|_| ApiError::Internal)? == Role::Write,
        guard: ShareGuard {
            share: id,
            grantee: me,
        },
    })
}

impl Resolved {
    pub(crate) fn writable(&self) -> Result<(), ApiError> {
        if self.write {
            Ok(())
        } else {
            Err(ApiError::Forbidden("share_read_only"))
        }
    }

    /// `rel` (as the client wrote it) below the place.
    fn dir(&self, rel: &str) -> Result<StorePath, ApiError> {
        let rel = parse_rel_dir(rel)?;
        self.place
            .under(&rel)
            .map_err(|_| ApiError::BadRequest("bad_path"))
    }

    pub(crate) fn file(&self, rel: &str) -> Result<StorePath, ApiError> {
        let rel = parse_rel_path(rel)?;
        self.place
            .under(&rel)
            .map_err(|_| ApiError::BadRequest("bad_path"))
    }
}

#[derive(Deserialize)]
struct DirQuery {
    dir: Option<String>,
}

async fn shared_list(
    State(state): State<AppState>,
    auth: Authorized,
    Path(id): Path<String>,
    Query(q): Query<DirQuery>,
) -> Result<Json<Value>, ApiError> {
    let r = resolve(&state, &auth, &id).await?;
    let rel = q.dir.unwrap_or_default();
    let dir = r.dir(&rel)?;
    let entries = list_entries(&state, r.owner, &dir).await?;
    let shown = parse_rel_dir(&rel)?;
    Ok(Json(json!({ "dir": shown.as_str(), "entries": entries })))
}

async fn shared_stamps(
    State(state): State<AppState>,
    auth: Authorized,
    Path(id): Path<String>,
    Query(q): Query<DirQuery>,
) -> Result<Json<Value>, ApiError> {
    let r = resolve(&state, &auth, &id).await?;
    let dir = r.dir(q.dir.as_deref().unwrap_or(""))?;
    stamps_of(&state, r.owner, &dir).await
}

async fn shared_read(
    State(state): State<AppState>,
    auth: Authorized,
    Path((id, p)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let r = resolve(&state, &auth, &id).await?;
    let path = r.file(&p)?;
    read_file(&state, r.owner, &path, &headers).await
}

async fn shared_write(
    State(state): State<AppState>,
    auth: Authorized,
    Path((id, p)): Path<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    let r = resolve(&state, &auth, &id).await?;
    r.writable()?;
    let path = r.file(&p)?;
    write_file(&state, r.owner, &path, &headers, body, Some(r.guard)).await
}

async fn shared_remove(
    State(state): State<AppState>,
    auth: Authorized,
    Path((id, p)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let r = resolve(&state, &auth, &id).await?;
    r.writable()?;
    let path = r.file(&p)?;
    remove_path(&state, r.owner, &path, &headers, Some(r.guard)).await
}

#[derive(Deserialize)]
struct MoveRequest {
    from: String,
    to: String,
}

async fn shared_move(
    State(state): State<AppState>,
    auth: Authorized,
    Path(id): Path<String>,
    Json(req): Json<MoveRequest>,
) -> Result<StatusCode, ApiError> {
    let r = resolve(&state, &auth, &id).await?;
    r.writable()?;
    let from = r.file(&req.from)?;
    let to = r.file(&req.to)?;
    move_path(&state, r.owner, &from, &to, Some(r.guard)).await
}
