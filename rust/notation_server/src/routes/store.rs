//! The file store API (`/api/store/...`), following the app's `CloudFolder` contract: list, read,
//! write, delete, move and stamps, with conditional writes and removals (`If-Match`).
//!
//! Every handler takes [`Authorized`] and works only on `auth.account.id`: there is no way to name
//! another account's data. Contents live on disk, metadata in PostgreSQL; each change that
//! touches both runs in a transaction that holds a lock on the account row, which also makes the
//! quota check exact.

use std::path::PathBuf;

use axum::Json;
use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use http_body_util::BodyExt;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;
use tokio::fs;
use tokio_util::io::ReaderStream;
use uuid::Uuid;

use crate::app::AppState;
use crate::auth::Authorized;
use crate::db::unix_now;
use crate::error::ApiError;
use crate::fsstore::{AtomicWriter, dest_path, existing_path, prune_empty_parents, remove_entry};
use crate::ids::AccountId;
use crate::ids::StorePath;
use crate::storemeta::{content_etag, fetch_below, fetch_file, like_prefix, summarize};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/list", get(list))
        .route("/stamps", get(stamps))
        .route("/file/{*path}", get(read).put(write).delete(remove))
        .route("/move", post(rename))
}

fn account_root(state: &AppState, owner: AccountId) -> PathBuf {
    state.cfg.store_dir().join(owner.to_string())
}

/// Names the share a change is made through (the shared store routes): the change is refused
/// (404) when, once the owner's account is locked, the share is no longer accepted, no longer
/// writable, or either account is disabled. Ending a share therefore stops writes that were
/// already on their way.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ShareGuard {
    pub share: Uuid,
    pub grantee: Uuid,
}

impl ShareGuard {
    async fn check(&self, conn: &mut PgConnection) -> Result<(), ApiError> {
        let live: Option<(i32,)> = sqlx::query_as(
            "SELECT 1 FROM shares s \
             JOIN accounts o ON o.id = s.owner_id JOIN accounts g ON g.id = s.grantee_id \
             WHERE s.id = $1 AND s.grantee_id = $2 AND s.accepted AND s.role = 'write' \
               AND NOT o.disabled AND NOT g.disabled",
        )
        .bind(self.share)
        .bind(self.grantee)
        .fetch_optional(conn)
        .await?;
        live.map(|_| ()).ok_or(ApiError::NotFound)
    }
}

async fn check_guard(conn: &mut PgConnection, guard: Option<ShareGuard>) -> Result<(), ApiError> {
    match guard {
        Some(g) => g.check(conn).await,
        None => Ok(()),
    }
}

fn parse_path(s: &str) -> Result<StorePath, ApiError> {
    StorePath::parse(s).map_err(|_| ApiError::BadRequest("bad_path"))
}

fn parse_dir(s: &str) -> Result<StorePath, ApiError> {
    StorePath::parse_dir(s).map_err(|_| ApiError::BadRequest("bad_path"))
}

fn quoted(etag: &str) -> String {
    format!("\"{etag}\"")
}

fn etag_header(etag: &str) -> Result<HeaderValue, ApiError> {
    HeaderValue::from_str(&quoted(etag)).map_err(|_| ApiError::Internal)
}

enum Precondition {
    None,
    /// `If-Match: "<etag>"`: only when the entry still has this ETag.
    Match(String),
    /// `If-Match: *`: only when the entry exists.
    Exists,
    /// `If-None-Match: *`: only when there is no entry.
    Absent,
}

fn precondition(headers: &HeaderMap) -> Precondition {
    let text = |name| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
    };
    if let Some(v) = text(header::IF_MATCH) {
        if v == "*" {
            return Precondition::Exists;
        }
        let v = v.strip_prefix("W/").unwrap_or(v);
        return Precondition::Match(v.trim_matches('"').to_owned());
    }
    if text(header::IF_NONE_MATCH) == Some("*") {
        return Precondition::Absent;
    }
    Precondition::None
}

impl Precondition {
    fn holds(&self, current: Option<&str>) -> bool {
        match self {
            Self::None => true,
            Self::Match(want) => current == Some(want.as_str()),
            Self::Exists => current.is_some(),
            Self::Absent => current.is_none(),
        }
    }
}

/// Locks the account row for the rest of the transaction and returns its quota.
async fn lock_account(conn: &mut PgConnection, id: Uuid) -> Result<i64, ApiError> {
    let row: Option<(i64,)> =
        sqlx::query_as("SELECT quota_bytes FROM accounts WHERE id = $1 FOR UPDATE")
            .bind(id)
            .fetch_optional(conn)
            .await?;
    row.map(|r| r.0).ok_or(ApiError::Unauthorized)
}

/// Fails with a conflict when a directory on the way to `path` is a file, or `path` is a directory.
pub(crate) async fn check_shape(
    conn: &mut PgConnection,
    account: Uuid,
    path: &StorePath,
) -> Result<(), ApiError> {
    let anc = path.ancestors();
    if !anc.is_empty() {
        let hit: Option<(i32,)> =
            sqlx::query_as("SELECT 1 FROM files WHERE account_id = $1 AND path = ANY($2) LIMIT 1")
                .bind(account)
                .bind(anc)
                .fetch_optional(&mut *conn)
                .await?;
        if hit.is_some() {
            return Err(ApiError::Conflict("path_is_file"));
        }
    }
    let below: Option<(i32,)> =
        sqlx::query_as("SELECT 1 FROM files WHERE account_id = $1 AND path LIKE $2 LIMIT 1")
            .bind(account)
            .bind(like_prefix(&path.prefix()))
            .fetch_optional(&mut *conn)
            .await?;
    if below.is_some() {
        return Err(ApiError::Conflict("path_is_directory"));
    }
    Ok(())
}

#[derive(Deserialize)]
struct DirQuery {
    dir: Option<String>,
}

async fn list(
    State(state): State<AppState>,
    auth: Authorized,
    Query(q): Query<DirQuery>,
) -> Result<Json<Value>, ApiError> {
    let dir = parse_dir(q.dir.as_deref().unwrap_or(""))?;
    let entries = list_entries(&state, auth.account.id, &dir).await?;
    Ok(Json(json!({ "dir": dir.as_str(), "entries": entries })))
}

pub(crate) fn parse_rel_dir(s: &str) -> Result<StorePath, ApiError> {
    parse_dir(s)
}

pub(crate) fn parse_rel_path(s: &str) -> Result<StorePath, ApiError> {
    parse_path(s)
}

/// The entries directly in `dir` of `owner`'s store.
pub(crate) async fn list_entries(
    state: &AppState,
    owner: AccountId,
    dir: &StorePath,
) -> Result<Vec<Value>, ApiError> {
    let mut conn = state.db.acquire().await?;
    let rows = fetch_below(&mut conn, owner.as_uuid(), &dir.prefix()).await?;
    let entries: Vec<Value> = summarize(&dir.prefix(), &rows)
        .entries
        .into_iter()
        .map(|e| {
            json!({
                "name": e.name,
                "type": if e.is_dir { "dir" } else { "file" },
                "size": e.size,
                "etag": e.etag,
            })
        })
        .collect();
    Ok(entries)
}

/// One token for the directory itself (key `""`) and one for each entry directly in it.
async fn stamps(
    State(state): State<AppState>,
    auth: Authorized,
    Query(q): Query<DirQuery>,
) -> Result<Json<Value>, ApiError> {
    let dir = parse_dir(q.dir.as_deref().unwrap_or(""))?;
    stamps_of(&state, auth.account.id, &dir).await
}

pub(crate) async fn stamps_of(
    state: &AppState,
    owner: AccountId,
    dir: &StorePath,
) -> Result<Json<Value>, ApiError> {
    let mut conn = state.db.acquire().await?;
    let rows = fetch_below(&mut conn, owner.as_uuid(), &dir.prefix()).await?;
    let sum = summarize(&dir.prefix(), &rows);
    let mut map = serde_json::Map::new();
    if let Some(e) = sum.dir_etag {
        map.insert(String::new(), Value::String(e));
    }
    for e in sum.entries {
        map.insert(e.name, Value::String(e.etag));
    }
    Ok(Json(json!({ "stamps": map })))
}

async fn read(
    State(state): State<AppState>,
    auth: Authorized,
    Path(p): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let path = parse_path(&p)?;
    read_file(&state, auth.account.id, &path, &headers).await
}

pub(crate) async fn read_file(
    state: &AppState,
    owner: AccountId,
    path: &StorePath,
    headers: &HeaderMap,
) -> Result<Response, ApiError> {
    let row = {
        let mut conn = state.db.acquire().await?;
        fetch_file(&mut conn, owner.as_uuid(), path.as_str()).await?
    };
    let (_, expected_size, etag) = row.ok_or(ApiError::NotFound)?;
    let cached = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim().trim_matches('"') == etag);
    if cached {
        let mut resp = StatusCode::NOT_MODIFIED.into_response();
        resp.headers_mut().insert(header::ETAG, etag_header(&etag)?);
        return Ok(resp);
    }
    let disk = existing_path(&account_root(state, owner), path)
        .await?
        .ok_or(ApiError::NotFound)?;
    let file = fs::File::open(&disk).await?;
    let len = file.metadata().await?.len();
    if u64::try_from(expected_size).ok() != Some(len) || len > state.cfg.max_file_bytes {
        tracing::warn!(
            expected = expected_size,
            actual = len,
            "on-disk file size mismatch"
        );
        return Err(ApiError::Internal);
    }
    let mut resp = Response::new(Body::from_stream(ReaderStream::new(file)));
    let h = resp.headers_mut();
    h.insert(header::ETAG, etag_header(&etag)?);
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    h.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
    Ok(resp)
}

async fn write(
    State(state): State<AppState>,
    auth: Authorized,
    Path(p): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    let path = parse_path(&p)?;
    write_file(&state, auth.account.id, &path, &headers, body, None).await
}

pub(crate) async fn write_file(
    state: &AppState,
    owner: AccountId,
    path: &StorePath,
    headers: &HeaderMap,
    body: Body,
    guard: Option<ShareGuard>,
) -> Result<Response, ApiError> {
    let _upload_permit = state
        .upload_slots
        .acquire(owner)
        .map_err(|_| ApiError::RateLimited {
            retry_after_secs: 2,
        })?;
    let pre = precondition(headers);
    // A note with a live room is written by the host worker; a store write must not clobber it.
    if state.workers.is_open(owner, path) {
        return Err(ApiError::Conflict("room_open"));
    }
    let max = state.cfg.max_file_bytes;
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if declared.is_some_and(|n| n > max) {
        return Err(ApiError::PayloadTooLarge);
    }

    let (preflight_quota_left, preflight_existing_size) = {
        let left = crate::storemeta::quota_left(&state.db, owner.as_uuid())
            .await?
            .ok_or(ApiError::Unauthorized)?;
        let mut conn = state.db.acquire().await?;
        let existing_size = fetch_file(&mut conn, owner.as_uuid(), path.as_str())
            .await?
            .map_or(0, |r| r.1);
        (left, existing_size)
    };
    let preflight_budget = u64::try_from(
        preflight_quota_left
            .saturating_add(preflight_existing_size)
            .max(0),
    )
    .unwrap_or(0);
    if let Some(n) = declared
        && n > preflight_budget
    {
        return Err(ApiError::QuotaExceeded);
    }

    // The body goes to a temporary file first; the database is touched only once it is complete.
    let mut writer = AtomicWriter::create(&state.cfg.tmp_dir()).await?;
    let mut hasher = Sha256::new();
    let mut size: u64 = 0;
    let mut body = body;
    const BODY_CHUNK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
    let stream_limit = max.min(preflight_budget);
    while let Some(frame) = tokio::time::timeout(BODY_CHUNK_TIMEOUT, body.frame())
        .await
        .map_err(|_| ApiError::BadRequest("body_read_failed"))?
    {
        let frame = frame.map_err(|_| ApiError::BadRequest("body_read_failed"))?;
        if let Ok(data) = frame.into_data() {
            size = size.saturating_add(data.len() as u64);
            if size > max {
                return Err(ApiError::PayloadTooLarge);
            }
            if size > stream_limit {
                return Err(ApiError::QuotaExceeded);
            }
            hasher.update(&data);
            writer.write(&data).await?;
        }
    }
    let etag = content_etag(hasher.finalize().into());
    let size_db = i64::try_from(size).map_err(|_| ApiError::PayloadTooLarge)?;

    let account = owner.as_uuid();
    let root = account_root(state, owner);
    let mut tx = state.db.begin().await?;
    let quota = lock_account(&mut tx, account).await?;
    check_guard(&mut tx, guard).await?;
    // (checked again now that the account is locked: a room may have opened while the body came in)
    if state.workers.is_open(owner, path) {
        return Err(ApiError::Conflict("room_open"));
    }
    let existing = fetch_file(&mut tx, account, path.as_str()).await?;
    if !pre.holds(existing.as_ref().map(|r| r.2.as_str())) {
        return Err(ApiError::PreconditionFailed);
    }
    check_shape(&mut tx, account, path).await?;
    let (used,): (i64,) =
        sqlx::query_as("SELECT COALESCE(SUM(size), 0)::BIGINT FROM files WHERE account_id = $1")
            .bind(account)
            .fetch_one(&mut *tx)
            .await?;
    let after = used
        .saturating_sub(existing.as_ref().map_or(0, |r| r.1))
        .saturating_add(size_db);
    if after > quota {
        return Err(ApiError::QuotaExceeded);
    }
    sqlx::query(
        "INSERT INTO files (account_id, path, size, etag, modified_at) VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (account_id, path) DO UPDATE \
         SET size = EXCLUDED.size, etag = EXCLUDED.etag, modified_at = EXCLUDED.modified_at",
    )
    .bind(account)
    .bind(path.as_str())
    .bind(size_db)
    .bind(&etag)
    .bind(unix_now())
    .execute(&mut *tx)
    .await?;
    let dest = dest_path(&root, path).await?;
    // A directory left empty on disk by earlier removals must not stand in the way.
    if fs::symlink_metadata(&dest).await.is_ok_and(|m| m.is_dir()) {
        fs::remove_dir_all(&dest).await?;
    }
    writer.finish(&dest).await?;
    tx.commit().await?;

    let mut resp = Json(json!({ "etag": etag, "size": size })).into_response();
    resp.headers_mut().insert(header::ETAG, etag_header(&etag)?);
    Ok(resp)
}

/// Removes the file, or the directory with everything below it. Nothing happens when there is none
/// (unless an `If-Match` was given: then there must be one with that ETag).
async fn remove(
    State(state): State<AppState>,
    auth: Authorized,
    Path(p): Path<String>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let path = parse_path(&p)?;
    remove_path(&state, auth.account.id, &path, &headers, None).await
}

pub(crate) async fn remove_path(
    state: &AppState,
    owner: AccountId,
    path: &StorePath,
    headers: &HeaderMap,
    guard: Option<ShareGuard>,
) -> Result<StatusCode, ApiError> {
    let pre = precondition(headers);
    let account = owner.as_uuid();
    let root = account_root(state, owner);
    let mut tx = state.db.begin().await?;
    lock_account(&mut tx, account).await?;
    check_guard(&mut tx, guard).await?;
    if state.workers.is_open_within(owner, path) {
        return Err(ApiError::Conflict("room_open"));
    }
    let file = fetch_file(&mut tx, account, path.as_str()).await?;
    let below = fetch_below(&mut tx, account, &path.prefix()).await?;
    let current = match &file {
        Some(r) => Some(r.2.clone()),
        None => summarize(&path.prefix(), &below).dir_etag,
    };
    if !pre.holds(current.as_deref()) {
        return Err(ApiError::PreconditionFailed);
    }
    if current.is_none() {
        return Ok(StatusCode::NO_CONTENT);
    }
    sqlx::query("DELETE FROM files WHERE account_id = $1 AND (path = $2 OR path LIKE $3)")
        .bind(account)
        .bind(path.as_str())
        .bind(like_prefix(&path.prefix()))
        .execute(&mut *tx)
        .await?;
    if let Some(disk) = existing_path(&root, path).await? {
        remove_entry(&disk).await?;
        prune_empty_parents(&root, &disk).await;
    }
    tx.commit().await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct MoveRequest {
    from: String,
    to: String,
}

/// Moves a file or directory; a target is replaced; nothing happens when the source is gone.
async fn rename(
    State(state): State<AppState>,
    auth: Authorized,
    Json(req): Json<MoveRequest>,
) -> Result<StatusCode, ApiError> {
    let from = parse_path(&req.from)?;
    let to = parse_path(&req.to)?;
    move_path(&state, auth.account.id, &from, &to, None).await
}

pub(crate) async fn move_path(
    state: &AppState,
    owner: AccountId,
    from: &StorePath,
    to: &StorePath,
    guard: Option<ShareGuard>,
) -> Result<StatusCode, ApiError> {
    if from == to {
        return Ok(StatusCode::NO_CONTENT);
    }
    if from.contains(to) || to.contains(from) {
        return Err(ApiError::BadRequest("move_into_itself"));
    }
    let account = owner.as_uuid();
    let root = account_root(state, owner);
    let mut tx = state.db.begin().await?;
    lock_account(&mut tx, account).await?;
    check_guard(&mut tx, guard).await?;
    let open = |p: &StorePath| state.workers.is_open_within(owner, p);
    if open(from) || open(to) {
        return Err(ApiError::Conflict("room_open"));
    }
    let src_file = fetch_file(&mut tx, account, from.as_str()).await?;
    let src_below = fetch_below(&mut tx, account, &from.prefix()).await?;
    if src_file.is_none() && src_below.is_empty() {
        return Ok(StatusCode::NO_CONTENT);
    }
    let anc = to.ancestors();
    if !anc.is_empty() {
        let hit: Option<(i32,)> =
            sqlx::query_as("SELECT 1 FROM files WHERE account_id = $1 AND path = ANY($2) LIMIT 1")
                .bind(account)
                .bind(anc)
                .fetch_optional(&mut *tx)
                .await?;
        if hit.is_some() {
            return Err(ApiError::Conflict("path_is_file"));
        }
    }
    sqlx::query("DELETE FROM files WHERE account_id = $1 AND (path = $2 OR path LIKE $3)")
        .bind(account)
        .bind(to.as_str())
        .bind(like_prefix(&to.prefix()))
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "UPDATE files SET path = $3::text || substr(path, char_length($2::text) + 1) \
         WHERE account_id = $1 AND (path = $2 OR path LIKE $4)",
    )
    .bind(account)
    .bind(from.as_str())
    .bind(to.as_str())
    .bind(like_prefix(&from.prefix()))
    .execute(&mut *tx)
    .await?;
    if let Some(target) = existing_path(&root, to).await? {
        remove_entry(&target).await?;
    }
    let source = existing_path(&root, from)
        .await?
        .ok_or(ApiError::Internal)?;
    let dest = dest_path(&root, to).await?;
    fs::rename(&source, &dest).await?;
    tx.commit().await?;
    prune_empty_parents(&root, &source).await;
    Ok(StatusCode::NO_CONTENT)
}
