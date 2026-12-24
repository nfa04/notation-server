//! What the admin CLI does, straight on the database.

use std::path::Path;

use serde::Serialize;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::auth::{AuthKey, Mode, NewAccount, insert_account};
use crate::db::unix_now;
use crate::error::ApiError;
use crate::ids::{AccountId, InviteToken};
use crate::settings::{self, Registration, Settings};

/// Parses `90s`, `15m`, `12h`, `7d` (a bare number is seconds) into seconds.
pub fn parse_duration(s: &str) -> Option<i64> {
    let s = s.trim();
    let (num, unit) = match s.char_indices().find(|(_, c)| !c.is_ascii_digit()) {
        Some((i, _)) => s.split_at(i),
        None => (s, "s"),
    };
    let n: i64 = num.parse().ok()?;
    let mult = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        _ => return None,
    };
    n.checked_mul(mult)
}

/// Parses `500`, `64K`, `10M`, `5G`, `2T` (powers of 1024) into bytes.
pub fn parse_size(s: &str) -> Option<i64> {
    let s = s.trim();
    let (num, unit) = match s.char_indices().find(|(_, c)| !c.is_ascii_digit()) {
        Some((i, _)) => s.split_at(i),
        None => (s, ""),
    };
    let n: i64 = num.parse().ok()?;
    let mult: i64 = match unit.to_ascii_uppercase().as_str() {
        "" | "B" => 1,
        "K" | "KB" => 1 << 10,
        "M" | "MB" => 1 << 20,
        "G" | "GB" => 1 << 30,
        "T" | "TB" => 1 << 40,
        _ => return None,
    };
    n.checked_mul(mult)
}

/// Makes an invite that works once and expires after `ttl_secs`. With `username` it only works for
/// that name; with `grants_admin` the account it makes is an admin. Answers the invite's id (which
/// names it in the admin API) and its token (shown once; only its hash is stored).
pub async fn insert_invite(
    conn: &mut PgConnection,
    ttl_secs: i64,
    grants_admin: bool,
    username: Option<&str>,
    created_by: Option<AccountId>,
) -> Result<(Uuid, InviteToken), ApiError> {
    let token = InviteToken::generate()?;
    let now = unix_now();
    let (id,): (Uuid,) = sqlx::query_as(
        "INSERT INTO invites (token_hash, created_by, created_at, expires_at, grants_admin, username) \
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING id",
    )
    .bind(token.hash().as_bytes())
    .bind(created_by.map(|a| a.as_uuid()))
    .bind(now)
    .bind(now.saturating_add(ttl_secs))
    .bind(grants_admin)
    .bind(username)
    .fetch_one(conn)
    .await?;
    Ok((id, token))
}

/// The command line's way: an invite made by nobody in particular.
pub async fn create_invite(
    db: &PgPool,
    ttl_secs: i64,
    grants_admin: bool,
    username: Option<&str>,
) -> Result<InviteToken, ApiError> {
    let mut conn = db.acquire().await?;
    let (_, token) = insert_invite(&mut conn, ttl_secs, grants_admin, username, None).await?;
    Ok(token)
}

/// Makes an admin account directly from an auth key (the account has no keybag until its owner
/// signs in and puts one).
pub async fn create_admin_with_key(
    db: &PgPool,
    username: &str,
    key: &AuthKey,
    mode: Mode,
    quota_bytes: i64,
) -> Result<(), ApiError> {
    let mut conn = db.acquire().await?;
    insert_account(
        &mut conn,
        &NewAccount {
            username,
            key,
            mode,
            is_admin: true,
            quota_bytes,
            keybag: &[],
            keybag_version: 0,
            share_public_key: None,
        },
    )
    .await?;
    Ok(())
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct UserRow {
    pub id: Uuid,
    pub username: String,
    pub mode: String,
    pub is_admin: bool,
    pub disabled: bool,
    pub quota_bytes: i64,
    pub used_bytes: i64,
    pub created_at: i64,
    pub last_seen: Option<i64>,
    pub device_count: i64,
}

const USER_SELECT: &str = "SELECT a.id, a.username, a.mode, a.is_admin, a.disabled, a.quota_bytes, \
        a.created_at, \
        (SELECT COALESCE(SUM(f.size), 0)::BIGINT FROM files f WHERE f.account_id = a.id) AS used_bytes, \
        (SELECT MAX(d.last_seen) FROM devices d WHERE d.account_id = a.id) AS last_seen, \
        (SELECT COUNT(*) FROM devices d WHERE d.account_id = a.id AND d.revoked_at IS NULL) \
            AS device_count \
     FROM accounts a";

pub async fn list_users(db: &PgPool) -> Result<Vec<UserRow>, ApiError> {
    let sql = format!("{USER_SELECT} ORDER BY a.created_at, a.username");
    Ok(sqlx::query_as(&sql).fetch_all(db).await?)
}

pub async fn get_user(db: &PgPool, id: Uuid) -> Result<Option<UserRow>, ApiError> {
    let sql = format!("{USER_SELECT} WHERE a.id = $1");
    Ok(sqlx::query_as(&sql).bind(id).fetch_optional(db).await?)
}

/// The id of the account with this name (any case), if there is one.
pub async fn account_id_of(db: &PgPool, username: &str) -> Result<Option<Uuid>, ApiError> {
    let row: Option<(Uuid,)> = sqlx::query_as("SELECT id FROM accounts WHERE username = $1")
        .bind(username.trim().to_lowercase())
        .fetch_optional(db)
        .await?;
    Ok(row.map(|r| r.0))
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct DeviceRow {
    pub id: Uuid,
    pub name: String,
    pub created_at: i64,
    pub last_seen: Option<i64>,
    pub revoked_at: Option<i64>,
}

/// All devices of an account, revoked ones last.
pub async fn devices_of(db: &PgPool, account: Uuid) -> Result<Vec<DeviceRow>, ApiError> {
    Ok(sqlx::query_as(
        "SELECT id, name, created_at, last_seen, revoked_at FROM devices \
         WHERE account_id = $1 ORDER BY (revoked_at IS NOT NULL), created_at, id",
    )
    .bind(account)
    .fetch_all(db)
    .await?)
}

pub async fn file_count(db: &PgPool, account: Uuid) -> Result<i64, ApiError> {
    let (n,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM files WHERE account_id = $1")
        .bind(account)
        .fetch_one(db)
        .await?;
    Ok(n)
}

/// Writes one line of the audit log: who (None is the command line), what, and to what (an id, or
/// a setting's name). Never an address, never content.
pub async fn audit(
    conn: &mut PgConnection,
    actor: Option<AccountId>,
    action: &str,
    target: Option<&str>,
) -> Result<(), ApiError> {
    sqlx::query("INSERT INTO audit_log (at, actor, action, target) VALUES ($1, $2, $3, $4)")
        .bind(unix_now())
        .bind(actor.map(|a| a.as_uuid()))
        .bind(action)
        .bind(target)
        .execute(conn)
        .await?;
    Ok(())
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct AuditRow {
    pub id: i64,
    pub at: i64,
    pub actor: Option<Uuid>,
    pub actor_username: Option<String>,
    pub action: String,
    pub target: Option<String>,
    pub target_username: Option<String>,
}

/// The newest `limit` lines (clamped to 1..=1000), newest first. The usernames are filled in while
/// the accounts still exist.
pub async fn audit_lines(db: &PgPool, limit: i64) -> Result<Vec<AuditRow>, ApiError> {
    Ok(sqlx::query_as(
        "SELECT l.id, l.at, l.actor, a.username AS actor_username, l.action, l.target, \
                t.username AS target_username \
         FROM audit_log l \
         LEFT JOIN accounts a ON a.id = l.actor \
         LEFT JOIN accounts t ON t.id::text = l.target \
         ORDER BY l.at DESC, l.id DESC LIMIT $1",
    )
    .bind(limit.clamp(1, 1000))
    .fetch_all(db)
    .await?)
}

/// What an admin may change about an account. The mode is not among them: it cannot be converted
/// (blind and transparent accounts keep their keybag sealed differently).
#[derive(Clone, Copy, Debug, Default)]
pub struct AccountPatch {
    pub quota_bytes: Option<i64>,
    pub disabled: Option<bool>,
    pub is_admin: Option<bool>,
}

/// What is read of an account while it is locked for a change.
struct Locked {
    username: String,
    is_admin: bool,
    disabled: bool,
    quota_bytes: i64,
}

/// The target's row and the number of enabled admins, locked (in id order, so two of these cannot
/// deadlock).
async fn lock_for_change(
    conn: &mut PgConnection,
    target: Uuid,
) -> Result<(Option<Locked>, usize), ApiError> {
    let rows: Vec<(Uuid, String, bool, bool, i64)> = sqlx::query_as(
        "SELECT id, username, is_admin, disabled, quota_bytes FROM accounts \
         WHERE id = $1 OR (is_admin AND NOT disabled) ORDER BY id FOR UPDATE",
    )
    .bind(target)
    .fetch_all(conn)
    .await?;
    let enabled_admins = rows.iter().filter(|r| r.2 && !r.3).count();
    let found = rows.into_iter().find(|r| r.0 == target).map(
        |(_, username, is_admin, disabled, quota_bytes)| Locked {
            username,
            is_admin,
            disabled,
            quota_bytes,
        },
    );
    Ok((found, enabled_admins))
}

/// Changes an account. `actor` is the admin who asks (None: the command line). Refuses (409) an
/// admin who disables or demotes themselves (`self_protected`) and anything that would leave no
/// enabled admin (`last_admin`). Answers false when there is no such account.
pub async fn change_account(
    db: &PgPool,
    actor: Option<AccountId>,
    target: Uuid,
    patch: AccountPatch,
) -> Result<bool, ApiError> {
    if patch.quota_bytes.is_some_and(|q| q < 0) {
        return Err(ApiError::BadRequest("bad_quota"));
    }
    let mut tx = db.begin().await?;
    let (found, enabled_admins) = lock_for_change(&mut tx, target).await?;
    let Some(Locked {
        is_admin,
        disabled,
        quota_bytes: quota,
        ..
    }) = found
    else {
        return Ok(false);
    };
    let new_admin = patch.is_admin.unwrap_or(is_admin);
    let new_disabled = patch.disabled.unwrap_or(disabled);
    let is_self = actor.is_some_and(|a| a.as_uuid() == target);
    if is_self && ((new_disabled && !disabled) || (!new_admin && is_admin)) {
        return Err(ApiError::Conflict("self_protected"));
    }
    let was_enabled_admin = is_admin && !disabled;
    let stays_enabled_admin = new_admin && !new_disabled;
    if was_enabled_admin && !stays_enabled_admin && enabled_admins <= 1 {
        return Err(ApiError::Conflict("last_admin"));
    }
    sqlx::query(
        "UPDATE accounts SET quota_bytes = COALESCE($2, quota_bytes), \
                disabled = COALESCE($3, disabled), is_admin = COALESCE($4, is_admin) \
         WHERE id = $1",
    )
    .bind(target)
    .bind(patch.quota_bytes)
    .bind(patch.disabled)
    .bind(patch.is_admin)
    .execute(&mut *tx)
    .await?;
    let id = target.to_string();
    if patch.quota_bytes.is_some_and(|q| q != quota) {
        audit(&mut tx, actor, "user.set_quota", Some(&id)).await?;
    }
    if new_disabled != disabled {
        let action = if new_disabled {
            "user.disable"
        } else {
            "user.enable"
        };
        audit(&mut tx, actor, action, Some(&id)).await?;
    }
    if new_admin != is_admin {
        let action = if new_admin {
            "user.make_admin"
        } else {
            "user.remove_admin"
        };
        audit(&mut tx, actor, action, Some(&id)).await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// Returns false when there is no such user.
pub async fn set_quota(db: &PgPool, username: &str, bytes: i64) -> Result<bool, ApiError> {
    let Some(id) = account_id_of(db, username).await? else {
        return Ok(false);
    };
    let patch = AccountPatch {
        quota_bytes: Some(bytes),
        ..AccountPatch::default()
    };
    change_account(db, None, id, patch).await
}

/// Disables (or re-enables) an account; its device tokens stop working at once. The last enabled
/// admin cannot be disabled (409 `last_admin`).
pub async fn set_disabled(db: &PgPool, username: &str, disabled: bool) -> Result<bool, ApiError> {
    let Some(id) = account_id_of(db, username).await? else {
        return Ok(false);
    };
    let patch = AccountPatch {
        disabled: Some(disabled),
        ..AccountPatch::default()
    };
    change_account(db, None, id, patch).await
}

/// What deleting an account did.
#[derive(Debug, PartialEq, Eq)]
pub struct Deleted {
    /// False when the rows are gone but the files could not all be removed (they are logged).
    pub files_removed: bool,
}

/// Deletes an account's database rows (devices, keybag and file metadata go with it) and writes
/// the audit entry in one transaction. `confirm` must be the account's username. Refuses the
/// admin's own account (`self_protected`) and the last enabled admin (`last_admin`).
pub async fn delete_account_rows(
    db: &PgPool,
    actor: AccountId,
    target: Uuid,
    confirm: Option<&str>,
) -> Result<(), ApiError> {
    let mut tx = db.begin().await?;
    let (found, enabled_admins) = lock_for_change(&mut tx, target).await?;
    let Some(Locked {
        username,
        is_admin,
        disabled,
        ..
    }) = found
    else {
        return Err(ApiError::NotFound);
    };
    if actor.as_uuid() == target {
        return Err(ApiError::Conflict("self_protected"));
    }
    match confirm {
        None => return Err(ApiError::BadRequest("confirm_required")),
        Some(c) if c.trim().to_lowercase() != username => {
            return Err(ApiError::BadRequest("confirm_mismatch"));
        }
        Some(_) => {}
    }
    if is_admin && !disabled && enabled_admins <= 1 {
        return Err(ApiError::Conflict("last_admin"));
    }
    sqlx::query("DELETE FROM accounts WHERE id = $1")
        .bind(target)
        .execute(&mut *tx)
        .await?;
    audit(
        &mut tx,
        Some(actor),
        "user.delete",
        Some(&target.to_string()),
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Removes an account's stored files and blind room snapshots on disk.
pub async fn remove_account_files(store_dir: &Path, target: Uuid) -> Deleted {
    let account_str = AccountId::from_uuid(target).to_string();
    let dir = store_dir.join(&account_str);
    let files_removed = match tokio::fs::remove_dir_all(&dir).await {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
        Err(e) => {
            tracing::error!(kind = ?e.kind(), "could not remove the files of a deleted account");
            false
        }
    };
    if let Some(data_dir) = store_dir.parent() {
        let blind_dir = data_dir.join("blind_rooms").join(&account_str);
        match tokio::fs::remove_dir_all(&blind_dir).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                tracing::error!(kind = ?e.kind(), "could not remove blind room snapshots");
            }
        }
    }
    Deleted { files_removed }
}

/// Deletes an account: its rows (devices, keybag and file metadata go with it) in one
/// transaction, then its files on disk. `confirm` must be the account's username. Refuses the
/// admin's own account (`self_protected`) and the last enabled admin (`last_admin`).
pub async fn delete_account(
    db: &PgPool,
    store_dir: &Path,
    actor: AccountId,
    target: Uuid,
    confirm: Option<&str>,
) -> Result<Deleted, ApiError> {
    delete_account_rows(db, actor, target, confirm).await?;
    Ok(remove_account_files(store_dir, target).await)
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct InviteView {
    pub id: Uuid,
    /// The name the invite is bound to, if any.
    pub username: Option<String>,
    pub grants_admin: bool,
    pub created_at: i64,
    pub expires_at: i64,
    pub used: bool,
    pub used_at: Option<i64>,
    pub created_by: Option<String>,
}

/// Every invite, newest first. The tokens are not stored and are never shown again.
pub async fn list_invites(db: &PgPool) -> Result<Vec<InviteView>, ApiError> {
    Ok(sqlx::query_as(
        "SELECT i.id, i.username, i.grants_admin, i.created_at, i.expires_at, \
                (i.used_at IS NOT NULL) AS used, i.used_at, c.username AS created_by \
         FROM invites i LEFT JOIN accounts c ON c.id = i.created_by \
         ORDER BY i.created_at DESC, i.id",
    )
    .fetch_all(db)
    .await?)
}

/// Removes an invite (used or not); false when there is none with this id.
pub async fn delete_invite(
    conn: &mut PgConnection,
    actor: Option<AccountId>,
    id: Uuid,
) -> Result<bool, ApiError> {
    let n = sqlx::query("DELETE FROM invites WHERE id = $1")
        .bind(id)
        .execute(&mut *conn)
        .await?
        .rows_affected();
    if n > 0 {
        audit(conn, actor, "invite.delete", Some(&id.to_string())).await?;
    }
    Ok(n > 0)
}

/// What an admin may change about the server's settings.
#[derive(Clone, Copy, Debug, Default)]
pub struct SettingsPatch {
    pub registration: Option<Registration>,
    pub default_quota_bytes: Option<i64>,
    pub people_search: Option<bool>,
}

/// Stores the changes (and an audit line for each) and answers the settings as they are now. The
/// caller puts the answer into the in-memory copy.
pub async fn update_settings(
    db: &PgPool,
    current: Settings,
    actor: Option<AccountId>,
    patch: SettingsPatch,
) -> Result<Settings, ApiError> {
    if patch.default_quota_bytes.is_some_and(|q| q < 0) {
        return Err(ApiError::BadRequest("bad_quota"));
    }
    let mut tx = db.begin().await?;
    let mut now = current;
    if let Some(r) = patch.registration {
        settings::store(&mut tx, settings::KEY_REGISTRATION, r.as_str()).await?;
        audit(
            &mut tx,
            actor,
            "settings.update",
            Some(settings::KEY_REGISTRATION),
        )
        .await?;
        now.registration = r;
    }
    if let Some(q) = patch.default_quota_bytes {
        settings::store(&mut tx, settings::KEY_DEFAULT_QUOTA, &q.to_string()).await?;
        audit(
            &mut tx,
            actor,
            "settings.update",
            Some(settings::KEY_DEFAULT_QUOTA),
        )
        .await?;
        now.default_quota_bytes = q;
    }
    if let Some(b) = patch.people_search {
        settings::store(
            &mut tx,
            settings::KEY_PEOPLE_SEARCH,
            if b { "true" } else { "false" },
        )
        .await?;
        audit(
            &mut tx,
            actor,
            "settings.update",
            Some(settings::KEY_PEOPLE_SEARCH),
        )
        .await?;
        now.people_search = b;
    }
    tx.commit().await?;
    Ok(now)
}

/// How many shares exist (for the stats).
pub async fn share_count(db: &PgPool) -> Result<i64, ApiError> {
    let (n,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM shares")
        .fetch_one(db)
        .await?;
    Ok(n)
}

/// Accounts and bytes stored.
pub async fn totals(db: &PgPool) -> Result<(i64, i64), ApiError> {
    let row: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM accounts), \
                (SELECT COALESCE(SUM(size), 0)::BIGINT FROM files)",
    )
    .fetch_one(db)
    .await?;
    Ok(row)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("7d"), Some(604_800));
        assert_eq!(parse_duration("90"), Some(90));
        assert_eq!(parse_duration("15m"), Some(900));
        assert_eq!(parse_duration("2h"), Some(7200));
        assert_eq!(parse_duration("x"), None);
        assert_eq!(parse_duration("5w"), None);
    }

    #[test]
    fn sizes() {
        assert_eq!(parse_size("500"), Some(500));
        assert_eq!(parse_size("2K"), Some(2048));
        assert_eq!(parse_size("5G"), Some(5 << 30));
        assert_eq!(parse_size("1tb"), Some(1 << 40));
        assert_eq!(parse_size("G"), None);
        assert_eq!(parse_size("5X"), None);
    }
}
