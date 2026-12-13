//! What the admin CLI does, straight on the database.

use sqlx::PgPool;

use crate::auth::{AuthKey, Mode, NewAccount, insert_account};
use crate::db::unix_now;
use crate::error::ApiError;
use crate::ids::InviteToken;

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
/// that name; with `grants_admin` the account it makes is an admin.
pub async fn create_invite(
    db: &PgPool,
    ttl_secs: i64,
    grants_admin: bool,
    username: Option<&str>,
) -> Result<InviteToken, ApiError> {
    let token = InviteToken::generate()?;
    let now = unix_now();
    sqlx::query(
        "INSERT INTO invites (token_hash, created_at, expires_at, grants_admin, username) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(token.hash().as_bytes())
    .bind(now)
    .bind(now.saturating_add(ttl_secs))
    .bind(grants_admin)
    .bind(username)
    .execute(db)
    .await?;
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
        },
    )
    .await?;
    Ok(())
}

pub struct UserRow {
    pub username: String,
    pub mode: String,
    pub is_admin: bool,
    pub disabled: bool,
    pub quota_bytes: i64,
    pub used_bytes: i64,
    pub devices: i64,
}

pub async fn list_users(db: &PgPool) -> Result<Vec<UserRow>, ApiError> {
    type Row = (String, String, bool, bool, i64, i64, i64);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT a.username, a.mode, a.is_admin, a.disabled, a.quota_bytes, \
                (SELECT COALESCE(SUM(f.size), 0)::BIGINT FROM files f WHERE f.account_id = a.id), \
                (SELECT COUNT(*) FROM devices d WHERE d.account_id = a.id AND d.revoked_at IS NULL) \
         FROM accounts a ORDER BY a.created_at, a.username",
    )
    .fetch_all(db)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(username, mode, is_admin, disabled, quota_bytes, used_bytes, devices)| UserRow {
                username,
                mode,
                is_admin,
                disabled,
                quota_bytes,
                used_bytes,
                devices,
            },
        )
        .collect())
}

/// Returns false when there is no such user.
pub async fn set_quota(db: &PgPool, username: &str, bytes: i64) -> Result<bool, ApiError> {
    let n = sqlx::query("UPDATE accounts SET quota_bytes = $2 WHERE username = $1")
        .bind(username.to_lowercase())
        .bind(bytes)
        .execute(db)
        .await?
        .rows_affected();
    Ok(n > 0)
}

/// Disables (or re-enables) an account; its device tokens stop working at once.
pub async fn set_disabled(db: &PgPool, username: &str, disabled: bool) -> Result<bool, ApiError> {
    let n = sqlx::query("UPDATE accounts SET disabled = $2 WHERE username = $1")
        .bind(username.to_lowercase())
        .bind(disabled)
        .execute(db)
        .await?
        .rows_affected();
    Ok(n > 0)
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
