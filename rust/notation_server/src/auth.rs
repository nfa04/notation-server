//! Authentication: the client key, the per-device token extractor and the account rows.
//!
//! The client derives a 256-bit key from the password with Argon2id and sends only that key. The
//! server stores `HMAC-SHA256(salt, key)` with a random salt per account. Because the key is
//! already 256 bits of output of a slow function, a fast keyed hash is enough here and keeps the
//! server cheap under load; a copy of the database does not let anyone log in (the server needs the
//! key itself, not its hash).

use axum::extract::FromRequestParts;
use axum::http::header::AUTHORIZATION;
use axum::http::request::Parts;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use sqlx::PgConnection;
use uuid::Uuid;
use zeroize::Zeroize;

use crate::app::AppState;
use crate::db::unix_now;
use crate::error::ApiError;
use crate::ids::{AccountId, DeviceId, DeviceToken, random_bytes};

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Blind,
    Transparent,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Blind => "blind",
            Self::Transparent => "transparent",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "blind" => Some(Self::Blind),
            "transparent" => Some(Self::Transparent),
            _ => None,
        }
    }
}

/// The key the client derives from the password (32 bytes, URL-safe base64 without padding on the wire).
pub struct AuthKey([u8; 32]);

impl Drop for AuthKey {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl AuthKey {
    pub fn parse(s: &str) -> Option<Self> {
        let raw = zeroize::Zeroizing::new(URL_SAFE_NO_PAD.decode(s.trim()).ok()?);
        <[u8; 32]>::try_from(raw.as_slice()).ok().map(Self)
    }

    fn mac(&self, salt: &[u8]) -> Result<HmacSha256, ApiError> {
        let mut mac = HmacSha256::new_from_slice(salt).map_err(|_| ApiError::Internal)?;
        mac.update(&self.0);
        Ok(mac)
    }

    /// The value stored for this key under `salt`.
    pub fn hash_with(&self, salt: &[u8]) -> Result<Vec<u8>, ApiError> {
        Ok(self.mac(salt)?.finalize().into_bytes().to_vec())
    }

    /// Compares in constant time.
    pub fn verify(&self, salt: &[u8], expected: &[u8]) -> bool {
        self.mac(salt)
            .is_ok_and(|m| m.verify_slice(expected).is_ok())
    }
}

/// 3 to 32 characters of `a-z 0-9 . _ -`, starting with a letter or digit; lower-cased.
pub fn normalise_username(s: &str) -> Option<String> {
    let u = s.trim().to_lowercase();
    let ok_len = (3..=32).contains(&u.len());
    let ok_chars = u
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-'));
    let ok_first = u.chars().next().is_some_and(|c| c.is_ascii_alphanumeric());
    (ok_len && ok_chars && ok_first).then_some(u)
}

pub fn clean_device_name(s: Option<&str>) -> String {
    let n: String = s
        .unwrap_or("")
        .chars()
        .filter(|c| !c.is_control())
        .take(64)
        .collect();
    let n = n.trim();
    if n.is_empty() {
        "device".to_owned()
    } else {
        n.to_owned()
    }
}

/// What a new account is made from.
pub struct NewAccount<'a> {
    pub username: &'a str,
    pub key: &'a AuthKey,
    pub mode: Mode,
    pub is_admin: bool,
    pub quota_bytes: i64,
    pub keybag: &'a [u8],
    pub keybag_version: i64,
    pub share_public_key: Option<&'a [u8]>,
}

/// Inserts an account and its keybag row. A taken username is `Conflict("username_taken")`.
pub async fn insert_account(
    conn: &mut PgConnection,
    new: &NewAccount<'_>,
) -> Result<AccountId, ApiError> {
    let id = AccountId::new();
    let salt = random_bytes::<16>()?;
    let hash = new.key.hash_with(&salt)?;
    let res = sqlx::query(
        "INSERT INTO accounts (id, username, auth_salt, auth_hash, mode, is_admin, quota_bytes, created_at, share_public_key) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
    )
    .bind(id.as_uuid())
    .bind(new.username)
    .bind(salt.as_slice())
    .bind(hash)
    .bind(new.mode.as_str())
    .bind(new.is_admin)
    .bind(new.quota_bytes)
    .bind(unix_now())
    .bind(new.share_public_key)
    .execute(&mut *conn)
    .await;
    if let Err(e) = res {
        if crate::error::is_unique_violation(&e) {
            return Err(ApiError::Conflict("username_taken"));
        }
        return Err(e.into());
    }
    sqlx::query("INSERT INTO keybags (account_id, bytes, version) VALUES ($1, $2, $3)")
        .bind(id.as_uuid())
        .bind(new.keybag)
        .bind(new.keybag_version)
        .execute(&mut *conn)
        .await?;
    Ok(id)
}

/// Makes a device for the account and returns its id and its token (shown once; only its hash is stored).
pub async fn insert_device(
    conn: &mut PgConnection,
    account: AccountId,
    name: &str,
) -> Result<(DeviceId, DeviceToken), ApiError> {
    let id = DeviceId::new();
    let token = DeviceToken::generate()?;
    sqlx::query(
        "INSERT INTO devices (id, account_id, token_hash, name, created_at, last_seen) \
         VALUES ($1, $2, $3, $4, $5, $5)",
    )
    .bind(id.as_uuid())
    .bind(account.as_uuid())
    .bind(token.hash().as_bytes())
    .bind(name)
    .bind(unix_now())
    .execute(conn)
    .await?;
    Ok((id, token))
}

#[derive(Clone, Debug)]
pub struct AccountInfo {
    pub id: AccountId,
    pub username: String,
    pub mode: Mode,
    pub is_admin: bool,
    pub quota_bytes: i64,
}

/// Proof that the request carried a valid, unrevoked device token of an enabled account. Every
/// handler that touches an account's data takes this and reads only `account.id` from it.
#[derive(Clone, Debug)]
pub struct Authorized {
    pub account: AccountInfo,
    pub device_id: DeviceId,
}

type AuthRow = (Uuid, Vec<u8>, Option<i64>, Uuid, String, String, bool, i64);

impl FromRequestParts<AppState> for Authorized {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let header = parts
            .headers
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .ok_or(ApiError::Unauthorized)?;
        let raw = header
            .strip_prefix("Bearer ")
            .ok_or(ApiError::Unauthorized)?;
        authorize_token(state, raw).await
    }
}

/// An [`Authorized`] whose account is an admin: no token is 401, a token of an ordinary account is
/// 403 `forbidden`. Every `/api/admin` handler takes this. The flag is read from the database on
/// every request, so a demotion or a disabled account takes effect at once.
#[derive(Clone, Debug)]
pub struct AdminAuthorized(pub Authorized);

impl FromRequestParts<AppState> for AdminAuthorized {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let auth = Authorized::from_request_parts(parts, state).await?;
        if auth.account.is_admin {
            Ok(Self(auth))
        } else {
            Err(ApiError::Forbidden("forbidden"))
        }
    }
}

/// Checks a raw device token against the database. The extractor above reads it from the
/// `Authorization` header; the WebSocket routes may also get it from a subprotocol.
pub async fn authorize_token(state: &AppState, raw: &str) -> Result<Authorized, ApiError> {
    let token = DeviceToken::parse(raw).ok_or(ApiError::Unauthorized)?;
    let hash = token.hash();
    let row: Option<AuthRow> = sqlx::query_as(
        "SELECT d.id, d.token_hash, d.last_seen, a.id, a.username, a.mode, a.is_admin, a.quota_bytes \
         FROM devices d JOIN accounts a ON a.id = d.account_id \
         WHERE d.token_hash = $1 AND d.revoked_at IS NULL AND NOT a.disabled",
    )
    .bind(hash.as_bytes())
    .fetch_optional(&state.db)
    .await?;
    let (device, stored, last_seen, account, username, mode, is_admin, quota_bytes) =
        row.ok_or(ApiError::Unauthorized)?;
    if !hash.ct_eq_bytes(&stored) {
        return Err(ApiError::Unauthorized);
    }
    let mode = Mode::parse(&mode).ok_or(ApiError::Internal)?;
    let now = unix_now();
    if last_seen.is_none_or(|t| t < now - 60)
        && let Err(e) = sqlx::query("UPDATE devices SET last_seen = $2 WHERE id = $1")
            .bind(device)
            .bind(now)
            .execute(&state.db)
            .await
    {
        let code = e
            .as_database_error()
            .and_then(|d| d.code())
            .map(|c| c.into_owned());
        tracing::warn!(sqlstate = ?code, "could not update last_seen");
    }
    Ok(Authorized {
        account: AccountInfo {
            id: AccountId::from_uuid(account),
            username,
            mode,
            is_admin,
            quota_bytes,
        },
        device_id: DeviceId::from_uuid(device),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(b: u8) -> AuthKey {
        AuthKey([b; 32])
    }

    #[test]
    fn hash_depends_on_salt_and_key() {
        let a = key(1).hash_with(b"salt-one-aaaaaaa").unwrap();
        assert_eq!(a.len(), 32);
        assert_ne!(a, key(1).hash_with(b"salt-two-aaaaaaa").unwrap());
        assert_ne!(a, key(2).hash_with(b"salt-one-aaaaaaa").unwrap());
        assert!(key(1).verify(b"salt-one-aaaaaaa", &a));
        assert!(!key(2).verify(b"salt-one-aaaaaaa", &a));
        assert!(!key(1).verify(b"salt-one-aaaaaaa", &a[..31]));
    }

    #[test]
    fn auth_key_parse() {
        let ok = URL_SAFE_NO_PAD.encode([7u8; 32]);
        assert!(AuthKey::parse(&ok).is_some());
        assert!(AuthKey::parse(&URL_SAFE_NO_PAD.encode([7u8; 31])).is_none());
        assert!(AuthKey::parse("not base64 !!").is_none());
    }

    #[test]
    fn usernames() {
        assert_eq!(normalise_username(" Alice_1 ").as_deref(), Some("alice_1"));
        for bad in ["ab", "a b", "-ab", "ünï", "x".repeat(33).as_str(), "a/b"] {
            assert!(normalise_username(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn device_names() {
        assert_eq!(clean_device_name(None), "device");
        assert_eq!(clean_device_name(Some("  Pixel \n")), "Pixel");
        assert_eq!(clean_device_name(Some(&"x".repeat(100))).len(), 64);
    }
}
