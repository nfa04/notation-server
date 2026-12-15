//! Runtime settings: kept in the `settings` table, changed through the admin API, and mirrored in
//! memory so that `/api/info` and registration never wait for the database.
//!
//! A missing row means "the value from the environment" (`DEFAULT_QUOTA_BYTES`, registration by
//! invite). There is one server process, so the in-memory copy is always the one that was stored.

use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use sqlx::{PgConnection, PgPool};

use crate::config::Config;
use crate::error::ApiError;

/// Who may register.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Registration {
    /// A valid invite is needed (the default).
    Invite,
    /// Nobody can register, with or without an invite.
    Closed,
}

impl Registration {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Invite => "invite",
            Self::Closed => "closed",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "invite" => Some(Self::Invite),
            "closed" => Some(Self::Closed),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    pub registration: Registration,
    /// The quota a new account gets (existing accounts keep theirs).
    pub default_quota_bytes: i64,
    /// Whether the people search finds accounts by the start of a name (otherwise only an exact
    /// username matches).
    pub people_search: bool,
}

pub const KEY_PEOPLE_SEARCH: &str = "people_search";
pub const KEY_REGISTRATION: &str = "registration";
pub const KEY_DEFAULT_QUOTA: &str = "default_quota_bytes";

impl Settings {
    /// What applies when nothing is stored.
    pub fn defaults(cfg: &Config) -> Self {
        Self {
            registration: Registration::Invite,
            default_quota_bytes: i64::try_from(cfg.default_quota_bytes).unwrap_or(i64::MAX),
            people_search: true,
        }
    }
}

/// The settings as stored, with the defaults for what is missing (or unreadable).
pub async fn load(pool: &PgPool, cfg: &Config) -> Result<Settings, ApiError> {
    let rows: Vec<(String, String)> = sqlx::query_as("SELECT key, value FROM settings")
        .fetch_all(pool)
        .await?;
    let mut s = Settings::defaults(cfg);
    for (key, value) in rows {
        match key.as_str() {
            KEY_REGISTRATION => match Registration::parse(&value) {
                Some(r) => s.registration = r,
                None => tracing::warn!("the stored registration setting is not valid: ignored"),
            },
            KEY_DEFAULT_QUOTA => match value.parse::<i64>() {
                Ok(n) if n >= 0 => s.default_quota_bytes = n,
                _ => tracing::warn!("the stored default quota is not valid: ignored"),
            },
            KEY_PEOPLE_SEARCH => match value.as_str() {
                "true" => s.people_search = true,
                "false" => s.people_search = false,
                _ => tracing::warn!("the stored people search setting is not valid: ignored"),
            },
            _ => {}
        }
    }
    Ok(s)
}

/// Stores one setting.
pub async fn store(conn: &mut PgConnection, key: &str, value: &str) -> Result<(), ApiError> {
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ($1, $2) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(key)
    .bind(value)
    .execute(conn)
    .await?;
    Ok(())
}

/// The in-memory copy.
pub struct SettingsCell(RwLock<Settings>);

impl SettingsCell {
    pub fn new(s: Settings) -> Self {
        Self(RwLock::new(s))
    }

    fn read(&self) -> RwLockReadGuard<'_, Settings> {
        self.0.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, Settings> {
        self.0.write().unwrap_or_else(|e| e.into_inner())
    }

    pub fn get(&self) -> Settings {
        *self.read()
    }

    pub fn set(&self, s: Settings) {
        *self.write() = s;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registration_names() {
        assert_eq!(Registration::parse("invite"), Some(Registration::Invite));
        assert_eq!(Registration::parse("closed"), Some(Registration::Closed));
        assert_eq!(Registration::parse("open"), None);
        assert_eq!(Registration::Closed.as_str(), "closed");
    }

    #[test]
    fn cell_returns_what_was_set() {
        let a = Settings {
            registration: Registration::Invite,
            default_quota_bytes: 5,
            people_search: true,
        };
        let cell = SettingsCell::new(a);
        assert_eq!(cell.get(), a);
        let b = Settings {
            registration: Registration::Closed,
            default_quota_bytes: 9,
            people_search: false,
        };
        cell.set(b);
        assert_eq!(cell.get(), b);
    }
}
