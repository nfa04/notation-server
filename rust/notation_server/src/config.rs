//! Configuration from the environment.

use std::path::PathBuf;

#[derive(Clone)]
pub struct Config {
    pub database_url: String,
    pub data_dir: PathBuf,
    pub bind: String,
    pub max_file_bytes: u64,
    pub default_quota_bytes: u64,
    /// Read the client address from `X-Forwarded-For` (only behind a reverse proxy you control).
    pub trust_proxy: bool,
    /// Attempts per minute on the auth endpoints, per client address and per username.
    pub rate_ip_per_min: u32,
    pub rate_account_per_min: u32,
    /// Open WebSockets (sync and live rooms) one account may have at once.
    pub max_sockets_per_account: usize,
    /// The host worker executable (`HOST_WORKER_BIN`); without it transparent rooms are unavailable.
    pub host_worker_bin: Option<PathBuf>,
    /// Start the worker at server start (`HOST_WORKER_EAGER=1`) instead of at the first room.
    pub host_worker_eager: bool,
    /// Rooms that may be open at once, of all accounts together (`HOST_WORKER_MAX_ROOMS`).
    pub host_worker_max_rooms: u32,
    /// Host no rooms where the kernel cannot hold a worker to its account's files
    /// (`HOST_WORKER_SANDBOX=require`; the default, `auto`, hosts them with a warning).
    pub host_worker_require_sandbox: bool,
    /// A built web app to serve at `/` (`WEB_DIR`); unset means the server speaks only `/api`.
    pub web_dir: Option<PathBuf>,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{0} is not set")]
    Missing(&'static str),
    #[error("{0} is not a valid number")]
    BadNumber(&'static str),
    #[error("{0} must be {1}")]
    BadChoice(&'static str, &'static str),
}

fn number(name: &'static str, default: u64) -> Result<u64, ConfigError> {
    match std::env::var(name) {
        Ok(v) => v.trim().parse().map_err(|_| ConfigError::BadNumber(name)),
        Err(_) => Ok(default),
    }
}

/// (a value that is not understood is an error: a typing mistake must not turn the protection off)
fn require_sandbox(value: Option<&str>) -> Result<bool, ConfigError> {
    match value.map(str::trim) {
        None | Some("" | "auto") => Ok(false),
        Some("require") => Ok(true),
        Some(_) => Err(ConfigError::BadChoice(
            "HOST_WORKER_SANDBOX",
            "auto or require",
        )),
    }
}

impl Config {
    pub fn from_env() -> Result<Self, ConfigError> {
        let database_url =
            std::env::var("DATABASE_URL").map_err(|_| ConfigError::Missing("DATABASE_URL"))?;
        Ok(Self {
            database_url,
            data_dir: PathBuf::from(std::env::var("DATA_DIR").unwrap_or_else(|_| "data".into())),
            bind: std::env::var("BIND").unwrap_or_else(|_| "127.0.0.1:8080".into()),
            max_file_bytes: number("MAX_FILE_BYTES", 64 * 1024 * 1024)?,
            default_quota_bytes: number("DEFAULT_QUOTA_BYTES", 5 * 1024 * 1024 * 1024)?,
            trust_proxy: number("TRUST_PROXY", 0)? != 0,
            rate_ip_per_min: u32::try_from(number("RATE_IP_PER_MIN", 30)?)
                .map_err(|_| ConfigError::BadNumber("RATE_IP_PER_MIN"))?,
            rate_account_per_min: u32::try_from(number("RATE_ACCOUNT_PER_MIN", 10)?)
                .map_err(|_| ConfigError::BadNumber("RATE_ACCOUNT_PER_MIN"))?,
            max_sockets_per_account: usize::try_from(number("MAX_SOCKETS_PER_ACCOUNT", 32)?)
                .map_err(|_| ConfigError::BadNumber("MAX_SOCKETS_PER_ACCOUNT"))?,
            host_worker_bin: std::env::var_os("HOST_WORKER_BIN")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from),
            host_worker_eager: number("HOST_WORKER_EAGER", 0)? != 0,
            host_worker_max_rooms: u32::try_from(number("HOST_WORKER_MAX_ROOMS", 64)?)
                .map_err(|_| ConfigError::BadNumber("HOST_WORKER_MAX_ROOMS"))?,
            host_worker_require_sandbox: require_sandbox(
                std::env::var("HOST_WORKER_SANDBOX").ok().as_deref(),
            )?,
            web_dir: std::env::var_os("WEB_DIR")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from),
        })
    }

    pub fn store_dir(&self) -> PathBuf {
        self.data_dir.join("store")
    }

    pub fn blind_rooms_dir(&self) -> PathBuf {
        self.data_dir.join("blind_rooms")
    }

    pub fn tmp_dir(&self) -> PathBuf {
        self.data_dir.join("tmp")
    }
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("database_url", &"<redacted>")
            .field("data_dir", &self.data_dir)
            .field("bind", &self.bind)
            .field("max_file_bytes", &self.max_file_bytes)
            .field("default_quota_bytes", &self.default_quota_bytes)
            .field("trust_proxy", &self.trust_proxy)
            .field("rate_ip_per_min", &self.rate_ip_per_min)
            .field("rate_account_per_min", &self.rate_account_per_min)
            .field("max_sockets_per_account", &self.max_sockets_per_account)
            .field("host_worker_bin", &self.host_worker_bin)
            .field("host_worker_eager", &self.host_worker_eager)
            .field("host_worker_max_rooms", &self.host_worker_max_rooms)
            .field(
                "host_worker_require_sandbox",
                &self.host_worker_require_sandbox,
            )
            .field("web_dir", &self.web_dir)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sandbox_setting_is_auto_or_require() {
        for auto in [None, Some(""), Some("auto")] {
            assert!(!require_sandbox(auto).unwrap());
        }
        assert!(require_sandbox(Some("require")).unwrap());
        assert!(require_sandbox(Some("required")).is_err());
    }

    #[test]
    fn debug_redacts_database_url() {
        let cfg = Config {
            database_url: "postgres://user:supersecretpw@localhost/db".into(),
            data_dir: PathBuf::from("data"),
            bind: "127.0.0.1:8080".into(),
            max_file_bytes: 1024,
            default_quota_bytes: 4096,
            trust_proxy: false,
            rate_ip_per_min: 30,
            rate_account_per_min: 10,
            max_sockets_per_account: 32,
            host_worker_bin: None,
            host_worker_eager: false,
            host_worker_max_rooms: 64,
            host_worker_require_sandbox: false,
            web_dir: None,
        };
        let out = format!("{cfg:?}");
        assert!(out.contains("<redacted>"));
        assert!(!out.contains("supersecretpw"));
    }
}
