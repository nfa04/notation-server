//! Configuration from the environment.

use std::path::PathBuf;

#[derive(Clone, Debug)]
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
    /// Rooms the worker may host at once (`HOST_WORKER_MAX_ROOMS`).
    pub host_worker_max_rooms: u32,
    /// A built web app to serve at `/` (`WEB_DIR`); unset means the server speaks only `/api`.
    pub web_dir: Option<PathBuf>,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{0} is not set")]
    Missing(&'static str),
    #[error("{0} is not a valid number")]
    BadNumber(&'static str),
}

fn number(name: &'static str, default: u64) -> Result<u64, ConfigError> {
    match std::env::var(name) {
        Ok(v) => v.trim().parse().map_err(|_| ConfigError::BadNumber(name)),
        Err(_) => Ok(default),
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
