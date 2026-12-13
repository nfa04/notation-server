//! How the connection to a worker comes about: a child process in production, in-memory pipes in
//! tests (see `tests/common/fake_worker.rs`).

use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::Stdio;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::process::Command;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A live connection to a worker.
pub struct Launched {
    /// What the worker writes (its stdout).
    pub reader: Box<dyn AsyncRead + Send + Unpin>,
    /// What the worker reads (its stdin).
    pub writer: Box<dyn AsyncWrite + Send + Unpin>,
    /// Dropped when the connection is over; for a process it is the handle that kills it.
    pub guard: Box<dyn Send>,
}

pub trait Launcher: Send + Sync {
    fn launch(&self) -> BoxFuture<'_, io::Result<Launched>>;
}

/// Starts the worker binary: `<bin> --root <root> --max-rooms <n>`.
///
/// The process runs as the same unprivileged user as the server, with an empty environment (only
/// `PATH` and `TMPDIR` are passed on), its standard error goes to the server's, and it is killed
/// when the handle is dropped (`kill_on_drop`), so it never outlives the server. Memory and CPU
/// caps are the job of the container or the service manager (`MemoryMax=`, `--memory`).
pub struct ProcessLauncher {
    pub bin: PathBuf,
    pub root: PathBuf,
    pub max_rooms: u32,
}

impl Launcher for ProcessLauncher {
    fn launch(&self) -> BoxFuture<'_, io::Result<Launched>> {
        Box::pin(async move {
            tokio::fs::create_dir_all(&self.root).await?;
            let mut cmd = Command::new(&self.bin);
            cmd.arg("--root")
                .arg(&self.root)
                .arg("--max-rooms")
                .arg(self.max_rooms.to_string())
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .kill_on_drop(true)
                .env_clear()
                .current_dir(&self.root);
            for name in ["PATH", "TMPDIR"] {
                if let Some(v) = std::env::var_os(name) {
                    cmd.env(name, v);
                }
            }
            let mut child = cmd.spawn()?;
            let stdin = child
                .stdin
                .take()
                .ok_or_else(|| io::Error::other("no stdin"))?;
            let stdout = child
                .stdout
                .take()
                .ok_or_else(|| io::Error::other("no stdout"))?;
            Ok(Launched {
                reader: Box::new(stdout),
                writer: Box::new(stdin),
                guard: Box::new(child),
            })
        })
    }
}
