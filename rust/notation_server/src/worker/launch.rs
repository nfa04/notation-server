//! How the connection to a worker comes about: a child process in production, in-memory pipes in
//! tests (see `tests/common/fake_worker.rs`).

use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::Stdio;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::process::Command;

use super::sandbox::{Reach, confined};
use crate::ids::AccountId;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A live connection to a worker.
pub struct Launched {
    /// What the worker writes (its stdout).
    pub reader: Box<dyn AsyncRead + Send + Unpin>,
    /// What the worker reads (its stdin).
    pub writer: Box<dyn AsyncWrite + Send + Unpin>,
    /// Dropped when the connection is over; for a process it is the handle that kills it.
    pub guard: Box<dyn Send>,
    /// Whether the kernel holds the worker to the files of its account.
    pub confined: bool,
}

pub trait Launcher: Send + Sync {
    /// Starts the worker of `account`; None is a worker that hosts nothing (it is asked for its version).
    fn launch(&self, account: Option<AccountId>) -> BoxFuture<'_, io::Result<Launched>>;
}

/// Starts the worker binary: `<bin> --root <root> --max-rooms <n>`.
///
/// The process runs as the same unprivileged user as the server, with an empty environment (only
/// `PATH` and `TMPDIR` are passed on), its standard error goes to the server's, and it is killed
/// when the handle is dropped (`kill_on_drop`), so it never outlives the server. Of the files under
/// `root` the kernel lets it reach only `<root>/<account>` (see [`super::sandbox`]). Memory and CPU
/// caps are the job of the container or the service manager (`MemoryMax=`, `--memory`).
pub struct ProcessLauncher {
    pub bin: PathBuf,
    pub root: PathBuf,
    pub max_rooms: u32,
    /// Start no worker where the kernel does not confine it (else it is started with a warning).
    pub require_sandbox: bool,
}

impl Launcher for ProcessLauncher {
    fn launch(&self, account: Option<AccountId>) -> BoxFuture<'_, io::Result<Launched>> {
        Box::pin(async move {
            tokio::fs::create_dir_all(&self.root).await?;
            // (the worker starts in another directory: relative paths would mean something else there)
            let root = tokio::fs::canonicalize(&self.root).await?;
            let bin = tokio::fs::canonicalize(&self.bin).await?;
            let mut reach = Reach::of_program(&bin, &root).inspect_err(|e| {
                tracing::error!(error = %e, "a host worker could not be confined");
            })?;
            if let Some(account) = account {
                // (the rule is about the directory that is there now, so it is made before)
                let own = root.join(account.to_string());
                tokio::fs::create_dir_all(&own).await?;
                reach.write.push(own);
            }
            let mut cmd = Command::new(&bin);
            cmd.arg("--root")
                .arg(&root)
                .arg("--max-rooms")
                .arg(self.max_rooms.to_string())
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .kill_on_drop(true)
                .env_clear()
                .current_dir(&root);
            for name in ["PATH", "TMPDIR"] {
                if let Some(v) = std::env::var_os(name) {
                    cmd.env(name, v);
                }
            }
            let required = self.require_sandbox;
            let (mut child, confined) = confined(reach, move |enforced| {
                if !enforced && required {
                    tracing::error!(
                        "this system cannot confine the host worker (no Landlock) and \
                         HOST_WORKER_SANDBOX=require is set: it is not started"
                    );
                    return Err(io::Error::other("no sandbox"));
                }
                if !enforced {
                    tracing::warn!(
                        "this system cannot confine the host worker (no Landlock): \
                         it could read the files of every account"
                    );
                }
                Ok((cmd.spawn()?, enforced))
            })
            .await?;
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
                confined,
            })
        })
    }
}
