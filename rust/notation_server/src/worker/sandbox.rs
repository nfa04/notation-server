//! What a host worker may reach on the disk, enforced by the kernel (Landlock, Linux 5.13 on).
//!
//! A worker gets the directory of its own account, and to read what its program needs to run (its
//! libraries, the time zones). Everything else is refused by the kernel, whatever code the worker
//! runs: the other accounts' files, `server_secret`, the blind rooms. It can make files and
//! directories in its account's directory, but no symbolic links, which the server might follow.
//!
//! `/proc` can be read but not listed: a program finds the bounds of its stack in
//! `/proc/self/maps`, and a rule for that one file cannot be made before the process exists. What
//! matters there stays closed all the same, because Landlock also forbids looking into processes
//! outside of the sandbox: the environment of the server (it has the database password), its
//! memory and its open files.
//!
//! Landlock binds the thread that asks for it and every process started from that thread, for good.
//! So a worker is started from a thread made for it, which ends right after: the server itself stays
//! as it is, and no code runs between `fork` and `exec` (which would need `unsafe`).

use std::io;
use std::path::{Path, PathBuf};

/// What a program needs of the system to run, to read (and to load as code). Missing ones are left out.
const SYSTEM: &[&str] = &[
    "/lib",
    "/lib64",
    "/usr/lib",
    "/usr/lib64",
    "/etc/ld.so.cache",
    "/etc/localtime",
    "/usr/share/zoneinfo",
    "/sys/devices/system/cpu",
    "/dev/null",
    "/dev/urandom",
];

/// The places a confined process may reach; everything else is refused.
#[derive(Clone, Debug, Default)]
pub struct Reach {
    /// To read and to run.
    pub read: Vec<PathBuf>,
    /// To read and to change.
    pub write: Vec<PathBuf>,
    /// To read only by whoever knows the exact path: directories cannot be listed.
    pub unlisted: Vec<PathBuf>,
}

impl Reach {
    /// What the worker program `bin` needs, and nothing of anybody's notes. `private` is the
    /// server's data: an error if one of the places given would include it.
    pub fn of_program(bin: &Path, private: &Path) -> io::Result<Self> {
        let bin = std::fs::canonicalize(bin)?;
        let mut read: Vec<PathBuf> = SYSTEM.iter().map(PathBuf::from).collect();
        // (`dart build cli` puts the libraries of the worker in `lib` beside its `bin`)
        if let Some(bundle) = bin.parent().and_then(Path::parent) {
            read.push(bundle.join("lib"));
        }
        read.push(bin);
        read.retain(|p| p.exists());
        let private = std::fs::canonicalize(private)?;
        for p in &read {
            if private.starts_with(std::fs::canonicalize(p)?) {
                return Err(io::Error::other(format!(
                    "the data directory lies in {}, which host workers may read",
                    p.display()
                )));
            }
        }
        Ok(Self {
            read,
            write: Vec::new(),
            unlisted: vec![PathBuf::from("/proc")],
        })
    }
}

/// Runs `f` on a thread of its own that can reach only `reach`, as can every process `f` starts.
/// `f` is told whether the kernel enforces it (false where it has no Landlock).
pub async fn confined<T, F>(reach: Reach, f: F) -> io::Result<T>
where
    T: Send + 'static,
    F: FnOnce(bool) -> io::Result<T> + Send + 'static,
{
    let (tx, rx) = tokio::sync::oneshot::channel();
    let runtime = tokio::runtime::Handle::current();
    // Never a thread of the runtime's pool: it would stay confined and be used for other work.
    std::thread::Builder::new()
        .name("confined".into())
        .spawn(move || {
            let _runtime = runtime.enter();
            let _ = tx.send(confine_this_thread(&reach).and_then(f));
        })?;
    rx.await
        .map_err(|_| io::Error::other("the confined thread ended early"))?
}

#[cfg(target_os = "linux")]
fn confine_this_thread(reach: &Reach) -> io::Result<bool> {
    use landlock::{
        ABI, Access, AccessFs, BitFlags, PathBeneath, PathFd, Ruleset, RulesetAttr,
        RulesetCreatedAttr, RulesetStatus,
    };
    // Every right this ABI knows is refused unless a rule gives it; an older kernel enforces the
    // ones it knows (reading, writing and making files are in the first).
    const KNOWN: ABI = ABI::V5;
    let look = AccessFs::Execute | AccessFs::ReadFile | AccessFs::ReadDir;
    let change: BitFlags<AccessFs> = AccessFs::ReadFile
        | AccessFs::ReadDir
        | AccessFs::WriteFile
        | AccessFs::Truncate
        | AccessFs::MakeReg
        | AccessFs::MakeDir
        | AccessFs::RemoveFile
        | AccessFs::RemoveDir;
    let mut rules = Ruleset::default()
        .handle_access(AccessFs::from_all(KNOWN))
        .map_err(io::Error::other)?
        .create()
        .map_err(io::Error::other)?;
    let given = [
        (&reach.read, look),
        (&reach.write, change),
        (&reach.unlisted, AccessFs::ReadFile.into()),
    ];
    for (paths, rights) in given {
        for path in paths {
            let rights = if path.is_dir() {
                rights
            } else {
                rights & AccessFs::from_file(KNOWN)
            };
            let place = PathFd::new(path).map_err(io::Error::other)?;
            rules = rules
                .add_rule(PathBeneath::new(place, rights))
                .map_err(io::Error::other)?;
        }
    }
    let status = rules.restrict_self().map_err(io::Error::other)?;
    Ok(status.ruleset != RulesetStatus::NotEnforced)
}

#[cfg(not(target_os = "linux"))]
fn confine_this_thread(_reach: &Reach) -> io::Result<bool> {
    Ok(false)
}

/// Whether workers can be confined here, tried out: a process that may reach one directory reads the
/// file in it and is refused the one beside it. (A container can be denied Landlock by its seccomp
/// profile although the kernel has it, so asking for the kernel's version would not do.)
pub async fn works_here() -> io::Result<bool> {
    let name = crate::ids::random_bytes::<8>().map_err(|_| io::Error::other("no random bytes"))?;
    let dir = std::env::temp_dir().join(format!("notation-sandbox-{}", crate::ids::hex(&name)));
    let (own, other) = (dir.join("own"), dir.join("other"));
    let made = (|| {
        for d in [&own, &other] {
            std::fs::create_dir_all(d)?;
            std::fs::write(d.join("note"), b"x")?;
        }
        Ok(())
    })();
    let outcome = match made {
        Ok(()) => {
            let reach = Reach {
                read: vec![own.clone()],
                ..Reach::default()
            };
            confined(reach, move |enforced| {
                let refused = std::fs::read(other.join("note"))
                    .is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied);
                Ok(enforced && refused && std::fs::read(own.join("note")).is_ok())
            })
            .await
        }
        Err(e) => Err(e),
    };
    let _ = std::fs::remove_dir_all(&dir);
    outcome
}
