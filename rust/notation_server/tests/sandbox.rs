//! What a confined process can reach, tried with ordinary programs. These tests fail (they do not
//! skip) on a Linux without Landlock: a sandbox nobody tests is not one.
#![cfg(target_os = "linux")]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use notation_server::worker::sandbox::{Reach, confined, works_here};

struct Store {
    _dir: tempfile::TempDir,
    data: PathBuf,
    own: PathBuf,
    other: PathBuf,
}

/// A data directory with two accounts and the server's secret.
fn store() -> Store {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().canonicalize().unwrap();
    let (own, other) = (data.join("store/a"), data.join("store/b"));
    for d in [&own, &other] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::write(d.join("note"), b"text").unwrap();
    }
    std::fs::write(data.join("server_secret"), b"secret").unwrap();
    Store {
        _dir: dir,
        data,
        own,
        other,
    }
}

/// Whether `program` succeeds, confined as the worker of the account whose directory is `own`.
async fn runs(s: &Store, program: &str, args: &[&Path]) -> bool {
    let bin = Path::new(program);
    let mut reach = Reach::of_program(bin, &s.data).unwrap();
    reach.write.push(s.own.clone());
    let mut cmd = Command::new(bin);
    // (opened here: the confined thread may not open anything for writing outside the account)
    let nowhere = std::fs::File::options()
        .write(true)
        .open("/dev/null")
        .unwrap();
    cmd.args(args)
        .stdout(nowhere.try_clone().unwrap())
        .stderr(nowhere);
    confined(reach, move |enforced| {
        assert!(enforced, "this kernel does not enforce Landlock");
        cmd.status()
    })
    .await
    .unwrap()
    .success()
}

fn cat(p: &Path) -> bool {
    let mut cmd = Command::new("/usr/bin/cat");
    cmd.arg(p).stdout(Stdio::null());
    cmd.status().unwrap().success()
}

#[tokio::test]
async fn only_the_files_of_the_own_account_can_be_read() {
    let s = store();
    let (own, other) = (s.own.join("note"), s.other.join("note"));
    let secret = s.data.join("server_secret");
    assert!(runs(&s, "/usr/bin/cat", &[&own]).await);
    // (this process stands for the server)
    let server = PathBuf::from(format!("/proc/{}", std::process::id()));
    let environment = server.join("environ");
    let memory = server.join("maps");
    let through = server.join("root").join(other.strip_prefix("/").unwrap());
    for p in [
        other.as_path(),
        secret.as_path(),
        Path::new("/etc/passwd"),
        environment.as_path(),
        memory.as_path(),
        through.as_path(),
    ] {
        assert!(cat(p), "{} is readable without the sandbox", p.display());
        assert!(!runs(&s, "/usr/bin/cat", &[p]).await, "{}", p.display());
    }
    assert!(runs(&s, "/usr/bin/ls", &[&s.own]).await);
    assert!(!runs(&s, "/usr/bin/ls", &[&s.other]).await);
    assert!(!runs(&s, "/usr/bin/ls", &[&s.data.join("store")]).await);
    // of the processes it sees itself (programs need that to start)
    assert!(runs(&s, "/usr/bin/cat", &[Path::new("/proc/self/maps")]).await);
    assert!(!runs(&s, "/usr/bin/ls", &[Path::new("/proc")]).await);
    assert!(!runs(&s, "/usr/bin/ls", &[&server.join("fd")]).await);
}

#[tokio::test]
async fn files_are_made_only_in_the_own_account_and_links_nowhere() {
    let s = store();
    let (tmp, note) = (s.own.join("sub/n.tmp"), s.own.join("sub/n"));
    assert!(runs(&s, "/usr/bin/mkdir", &[&s.own.join("sub")]).await);
    assert!(runs(&s, "/usr/bin/cp", &[&s.own.join("note"), &tmp]).await);
    assert!(runs(&s, "/usr/bin/mv", &[&tmp, &note]).await);
    assert_eq!(std::fs::read(&note).unwrap(), b"text");

    let from = s.own.join("note");
    assert!(!runs(&s, "/usr/bin/cp", &[&from, &s.other.join("new")]).await);
    assert!(!runs(&s, "/usr/bin/cp", &[&from, &s.other.join("note")]).await);
    assert!(!runs(&s, "/usr/bin/mv", &[&from, &s.other.join("new")]).await);
    assert!(!runs(&s, "/usr/bin/rm", &[&s.other.join("note")]).await);
    let link = s.own.join("link");
    let symbolic = Path::new("-s");
    assert!(!runs(&s, "/usr/bin/ln", &[symbolic, &s.other.join("note"), &link]).await);
    assert!(!runs(&s, "/usr/bin/ln", &[&s.other.join("note"), &link]).await);
    assert_eq!(std::fs::read(s.other.join("note")).unwrap(), b"text");
}

#[tokio::test]
async fn the_server_itself_stays_as_it_is() {
    let s = store();
    assert!(works_here().await.unwrap());
    // (also on the threads of the pool)
    for _ in 0..8 {
        let p = s.other.join("note");
        let read = tokio::task::spawn_blocking(move || std::fs::read(p)).await;
        assert_eq!(read.unwrap().unwrap(), b"text");
    }
}

#[test]
fn a_data_directory_inside_a_readable_place_is_refused() {
    let bundle = tempfile::tempdir().unwrap();
    let bin = bundle.path().join("bin/worker");
    let data = bundle.path().join("lib/data");
    std::fs::create_dir_all(bin.parent().unwrap()).unwrap();
    std::fs::create_dir_all(&data).unwrap();
    std::fs::write(&bin, b"").unwrap();
    assert!(Reach::of_program(&bin, &data).is_err());
    assert!(Reach::of_program(&bin, bundle.path()).is_ok());
}
