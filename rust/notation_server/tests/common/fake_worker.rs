//! A fake host worker that speaks the worker protocol over in-memory pipes, so the supervisor and
//! the rooms can be tested without a process (and without Dart).
//!
//! Behaviour: says hello (with the configured edit-format version); `open_room` is answered with
//! `room_opened` (or `error bad_note` when the path contains `bad`); `peer_joined` is answered
//! with a `frame` containing `welcome`; a `frame` is answered with `echo:<body>`, except `kick`,
//! which is answered with `close_peer`, `claim <path>`, which is answered with a `saved` for that
//! path and a room nobody knows, and `save`, which is answered with `saved`; `close_room` writes a file of `write_bytes` bytes at the
//! note's path under `root` (when given), then answers `saved` and `room_closed`; `shutdown` is
//! answered with `bye`.
#![allow(dead_code)]

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::time::Duration;

use notation_server::ids::AccountId;
use notation_server::worker::codec::{Message, Read, read_message, write_message};
use notation_server::worker::{BoxFuture, Launched, Launcher};
use serde_json::json;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::sync::CancellationToken;

pub struct Fake {
    /// Everything the server sent, in order.
    pub log: Mutex<Vec<Message>>,
    pub launches: AtomicUsize,
    pub version: AtomicU32,
    pub fail_launch: AtomicBool,
    pub silent: AtomicBool,
    pub write_bytes: AtomicUsize,
    /// Whether `save` also writes `write_bytes` bytes to the note's file (as the real worker does).
    pub write_on_save: std::sync::atomic::AtomicBool,
    pub root: Mutex<Option<PathBuf>>,
    /// The accounts workers were started for, in order.
    pub accounts: Mutex<Vec<Option<AccountId>>>,
    current: Mutex<HashMap<Option<AccountId>, CancellationToken>>,
}

impl Fake {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            log: Mutex::new(Vec::new()),
            launches: AtomicUsize::new(0),
            version: AtomicU32::new(1),
            fail_launch: AtomicBool::new(false),
            silent: AtomicBool::new(false),
            write_bytes: AtomicUsize::new(5),
            write_on_save: std::sync::atomic::AtomicBool::new(false),
            root: Mutex::new(None),
            accounts: Mutex::new(Vec::new()),
            current: Mutex::new(HashMap::new()),
        })
    }

    pub fn launcher(self: &Arc<Self>) -> Arc<dyn Launcher> {
        Arc::new(FakeLauncher(Arc::clone(self)))
    }

    /// The running workers die (their pipes close).
    pub fn crash(&self) {
        for (_, t) in self.current.lock().unwrap().drain() {
            t.cancel();
        }
    }

    /// The worker of one account dies.
    pub fn crash_of(&self, account: AccountId) {
        if let Some(t) = self.current.lock().unwrap().remove(&Some(account)) {
            t.cancel();
        }
    }

    /// Whether the last worker started for this account still runs.
    pub fn runs(&self, account: AccountId) -> bool {
        let current = self.current.lock().unwrap();
        current
            .get(&Some(account))
            .is_some_and(|t| !t.is_cancelled())
    }

    pub fn kinds(&self) -> Vec<String> {
        let log = self.log.lock().unwrap();
        log.iter().map(|m| m.kind().to_owned()).collect()
    }

    pub fn count(&self, kind: &str) -> usize {
        self.kinds().iter().filter(|k| *k == kind).count()
    }

    pub fn messages(&self, kind: &str) -> Vec<Message> {
        let log = self.log.lock().unwrap();
        log.iter().filter(|m| m.kind() == kind).cloned().collect()
    }

    pub fn launched(&self) -> usize {
        self.launches.load(Ordering::SeqCst)
    }
}

struct FakeLauncher(Arc<Fake>);

struct Guard(CancellationToken);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl Launcher for FakeLauncher {
    fn launch(&self, account: Option<AccountId>) -> BoxFuture<'_, io::Result<Launched>> {
        Box::pin(async move {
            let fake = &self.0;
            fake.launches.fetch_add(1, Ordering::SeqCst);
            fake.accounts.lock().unwrap().push(account);
            if fake.fail_launch.load(Ordering::SeqCst) {
                return Err(io::Error::other("cannot start"));
            }
            let (srv_reader, wrk_writer) = tokio::io::duplex(1 << 20);
            let (wrk_reader, srv_writer) = tokio::io::duplex(1 << 20);
            let token = CancellationToken::new();
            fake.current.lock().unwrap().insert(account, token.clone());
            tokio::spawn(run(Arc::clone(fake), wrk_reader, wrk_writer, token.clone()));
            Ok(Launched {
                reader: Box::new(srv_reader),
                writer: Box::new(srv_writer),
                guard: Box::new(Guard(token)),
                confined: true,
            })
        })
    }
}

async fn run<R, W>(fake: Arc<Fake>, mut reader: R, mut writer: W, token: CancellationToken)
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    if fake.silent.load(Ordering::SeqCst) {
        token.cancelled().await;
        return;
    }
    let hello = Message::new(
        "hello",
        json!({
            "protocol": 1,
            "edit_format_version": fake.version.load(Ordering::SeqCst),
            "worker_version": "fake",
        }),
        Vec::new(),
    );
    if write_message(&mut writer, &hello).await.is_err() {
        return;
    }
    let mut paths = std::collections::HashMap::new();
    loop {
        let next = tokio::select! {
            n = read_message(&mut reader, 1 << 26) => n,
            () = token.cancelled() => return,
        };
        let Ok(Read::Message(m)) = next else {
            return;
        };
        fake.log.lock().unwrap().push(m.clone());
        let room = m.str("room").unwrap_or("").to_owned();
        let peer = m.str("peer").unwrap_or("").to_owned();
        let reply =
            |kind: &str, fields: serde_json::Value, body: Vec<u8>| Message::new(kind, fields, body);
        let mut out: Vec<Message> = Vec::new();
        match m.kind() {
            "open_room" => {
                let path = m.str("path").unwrap_or("").to_owned();
                // (the note's path only: the account id before it is random and can have a "bad" in it)
                if path.split_once('/').is_some_and(|(_, p)| p.contains("bad")) {
                    out.push(reply(
                        "error",
                        json!({"code": "bad_note", "message": "no", "room": room}),
                        vec![],
                    ));
                } else {
                    paths.insert(room.clone(), path);
                    out.push(reply("room_opened", json!({"room": room}), vec![]));
                }
            }
            "peer_joined" => out.push(reply(
                "frame",
                json!({"room": room, "peer": peer}),
                b"welcome".to_vec(),
            )),
            "frame" => {
                if m.body == b"save" {
                    if let Some(path) = paths.get(&room) {
                        if fake.write_on_save.load(Ordering::SeqCst) {
                            let root = fake.root.lock().unwrap().clone();
                            if let Some(root) = root {
                                let size = fake.write_bytes.load(Ordering::SeqCst);
                                let _ = std::fs::write(root.join(path), vec![b'n'; size]);
                            }
                        }
                        out.push(reply(
                            "saved",
                            json!({"room": room, "path": path, "size": 5}),
                            vec![],
                        ));
                    }
                } else if let Some(path) = m.body.strip_prefix(b"claim ") {
                    let path = String::from_utf8_lossy(path);
                    out.push(reply(
                        "saved",
                        json!({"room": "unknown", "path": path, "size": 5}),
                        vec![],
                    ));
                } else if m.body == b"kick" {
                    out.push(reply(
                        "close_peer",
                        json!({"room": room, "peer": peer, "reason": "closed"}),
                        vec![],
                    ));
                } else {
                    let mut body = b"echo:".to_vec();
                    body.extend_from_slice(&m.body);
                    out.push(reply("frame", json!({"room": room, "peer": peer}), body));
                }
            }
            "close_room" => {
                let discard = m
                    .header
                    .get("discard")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false);
                if let Some(path) = paths.remove(&room)
                    && !discard
                {
                    let root = fake.root.lock().unwrap().clone();
                    let size = fake.write_bytes.load(Ordering::SeqCst);
                    if let Some(root) = root {
                        let disk = root.join(&path);
                        if let Some(dir) = disk.parent() {
                            let _ = std::fs::create_dir_all(dir);
                        }
                        let _ = std::fs::write(&disk, vec![b'n'; size]);
                    }
                    out.push(reply(
                        "saved",
                        json!({"room": room, "path": path, "size": size}),
                        vec![],
                    ));
                }
                out.push(reply(
                    "room_closed",
                    json!({"room": room, "reason": "closed"}),
                    vec![],
                ));
            }
            "shutdown" => {
                let _ = write_message(&mut writer, &reply("bye", json!({}), vec![])).await;
                return;
            }
            _ => {}
        }
        for msg in out {
            if write_message(&mut writer, &msg).await.is_err() {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(0)).await;
    }
}
