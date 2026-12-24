//! Tests with the REAL host worker (the Dart binary). They run only when `HOST_WORKER_BIN` names
//! it (CI builds it first; see .github/workflows/ci.yml) and are skipped, with a note, otherwise.
//! The second one also needs `DATABASE_URL`.
//!
//! Not covered: a guest that speaks the app's session protocol (the sealed hello/welcome/ops). That
//! needs the app's guest code, so these tests send raw frames only and check what the server and
//! the worker do with them (the note file, the metadata, the room's life).

mod common;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use common::{close_code, open, send_binary};
use notation_server::app::{AppState, router};
use notation_server::auth::{AuthKey, Mode, NewAccount, insert_account, insert_device};
use notation_server::config::Config;
use notation_server::db;
use notation_server::ids::{AccountId, StorePath};
use notation_server::worker::codec::{Message, Read, read_message, write_message};
use notation_server::worker::{
    JoinRequest, Launcher, PeerOut, ProcessLauncher, SavedEvent, SavedFn, SavedOutcome,
    ServerSecret, WorkerConfig, Workers,
};
use sha2::{Digest, Sha256};
use tokio::time::timeout;
use tower::ServiceExt;

fn worker_bin() -> Option<PathBuf> {
    let bin = std::env::var_os("HOST_WORKER_BIN").filter(|v| !v.is_empty());
    if bin.is_none() {
        eprintln!("HOST_WORKER_BIN is not set: skipping this test with the real worker");
    }
    bin.map(PathBuf::from)
}

async fn eventually(check: impl Fn() -> bool) -> bool {
    for _ in 0..1000 {
        if check() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    check()
}

fn request(account: AccountId, create: bool) -> JoinRequest {
    JoinRequest {
        account,
        path: StorePath::parse("notes/n.uninote").unwrap(),
        secret: [3; 32],
        create,
        note_id: Some("note-1".into()),
        host_name: "alice".into(),
        host_uid: "server:test".into(),
        max_peers: 8,
        queue: 64,
        max_bytes: None,
        backup: None,
    }
}

#[tokio::test]
async fn the_real_worker_hosts_a_room_writes_the_note_and_survives_garbage() {
    let Some(bin) = worker_bin() else { return };
    let root = tempfile::tempdir().unwrap();
    let seen: Arc<Mutex<Vec<SavedEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let saved: SavedFn = Arc::new(move |ev| {
        sink.lock().unwrap().push(ev);
        Box::pin(async { SavedOutcome::Recorded })
    });
    let launcher = ProcessLauncher {
        bin,
        root: root.path().to_path_buf(),
        max_rooms: 8,
        require_sandbox: true,
    };
    let cfg = WorkerConfig {
        hello_timeout: Duration::from_secs(30),
        open_timeout: Duration::from_secs(60),
        ..WorkerConfig::default()
    };
    let workers = Workers::new(cfg, Some(Arc::new(launcher)), saved);
    let account = AccountId::new();
    let disk = root
        .path()
        .join(account.to_string())
        .join("notes/n.uninote");

    // open (create); a second peer sends garbage: the worker may end that peer's link, but the
    // room and the other peer carry on
    let mut steady = workers.join(request(account, true)).await.expect("join");
    assert!(workers.usable());
    assert!(workers.is_open(account, &StorePath::parse("notes/n.uninote").unwrap()));
    let rude = workers.join(request(account, true)).await.expect("join");
    rude.send(vec![0xff; 200]).await.expect("send");
    rude.send(Vec::new()).await.expect("send");
    rude.send(b"{\"not\":\"a sealed message\"}".to_vec())
        .await
        .expect("send");
    let closed = timeout(Duration::from_millis(1500), async {
        loop {
            match steady.recv().await {
                Some(PeerOut::Close { code, reason }) => return Some((code, reason)),
                Some(PeerOut::Frame(_)) => {}
                None => return None,
            }
        }
    })
    .await;
    assert!(
        closed.is_err(),
        "garbage from another peer must not end the room: {closed:?}"
    );
    assert_eq!(workers.room_count(), 1);
    drop(rude);
    assert_eq!(workers.room_count(), 1, "one peer is still in");
    let session = steady;

    // the last peer leaves: the worker writes the note and the server hears about it
    drop(session);
    assert!(
        eventually(|| !seen.lock().unwrap().is_empty()).await,
        "saved arrives"
    );
    assert!(eventually(|| workers.room_count() == 0).await);
    let first = seen.lock().unwrap()[0].clone();
    assert_eq!(first.account, account);
    assert_eq!(first.path.as_str(), "notes/n.uninote");
    let bytes = std::fs::read(&disk).expect("the note exists");
    assert!(!bytes.is_empty());
    assert_eq!(first.size, bytes.len() as u64);

    // the same note opens again from the file (create off) and closes again unchanged
    let second = workers.join(request(account, false)).await.expect("rejoin");
    drop(second);
    assert!(eventually(|| workers.room_count() == 0).await);
    assert_eq!(
        std::fs::read(&disk).unwrap(),
        bytes,
        "an unchanged note is not rewritten"
    );

    assert_eq!(workers.status().confined, Some(true));
    workers.shutdown().await;

    // The worker of one account is told to open the note of another: the kernel refuses it the
    // file, which the other account's worker does open.
    let other = AccountId::new();
    let theirs = root.path().join(other.to_string()).join("notes");
    std::fs::create_dir_all(&theirs).unwrap();
    std::fs::write(theirs.join("n.uninote"), &bytes).unwrap();
    let launcher = ProcessLauncher {
        bin: worker_bin().unwrap(),
        root: root.path().to_path_buf(),
        max_rooms: 8,
        require_sandbox: true,
    };
    assert_eq!(answer(&launcher, account, account).await, "room_opened");
    assert_eq!(answer(&launcher, other, other).await, "room_opened");
    assert_eq!(answer(&launcher, account, other).await, "error");
}

/// What the worker of `mine` answers when it is told to open the note of `whose`.
async fn answer(launcher: &ProcessLauncher, mine: AccountId, whose: AccountId) -> String {
    let mut worker = launcher.launch(Some(mine)).await.expect("launch");
    assert!(worker.confined);
    let open = Message::new(
        "open_room",
        serde_json::json!({
            "room": "r",
            "path": format!("{whose}/notes/n.uninote"),
            "secret": URL_SAFE_NO_PAD.encode([3u8; 32]),
            "create": false,
            "host_name": "alice",
            "host_uid": "server:test",
        }),
        Vec::new(),
    );
    let hello = Message::new("hello", serde_json::json!({"protocol": 1}), Vec::new());
    write_message(&mut worker.writer, &hello).await.unwrap();
    write_message(&mut worker.writer, &open).await.unwrap();
    timeout(Duration::from_secs(60), async {
        loop {
            match read_message(&mut worker.reader, 1 << 26).await.unwrap() {
                Read::Message(m) if m.kind() == "hello" => {}
                Read::Message(m) => {
                    eprintln!("answer: {} {:?}", m.kind(), m.header);
                    return m.kind().to_owned();
                }
                _ => panic!("the worker ended"),
            }
        }
    })
    .await
    .expect("an answer")
}

fn test_config(dir: &std::path::Path, url: &str, bin: PathBuf) -> Config {
    Config {
        database_url: url.to_owned(),
        data_dir: dir.to_path_buf(),
        bind: "127.0.0.1:0".into(),
        max_file_bytes: 8 * 1024 * 1024,
        default_quota_bytes: 8 * 1024 * 1024,
        trust_proxy: false,
        rate_ip_per_min: 10_000,
        rate_account_per_min: 10_000,
        max_sockets_per_account: 32,
        host_worker_bin: Some(bin),
        host_worker_eager: false,
        host_worker_max_rooms: 8,
        host_worker_require_sandbox: true,
        web_dir: None,
    }
}

#[tokio::test]
async fn the_real_worker_behind_the_real_router_opens_saves_and_closes_a_note() {
    let Some(bin) = worker_bin() else { return };
    let Ok(url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL is not set: skipping this database test");
        return;
    };
    let schema = format!("t_{}", uuid::Uuid::new_v4().simple());
    let admin_pool = db::connect(&url, None).await.expect("connect");
    sqlx::query(&format!("CREATE SCHEMA \"{schema}\""))
        .execute(&admin_pool)
        .await
        .expect("schema");
    admin_pool.close().await;
    let pool = db::connect(&url, Some(&schema)).await.expect("connect");
    db::migrate(&pool).await.expect("migrate");
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = test_config(dir.path(), &url, bin);
    std::fs::create_dir_all(cfg.store_dir()).expect("store dir");
    let state = AppState::new(pool.clone(), cfg.clone())
        .with_server_secret(ServerSecret::from_bytes([1; 32]));
    // (start the worker now, so the first connection does not wait for a cold start)
    state.workers.warm_up().await;
    assert!(state.workers.usable());
    let app = router(state);

    let mut conn = pool.acquire().await.expect("conn");
    let key = AuthKey::parse(&URL_SAFE_NO_PAD.encode([9u8; 32])).expect("key");
    let id = insert_account(
        &mut conn,
        &NewAccount {
            username: "alice",
            key: &key,
            mode: Mode::Transparent,
            is_admin: false,
            quota_bytes: 8 * 1024 * 1024,
            keybag: b"kb",
            keybag_version: 1,
            share_public_key: None,
        },
    )
    .await
    .expect("account");
    let (_, token) = insert_device(&mut conn, id, "dev").await.expect("device");
    drop(conn);
    let token = token.expose().to_owned();
    let auth = format!("Bearer {token}");

    // the first start of the real worker may be slow (cold start of a Dart AOT binary)
    let path = "/api/room/live/n.uninote?create=1&note_id=note-1";
    let headers = [("authorization", auth.as_str())];
    let mut steady = timeout(Duration::from_secs(90), open(&app, path, &headers, &[]))
        .await
        .expect("in time")
        .expect("upgrade")
        .0;
    let mut rude = open(&app, path, &headers, &[]).await.expect("upgrade").0;
    // garbage: the worker may end that peer's link (or ignore it); the room and the other peer
    // stay, and the server itself does not close anybody
    send_binary(&mut rude, &[0xff; 64]).await;
    send_binary(&mut rude, b"").await;
    let closed = timeout(Duration::from_millis(1500), close_code(&mut steady)).await;
    assert!(
        closed.is_err(),
        "the other peer must stay connected: {closed:?}"
    );
    drop(rude);
    drop(steady);

    // the note the worker wrote shows up in the store API, with the ETag of its content
    let mut entry = None;
    for _ in 0..500 {
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/store/list?dir=live")
                    .header("authorization", &auth)
                    .body(axum::body::Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("body");
        let j: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        if let Some(e) = j["entries"].as_array().and_then(|e| e.first()) {
            entry = Some(e.clone());
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let entry = entry.expect("the note is in the store listing");
    assert_eq!(entry["name"], "n.uninote");
    let on_disk = std::fs::read(cfg.store_dir().join(id.to_string()).join("live/n.uninote"))
        .expect("the file");
    assert_eq!(entry["size"], on_disk.len());
    let expected = notation_server::ids::hex(&Sha256::digest(&on_disk));
    assert_eq!(entry["etag"], expected.as_str());
}
