//! Tests of the transparent live rooms (`/api/room/...`, `/api/room-invite`) on the real router,
//! with a fake worker on in-memory pipes. The tests that need PostgreSQL read DATABASE_URL and
//! skip (with a note) when it is not set; each works in a schema of its own.

mod common;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use common::fake_worker::Fake;
use common::{WAIT, close_code, next_binary, open, send_binary};
use notation_server::app::{AppState, router};
use notation_server::auth::{AuthKey, Mode, NewAccount, insert_account, insert_device};
use notation_server::config::Config;
use notation_server::db;
use notation_server::ids::AccountId;
use notation_server::worker::meta::record_saved;
use notation_server::worker::{SavedFn, ServerSecret, WorkerConfig, Workers};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tower::ServiceExt;

struct App {
    router: Router,
    pool: PgPool,
    fake: Arc<Fake>,
    workers: Arc<Workers>,
    _dir: tempfile::TempDir,
}

fn test_config(dir: &std::path::Path, url: &str) -> Config {
    Config {
        database_url: url.to_owned(),
        data_dir: dir.to_path_buf(),
        bind: "127.0.0.1:0".into(),
        max_file_bytes: 1024 * 1024,
        default_quota_bytes: 1024 * 1024,
        trust_proxy: false,
        rate_ip_per_min: 10_000,
        rate_account_per_min: 10_000,
        max_sockets_per_account: 32,
        host_worker_bin: None,
        host_worker_eager: false,
        host_worker_max_rooms: 8,
        host_worker_require_sandbox: false,
        web_dir: None,
    }
}

fn fast() -> WorkerConfig {
    WorkerConfig {
        hello_timeout: Duration::from_millis(500),
        open_timeout: Duration::from_secs(3),
        backoff_base: Duration::from_millis(150),
        backoff_max: Duration::from_millis(400),
        ..WorkerConfig::default()
    }
}

fn workers_for(pool: &PgPool, cfg: &Config, fake: Option<&Arc<Fake>>) -> Arc<Workers> {
    let (pool, cfg) = (pool.clone(), Arc::new(cfg.clone()));
    let saved: SavedFn = Arc::new(move |ev| {
        let (pool, cfg) = (pool.clone(), Arc::clone(&cfg));
        Box::pin(async move { record_saved(&pool, &cfg, &ev).await })
    });
    Workers::new(fast(), fake.map(Fake::launcher), saved)
}

/// An app on a fresh schema with the fake worker, or None (with a note) without a database.
async fn setup(with_worker: bool) -> Option<App> {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL is not set: skipping this database test");
        return None;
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
    let cfg = test_config(dir.path(), &url);
    let fake = Fake::new();
    *fake.root.lock().unwrap() = Some(cfg.store_dir());
    let workers = workers_for(&pool, &cfg, with_worker.then_some(&fake));
    let state = AppState::new(pool.clone(), cfg)
        .with_workers(Arc::clone(&workers))
        .with_server_secret(ServerSecret::from_bytes([5; 32]));
    Some(App {
        router: router(state),
        pool,
        fake,
        workers,
        _dir: dir,
    })
}

/// Makes an account directly in the database; returns its id and one device token.
async fn account(app: &App, name: &str, mode: Mode) -> (AccountId, String) {
    let mut conn = app.pool.acquire().await.expect("conn");
    let key = AuthKey::parse(&URL_SAFE_NO_PAD.encode([name.len() as u8; 32])).expect("key");
    let id = insert_account(
        &mut conn,
        &NewAccount {
            username: name,
            key: &key,
            mode,
            is_admin: false,
            quota_bytes: 1024 * 1024,
            keybag: b"kb",
            keybag_version: 1,
            share_public_key: None,
        },
    )
    .await
    .expect("account");
    let (_, token) = insert_device(&mut conn, id, "dev").await.expect("device");
    (id, token.expose().to_owned())
}

async fn another_device(app: &App, id: AccountId) -> String {
    let mut conn = app.pool.acquire().await.expect("conn");
    let (_, token) = insert_device(&mut conn, id, "second")
        .await
        .expect("device");
    token.expose().to_owned()
}

struct Reply {
    status: StatusCode,
    body: Vec<u8>,
    headers: axum::http::HeaderMap,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }
}

async fn http(app: &App, method: &str, uri: &str, token: Option<&str>, body: &[u8]) -> Reply {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    if method == "POST" {
        req = req.header("content-type", "application/json");
    }
    let resp = app
        .router
        .clone()
        .oneshot(req.body(Body::from(body.to_vec())).expect("request"))
        .await
        .expect("response");
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body")
        .to_vec();
    Reply {
        status,
        body,
        headers,
    }
}

async fn put_note(app: &App, token: &str, path: &str, bytes: &[u8]) {
    let uri = format!("/api/store/file/{}", path.replace(' ', "%20"));
    let r = http(app, "PUT", &uri, Some(token), bytes).await;
    assert_eq!(r.status, StatusCode::OK);
}

fn bearer(token: &str) -> [(&'static str, String); 1] {
    [("authorization", format!("Bearer {token}"))]
}

async fn ws(app: &App, path: &str, token: &str) -> Result<common::Client, u16> {
    let h = bearer(token);
    let headers: Vec<(&str, &str)> = h.iter().map(|(k, v)| (*k, v.as_str())).collect();
    open(&app.router, path, &headers, &[]).await.map(|c| c.0)
}

async fn eventually(check: impl Fn() -> bool) -> bool {
    let end = tokio::time::Instant::now() + WAIT;
    while tokio::time::Instant::now() < end {
        if check() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    check()
}

fn sha_hex(bytes: &[u8]) -> String {
    notation_server::ids::hex(&Sha256::digest(bytes))
}

// ---- no database needed ---------------------------------------------------------------------

fn lazy_router() -> Router {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://nobody@127.0.0.1:1/none")
        .expect("lazy pool");
    let dir = std::env::temp_dir().join("notation-server-transparent-nodb");
    let cfg = test_config(&dir, "postgres://nobody@127.0.0.1:1/none");
    router(AppState::new(pool, cfg))
}

#[tokio::test]
async fn the_room_endpoints_refuse_a_missing_or_bad_token_before_anything_else() {
    let r = lazy_router();
    assert_eq!(
        open(&r, "/api/room/a.uninote", &[], &[]).await.err(),
        Some(401)
    );
    let bad = [("authorization", "Bearer nope")];
    assert_eq!(
        open(&r, "/api/room/a.uninote", &bad, &[]).await.err(),
        Some(401)
    );
    let proto = ["notation-token.nope"];
    assert_eq!(
        open(&r, "/api/room/a.uninote", &[], &proto).await.err(),
        Some(401)
    );
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/room-invite?path=a.uninote")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn info_does_not_offer_transparent_rooms_without_a_worker() {
    let resp = lazy_router()
        .oneshot(
            Request::builder()
                .uri("/api/info")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body");
    let j: Value = serde_json::from_slice(&body).expect("json");
    let features = j["features"].as_array().expect("features");
    assert!(!features.iter().any(|f| f == "transparent_rooms"));
}

// ---- with the database ----------------------------------------------------------------------

#[tokio::test]
async fn a_blind_account_is_refused_with_409() {
    let Some(app) = setup(true).await else { return };
    let (_, token) = account(&app, "blindy", Mode::Blind).await;
    put_note(&app, &token, "a.uninote", b"abc").await;
    assert_eq!(
        ws(&app, "/api/room/a.uninote", &token).await.err(),
        Some(409)
    );
    let r = http(
        &app,
        "GET",
        "/api/room-invite?path=a.uninote",
        Some(&token),
        b"",
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let body = r.json();
    assert_eq!(body["mode"], "blind");
    assert_eq!(body["room_path"], "/api/blind-room/a.uninote");
    assert!(body["secret"].is_null());
    assert_eq!(app.fake.launched(), 0, "the worker was never needed");
}

#[tokio::test]
async fn without_a_usable_worker_the_room_answers_503_and_info_hides_the_feature() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (_, token) = account(&app, "alice", Mode::Transparent).await;
    put_note(&app, &token, "a.uninote", b"abc").await;
    assert_eq!(
        ws(&app, "/api/room/a.uninote", &token).await.err(),
        Some(503)
    );
    let r = http(
        &app,
        "GET",
        "/api/room-invite?path=a.uninote",
        Some(&token),
        b"",
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let body = r.json();
    assert_eq!(body["mode"], "blind");
    assert_eq!(body["fallback"], true);
    assert_eq!(body["fallback_reason"], "worker_unavailable");
    assert_eq!(body["room_path"], "/api/blind-room/a.uninote");
    assert!(body["secret"].is_string());
    let info = http(&app, "GET", "/api/info", None, b"").await.json();
    assert!(
        !info["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == "transparent_rooms")
    );
    assert!(
        info["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == "blind_rooms")
    );
}

#[tokio::test]
async fn a_version_mismatch_answers_503_and_info_hides_the_feature() {
    let Some(app) = setup(true).await else { return };
    app.fake
        .version
        .store(7, std::sync::atomic::Ordering::SeqCst);
    let (_, token) = account(&app, "alice", Mode::Transparent).await;
    put_note(&app, &token, "a.uninote", b"abc").await;
    assert_eq!(
        ws(&app, "/api/room/a.uninote", &token).await.err(),
        Some(503)
    );
    let info = http(&app, "GET", "/api/info", None, b"").await.json();
    assert!(
        !info["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == "transparent_rooms")
    );
}

#[tokio::test]
async fn info_offers_the_feature_when_a_worker_is_usable() {
    let Some(app) = setup(true).await else { return };
    let info = http(&app, "GET", "/api/info", None, b"").await.json();
    assert!(
        info["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == "transparent_rooms")
    );
}

#[tokio::test]
async fn frames_reach_the_worker_and_replies_reach_the_peer() {
    let Some(app) = setup(true).await else { return };
    let (id, token) = account(&app, "alice", Mode::Transparent).await;
    put_note(&app, &token, "notes/a b.uninote", b"abc").await;
    // two devices of the same account; one uses the browser subprotocol
    let second = another_device(&app, id).await;
    let mut a = ws(&app, "/api/room/notes/a%20b.uninote", &token)
        .await
        .expect("upgrade");
    let protocols = [format!("notation-token.{second}")];
    let p: Vec<&str> = protocols.iter().map(String::as_str).collect();
    let (mut b, chosen) = open(&app.router, "/api/room/notes/a%20b.uninote", &[], &p)
        .await
        .expect("upgrade");
    assert_eq!(chosen.as_deref(), Some(p[0]));
    assert_eq!(next_binary(&mut a).await.unwrap(), b"welcome");
    assert_eq!(next_binary(&mut b).await.unwrap(), b"welcome");
    send_binary(&mut a, b"one").await;
    assert_eq!(next_binary(&mut a).await.unwrap(), b"echo:one");
    send_binary(&mut b, b"two").await;
    assert_eq!(next_binary(&mut b).await.unwrap(), b"echo:two");

    let opens = app.fake.messages("open_room");
    assert_eq!(opens.len(), 1);
    assert_eq!(
        opens[0].str("path").unwrap(),
        format!("{id}/notes/a b.uninote")
    );
    assert_eq!(opens[0].header["create"], false);
    assert_eq!(opens[0].str("host_name"), Some("alice"));
}

#[tokio::test]
async fn the_invite_secret_is_the_one_the_worker_gets() {
    let Some(app) = setup(true).await else { return };
    let (_, token) = account(&app, "alice", Mode::Transparent).await;
    let (_, other) = account(&app, "carol", Mode::Transparent).await;
    put_note(&app, &token, "a.uninote", b"abc").await;
    put_note(&app, &token, "d/b.uninote", b"abc").await;
    put_note(&app, &other, "a.uninote", b"abc").await;
    let get = |t: &str, p: &str| {
        let uri = format!("/api/room-invite?path={p}");
        let t = t.to_owned();
        let app = &app;
        async move { http(app, "GET", &uri, Some(&t), b"").await }
    };
    let one = get(&token, "a.uninote").await;
    assert_eq!(one.status, StatusCode::OK);
    let j = one.json();
    assert_eq!(j["path"], "a.uninote");
    assert_eq!(j["room_path"], "/api/room/a.uninote");
    assert_eq!(j["frames"], "binary");
    assert_eq!(j["token_subprotocol_prefix"], "notation-token.");
    let secret = j["secret"].as_str().unwrap().to_owned();
    assert_eq!(secret.len(), 43);
    // stable, and different for another note and for another account's note of the same path
    assert_eq!(
        get(&token, "a.uninote").await.json()["secret"],
        secret.as_str()
    );
    assert_ne!(
        get(&token, "d/b.uninote").await.json()["secret"],
        secret.as_str()
    );
    assert_ne!(
        get(&other, "a.uninote").await.json()["secret"],
        secret.as_str()
    );
    assert_eq!(
        get(&token, "d/b.uninote").await.json()["room_path"],
        "/api/room/d/b.uninote"
    );
    // a missing note and a bad path
    assert_eq!(
        get(&token, "missing.uninote").await.status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(get(&token, "..%2Fx").await.status, StatusCode::BAD_REQUEST);

    let _c = ws(&app, "/api/room/a.uninote", &token)
        .await
        .expect("upgrade");
    let opens = app.fake.messages("open_room");
    assert_eq!(opens[0].str("secret"), Some(secret.as_str()));
}

#[tokio::test]
async fn a_missing_note_is_404_unless_it_is_made_and_a_bad_path_is_400() {
    let Some(app) = setup(true).await else { return };
    let (id, token) = account(&app, "alice", Mode::Transparent).await;
    assert_eq!(
        ws(&app, "/api/room/new.uninote", &token).await.err(),
        Some(404)
    );
    assert_eq!(
        ws(&app, "/api/room/a/../b.uninote", &token).await.err(),
        Some(400)
    );
    assert_eq!(
        ws(&app, "/api/room/new.uninote?note_id=bad%20id", &token)
            .await
            .err(),
        Some(400)
    );
    assert_eq!(app.fake.count("open_room"), 0);

    let c = ws(&app, "/api/room/new.uninote?create=1&note_id=n-1", &token)
        .await
        .expect("upgrade");
    let opens = app.fake.messages("open_room");
    assert_eq!(opens[0].header["create"], true);
    assert_eq!(opens[0].str("note_id"), Some("n-1"));
    assert_eq!(
        opens[0].str("path"),
        Some(format!("{id}/new.uninote").as_str())
    );
    // the last peer leaves: the note the worker made appears in the store API
    drop(c);
    let listed = async {
        for _ in 0..200 {
            let r = http(&app, "GET", "/api/store/list", Some(&token), b"").await;
            if r.json()["entries"]
                .as_array()
                .is_some_and(|e| !e.is_empty())
            {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    };
    assert!(listed.await, "the new note shows up in the listing");
}

#[tokio::test]
async fn another_accounts_note_is_unreachable() {
    let Some(app) = setup(true).await else { return };
    let (_, alice) = account(&app, "alice", Mode::Transparent).await;
    let (bob_id, bob) = account(&app, "bobby", Mode::Transparent).await;
    put_note(&app, &alice, "secret.uninote", b"alice's").await;
    // bob names the same path: it is looked up in bob's own store, where there is none
    assert_eq!(
        ws(&app, "/api/room/secret.uninote", &bob).await.err(),
        Some(404)
    );
    let r = http(
        &app,
        "GET",
        "/api/room-invite?path=secret.uninote",
        Some(&bob),
        b"",
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    // traversal into the other account's directory
    for p in ["../x/secret.uninote", "%2E%2E/x/secret.uninote"] {
        assert_eq!(
            ws(&app, &format!("/api/room/{p}"), &bob).await.err(),
            Some(400),
            "{p}"
        );
    }
    // whatever bob opens lives under his own account id
    put_note(&app, &bob, "secret.uninote", b"bob's").await;
    let _c = ws(&app, "/api/room/secret.uninote", &bob)
        .await
        .expect("upgrade");
    let opens = app.fake.messages("open_room");
    assert_eq!(opens.len(), 1);
    assert_eq!(
        opens[0].str("path"),
        Some(format!("{bob_id}/secret.uninote").as_str())
    );
}

#[tokio::test]
async fn the_last_peer_leaving_closes_the_room_and_the_store_sees_the_new_file() {
    let Some(app) = setup(true).await else { return };
    let (_, token) = account(&app, "alice", Mode::Transparent).await;
    put_note(&app, &token, "a.uninote", b"old").await;
    app.fake
        .write_bytes
        .store(7, std::sync::atomic::Ordering::SeqCst);
    let c = ws(&app, "/api/room/a.uninote", &token)
        .await
        .expect("upgrade");
    drop(c);
    assert!(eventually(|| app.fake.count("close_room") == 1).await);
    let expected = sha_hex(&[b'n'; 7]);
    let mut seen = None;
    for _ in 0..300 {
        let r = http(&app, "GET", "/api/store/list", Some(&token), b"").await;
        let e = r.json()["entries"][0].clone();
        if e["size"] == 7 {
            seen = Some(e);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let e = seen.expect("the new size shows up");
    assert_eq!(e["etag"], expected.as_str());
    let got = http(&app, "GET", "/api/store/file/a.uninote", Some(&token), b"").await;
    assert_eq!(got.body, vec![b'n'; 7]);
    assert_eq!(got.headers["etag"], format!("\"{expected}\""));
    assert!(eventually(|| app.workers.room_count() == 0).await);
}

#[tokio::test]
async fn a_write_over_the_quota_is_refused_and_ends_the_room() {
    let Some(app) = setup(true).await else { return };
    let (_, token) = account(&app, "alice", Mode::Transparent).await;
    put_note(&app, &token, "a.uninote", b"abc").await;
    sqlx::query("UPDATE accounts SET quota_bytes = 20")
        .execute(&app.pool)
        .await
        .expect("quota");
    app.fake
        .write_bytes
        .store(500, std::sync::atomic::Ordering::SeqCst);
    app.fake
        .write_on_save
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut c = ws(&app, "/api/room/a.uninote", &token)
        .await
        .expect("upgrade");
    let _ = next_binary(&mut c).await;
    send_binary(&mut c, b"save").await;
    assert_eq!(close_code(&mut c).await, 1008);
    assert!(eventually(|| app.workers.room_count() == 0).await);
    // the metadata still says what the store API wrote
    let r = http(&app, "GET", "/api/store/list", Some(&token), b"").await;
    assert_eq!(r.json()["entries"][0]["size"], 3);
    // and the oversized worker write was rolled back on disk
    let got = http(&app, "GET", "/api/store/file/a.uninote", Some(&token), b"").await;
    assert_eq!(got.status, StatusCode::OK);
    assert_eq!(got.body, b"abc");
    // an account with no quota left cannot open rooms at all
    sqlx::query("UPDATE accounts SET quota_bytes = 3")
        .execute(&app.pool)
        .await
        .expect("quota");
    assert_eq!(
        ws(&app, "/api/room/a.uninote", &token).await.err(),
        Some(507)
    );
}

#[tokio::test]
async fn a_store_write_to_a_note_with_an_open_room_is_a_409_until_the_room_closes() {
    let Some(app) = setup(true).await else { return };
    let (_, token) = account(&app, "alice", Mode::Transparent).await;
    put_note(&app, &token, "d/a.uninote", b"abc").await;
    put_note(&app, &token, "other.txt", b"x").await;
    let c = ws(&app, "/api/room/d/a.uninote", &token)
        .await
        .expect("upgrade");
    let r = http(
        &app,
        "PUT",
        "/api/store/file/d/a.uninote",
        Some(&token),
        b"new",
    )
    .await;
    assert_eq!(r.status, StatusCode::CONFLICT);
    assert_eq!(r.json()["error"], "room_open");
    // removing or moving the note, or the directory around it, is refused as well
    let r = http(
        &app,
        "DELETE",
        "/api/store/file/d/a.uninote",
        Some(&token),
        b"",
    )
    .await;
    assert_eq!(r.status, StatusCode::CONFLICT);
    let r = http(&app, "DELETE", "/api/store/file/d", Some(&token), b"").await;
    assert_eq!(r.status, StatusCode::CONFLICT);
    let mv = br#"{"from":"d/a.uninote","to":"e.uninote"}"#;
    assert_eq!(
        http(&app, "POST", "/api/store/move", Some(&token), mv)
            .await
            .status,
        StatusCode::CONFLICT
    );
    let mv = br#"{"from":"other.txt","to":"d/a.uninote"}"#;
    assert_eq!(
        http(&app, "POST", "/api/store/move", Some(&token), mv)
            .await
            .status,
        StatusCode::CONFLICT
    );
    // other files are not affected
    let r = http(&app, "PUT", "/api/store/file/other.txt", Some(&token), b"y").await;
    assert_eq!(r.status, StatusCode::OK);
    drop(c);
    assert!(eventually(|| app.workers.room_count() == 0).await);
    let r = http(
        &app,
        "PUT",
        "/api/store/file/d/a.uninote",
        Some(&token),
        b"new",
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
}

#[tokio::test]
async fn a_crash_closes_the_peers_and_the_room_opens_again_on_the_restarted_worker() {
    let Some(app) = setup(true).await else { return };
    let (_, token) = account(&app, "alice", Mode::Transparent).await;
    put_note(&app, &token, "a.uninote", b"abc").await;
    let mut c = ws(&app, "/api/room/a.uninote", &token)
        .await
        .expect("upgrade");
    let _ = next_binary(&mut c).await;
    app.fake.crash();
    assert_eq!(close_code(&mut c).await, 1013);
    tokio::time::sleep(Duration::from_millis(250)).await;
    let mut again = ws(&app, "/api/room/a.uninote", &token)
        .await
        .expect("upgrade");
    assert_eq!(next_binary(&mut again).await.unwrap(), b"welcome");
    assert_eq!(app.fake.launched(), 2);
}

#[tokio::test]
async fn a_revoked_device_cannot_join() {
    let Some(app) = setup(true).await else { return };
    let (_, token) = account(&app, "alice", Mode::Transparent).await;
    put_note(&app, &token, "a.uninote", b"abc").await;
    sqlx::query("UPDATE devices SET revoked_at = 1")
        .execute(&app.pool)
        .await
        .expect("revoke");
    assert_eq!(
        ws(&app, "/api/room/a.uninote", &token).await.err(),
        Some(401)
    );
    assert_eq!(app.fake.launched(), 0);
}

#[tokio::test]
async fn deleting_account_with_open_transparent_room_does_not_resurrect_files() {
    let Some(app) = setup(true).await else { return };
    let (_, boss) = account(&app, "boss", Mode::Transparent).await;
    sqlx::query("UPDATE accounts SET is_admin = TRUE WHERE username = 'boss'")
        .execute(&app.pool)
        .await
        .expect("admin");
    let (alice_id, alice) = account(&app, "alice", Mode::Transparent).await;
    put_note(&app, &alice, "a.uninote", b"abc").await;

    let mut c = ws(&app, "/api/room/a.uninote", &alice)
        .await
        .expect("upgrade");
    assert_eq!(next_binary(&mut c).await.unwrap(), b"welcome");

    let uri = format!("/api/admin/users/{}?confirm=alice", alice_id.as_uuid());
    let r = http(&app, "DELETE", &uri, Some(&boss), b"").await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(close_code(&mut c).await, 1008);

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !app._dir
            .path()
            .join("store")
            .join(alice_id.to_string())
            .exists()
    );
}
