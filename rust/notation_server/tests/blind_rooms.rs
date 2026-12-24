//! Tests of blind-mode live rooms (`/api/blind-room/...`, `/api/room-invite` for blind accounts
//! and transparent fallback) on the real router. Database tests read `DATABASE_URL` and skip cleanly
//! when unset; each runs in its own schema.

mod common;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use common::fake_worker::Fake;
use common::{Client, WAIT, close_code, next_binary, open, send_binary};
use futures_util::StreamExt;
use notation_server::app::{AppState, router};
use notation_server::auth::{AuthKey, Mode, NewAccount, insert_account, insert_device};
use notation_server::blind::codec::{decode_raw, encode_frame};
use notation_server::config::Config;
use notation_server::db;
use notation_server::ids::AccountId;
use notation_server::rooms::Limits;
use notation_server::worker::meta::record_saved;
use notation_server::worker::{SavedFn, ServerSecret, WorkerConfig, Workers};
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;

struct App {
    router: Router,
    pool: PgPool,
    fake: Arc<Fake>,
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

fn fast_worker() -> WorkerConfig {
    WorkerConfig {
        hello_timeout: Duration::from_millis(500),
        open_timeout: Duration::from_secs(3),
        backoff_base: Duration::from_millis(150),
        backoff_max: Duration::from_millis(400),
        ..WorkerConfig::default()
    }
}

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
    let (pool_c, cfg_c) = (pool.clone(), Arc::new(cfg.clone()));
    let saved: SavedFn = Arc::new(move |ev| {
        let (p, c) = (pool_c.clone(), Arc::clone(&cfg_c));
        Box::pin(async move { record_saved(&p, &c, &ev).await })
    });
    let workers = Workers::new(
        fast_worker(),
        with_worker.then_some(&fake).map(Fake::launcher),
        saved,
    );
    let limits = Limits {
        auth_timeout: Duration::from_secs(2),
        ping_every: Duration::from_secs(60),
        live_idle: Duration::from_secs(120),
        ..Limits::default()
    };
    let state = AppState::new(pool.clone(), cfg)
        .with_room_limits(limits)
        .with_workers(workers)
        .with_server_secret(ServerSecret::from_bytes([9; 32]));
    Some(App {
        router: router(state),
        pool,
        fake,
        _dir: dir,
    })
}

async fn account(app: &App, name: &str, mode: Mode, is_admin: bool) -> (AccountId, String) {
    let mut conn = app.pool.acquire().await.expect("conn");
    let key = AuthKey::parse(&URL_SAFE_NO_PAD.encode([name.len() as u8; 32])).expect("key");
    let id = insert_account(
        &mut conn,
        &NewAccount {
            username: name,
            key: &key,
            mode,
            is_admin,
            quota_bytes: 1024 * 1024,
            keybag: b"kb",
            keybag_version: 1,
            share_public_key: None,
        },
    )
    .await
    .expect("account");
    let token = insert_device(&mut conn, id, "dev")
        .await
        .expect("device")
        .1
        .expose()
        .to_owned();
    (id, token)
}

async fn another_device(app: &App, id: AccountId) -> String {
    let mut conn = app.pool.acquire().await.expect("conn");
    insert_device(&mut conn, id, "tablet")
        .await
        .expect("device")
        .1
        .expose()
        .to_owned()
}

struct Reply {
    status: StatusCode,
    body: Vec<u8>,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("json")
    }
}

async fn http(app: &App, method: &str, uri: &str, token: Option<&str>, body: &[u8]) -> Reply {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        builder = builder.header("authorization", format!("Bearer {t}"));
    }
    let resp = app
        .router
        .clone()
        .oneshot(builder.body(Body::from(body.to_vec())).expect("request"))
        .await
        .expect("response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body")
        .to_vec();
    Reply {
        status,
        body: bytes,
    }
}

async fn ws(app: &App, path: &str, token: &str) -> Result<Client, u16> {
    let bearer = format!("Bearer {token}");
    let h = [("authorization", bearer.as_str())];
    open(&app.router, path, &h, &[]).await.map(|c| c.0)
}

async fn send_f(c: &mut Client, header: Value, payload: &[u8]) {
    let bytes = encode_frame(&header, payload).expect("encode");
    send_binary(c, &bytes).await;
}

async fn recv_f(c: &mut Client) -> (Value, Vec<u8>) {
    let bytes = next_binary(c).await.expect("binary frame");
    let (h, p) = decode_raw(&bytes).expect("decode");
    (h, p.to_vec())
}

async fn join_blind(
    app: &App,
    path: &str,
    token: &str,
    peer_id: &str,
    last_seq: u64,
) -> (Client, Vec<(Value, Vec<u8>)>, Value) {
    let mut c = ws(app, path, token).await.expect("upgrade");
    send_f(
        &mut c,
        json!({"t": "hello", "peer_id": peer_id, "last_seq": last_seq}),
        &[],
    )
    .await;
    let mut catchup = Vec::new();
    let welcome = loop {
        let (h, p) = recv_f(&mut c).await;
        if h["t"] == "welcome" {
            break h;
        }
        catchup.push((h, p));
    };
    (c, catchup, welcome)
}

// ---- no database needed ---------------------------------------------------------------------

#[tokio::test]
async fn blind_room_refuses_unauthenticated_and_non_ws_requests() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://nobody@127.0.0.1:1/none")
        .expect("lazy pool");
    let dir = std::env::temp_dir().join("notation-server-blind-nodb");
    let cfg = test_config(&dir, "postgres://nobody@127.0.0.1:1/none");
    let r = router(AppState::new(pool, cfg));

    assert_eq!(
        open(&r, "/api/blind-room/blind/n1", &[], &[]).await.err(),
        Some(401)
    );
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/blind-room/blind/n1")
                .body(Body::empty())
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

// ---- database tests -------------------------------------------------------------------------

#[tokio::test]
async fn two_peers_exchange_sequenced_ops_with_acks() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (id, tok_a) = account(&app, "alice", Mode::Blind, false).await;
    let tok_b = another_device(&app, id).await;
    let path = "/api/blind-room/blind/n1";

    let (mut a, catch_a, w_a) = join_blind(&app, path, &tok_a, "p1", 0).await;
    assert!(catch_a.is_empty());
    assert_eq!(w_a["seq"], 0);
    assert_eq!(w_a["peers"], json!(["p1"]));

    let (mut b, catch_b, w_b) = join_blind(&app, path, &tok_b, "p2", 0).await;
    assert!(catch_b.is_empty());
    assert_eq!(w_b["peers"], json!(["p1", "p2"]));

    let (joined, _) = recv_f(&mut a).await;
    assert_eq!(joined["t"], "peer_joined");
    assert_eq!(joined["peer_id"], "p2");

    send_f(&mut a, json!({"t": "op", "client_seq": 1}), b"sealed-op-1").await;
    let (ack, _) = recv_f(&mut a).await;
    assert_eq!(ack["t"], "ack");
    assert_eq!(ack["seq"], 1);
    assert_eq!(ack["client_seq"], 1);

    let (op_b, pay_b) = recv_f(&mut b).await;
    assert_eq!(op_b["t"], "op");
    assert_eq!(op_b["seq"], 1);
    assert_eq!(op_b["from"], "p1");
    assert_eq!(pay_b, b"sealed-op-1");
}

#[tokio::test]
async fn snapshot_prunes_op_log_and_late_joiner_gets_snapshot_plus_tail() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (id, tok_a) = account(&app, "alice", Mode::Blind, false).await;
    let tok_b = another_device(&app, id).await;
    let path = "/api/blind-room/blind/n2";

    let (mut a, _, _) = join_blind(&app, path, &tok_a, "p1", 0).await;
    for i in 1..=3 {
        send_f(
            &mut a,
            json!({"t": "op", "client_seq": i}),
            format!("op-{i}").as_bytes(),
        )
        .await;
        let (ack, _) = recv_f(&mut a).await;
        assert_eq!(ack["seq"], i);
    }

    send_f(&mut a, json!({"t": "snapshot", "seq": 2}), b"snap-at-2").await;
    let (ok, _) = recv_f(&mut a).await;
    assert_eq!(ok["t"], "snapshot_ok");
    assert_eq!(ok["seq"], 2);

    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM blind_room_ops")
        .fetch_one(&app.pool)
        .await
        .expect("count");
    assert_eq!(count.0, 1, "ops <= 2 were pruned, leaving seq 3");

    let (_b, catchup, w_b) = join_blind(&app, path, &tok_b, "p2", 0).await;
    assert_eq!(w_b["snapshot_seq"], 2);
    assert_eq!(w_b["seq"], 3);
    assert_eq!(catchup.len(), 2);
    assert_eq!(catchup[0].0["t"], "snapshot");
    assert_eq!(catchup[0].0["seq"], 2);
    assert_eq!(catchup[0].1, b"snap-at-2");
    assert_eq!(catchup[1].0["t"], "op");
    assert_eq!(catchup[1].0["seq"], 3);
    assert_eq!(catchup[1].1, b"op-3");
}

#[tokio::test]
async fn resume_catches_up_incrementally_or_via_snapshot_after_prune() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (id, tok_a) = account(&app, "alice", Mode::Blind, false).await;
    let tok_b = another_device(&app, id).await;
    let path = "/api/blind-room/blind/n3";

    let (mut a, _, _) = join_blind(&app, path, &tok_a, "p1", 0).await;
    let (mut b, _, _) = join_blind(&app, path, &tok_b, "p2", 0).await;
    let _ = recv_f(&mut a).await; // peer_joined

    send_f(&mut a, json!({"t": "op", "client_seq": 1}), b"op-1").await;
    let _ = recv_f(&mut a).await;
    let _ = recv_f(&mut b).await;

    // p2 disconnects at seq=1 while p1 emits op-2.
    drop(b);
    let (left, _) = recv_f(&mut a).await;
    assert_eq!(left["t"], "peer_left");

    send_f(&mut a, json!({"t": "op", "client_seq": 2}), b"op-2").await;
    let _ = recv_f(&mut a).await;

    // Incremental resume from last_seq=1 gets only op-2.
    let (b2, catch_inc, w2) = join_blind(&app, path, &tok_b, "p2", 1).await;
    assert_eq!(w2["seq"], 2);
    assert_eq!(catch_inc.len(), 1);
    assert_eq!(catch_inc[0].0["seq"], 2);
    let _ = recv_f(&mut a).await; // peer_joined

    // Now p2 drops at seq=2, p1 emits op-3 & op-4 and uploads snapshot at seq=3.
    drop(b2);
    let _ = recv_f(&mut a).await; // peer_left
    send_f(&mut a, json!({"t": "op", "client_seq": 3}), b"op-3").await;
    let _ = recv_f(&mut a).await;
    send_f(&mut a, json!({"t": "op", "client_seq": 4}), b"op-4").await;
    let _ = recv_f(&mut a).await;
    send_f(&mut a, json!({"t": "snapshot", "seq": 3}), b"snap-at-3").await;
    let _ = recv_f(&mut a).await;

    // Resuming from last_seq=2 (< snapshot_seq=3) gets snapshot@3 + op@4.
    let (_b3, catch_snap, _w3) = join_blind(&app, path, &tok_b, "p2", 2).await;
    assert_eq!(catch_snap.len(), 2);
    assert_eq!(catch_snap[0].0["t"], "snapshot");
    assert_eq!(catch_snap[0].0["seq"], 3);
    assert_eq!(catch_snap[1].0["t"], "op");
    assert_eq!(catch_snap[1].0["seq"], 4);
}

#[tokio::test]
async fn watermark_advances_on_all_seen_or_lagging_peer_disconnect() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (id, tok_a) = account(&app, "alice", Mode::Blind, false).await;
    let tok_b = another_device(&app, id).await;
    let path = "/api/blind-room/blind/n4";

    let (mut a, _, _) = join_blind(&app, path, &tok_a, "p1", 0).await;
    let (mut b, _, _) = join_blind(&app, path, &tok_b, "p2", 0).await;
    let _ = recv_f(&mut a).await; // peer_joined

    send_f(&mut a, json!({"t": "op", "client_seq": 1}), b"op-1").await;
    let _ = recv_f(&mut a).await;
    let _ = recv_f(&mut b).await;
    send_f(&mut a, json!({"t": "op", "client_seq": 2}), b"op-2").await;
    let _ = recv_f(&mut a).await;
    let _ = recv_f(&mut b).await;

    // Only p1 reports seen=2: watermark does not advance yet.
    send_f(&mut a, json!({"t": "seen", "seq": 2}), &[]).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(80), next_binary(&mut a))
            .await
            .is_err()
    );

    // p2 reports seen=1: watermark advances to 1.
    send_f(&mut b, json!({"t": "seen", "seq": 1}), &[]).await;
    let (wm1_a, _) = recv_f(&mut a).await;
    let (wm1_b, _) = recv_f(&mut b).await;
    assert_eq!(wm1_a["t"], "watermark");
    assert_eq!(wm1_a["seq"], 1);
    assert_eq!(wm1_b["seq"], 1);

    // p2 disconnects before reporting seen=2: remaining peer p1 has seen=2, so watermark advances to 2.
    drop(b);
    let (left, _) = recv_f(&mut a).await;
    assert_eq!(left["t"], "peer_left");
    let (wm2_a, _) = recv_f(&mut a).await;
    assert_eq!(wm2_a["t"], "watermark");
    assert_eq!(wm2_a["seq"], 2);
}

#[tokio::test]
async fn ephemeral_frames_are_relayed_and_not_persisted() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (id, tok_a) = account(&app, "alice", Mode::Blind, false).await;
    let tok_b = another_device(&app, id).await;
    let path = "/api/blind-room/blind/n5";

    let (mut a, _, _) = join_blind(&app, path, &tok_a, "p1", 0).await;
    let (mut b, _, _) = join_blind(&app, path, &tok_b, "p2", 0).await;
    let _ = recv_f(&mut a).await; // peer_joined

    send_f(&mut a, json!({"t": "ephemeral"}), b"wet-ink").await;
    let (eph, pay) = recv_f(&mut b).await;
    assert_eq!(eph["t"], "ephemeral");
    assert_eq!(eph["from"], "p1");
    assert_eq!(pay, b"wet-ink");

    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM blind_room_ops")
        .fetch_one(&app.pool)
        .await
        .expect("count");
    assert_eq!(count.0, 0);
}

#[tokio::test]
async fn blind_rooms_are_isolated_per_account() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (_, tok_a) = account(&app, "alice", Mode::Blind, false).await;
    let (_, tok_b) = account(&app, "bobby", Mode::Blind, false).await;

    let (mut a, _, _) =
        join_blind(&app, "/api/blind-room/blind/shared-name", &tok_a, "p1", 0).await;
    send_f(&mut a, json!({"t": "op", "client_seq": 1}), b"alice-secret").await;
    let _ = recv_f(&mut a).await; // ack

    let (_b, catch_b, w_b) =
        join_blind(&app, "/api/blind-room/blind/shared-name", &tok_b, "p2", 0).await;
    assert!(catch_b.is_empty());
    assert_eq!(w_b["seq"], 0);
    assert_eq!(w_b["peers"], json!(["p2"]));
}

#[tokio::test]
async fn transparent_fallback_routes_to_blind_room_and_notifies_admin() {
    let Some(app) = setup(true).await else { return };
    app.fake
        .version
        .store(7, std::sync::atomic::Ordering::SeqCst);
    let (_, boss) = account(&app, "boss", Mode::Transparent, true).await;
    let (_, tok_a) = account(&app, "alice", Mode::Transparent, false).await;

    let put = http(
        &app,
        "PUT",
        "/api/store/file/notes/a.uninote",
        Some(&tok_a),
        b"note",
    )
    .await;
    assert_eq!(put.status, StatusCode::OK);

    // Trigger worker launch so version mismatch is detected.
    assert_eq!(
        ws(&app, "/api/room/notes/a.uninote", &tok_a).await.err(),
        Some(503)
    );

    let inv = http(
        &app,
        "GET",
        "/api/room-invite?path=notes/a.uninote&edit_format=1",
        Some(&tok_a),
        b"",
    )
    .await;
    assert_eq!(inv.status, StatusCode::OK);
    let j = inv.json();
    assert_eq!(j["mode"], "blind");
    assert_eq!(j["fallback"], true);
    assert_eq!(j["fallback_reason"], "version_mismatch");
    assert_eq!(j["room_path"], "/api/blind-room/notes/a.uninote");
    assert!(j["secret"].is_string());

    let stats = http(&app, "GET", "/api/admin/stats", Some(&boss), b"").await;
    assert_eq!(stats.status, StatusCode::OK);
    assert_eq!(stats.json()["blind_fallback"], "version_mismatch");

    // Client can connect to the fallback blind room and send an op.
    let (mut c, _, _) = join_blind(&app, j["room_path"].as_str().unwrap(), &tok_a, "p1", 0).await;
    send_f(&mut c, json!({"t": "op", "client_seq": 1}), b"fallback-op").await;
    let (ack, _) = recv_f(&mut c).await;
    assert_eq!(ack["t"], "ack");
    assert_eq!(ack["seq"], 1);
    drop(c);

    // Non-binary or unexpected hello is refused with 1008.
    let mut bad = ws(&app, "/api/blind-room/notes/a.uninote", &tok_a)
        .await
        .expect("upgrade");
    common::send_text(&mut bad, "nope").await;
    assert_eq!(close_code(&mut bad).await, 1008);
    assert!(WAIT > Duration::ZERO);
}

// ---- revocation closes open sockets ------------------------------------------------------------

async fn http_json(app: &App, method: &str, uri: &str, token: &str, body: &Value) -> Reply {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("request");
    let resp = app.router.clone().oneshot(req).await.expect("response");
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body")
        .to_vec();
    Reply { status, body }
}

fn key_b64(n: u8) -> String {
    URL_SAFE_NO_PAD.encode([n; 32])
}

async fn login(app: &App, k: u8) -> axum::response::Response {
    let body = json!({"username": "alice", "auth_key": key_b64(k)});
    let req = Request::builder()
        .method("POST")
        .uri("/api/auth/login")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("request");
    app.router.clone().oneshot(req).await.expect("response")
}

#[tokio::test]
async fn logout_and_device_revocation_close_that_devices_socket_only() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (id, tok_a) = account(&app, "alice", Mode::Blind, false).await;
    let tok_b = another_device(&app, id).await;
    let path = "/api/blind-room/blind/rev1";
    let (mut a, _, _) = join_blind(&app, path, &tok_a, "p1", 0).await;
    let (mut b, _, _) = join_blind(&app, path, &tok_b, "p2", 0).await;

    // the first device signs out: its socket closes, the other stays open
    let r = http(&app, "POST", "/api/auth/logout", Some(&tok_a), b"").await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    assert_eq!(close_code(&mut a).await, 1008);
    send_f(&mut b, json!({"t": "op", "client_seq": 1}), b"still-here").await;
    let (ack, _) = recv_f(&mut b).await;
    assert_eq!(ack["t"], "ack");
}

#[tokio::test]
async fn disabling_or_deleting_an_account_closes_all_its_sockets() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (_, boss) = account(&app, "boss", Mode::Blind, true).await;
    let (bob, bob_a) = account(&app, "bobby", Mode::Blind, false).await;
    let bob_b = another_device(&app, bob).await;
    let (carol, carol_a) = account(&app, "carolyn", Mode::Blind, false).await;
    let path = "/api/blind-room/blind/rev2";
    let (mut a, _, _) = join_blind(&app, path, &bob_a, "p1", 0).await;
    let (mut b, _, _) = join_blind(&app, path, &bob_b, "p2", 0).await;
    let (mut c, _, _) = join_blind(&app, path, &carol_a, "p3", 0).await;

    let uri = format!("/api/admin/users/{}", bob.as_uuid());
    let r = http_json(&app, "PATCH", &uri, &boss, &json!({"disabled": true})).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(close_code(&mut a).await, 1008);
    assert_eq!(close_code(&mut b).await, 1008);
    // another account's socket is untouched
    send_f(&mut c, json!({"t": "op", "client_seq": 1}), b"mine").await;
    let (ack, _) = recv_f(&mut c).await;
    assert_eq!(ack["t"], "ack");

    // deleting closes too
    let uri = format!("/api/admin/users/{}?confirm=carolyn", carol.as_uuid());
    let r = http(&app, "DELETE", &uri, Some(&boss), b"").await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(close_code(&mut c).await, 1008);
}

#[tokio::test]
async fn changing_the_password_replaces_key_and_keybag_and_closes_other_devices() {
    let Some(app) = setup(false).await else {
        return;
    };
    // the account helper derives the key from the name length: "alice" is 5
    let (id, tok_a) = account(&app, "alice", Mode::Blind, false).await;
    let tok_b = another_device(&app, id).await;
    let path = "/api/blind-room/blind/rev3";
    let (mut a, _, _) = join_blind(&app, path, &tok_a, "p1", 0).await;
    let (mut b, _, _) = join_blind(&app, path, &tok_b, "p2", 0).await;
    let kb = |bytes: &[u8]| URL_SAFE_NO_PAD.encode(bytes);
    let url = "/api/account/password";

    // a wrong old key changes nothing
    let r = http_json(
        &app,
        "POST",
        url,
        &tok_a,
        &json!({"old_auth_key": key_b64(9), "new_auth_key": key_b64(7), "keybag": kb(b"new")}),
    )
    .await;
    assert_eq!(r.status, StatusCode::UNAUTHORIZED);
    let r = http(&app, "GET", "/api/keybag", Some(&tok_a), b"").await;
    assert_eq!(r.json()["keybag"], kb(b"kb"));

    // a stale keybag version is refused and changes nothing
    let r = http_json(
        &app,
        "POST",
        url,
        &tok_a,
        &json!({
            "old_auth_key": key_b64(5), "new_auth_key": key_b64(7),
            "keybag": kb(b"new"), "base_version": 5
        }),
    )
    .await;
    assert_eq!(r.status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(login(&app, 5).await.status(), StatusCode::OK);

    // the real change (other devices are revoked by default)
    let r = http_json(
        &app,
        "POST",
        url,
        &tok_a,
        &json!({
            "old_auth_key": key_b64(5), "new_auth_key": key_b64(7),
            "keybag": kb(b"new"), "base_version": 1
        }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{:?}", r.body);
    assert_eq!(r.json()["version"], 2);
    assert!(r.json()["revoked_devices"].as_i64().expect("count") >= 1);
    assert_eq!(close_code(&mut b).await, 1008);
    assert_eq!(
        http(&app, "GET", "/api/keybag", Some(&tok_b), b"")
            .await
            .status,
        StatusCode::UNAUTHORIZED
    );
    // the calling device stays signed in and its socket stays open
    let r = http(&app, "GET", "/api/keybag", Some(&tok_a), b"").await;
    assert_eq!(r.json()["keybag"], kb(b"new"));
    assert_eq!(r.json()["version"], 2);
    send_f(&mut a, json!({"t": "op", "client_seq": 1}), b"mine").await;
    let mut ack = recv_f(&mut a).await.0;
    while ack["t"] == "peer_joined" || ack["t"] == "peer_left" {
        ack = recv_f(&mut a).await.0;
    }
    assert_eq!(ack["t"], "ack");
    // old key no longer logs in, the new one does
    assert_eq!(login(&app, 5).await.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(login(&app, 7).await.status(), StatusCode::OK);
}

#[tokio::test]
async fn password_change_can_keep_the_other_devices() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (id, tok_a) = account(&app, "alice", Mode::Blind, false).await;
    let tok_b = another_device(&app, id).await;
    let r = http_json(
        &app,
        "POST",
        "/api/account/password",
        &tok_a,
        &json!({
            "old_auth_key": key_b64(5), "new_auth_key": key_b64(7),
            "keybag": URL_SAFE_NO_PAD.encode(b"new"), "revoke_other_devices": false
        }),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.json()["revoked_devices"], 0);
    assert_eq!(
        http(&app, "GET", "/api/keybag", Some(&tok_b), b"")
            .await
            .status,
        StatusCode::OK
    );
}

fn has_snap_file(dir: &std::path::Path) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if has_snap_file(&path) {
                return true;
            }
        } else if path.extension().and_then(|e| e.to_str()) == Some("snap") {
            return true;
        }
    }
    false
}

#[tokio::test]
async fn blind_room_enforces_account_quota_on_ops_and_snapshots() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (id, tok_a) = account(&app, "alice", Mode::Blind, false).await;
    sqlx::query("UPDATE accounts SET quota_bytes = 20 WHERE id = $1")
        .bind(id.as_uuid())
        .execute(&app.pool)
        .await
        .expect("quota");

    let (mut a, _, _) = join_blind(&app, "/api/blind-room/blind/q1", &tok_a, "p1", 0).await;

    // 50-byte op exceeds quota (20) -> refused and not stored.
    send_f(&mut a, json!({"t": "op", "client_seq": 1}), &[1u8; 50]).await;
    let (err, _) = recv_f(&mut a).await;
    assert_eq!(err["t"], "error");
    assert_eq!(err["code"], "quota_exceeded");
    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM blind_room_ops")
        .fetch_one(&app.pool)
        .await
        .expect("count");
    assert_eq!(count.0, 0);

    // 10-byte op fits within quota -> acked at seq 1.
    send_f(&mut a, json!({"t": "op", "client_seq": 2}), &[2u8; 10]).await;
    let (ack, _) = recv_f(&mut a).await;
    assert_eq!(ack["t"], "ack");
    assert_eq!(ack["seq"], 1);

    // 25-byte snapshot exceeds quota (20) -> refused and no .snap written.
    send_f(&mut a, json!({"t": "snapshot", "seq": 1}), &[3u8; 25]).await;
    let (snap_err, _) = recv_f(&mut a).await;
    assert_eq!(snap_err["t"], "error");
    assert_eq!(snap_err["code"], "quota_exceeded");
    assert!(!has_snap_file(&app._dir.path().join("blind_rooms")));
}

#[tokio::test]
async fn blind_room_prevents_peer_id_impersonation_and_requires_resume_token() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (id, tok_a) = account(&app, "alice", Mode::Blind, false).await;
    let tok_b = another_device(&app, id).await;
    let path = "/api/blind-room/blind/imp1";

    let (mut a, _, w_a) = join_blind(&app, path, &tok_a, "p1", 0).await;
    let resume_token = w_a["resume_token"]
        .as_str()
        .expect("resume_token")
        .to_owned();

    // Device B without a resume token is rejected with 1008.
    let mut b_none = ws(&app, path, &tok_b).await.expect("upgrade");
    send_f(
        &mut b_none,
        json!({"t": "hello", "peer_id": "p1", "last_seq": 0}),
        &[],
    )
    .await;
    assert_eq!(close_code(&mut b_none).await, 1008);

    // Device B with a bogus resume token is also rejected with 1008.
    let mut b_bogus = ws(&app, path, &tok_b).await.expect("upgrade");
    send_f(
        &mut b_bogus,
        json!({"t": "hello", "peer_id": "p1", "resume_token": "bogus-token", "last_seq": 0}),
        &[],
    )
    .await;
    assert_eq!(close_code(&mut b_bogus).await, 1008);

    // Device A's original connection was not evicted and still receives acks.
    send_f(&mut a, json!({"t": "op", "client_seq": 1}), b"still-alive").await;
    let (ack, _) = recv_f(&mut a).await;
    assert_eq!(ack["t"], "ack");
    assert_eq!(ack["seq"], 1);

    // Device A can resume with the valid resume_token and receives welcome.
    let mut a2 = ws(&app, path, &tok_a).await.expect("upgrade");
    send_f(
        &mut a2,
        json!({"t": "hello", "peer_id": "p1", "resume_token": resume_token, "last_seq": 1}),
        &[],
    )
    .await;
    let welcome = loop {
        let (h, _) = recv_f(&mut a2).await;
        if h["t"] == "welcome" {
            break h;
        }
    };
    assert_eq!(welcome["peer_id"], "p1");
    assert_eq!(welcome["seq"], 1);
}

#[tokio::test]
async fn blind_room_revocation_during_handshake_delivers_no_catchup() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (id, tok_a) = account(&app, "alice", Mode::Blind, false).await;
    let tok_b = another_device(&app, id).await;
    let path = "/api/blind-room/blind/rev-hs";

    // Seed room with an op and a snapshot at seq 1.
    let (mut a, _, _) = join_blind(&app, path, &tok_a, "p1", 0).await;
    send_f(&mut a, json!({"t": "op", "client_seq": 1}), b"secret-op").await;
    let (ack, _) = recv_f(&mut a).await;
    assert_eq!(ack["t"], "ack");
    assert_eq!(ack["seq"], 1);
    send_f(&mut a, json!({"t": "snapshot", "seq": 1}), b"secret-snap").await;
    let (ok, _) = recv_f(&mut a).await;
    assert_eq!(ok["t"], "snapshot_ok");

    // Open a second connection with tok_b without sending hello yet.
    let mut pending = ws(&app, path, &tok_b).await.expect("upgrade");

    // Revoke tok_b before handshake completes.
    let r = http(&app, "POST", "/api/auth/logout", Some(&tok_b), b"").await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);

    // Pending socket closes promptly with 1008 and delivers no snapshot or op frames.
    let code = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            match pending.next().await {
                Some(Ok(tokio_tungstenite::tungstenite::Message::Close(Some(frame)))) => {
                    return u16::from(frame.code);
                }
                Some(Ok(tokio_tungstenite::tungstenite::Message::Binary(_))) => {
                    panic!("unexpected binary catch-up frame after revocation");
                }
                Some(Ok(tokio_tungstenite::tungstenite::Message::Text(_))) => {
                    panic!("unexpected text frame after revocation");
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return 0,
            }
        }
    })
    .await
    .expect("prompt close");
    assert_eq!(code, 1008);
}
