//! Hardening tests (Phase 6): deterministic parser fuzzing, auth & cross-account isolation
//! matrix, and step-by-step SQL schema upgrade verification.

mod common;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use common::fake_worker::Fake;
use common::open;
use notation_server::app::{AppState, router};
use notation_server::auth::{
    AuthKey, Mode, NewAccount, insert_account, insert_device, normalise_username,
};
use notation_server::blind::codec::{decode_client, decode_raw, valid_peer_id};
use notation_server::config::Config;
use notation_server::db;
use notation_server::ids::{AccountId, DeviceToken, InviteToken, StorePath};
use notation_server::routes::account::{decode_keybag, decode_share_public_key};
use notation_server::worker::codec::parse_payload;
use notation_server::worker::meta::record_saved;
use notation_server::worker::{SavedFn, ServerSecret, WorkerConfig, Workers};
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn bytes(&mut self, max_len: usize) -> Vec<u8> {
        let len = if max_len == 0 {
            0
        } else {
            (self.next() as usize) % (max_len + 1)
        };
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            out.extend_from_slice(&self.next().to_le_bytes());
        }
        out.truncate(len);
        out
    }
}

#[test]
fn fuzz_parsers_never_panic_and_enforce_limits() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let corpus: &[&[u8]] = &[
        b"",
        b".",
        b"..",
        b"/",
        b"\\",
        b"a/../b",
        b"a/./b",
        b"a//b",
        b"a\\b",
        b"../secret",
        b"%2e%2e/secret",
        b"a\0b",
        b"a\nb",
        &[0xff, 0xfe, 0x00, 0x01],
        &[0, 0, 0, 0],
        &[0xff, 0xff, 0xff, 0xff, b'{', b'}'],
        &[0, 0, 0, 2, b'[', b']'],
        &[0, 0, 0, 2, b'{', b'}'],
        b"\x00\x00\x00\x0e{\"t\":\"bye\"}",
        b"\x00\x00\x00\x11{\"v\":1,\"t\":\"op\"}ok",
    ];

    for sample in corpus {
        exercise_parsers(sample);
    }

    for _ in 0..2_000 {
        let raw = rng.bytes(512);
        exercise_parsers(&raw);
    }

    // Oversized header length in worker / blind frame must be rejected cleanly.
    let mut oversized_blind = vec![0x00, 0x01, 0x00, 0x01]; // 65537 > MAX_HEADER_BYTES
    oversized_blind.extend(std::iter::repeat_n(b' ', 65540));
    assert!(decode_raw(&oversized_blind).is_err());
    assert!(decode_client(&oversized_blind).is_err());

    let mut oversized_worker = vec![0x00, 0x00, 0x40, 0x01]; // 16385 > MAX_HEADER_BYTES
    oversized_worker.extend(std::iter::repeat_n(b'a', 16390));
    assert!(parse_payload(&oversized_worker).is_none());

    // Oversized keybag (> 64 KiB) is rejected.
    let huge_kb = URL_SAFE_NO_PAD.encode(vec![1u8; 64 * 1024 + 1]);
    assert!(decode_keybag(&huge_kb).is_err());

    // Share public key requires exact 32 bytes.
    assert!(decode_share_public_key(&URL_SAFE_NO_PAD.encode([7u8; 31])).is_err());
    assert!(decode_share_public_key(&URL_SAFE_NO_PAD.encode([7u8; 32])).is_ok());

    // Dot/traversal segments never pass StorePath::parse.
    for bad in ["..", ".", "a/../b", "/abs", "a\\b", "a//b", "a\0b"] {
        assert!(StorePath::parse(bad).is_err(), "accepted bad path {bad:?}");
    }
}

fn exercise_parsers(data: &[u8]) {
    let _ = decode_raw(data);
    let _ = decode_client(data);
    let _ = parse_payload(data);

    let lossy = String::from_utf8_lossy(data);
    let s = std::str::from_utf8(data).unwrap_or(lossy.as_ref());
    let _ = valid_peer_id(s);
    let _ = decode_keybag(s);
    let _ = decode_share_public_key(s);
    let _ = AuthKey::parse(s);
    let _ = DeviceToken::parse(s);
    let _ = InviteToken::parse(s);
    let _ = normalise_username(s);
    if let Ok(p) = StorePath::parse(s) {
        let _ = p.is_root();
        let _ = p.ancestors();
        if let Ok(child) = StorePath::parse("note.uninote") {
            let _ = p.under(&child);
        }
    }
}

// ---------------------------------------------------------------- Postgres helpers

struct App {
    router: Router,
    pool: PgPool,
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

async fn setup_app() -> Option<App> {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL is not set: skipping database hardening test");
        return None;
    };
    let schema = format!("h_{}", Uuid::new_v4().simple());
    let admin = db::connect(&url, None).await.expect("connect");
    sqlx::query(&format!("CREATE SCHEMA \"{schema}\""))
        .execute(&admin)
        .await
        .expect("schema");
    admin.close().await;

    let pool = db::connect(&url, Some(&schema)).await.expect("pool");
    db::migrate(&pool).await.expect("migrate");
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = test_config(dir.path(), &url);
    let fake = Fake::new();
    *fake.root.lock().unwrap() = Some(cfg.store_dir());
    let wcfg = WorkerConfig {
        hello_timeout: Duration::from_millis(500),
        open_timeout: Duration::from_secs(3),
        backoff_base: Duration::from_millis(150),
        backoff_max: Duration::from_millis(400),
        ..WorkerConfig::default()
    };
    let (p2, c2) = (pool.clone(), Arc::new(cfg.clone()));
    let saved: SavedFn = Arc::new(move |ev| {
        let (p2, c2) = (p2.clone(), Arc::clone(&c2));
        Box::pin(async move { record_saved(&p2, &c2, &ev).await })
    });
    let workers = Workers::new(wcfg, Some(Fake::launcher(&fake)), saved);
    let state = AppState::new(pool.clone(), cfg)
        .with_workers(workers)
        .with_server_secret(ServerSecret::from_bytes([7; 32]));
    Some(App {
        router: router(state),
        pool,
        _dir: dir,
    })
}

async fn make_account(
    pool: &PgPool,
    name: &str,
    mode: Mode,
    is_admin: bool,
) -> (AccountId, Uuid, String) {
    let mut conn = pool.acquire().await.expect("conn");
    let key = AuthKey::parse(&URL_SAFE_NO_PAD.encode([name.len() as u8 + 1; 32])).expect("key");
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
    let (dev_id, token) = insert_device(&mut conn, id, "dev").await.expect("device");
    (id, dev_id.as_uuid(), token.expose().to_owned())
}

async fn call(app: &App, method: &str, uri: &str, token: Option<&str>, body: Value) -> StatusCode {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let bytes = if body.is_null() {
        Vec::new()
    } else {
        req = req.header("content-type", "application/json");
        body.to_string().into_bytes()
    };
    app.router
        .clone()
        .oneshot(req.body(Body::from(bytes)).expect("req"))
        .await
        .expect("resp")
        .status()
}

async fn call_raw(
    app: &App,
    method: &str,
    uri: &str,
    token: Option<&str>,
    bytes: &[u8],
) -> StatusCode {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    app.router
        .clone()
        .oneshot(req.body(Body::from(bytes.to_vec())).expect("req"))
        .await
        .expect("resp")
        .status()
}

async fn ws_status(app: &App, path: &str, token: Option<&str>) -> Result<(), u16> {
    let headers: Vec<(&str, String)> = token
        .map(|t| vec![("authorization", format!("Bearer {t}"))])
        .unwrap_or_default();
    let borrowed: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
    open(&app.router, path, &borrowed, &[]).await.map(|_| ())
}

#[tokio::test]
async fn cross_account_auth_revocation_and_traversal_matrix() {
    let Some(app) = setup_app().await else {
        return;
    };
    let (alice_id, alice_dev, alice_tok) =
        make_account(&app.pool, "alice", Mode::Transparent, false).await;
    let (_bob_id, _bob_dev, bob_tok) = make_account(&app.pool, "bobby", Mode::Blind, false).await;
    let (_carol_id, _carol_dev, carol_tok) =
        make_account(&app.pool, "carol1", Mode::Transparent, false).await;

    // 1. Unauthenticated / garbage / unknown token -> 401 across HTTP & WS routes.
    let bad_tok = Some("not-a-valid-token");
    for tok in [None, bad_tok] {
        assert_eq!(
            call(&app, "GET", "/api/keybag", tok, Value::Null).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            call(&app, "GET", "/api/account/share-key", tok, Value::Null).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            call(&app, "GET", "/api/devices", tok, Value::Null).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            call(&app, "GET", "/api/store/list", tok, Value::Null).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            call(&app, "GET", "/api/shares", tok, Value::Null).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            call(
                &app,
                "GET",
                "/api/room-invite?path=n.uninote",
                tok,
                Value::Null
            )
            .await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            call(&app, "GET", "/api/admin/stats", tok, Value::Null).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(ws_status(&app, "/api/room/n.uninote", tok).await, Err(401));
        assert_eq!(
            ws_status(&app, "/api/blind-room/n.uninote", tok).await,
            Err(401)
        );
    }

    // 2. Non-admin -> 403 on admin endpoints.
    assert_eq!(
        call(
            &app,
            "GET",
            "/api/admin/stats",
            Some(&alice_tok),
            Value::Null
        )
        .await,
        StatusCode::FORBIDDEN
    );

    // 3. Cross-account isolation on devices and shares.
    assert_eq!(
        call(
            &app,
            "DELETE",
            &format!("/api/devices/{alice_dev}"),
            Some(&bob_tok),
            Value::Null
        )
        .await,
        StatusCode::NOT_FOUND
    );

    assert_eq!(
        call_raw(
            &app,
            "PUT",
            "/api/store/file/Folder/note.uninote",
            Some(&alice_tok),
            b"alice-secret"
        )
        .await,
        StatusCode::OK
    );

    let req = Request::builder()
        .method("POST")
        .uri("/api/shares")
        .header("authorization", format!("Bearer {alice_tok}"))
        .header("content-type", "application/json")
        .body(Body::from(
            json!({"place": "Folder", "username": "carol1", "role": "write"}).to_string(),
        ))
        .expect("req");
    let resp = app.router.clone().oneshot(req).await.expect("resp");
    assert_eq!(resp.status(), StatusCode::OK);
    let share_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("body"),
    )
    .expect("json");
    let share_id = share_json["id"].as_str().expect("id").to_owned();

    // Bob (not the grantee) gets 404 on accept, store, invite, and shared rooms.
    assert_eq!(
        call(
            &app,
            "POST",
            &format!("/api/shares/{share_id}/accept"),
            Some(&bob_tok),
            Value::Null
        )
        .await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(
            &app,
            "GET",
            &format!("/api/store/shared/{share_id}/file/note.uninote"),
            Some(&bob_tok),
            Value::Null
        )
        .await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(
            &app,
            "GET",
            &format!("/api/room-invite?path=note.uninote&share={share_id}"),
            Some(&bob_tok),
            Value::Null
        )
        .await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        ws_status(
            &app,
            &format!("/api/shared-room/{share_id}/note.uninote"),
            Some(&bob_tok)
        )
        .await,
        Err(404)
    );
    assert_eq!(
        ws_status(
            &app,
            &format!("/api/shared-blind-room/{share_id}/note.uninote"),
            Some(&bob_tok)
        )
        .await,
        Err(404)
    );

    // Carol accepts; traversal attempts through the share fail with 400.
    assert_eq!(
        call(
            &app,
            "POST",
            &format!("/api/shares/{share_id}/accept"),
            Some(&carol_tok),
            Value::Null
        )
        .await,
        StatusCode::OK
    );
    for trav in ["../outside.txt", "%2e%2e/outside.txt", "a\\b.txt"] {
        assert_eq!(
            call(
                &app,
                "GET",
                &format!("/api/store/shared/{share_id}/file/{trav}"),
                Some(&carol_tok),
                Value::Null
            )
            .await,
            StatusCode::BAD_REQUEST
        );
    }

    // 4. Revoked device token fails immediately with 401 on HTTP and WebSocket.
    assert_eq!(
        call(
            &app,
            "DELETE",
            &format!("/api/devices/{alice_dev}"),
            Some(&alice_tok),
            Value::Null
        )
        .await,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        call(&app, "GET", "/api/keybag", Some(&alice_tok), Value::Null).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        ws_status(&app, "/api/room/Folder/note.uninote", Some(&alice_tok)).await,
        Err(401)
    );

    // 5. Disabling an account invalidates its active device tokens on HTTP and WS.
    sqlx::query("UPDATE accounts SET disabled = TRUE WHERE id = $1")
        .bind(alice_id.as_uuid())
        .execute(&app.pool)
        .await
        .expect("disable");
    assert_eq!(
        call(&app, "GET", "/api/shares", Some(&alice_tok), Value::Null).await,
        StatusCode::UNAUTHORIZED
    );
    let _ = carol_tok;
}

#[tokio::test]
async fn step_by_step_schema_upgrade_preserves_existing_data() {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL is not set: skipping schema upgrade test");
        return;
    };
    let schema = format!("up_{}", Uuid::new_v4().simple());
    let admin = db::connect(&url, None).await.expect("connect");
    sqlx::query(&format!("CREATE SCHEMA \"{schema}\""))
        .execute(&admin)
        .await
        .expect("schema");
    admin.close().await;

    let pool = db::connect(&url, Some(&schema)).await.expect("pool");

    // Step 1: 0001_base.sql
    sqlx::raw_sql(include_str!("../migrations/0001_base.sql"))
        .execute(&pool)
        .await
        .expect("0001");
    let alice = Uuid::new_v4();
    let dev = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO accounts (id, username, auth_salt, auth_hash, mode, is_admin, quota_bytes, created_at) \
         VALUES ($1, 'alice', $2, $3, 'blind', TRUE, 1048576, 100)",
    )
    .bind(alice)
    .bind([1u8; 16].as_slice())
    .bind([2u8; 32].as_slice())
    .execute(&pool)
    .await
    .expect("insert account");
    sqlx::query("INSERT INTO keybags (account_id, bytes, version) VALUES ($1, $2, 1)")
        .bind(alice)
        .bind(b"keybag-v1".as_slice())
        .execute(&pool)
        .await
        .expect("insert keybag");
    sqlx::query(
        "INSERT INTO devices (id, account_id, token_hash, name, created_at) VALUES ($1, $2, $3, 'Phone', 101)",
    )
    .bind(dev)
    .bind(alice)
    .bind([3u8; 32].as_slice())
    .execute(&pool)
    .await
    .expect("insert device");
    sqlx::query(
        "INSERT INTO invites (token_hash, created_at, expires_at) VALUES ($1, 100, 999999)",
    )
    .bind([4u8; 32].as_slice())
    .execute(&pool)
    .await
    .expect("insert invite");
    sqlx::query(
        "INSERT INTO files (account_id, path, size, etag, modified_at) VALUES ($1, 'notes/a.uninote', 42, 'etag1', 102)",
    )
    .bind(alice)
    .execute(&pool)
    .await
    .expect("insert file");

    // Step 2: 0002_admin.sql
    sqlx::raw_sql(include_str!("../migrations/0002_admin.sql"))
        .execute(&pool)
        .await
        .expect("0002");
    sqlx::query("INSERT INTO settings (key, value) VALUES ('registration', 'invite')")
        .execute(&pool)
        .await
        .expect("insert setting");
    sqlx::query(
        "INSERT INTO audit_log (at, actor, action, target) VALUES (103, $1, 'test.action', 'x')",
    )
    .bind(alice)
    .execute(&pool)
    .await
    .expect("insert audit");

    // Step 3: 0003_shares.sql
    sqlx::raw_sql(include_str!("../migrations/0003_shares.sql"))
        .execute(&pool)
        .await
        .expect("0003");
    let bob = Uuid::new_v4();
    let share_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO accounts (id, username, auth_salt, auth_hash, mode, is_admin, quota_bytes, created_at) \
         VALUES ($1, 'bobby', $2, $3, 'transparent', FALSE, 1048576, 104)",
    )
    .bind(bob)
    .bind([5u8; 16].as_slice())
    .bind([6u8; 32].as_slice())
    .execute(&pool)
    .await
    .expect("insert bob");
    sqlx::query(
        "INSERT INTO shares (id, owner_id, place, grantee_id, role, accepted, created_at) \
         VALUES ($1, $2, 'Folder', $3, 'write', TRUE, 105)",
    )
    .bind(share_id)
    .bind(alice)
    .bind(bob)
    .execute(&pool)
    .await
    .expect("insert share");

    // Step 4: 0004_blind_rooms.sql
    sqlx::raw_sql(include_str!("../migrations/0004_blind_rooms.sql"))
        .execute(&pool)
        .await
        .expect("0004");
    let room_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO blind_rooms (id, account_id, path, next_seq, snapshot_seq, snapshot_size, updated_at) \
         VALUES ($1, $2, 'notes/a.uninote', 2, 0, 0, 106)",
    )
    .bind(room_id)
    .bind(alice)
    .execute(&pool)
    .await
    .expect("insert blind_room");
    sqlx::query(
        "INSERT INTO blind_room_ops (room_id, seq, sender_id, payload, created_at) \
         VALUES ($1, 1, 'dev-1', $2, 106)",
    )
    .bind(room_id)
    .bind(b"cipher-op".as_slice())
    .execute(&pool)
    .await
    .expect("insert blind_room_op");

    // Step 5: 0005_sealed_shares.sql
    sqlx::raw_sql(include_str!("../migrations/0005_sealed_shares.sql"))
        .execute(&pool)
        .await
        .expect("0005");

    // Step 6: 0006_kdf_salt.sql
    sqlx::raw_sql(include_str!("../migrations/0006_kdf_salt.sql"))
        .execute(&pool)
        .await
        .expect("0006");

    // Step 7: 0007_room_key_epoch.sql
    sqlx::raw_sql(include_str!("../migrations/0007_room_key_epoch.sql"))
        .execute(&pool)
        .await
        .expect("0007");

    // Verify all pre-upgrade rows survived with expected nullable/default new columns.
    let (epoch,): (i64,) = sqlx::query_as("SELECT room_key_epoch FROM accounts WHERE id = $1")
        .bind(alice)
        .fetch_one(&pool)
        .await
        .expect("alice room_key_epoch");
    assert_eq!(epoch, 0i64);

    let (pk,): (Option<Vec<u8>>,) =
        sqlx::query_as("SELECT share_public_key FROM accounts WHERE id = $1")
            .bind(alice)
            .fetch_one(&pool)
            .await
            .expect("alice pk");
    assert!(pk.is_none());

    let (wk,): (Option<Vec<u8>>,) = sqlx::query_as("SELECT wrapped_key FROM shares WHERE id = $1")
        .bind(share_id)
        .fetch_one(&pool)
        .await
        .expect("share wk");
    assert!(wk.is_none());

    let (inv_count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM invites WHERE id IS NOT NULL")
        .fetch_one(&pool)
        .await
        .expect("invites");
    assert_eq!(inv_count, 1);

    let (op_payload,): (Vec<u8>,) =
        sqlx::query_as("SELECT payload FROM blind_room_ops WHERE room_id = $1 AND seq = 1")
            .bind(room_id)
            .fetch_one(&pool)
            .await
            .expect("op");
    assert_eq!(op_payload, b"cipher-op");

    // Also verify sqlx::migrate! is idempotent when run twice on a fresh schema.
    let schema2 = format!("idemp_{}", Uuid::new_v4().simple());
    let admin2 = db::connect(&url, None).await.expect("connect");
    sqlx::query(&format!("CREATE SCHEMA \"{schema2}\""))
        .execute(&admin2)
        .await
        .expect("schema2");
    admin2.close().await;
    let pool2 = db::connect(&url, Some(&schema2)).await.expect("pool2");
    db::migrate(&pool2).await.expect("migrate first");
    db::migrate(&pool2).await.expect("migrate second");
}

fn lazy_router(mut tweak: impl FnMut(&mut Config)) -> (Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = test_config(dir.path(), "postgres://nobody@localhost/none");
    tweak(&mut cfg);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy(&cfg.database_url)
        .expect("lazy pool");
    (router(AppState::new(pool, cfg)), dir)
}

#[tokio::test]
async fn trust_proxy_uses_last_xff_header_and_blocks_spoofed_first_header() {
    let (app, _dir) = lazy_router(|cfg| {
        cfg.trust_proxy = true;
        cfg.rate_ip_per_min = 2;
        cfg.rate_account_per_min = 100;
    });
    let body = json!({ "username": "nobody", "auth_key": "not-a-key" }).to_string();
    let expected = [
        ("198.51.100.1", StatusCode::BAD_REQUEST),
        ("198.51.100.2", StatusCode::BAD_REQUEST),
        ("198.51.100.3", StatusCode::TOO_MANY_REQUESTS),
    ];
    for (spoofed, want) in expected {
        let req = Request::builder()
            .method("POST")
            .uri("/api/auth/login")
            .header("content-type", "application/json")
            .header("x-forwarded-for", spoofed)
            .header("x-forwarded-for", "203.0.113.5")
            .body(Body::from(body.clone()))
            .expect("req");
        let resp = app.clone().oneshot(req).await.expect("resp");
        assert_eq!(resp.status(), want, "spoofed={spoofed}");
    }
}

#[tokio::test]
async fn oversized_login_username_does_not_bloat_rate_limiter() {
    let (app, _dir) = lazy_router(|cfg| {
        cfg.rate_ip_per_min = 100;
        cfg.rate_account_per_min = 1;
    });
    let body = json!({
        "username": "a".repeat(100_000),
        "auth_key": "not-a-key",
    })
    .to_string();
    let req = Request::builder()
        .method("POST")
        .uri("/api/auth/login")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .expect("req");
    let resp = app.oneshot(req).await.expect("resp");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body");
    let json: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(json["error"], "invalid_credentials");
}

#[tokio::test]
async fn zero_quota_upload_rejected_before_streaming_full_file_and_leaves_no_tmp() {
    let Some(app) = setup_app().await else {
        return;
    };
    let (alice_id, _alice_dev, alice_tok) =
        make_account(&app.pool, "alice", Mode::Transparent, false).await;
    sqlx::query("UPDATE accounts SET quota_bytes = 0 WHERE id = $1")
        .bind(alice_id.as_uuid())
        .execute(&app.pool)
        .await
        .expect("set zero quota");

    // 1. With Content-Length header.
    let req = Request::builder()
        .method("PUT")
        .uri("/api/store/file/big.bin")
        .header("authorization", format!("Bearer {alice_tok}"))
        .body(Body::from(vec![b'x'; 1024]))
        .expect("req");
    let resp = app.router.clone().oneshot(req).await.expect("resp");
    assert_eq!(resp.status(), StatusCode::INSUFFICIENT_STORAGE);

    // 2. Without Content-Length header (streaming body).
    let chunks: Vec<Result<Vec<u8>, std::io::Error>> =
        vec![Ok(vec![b'x'; 512]), Ok(vec![b'x'; 512])];
    let req = Request::builder()
        .method("PUT")
        .uri("/api/store/file/big.bin")
        .header("authorization", format!("Bearer {alice_tok}"))
        .body(Body::from_stream(futures_util::stream::iter(chunks)))
        .expect("req");
    let resp = app.router.clone().oneshot(req).await.expect("resp");
    assert_eq!(resp.status(), StatusCode::INSUFFICIENT_STORAGE);

    let tmp_dir = app._dir.path().join("tmp");
    if tmp_dir.exists() {
        for _ in 0..50 {
            if std::fs::read_dir(&tmp_dir)
                .expect("read tmp dir")
                .next()
                .is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let entries: Vec<_> = std::fs::read_dir(&tmp_dir).expect("read tmp dir").collect();
        assert!(entries.is_empty(), "leftover tmp files: {entries:?}");
    }
}
