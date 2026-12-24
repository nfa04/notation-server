//! API tests. The ones that need PostgreSQL read DATABASE_URL and skip (with a note) when it is not
//! set. Each test works in a schema of its own, so they can run side by side.

mod common;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use notation_server::app::{AppState, router};
use notation_server::config::Config;
use notation_server::{admin, db};
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;

struct App {
    router: Router,
    pool: PgPool,
    cfg: Config,
    dir: tempfile::TempDir,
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

/// An app on a fresh schema, or None (with a note) when there is no database to test against.
async fn setup(tweak: impl FnOnce(&mut Config)) -> Option<App> {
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
    let mut cfg = test_config(dir.path(), &url);
    tweak(&mut cfg);
    let router = router(AppState::new(pool.clone(), cfg.clone()));
    Some(App {
        router,
        pool,
        cfg,
        dir,
    })
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
    fn etag(&self) -> String {
        self.headers
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned()
    }
}

async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> Reply {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = router
        .clone()
        .oneshot(req.body(Body::from(body)).expect("request"))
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
        headers,
        body,
    }
}

async fn get(r: &Router, uri: &str, token: Option<&str>) -> Reply {
    send(r, "GET", uri, token, &[], vec![]).await
}

async fn put(
    r: &Router,
    uri: &str,
    token: Option<&str>,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Reply {
    send(r, "PUT", uri, token, headers, body.to_vec()).await
}

async fn delete(r: &Router, uri: &str, token: Option<&str>, headers: &[(&str, &str)]) -> Reply {
    send(r, "DELETE", uri, token, headers, vec![]).await
}

async fn post_json(r: &Router, uri: &str, token: Option<&str>, body: &Value) -> Reply {
    send(
        r,
        "POST",
        uri,
        token,
        &[("content-type", "application/json")],
        body.to_string().into_bytes(),
    )
    .await
}

fn key(n: u8) -> String {
    URL_SAFE_NO_PAD.encode([n; 32])
}

fn b64(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

async fn new_invite(app: &App) -> String {
    admin::create_invite(&app.pool, 3600, false, None)
        .await
        .expect("invite")
        .expose()
        .to_owned()
}

async fn register_with(app: &App, invite: &str, name: &str, k: u8) -> Reply {
    post_json(
        &app.router,
        "/api/auth/register",
        None,
        &json!({
            "invite": invite, "username": name, "auth_key": key(k),
            "mode": "blind", "keybag": b64(b"keybag-bytes"), "device_name": "test"
        }),
    )
    .await
}

/// Registers a user with a fresh invite and returns the device token.
async fn user(app: &App, name: &str, k: u8) -> String {
    let invite = new_invite(app).await;
    let r = register_with(app, &invite, name, k).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    r.json()["device_token"].as_str().expect("token").to_owned()
}

async fn login(app: &App, name: &str, k: u8) -> Reply {
    post_json(
        &app.router,
        "/api/auth/login",
        None,
        &json!({"username": name, "auth_key": key(k), "device_name": "second"}),
    )
    .await
}

fn lazy_router() -> Router {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://nobody@127.0.0.1:1/none")
        .expect("lazy pool");
    let dir = std::env::temp_dir().join("notation-server-nodb-test");
    router(AppState::new(
        pool,
        test_config(&dir, "postgres://nobody@127.0.0.1:1/none"),
    ))
}

// ---- tests that need no database ---------------------------------------------------------------

#[tokio::test]
async fn info_reports_version_and_registration() {
    let r = get(&lazy_router(), "/api/info", None).await;
    assert_eq!(r.status, StatusCode::OK);
    let j = r.json();
    assert_eq!(j["registration"], "invite");
    assert_eq!(j["edit_format_version"], 1);
    assert_eq!(j["version"], env!("CARGO_PKG_VERSION"));
    assert!(j["features"].as_array().expect("features").len() >= 3);
    assert!(
        j["features"]
            .as_array()
            .expect("features")
            .iter()
            .any(|f| f == "password_change")
    );
}

#[tokio::test]
async fn every_protected_endpoint_refuses_no_token_and_malformed_tokens() {
    let router = lazy_router();
    let id = uuid::Uuid::new_v4();
    let mv = json!({"from": "a", "to": "b"}).to_string().into_bytes();
    let endpoints: Vec<(&str, String, Vec<u8>)> = vec![
        ("GET", "/api/store/list".into(), vec![]),
        ("GET", "/api/store/list?dir=a".into(), vec![]),
        ("GET", "/api/store/stamps".into(), vec![]),
        ("GET", "/api/store/file/a.txt".into(), vec![]),
        ("PUT", "/api/store/file/a.txt".into(), b"x".to_vec()),
        ("DELETE", "/api/store/file/a.txt".into(), vec![]),
        ("POST", "/api/store/move".into(), mv),
        ("POST", "/api/auth/logout".into(), vec![]),
        ("GET", "/api/keybag".into(), vec![]),
        ("PUT", "/api/keybag".into(), b"{}".to_vec()),
        ("POST", "/api/account/password".into(), b"{}".to_vec()),
        ("GET", "/api/devices".into(), vec![]),
        ("DELETE", format!("/api/devices/{id}"), vec![]),
    ];
    for (method, uri, body) in endpoints {
        for token in [
            None,
            Some("garbage"),
            Some("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA!"),
        ] {
            let r = send(
                &router,
                method,
                &uri,
                token,
                &[("content-type", "application/json")],
                body.clone(),
            )
            .await;
            assert_eq!(
                r.status,
                StatusCode::UNAUTHORIZED,
                "{method} {uri} {token:?}"
            );
        }
        let r = send(
            &router,
            method,
            &uri,
            None,
            &[("authorization", "Basic abc")],
            body.clone(),
        )
        .await;
        assert_eq!(r.status, StatusCode::UNAUTHORIZED, "{method} {uri} basic");
    }
}

// ---- accounts ----------------------------------------------------------------------------------

#[tokio::test]
async fn register_with_valid_used_and_expired_invites() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };

    let invite = new_invite(&app).await;
    let ok = register_with(&app, &invite, "Alice", 1).await;
    assert_eq!(ok.status, StatusCode::OK, "{}", ok.text());
    let j = ok.json();
    assert_eq!(j["username"], "alice");
    assert_eq!(j["is_admin"], false);
    assert_eq!(j["mode"], "blind");
    let token = j["device_token"].as_str().expect("token").to_owned();

    // the token works, and the keybag sent at registration is stored as version 1
    let kb = get(&app.router, "/api/keybag", Some(&token)).await;
    assert_eq!(kb.status, StatusCode::OK);
    assert_eq!(kb.json()["version"], 1);
    assert_eq!(kb.json()["keybag"], b64(b"keybag-bytes"));

    // the same invite does not work twice
    let again = register_with(&app, &invite, "bob", 2).await;
    assert_eq!(again.status, StatusCode::FORBIDDEN);
    assert_eq!(again.json()["error"], "invalid_invite");

    // expired
    let old = new_invite(&app).await;
    sqlx::query("UPDATE invites SET expires_at = 1")
        .execute(&app.pool)
        .await
        .expect("expire");
    let r = register_with(&app, &old, "carol", 3).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN);

    // unknown, malformed
    let r = register_with(&app, &key(9), "dave", 4).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN);
    let r = register_with(&app, "nonsense", "dave", 4).await;
    assert_eq!(r.status, StatusCode::FORBIDDEN);

    // a taken name does not use the invite up
    let fresh = new_invite(&app).await;
    let r = register_with(&app, &fresh, "ALICE", 5).await;
    assert_eq!(r.status, StatusCode::CONFLICT);
    let r = register_with(&app, &fresh, "erin", 5).await;
    assert_eq!(r.status, StatusCode::OK);

    // bad input
    let fresh = new_invite(&app).await;
    let r = register_with(&app, &fresh, "a b", 6).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    let r = post_json(
        &app.router,
        "/api/auth/register",
        None,
        &json!({"invite": fresh, "username": "frank", "auth_key": "short", "mode": "blind", "keybag": ""}),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    // the invite survived the failed attempts
    assert_eq!(
        register_with(&app, &fresh, "frank", 6).await.status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn admin_invites_bind_to_a_name_and_grant_admin() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let t = admin::create_invite(&app.pool, 3600, true, Some("root"))
        .await
        .expect("invite");
    let wrong = register_with(&app, t.expose(), "someone", 1).await;
    assert_eq!(wrong.status, StatusCode::FORBIDDEN);
    let r = register_with(&app, t.expose(), "root", 1).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.json()["is_admin"], true);
}

#[tokio::test]
async fn login_needs_the_right_key() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    user(&app, "alice", 1).await;

    let wrong = login(&app, "alice", 2).await;
    assert_eq!(wrong.status, StatusCode::UNAUTHORIZED);
    assert_eq!(wrong.json()["error"], "invalid_credentials");
    let unknown = login(&app, "nobody", 1).await;
    assert_eq!(unknown.status, StatusCode::UNAUTHORIZED);
    assert_eq!(unknown.json()["error"], wrong.json()["error"]);

    let ok = login(&app, "Alice", 1).await;
    assert_eq!(ok.status, StatusCode::OK);
    assert_eq!(ok.json()["username"], "alice");
    let token = ok.json()["device_token"]
        .as_str()
        .expect("token")
        .to_owned();
    assert_eq!(
        get(&app.router, "/api/devices", Some(&token)).await.status,
        StatusCode::OK
    );

    // only hashes are stored: neither the token nor the key is in the database
    let rows: Vec<(Vec<u8>,)> = sqlx::query_as("SELECT token_hash FROM devices")
        .fetch_all(&app.pool)
        .await
        .expect("rows");
    assert!(
        rows.iter()
            .all(|r| r.0 != token.as_bytes() && r.0.len() == 32)
    );
    let (hash,): (Vec<u8>,) = sqlx::query_as("SELECT auth_hash FROM accounts")
        .fetch_one(&app.pool)
        .await
        .expect("hash");
    assert_ne!(hash, vec![1u8; 32]);
}

#[tokio::test]
async fn logout_and_revocation_end_a_token() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let first = user(&app, "alice", 1).await;
    let second = login(&app, "alice", 1).await.json()["device_token"]
        .as_str()
        .expect("token")
        .to_owned();

    let devices = get(&app.router, "/api/devices", Some(&first)).await.json();
    let list = devices["devices"].as_array().expect("devices");
    assert_eq!(list.len(), 2);
    let other_id = list.iter().find(|d| d["current"] == false).expect("other")["id"]
        .as_str()
        .expect("id")
        .to_owned();

    // revoke the other device from the first one
    let r = delete(
        &app.router,
        &format!("/api/devices/{other_id}"),
        Some(&first),
        &[],
    )
    .await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    assert_eq!(
        get(&app.router, "/api/keybag", Some(&second)).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        delete(
            &app.router,
            &format!("/api/devices/{other_id}"),
            Some(&first),
            &[]
        )
        .await
        .status,
        StatusCode::NOT_FOUND
    );

    // logout revokes the current one
    let r = send(
        &app.router,
        "POST",
        "/api/auth/logout",
        Some(&first),
        &[],
        vec![],
    )
    .await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    assert_eq!(
        get(&app.router, "/api/keybag", Some(&first)).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        get(&app.router, "/api/store/list", Some(&first))
            .await
            .status,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn devices_of_others_cannot_be_revoked() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let alice = user(&app, "alice", 1).await;
    let bob = user(&app, "bob", 2).await;
    let alice_dev = get(&app.router, "/api/devices", Some(&alice)).await.json()["devices"][0]["id"]
        .as_str()
        .expect("id")
        .to_owned();
    let r = delete(
        &app.router,
        &format!("/api/devices/{alice_dev}"),
        Some(&bob),
        &[],
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    assert_eq!(
        get(&app.router, "/api/keybag", Some(&alice)).await.status,
        StatusCode::OK
    );
    let list = get(&app.router, "/api/devices", Some(&bob)).await.json();
    assert_eq!(list["devices"].as_array().expect("devices").len(), 1);
}

#[tokio::test]
async fn disabled_accounts_lose_access() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let t = user(&app, "alice", 1).await;
    assert!(
        admin::set_disabled(&app.pool, "alice", true)
            .await
            .expect("disable")
    );
    assert_eq!(
        get(&app.router, "/api/keybag", Some(&t)).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        login(&app, "alice", 1).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert!(
        admin::set_disabled(&app.pool, "alice", false)
            .await
            .expect("enable")
    );
    assert_eq!(
        get(&app.router, "/api/keybag", Some(&t)).await.status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn keybag_versions_are_checked() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let t = user(&app, "alice", 1).await;
    let put_kb = |bytes: &'static [u8], base: i64| {
        let router = app.router.clone();
        let t = t.clone();
        async move {
            send(
                &router,
                "PUT",
                "/api/keybag",
                Some(&t),
                &[("content-type", "application/json")],
                json!({"keybag": b64(bytes), "base_version": base})
                    .to_string()
                    .into_bytes(),
            )
            .await
        }
    };
    let r = put_kb(b"v2", 1).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.json()["version"], 2);
    assert_eq!(
        put_kb(b"stale", 1).await.status,
        StatusCode::PRECONDITION_FAILED
    );
    let kb = get(&app.router, "/api/keybag", Some(&t)).await.json();
    assert_eq!(kb["keybag"], b64(b"v2"));
    assert_eq!(kb["version"], 2);

    let big = vec![0u8; 70 * 1024];
    let r = put_kb(Box::leak(big.into_boxed_slice()), 2).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn login_is_rate_limited_per_account() {
    let Some(app) = setup(|c| c.rate_account_per_min = 3).await else {
        return;
    };
    user(&app, "alice", 1).await; // used one of the three for the name
    assert_eq!(
        login(&app, "alice", 9).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        login(&app, "alice", 9).await.status,
        StatusCode::UNAUTHORIZED
    );
    let r = login(&app, "alice", 1).await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS);
    assert!(r.headers.get("retry-after").is_some());
    // another name is not affected
    assert_eq!(login(&app, "bob", 1).await.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn login_is_rate_limited_per_address() {
    let Some(app) = setup(|c| c.rate_ip_per_min = 2).await else {
        return;
    };
    assert_eq!(login(&app, "a1", 1).await.status, StatusCode::UNAUTHORIZED);
    assert_eq!(login(&app, "a2", 1).await.status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        login(&app, "a3", 1).await.status,
        StatusCode::TOO_MANY_REQUESTS
    );
}

// ---- store -------------------------------------------------------------------------------------

#[tokio::test]
async fn write_read_roundtrip_and_overwrite() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let t = user(&app, "alice", 1).await;
    let w = put(
        &app.router,
        "/api/store/file/dir/a.bin",
        Some(&t),
        &[],
        b"hello",
    )
    .await;
    assert_eq!(w.status, StatusCode::OK, "{}", w.text());
    assert_eq!(w.json()["size"], 5);
    let r = get(&app.router, "/api/store/file/dir/a.bin", Some(&t)).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.body, b"hello");
    assert_eq!(r.etag(), w.etag());
    assert!(!w.etag().is_empty());

    put(
        &app.router,
        "/api/store/file/dir/a.bin",
        Some(&t),
        &[],
        b"changed",
    )
    .await;
    assert_eq!(
        get(&app.router, "/api/store/file/dir/a.bin", Some(&t))
            .await
            .body,
        b"changed"
    );
    let missing = get(&app.router, "/api/store/file/dir/none", Some(&t)).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);

    // an unchanged file can be answered with 304
    let e = get(&app.router, "/api/store/file/dir/a.bin", Some(&t))
        .await
        .etag();
    let r = send(
        &app.router,
        "GET",
        "/api/store/file/dir/a.bin",
        Some(&t),
        &[("if-none-match", &e)],
        vec![],
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_MODIFIED);

    // empty file, binary content
    let bin: Vec<u8> = (0..=255).collect();
    put(&app.router, "/api/store/file/bin", Some(&t), &[], &bin).await;
    assert_eq!(
        get(&app.router, "/api/store/file/bin", Some(&t)).await.body,
        bin
    );
    assert_eq!(
        put(&app.router, "/api/store/file/empty", Some(&t), &[], b"")
            .await
            .status,
        StatusCode::OK
    );
    assert!(
        get(&app.router, "/api/store/file/empty", Some(&t))
            .await
            .body
            .is_empty()
    );
    // no temporary files are left behind
    assert_eq!(
        std::fs::read_dir(app.cfg.tmp_dir())
            .map(Iterator::count)
            .unwrap_or(0),
        0
    );
}

#[tokio::test]
async fn path_traversal_is_refused() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let t = user(&app, "alice", 1).await;
    let bad = [
        "..%2Fescape.txt",
        "%2e%2e%2Fescape.txt",
        "a/%2e%2e/%2e%2e/escape.txt",
        "a/../escape.txt",
        "../escape.txt",
        "a%5C..%5Cescape.txt",
        "a%00b",
        "a//b",
        "%2Fetc%2Fpasswd",
        ".",
        "a/./b",
    ];
    for p in bad {
        let uri = format!("/api/store/file/{p}");
        for method in ["PUT", "GET", "DELETE"] {
            let r = send(&app.router, method, &uri, Some(&t), &[], b"x".to_vec()).await;
            assert!(
                r.status == StatusCode::BAD_REQUEST || r.status == StatusCode::NOT_FOUND,
                "{method} {uri} gave {}",
                r.status
            );
            assert_ne!(r.body, b"x");
        }
    }
    for q in ["..", "a/../..", "/abs", "a\\b", "a//b"] {
        let r = get(
            &app.router,
            &format!("/api/store/list?dir={}", q.replace('\\', "%5C")),
            Some(&t),
        )
        .await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "list dir={q}");
    }
    put(&app.router, "/api/store/file/ok", Some(&t), &[], b"data").await;
    for (from, to) in [
        ("ok", "../escape.txt"),
        ("../ok", "fine"),
        ("ok", "/abs"),
        ("ok", ""),
        ("", "x"),
        ("ok", "a\\b"),
    ] {
        let r = post_json(
            &app.router,
            "/api/store/move",
            Some(&t),
            &json!({"from": from, "to": to}),
        )
        .await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "move {from:?} -> {to:?}");
    }
    assert_eq!(
        get(&app.router, "/api/store/file/ok", Some(&t)).await.body,
        b"data"
    );

    // nothing was written anywhere outside an account directory
    fn files_under(p: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        if let Ok(rd) = std::fs::read_dir(p) {
            for e in rd.flatten() {
                let path = e.path();
                if path.is_dir() {
                    files_under(&path, out);
                } else {
                    out.push(path);
                }
            }
        }
    }
    let mut found = Vec::new();
    files_under(app.dir.path(), &mut found);
    assert!(
        found
            .iter()
            .all(|f| f.file_name().is_some_and(|n| n == "ok")),
        "{found:?}"
    );
    assert!(!app.dir.path().join("escape.txt").exists());
    assert!(!app.cfg.store_dir().join("escape.txt").exists());
}

#[tokio::test]
async fn quota_and_size_limits() {
    let Some(app) = setup(|c| c.max_file_bytes = 100).await else {
        return;
    };
    let t = user(&app, "alice", 1).await;
    assert!(
        admin::set_quota(&app.pool, "alice", 10)
            .await
            .expect("quota")
    );

    assert_eq!(
        put(&app.router, "/api/store/file/a", Some(&t), &[], b"123456")
            .await
            .status,
        StatusCode::OK
    );
    let r = put(&app.router, "/api/store/file/b", Some(&t), &[], b"123456").await;
    assert_eq!(r.status, StatusCode::INSUFFICIENT_STORAGE);
    assert_eq!(r.json()["error"], "quota_exceeded");
    assert_eq!(
        get(&app.router, "/api/store/file/b", Some(&t)).await.status,
        StatusCode::NOT_FOUND
    );

    // replacing a file counts only the difference
    assert_eq!(
        put(
            &app.router,
            "/api/store/file/a",
            Some(&t),
            &[],
            b"123456789"
        )
        .await
        .status,
        StatusCode::OK
    );
    assert_eq!(
        put(
            &app.router,
            "/api/store/file/a",
            Some(&t),
            &[],
            b"12345678901"
        )
        .await
        .status,
        StatusCode::INSUFFICIENT_STORAGE
    );
    assert_eq!(
        get(&app.router, "/api/store/file/a", Some(&t)).await.body,
        b"123456789"
    );

    // removing frees space
    assert_eq!(
        delete(&app.router, "/api/store/file/a", Some(&t), &[])
            .await
            .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        put(
            &app.router,
            "/api/store/file/b",
            Some(&t),
            &[],
            b"1234567890"
        )
        .await
        .status,
        StatusCode::OK
    );
    let users = admin::list_users(&app.pool).await.expect("users");
    assert_eq!(users[0].used_bytes, 10);

    // the file size limit applies to a declared length and to a body that lies about it
    let big = vec![b'x'; 101];
    let r = put(
        &app.router,
        "/api/store/file/big",
        Some(&t),
        &[("content-length", "101")],
        &big,
    )
    .await;
    assert_eq!(r.status, StatusCode::PAYLOAD_TOO_LARGE);
    let r = put(&app.router, "/api/store/file/big", Some(&t), &[], &big).await;
    assert_eq!(r.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        get(&app.router, "/api/store/file/big", Some(&t))
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        std::fs::read_dir(app.cfg.tmp_dir())
            .map(Iterator::count)
            .unwrap_or(0),
        0
    );
}

#[tokio::test]
async fn parallel_writes_cannot_exceed_the_quota() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let t = user(&app, "alice", 1).await;
    admin::set_quota(&app.pool, "alice", 50)
        .await
        .expect("quota");
    let mut jobs = Vec::new();
    for i in 0..8 {
        let router = app.router.clone();
        let t = t.clone();
        jobs.push(tokio::spawn(async move {
            put(
                &router,
                &format!("/api/store/file/f{i}"),
                Some(&t),
                &[],
                &[b'x'; 20],
            )
            .await
            .status
        }));
    }
    let mut ok = 0;
    for j in jobs {
        if j.await.expect("join") == StatusCode::OK {
            ok += 1;
        }
    }
    assert_eq!(ok, 2);
    assert_eq!(
        admin::list_users(&app.pool).await.expect("users")[0].used_bytes,
        40
    );
}

#[tokio::test]
async fn conditional_writes_and_removals() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let t = user(&app, "alice", 1).await;
    let uri = "/api/store/file/doc";

    let first = put(&app.router, uri, Some(&t), &[("if-none-match", "*")], b"v1").await;
    assert_eq!(first.status, StatusCode::OK);
    let e1 = first.etag();
    assert_eq!(
        put(
            &app.router,
            uri,
            Some(&t),
            &[("if-none-match", "*")],
            b"nope"
        )
        .await
        .status,
        StatusCode::PRECONDITION_FAILED
    );
    assert_eq!(
        put(
            &app.router,
            uri,
            Some(&t),
            &[("if-match", "\"wrong\"")],
            b"nope"
        )
        .await
        .status,
        StatusCode::PRECONDITION_FAILED
    );
    assert_eq!(get(&app.router, uri, Some(&t)).await.body, b"v1");

    let second = put(&app.router, uri, Some(&t), &[("if-match", &e1)], b"v2").await;
    assert_eq!(second.status, StatusCode::OK);
    let e2 = second.etag();
    assert_ne!(e1, e2);
    // the old ETag no longer matches: someone else changed the file in between
    let stale = put(&app.router, uri, Some(&t), &[("if-match", &e1)], b"v3").await;
    assert_eq!(stale.status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(get(&app.router, uri, Some(&t)).await.body, b"v2");

    // If-Match on a file that is not there is a conflict too
    assert_eq!(
        put(
            &app.router,
            "/api/store/file/new",
            Some(&t),
            &[("if-match", &e1)],
            b"x"
        )
        .await
        .status,
        StatusCode::PRECONDITION_FAILED
    );
    assert_eq!(
        delete(
            &app.router,
            "/api/store/file/new",
            Some(&t),
            &[("if-match", &e1)]
        )
        .await
        .status,
        StatusCode::PRECONDITION_FAILED
    );

    assert_eq!(
        delete(&app.router, uri, Some(&t), &[("if-match", &e1)])
            .await
            .status,
        StatusCode::PRECONDITION_FAILED
    );
    assert_eq!(get(&app.router, uri, Some(&t)).await.status, StatusCode::OK);
    assert_eq!(
        delete(&app.router, uri, Some(&t), &[("if-match", &e2)])
            .await
            .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        get(&app.router, uri, Some(&t)).await.status,
        StatusCode::NOT_FOUND
    );
    // removing what is not there is no error
    assert_eq!(
        delete(&app.router, uri, Some(&t), &[]).await.status,
        StatusCode::NO_CONTENT
    );
}

#[tokio::test]
async fn racing_conditional_writes_have_one_winner() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let t = user(&app, "alice", 1).await;
    let base = put(&app.router, "/api/store/file/doc", Some(&t), &[], b"base")
        .await
        .etag();
    let mut jobs = Vec::new();
    for i in 0..6 {
        let router = app.router.clone();
        let t = t.clone();
        let base = base.clone();
        jobs.push(tokio::spawn(async move {
            put(
                &router,
                "/api/store/file/doc",
                Some(&t),
                &[("if-match", &base)],
                format!("writer {i}").as_bytes(),
            )
            .await
            .status
        }));
    }
    let mut ok = 0;
    for j in jobs {
        if j.await.expect("join") == StatusCode::OK {
            ok += 1;
        }
    }
    assert_eq!(ok, 1);
}

#[tokio::test]
async fn list_stamps_move_and_delete_directories() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let t = user(&app, "alice", 1).await;
    let r = &app.router;
    for (p, c) in [("a/1", "one"), ("a/b/2", "two"), ("c", "see")] {
        assert_eq!(
            put(
                r,
                &format!("/api/store/file/{p}"),
                Some(&t),
                &[],
                c.as_bytes()
            )
            .await
            .status,
            StatusCode::OK
        );
    }

    let l = get(r, "/api/store/list", Some(&t)).await.json();
    let names: Vec<(&str, &str)> = l["entries"]
        .as_array()
        .expect("entries")
        .iter()
        .map(|e| {
            (
                e["name"].as_str().expect("name"),
                e["type"].as_str().expect("type"),
            )
        })
        .collect();
    assert_eq!(names, vec![("a", "dir"), ("c", "file")]);
    let l = get(r, "/api/store/list?dir=a", Some(&t)).await.json();
    assert_eq!(l["entries"].as_array().expect("entries").len(), 2);
    assert!(
        get(r, "/api/store/list?dir=nothing", Some(&t)).await.json()["entries"]
            .as_array()
            .expect("entries")
            .is_empty()
    );

    // stamps change with anything below
    let s1 = get(r, "/api/store/stamps", Some(&t)).await.json()["stamps"].clone();
    assert!(s1.get("").is_some() && s1.get("a").is_some() && s1.get("c").is_some());
    put(r, "/api/store/file/a/b/2", Some(&t), &[], b"changed").await;
    let s2 = get(r, "/api/store/stamps", Some(&t)).await.json()["stamps"].clone();
    assert_ne!(s1[""], s2[""]);
    assert_ne!(s1["a"], s2["a"]);
    assert_eq!(s1["c"], s2["c"]);
    let sa = get(r, "/api/store/stamps?dir=a", Some(&t)).await.json()["stamps"].clone();
    assert!(sa.get("b").is_some());
    assert!(
        get(r, "/api/store/stamps?dir=none", Some(&t)).await.json()["stamps"]
            .as_object()
            .expect("map")
            .is_empty()
    );

    // writing a file where a directory is, or below a file, is refused
    assert_eq!(
        put(r, "/api/store/file/a", Some(&t), &[], b"x")
            .await
            .status,
        StatusCode::CONFLICT
    );
    assert_eq!(
        put(r, "/api/store/file/c/x", Some(&t), &[], b"x")
            .await
            .status,
        StatusCode::CONFLICT
    );

    // move a directory
    assert_eq!(
        post_json(
            r,
            "/api/store/move",
            Some(&t),
            &json!({"from": "a", "to": "z/y"})
        )
        .await
        .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        get(r, "/api/store/file/z/y/b/2", Some(&t)).await.body,
        b"changed"
    );
    assert_eq!(
        get(r, "/api/store/file/a/1", Some(&t)).await.status,
        StatusCode::NOT_FOUND
    );
    // moving what is not there is no error; moving into itself is refused
    assert_eq!(
        post_json(
            r,
            "/api/store/move",
            Some(&t),
            &json!({"from": "a", "to": "q"})
        )
        .await
        .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        post_json(
            r,
            "/api/store/move",
            Some(&t),
            &json!({"from": "z", "to": "z/inner"})
        )
        .await
        .status,
        StatusCode::BAD_REQUEST
    );
    // a file replaces a file at the target
    assert_eq!(
        post_json(
            r,
            "/api/store/move",
            Some(&t),
            &json!({"from": "c", "to": "z/y/1"})
        )
        .await
        .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(get(r, "/api/store/file/z/y/1", Some(&t)).await.body, b"see");
    assert_eq!(
        get(r, "/api/store/file/c", Some(&t)).await.status,
        StatusCode::NOT_FOUND
    );
    // a name with SQL wildcards is not a pattern
    put(r, "/api/store/file/50%25_x/f", Some(&t), &[], b"p").await;
    put(r, "/api/store/file/50abx/f", Some(&t), &[], b"q").await;
    assert_eq!(
        delete(r, "/api/store/file/50%25_x", Some(&t), &[])
            .await
            .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(get(r, "/api/store/file/50abx/f", Some(&t)).await.body, b"q");

    // removing a directory removes everything below; usage follows
    let dir_etag = get(r, "/api/store/stamps", Some(&t)).await.json()["stamps"]["z"]
        .as_str()
        .expect("etag")
        .to_owned();
    assert_eq!(
        delete(
            r,
            "/api/store/file/z",
            Some(&t),
            &[("if-match", "\"stale\"")]
        )
        .await
        .status,
        StatusCode::PRECONDITION_FAILED
    );
    assert_eq!(
        delete(r, "/api/store/file/z", Some(&t), &[("if-match", &dir_etag)])
            .await
            .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        get(r, "/api/store/file/z/y/b/2", Some(&t)).await.status,
        StatusCode::NOT_FOUND
    );
    let l = get(r, "/api/store/list", Some(&t)).await.json();
    assert_eq!(l["entries"].as_array().expect("entries").len(), 1);
    assert_eq!(
        admin::list_users(&app.pool).await.expect("users")[0].used_bytes,
        1
    );
}

#[tokio::test]
async fn another_accounts_token_reaches_nothing_of_mine() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let alice = user(&app, "alice", 1).await;
    let bob = user(&app, "bob", 2).await;
    let r = &app.router;
    put(
        r,
        "/api/store/file/secret.txt",
        Some(&alice),
        &[],
        b"alice-data",
    )
    .await;
    put(r, "/api/store/file/d/inner", Some(&alice), &[], b"inner").await;
    let alice_stamps = get(r, "/api/store/stamps", Some(&alice)).await.json();

    // bob sees nothing of alice's
    assert_eq!(
        get(r, "/api/store/file/secret.txt", Some(&bob))
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        get(r, "/api/store/file/d/inner", Some(&bob)).await.status,
        StatusCode::NOT_FOUND
    );
    assert!(
        get(r, "/api/store/list", Some(&bob)).await.json()["entries"]
            .as_array()
            .expect("entries")
            .is_empty()
    );
    assert!(
        get(r, "/api/store/list?dir=d", Some(&bob)).await.json()["entries"]
            .as_array()
            .expect("entries")
            .is_empty()
    );
    assert!(
        get(r, "/api/store/stamps", Some(&bob)).await.json()["stamps"]
            .as_object()
            .expect("map")
            .is_empty()
    );
    // bob's removal and move do nothing to alice's files
    assert_eq!(
        delete(r, "/api/store/file/secret.txt", Some(&bob), &[])
            .await
            .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        delete(r, "/api/store/file/d", Some(&bob), &[]).await.status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        post_json(
            r,
            "/api/store/move",
            Some(&bob),
            &json!({"from": "secret.txt", "to": "mine"})
        )
        .await
        .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        get(r, "/api/store/file/mine", Some(&bob)).await.status,
        StatusCode::NOT_FOUND
    );
    // bob's conditional write with alice's ETag does not match anything
    let alice_etag = get(r, "/api/store/file/secret.txt", Some(&alice))
        .await
        .etag();
    assert_eq!(
        put(
            r,
            "/api/store/file/secret.txt",
            Some(&bob),
            &[("if-match", &alice_etag)],
            b"evil"
        )
        .await
        .status,
        StatusCode::PRECONDITION_FAILED
    );
    // bob writing the same path writes bob's own file
    assert_eq!(
        put(
            r,
            "/api/store/file/secret.txt",
            Some(&bob),
            &[],
            b"bob-data"
        )
        .await
        .status,
        StatusCode::OK
    );
    assert_eq!(
        get(r, "/api/store/file/secret.txt", Some(&bob)).await.body,
        b"bob-data"
    );

    // nobody (no token) reaches anything either
    for (method, uri) in [
        ("GET", "/api/store/file/secret.txt"),
        ("PUT", "/api/store/file/secret.txt"),
        ("DELETE", "/api/store/file/secret.txt"),
        ("GET", "/api/store/list"),
        ("GET", "/api/store/stamps"),
    ] {
        assert_eq!(
            send(r, method, uri, None, &[], b"x".to_vec()).await.status,
            StatusCode::UNAUTHORIZED,
            "{method} {uri}"
        );
    }
    assert_eq!(
        post_json(
            r,
            "/api/store/move",
            None,
            &json!({"from": "secret.txt", "to": "x"})
        )
        .await
        .status,
        StatusCode::UNAUTHORIZED
    );
    // alice's token with the account id of bob in the URL is meaningless: there is no such parameter
    assert_eq!(
        get(r, "/api/store/file/secret.txt", Some(&alice))
            .await
            .body,
        b"alice-data"
    );
    assert_eq!(
        get(r, "/api/store/file/d/inner", Some(&alice)).await.body,
        b"inner"
    );
    assert_eq!(
        get(r, "/api/store/stamps", Some(&alice)).await.json(),
        alice_stamps
    );

    // bob's keybag and devices are bob's
    assert_eq!(
        get(r, "/api/devices", Some(&bob)).await.json()["devices"]
            .as_array()
            .expect("devices")
            .len(),
        1
    );

    // on disk, each account has its own directory
    let dirs = std::fs::read_dir(app.cfg.store_dir())
        .map(Iterator::count)
        .unwrap_or(0);
    assert_eq!(dirs, 2);
}

// ---- device sync and live rooms: the token check with a real database -----------------------

#[tokio::test]
async fn rooms_need_a_valid_device_token() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let device = common::Device::new(1);
    let sync_path = format!("/api/sync/{}", device.room);
    let live_path = format!("/api/live/{}", device.room);
    let alice = user(&app, "alice", 1).await;

    // header token and subprotocol token both work; the subprotocol is echoed back
    let bearer = format!("Bearer {alice}");
    let (_a, chosen) = common::open(&app.router, &sync_path, &[("authorization", &bearer)], &[])
        .await
        .expect("header token");
    assert_eq!(chosen, None);
    let proto = format!("notation-token.{alice}");
    let (_b, chosen) = common::open(&app.router, &sync_path, &[], &[&proto])
        .await
        .expect("subprotocol token");
    assert_eq!(chosen.as_deref(), Some(proto.as_str()));
    let (_c, _) = common::open(&app.router, &live_path, &[], &[&proto])
        .await
        .expect("live with subprotocol token");

    // an unknown (well-formed) token, and a token in the query, are refused
    let unknown = format!("notation-token.{}", key(9));
    assert_eq!(
        common::open(&app.router, &sync_path, &[], &[&unknown])
            .await
            .err(),
        Some(401)
    );
    let query = format!("{sync_path}?token={alice}");
    assert_eq!(
        common::open(&app.router, &query, &[], &[]).await.err(),
        Some(401)
    );
}

#[tokio::test]
async fn revoked_and_disabled_tokens_cannot_open_rooms() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let device = common::Device::new(1);
    let path = format!("/api/sync/{}", device.room);
    let alice = user(&app, "alice", 1).await;
    let bob = user(&app, "bob", 2).await;
    let proto = |t: &str| format!("notation-token.{t}");

    assert!(
        common::open(&app.router, &path, &[], &[&proto(&alice)])
            .await
            .is_ok()
    );
    assert!(
        admin::set_disabled(&app.pool, "alice", true)
            .await
            .expect("disable")
    );
    assert_eq!(
        common::open(&app.router, &path, &[], &[&proto(&alice)])
            .await
            .err(),
        Some(401)
    );
    // bob is not affected
    assert!(
        common::open(&app.router, &path, &[], &[&proto(&bob)])
            .await
            .is_ok()
    );
    let out = post_json(&app.router, "/api/auth/logout", Some(&bob), &json!({})).await;
    assert_eq!(out.status, StatusCode::NO_CONTENT);
    assert_eq!(
        common::open(&app.router, &path, &[], &[&proto(&bob)])
            .await
            .err(),
        Some(401)
    );
}

#[tokio::test]
async fn members_with_the_secret_relay_and_others_with_a_token_cannot_join() {
    let Some(app) = setup(|_| {}).await else {
        return;
    };
    let alice = user(&app, "alice", 1).await;
    let bob = user(&app, "bob", 2).await;
    let device = common::Device::new(3);
    let stranger = common::Device::new(4);
    let proto = |t: &str| format!("notation-token.{t}");
    let (a, b) = (proto(&alice), proto(&bob));

    // two devices of one profile, on two accounts' tokens, meet in the room (the room is named
    // by the profile's key, the token only says "a member of this server")
    let path = format!("/api/sync/{}", device.room);
    let (mut one, _) = common::open(&app.router, &path, &[], &[&a])
        .await
        .expect("one");
    let nonce = common::read_challenge(&mut one).await;
    common::send_text(&mut one, &device.answer(&device.room, &nonce)).await;
    assert_eq!(
        common::next_text(&mut one).await.as_deref(),
        Some(r#"{"s":"ready"}"#)
    );
    let (mut two, _) = common::open(&app.router, &path, &[], &[&b])
        .await
        .expect("two");
    let nonce = common::read_challenge(&mut two).await;
    common::send_text(&mut two, &device.answer(&device.room, &nonce)).await;
    assert_eq!(
        common::next_text(&mut two).await.as_deref(),
        Some(r#"{"s":"ready"}"#)
    );
    common::send_text(&mut one, "sealed").await;
    assert_eq!(common::next_text(&mut two).await.as_deref(), Some("sealed"));

    // a member who does not know the profile's secret gets nowhere, token or not
    let (mut c, _) = common::open(&app.router, &path, &[], &[&b])
        .await
        .expect("upgrade");
    let nonce = common::read_challenge(&mut c).await;
    common::send_text(&mut c, &stranger.answer(&device.room, &nonce)).await;
    assert_eq!(common::close_code(&mut c).await, 1008);
}

#[tokio::test]
async fn the_socket_cap_is_per_account() {
    let Some(app) = setup(|c| c.max_sockets_per_account = 2).await else {
        return;
    };
    let alice = user(&app, "alice", 1).await;
    let bob = user(&app, "bob", 2).await;
    let proto = |t: &str| format!("notation-token.{t}");
    let room = |n: u8| format!("/api/live/{n:032x}");

    let (_a1, _) = common::open(&app.router, &room(1), &[], &[&proto(&alice)])
        .await
        .expect("1");
    let (_a2, _) = common::open(&app.router, &room(2), &[], &[&proto(&alice)])
        .await
        .expect("2");
    assert_eq!(
        common::open(&app.router, &room(3), &[], &[&proto(&alice)])
            .await
            .err(),
        Some(429)
    );
    assert!(
        common::open(&app.router, &room(3), &[], &[&proto(&bob)])
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn the_ninth_live_device_of_a_room_gets_429_through_the_real_router() {
    let Some(app) = setup(|c| c.max_sockets_per_account = 100).await else {
        return;
    };
    let alice = user(&app, "alice", 1).await;
    let proto = format!("notation-token.{alice}");
    let path = format!("/api/live/{}", "ab".repeat(16));
    let mut held = Vec::new();
    for _ in 0..8 {
        held.push(
            common::open(&app.router, &path, &[], &[&proto])
                .await
                .expect("peer")
                .0,
        );
    }
    assert_eq!(
        common::open(&app.router, &path, &[], &[&proto]).await.err(),
        Some(429)
    );
}
