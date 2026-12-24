//! Tests of sharing between accounts (`/api/people`, `/api/shares`, `/api/store/shared/...`) on the
//! real router (with the fake worker, for the open-room rule). The tests that need PostgreSQL read DATABASE_URL and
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
use common::{Client, WAIT, close_code, next_binary, open, send_binary};
use notation_server::app::{AppState, router};
use notation_server::auth::{AuthKey, Mode, NewAccount, insert_account, insert_device};
use notation_server::blind::codec::{decode_raw, encode_frame};
use notation_server::config::Config;
use notation_server::db;
use notation_server::ids::AccountId;
use notation_server::worker::meta::record_saved;
use notation_server::worker::{SavedFn, ServerSecret, WorkerConfig, Workers};
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;

#[allow(dead_code)]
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
    http_with(app, method, uri, token, body, &[]).await
}

async fn http_with(
    app: &App,
    method: &str,
    uri: &str,
    token: Option<&str>,
    body: &[u8],
    extra: &[(&str, &str)],
) -> Reply {
    let mut req = Request::builder().method(method).uri(uri);
    for (k, v) in extra {
        req = req.header(*k, *v);
    }
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    if matches!(method, "POST" | "PATCH" | "PUT") {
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

async fn api(app: &App, method: &str, uri: &str, token: Option<&str>, body: Value) -> Reply {
    let bytes = if body.is_null() {
        Vec::new()
    } else {
        body.to_string().into_bytes()
    };
    http(app, method, uri, token, &bytes).await
}

const PLACE: &str = "Notation Shares/Physics (Notation 3fa9c1)";
const PLACE_URI: &str = "Notation%20Shares/Physics%20(Notation%203fa9c1)";

struct Trio {
    alice: (AccountId, String),
    bob: (AccountId, String),
    carol: (AccountId, String),
}

/// alice (transparent owner), bob (grantee), carol (a third account).
async fn trio(app: &App) -> Trio {
    Trio {
        alice: account(app, "alice", Mode::Transparent).await,
        bob: account(app, "bobby", Mode::Transparent).await,
        carol: account(app, "carol1", Mode::Transparent).await,
    }
}

async fn put_file(app: &App, token: &str, path: &str, bytes: &[u8]) {
    let r = http(
        app,
        "PUT",
        &format!("/api/store/file/{path}"),
        Some(token),
        bytes,
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{path}");
}

async fn share(app: &App, owner: &str, place: &str, user: &str, role: &str) -> String {
    let r = api(
        app,
        "POST",
        "/api/shares",
        Some(owner),
        json!({"place": place, "username": user, "role": role}),
    )
    .await;
    assert_eq!(
        r.status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&r.body)
    );
    r.json()["id"].as_str().expect("id").to_owned()
}

async fn accept(app: &App, token: &str, id: &str) {
    let r = api(
        app,
        "POST",
        &format!("/api/shares/{id}/accept"),
        Some(token),
        Value::Null,
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
}

/// A shared place with one file in it, accepted. Returns the share id.
async fn ready(app: &App, t: &Trio, role: &str) -> String {
    put_file(app, &t.alice.1, &format!("{PLACE_URI}/a.txt"), b"alpha").await;
    put_file(app, &t.alice.1, &format!("{PLACE_URI}/sub/b.txt"), b"beta").await;
    put_file(app, &t.alice.1, "secret.txt", b"private").await;
    let id = share(app, &t.alice.1, PLACE, "bobby", role).await;
    accept(app, &t.bob.1, &id).await;
    id
}

fn s(id: &str, rest: &str) -> String {
    format!("/api/store/shared/{id}/{rest}")
}

async fn make_admin(app: &App, name: &str) {
    sqlx::query("UPDATE accounts SET is_admin = TRUE WHERE username = $1")
        .bind(name)
        .execute(&app.pool)
        .await
        .expect("admin");
}

// ---- no database needed ---------------------------------------------------------------------

#[tokio::test]
async fn every_sharing_route_needs_a_token() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://nobody@127.0.0.1:1/none")
        .expect("lazy pool");
    let dir = std::env::temp_dir().join("notation-server-sharing-nodb");
    let router = router(AppState::new(
        pool,
        test_config(&dir, "postgres://nobody@127.0.0.1:1/none"),
    ));
    let id = "00000000-0000-0000-0000-000000000001";
    let routes = [
        ("GET", "/api/people?q=ab".to_owned()),
        ("POST", "/api/shares".to_owned()),
        ("GET", "/api/shares".to_owned()),
        ("DELETE", "/api/shares?place=x".to_owned()),
        ("GET", "/api/shares/incoming".to_owned()),
        ("PATCH", format!("/api/shares/{id}")),
        ("DELETE", format!("/api/shares/{id}")),
        ("POST", format!("/api/shares/{id}/accept")),
        ("GET", s(id, "list")),
        ("GET", s(id, "stamps")),
        ("GET", s(id, "file/a")),
        ("PUT", s(id, "file/a")),
        ("DELETE", s(id, "file/a")),
        ("POST", s(id, "move")),
    ];
    for (method, uri) in routes {
        for auth in [None, Some("Bearer not-a-token")] {
            let mut req = Request::builder().method(method).uri(&uri);
            if let Some(a) = auth {
                req = req.header("authorization", a);
            }
            let resp = router
                .clone()
                .oneshot(req.body(Body::empty()).expect("request"))
                .await
                .expect("response");
            assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{method} {uri}");
        }
    }
}

// ---- people ---------------------------------------------------------------------------------

#[tokio::test]
async fn people_search_matches_the_start_of_a_name_and_hides_the_caller_and_disabled() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (_, me) = account(&app, "mallory", Mode::Transparent).await;
    for n in ["maria", "marco", "Marta_x", "bob99", "zed1"] {
        let n = n.to_lowercase();
        account(&app, &n, Mode::Blind).await;
    }
    sqlx::query("UPDATE accounts SET disabled = TRUE WHERE username = 'marco'")
        .execute(&app.pool)
        .await
        .expect("disable");
    let r = api(&app, "GET", "/api/people?q=MA", Some(&me), Value::Null).await;
    assert_eq!(r.status, StatusCode::OK);
    let names: Vec<_> = r.json()["people"]
        .as_array()
        .expect("list")
        .iter()
        .map(|p| p["username"].as_str().expect("name").to_owned())
        .collect();
    assert_eq!(names, vec!["maria", "marta_x"]);
    assert!(r.json()["people"][0]["id"].is_string());
    // the caller never appears; a wildcard is just text
    for q in ["mal", "%%", "_a"] {
        let r = api(
            &app,
            "GET",
            &format!("/api/people?q={q}"),
            Some(&me),
            Value::Null,
        )
        .await;
        assert_eq!(r.json()["people"].as_array().expect("list").len(), 0, "{q}");
    }
    for q in ["", "a", "%20a%20"] {
        let r = api(
            &app,
            "GET",
            &format!("/api/people?q={q}"),
            Some(&me),
            Value::Null,
        )
        .await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{q:?}");
        assert_eq!(r.json()["error"], "short_query");
    }
    assert_eq!(
        api(&app, "GET", "/api/people", Some(&me), Value::Null)
            .await
            .status,
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn people_search_returns_at_most_ten_and_can_be_limited_to_exact_names() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (_, me) = account(&app, "mallory", Mode::Transparent).await;
    for i in 0..14 {
        account(&app, &format!("user{i:02}"), Mode::Transparent).await;
    }
    let r = api(&app, "GET", "/api/people?q=user", Some(&me), Value::Null).await;
    assert_eq!(r.json()["people"].as_array().expect("list").len(), 10);
    // the admin turns the prefix search off: only an exact name matches
    let (_, boss) = account(&app, "boss", Mode::Transparent).await;
    make_admin(&app, "boss").await;
    let r = api(
        &app,
        "PUT",
        "/api/admin/settings",
        Some(&boss),
        json!({"people_search": false}),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.json()["people_search"], false);
    let r = api(&app, "GET", "/api/people?q=user", Some(&me), Value::Null).await;
    assert_eq!(r.json()["people"].as_array().expect("list").len(), 0);
    let r = api(&app, "GET", "/api/people?q=user07", Some(&me), Value::Null).await;
    assert_eq!(r.json()["people"][0]["username"], "user07");
    let r = api(&app, "GET", "/api/people?q=USER07", Some(&me), Value::Null).await;
    assert_eq!(r.json()["people"][0]["username"], "user07");
}

// ---- the shares API -------------------------------------------------------------------------

#[tokio::test]
async fn creating_a_share_validates_and_updates_the_role_of_an_existing_one() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    account(&app, "gone_user", Mode::Blind).await;
    sqlx::query("UPDATE accounts SET disabled = TRUE WHERE username = 'gone_user'")
        .execute(&app.pool)
        .await
        .expect("disable");
    let a = &t.alice.1;
    let post = |body: Value| {
        let (app, a) = (&app, a.as_str());
        async move { api(app, "POST", "/api/shares", Some(a), body).await }
    };
    let r = post(json!({"place": PLACE, "username": "alice", "role": "read"})).await;
    assert_eq!(
        (r.status.as_u16(), r.json()["error"].clone()),
        (400, json!("self_share"))
    );
    let r = post(json!({"place": PLACE, "username": "ALICE", "role": "read"})).await;
    assert_eq!(r.json()["error"], "self_share");
    for who in ["nobody", "gone_user", "x"] {
        let r = post(json!({"place": PLACE, "username": who, "role": "read"})).await;
        assert_eq!(r.status, StatusCode::NOT_FOUND, "{who}");
        assert_eq!(r.json()["error"], "no_such_person");
    }
    let r = post(json!({"place": PLACE, "username": "bobby", "role": "admin"})).await;
    assert_eq!(
        (r.status.as_u16(), r.json()["error"].clone()),
        (400, json!("bad_role"))
    );
    for place in ["", "/", "//", "/abs", "a/../b", "a//b", "a\\b", "./a"] {
        let r = post(json!({"place": place, "username": "bobby", "role": "read"})).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{place:?}");
        assert_eq!(r.json()["error"], "bad_path", "{place:?}");
    }
    let r =
        post(json!({"place": format!("{PLACE}///"), "username": "Bobby", "role": "read"})).await;
    assert_eq!(r.status, StatusCode::OK);
    let first = r.json();
    assert_eq!(first["place"], PLACE);
    assert_eq!(first["owner"], "alice");
    assert_eq!(first["grantee"]["username"], "bobby");
    assert_eq!(first["grantee"]["id"], t.bob.0.to_string());
    assert_eq!(first["role"], "read");
    assert_eq!(first["accepted"], false);
    assert!(first["created_at"].as_i64().expect("time") > 1_600_000_000);
    // the same (place, person) again changes the role and keeps the share (and its acceptance)
    accept(&app, &t.bob.1, first["id"].as_str().expect("id")).await;
    let r = post(json!({"place": PLACE, "username": "bobby", "role": "write"})).await;
    let second = r.json();
    assert_eq!(second["id"], first["id"]);
    assert_eq!(second["role"], "write");
    assert_eq!(second["accepted"], true);
    // a blind owner must supply wrapped_key to share, and may receive any share
    let (_, blind) = account(&app, "blindy", Mode::Blind).await;
    let r = api(
        &app,
        "POST",
        "/api/shares",
        Some(&blind),
        json!({"place": "x", "username": "bobby", "role": "read"}),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert_eq!(r.json()["error"], "wrapped_key_required");
    let r = post(json!({"place": "other", "username": "bobby", "role": "read"})).await;
    let other_r = api(
        &app,
        "POST",
        "/api/shares",
        Some(&t.alice.1),
        json!({"place": "other", "username": "blindy", "role": "read"}),
    )
    .await;
    assert_eq!(other_r.status, StatusCode::OK);
    let _ = r;
}

#[tokio::test]
async fn lists_show_each_side_only_its_own_shares() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    let id1 = share(&app, &t.alice.1, PLACE, "bobby", "read").await;
    let id2 = share(&app, &t.alice.1, "Other/Place", "bobby", "write").await;
    share(&app, &t.alice.1, PLACE, "carol1", "read").await;
    let list = |token: String, uri: &'static str| {
        let app = &app;
        async move { api(app, "GET", uri, Some(&token), Value::Null).await.json() }
    };
    let own = list(t.alice.1.clone(), "/api/shares").await;
    assert_eq!(own["shares"].as_array().expect("list").len(), 3);
    let own = api(
        &app,
        "GET",
        &format!("/api/shares?place={PLACE_URI}"),
        Some(&t.alice.1),
        Value::Null,
    )
    .await
    .json();
    assert_eq!(own["shares"].as_array().expect("list").len(), 2);
    // the grantee owns nothing
    assert_eq!(
        list(t.bob.1.clone(), "/api/shares").await["shares"]
            .as_array()
            .expect("list")
            .len(),
        0
    );
    let inc = list(t.bob.1.clone(), "/api/shares/incoming").await;
    let rows = inc["shares"].as_array().expect("list");
    assert_eq!(rows.len(), 2);
    let names: Vec<_> = rows
        .iter()
        .map(|r| r["name"].as_str().expect("name"))
        .collect();
    assert!(names.contains(&"Physics (Notation 3fa9c1)") && names.contains(&"Place"));
    assert!(
        rows.iter()
            .all(|r| r["accepted"] == false && r["owner"] == "alice")
    );
    let ids: Vec<_> = rows.iter().map(|r| r["id"].as_str().expect("id")).collect();
    assert!(ids.contains(&id1.as_str()) && ids.contains(&id2.as_str()));
    // the owner has nothing incoming
    assert_eq!(
        list(t.alice.1.clone(), "/api/shares/incoming").await["shares"]
            .as_array()
            .expect("list")
            .len(),
        0
    );
    // a disabled owner's shares are not offered
    sqlx::query("UPDATE accounts SET disabled = TRUE WHERE username = 'alice'")
        .execute(&app.pool)
        .await
        .expect("disable");
    assert_eq!(
        list(t.bob.1.clone(), "/api/shares/incoming").await["shares"]
            .as_array()
            .expect("list")
            .len(),
        0
    );
}

#[tokio::test]
async fn only_the_right_account_may_change_accept_or_end_a_share() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    let id = share(&app, &t.alice.1, PLACE, "bobby", "read").await;
    let uri = format!("/api/shares/{id}");
    let accept_uri = format!("{uri}/accept");
    let patch = json!({"role": "write"});
    // the grantee and a third account cannot change the role; the owner and a third cannot accept
    for who in [&t.bob.1, &t.carol.1] {
        let r = api(&app, "PATCH", &uri, Some(who), patch.clone()).await;
        assert_eq!(r.status, StatusCode::NOT_FOUND);
    }
    for who in [&t.alice.1, &t.carol.1] {
        let r = api(&app, "POST", &accept_uri, Some(who), Value::Null).await;
        assert_eq!(r.status, StatusCode::NOT_FOUND);
    }
    // a third account cannot end it
    let r = api(&app, "DELETE", &uri, Some(&t.carol.1), Value::Null).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    // unknown and malformed ids look the same
    for bad in ["00000000-0000-0000-0000-000000000009", "nonsense"] {
        for (m, rest) in [("DELETE", ""), ("POST", "/accept")] {
            let r = api(
                &app,
                m,
                &format!("/api/shares/{bad}{rest}"),
                Some(&t.alice.1),
                Value::Null,
            )
            .await;
            assert_eq!(r.status, StatusCode::NOT_FOUND, "{m} {bad}");
        }
    }
    assert_eq!(
        api(&app, "GET", "/api/shares", Some(&t.alice.1), Value::Null)
            .await
            .json()["shares"][0]["role"],
        "read"
    );
    // accepting twice is fine
    accept(&app, &t.bob.1, &id).await;
    accept(&app, &t.bob.1, &id).await;
    let r = api(&app, "PATCH", &uri, Some(&t.alice.1), patch).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.json()["role"], "write");
    assert_eq!(r.json()["accepted"], true);
    let r = api(
        &app,
        "PATCH",
        &uri,
        Some(&t.alice.1),
        json!({"role": "root"}),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    // the grantee leaves; the owner no longer has it
    let r = api(&app, "DELETE", &uri, Some(&t.bob.1), Value::Null).await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    let r = api(&app, "DELETE", &uri, Some(&t.alice.1), Value::Null).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    // the owner unshares one place with everyone
    share(&app, &t.alice.1, PLACE, "bobby", "read").await;
    share(&app, &t.alice.1, PLACE, "carol1", "read").await;
    share(&app, &t.alice.1, "keep", "carol1", "read").await;
    let r = api(
        &app,
        "DELETE",
        &format!("/api/shares?place={PLACE_URI}"),
        Some(&t.bob.1),
        Value::Null,
    )
    .await;
    assert_eq!(r.status, StatusCode::NO_CONTENT); // (bob owns nothing there: nothing removed)
    assert_eq!(
        api(&app, "GET", "/api/shares", Some(&t.alice.1), Value::Null)
            .await
            .json()["shares"]
            .as_array()
            .expect("list")
            .len(),
        3
    );
    let r = api(
        &app,
        "DELETE",
        &format!("/api/shares?place={PLACE_URI}/"),
        Some(&t.alice.1),
        Value::Null,
    )
    .await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    let left = api(&app, "GET", "/api/shares", Some(&t.alice.1), Value::Null)
        .await
        .json();
    assert_eq!(left["shares"].as_array().expect("list").len(), 1);
    assert_eq!(left["shares"][0]["place"], "keep");
    let r = api(&app, "DELETE", "/api/shares", Some(&t.alice.1), Value::Null).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
}

// ---- the shared store -----------------------------------------------------------------------

/// Every shared store route, as a (method, uri, body) for the share `id`.
fn shared_requests(id: &str) -> Vec<(&'static str, String, Vec<u8>)> {
    vec![
        ("GET", s(id, "list"), vec![]),
        ("GET", s(id, "stamps"), vec![]),
        ("GET", s(id, "file/a.txt"), vec![]),
        ("PUT", s(id, "file/new.txt"), b"x".to_vec()),
        ("DELETE", s(id, "file/a.txt"), vec![]),
        (
            "POST",
            s(id, "move"),
            br#"{"from":"a.txt","to":"c.txt"}"#.to_vec(),
        ),
    ]
}

#[tokio::test]
async fn the_shared_store_is_closed_to_everyone_but_the_accepted_grantee() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    put_file(&app, &t.alice.1, &format!("{PLACE_URI}/a.txt"), b"alpha").await;
    let id = share(&app, &t.alice.1, PLACE, "bobby", "write").await;
    let unknown = "00000000-0000-0000-0000-00000000dead";
    for (m, uri, body) in shared_requests(&id) {
        // not accepted yet: 404 for the grantee, the owner, a third account
        for who in [&t.bob.1, &t.alice.1, &t.carol.1] {
            let r = http(&app, m, &uri, Some(who), &body).await;
            assert_eq!(r.status, StatusCode::NOT_FOUND, "pending {m} {uri}");
        }
        let r = http(&app, m, &uri, None, &body).await;
        assert_eq!(r.status, StatusCode::UNAUTHORIZED, "{m} {uri}");
    }
    accept(&app, &t.bob.1, &id).await;
    for (m, uri, body) in shared_requests(&id) {
        // accepted: still closed to the owner (the owner uses the plain store) and a third account
        for who in [&t.alice.1, &t.carol.1] {
            let r = http(&app, m, &uri, Some(who), &body).await;
            assert_eq!(r.status, StatusCode::NOT_FOUND, "accepted {m} {uri}");
            assert_eq!(r.json()["error"], "not_found");
        }
        let r = http(&app, m, &uri.replace(&id, unknown), Some(&t.bob.1), &body).await;
        assert_eq!(r.status, StatusCode::NOT_FOUND, "unknown {m} {uri}");
    }
    // nothing changed: the file is still there and no new file was made
    let r = http(&app, "GET", &s(&id, "list"), Some(&t.bob.1), b"").await;
    assert_eq!(r.status, StatusCode::OK);
    let names: Vec<_> = r.json()["entries"]
        .as_array()
        .expect("entries")
        .iter()
        .map(|e| e["name"].as_str().expect("name").to_owned())
        .collect();
    assert_eq!(names, vec!["a.txt"]);
}

#[tokio::test]
async fn a_read_only_grantee_reads_but_every_change_is_403() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    let id = ready(&app, &t, "read").await;
    let r = http(&app, "GET", &s(&id, "file/a.txt"), Some(&t.bob.1), b"").await;
    assert_eq!(
        (r.status, r.body.as_slice()),
        (StatusCode::OK, &b"alpha"[..])
    );
    let r = http(&app, "GET", &s(&id, "file/sub/b.txt"), Some(&t.bob.1), b"").await;
    assert_eq!(r.body, b"beta");
    let r = http(&app, "GET", &s(&id, "stamps"), Some(&t.bob.1), b"").await;
    assert_eq!(r.status, StatusCode::OK);
    let r = http(&app, "GET", &s(&id, "list?dir=sub"), Some(&t.bob.1), b"").await;
    assert_eq!(r.json()["entries"][0]["name"], "b.txt");
    assert_eq!(r.json()["dir"], "sub");
    for (m, uri, body) in &shared_requests(&id)[3..] {
        let r = http(&app, m, uri, Some(&t.bob.1), body).await;
        assert_eq!(r.status, StatusCode::FORBIDDEN, "{m} {uri}");
        assert_eq!(r.json()["error"], "share_read_only");
    }
    // the owner's files are untouched
    let r = http(
        &app,
        "GET",
        &format!("/api/store/file/{PLACE_URI}/a.txt"),
        Some(&t.alice.1),
        b"",
    )
    .await;
    assert_eq!(r.body, b"alpha");
    // upgrading the role takes effect at once
    let r = api(
        &app,
        "PATCH",
        &format!("/api/shares/{id}"),
        Some(&t.alice.1),
        json!({"role": "write"}),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let r = http(&app, "PUT", &s(&id, "file/new.txt"), Some(&t.bob.1), b"hi").await;
    assert_eq!(r.status, StatusCode::OK);
    // and downgrading too
    api(
        &app,
        "PATCH",
        &format!("/api/shares/{id}"),
        Some(&t.alice.1),
        json!({"role": "read"}),
    )
    .await;
    let r = http(
        &app,
        "PUT",
        &s(&id, "file/new.txt"),
        Some(&t.bob.1),
        b"again",
    )
    .await;
    assert_eq!(r.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_writer_has_the_semantics_of_the_plain_store_and_the_owner_sees_the_same_files() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    let id = ready(&app, &t, "write").await;
    let bob = Some(t.bob.1.as_str());
    let alice = Some(t.alice.1.as_str());
    // create only when absent
    let new = s(&id, "file/docs/n.txt");
    let r = http_with(&app, "PUT", &new, bob, b"one", &[("if-none-match", "*")]).await;
    assert_eq!(r.status, StatusCode::OK);
    let etag = r.json()["etag"].as_str().expect("etag").to_owned();
    assert_eq!(r.headers["etag"], format!("\"{etag}\""));
    let r = http_with(&app, "PUT", &new, bob, b"two", &[("if-none-match", "*")]).await;
    assert_eq!(r.status, StatusCode::PRECONDITION_FAILED);
    let r = http_with(&app, "PUT", &new, bob, b"two", &[("if-match", "\"wrong\"")]).await;
    assert_eq!(r.status, StatusCode::PRECONDITION_FAILED);
    let quoted = format!("\"{etag}\"");
    let r = http_with(
        &app,
        "PUT",
        &new,
        bob,
        b"two",
        &[("if-match", quoted.as_str())],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let etag2 = r.json()["etag"].as_str().expect("etag").to_owned();
    assert_ne!(etag, etag2);
    // the owner's plain store has the file, at the full path, with the same ETag
    let plain = format!("/api/store/file/{PLACE_URI}/docs/n.txt");
    let r = http(&app, "GET", &plain, alice, b"").await;
    assert_eq!((r.status, r.body.as_slice()), (StatusCode::OK, &b"two"[..]));
    assert_eq!(r.headers["etag"], format!("\"{etag2}\""));
    // the grantee gets 304 for a current ETag, as in the plain store
    let q2 = format!("\"{etag2}\"");
    let r = http_with(
        &app,
        "GET",
        &new,
        bob,
        b"",
        &[("if-none-match", q2.as_str())],
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_MODIFIED);
    // listing and stamps are relative to the place and agree with the owner's view
    let r = http(&app, "GET", &s(&id, "list"), bob, b"").await;
    let j = r.json();
    assert_eq!(j["dir"], "");
    let names: Vec<_> = j["entries"]
        .as_array()
        .expect("e")
        .iter()
        .map(|e| e["name"].as_str().expect("n"))
        .collect();
    assert_eq!(names, vec!["a.txt", "docs", "sub"]);
    let owner = http(
        &app,
        "GET",
        &format!("/api/store/list?dir={PLACE_URI}"),
        alice,
        b"",
    )
    .await
    .json();
    assert_eq!(owner["entries"], j["entries"]);
    let st = http(&app, "GET", &s(&id, "stamps"), bob, b"").await.json();
    let ost = http(
        &app,
        "GET",
        &format!("/api/store/stamps?dir={PLACE_URI}"),
        alice,
        b"",
    )
    .await
    .json();
    assert_eq!(st, ost);
    // a file where a directory is, and a directory where a file is, are conflicts
    let r = http(&app, "PUT", &s(&id, "file/a.txt/inner"), bob, b"x").await;
    assert_eq!(r.status, StatusCode::CONFLICT);
    let r = http(&app, "PUT", &s(&id, "file/sub"), bob, b"x").await;
    assert_eq!(r.status, StatusCode::CONFLICT);
    // move inside the place, and out of it is impossible
    let mv = |from: &str, to: &str| json!({"from": from, "to": to}).to_string().into_bytes();
    let r = http(
        &app,
        "POST",
        &s(&id, "move"),
        bob,
        &mv("docs/n.txt", "moved/m.txt"),
    )
    .await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    let r = http(
        &app,
        "GET",
        &format!("/api/store/file/{PLACE_URI}/moved/m.txt"),
        alice,
        b"",
    )
    .await;
    assert_eq!(r.body, b"two");
    let r = http(
        &app,
        "POST",
        &s(&id, "move"),
        bob,
        &mv("moved/m.txt", "../../escaped.txt"),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    let r = http(&app, "POST", &s(&id, "move"), bob, &mv("a.txt", "/abs.txt")).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    let r = http(
        &app,
        "POST",
        &s(&id, "move"),
        bob,
        &mv("../secret.txt", "stolen.txt"),
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    // delete with If-Match, then a whole directory
    let r = http_with(
        &app,
        "DELETE",
        &s(&id, "file/a.txt"),
        bob,
        b"",
        &[("if-match", "\"nope\"")],
    )
    .await;
    assert_eq!(r.status, StatusCode::PRECONDITION_FAILED);
    let r = http(&app, "DELETE", &s(&id, "file/a.txt"), bob, b"").await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    let r = http(&app, "DELETE", &s(&id, "file/sub"), bob, b"").await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    let r = http(
        &app,
        "GET",
        &format!("/api/store/file/{PLACE_URI}/sub/b.txt"),
        alice,
        b"",
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    // the place itself cannot be deleted or replaced through the share
    for uri in [s(&id, "file/"), s(&id, "file")] {
        let r = http(&app, "DELETE", &uri, bob, b"").await;
        assert_ne!(r.status, StatusCode::NO_CONTENT, "{uri}");
    }
    // the owner's private file is still there
    let r = http(&app, "GET", "/api/store/file/secret.txt", alice, b"").await;
    assert_eq!(r.body, b"private");
}

#[tokio::test]
async fn paths_cannot_leave_the_shared_place() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    // neighbours that a sloppy prefix check would let through
    put_file(
        &app,
        &t.alice.1,
        "Notation%20Shares/Physics%20(Notation%203fa9c1)-evil/x.txt",
        b"evil",
    )
    .await;
    put_file(&app, &t.alice.1, "Notation%20Shares/Other/o.txt", b"other").await;
    let id = ready(&app, &t, "write").await;
    let bob = Some(t.bob.1.as_str());
    let bad_files = [
        "..%2Fsecret.txt",
        "%2e%2e/secret.txt",
        "%2E%2E%2F%2E%2E%2Fsecret.txt",
        "sub/../../secret.txt",
        "sub/..%2F..%2Fsecret.txt",
        "..%5Csecret.txt",
        "sub%5C..%5C..%5Csecret.txt",
        "%2Fsecret.txt",
        "%2F%2Fsecret.txt",
        "./a.txt",
        "sub/./b.txt",
        "a.txt/..",
        "sub//b.txt",
        "%00",
        "a%00.txt",
        "..",
    ];
    for f in bad_files {
        for m in ["GET", "PUT", "DELETE"] {
            let r = http(&app, m, &s(&id, &format!("file/{f}")), bob, b"x").await;
            assert!(
                matches!(r.status.as_u16(), 400 | 404),
                "{m} {f}: {}",
                r.status
            );
            assert_ne!(r.body, b"private", "{m} {f}");
        }
    }
    for d in [
        "..",
        "../",
        "%2e%2e",
        "sub/../..",
        "../Other",
        "/",
        "%2F",
        "..%2FOther",
        "sub//",
        ".",
    ] {
        for rest in ["list", "stamps"] {
            let r = http(&app, "GET", &s(&id, &format!("{rest}?dir={d}")), bob, b"").await;
            assert!(
                matches!(r.status.as_u16(), 400),
                "{rest} dir={d}: {}",
                r.status
            );
        }
    }
    // a path inside the place that merely looks like the neighbour is a different file
    let r = http(&app, "GET", &s(&id, "file/x.txt"), bob, b"").await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    let r = http(&app, "GET", &s(&id, "list"), bob, b"").await;
    let text = String::from_utf8_lossy(&r.body).into_owned();
    assert!(!text.contains("evil") && !text.contains("secret") && !text.contains("Other"));
    // moves with escaping ends
    for (from, to) in [
        ("a.txt", "../z"),
        ("../Other/o.txt", "q"),
        ("/a.txt", "q"),
        ("a.txt", ""),
    ] {
        let body = json!({"from": from, "to": to}).to_string().into_bytes();
        let r = http(&app, "POST", &s(&id, "move"), bob, &body).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{from} -> {to}");
    }
    // nothing leaked or moved
    let r = http(
        &app,
        "GET",
        "/api/store/file/secret.txt",
        Some(&t.alice.1),
        b"",
    )
    .await;
    assert_eq!(r.body, b"private");
    let r = http(
        &app,
        "GET",
        "/api/store/file/Notation%20Shares/Other/o.txt",
        Some(&t.alice.1),
        b"",
    )
    .await;
    assert_eq!(r.body, b"other");
    let r = http(&app, "GET", &s(&id, "file/a.txt"), bob, b"").await;
    assert_eq!(r.body, b"alpha");
}

#[tokio::test]
async fn wildcard_characters_in_a_place_name_do_not_match_other_places() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    put_file(&app, &t.alice.1, "a_b/in.txt", b"in").await;
    put_file(&app, &t.alice.1, "axb/out.txt", b"out").await;
    put_file(&app, &t.alice.1, "a%25b/pct.txt", b"pct").await;
    let id = share(&app, &t.alice.1, "a_b", "bobby", "read").await;
    accept(&app, &t.bob.1, &id).await;
    let r = http(&app, "GET", &s(&id, "list"), Some(&t.bob.1), b"").await;
    let entries = r.json()["entries"].clone();
    assert_eq!(entries.as_array().expect("e").len(), 1);
    assert_eq!(entries[0]["name"], "in.txt");
}

#[tokio::test]
async fn writes_through_a_share_are_charged_to_the_owner() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    let id = ready(&app, &t, "write").await;
    let used = |name: &'static str| {
        let pool = app.pool.clone();
        async move {
            let (n,): (i64,) = sqlx::query_as(
                "SELECT COALESCE(SUM(f.size), 0)::BIGINT FROM files f JOIN accounts a ON a.id = f.account_id WHERE a.username = $1",
            )
            .bind(name)
            .fetch_one(&pool)
            .await
            .expect("sum");
            n
        }
    };
    let (alice_before, bob_before) = (used("alice").await, used("bobby").await);
    // the grantee has no quota of his own and may still write: it is the owner's
    sqlx::query("UPDATE accounts SET quota_bytes = 0 WHERE username = 'bobby'")
        .execute(&app.pool)
        .await
        .expect("quota");
    let r = http(
        &app,
        "PUT",
        &s(&id, "file/big.bin"),
        Some(&t.bob.1),
        &[7u8; 1000],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(used("alice").await, alice_before + 1000);
    assert_eq!(used("bobby").await, bob_before);
    // the owner's quota is the limit
    sqlx::query("UPDATE accounts SET quota_bytes = $1 WHERE username = 'alice'")
        .bind(alice_before + 1000 + 10)
        .execute(&app.pool)
        .await
        .expect("quota");
    let r = http(
        &app,
        "PUT",
        &s(&id, "file/more.bin"),
        Some(&t.bob.1),
        &[1u8; 11],
    )
    .await;
    assert_eq!(r.status.as_u16(), 507);
    assert_eq!(r.json()["error"], "quota_exceeded");
    let r = http(
        &app,
        "PUT",
        &s(&id, "file/more.bin"),
        Some(&t.bob.1),
        &[1u8; 10],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    // replacing a file counts only the difference
    let r = http(
        &app,
        "PUT",
        &s(&id, "file/big.bin"),
        Some(&t.bob.1),
        &[2u8; 1000],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    // the maximum file size applies
    let r = http(
        &app,
        "PUT",
        &s(&id, "file/huge.bin"),
        Some(&t.bob.1),
        &vec![0u8; 1024 * 1024 + 1],
    )
    .await;
    assert_eq!(r.status, StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn ending_the_share_or_the_accounts_closes_the_shared_store_at_once() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    let id = ready(&app, &t, "write").await;
    let bob = Some(t.bob.1.as_str());
    let probe = |id: String| {
        let (app, tok) = (&app, t.bob.1.clone());
        async move {
            http(app, "GET", &s(&id, "file/a.txt"), Some(&tok), b"")
                .await
                .status
        }
    };
    assert_eq!(probe(id.clone()).await, StatusCode::OK);
    // the owner is disabled: 404 for the grantee, and back when enabled again
    sqlx::query("UPDATE accounts SET disabled = TRUE WHERE username = 'alice'")
        .execute(&app.pool)
        .await
        .expect("disable");
    assert_eq!(probe(id.clone()).await, StatusCode::NOT_FOUND);
    for (m, uri, body) in shared_requests(&id) {
        let r = http(&app, m, &uri, bob, &body).await;
        assert_eq!(r.status, StatusCode::NOT_FOUND, "{m} {uri}");
    }
    sqlx::query("UPDATE accounts SET disabled = FALSE WHERE username = 'alice'")
        .execute(&app.pool)
        .await
        .expect("enable");
    assert_eq!(probe(id.clone()).await, StatusCode::OK);
    // the grantee is disabled: the token stops working
    sqlx::query("UPDATE accounts SET disabled = TRUE WHERE username = 'bobby'")
        .execute(&app.pool)
        .await
        .expect("disable");
    assert_eq!(probe(id.clone()).await, StatusCode::UNAUTHORIZED);
    sqlx::query("UPDATE accounts SET disabled = FALSE WHERE username = 'bobby'")
        .execute(&app.pool)
        .await
        .expect("enable");
    // the owner unshares
    let r = api(
        &app,
        "DELETE",
        &format!("/api/shares/{id}"),
        Some(&t.alice.1),
        Value::Null,
    )
    .await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    for (m, uri, body) in shared_requests(&id) {
        let r = http(&app, m, &uri, bob, &body).await;
        assert_eq!(r.status, StatusCode::NOT_FOUND, "{m} {uri}");
    }
    // the same place shared again is a new share: the old id stays dead
    let again = share(&app, &t.alice.1, PLACE, "bobby", "write").await;
    assert_ne!(again, id);
    assert_eq!(probe(id.clone()).await, StatusCode::NOT_FOUND);
    assert_eq!(probe(again.clone()).await, StatusCode::NOT_FOUND); // pending again
    accept(&app, &t.bob.1, &again).await;
    assert_eq!(probe(again.clone()).await, StatusCode::OK);
    // the grantee leaves
    api(
        &app,
        "DELETE",
        &format!("/api/shares/{again}"),
        bob,
        Value::Null,
    )
    .await;
    assert_eq!(probe(again.clone()).await, StatusCode::NOT_FOUND);
    // the files stayed with the owner
    let r = http(
        &app,
        "GET",
        &format!("/api/store/file/{PLACE_URI}/a.txt"),
        Some(&t.alice.1),
        b"",
    )
    .await;
    assert_eq!(r.body, b"alpha");
}

#[tokio::test]
async fn deleting_an_account_removes_the_shares_it_owns_or_received() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    let id = ready(&app, &t, "write").await;
    let other = share(&app, &t.bob.1, "mine", "carol1", "read").await;
    // the grantee is deleted: the owner's share list is empty, the files stay
    sqlx::query("DELETE FROM accounts WHERE username = 'bobby'")
        .execute(&app.pool)
        .await
        .expect("delete");
    let r = api(&app, "GET", "/api/shares", Some(&t.alice.1), Value::Null).await;
    assert_eq!(r.json()["shares"].as_array().expect("list").len(), 0);
    let r = http(&app, "GET", &s(&id, "file/a.txt"), Some(&t.bob.1), b"").await;
    assert_eq!(r.status, StatusCode::UNAUTHORIZED);
    // a share the deleted account owned went with it
    let r = api(
        &app,
        "POST",
        &format!("/api/shares/{other}/accept"),
        Some(&t.carol.1),
        Value::Null,
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    // an owner who is deleted takes the shares with them (through the admin API this is the path)
    let (_, boss) = account(&app, "boss", Mode::Transparent).await;
    make_admin(&app, "boss").await;
    let (_, dave) = account(&app, "dave22", Mode::Transparent).await;
    let id2 = share(&app, &dave, "d", "carol1", "read").await;
    accept(&app, &t.carol.1, &id2).await;
    let r = api(
        &app,
        "DELETE",
        "/api/admin/users/00000000-0000-0000-0000-000000000000?confirm=x",
        Some(&boss),
        Value::Null,
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    let (dave_id,): (uuid::Uuid,) =
        sqlx::query_as("SELECT id FROM accounts WHERE username = 'dave22'")
            .fetch_one(&app.pool)
            .await
            .expect("id");
    let r = api(
        &app,
        "DELETE",
        &format!("/api/admin/users/{dave_id}?confirm=dave22"),
        Some(&boss),
        Value::Null,
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let r = api(
        &app,
        "GET",
        "/api/shares/incoming",
        Some(&t.carol.1),
        Value::Null,
    )
    .await;
    assert_eq!(r.json()["shares"].as_array().expect("list").len(), 0);
    let r = http(&app, "GET", &s(&id2, "list"), Some(&t.carol.1), b"").await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_shared_note_with_an_open_room_cannot_be_overwritten_through_the_share() {
    let Some(app) = setup(true).await else { return };
    let t = trio(&app).await;
    put_file(&app, &t.alice.1, &format!("{PLACE_URI}/n.uninote"), b"abc").await;
    put_file(&app, &t.alice.1, &format!("{PLACE_URI}/other.txt"), b"o").await;
    let id = share(&app, &t.alice.1, PLACE, "bobby", "write").await;
    accept(&app, &t.bob.1, &id).await;
    let c = ws(
        &app,
        &format!("/api/room/{PLACE_URI}/n.uninote"),
        &t.alice.1,
    )
    .await
    .expect("upgrade");
    let bob = Some(t.bob.1.as_str());
    let r = http(&app, "PUT", &s(&id, "file/n.uninote"), bob, b"new").await;
    assert_eq!(r.status, StatusCode::CONFLICT);
    assert_eq!(r.json()["error"], "room_open");
    let r = http(&app, "DELETE", &s(&id, "file/n.uninote"), bob, b"").await;
    assert_eq!(r.status, StatusCode::CONFLICT);
    let body = br#"{"from":"n.uninote","to":"m.uninote"}"#;
    assert_eq!(
        http(&app, "POST", &s(&id, "move"), bob, body).await.status,
        StatusCode::CONFLICT
    );
    let body = br#"{"from":"other.txt","to":"n.uninote"}"#;
    assert_eq!(
        http(&app, "POST", &s(&id, "move"), bob, body).await.status,
        StatusCode::CONFLICT
    );
    assert_eq!(
        http(&app, "PUT", &s(&id, "file/other.txt"), bob, b"fine")
            .await
            .status,
        StatusCode::OK
    );
    drop(c);
    assert!(eventually(|| app.workers.room_count() == 0).await);
    assert_eq!(
        http(&app, "PUT", &s(&id, "file/n.uninote"), bob, b"new")
            .await
            .status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn sharing_is_counted_in_the_stats_and_written_to_the_audit_log_without_content() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    let (_, boss) = account(&app, "boss", Mode::Transparent).await;
    make_admin(&app, "boss").await;
    let id = share(&app, &t.alice.1, PLACE, "bobby", "read").await;
    accept(&app, &t.bob.1, &id).await;
    accept(&app, &t.bob.1, &id).await; // idempotent: logged once
    share(&app, &t.alice.1, PLACE, "bobby", "write").await;
    let r = api(&app, "GET", "/api/admin/stats", Some(&boss), Value::Null).await;
    assert_eq!(r.json()["shares"], 1);
    api(
        &app,
        "DELETE",
        &format!("/api/shares/{id}"),
        Some(&t.alice.1),
        Value::Null,
    )
    .await;
    let r = api(&app, "GET", "/api/admin/stats", Some(&boss), Value::Null).await;
    assert_eq!(r.json()["shares"], 0);
    let r = api(
        &app,
        "GET",
        "/api/admin/audit?limit=50",
        Some(&boss),
        Value::Null,
    )
    .await;
    let entries = r.json()["entries"].clone();
    let mut actions: Vec<String> = entries
        .as_array()
        .expect("entries")
        .iter()
        .map(|e| e["action"].as_str().expect("action").to_owned())
        .filter(|a| a.starts_with("share."))
        .collect();
    actions.reverse();
    assert_eq!(
        actions,
        vec![
            "share.create",
            "share.accept",
            "share.update",
            "share.remove"
        ]
    );
    let text = String::from_utf8_lossy(&r.body).into_owned();
    assert!(!text.contains("Physics") && !text.contains("Notation Shares"));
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

#[tokio::test]
async fn share_keys_and_sealed_shares_work_end_to_end() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (_, blind) = account(&app, "blindy", Mode::Blind).await;
    let (_, bob) = account(&app, "bobby", Mode::Transparent).await;

    // Missing share key returns 404.
    assert_eq!(
        api(
            &app,
            "GET",
            "/api/account/share-key",
            Some(&bob),
            Value::Null
        )
        .await
        .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        api(
            &app,
            "GET",
            "/api/people/bobby/share-key",
            Some(&blind),
            Value::Null
        )
        .await
        .status,
        StatusCode::NOT_FOUND
    );

    // Invalid key length is rejected.
    let bad = api(
        &app,
        "PUT",
        "/api/account/share-key",
        Some(&bob),
        json!({"share_public_key": URL_SAFE_NO_PAD.encode([1u8; 16])}),
    )
    .await;
    assert_eq!(bad.status, StatusCode::BAD_REQUEST);
    assert_eq!(bad.json()["error"], "bad_share_key");

    // Valid 32-byte key is stored and exposed in /api/people and /api/people/{username}/share-key.
    let pk = URL_SAFE_NO_PAD.encode([7u8; 32]);
    assert_eq!(
        api(
            &app,
            "PUT",
            "/api/account/share-key",
            Some(&bob),
            json!({"share_public_key": pk}),
        )
        .await
        .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        api(
            &app,
            "GET",
            "/api/account/share-key",
            Some(&bob),
            Value::Null
        )
        .await
        .json()["share_public_key"],
        pk
    );
    let people = api(&app, "GET", "/api/people?q=bo", Some(&blind), Value::Null)
        .await
        .json();
    assert_eq!(people["people"][0]["share_public_key"], pk);
    let one = api(
        &app,
        "GET",
        "/api/people/bobby/share-key",
        Some(&blind),
        Value::Null,
    )
    .await
    .json();
    assert_eq!(one["share_public_key"], pk);

    // Bad wrapped_key length is rejected.
    let short_wk = api(
        &app,
        "POST",
        "/api/shares",
        Some(&blind),
        json!({
            "place": "SealedPlace",
            "username": "bobby",
            "role": "write",
            "wrapped_key": URL_SAFE_NO_PAD.encode([9u8; 20]),
        }),
    )
    .await;
    assert_eq!(short_wk.status, StatusCode::BAD_REQUEST);
    assert_eq!(short_wk.json()["error"], "bad_wrapped_key");

    // Valid wrapped_key lets blind owner create a sealed share.
    let wk = URL_SAFE_NO_PAD.encode([11u8; 104]);
    let created = api(
        &app,
        "POST",
        "/api/shares",
        Some(&blind),
        json!({
            "place": "SealedPlace",
            "username": "bobby",
            "role": "write",
            "wrapped_key": wk,
        }),
    )
    .await;
    assert_eq!(created.status, StatusCode::OK);
    let cj = created.json();
    assert_eq!(cj["sealed"], true);
    assert_eq!(cj["wrapped_key"], wk);
    let share_id = cj["id"].as_str().expect("id").to_owned();

    let inc = api(&app, "GET", "/api/shares/incoming", Some(&bob), Value::Null)
        .await
        .json();
    assert_eq!(inc["shares"][0]["sealed"], true);
    assert_eq!(inc["shares"][0]["wrapped_key"], wk);

    accept(&app, &bob, &share_id).await;
    assert_eq!(
        http(
            &app,
            "PUT",
            &s(&share_id, "file/blob.bin"),
            Some(&bob),
            b"cipher"
        )
        .await
        .status,
        StatusCode::OK
    );
    let got = http(&app, "GET", &s(&share_id, "file/blob.bin"), Some(&bob), b"").await;
    assert_eq!(got.status, StatusCode::OK);
    assert_eq!(got.body, b"cipher");
}

#[tokio::test]
async fn shared_live_rooms_enforce_acl_and_relay_edits() {
    let Some(app) = setup(true).await else {
        return;
    };
    let t = trio(&app).await;
    put_file(
        &app,
        &t.alice.1,
        &format!("{PLACE_URI}/note.uninote"),
        b"v1",
    )
    .await;

    let read_id = share(&app, &t.alice.1, PLACE, "bobby", "read").await;
    accept(&app, &t.bob.1, &read_id).await;
    let write_id = share(&app, &t.alice.1, PLACE, "carol1", "write").await;

    // Pending share -> 404.
    assert_eq!(
        api(
            &app,
            "GET",
            &format!("/api/room-invite?path=note.uninote&share={write_id}"),
            Some(&t.carol.1),
            Value::Null,
        )
        .await
        .status,
        StatusCode::NOT_FOUND
    );

    // Accepted read share -> 403 share_read_only across invite, shared-room, and shared-blind-room.
    let read_inv = api(
        &app,
        "GET",
        &format!("/api/room-invite?path=note.uninote&share={read_id}"),
        Some(&t.bob.1),
        Value::Null,
    )
    .await;
    assert_eq!(read_inv.status, StatusCode::FORBIDDEN);
    assert_eq!(read_inv.json()["error"], "share_read_only");
    assert_eq!(
        ws(
            &app,
            &format!("/api/shared-room/{read_id}/note.uninote"),
            &t.bob.1
        )
        .await
        .err(),
        Some(403)
    );
    assert_eq!(
        ws(
            &app,
            &format!("/api/shared-blind-room/{read_id}/note.uninote"),
            &t.bob.1
        )
        .await
        .err(),
        Some(403)
    );

    accept(&app, &t.carol.1, &write_id).await;

    // Bad mode query parameter -> 400.
    let bad_mode = api(
        &app,
        "GET",
        &format!("/api/room-invite?path=note.uninote&share={write_id}&mode=other"),
        Some(&t.carol.1),
        Value::Null,
    )
    .await;
    assert_eq!(bad_mode.status, StatusCode::BAD_REQUEST);
    assert_eq!(bad_mode.json()["error"], "bad_mode");

    // Accepted write grantee gets owner's room secret and /api/shared-room path.
    let owner_inv = api(
        &app,
        "GET",
        &format!("/api/room-invite?path={PLACE_URI}/note.uninote"),
        Some(&t.alice.1),
        Value::Null,
    )
    .await
    .json();
    let carol_inv = api(
        &app,
        "GET",
        &format!("/api/room-invite?path=note.uninote&share={write_id}"),
        Some(&t.carol.1),
        Value::Null,
    )
    .await;
    assert_eq!(carol_inv.status, StatusCode::OK);
    let cj = carol_inv.json();
    assert_eq!(cj["mode"], "transparent");
    assert_eq!(cj["secret"], owner_inv["secret"]);
    assert_eq!(
        cj["room_path"],
        format!("/api/shared-room/{write_id}/note.uninote")
    );

    // Carol can open the shared transparent room.
    let c_ws = ws(
        &app,
        &format!("/api/shared-room/{write_id}/note.uninote"),
        &t.carol.1,
    )
    .await
    .expect("shared-room upgrade");
    drop(c_ws);
    assert!(eventually(|| app.workers.room_count() == 0).await);

    // mode=blind returns shared-blind-room path.
    let blind_q = api(
        &app,
        "GET",
        &format!("/api/room-invite?path=note.uninote&share={write_id}&mode=blind"),
        Some(&t.carol.1),
        Value::Null,
    )
    .await
    .json();
    assert_eq!(blind_q["mode"], "blind");
    assert_eq!(
        blind_q["room_path"],
        format!("/api/shared-blind-room/{write_id}/note.uninote")
    );

    // Blind owner + transparent grantee share a blind room via /api/blind-room and /api/shared-blind-room.
    let (_, blind) = account(&app, "blind2", Mode::Blind).await;
    let wk = URL_SAFE_NO_PAD.encode([13u8; 104]);
    let sealed_id = api(
        &app,
        "POST",
        "/api/shares",
        Some(&blind),
        json!({
            "place": "SealedPlace",
            "username": "carol1",
            "role": "write",
            "wrapped_key": wk,
        }),
    )
    .await
    .json()["id"]
        .as_str()
        .expect("id")
        .to_owned();
    accept(&app, &t.carol.1, &sealed_id).await;

    let blind_inv = api(
        &app,
        "GET",
        &format!("/api/room-invite?path=n1.uninote&share={sealed_id}"),
        Some(&t.carol.1),
        Value::Null,
    )
    .await
    .json();
    assert_eq!(blind_inv["mode"], "blind");
    assert_eq!(
        blind_inv["room_path"],
        format!("/api/shared-blind-room/{sealed_id}/n1.uninote")
    );

    let mut owner_ws = ws(&app, "/api/blind-room/SealedPlace/n1.uninote", &blind)
        .await
        .expect("owner blind ws");
    send_f(
        &mut owner_ws,
        json!({"t": "hello", "peer_id": "owner-dev"}),
        b"",
    )
    .await;
    let (h, _) = recv_f(&mut owner_ws).await;
    assert_eq!(h["t"], "welcome");

    let mut guest_ws = ws(
        &app,
        &format!("/api/shared-blind-room/{sealed_id}/n1.uninote"),
        &t.carol.1,
    )
    .await
    .expect("guest blind ws");
    send_f(
        &mut guest_ws,
        json!({"t": "hello", "peer_id": "carol-dev"}),
        b"",
    )
    .await;
    let (h, _) = recv_f(&mut guest_ws).await;
    assert_eq!(h["t"], "welcome");
    // Owner receives peer_joined.
    let (h, _) = recv_f(&mut owner_ws).await;
    assert_eq!(h["t"], "peer_joined");

    // Grantee sends an op, owner receives it verbatim.
    send_f(
        &mut guest_ws,
        json!({"t": "op", "client_seq": 1}),
        b"sealed-op-bytes",
    )
    .await;
    let (h, payload) = recv_f(&mut owner_ws).await;
    assert_eq!(h["t"], "op");
    assert_eq!(payload, b"sealed-op-bytes");
}

/// Joins a blind room through `path` and waits for the welcome.
async fn join_blind_through(app: &App, path: &str, token: &str, peer_id: &str) -> Client {
    let mut c = ws(app, path, token).await.expect("upgrade");
    send_f(
        &mut c,
        json!({"t": "hello", "peer_id": peer_id, "last_seq": 0}),
        &[],
    )
    .await;
    loop {
        let (h, _) = recv_f(&mut c).await;
        if h["t"] == "welcome" {
            return c;
        }
    }
}

#[tokio::test]
async fn ending_or_downgrading_a_share_closes_live_rooms_opened_through_it() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    put_file(
        &app,
        &t.alice.1,
        &format!("{PLACE_URI}/note.uninote"),
        b"v1",
    )
    .await;
    let bob_id = share(&app, &t.alice.1, PLACE, "bobby", "write").await;
    accept(&app, &t.bob.1, &bob_id).await;
    let carol_id = share(&app, &t.alice.1, PLACE, "carol1", "write").await;
    accept(&app, &t.carol.1, &carol_id).await;
    let room = |id: &str| format!("/api/shared-blind-room/{id}/note.uninote");
    let mut bob = join_blind_through(&app, &room(&bob_id), &t.bob.1, "b1").await;
    let mut carol = join_blind_through(&app, &room(&carol_id), &t.carol.1, "c1").await;

    // Making bob's share read-only closes bob's socket; carol's share is untouched.
    let r = api(
        &app,
        "PATCH",
        &format!("/api/shares/{bob_id}"),
        Some(&t.alice.1),
        json!({"role": "read"}),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(close_code(&mut bob).await, 1008);
    send_f(&mut carol, json!({"t": "op", "client_seq": 1}), b"still").await;
    let (ack, _) = recv_f(&mut carol).await;
    assert_eq!(ack["t"], "ack");

    // Making it writable again does not close anything; removing it does.
    let r = api(
        &app,
        "PATCH",
        &format!("/api/shares/{bob_id}"),
        Some(&t.alice.1),
        json!({"role": "write"}),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let mut bob = join_blind_through(&app, &room(&bob_id), &t.bob.1, "b2").await;
    let r = api(
        &app,
        "DELETE",
        &format!("/api/shares/{bob_id}"),
        Some(&t.alice.1),
        Value::Null,
    )
    .await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    assert_eq!(close_code(&mut bob).await, 1008);

    // Removing every share of the place closes carol's socket too.
    let r = api(
        &app,
        "DELETE",
        &format!("/api/shares?place={PLACE_URI}"),
        Some(&t.alice.1),
        Value::Null,
    )
    .await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    assert_eq!(close_code(&mut carol).await, 1008);
}

#[tokio::test]
async fn downgrading_a_share_by_posting_it_again_closes_live_rooms_opened_through_it() {
    let Some(app) = setup(false).await else {
        return;
    };
    let t = trio(&app).await;
    let id = share(&app, &t.alice.1, PLACE, "bobby", "write").await;
    accept(&app, &t.bob.1, &id).await;
    let room = format!("/api/shared-blind-room/{id}/note.uninote");
    let mut bob = join_blind_through(&app, &room, &t.bob.1, "b1").await;

    // Re-POSTing the share is the documented way to change its role.
    let r = api(
        &app,
        "POST",
        "/api/shares",
        Some(&t.alice.1),
        json!({"place": PLACE, "username": "bobby", "role": "read"}),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.json()["id"], Value::String(id.clone()));
    assert_eq!(r.json()["role"], "read");
    assert_eq!(close_code(&mut bob).await, 1008);
}

#[tokio::test]
async fn revoking_or_downgrading_write_share_rotates_room_secret() {
    let Some(app) = setup(true).await else { return };
    let t = trio(&app).await;
    put_file(
        &app,
        &t.alice.1,
        &format!("{PLACE_URI}/note.uninote"),
        b"v1",
    )
    .await;
    let id = share(&app, &t.alice.1, PLACE, "carol1", "write").await;
    accept(&app, &t.carol.1, &id).await;

    let fetch_secret = || async {
        let r = api(
            &app,
            "GET",
            &format!("/api/room-invite?path={PLACE_URI}/note.uninote"),
            Some(&t.alice.1),
            Value::Null,
        )
        .await;
        assert_eq!(r.status, StatusCode::OK);
        r.json()["secret"].as_str().expect("secret").to_owned()
    };

    let secret_1 = fetch_secret().await;

    // Downgrading write -> read rotates the room secret.
    let r = api(
        &app,
        "PATCH",
        &format!("/api/shares/{id}"),
        Some(&t.alice.1),
        json!({"role": "read"}),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let secret_2 = fetch_secret().await;
    assert_ne!(secret_2, secret_1);

    // Restoring write and then deleting the share rotates the room secret again.
    let r = api(
        &app,
        "PATCH",
        &format!("/api/shares/{id}"),
        Some(&t.alice.1),
        json!({"role": "write"}),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let secret_3 = fetch_secret().await;

    let r = api(
        &app,
        "DELETE",
        &format!("/api/shares/{id}"),
        Some(&t.alice.1),
        Value::Null,
    )
    .await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    let secret_4 = fetch_secret().await;
    assert_ne!(secret_4, secret_3);
}

#[tokio::test]
async fn person_share_key_is_rate_limited_and_hides_account_existence() {
    let Some(app) = setup(false).await else {
        return;
    };
    let (_, alice) = account(&app, "alice", Mode::Transparent).await;
    let _ = account(&app, "bobby", Mode::Transparent).await;

    // Unknown user and existing user without a share key return identical 404 not_found.
    let missing = api(
        &app,
        "GET",
        "/api/people/nobodyhere/share-key",
        Some(&alice),
        Value::Null,
    )
    .await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    assert_eq!(missing.json()["error"], "not_found");

    let no_key = api(
        &app,
        "GET",
        "/api/people/bobby/share-key",
        Some(&alice),
        Value::Null,
    )
    .await;
    assert_eq!(no_key.status, StatusCode::NOT_FOUND);
    assert_eq!(no_key.json()["error"], "not_found");

    // A tight account limiter triggers 429 on the 3rd request.
    let mut cfg = test_config(app._dir.path(), "");
    cfg.rate_account_per_min = 2;
    let tight = router(AppState::new(app.pool.clone(), cfg));
    for expected in [
        StatusCode::NOT_FOUND,
        StatusCode::NOT_FOUND,
        StatusCode::TOO_MANY_REQUESTS,
    ] {
        let req = Request::builder()
            .method("GET")
            .uri("/api/people/bobby/share-key")
            .header("authorization", format!("Bearer {alice}"))
            .body(Body::empty())
            .expect("request");
        let resp = tight.clone().oneshot(req).await.expect("response");
        assert_eq!(resp.status(), expected);
    }
}
