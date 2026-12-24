//! Admin API tests. The ones that need PostgreSQL read DATABASE_URL and skip (with a note) when it
//! is not set; each works in a schema of its own. Every admin route is tried with no token, with
//! the token of an ordinary account and with an admin's.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use notation_server::app::{AppState, router};
use notation_server::config::Config;
use notation_server::error::ApiError;
use notation_server::{admin, db};
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

struct App {
    router: Router,
    pool: PgPool,
    cfg: Config,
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

async fn setup() -> Option<App> {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL is not set: skipping this database test");
        return None;
    };
    let schema = format!("t_{}", Uuid::new_v4().simple());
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
    let router = router(AppState::new(pool.clone(), cfg.clone()));
    Some(App {
        router,
        pool,
        cfg,
        _dir: dir,
    })
}

struct Reply {
    status: StatusCode,
    body: Vec<u8>,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
    fn error(&self) -> String {
        self.json()["error"].as_str().unwrap_or("").to_owned()
    }
}

async fn call(
    router: &Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    body: Option<&Value>,
) -> Reply {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let bytes = match body {
        Some(b) => {
            req = req.header("content-type", "application/json");
            b.to_string().into_bytes()
        }
        None => Vec::new(),
    };
    let resp = router
        .clone()
        .oneshot(req.body(Body::from(bytes)).expect("request"))
        .await
        .expect("response");
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body")
        .to_vec();
    Reply { status, body }
}

async fn get(a: &App, uri: &str, token: Option<&str>) -> Reply {
    call(&a.router, "GET", uri, token, None).await
}

fn key(n: u8) -> String {
    URL_SAFE_NO_PAD.encode([n; 32])
}

struct Account {
    token: String,
    id: Uuid,
}

async fn register(a: &App, invite: &str, name: &str, k: u8) -> Reply {
    call(
        &a.router,
        "POST",
        "/api/auth/register",
        None,
        Some(&json!({
            "invite": invite, "username": name, "auth_key": key(k), "mode": "blind",
            "keybag": URL_SAFE_NO_PAD.encode(b"keybag"), "device_name": "test"
        })),
    )
    .await
}

async fn make(a: &App, name: &str, k: u8, is_admin: bool) -> Account {
    let invite = admin::create_invite(&a.pool, 3600, is_admin, None)
        .await
        .expect("invite");
    let r = register(a, invite.expose(), name, k).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    Account {
        token: j["device_token"].as_str().expect("token").to_owned(),
        id: j["account_id"].as_str().expect("id").parse().expect("uuid"),
    }
}

async fn count(a: &App, sql: &str) -> i64 {
    let (n,): (i64,) = sqlx::query_as(sql).fetch_one(&a.pool).await.expect("count");
    n
}

async fn actions(a: &App, admin_token: &str) -> Vec<String> {
    let r = get(a, "/api/admin/audit?limit=500", Some(admin_token)).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let mut v: Vec<String> = r.json()["entries"]
        .as_array()
        .expect("entries")
        .iter()
        .map(|e| e["action"].as_str().expect("action").to_owned())
        .collect();
    v.reverse();
    v
}

fn lazy_router() -> Router {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://nobody@127.0.0.1:1/none")
        .expect("lazy pool");
    let dir = std::env::temp_dir().join("notation-server-admin-nodb-test");
    router(AppState::new(
        pool,
        test_config(&dir, "postgres://nobody@127.0.0.1:1/none"),
    ))
}

// ---- no database needed -------------------------------------------------------------------------

/// Method, path, body for every admin route.
fn admin_routes(
    user: Uuid,
    device: Uuid,
    invite: Uuid,
) -> Vec<(&'static str, String, Option<Value>)> {
    vec![
        ("GET", "/api/admin/users".into(), None),
        ("GET", format!("/api/admin/users/{user}"), None),
        (
            "PATCH",
            format!("/api/admin/users/{user}"),
            Some(json!({"quota_bytes": 1})),
        ),
        (
            "DELETE",
            format!("/api/admin/users/{user}/devices/{device}"),
            None,
        ),
        (
            "DELETE",
            format!("/api/admin/users/{user}?confirm=carol"),
            None,
        ),
        ("GET", "/api/admin/invites".into(), None),
        (
            "POST",
            "/api/admin/invites".into(),
            Some(json!({"ttl_days": 1})),
        ),
        ("DELETE", format!("/api/admin/invites/{invite}"), None),
        ("GET", "/api/admin/stats".into(), None),
        ("GET", "/api/admin/settings".into(), None),
        (
            "PUT",
            "/api/admin/settings".into(),
            Some(json!({"registration": "closed"})),
        ),
        ("GET", "/api/admin/audit".into(), None),
    ]
}

#[tokio::test]
async fn admin_routes_refuse_no_token_and_malformed_tokens_without_a_database() {
    let router = lazy_router();
    let id = Uuid::new_v4();
    for (method, uri, body) in admin_routes(id, id, id) {
        for token in [
            None,
            Some("garbage"),
            Some("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA!"),
        ] {
            let r = call(&router, method, &uri, token, body.as_ref()).await;
            assert_eq!(
                r.status,
                StatusCode::UNAUTHORIZED,
                "{method} {uri} {token:?}"
            );
        }
    }
}

#[tokio::test]
async fn an_unknown_admin_path_is_a_json_404() {
    let r = call(&lazy_router(), "GET", "/api/admin/nothing", None, None).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    assert_eq!(r.error(), "not_found");
}

#[tokio::test]
async fn the_worker_is_reported_as_not_configured_without_a_binary() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://nobody@127.0.0.1:1/none")
        .expect("lazy pool");
    let dir = std::env::temp_dir().join("notation-server-admin-nodb-test");
    let url = "postgres://nobody@127.0.0.1:1/none";
    let state = AppState::new(pool, test_config(&dir, url));
    let w = state.workers.status();
    assert_eq!(w.state, "not_configured");
    assert!(!w.usable && !w.benched);
    assert_eq!(w.worker_version, None);
    assert!(w.reason.is_some());
}

// ---- access ------------------------------------------------------------------------------------

#[tokio::test]
async fn every_admin_route_answers_401_to_none_403_to_users_and_works_for_admins() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    let bob = make(&app, "bob", 2, false).await;
    let carol = make(&app, "carol", 3, false).await;
    let devices = get(&app, "/api/devices", Some(&carol.token)).await.json();
    let device: Uuid = devices["devices"][0]["id"]
        .as_str()
        .expect("id")
        .parse()
        .expect("uuid");
    let mut conn = app.pool.acquire().await.expect("conn");
    let (invite, _) = admin::insert_invite(&mut conn, 3600, false, None, None)
        .await
        .expect("invite");
    drop(conn);
    let invites_before = count(&app, "SELECT COUNT(*) FROM invites").await;

    // Real targets: if a denied request got through, the damage would show.
    for (method, uri, body) in admin_routes(carol.id, device, invite) {
        let none = call(&app.router, method, &uri, None, body.as_ref()).await;
        assert_eq!(none.status, StatusCode::UNAUTHORIZED, "{method} {uri} none");
        let user = call(&app.router, method, &uri, Some(&bob.token), body.as_ref()).await;
        assert_eq!(user.status, StatusCode::FORBIDDEN, "{method} {uri} user");
        assert_eq!(user.error(), "forbidden", "{method} {uri}");
    }
    assert_eq!(
        count(&app, "SELECT COUNT(*) FROM invites").await,
        invites_before
    );
    assert_eq!(
        count(
            &app,
            "SELECT COUNT(*) FROM settings WHERE key <> 'kdf_salt'"
        )
        .await,
        0
    );
    assert_eq!(count(&app, "SELECT COUNT(*) FROM audit_log").await, 0);
    assert_eq!(
        count(&app, "SELECT COUNT(*) FROM accounts WHERE quota_bytes = 1").await,
        0
    );
    assert_eq!(
        get(&app, "/api/keybag", Some(&carol.token)).await.status,
        StatusCode::OK
    );

    // An admin gets through every one (destructive ones aimed at things that do not exist).
    let ghost = Uuid::new_v4();
    let ok: Vec<(&str, String, Option<Value>, StatusCode)> = vec![
        ("GET", "/api/admin/users".into(), None, StatusCode::OK),
        (
            "GET",
            format!("/api/admin/users/{}", carol.id),
            None,
            StatusCode::OK,
        ),
        (
            "PATCH",
            format!("/api/admin/users/{}", carol.id),
            Some(json!({"quota_bytes": 5000})),
            StatusCode::OK,
        ),
        (
            "DELETE",
            format!("/api/admin/users/{}/devices/{ghost}", carol.id),
            None,
            StatusCode::NOT_FOUND,
        ),
        (
            "DELETE",
            format!("/api/admin/users/{ghost}?confirm=x"),
            None,
            StatusCode::NOT_FOUND,
        ),
        ("GET", "/api/admin/invites".into(), None, StatusCode::OK),
        (
            "POST",
            "/api/admin/invites".into(),
            Some(json!({"ttl_days": 1})),
            StatusCode::CREATED,
        ),
        (
            "DELETE",
            format!("/api/admin/invites/{ghost}"),
            None,
            StatusCode::NOT_FOUND,
        ),
        ("GET", "/api/admin/stats".into(), None, StatusCode::OK),
        ("GET", "/api/admin/settings".into(), None, StatusCode::OK),
        (
            "PUT",
            "/api/admin/settings".into(),
            Some(json!({"default_quota_bytes": 2048})),
            StatusCode::OK,
        ),
        ("GET", "/api/admin/audit".into(), None, StatusCode::OK),
    ];
    for (method, uri, body, want) in ok {
        let r = call(&app.router, method, &uri, Some(&boss.token), body.as_ref()).await;
        assert_eq!(r.status, want, "{method} {uri}: {}", r.text());
    }
}

#[tokio::test]
async fn admin_rights_follow_the_database_at_every_request() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    let second = make(&app, "second", 2, true).await;
    let users = "/api/admin/users";
    assert_eq!(
        get(&app, users, Some(&second.token)).await.status,
        StatusCode::OK
    );
    // demoted: 403 at once
    let r = call(
        &app.router,
        "PATCH",
        &format!("/api/admin/users/{}", second.id),
        Some(&boss.token),
        Some(&json!({"is_admin": false})),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(
        get(&app, users, Some(&second.token)).await.status,
        StatusCode::FORBIDDEN
    );
    // promoted again, then disabled: 401 at once
    let uri = format!("/api/admin/users/{}", second.id);
    call(
        &app.router,
        "PATCH",
        &uri,
        Some(&boss.token),
        Some(&json!({"is_admin": true})),
    )
    .await;
    assert_eq!(
        get(&app, users, Some(&second.token)).await.status,
        StatusCode::OK
    );
    call(
        &app.router,
        "PATCH",
        &uri,
        Some(&boss.token),
        Some(&json!({"disabled": true})),
    )
    .await;
    assert_eq!(
        get(&app, users, Some(&second.token)).await.status,
        StatusCode::UNAUTHORIZED
    );
}

// ---- users -------------------------------------------------------------------------------------

#[tokio::test]
async fn users_are_listed_with_usage_and_devices_and_nothing_secret() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    let bob = make(&app, "bob", 2, false).await;
    put_file(&app, &bob.token, "a.txt", &[7u8; 100]).await;
    // a second device
    let login = call(
        &app.router,
        "POST",
        "/api/auth/login",
        None,
        Some(&json!({"username": "bob", "auth_key": key(2), "device_name": "tablet"})),
    )
    .await;
    assert_eq!(login.status, StatusCode::OK);

    let list = get(&app, "/api/admin/users", Some(&boss.token)).await;
    assert_eq!(list.status, StatusCode::OK);
    let text = list.text();
    for forbidden in ["auth_hash", "auth_salt", "token", "keybag"] {
        assert!(!text.contains(forbidden), "{forbidden} leaked: {text}");
    }
    let users = list.json()["users"].as_array().expect("users").clone();
    assert_eq!(users.len(), 2);
    let b = users.iter().find(|u| u["username"] == "bob").expect("bob");
    assert_eq!(b["id"], bob.id.to_string());
    assert_eq!(b["mode"], "blind");
    assert_eq!(b["is_admin"], false);
    assert_eq!(b["disabled"], false);
    assert_eq!(b["quota_bytes"], 1024 * 1024);
    assert_eq!(b["used_bytes"], 100);
    assert_eq!(b["device_count"], 2);
    assert!(b["created_at"].as_i64().expect("created") > 0);
    assert!(b["last_seen"].as_i64().expect("last seen") > 0);
    let boss_row = users
        .iter()
        .find(|u| u["username"] == "boss")
        .expect("boss");
    assert_eq!(boss_row["is_admin"], true);
    assert_eq!(boss_row["used_bytes"], 0);

    let one = get(
        &app,
        &format!("/api/admin/users/{}", bob.id),
        Some(&boss.token),
    )
    .await;
    assert_eq!(one.status, StatusCode::OK);
    let j = one.json();
    assert_eq!(j["username"], "bob");
    assert_eq!(j["file_count"], 1);
    assert_eq!(j["devices"].as_array().expect("devices").len(), 2);
    assert_eq!(
        get(
            &app,
            &format!("/api/admin/users/{}", Uuid::new_v4()),
            Some(&boss.token)
        )
        .await
        .status,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn patching_quota_disabled_and_admin() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    let bob = make(&app, "bob", 2, false).await;
    let uri = format!("/api/admin/users/{}", bob.id);
    let patch = |body: Value| {
        let (router, uri, token) = (app.router.clone(), uri.clone(), boss.token.clone());
        async move { call(&router, "PATCH", &uri, Some(&token), Some(&body)).await }
    };

    let r = patch(json!({"quota_bytes": 12345})).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["quota_bytes"], 12345);

    let r = patch(json!({"disabled": true})).await;
    assert_eq!(r.json()["disabled"], true);
    assert_eq!(
        get(&app, "/api/keybag", Some(&bob.token)).await.status,
        StatusCode::UNAUTHORIZED
    );
    // disabling revokes nothing: the token works again when the account is enabled
    patch(json!({"disabled": false})).await;
    assert_eq!(
        get(&app, "/api/keybag", Some(&bob.token)).await.status,
        StatusCode::OK
    );

    // promotion
    assert_eq!(
        get(&app, "/api/admin/stats", Some(&bob.token)).await.status,
        StatusCode::FORBIDDEN
    );
    patch(json!({"is_admin": true})).await;
    assert_eq!(
        get(&app, "/api/admin/stats", Some(&bob.token)).await.status,
        StatusCode::OK
    );

    // bad input
    let r = patch(json!({})).await;
    assert_eq!(
        (r.status, r.error().as_str()),
        (StatusCode::BAD_REQUEST, "empty_patch")
    );
    let r = patch(json!({"quota_bytes": -1})).await;
    assert_eq!(
        (r.status, r.error().as_str()),
        (StatusCode::BAD_REQUEST, "bad_quota")
    );
    let r = call(
        &app.router,
        "PATCH",
        &format!("/api/admin/users/{}", Uuid::new_v4()),
        Some(&boss.token),
        Some(&json!({"quota_bytes": 1})),
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_mode_cannot_be_changed() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    let bob = make(&app, "bob", 2, false).await;
    let uri = format!("/api/admin/users/{}", bob.id);
    // refused, and nothing else in the request is applied
    let r = call(
        &app.router,
        "PATCH",
        &uri,
        Some(&boss.token),
        Some(&json!({"mode": "transparent", "quota_bytes": 777})),
    )
    .await;
    assert_eq!(
        (r.status, r.error().as_str()),
        (StatusCode::CONFLICT, "mode_fixed")
    );
    let user = get(&app, &uri, Some(&boss.token)).await.json();
    assert_eq!(user["mode"], "blind");
    assert_eq!(user["quota_bytes"], 1024 * 1024);
    // saying the mode it already has is not a change
    let r = call(
        &app.router,
        "PATCH",
        &uri,
        Some(&boss.token),
        Some(&json!({"mode": "blind", "quota_bytes": 777})),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["quota_bytes"], 777);
}

#[tokio::test]
async fn admins_cannot_lock_themselves_out_and_the_last_admin_stays() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    let other = make(&app, "other", 2, true).await;
    let mine = format!("/api/admin/users/{}", boss.id);
    for body in [json!({"disabled": true}), json!({"is_admin": false})] {
        let r = call(&app.router, "PATCH", &mine, Some(&boss.token), Some(&body)).await;
        assert_eq!(
            (r.status, r.error().as_str()),
            (StatusCode::CONFLICT, "self_protected")
        );
    }
    // other changes to oneself are fine
    let r = call(
        &app.router,
        "PATCH",
        &mine,
        Some(&boss.token),
        Some(&json!({"quota_bytes": 9})),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let r = call(
        &app.router,
        "PATCH",
        &mine,
        Some(&boss.token),
        Some(&json!({"is_admin": true})),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    // deleting oneself
    let r = call(
        &app.router,
        "DELETE",
        &format!("{mine}?confirm=boss"),
        Some(&boss.token),
        None,
    )
    .await;
    assert_eq!(
        (r.status, r.error().as_str()),
        (StatusCode::CONFLICT, "self_protected")
    );
    assert_eq!(count(&app, "SELECT COUNT(*) FROM accounts").await, 2);

    // Without a self-check (the command line) the last enabled admin still cannot go.
    let theirs = format!("/api/admin/users/{}", other.id);
    let r = call(
        &app.router,
        "PATCH",
        &theirs,
        Some(&boss.token),
        Some(&json!({"disabled": true})),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let off = admin::change_account(
        &app.pool,
        None,
        boss.id,
        admin::AccountPatch {
            disabled: Some(true),
            ..Default::default()
        },
    )
    .await;
    assert!(matches!(off, Err(ApiError::Conflict("last_admin"))));
    let demote = admin::change_account(
        &app.pool,
        None,
        boss.id,
        admin::AccountPatch {
            is_admin: Some(false),
            ..Default::default()
        },
    )
    .await;
    assert!(matches!(demote, Err(ApiError::Conflict("last_admin"))));
    assert!(matches!(
        admin::set_disabled(&app.pool, "boss", true).await,
        Err(ApiError::Conflict("last_admin"))
    ));
    // the disabled admin does not count as one: deleting the only enabled admin is refused too
    let store = app.cfg.store_dir();
    let gone = admin::delete_account(
        &app.pool,
        &store,
        notation_server::ids::AccountId::from_uuid(other.id),
        boss.id,
        Some("boss"),
    )
    .await;
    assert!(matches!(gone, Err(ApiError::Conflict("last_admin"))));
    assert_eq!(
        count(
            &app,
            "SELECT COUNT(*) FROM accounts WHERE is_admin AND NOT disabled"
        )
        .await,
        1
    );
    // while a second enabled admin exists, the first can be demoted by the second
    let r = call(
        &app.router,
        "PATCH",
        &theirs,
        Some(&boss.token),
        Some(&json!({"disabled": false})),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let r = call(
        &app.router,
        "PATCH",
        &mine,
        Some(&other.token),
        Some(&json!({"is_admin": false})),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
}

// ---- devices -----------------------------------------------------------------------------------

#[tokio::test]
async fn an_admin_can_revoke_a_users_device_but_only_under_that_user() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    let bob = make(&app, "bob", 2, false).await;
    let carol = make(&app, "carol", 3, false).await;
    let dev = |t: &str| {
        let router = app.router.clone();
        let t = t.to_owned();
        async move {
            let j = call(&router, "GET", "/api/devices", Some(&t), None)
                .await
                .json();
            j["devices"][0]["id"].as_str().expect("id").to_owned()
        }
    };
    let bob_dev = dev(&bob.token).await;
    // bob's device through carol's path: not found, still works
    let r = call(
        &app.router,
        "DELETE",
        &format!("/api/admin/users/{}/devices/{bob_dev}", carol.id),
        Some(&boss.token),
        None,
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    assert_eq!(
        get(&app, "/api/keybag", Some(&bob.token)).await.status,
        StatusCode::OK
    );
    // the right path
    let uri = format!("/api/admin/users/{}/devices/{bob_dev}", bob.id);
    let r = call(&app.router, "DELETE", &uri, Some(&boss.token), None).await;
    assert_eq!(r.status, StatusCode::NO_CONTENT);
    assert_eq!(
        get(&app, "/api/keybag", Some(&bob.token)).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(&app.router, "DELETE", &uri, Some(&boss.token), None)
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        get(&app, "/api/keybag", Some(&carol.token)).await.status,
        StatusCode::OK
    );
    let detail = get(
        &app,
        &format!("/api/admin/users/{}", bob.id),
        Some(&boss.token),
    )
    .await
    .json();
    assert!(detail["devices"][0]["revoked_at"].as_i64().is_some());
    assert_eq!(detail["device_count"], 0);
}

// ---- deleting accounts -------------------------------------------------------------------------

async fn put_file(app: &App, token: &str, path: &str, bytes: &[u8]) {
    let req = Request::builder()
        .method("PUT")
        .uri(format!("/api/store/file/{path}"))
        .header("authorization", format!("Bearer {token}"))
        .body(Body::from(bytes.to_vec()))
        .expect("request");
    let r = app.router.clone().oneshot(req).await.expect("put");
    assert_eq!(r.status(), StatusCode::OK);
}

#[tokio::test]
async fn deleting_an_account_removes_rows_and_files_and_touches_no_one_else() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    let alice = make(&app, "alice", 2, false).await;
    let bob = make(&app, "bob", 3, false).await;
    put_file(&app, &alice.token, "notes/secret.txt", b"alice-data").await;
    put_file(&app, &alice.token, "top.txt", b"top").await;
    put_file(&app, &bob.token, "notes/secret.txt", b"bob-data").await;
    let alice_dir = app.cfg.store_dir().join(alice.id.to_string());
    let bob_dir = app.cfg.store_dir().join(bob.id.to_string());
    assert!(alice_dir.join("notes/secret.txt").is_file());
    assert!(bob_dir.join("notes/secret.txt").is_file());
    let uri = format!("/api/admin/users/{}", alice.id);

    // the name must be confirmed
    let r = call(&app.router, "DELETE", &uri, Some(&boss.token), None).await;
    assert_eq!(
        (r.status, r.error().as_str()),
        (StatusCode::BAD_REQUEST, "confirm_required")
    );
    let r = call(
        &app.router,
        "DELETE",
        &format!("{uri}?confirm=bob"),
        Some(&boss.token),
        None,
    )
    .await;
    assert_eq!(
        (r.status, r.error().as_str()),
        (StatusCode::BAD_REQUEST, "confirm_mismatch")
    );
    assert!(alice_dir.is_dir());
    assert_eq!(count(&app, "SELECT COUNT(*) FROM accounts").await, 3);

    let r = call(
        &app.router,
        "DELETE",
        &format!("{uri}?confirm=Alice"),
        Some(&boss.token),
        None,
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["deleted"], true);
    assert_eq!(r.json()["files_removed"], true);

    // files and every row are gone
    assert!(!alice_dir.exists());
    let id = alice.id;
    for sql in [
        "SELECT COUNT(*) FROM accounts WHERE id = $1",
        "SELECT COUNT(*) FROM devices WHERE account_id = $1",
        "SELECT COUNT(*) FROM keybags WHERE account_id = $1",
        "SELECT COUNT(*) FROM files WHERE account_id = $1",
    ] {
        let (n,): (i64,) = sqlx::query_as(sql)
            .bind(id)
            .fetch_one(&app.pool)
            .await
            .expect("count");
        assert_eq!(n, 0, "{sql}");
    }
    assert_eq!(
        get(&app, "/api/keybag", Some(&alice.token)).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        get(&app, &uri, Some(&boss.token)).await.status,
        StatusCode::NOT_FOUND
    );
    let login = call(
        &app.router,
        "POST",
        "/api/auth/login",
        None,
        Some(&json!({"username": "alice", "auth_key": key(2)})),
    )
    .await;
    assert_eq!(login.status, StatusCode::UNAUTHORIZED);

    // bob is untouched, and cannot see anything that was alice's
    assert!(bob_dir.join("notes/secret.txt").is_file());
    let r = get(&app, "/api/store/file/notes/secret.txt", Some(&bob.token)).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.body, b"bob-data");
    assert_eq!(
        get(&app, "/api/store/file/top.txt", Some(&bob.token))
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    // a new account with alice's name starts empty
    let again = make(&app, "alice", 9, false).await;
    assert_ne!(again.id, alice.id);
    assert_eq!(
        get(&app, "/api/store/file/top.txt", Some(&again.token))
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    // deleting an unknown account
    let r = call(
        &app.router,
        "DELETE",
        &format!("/api/admin/users/{}?confirm=x", Uuid::new_v4()),
        Some(&boss.token),
        None,
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    // a user whose directory is already gone can still be deleted
    let carol = make(&app, "carol", 5, false).await;
    let r = call(
        &app.router,
        "DELETE",
        &format!("/api/admin/users/{}?confirm=carol", carol.id),
        Some(&boss.token),
        None,
    )
    .await;
    assert_eq!(r.json()["files_removed"], true);
}

// ---- invites -----------------------------------------------------------------------------------

#[tokio::test]
async fn the_invite_flow_from_admin_to_new_user() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    let create = |body: Value| {
        let (router, token) = (app.router.clone(), boss.token.clone());
        async move {
            call(
                &router,
                "POST",
                "/api/admin/invites",
                Some(&token),
                Some(&body),
            )
            .await
        }
    };

    let r = create(json!({"username": "Newbie", "ttl_days": 3})).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    let token = j["invite"].as_str().expect("token").to_owned();
    let invite_id = j["id"].as_str().expect("id").to_owned();
    assert_eq!(j["username"], "newbie");
    assert_eq!(j["grants_admin"], false);
    let now = notation_server::db::unix_now();
    let expires = j["expires_at"].as_i64().expect("expires");
    assert!((expires - now - 3 * 86_400).abs() < 60);

    // listed without its token
    let list = get(&app, "/api/admin/invites", Some(&boss.token)).await;
    assert!(!list.text().contains(&token));
    let row = list.json()["invites"]
        .as_array()
        .expect("invites")
        .iter()
        .find(|i| i["id"] == invite_id.as_str())
        .expect("row")
        .clone();
    assert_eq!(row["username"], "newbie");
    assert_eq!(row["used"], false);
    assert_eq!(row["created_by"], "boss");
    assert_eq!(row["expires_at"], expires);

    // bound to the name
    assert_eq!(
        register(&app, &token, "someone", 5).await.status,
        StatusCode::FORBIDDEN
    );
    let r = register(&app, &token, "newbie", 5).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["is_admin"], false);
    assert_eq!(
        register(&app, &token, "newbie2", 6).await.status,
        StatusCode::FORBIDDEN
    );
    let row = get(&app, "/api/admin/invites", Some(&boss.token))
        .await
        .json()["invites"]
        .as_array()
        .expect("invites")
        .iter()
        .find(|i| i["id"] == invite_id.as_str())
        .expect("row")
        .clone();
    assert_eq!(row["used"], true);
    assert!(row["used_at"].as_i64().is_some());
    // the new user's token works, and is not an admin's
    let newbie = r.json()["device_token"].as_str().expect("t").to_owned();
    assert_eq!(
        get(&app, "/api/keybag", Some(&newbie)).await.status,
        StatusCode::OK
    );
    assert_eq!(
        get(&app, "/api/admin/users", Some(&newbie)).await.status,
        StatusCode::FORBIDDEN
    );

    // an admin invite without a name makes an admin
    let j = create(json!({"grants_admin": true})).await.json();
    let r = register(&app, j["invite"].as_str().expect("t"), "root2", 7).await;
    assert_eq!(r.json()["is_admin"], true);
    let t = r.json()["device_token"].as_str().expect("t").to_owned();
    assert_eq!(
        get(&app, "/api/admin/stats", Some(&t)).await.status,
        StatusCode::OK
    );

    // deleting an invite kills it; a used one can be removed too
    let j = create(json!({})).await.json();
    let (id, tok) = (
        j["id"].as_str().expect("id"),
        j["invite"].as_str().expect("t"),
    );
    let del = |id: &str| {
        let (router, token, id) = (app.router.clone(), boss.token.clone(), id.to_owned());
        async move {
            call(
                &router,
                "DELETE",
                &format!("/api/admin/invites/{id}"),
                Some(&token),
                None,
            )
            .await
        }
    };
    assert_eq!(del(id).await.status, StatusCode::NO_CONTENT);
    assert_eq!(del(id).await.status, StatusCode::NOT_FOUND);
    assert_eq!(
        register(&app, tok, "late", 8).await.status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(del(&invite_id).await.status, StatusCode::NO_CONTENT);

    // bad input
    for body in [
        json!({"ttl_days": 0}),
        json!({"ttl_days": 366}),
        json!({"ttl_days": -5}),
    ] {
        let r = create(body).await;
        assert_eq!(
            (r.status, r.error().as_str()),
            (StatusCode::BAD_REQUEST, "bad_ttl")
        );
    }
    let r = create(json!({"username": "a b"})).await;
    assert_eq!(
        (r.status, r.error().as_str()),
        (StatusCode::BAD_REQUEST, "bad_username")
    );
    // the default lifetime is seven days
    let j = create(json!({})).await.json();
    let left = j["expires_at"].as_i64().expect("e") - notation_server::db::unix_now();
    assert!((left - 7 * 86_400).abs() < 60);
}

// ---- stats and settings ------------------------------------------------------------------------

#[tokio::test]
async fn stats_report_users_bytes_rooms_worker_and_uptime() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    let bob = make(&app, "bob", 2, false).await;
    put_file(&app, &bob.token, "a", &[1u8; 300]).await;
    put_file(&app, &boss.token, "b", &[1u8; 20]).await;
    let r = get(&app, "/api/admin/stats", Some(&boss.token)).await;
    assert_eq!(r.status, StatusCode::OK);
    let j = r.json();
    assert_eq!(j["users"], 2);
    assert_eq!(j["total_bytes"], 320);
    assert_eq!(j["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(j["edit_format_version"], 1);
    assert_eq!(j["live_rooms"], 0);
    assert_eq!(j["sync_rooms"], 0);
    assert_eq!(j["transparent_rooms"], 0);
    assert!(j["uptime_secs"].as_u64().is_some());
    assert_eq!(j["worker"]["state"], "not_configured");
    assert_eq!(j["worker"]["usable"], false);
    assert_eq!(j["worker"]["benched"], false);
    assert!(j["worker"]["reason"].is_string());
}

#[tokio::test]
async fn settings_are_enforced_and_kept() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    let s = get(&app, "/api/admin/settings", Some(&boss.token))
        .await
        .json();
    assert_eq!(s["registration"], "invite");
    assert_eq!(s["default_quota_bytes"], 1024 * 1024);
    let put = |body: Value| {
        let (router, token) = (app.router.clone(), boss.token.clone());
        async move {
            call(
                &router,
                "PUT",
                "/api/admin/settings",
                Some(&token),
                Some(&body),
            )
            .await
        }
    };

    // a new default quota goes to new accounts only
    let r = put(json!({"default_quota_bytes": 4242})).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["default_quota_bytes"], 4242);
    assert_eq!(r.json()["registration"], "invite");
    let dave = make(&app, "dave", 2, false).await;
    let users = get(&app, "/api/admin/users", Some(&boss.token))
        .await
        .json();
    let quota_of = |name: &str| {
        users["users"]
            .as_array()
            .expect("users")
            .iter()
            .find(|u| u["username"] == name)
            .expect("user")["quota_bytes"]
            .clone()
    };
    assert_eq!(quota_of("boss"), 1024 * 1024);
    assert_eq!(quota_of("dave"), 4242);
    assert_eq!(dave.id.to_string().len(), 36);

    // closed: nobody registers, a valid invite is not used up, and /info says so
    let invite = admin::create_invite(&app.pool, 3600, false, None)
        .await
        .expect("invite");
    let r = put(json!({"registration": "closed"})).await;
    assert_eq!(r.json()["registration"], "closed");
    assert_eq!(r.json()["default_quota_bytes"], 4242);
    let r = register(&app, invite.expose(), "erin", 3).await;
    assert_eq!(
        (r.status, r.error().as_str()),
        (StatusCode::FORBIDDEN, "registration_closed")
    );
    let info = call(&app.router, "GET", "/api/info", None, None)
        .await
        .json();
    assert_eq!(info["registration"], "closed");
    // login and the admin API still work while closed
    assert_eq!(
        get(&app, "/api/admin/stats", Some(&boss.token))
            .await
            .status,
        StatusCode::OK
    );

    // kept in the database: a fresh process reads it back
    let fresh = AppState::new(app.pool.clone(), app.cfg.clone());
    let router2 = router(fresh.clone());
    let info = call(&router2, "GET", "/api/info", None, None).await.json();
    assert_eq!(
        info["registration"], "invite",
        "before the stored settings are read"
    );
    fresh.load_settings().await.expect("load");
    let info = call(&router2, "GET", "/api/info", None, None).await.json();
    assert_eq!(info["registration"], "closed");
    assert_eq!(fresh.settings.get().default_quota_bytes, 4242);

    // open again: the same invite still works
    put(json!({"registration": "invite"})).await;
    let r = register(&app, invite.expose(), "erin", 3).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());

    // bad input
    for (body, code) in [
        (json!({}), "empty_patch"),
        (json!({"registration": "open"}), "bad_registration"),
        (json!({"default_quota_bytes": -1}), "bad_quota"),
    ] {
        let r = put(body).await;
        assert_eq!(
            (r.status, r.error().as_str()),
            (StatusCode::BAD_REQUEST, code)
        );
    }
    assert_eq!(
        get(&app, "/api/admin/settings", Some(&boss.token))
            .await
            .json()["registration"],
        "invite"
    );
}

// ---- audit -------------------------------------------------------------------------------------

#[tokio::test]
async fn every_admin_change_is_audited_without_addresses_or_content() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    let bob = make(&app, "bob", 2, false).await;
    let carol = make(&app, "carol", 3, false).await;
    assert!(actions(&app, &boss.token).await.is_empty());
    let t = &boss.token;
    let user = format!("/api/admin/users/{}", bob.id);
    let patch = |body: Value| {
        let (router, token, uri) = (app.router.clone(), t.clone(), user.clone());
        async move { call(&router, "PATCH", &uri, Some(&token), Some(&body)).await }
    };
    patch(json!({"quota_bytes": 10})).await;
    patch(json!({"quota_bytes": 10})).await; // no change: no line
    patch(json!({"disabled": true})).await;
    patch(json!({"disabled": false})).await;
    patch(json!({"is_admin": true})).await;
    patch(json!({"is_admin": false})).await;
    patch(json!({"quota_bytes": 11, "disabled": true})).await; // two lines
    let _ = patch(json!({"mode": "transparent"})).await; // refused: no line
    patch(json!({"disabled": false})).await;
    let r = call(
        &app.router,
        "POST",
        "/api/admin/invites",
        Some(t),
        Some(&json!({})),
    )
    .await;
    let invite = r.json()["id"].as_str().expect("id").to_owned();
    call(
        &app.router,
        "DELETE",
        &format!("/api/admin/invites/{invite}"),
        Some(t),
        None,
    )
    .await;
    call(
        &app.router,
        "PUT",
        "/api/admin/settings",
        Some(t),
        Some(&json!({"registration": "closed", "default_quota_bytes": 5})),
    )
    .await;
    let devices = get(&app, "/api/devices", Some(&bob.token)).await.json();
    let dev = devices["devices"][0]["id"].as_str().expect("id").to_owned();
    call(
        &app.router,
        "DELETE",
        &format!("/api/admin/users/{}/devices/{dev}", bob.id),
        Some(t),
        None,
    )
    .await;
    call(
        &app.router,
        "DELETE",
        &format!("/api/admin/users/{}?confirm=carol", carol.id),
        Some(t),
        None,
    )
    .await;
    // reads write nothing
    get(&app, "/api/admin/users", Some(t)).await;
    get(&app, "/api/admin/stats", Some(t)).await;
    // a refused delete writes nothing either
    call(
        &app.router,
        "DELETE",
        &format!("/api/admin/users/{}", bob.id),
        Some(t),
        None,
    )
    .await;

    assert_eq!(
        actions(&app, t).await,
        [
            "user.set_quota",
            "user.disable",
            "user.enable",
            "user.make_admin",
            "user.remove_admin",
            "user.set_quota",
            "user.disable",
            "user.enable",
            "invite.create",
            "invite.delete",
            "settings.update",
            "settings.update",
            "device.revoke",
            "user.delete",
        ]
    );

    let r = get(&app, "/api/admin/audit?limit=3", Some(t)).await;
    let entries = r.json()["entries"].as_array().expect("entries").clone();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0]["action"], "user.delete");
    assert_eq!(entries[0]["actor"], boss.id.to_string());
    assert_eq!(entries[0]["actor_username"], "boss");
    assert_eq!(entries[0]["target"], carol.id.to_string());
    assert_eq!(entries[0]["target_username"], Value::Null, "carol is gone");
    assert!(entries[0]["at"].as_i64().expect("at") > 0);
    assert_eq!(entries[1]["action"], "device.revoke");
    assert_eq!(entries[1]["target"], dev.as_str());
    // exactly these fields: no address, no content
    let mut keys: Vec<&str> = entries[0]
        .as_object()
        .expect("obj")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "action",
            "actor",
            "actor_username",
            "at",
            "id",
            "target",
            "target_username"
        ]
    );
    let four = get(&app, "/api/admin/audit?limit=4", Some(t)).await.json();
    assert_eq!(four["entries"][2]["target"], "default_quota_bytes");
    assert_eq!(four["entries"][3]["target"], "registration");

    for bad in ["limit=0", "limit=-3", "limit=abc"] {
        let r = get(&app, &format!("/api/admin/audit?{bad}"), Some(t)).await;
        assert_eq!(
            (r.status, r.error().as_str()),
            (StatusCode::BAD_REQUEST, "bad_limit"),
            "{bad}"
        );
    }
    // a huge limit is clamped, not refused
    assert_eq!(
        get(&app, "/api/admin/audit?limit=99999", Some(t))
            .await
            .status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn changes_from_the_command_line_are_audited_with_no_actor() {
    let Some(app) = setup().await else {
        return;
    };
    let boss = make(&app, "boss", 1, true).await;
    make(&app, "bob", 2, false).await;
    assert!(admin::set_quota(&app.pool, "Bob", 99).await.expect("quota"));
    assert!(
        admin::set_disabled(&app.pool, "bob", true)
            .await
            .expect("disable")
    );
    assert!(
        !admin::set_quota(&app.pool, "nobody", 1)
            .await
            .expect("none")
    );
    let r = get(&app, "/api/admin/audit", Some(&boss.token)).await;
    let entries = r.json()["entries"].as_array().expect("entries").clone();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["action"], "user.disable");
    assert_eq!(entries[0]["actor"], Value::Null);
    assert_eq!(entries[1]["action"], "user.set_quota");
}
