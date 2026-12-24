//! The web app service (`WEB_DIR`): served through the real router, with a lazy database pool
//! (none of these requests touches the database) and a temporary folder, so nothing is bound to a
//! port and no database is needed.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, Response, StatusCode};
use notation_server::app::{AppState, router};
use notation_server::config::Config;
use serde_json::Value;
use tower::ServiceExt;

fn config(dir: &std::path::Path, web: Option<&std::path::Path>) -> Config {
    Config {
        database_url: "postgres://nobody@localhost/none".into(),
        data_dir: dir.to_path_buf(),
        bind: "127.0.0.1:0".into(),
        max_file_bytes: 1024,
        default_quota_bytes: 1024,
        trust_proxy: false,
        rate_ip_per_min: 100,
        rate_account_per_min: 100,
        max_sockets_per_account: 4,
        host_worker_bin: None,
        host_worker_eager: false,
        host_worker_max_rooms: 1,
        host_worker_require_sandbox: false,
        web_dir: web.map(std::path::Path::to_path_buf),
    }
}

struct Site {
    app: Router,
    _data: tempfile::TempDir,
    _web: tempfile::TempDir,
}

fn site(with_web: bool) -> Site {
    let data = tempfile::tempdir().expect("data dir");
    let web = tempfile::tempdir().expect("web dir");
    std::fs::write(web.path().join("index.html"), "<html>INDEX</html>").expect("index");
    std::fs::write(web.path().join("main.dart.js"), "console.log(1)").expect("js");
    std::fs::write(web.path().join("main-3fa91c2e.js"), "hashed").expect("hashed");
    std::fs::create_dir(web.path().join("canvaskit")).expect("dir");
    std::fs::write(
        web.path().join("canvaskit/canvaskit.wasm"),
        [0, 97, 115, 109],
    )
    .expect("wasm");
    // A file next to the web folder that must never be served.
    std::fs::write(data.path().join("secret.txt"), "TOP SECRET").expect("secret");
    let cfg = config(data.path(), with_web.then(|| web.path()));
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy(&cfg.database_url)
        .expect("lazy pool");
    Site {
        app: router(AppState::new(pool, cfg)),
        _data: data,
        _web: web,
    }
}

async fn get(app: &Router, uri: &str) -> (Response<Body>, Vec<u8>) {
    let req = Request::builder()
        .uri(uri)
        .body(Body::empty())
        .expect("request");
    let resp = app.clone().oneshot(req).await.expect("response");
    let (parts, body) = resp.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX).await.expect("body");
    (Response::from_parts(parts, Body::empty()), bytes.to_vec())
}

fn header<'a>(r: &'a Response<Body>, name: &str) -> &'a str {
    r.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

#[tokio::test]
async fn serves_index_files_and_the_spa_fallback() {
    let s = site(true);
    let (r, body) = get(&s.app, "/").await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(body, b"<html>INDEX</html>");
    let (r, body) = get(&s.app, "/main.dart.js").await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(body, b"console.log(1)");
    let (r, _) = get(&s.app, "/canvaskit/canvaskit.wasm").await;
    assert_eq!(header(&r, "content-type"), "application/wasm");
    // A route of the app answers with the index; a missing file is a 404.
    let (r, body) = get(&s.app, "/notes/some-note").await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(body, b"<html>INDEX</html>");
    let (r, _) = get(&s.app, "/missing.js").await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn api_paths_are_never_shadowed() {
    let s = site(true);
    let (r, body) = get(&s.app, "/api/health").await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(body, b"ok");
    let (r, body) = get(&s.app, "/api/unknown").await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    let json: Value = serde_json::from_slice(&body).expect("a JSON error body");
    assert_eq!(json["error"], "not_found");
    let (r, body) = get(&s.app, "/api/info").await;
    assert_eq!(r.status(), StatusCode::OK);
    let json: Value = serde_json::from_slice(&body).expect("info");
    let features = json["features"].as_array().expect("features");
    assert!(features.iter().any(|f| f == "web_app"));
}

#[tokio::test]
async fn traversal_is_refused() {
    let s = site(true);
    for uri in [
        "/../secret.txt",
        "/%2e%2e/secret.txt",
        "/%2E%2E/secret.txt",
        "/..%2fsecret.txt",
        "/canvaskit/..%2f..%2fsecret.txt",
        "/canvaskit/../../secret.txt",
        "/..\\secret.txt",
    ] {
        let (r, body) = get(&s.app, uri).await;
        assert!(
            !String::from_utf8_lossy(&body).contains("TOP SECRET"),
            "{uri} leaked a file"
        );
        assert_ne!(r.status(), StatusCode::OK, "{uri}");
    }
}

#[tokio::test]
async fn headers_are_set() {
    let s = site(true);
    let (r, _) = get(&s.app, "/").await;
    assert_eq!(header(&r, "cross-origin-opener-policy"), "same-origin");
    assert_eq!(header(&r, "cross-origin-embedder-policy"), "require-corp");
    assert_eq!(header(&r, "x-frame-options"), "DENY");
    assert_eq!(header(&r, "referrer-policy"), "no-referrer");
    assert!(header(&r, "content-security-policy").contains("frame-ancestors 'none'"));
    assert_eq!(header(&r, "cache-control"), "no-cache");
    let (r, _) = get(&s.app, "/main.dart.js").await;
    assert_eq!(header(&r, "cache-control"), "no-cache");
    let (r, _) = get(&s.app, "/some/route").await;
    assert_eq!(header(&r, "cache-control"), "no-cache");
    let (r, _) = get(&s.app, "/main-3fa91c2e.js").await;
    assert!(header(&r, "cache-control").contains("immutable"));
    // The API does not get the page headers.
    let (r, _) = get(&s.app, "/api/health").await;
    assert_eq!(header(&r, "cross-origin-opener-policy"), "");
}

#[tokio::test]
async fn nothing_is_served_without_web_dir() {
    let s = site(false);
    let (r, _) = get(&s.app, "/").await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(header(&r, "cross-origin-opener-policy"), "");
    let (r, body) = get(&s.app, "/api/info").await;
    assert_eq!(r.status(), StatusCode::OK);
    let json: Value = serde_json::from_slice(&body).expect("info");
    let features = json["features"].as_array().expect("features");
    assert!(!features.iter().any(|f| f == "web_app"));
    let (r, _) = get(&s.app, "/api/unknown").await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
}
