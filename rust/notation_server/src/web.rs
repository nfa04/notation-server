//! The web app: a built Flutter web folder (`WEB_DIR`) served at `/`, next to the API.
//!
//! Files come from the folder only (a path with `..`, an encoded slash or a backslash is refused),
//! a path without a file extension that is not a file answers with `index.html` (the app's own
//! routes), and every answer carries the headers the app needs: cross-origin isolation (without
//! it the browser gives the page no `SharedArrayBuffer` and the models run on one thread) and a
//! cache rule (files keep their names from one build to the next, so they are revalidated each
//! time, except those with a content hash in the name).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use tower_http::services::ServeDir;

const NO_CACHE: &str = "no-cache";
const IMMUTABLE: &str = "public, max-age=31536000, immutable";

/// The router that serves `dir`; it is meant to be the fallback of the API router.
pub fn web_router(dir: &Path) -> Router {
    let index = Arc::new(dir.join("index.html"));
    let spa = Router::new().fallback(spa_index).with_state(index);
    let files = ServeDir::new(dir)
        .append_index_html_on_directories(true)
        .fallback(spa);
    Router::new()
        .fallback_service(files)
        .layer(middleware::from_fn(guard_and_headers))
}

/// `index.html` for a path that looks like a route of the app, 404 for one that looks like a file.
async fn spa_index(State(index): State<Arc<PathBuf>>, method: Method, uri: Uri) -> Response {
    let last = uri.path().rsplit('/').next().unwrap_or("");
    if last.contains('.') || (method != Method::GET && method != Method::HEAD) {
        return StatusCode::NOT_FOUND.into_response();
    }
    match tokio::fs::read(index.as_path()).await {
        Ok(bytes) => {
            let mut res = Response::new(Body::from(bytes));
            res.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/html; charset=utf-8"),
            );
            res
        }
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

/// Whether the raw request path tries to leave the folder.
fn is_traversal(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    lower.contains('\\')
        || lower.contains("%5c")
        || lower.contains("%2f")
        || lower.contains("%00")
        || lower.contains('\0')
        || lower
            .split('/')
            .any(|seg| seg == ".." || seg == "%2e%2e" || seg == ".%2e" || seg == "%2e.")
}

/// Whether a file name carries a content hash (8 or more hex digits between separators, as in
/// `main-3fa91c2e.js`), so that the same name always means the same bytes.
fn is_hashed(name: &str) -> bool {
    name.split(['.', '-', '_']).any(|piece| {
        piece.len() >= 8
            && piece.bytes().all(|b| b.is_ascii_hexdigit())
            && piece.bytes().any(|b| b.is_ascii_digit())
    })
}

async fn guard_and_headers(req: Request, next: Next) -> Response {
    if is_traversal(req.uri().path()) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let hashed = req.uri().path().rsplit('/').next().is_some_and(is_hashed);
    let mut res = next.run(req).await;
    let cache = if hashed && res.status() == StatusCode::OK {
        IMMUTABLE
    } else {
        NO_CACHE
    };
    let h = res.headers_mut();
    h.insert(
        "cross-origin-opener-policy",
        HeaderValue::from_static("same-origin"),
    );
    h.insert(
        "cross-origin-embedder-policy",
        HeaderValue::from_static("require-corp"),
    );
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("frame-ancestors 'none'; object-src 'none'; base-uri 'self'"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    res
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traversal_is_recognised() {
        assert!(is_traversal("/../secret"));
        assert!(is_traversal("/a/%2e%2e/secret"));
        assert!(is_traversal("/a/%2E%2E/secret"));
        assert!(is_traversal("/..%2fsecret"));
        assert!(is_traversal("/a\\b"));
        assert!(!is_traversal("/a..b/c.js"));
        assert!(!is_traversal("/canvaskit/canvaskit.wasm"));
    }

    #[test]
    fn hashed_names() {
        assert!(is_hashed("main-3fa91c2e.js"));
        assert!(is_hashed("app.0123abcd.css"));
        assert!(!is_hashed("main.dart.js"));
        assert!(!is_hashed("flutter_bootstrap.js"));
        assert!(!is_hashed("abcdefab.js"));
    }
}
