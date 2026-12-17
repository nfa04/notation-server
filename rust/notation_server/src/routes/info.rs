use axum::Json;
use axum::extract::State;
use serde_json::{Value, json};

use crate::EDIT_FORMAT_VERSION;
use crate::app::AppState;

pub async fn info(State(state): State<AppState>) -> Json<Value> {
    let mut features = vec![
        "accounts",
        "invites",
        "devices",
        "keybag",
        "store",
        "sync_rooms",
        "live_rooms",
        "blind_rooms",
        "sealed_shares",
        "shared_rooms",
        "password_change",
    ];
    if state.transparent_rooms_usable() {
        features.push("transparent_rooms");
    }
    if state.cfg.web_dir.is_some() {
        features.push("web_app");
    }
    // The random salt of this server's password keys (the clients put it in the Argon2 salt, so the
    // same account opens from any address of the server). Not a secret.
    let kdf_salt: Option<String> =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'kdf_salt'")
            .fetch_optional(&state.db)
            .await
            .ok()
            .flatten();
    Json(json!({
        "kdf_salt": kdf_salt,
        "name": "notation-server",
        "version": env!("CARGO_PKG_VERSION"),
        "edit_format_version": EDIT_FORMAT_VERSION,
        "features": features,
        "registration": state.settings.get().registration.as_str(),
        "max_file_bytes": state.cfg.max_file_bytes,
    }))
}

pub async fn health() -> &'static str {
    "ok"
}
