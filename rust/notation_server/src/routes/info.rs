use axum::Json;
use axum::extract::State;
use serde_json::{Value, json};

use crate::EDIT_FORMAT_VERSION;
use crate::app::AppState;

pub async fn info(State(state): State<AppState>) -> Json<Value> {
    Json(json!({
        "name": "notation-server",
        "version": env!("CARGO_PKG_VERSION"),
        "edit_format_version": EDIT_FORMAT_VERSION,
        "features": ["accounts", "invites", "devices", "keybag", "store", "sync_rooms", "live_rooms"],
        "registration": "invite",
        "max_file_bytes": state.cfg.max_file_bytes,
    }))
}

pub async fn health() -> &'static str {
    "ok"
}
