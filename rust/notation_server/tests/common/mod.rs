//! A WebSocket client for the tests that talks to a router over an in-memory pipe: the server
//! side is the real hyper connection handler (so the upgrade works as in production), but nothing
//! is bound to a network port, so no server is started on the machine.
#![allow(dead_code)]

pub mod fake_worker;

use std::time::Duration;

use axum::Router;
use axum::http::{HeaderName, HeaderValue};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ed25519_dalek::{Signer, SigningKey};
use futures_util::{SinkExt, StreamExt};
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use notation_server::rooms::proof::{challenge_text, room_of};
use tokio::io::DuplexStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{WebSocketStream, client_async};

pub type Client = WebSocketStream<DuplexStream>;

/// How long a test waits for something that should happen.
pub const WAIT: Duration = Duration::from_secs(5);

/// Opens a WebSocket to `path` on `router`. On refusal: the HTTP status (0 when it failed
/// otherwise). On success: the connection and the subprotocol the server chose.
pub async fn open(
    router: &Router,
    path: &str,
    headers: &[(&str, &str)],
    protocols: &[&str],
) -> Result<(Client, Option<String>), u16> {
    let (client_io, server_io) = tokio::io::duplex(1 << 20);
    let service = TowerToHyperService::new(router.clone());
    tokio::spawn(async move {
        let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(server_io), service)
            .with_upgrades()
            .await;
    });
    let mut request = format!("ws://localhost{path}")
        .into_client_request()
        .map_err(|_| 0u16)?;
    for (k, v) in headers {
        let name = HeaderName::try_from(*k).map_err(|_| 0u16)?;
        request
            .headers_mut()
            .insert(name, HeaderValue::from_str(v).map_err(|_| 0u16)?);
    }
    if !protocols.is_empty() {
        request.headers_mut().insert(
            "sec-websocket-protocol",
            HeaderValue::from_str(&protocols.join(", ")).map_err(|_| 0u16)?,
        );
    }
    match timeout(WAIT, client_async(request, client_io)).await {
        Ok(Ok((ws, response))) => {
            let chosen = response
                .headers()
                .get("sec-websocket-protocol")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            Ok((ws, chosen))
        }
        Ok(Err(WsError::Http(response))) => Err(response.status().as_u16()),
        _ => Err(0),
    }
}

/// The next text frame; None when the connection ended (or nothing came in time).
pub async fn next_text(c: &mut Client) -> Option<String> {
    timeout(WAIT, async {
        loop {
            match c.next().await? {
                Ok(Message::Text(t)) => return Some(t.as_str().to_owned()),
                Ok(Message::Ping(_) | Message::Pong(_)) => {}
                _ => return None,
            }
        }
    })
    .await
    .unwrap_or(None)
}

/// Whether a text frame comes within `wait` (control frames are skipped).
pub async fn text_within(c: &mut Client, wait: Duration) -> Option<String> {
    timeout(wait, next_text(c)).await.unwrap_or(None)
}

/// Waits for the server to close: the close code (0 if the stream just ended).
pub async fn close_code(c: &mut Client) -> u16 {
    timeout(WAIT, async {
        loop {
            match c.next().await {
                Some(Ok(Message::Close(Some(frame)))) => return u16::from(frame.code),
                Some(Ok(Message::Close(None))) | None | Some(Err(_)) => return 0,
                Some(Ok(_)) => {}
            }
        }
    })
    .await
    .unwrap_or(u16::MAX)
}

pub async fn send_text(c: &mut Client, text: &str) {
    let _ = c.send(Message::Text(text.into())).await;
}

/// A device of a profile: a key pair and the room it names.
pub struct Device {
    pub key: SigningKey,
    pub room: String,
}

impl Device {
    pub fn new(seed: u8) -> Self {
        let key = SigningKey::from_bytes(&[seed; 32]);
        let room = room_of(key.verifying_key().as_bytes());
        Self { key, room }
    }

    /// The `auth` frame answering `nonce` in `room`.
    pub fn answer(&self, room: &str, nonce: &str) -> String {
        let sig = self.key.sign(challenge_text(room, nonce).as_bytes());
        serde_json::json!({
            "s": "auth",
            "k": STANDARD.encode(self.key.verifying_key().as_bytes()),
            "g": STANDARD.encode(sig.to_bytes()),
        })
        .to_string()
    }
}

/// The nonce in the server's first frame.
pub async fn read_challenge(c: &mut Client) -> String {
    let frame = next_text(c).await.expect("a challenge");
    let v: serde_json::Value = serde_json::from_str(&frame).expect("json");
    assert_eq!(v["s"], "challenge");
    v["n"].as_str().expect("nonce").to_owned()
}

/// Connects to the sync room of `device`, answers the challenge and waits for `ready`.
pub async fn join_sync(
    router: &Router,
    prefix: &str,
    device: &Device,
    headers: &[(&str, &str)],
) -> Client {
    let path = format!("{prefix}/sync/{}", device.room);
    let (mut c, _) = open(router, &path, headers, &[]).await.expect("upgrade");
    let nonce = read_challenge(&mut c).await;
    send_text(&mut c, &device.answer(&device.room, &nonce)).await;
    assert_eq!(next_text(&mut c).await.as_deref(), Some(r#"{"s":"ready"}"#));
    c
}

/// The next binary frame; None when the connection ended (or nothing came in time).
pub async fn next_binary(c: &mut Client) -> Option<Vec<u8>> {
    timeout(WAIT, async {
        loop {
            match c.next().await? {
                Ok(Message::Binary(b)) => return Some(b.to_vec()),
                Ok(Message::Ping(_) | Message::Pong(_)) => {}
                _ => return None,
            }
        }
    })
    .await
    .unwrap_or(None)
}

pub async fn send_binary(c: &mut Client, bytes: &[u8]) {
    let _ = c.send(Message::Binary(bytes.to_vec().into())).await;
}
