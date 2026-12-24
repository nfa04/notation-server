//! WebSocket sessions of the rooms.
//!
//! Wire protocol (version 1/2 of `tool/signaling/README.md`): text frames only, relayed unchanged
//! to every other device of the room; `ping` is answered with `pong`; `{"s":"ice"}` is answered
//! (to the sender only) with `{"s":"ice","none":"unconfigured"}` since this server has no relay.
//! A text frame over 65 536 bytes, a binary frame or more than 60 frames in one second close the
//! connection with 1008. In `/sync` rooms the device first has to answer a challenge.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::http::HeaderValue;
use axum::response::{IntoResponse, Response};
use tokio::time::{MissedTickBehavior, interval, timeout};

use super::hub::{Member, SocketPermit, Waiting};
use super::proof;
use super::{Limits, Rooms};
use crate::error::ApiError;
use crate::ids::AccountId;
use crate::revocation::Watch;

/// The largest text frame a device may send, in bytes.
pub const MAX_FRAME_BYTES: usize = 65_536;
/// Frames a device may send in one second.
pub const MAX_FRAMES_PER_SECOND: u32 = 60;
/// What the library may read before it gives up on a message (a little above the protocol's own
/// limit, so that an oversize frame is answered with 1008 and not with a broken connection).
const LIBRARY_MESSAGE_LIMIT: usize = 4 * MAX_FRAME_BYTES;

pub const CLOSE_POLICY: u16 = 1008;
/// The close reason when the account was disabled or deleted or the device was revoked.
pub const REVOKED: &str = "revoked";
pub const CLOSE_GOING_AWAY: u16 = 1001;
pub const CLOSE_TRY_AGAIN: u16 = 1013;
pub const CLOSE_INTERNAL: u16 = 1011;

const ICE_REQUEST: &str = r#"{"s":"ice"}"#;
const NO_RELAY: &str = r#"{"s":"ice","none":"unconfigured"}"#;
const READY: &str = r#"{"s":"ready"}"#;

/// At most [`MAX_FRAMES_PER_SECOND`] frames in any window of one second.
pub struct FrameGate {
    window_start: Instant,
    count: u32,
    limit: u32,
}

impl FrameGate {
    pub fn new(now: Instant) -> Self {
        Self::with_limit(now, MAX_FRAMES_PER_SECOND)
    }

    /// A gate that lets `limit` frames through per second.
    pub fn with_limit(now: Instant, limit: u32) -> Self {
        Self {
            window_start: now,
            count: 0,
            limit,
        }
    }

    /// Counts one frame; false when it is one too many.
    pub fn allow(&mut self, now: Instant) -> bool {
        if now.saturating_duration_since(self.window_start) >= Duration::from_secs(1) {
            self.window_start = now;
            self.count = 0;
        }
        self.count += 1;
        self.count <= self.limit
    }
}

/// What a message from a device means for the session.
#[derive(Debug, PartialEq, Eq)]
pub enum Incoming {
    Text(String),
    /// A protocol-level ping or pong: handled by the library, only a sign of life.
    Control,
    Close,
    Violation,
}

/// Judges one message against the limits.
pub fn classify(msg: Message, gate: &mut FrameGate, now: Instant) -> Incoming {
    match msg {
        Message::Text(t) => {
            if t.len() > MAX_FRAME_BYTES || !gate.allow(now) {
                Incoming::Violation
            } else {
                Incoming::Text(t.as_str().to_owned())
            }
        }
        Message::Binary(_) => Incoming::Violation,
        Message::Ping(_) | Message::Pong(_) => Incoming::Control,
        Message::Close(_) => Incoming::Close,
    }
}

/// Which room kind a connection is for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Live,
    Sync,
}

/// Admits a connection to `room` (all checks that can still answer with an HTTP status) and
/// upgrades it. `protocol` is the subprotocol the client offered its token in, which has to be
/// echoed back for the handshake to succeed.
pub fn open(
    rooms: &Arc<Rooms>,
    kind: Kind,
    ws: WebSocketUpgrade,
    room: &str,
    account: AccountId,
    watch: Watch,
    protocol: Option<String>,
) -> Response {
    let busy = || {
        ApiError::RateLimited {
            retry_after_secs: 5,
        }
        .into_response()
    };
    let Ok(permit) = rooms.sockets.acquire(account) else {
        return busy();
    };
    let permit = permit.watching(watch);
    let ws = ws
        .max_message_size(LIBRARY_MESSAGE_LIMIT)
        .max_frame_size(LIBRARY_MESSAGE_LIMIT);
    let ws = match protocol {
        Some(p) if HeaderValue::from_str(&p).is_ok() => ws.protocols([p]),
        _ => ws,
    };
    let limits = rooms.limits.clone();
    match kind {
        Kind::Live => {
            let Ok(member) = rooms.live.join(room) else {
                return busy();
            };
            ws.on_upgrade(move |socket| run_live(socket, member, permit, limits))
        }
        Kind::Sync => {
            let Ok(waiting) = rooms.sync.wait(room) else {
                return busy();
            };
            let room = room.to_owned();
            let run = move |socket| run_sync(socket, waiting, room, permit, limits);
            ws.on_upgrade(run)
        }
    }
}

async fn run_live(socket: WebSocket, member: Member, permit: SocketPermit, limits: Limits) {
    let now = Instant::now();
    let session = Session {
        gate: FrameGate::new(now),
        last_heard: now,
    };
    relay_loop(
        socket,
        member,
        session,
        permit,
        limits.live_idle,
        false,
        &limits,
    )
    .await;
}

async fn run_sync(
    mut socket: WebSocket,
    waiting: Waiting,
    room: String,
    mut permit: SocketPermit,
    limits: Limits,
) {
    let Some(nonce) = proof::new_nonce() else {
        close(&mut socket, CLOSE_INTERNAL, "internal", &limits).await;
        return;
    };
    let challenge = serde_json::json!({"s": "challenge", "n": nonce}).to_string();
    if !send(&mut socket, Message::Text(challenge.into()), &limits).await {
        return;
    }
    let mut gate = FrameGate::new(Instant::now());
    let deadline = tokio::time::Instant::now() + limits.auth_timeout;
    // Only the first text frame counts, and it has to be the proof.
    let frame = loop {
        let next = tokio::select! {
            () = permit.revoked() => {
                close(&mut socket, CLOSE_POLICY, REVOKED, &limits).await;
                return;
            }
            next = tokio::time::timeout_at(deadline, socket.recv()) => match next {
                Ok(n) => n,
                Err(_) => {
                    close(&mut socket, CLOSE_POLICY, "no proof", &limits).await;
                    return;
                }
            }
        };
        let Some(Ok(msg)) = next else {
            return;
        };
        match classify(msg, &mut gate, Instant::now()) {
            Incoming::Text(t) => break t,
            Incoming::Control => {}
            Incoming::Close => return,
            Incoming::Violation => {
                close(&mut socket, CLOSE_POLICY, "policy", &limits).await;
                return;
            }
        }
    };
    if !proof::verify_auth(&frame, &room, &nonce) {
        close(&mut socket, CLOSE_POLICY, "no proof", &limits).await;
        return;
    }
    let Ok(member) = waiting.admit() else {
        close(&mut socket, CLOSE_TRY_AGAIN, "full", &limits).await;
        return;
    };
    if !send(&mut socket, Message::Text(READY.into()), &limits).await {
        return;
    }
    let session = Session {
        gate,
        last_heard: Instant::now(),
    };
    relay_loop(
        socket,
        member,
        session,
        permit,
        limits.sync_idle,
        true,
        &limits,
    )
    .await;
}

/// The state that carries over from the proof to the relaying.
struct Session {
    gate: FrameGate,
    last_heard: Instant,
}

/// Relays between the device and its room until either side is done. `idle`: how long the device
/// may send nothing (`text_only`: protocol pongs do not count as something).
async fn relay_loop(
    mut socket: WebSocket,
    mut member: Member,
    mut session: Session,
    mut permit: SocketPermit,
    idle: Duration,
    text_only: bool,
    limits: &Limits,
) {
    let kick = member.kicked();
    let mut beat = interval(limits.ping_every.max(Duration::from_millis(10)));
    beat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    beat.tick().await;
    loop {
        tokio::select! {
            incoming = socket.recv() => {
                let Some(Ok(msg)) = incoming else { break };
                let now = Instant::now();
                match classify(msg, &mut session.gate, now) {
                    Incoming::Text(text) => {
                        session.last_heard = now;
                        if text == "ping" {
                            let pong = Message::Text("pong".into());
                            if !send(&mut socket, pong, limits).await {
                                break;
                            }
                        } else if text == ICE_REQUEST {
                            let none = Message::Text(NO_RELAY.into());
                            if !send(&mut socket, none, limits).await {
                                break;
                            }
                        } else {
                            member.relay(&text);
                        }
                    }
                    Incoming::Control => {
                        if !text_only {
                            session.last_heard = now;
                        }
                    }
                    Incoming::Close => break,
                    Incoming::Violation => {
                        close(&mut socket, CLOSE_POLICY, "policy", limits).await;
                        break;
                    }
                }
            }
            outgoing = member.next() => {
                let Some(text) = outgoing else { break };
                let msg = Message::Text(Utf8Bytes::from(&*text));
                if !send(&mut socket, msg, limits).await {
                    break;
                }
            }
            () = kick.cancelled() => {
                close(&mut socket, CLOSE_TRY_AGAIN, "too slow", limits).await;
                break;
            }
            () = permit.revoked() => {
                close(&mut socket, CLOSE_POLICY, REVOKED, limits).await;
                break;
            }
            _ = beat.tick() => {
                if session.last_heard.elapsed() > idle {
                    close(&mut socket, CLOSE_GOING_AWAY, "idle", limits).await;
                    break;
                }
                let ping = Message::Ping(Vec::new().into());
                if !send(&mut socket, ping, limits).await {
                    break;
                }
            }
        }
    }
}

/// Writes one message; false when the device is gone or too slow to take it.
pub(crate) async fn send(socket: &mut WebSocket, msg: Message, limits: &Limits) -> bool {
    matches!(
        timeout(limits.send_timeout, socket.send(msg)).await,
        Ok(Ok(()))
    )
}

/// Sends a close frame with `code` and waits a moment for the device's answer.
pub(crate) async fn close(
    socket: &mut WebSocket,
    code: u16,
    reason: &'static str,
    limits: &Limits,
) {
    let frame = CloseFrame {
        code,
        reason: Utf8Bytes::from_static(reason),
    };
    if !send(socket, Message::Close(Some(frame)), limits).await {
        return;
    }
    let drain = async {
        while let Some(Ok(msg)) = socket.recv().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    };
    let _ = timeout(Duration::from_secs(1), drain).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gate_allows_sixty_a_second_then_refuses_until_the_window_passes() {
        let t = Instant::now();
        let mut gate = FrameGate::new(t);
        for _ in 0..60 {
            assert!(gate.allow(t));
        }
        assert!(!gate.allow(t + Duration::from_millis(999)));
        assert!(gate.allow(t + Duration::from_secs(1)));
    }

    #[test]
    fn classify_applies_the_limits() {
        let t = Instant::now();
        let mut gate = FrameGate::new(t);
        let text = |s: String| Message::Text(s.into());
        assert_eq!(
            classify(text("hi".into()), &mut gate, t),
            Incoming::Text("hi".into())
        );
        let edge = "a".repeat(MAX_FRAME_BYTES);
        assert!(matches!(
            classify(text(edge), &mut gate, t),
            Incoming::Text(_)
        ));
        let over = "a".repeat(MAX_FRAME_BYTES + 1);
        assert_eq!(classify(text(over), &mut gate, t), Incoming::Violation);
        // limit counts bytes, not characters
        let wide = "é".repeat(MAX_FRAME_BYTES / 2 + 1);
        assert_eq!(classify(text(wide), &mut gate, t), Incoming::Violation);
        assert_eq!(
            classify(Message::Binary(vec![1].into()), &mut gate, t),
            Incoming::Violation
        );
        assert_eq!(
            classify(Message::Ping(Vec::new().into()), &mut gate, t),
            Incoming::Control
        );
        assert_eq!(
            classify(Message::Close(None), &mut gate, t),
            Incoming::Close
        );
    }
}
