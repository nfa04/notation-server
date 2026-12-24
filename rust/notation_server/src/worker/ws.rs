//! The WebSocket of one admitted peer of a transparent room.
//!
//! One session message per binary WebSocket frame, in both directions, exactly as the worker's
//! `frame` bodies are (the app's `PeerChannel` carries `Uint8List` messages). A text frame, a frame
//! over `Limits::room_frame_bytes` or more than `Limits::room_frames_per_second` frames a second
//! close the connection with 1008. The server never looks inside a frame; the worker does.

use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket};
use tokio::time::{MissedTickBehavior, interval, timeout};

use super::host::{PeerOut, PeerSession};
use crate::rooms::Limits;
use crate::rooms::hub::SocketPermit;
use crate::rooms::ws::{
    CLOSE_GOING_AWAY, CLOSE_POLICY, CLOSE_TRY_AGAIN, FrameGate, REVOKED, close, send,
};

struct ByteGate {
    window_start: Instant,
    bytes: usize,
    limit: usize,
}

impl ByteGate {
    fn new(now: Instant, limit: usize) -> Self {
        Self {
            window_start: now,
            bytes: 0,
            limit,
        }
    }

    fn allow(&mut self, now: Instant, n: usize) -> bool {
        if now.saturating_duration_since(self.window_start) >= Duration::from_secs(1) {
            self.window_start = now;
            self.bytes = 0;
        }
        self.bytes = self.bytes.saturating_add(n);
        self.bytes <= self.limit
    }
}

pub async fn run_peer(
    mut socket: WebSocket,
    mut session: PeerSession,
    mut permit: SocketPermit,
    limits: Limits,
) {
    let start = Instant::now();
    let mut gate = FrameGate::with_limit(start, limits.room_frames_per_second);
    let mut byte_gate = ByteGate::new(start, limits.room_bytes_per_second);
    let mut last_heard = start;
    let kick = session.kicked();
    let mut beat = interval(limits.ping_every.max(Duration::from_millis(10)));
    beat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    beat.tick().await;
    enum Event {
        Incoming(Option<Result<Message, axum::Error>>),
        Out(Option<PeerOut>),
        Kicked,
        Tick,
    }

    loop {
        let ev = tokio::select! {
            biased;
            () = permit.revoked() => {
                close(&mut socket, CLOSE_POLICY, REVOKED, &limits).await;
                break;
            }
            ev = async {
                tokio::select! {
                    incoming = socket.recv() => Event::Incoming(incoming),
                    out = session.recv() => Event::Out(out),
                    () = kick.cancelled() => Event::Kicked,
                    _ = beat.tick() => Event::Tick,
                }
            } => ev,
        };
        match ev {
            Event::Incoming(incoming) => {
                let Some(Ok(msg)) = incoming else { break };
                let now = Instant::now();
                match msg {
                    Message::Binary(bytes) => {
                        if bytes.len() > limits.room_frame_bytes || !gate.allow(now) {
                            close(&mut socket, CLOSE_POLICY, "policy", &limits).await;
                            break;
                        }
                        if !byte_gate.allow(now, bytes.len()) {
                            close(&mut socket, CLOSE_POLICY, "rate", &limits).await;
                            break;
                        }
                        last_heard = now;
                        let sent = timeout(limits.send_timeout, session.send(bytes.to_vec())).await;
                        match sent {
                            Ok(Ok(())) => {}
                            Ok(Err(_)) => {
                                close(&mut socket, CLOSE_TRY_AGAIN, "host restarting", &limits)
                                    .await;
                                break;
                            }
                            Err(_) => {
                                close(&mut socket, CLOSE_TRY_AGAIN, "too slow", &limits).await;
                                break;
                            }
                        }
                    }
                    Message::Text(_) => {
                        close(&mut socket, CLOSE_POLICY, "binary frames only", &limits).await;
                        break;
                    }
                    Message::Ping(_) | Message::Pong(_) => last_heard = now,
                    Message::Close(_) => break,
                }
            }
            Event::Out(Some(PeerOut::Frame(bytes))) => {
                if !send(&mut socket, Message::Binary(bytes.into()), &limits).await {
                    break;
                }
            }
            Event::Out(Some(PeerOut::Close { code, reason })) => {
                close(&mut socket, code, reason, &limits).await;
                break;
            }
            Event::Out(None) => break,
            Event::Kicked => {
                close(&mut socket, CLOSE_TRY_AGAIN, "too slow", &limits).await;
                break;
            }
            Event::Tick => {
                if last_heard.elapsed() > limits.live_idle {
                    close(&mut socket, CLOSE_GOING_AWAY, "idle", &limits).await;
                    break;
                }
                if !send(&mut socket, Message::Ping(Vec::new().into()), &limits).await {
                    break;
                }
            }
        }
    }
}
