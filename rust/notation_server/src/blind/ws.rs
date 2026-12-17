//! WebSocket session handler for one peer in a blind-mode live room.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket};
use tokio::time::{MissedTickBehavior, interval};

use super::codec::{ClientMsg, decode_client};
use super::room::{BlindRooms, JoinBlindError};
use crate::ids::{AccountId, StorePath};
use crate::rooms::Limits;
use crate::rooms::hub::SocketPermit;
use crate::rooms::ws::{
    CLOSE_GOING_AWAY, CLOSE_INTERNAL, CLOSE_POLICY, CLOSE_TRY_AGAIN, FrameGate, REVOKED, close,
    send,
};

pub async fn run_blind_peer(
    mut socket: WebSocket,
    rooms: Arc<BlindRooms>,
    account: AccountId,
    path: StorePath,
    mut permit: SocketPermit,
    limits: Limits,
) {
    let start = Instant::now();
    let mut gate = FrameGate::with_limit(start, limits.room_frames_per_second);
    let mut last_heard = start;

    let deadline = tokio::time::Instant::now() + limits.auth_timeout;
    let (peer_id, last_seq) = loop {
        let Ok(next) = tokio::time::timeout_at(deadline, socket.recv()).await else {
            close(&mut socket, CLOSE_POLICY, "no hello", &limits).await;
            return;
        };
        let Some(Ok(msg)) = next else { return };
        let now = Instant::now();
        match msg {
            Message::Binary(bytes) => {
                if bytes.len() > limits.room_frame_bytes || !gate.allow(now) {
                    close(&mut socket, CLOSE_POLICY, "policy", &limits).await;
                    return;
                }
                match decode_client(&bytes) {
                    Ok(ClientMsg::Hello {
                        peer_id, last_seq, ..
                    }) => break (peer_id, last_seq),
                    _ => {
                        close(&mut socket, CLOSE_POLICY, "expected hello", &limits).await;
                        return;
                    }
                }
            }
            Message::Text(_) => {
                close(&mut socket, CLOSE_POLICY, "binary frames only", &limits).await;
                return;
            }
            Message::Ping(_) | Message::Pong(_) => last_heard = now,
            Message::Close(_) => return,
        }
    };

    let mut session = match rooms.join(account, &path, peer_id, last_seq).await {
        Ok(s) => s,
        Err(JoinBlindError::Full) => {
            close(&mut socket, CLOSE_TRY_AGAIN, "room full", &limits).await;
            return;
        }
        Err(JoinBlindError::Internal) => {
            close(&mut socket, CLOSE_INTERNAL, "internal", &limits).await;
            return;
        }
    };

    let initial = std::mem::take(&mut session.initial_frames);
    for frame in initial {
        if !send(&mut socket, Message::Binary(frame.into()), &limits).await {
            session.leave().await;
            return;
        }
    }

    let kick = session.kicked();
    let mut beat = interval(limits.ping_every.max(Duration::from_millis(10)));
    beat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    beat.tick().await;

    loop {
        tokio::select! {
            () = permit.revoked() => {
                close(&mut socket, CLOSE_POLICY, REVOKED, &limits).await;
                break;
            }
            incoming = socket.recv() => {
                let Some(Ok(msg)) = incoming else { break };
                let now = Instant::now();
                match msg {
                    Message::Binary(bytes) => {
                        if !gate.allow(now) {
                            close(&mut socket, CLOSE_POLICY, "rate", &limits).await;
                            break;
                        }
                        last_heard = now;
                        let parsed = match decode_client(&bytes) {
                            Ok(m) => m,
                            Err(_) => {
                                close(&mut socket, CLOSE_POLICY, "bad frame", &limits).await;
                                break;
                            }
                        };
                        if !matches!(parsed, ClientMsg::Snapshot { .. }) && bytes.len() > limits.room_frame_bytes {
                            close(&mut socket, CLOSE_POLICY, "frame too large", &limits).await;
                            break;
                        }
                        match parsed {
                            ClientMsg::Op { client_seq, payload } => {
                                session.send_op(client_seq, payload).await;
                            }
                            ClientMsg::Ephemeral { payload } => {
                                session.send_ephemeral(payload).await;
                            }
                            ClientMsg::Seen { seq } => {
                                session.send_seen(seq).await;
                            }
                            ClientMsg::Snapshot { seq, payload } => {
                                session.send_snapshot(seq, payload).await;
                            }
                            ClientMsg::Bye => break,
                            ClientMsg::Hello { .. } => {
                                close(&mut socket, CLOSE_POLICY, "unexpected hello", &limits).await;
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
            out = session.recv() => match out {
                Some(bytes) => {
                    if !send(&mut socket, Message::Binary(bytes.into()), &limits).await {
                        break;
                    }
                }
                None => break,
            },
            () = kick.cancelled() => {
                close(&mut socket, CLOSE_TRY_AGAIN, "too slow", &limits).await;
                break;
            }
            _ = beat.tick() => {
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

    session.leave().await;
}
