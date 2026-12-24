//! WebSocket session handler for one peer in a blind-mode live room.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket};
use tokio::time::{MissedTickBehavior, interval};

use super::codec::{ClientMsg, CodecError, decode_client_bounded};
use super::room::{BlindRooms, JoinBlindError};
use crate::ids::{AccountId, DeviceId, StorePath};
use crate::rooms::Limits;
use crate::rooms::hub::SocketPermit;
use crate::rooms::ws::{
    CLOSE_GOING_AWAY, CLOSE_INTERNAL, CLOSE_POLICY, CLOSE_TRY_AGAIN, FrameGate, REVOKED, close,
    send,
};

#[allow(clippy::too_many_arguments)]
pub async fn run_blind_peer(
    mut socket: WebSocket,
    rooms: Arc<BlindRooms>,
    account: AccountId,
    path: StorePath,
    caller_account: AccountId,
    caller_device: DeviceId,
    mut permit: SocketPermit,
    limits: Limits,
) {
    let start = Instant::now();
    let mut gate = FrameGate::with_limit(start, limits.room_frames_per_second);
    let mut last_heard = start;
    let max_snap = usize::try_from(rooms.max_file_bytes()).unwrap_or(usize::MAX);

    let deadline = tokio::time::Instant::now() + limits.auth_timeout;
    let (peer_id, resume_token, last_seq) = loop {
        let next = tokio::select! {
            () = permit.revoked() => {
                close(&mut socket, CLOSE_POLICY, REVOKED, &limits).await;
                return;
            }
            next = tokio::time::timeout_at(deadline, socket.recv()) => match next {
                Ok(n) => n,
                Err(_) => {
                    close(&mut socket, CLOSE_POLICY, "no hello", &limits).await;
                    return;
                }
            }
        };
        let Some(Ok(msg)) = next else { return };
        let now = Instant::now();
        match msg {
            Message::Binary(bytes) => {
                if bytes.len() > limits.room_frame_bytes || !gate.allow(now) {
                    close(&mut socket, CLOSE_POLICY, "policy", &limits).await;
                    return;
                }
                match decode_client_bounded(&bytes, limits.room_frame_bytes, max_snap) {
                    Ok(ClientMsg::Hello {
                        peer_id,
                        resume_token,
                        last_seq,
                    }) => break (peer_id, resume_token, last_seq),
                    Err(CodecError::PayloadTooLarge) => {
                        close(&mut socket, CLOSE_POLICY, "frame too large", &limits).await;
                        return;
                    }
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

    let join_res = tokio::select! {
        () = permit.revoked() => {
            close(&mut socket, CLOSE_POLICY, REVOKED, &limits).await;
            return;
        }
        res = rooms.join(
            account,
            &path,
            caller_account,
            caller_device,
            peer_id,
            resume_token,
            last_seq,
        ) => res,
    };
    let mut session = match join_res {
        Ok(s) => s,
        Err(JoinBlindError::Full) => {
            close(&mut socket, CLOSE_TRY_AGAIN, "room full", &limits).await;
            return;
        }
        Err(JoinBlindError::PeerIdInUse) => {
            close(&mut socket, CLOSE_POLICY, "peer_id_in_use", &limits).await;
            return;
        }
        Err(JoinBlindError::QuotaExceeded) => {
            close(&mut socket, CLOSE_POLICY, "quota_exceeded", &limits).await;
            return;
        }
        Err(JoinBlindError::Internal) => {
            close(&mut socket, CLOSE_INTERNAL, "internal", &limits).await;
            return;
        }
    };

    let initial = std::mem::take(&mut session.initial_frames);
    for frame in initial {
        let sent = tokio::select! {
            () = permit.revoked() => {
                close(&mut socket, CLOSE_POLICY, REVOKED, &limits).await;
                session.leave().await;
                return;
            }
            sent = send(&mut socket, Message::Binary(frame.into()), &limits) => sent,
        };
        if !sent {
            session.leave().await;
            return;
        }
    }

    let kick = session.kicked();
    let mut beat = interval(limits.ping_every.max(Duration::from_millis(10)));
    beat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    beat.tick().await;

    enum Event {
        Incoming(Option<Result<Message, axum::Error>>),
        Out(Option<Vec<u8>>),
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
                        if !gate.allow(now) {
                            close(&mut socket, CLOSE_POLICY, "rate", &limits).await;
                            break;
                        }
                        last_heard = now;
                        let parsed = match decode_client_bounded(
                            &bytes,
                            limits.room_frame_bytes,
                            max_snap,
                        ) {
                            Ok(m) => m,
                            Err(CodecError::PayloadTooLarge) => {
                                close(&mut socket, CLOSE_POLICY, "frame too large", &limits).await;
                                break;
                            }
                            Err(_) => {
                                close(&mut socket, CLOSE_POLICY, "bad frame", &limits).await;
                                break;
                            }
                        };
                        if !matches!(parsed, ClientMsg::Snapshot { .. })
                            && bytes.len() > limits.room_frame_bytes
                        {
                            close(&mut socket, CLOSE_POLICY, "frame too large", &limits).await;
                            break;
                        }
                        match parsed {
                            ClientMsg::Op {
                                client_seq,
                                payload,
                            } => {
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
            Event::Out(Some(bytes)) => {
                if !send(&mut socket, Message::Binary(bytes.into()), &limits).await {
                    break;
                }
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

    session.leave().await;
}
