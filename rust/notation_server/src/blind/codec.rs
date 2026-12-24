//! Binary WebSocket frame codec for blind-mode live rooms.
//!
//! Wire layout (matches `packages/notation_content/lib/collab/blind_frame.dart`):
//! - `[0..4]`: big-endian `u32` `header_len` (`1..=MAX_HEADER_BYTES`)
//! - `[4..4 + header_len]`: UTF-8 JSON object header
//! - `[4 + header_len..]`: opaque sealed payload bytes (server never inspects or logs them)

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Maximum allowed JSON header size in bytes (64 KiB).
pub const MAX_HEADER_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlindFrame {
    pub header: Value,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CodecError {
    #[error("frame too short")]
    TooShort,
    #[error("invalid header length")]
    BadHeaderLen,
    #[error("header is not valid UTF-8 JSON object")]
    BadHeaderJson,
    #[error("unknown or invalid message header")]
    BadMessage,
    #[error("missing sealed payload")]
    MissingPayload,
    #[error("unexpected payload")]
    UnexpectedPayload,
    #[error("payload too large")]
    PayloadTooLarge,
}

/// Client -> Server parsed message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientMsg {
    Hello {
        peer_id: String,
        resume_token: Option<String>,
        last_seq: u64,
    },
    Op {
        client_seq: Option<u64>,
        payload: Vec<u8>,
    },
    Ephemeral {
        payload: Vec<u8>,
    },
    Seen {
        seq: u64,
    },
    Snapshot {
        seq: u64,
        payload: Vec<u8>,
    },
    Bye,
}

#[derive(Deserialize)]
struct RawClientHeader {
    t: String,
    peer_id: Option<String>,
    resume_token: Option<String>,
    last_seq: Option<u64>,
    client_seq: Option<u64>,
    seq: Option<u64>,
}

/// Validates a blind-room peer id: `[A-Za-z0-9._:-]{1,64}`.
pub fn valid_peer_id(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

/// Encodes a JSON header and optional opaque payload into a binary WebSocket frame.
pub fn encode_frame<T: Serialize>(
    header: &T,
    payload: &[u8],
) -> Result<Vec<u8>, serde_json::Error> {
    let hdr = serde_json::to_vec(header)?;
    let len = u32::try_from(hdr.len()).unwrap_or(u32::MAX);
    let mut out = Vec::with_capacity(4 + hdr.len() + payload.len());
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&hdr);
    out.extend_from_slice(payload);
    Ok(out)
}

/// Decodes a raw binary WebSocket frame into a JSON object header and payload slice.
pub fn decode_raw(bytes: &[u8]) -> Result<(Value, &[u8]), CodecError> {
    if bytes.len() < 4 {
        return Err(CodecError::TooShort);
    }
    let header_len = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    if header_len == 0 || header_len > MAX_HEADER_BYTES {
        return Err(CodecError::BadHeaderLen);
    }
    let end = 4usize
        .checked_add(header_len)
        .ok_or(CodecError::BadHeaderLen)?;
    if end > bytes.len() {
        return Err(CodecError::TooShort);
    }
    let header: Value =
        serde_json::from_slice(&bytes[4..end]).map_err(|_| CodecError::BadHeaderJson)?;
    if !header.is_object() {
        return Err(CodecError::BadHeaderJson);
    }
    Ok((header, &bytes[end..]))
}

/// Parses a client binary frame into a typed [`ClientMsg`], enforcing payload size limits
/// before copying the payload into an owned buffer.
pub fn decode_client_bounded(
    bytes: &[u8],
    max_normal_bytes: usize,
    max_snapshot_bytes: usize,
) -> Result<ClientMsg, CodecError> {
    if bytes.len() < 4 {
        return Err(CodecError::TooShort);
    }
    let header_len = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    if header_len == 0 || header_len > MAX_HEADER_BYTES {
        return Err(CodecError::BadHeaderLen);
    }
    let end = 4usize
        .checked_add(header_len)
        .ok_or(CodecError::BadHeaderLen)?;
    if end > bytes.len() {
        return Err(CodecError::TooShort);
    }
    let hdr: RawClientHeader =
        serde_json::from_slice(&bytes[4..end]).map_err(|_| CodecError::BadHeaderJson)?;
    let payload = &bytes[end..];
    let limit = if hdr.t == "snapshot" {
        max_snapshot_bytes
    } else {
        max_normal_bytes
    };
    if payload.len() > limit {
        return Err(CodecError::PayloadTooLarge);
    }
    match hdr.t.as_str() {
        "hello" => {
            if !payload.is_empty() {
                return Err(CodecError::UnexpectedPayload);
            }
            let Some(peer_id) = hdr.peer_id else {
                return Err(CodecError::BadMessage);
            };
            if !valid_peer_id(&peer_id) {
                return Err(CodecError::BadMessage);
            }
            Ok(ClientMsg::Hello {
                peer_id,
                resume_token: hdr.resume_token,
                last_seq: hdr.last_seq.unwrap_or(0),
            })
        }
        "op" => {
            if payload.is_empty() {
                return Err(CodecError::MissingPayload);
            }
            Ok(ClientMsg::Op {
                client_seq: hdr.client_seq,
                payload: payload.to_vec(),
            })
        }
        "ephemeral" => {
            if payload.is_empty() {
                return Err(CodecError::MissingPayload);
            }
            Ok(ClientMsg::Ephemeral {
                payload: payload.to_vec(),
            })
        }
        "seen" => {
            if !payload.is_empty() {
                return Err(CodecError::UnexpectedPayload);
            }
            let seq = hdr.seq.ok_or(CodecError::BadMessage)?;
            Ok(ClientMsg::Seen { seq })
        }
        "snapshot" => {
            if payload.is_empty() {
                return Err(CodecError::MissingPayload);
            }
            let seq = hdr.seq.ok_or(CodecError::BadMessage)?;
            Ok(ClientMsg::Snapshot {
                seq,
                payload: payload.to_vec(),
            })
        }
        "bye" => {
            if !payload.is_empty() {
                return Err(CodecError::UnexpectedPayload);
            }
            Ok(ClientMsg::Bye)
        }
        _ => Err(CodecError::BadMessage),
    }
}

/// Parses a client binary frame into a typed [`ClientMsg`].
pub fn decode_client(bytes: &[u8]) -> Result<ClientMsg, CodecError> {
    decode_client_bounded(bytes, usize::MAX, usize::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn round_trip_all_client_messages() {
        let hello = encode_frame(
            &json!({"t": "hello", "peer_id": "site_1", "resume_token": "tok", "last_seq": 42}),
            &[],
        )
        .unwrap();
        assert_eq!(
            decode_client(&hello).unwrap(),
            ClientMsg::Hello {
                peer_id: "site_1".into(),
                resume_token: Some("tok".into()),
                last_seq: 42,
            }
        );

        let op = encode_frame(&json!({"t": "op", "client_seq": 7}), b"sealed-op").unwrap();
        assert_eq!(
            decode_client(&op).unwrap(),
            ClientMsg::Op {
                client_seq: Some(7),
                payload: b"sealed-op".to_vec(),
            }
        );

        let eph = encode_frame(&json!({"t": "ephemeral"}), b"wet").unwrap();
        assert_eq!(
            decode_client(&eph).unwrap(),
            ClientMsg::Ephemeral {
                payload: b"wet".to_vec(),
            }
        );

        let seen = encode_frame(&json!({"t": "seen", "seq": 19}), &[]).unwrap();
        assert_eq!(decode_client(&seen).unwrap(), ClientMsg::Seen { seq: 19 });

        let snap = encode_frame(&json!({"t": "snapshot", "seq": 19}), b"snap-bytes").unwrap();
        assert_eq!(
            decode_client(&snap).unwrap(),
            ClientMsg::Snapshot {
                seq: 19,
                payload: b"snap-bytes".to_vec(),
            }
        );

        let bye = encode_frame(&json!({"t": "bye"}), &[]).unwrap();
        assert_eq!(decode_client(&bye).unwrap(), ClientMsg::Bye);
    }

    #[test]
    fn rejects_malformed_frames() {
        assert_eq!(decode_client(&[]), Err(CodecError::TooShort));
        assert_eq!(decode_client(&[0, 0, 1]), Err(CodecError::TooShort));
        assert_eq!(decode_client(&[0, 0, 0, 0]), Err(CodecError::BadHeaderLen));
        let over = (MAX_HEADER_BYTES as u32 + 1).to_be_bytes();
        assert_eq!(
            decode_client(&[over[0], over[1], over[2], over[3], b'{', b'}']),
            Err(CodecError::BadHeaderLen)
        );
        assert_eq!(
            decode_client(&[0, 0, 0, 10, b'{', b'}']),
            Err(CodecError::TooShort)
        );
        assert_eq!(
            decode_client(&[0, 0, 0, 2, 0xff, 0xfe]),
            Err(CodecError::BadHeaderJson)
        );
        assert_eq!(
            decode_client(&[0, 0, 0, 2, b'[', b']']),
            Err(CodecError::BadHeaderJson)
        );
        let empty_op = encode_frame(&json!({"t": "op"}), &[]).unwrap();
        assert_eq!(decode_client(&empty_op), Err(CodecError::MissingPayload));
        let bad_peer = encode_frame(&json!({"t": "hello", "peer_id": "bad space"}), &[]).unwrap();
        assert_eq!(decode_client(&bad_peer), Err(CodecError::BadMessage));
        let extra_payload = encode_frame(&json!({"t": "seen", "seq": 1}), b"x").unwrap();
        assert_eq!(
            decode_client(&extra_payload),
            Err(CodecError::UnexpectedPayload)
        );
    }

    #[test]
    fn decode_client_bounded_enforces_payload_limits() {
        let max_normal = 8;
        let max_snapshot = 16;

        let op_over = encode_frame(&json!({"t": "op", "client_seq": 1}), &[1u8; 9]).unwrap();
        assert_eq!(
            decode_client_bounded(&op_over, max_normal, max_snapshot),
            Err(CodecError::PayloadTooLarge)
        );

        let eph_over = encode_frame(&json!({"t": "ephemeral"}), &[2u8; 9]).unwrap();
        assert_eq!(
            decode_client_bounded(&eph_over, max_normal, max_snapshot),
            Err(CodecError::PayloadTooLarge)
        );

        let snap_mid = encode_frame(&json!({"t": "snapshot", "seq": 5}), &[3u8; 12]).unwrap();
        assert_eq!(
            decode_client_bounded(&snap_mid, max_normal, max_snapshot).unwrap(),
            ClientMsg::Snapshot {
                seq: 5,
                payload: vec![3u8; 12],
            }
        );

        let snap_over = encode_frame(&json!({"t": "snapshot", "seq": 6}), &[4u8; 17]).unwrap();
        assert_eq!(
            decode_client_bounded(&snap_over, max_normal, max_snapshot),
            Err(CodecError::PayloadTooLarge)
        );
    }
}
