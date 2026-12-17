//! The framed protocol of the host worker (`docs/server/worker-protocol.md`).
//!
//! ```text
//! frame   = length payload          length = u32 big endian
//! payload = header_length header body    header_length = u32 big endian, header = JSON (<= 16 KiB)
//! ```

use serde_json::{Map, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// The protocol version this server speaks.
pub const PROTOCOL_VERSION: u64 = 1;
/// The largest header the worker accepts or sends.
pub const MAX_HEADER_BYTES: usize = 16 * 1024;
/// The largest frame accepted from the worker (the worker's own default cap for what it reads).
pub const DEFAULT_MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// One message: a JSON header (with `v` and `t`) and a binary body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub header: Map<String, Value>,
    pub body: Vec<u8>,
}

impl Message {
    pub fn new(kind: &str, fields: Value, body: Vec<u8>) -> Self {
        let mut header = match fields {
            Value::Object(m) => m,
            _ => Map::new(),
        };
        header.insert("v".into(), Value::from(PROTOCOL_VERSION));
        header.insert("t".into(), Value::from(kind));
        Self { header, body }
    }

    /// The message type (`t`); the codec guarantees it is there on what it reads.
    pub fn kind(&self) -> &str {
        self.str("t").unwrap_or("")
    }

    pub fn str(&self, key: &str) -> Option<&str> {
        self.header.get(key).and_then(Value::as_str)
    }

    pub fn number(&self, key: &str) -> Option<u64> {
        self.header.get(key).and_then(Value::as_u64)
    }
}

/// Why a frame was thrown away (the stream goes on with the next one).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dropped {
    TooLarge,
    Malformed,
}

/// What reading one frame gives.
#[derive(Debug, PartialEq, Eq)]
pub enum Read {
    Message(Message),
    Dropped(Dropped),
    /// The stream ended between frames.
    End,
}

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("the header is larger than {MAX_HEADER_BYTES} bytes")]
    HeaderTooLarge,
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

/// Writes one message as a frame.
pub fn encode(msg: &Message) -> Result<Vec<u8>, CodecError> {
    let header = serde_json::to_vec(&msg.header).map_err(|_| CodecError::HeaderTooLarge)?;
    if header.len() > MAX_HEADER_BYTES {
        return Err(CodecError::HeaderTooLarge);
    }
    let payload = 4 + header.len() + msg.body.len();
    let too_big = || std::io::Error::other("frame too large");
    let total = u32::try_from(payload).map_err(|_| too_big())?;
    let header_len = u32::try_from(header.len()).map_err(|_| too_big())?;
    let mut out = Vec::with_capacity(4 + payload);
    out.extend_from_slice(&total.to_be_bytes());
    out.extend_from_slice(&header_len.to_be_bytes());
    out.extend_from_slice(&header);
    out.extend_from_slice(&msg.body);
    Ok(out)
}

pub async fn write_message<W: AsyncWrite + Unpin>(
    w: &mut W,
    msg: &Message,
) -> Result<(), CodecError> {
    let bytes = encode(msg)?;
    w.write_all(&bytes).await?;
    w.flush().await?;
    Ok(())
}

/// Reads the next frame. A frame over `max_frame` is read and thrown away without being kept; one
/// that is not a message (short, header not JSON, no `t`, wrong `v`) is [`Dropped::Malformed`].
/// An error means the stream is broken (cut off inside a frame, or an io error).
pub async fn read_message<R: AsyncRead + Unpin>(
    r: &mut R,
    max_frame: usize,
) -> Result<Read, CodecError> {
    let mut len = [0u8; 4];
    let mut got = 0;
    while got < 4 {
        let n = r.read(&mut len[got..]).await?;
        if n == 0 {
            if got == 0 {
                return Ok(Read::End);
            }
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
        }
        got += n;
    }
    let total = u64::from(u32::from_be_bytes(len));
    if total > max_frame as u64 {
        let skipped = tokio::io::copy(&mut r.take(total), &mut tokio::io::sink()).await?;
        if skipped < total {
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
        }
        return Ok(Read::Dropped(Dropped::TooLarge));
    }
    let mut payload = vec![0u8; total as usize];
    r.read_exact(&mut payload).await?;
    Ok(match parse_payload(&payload) {
        Some(m) => Read::Message(m),
        None => Read::Dropped(Dropped::Malformed),
    })
}

/// Parses the payload portion of one host-worker frame (`header_len || header || body`).
pub fn parse_payload(payload: &[u8]) -> Option<Message> {
    let (len, rest) = payload.split_first_chunk::<4>()?;
    let header_len = u32::from_be_bytes(*len) as usize;
    if header_len > MAX_HEADER_BYTES || header_len > rest.len() {
        return None;
    }
    let (header, body) = rest.split_at(header_len);
    let Value::Object(header) = serde_json::from_slice(header).ok()? else {
        return None;
    };
    header.get("t")?.as_str()?;
    if header.get("v")?.as_u64()? != PROTOCOL_VERSION {
        return None;
    }
    Some(Message {
        header,
        body: body.to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    async fn roundtrip(msg: &Message) -> Read {
        let bytes = encode(msg).unwrap();
        read_message(&mut bytes.as_slice(), 1 << 20).await.unwrap()
    }

    #[tokio::test]
    async fn a_message_survives_the_wire() {
        let m = Message::new("frame", json!({"room": "r", "peer": "p"}), vec![1, 2, 3]);
        assert_eq!(roundtrip(&m).await, Read::Message(m.clone()));
        let empty = Message::new("save", json!({"room": "r"}), Vec::new());
        assert_eq!(roundtrip(&empty).await, Read::Message(empty));
    }

    #[test]
    fn the_layout_is_length_headerlength_header_body() {
        let m = Message::new("x", json!({}), vec![9, 9]);
        let b = encode(&m).unwrap();
        let header = serde_json::to_vec(&m.header).unwrap();
        let total = u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize;
        assert_eq!(total, b.len() - 4);
        assert_eq!(&b[4..8], &(header.len() as u32).to_be_bytes());
        assert_eq!(&b[8..8 + header.len()], header.as_slice());
        assert_eq!(&b[b.len() - 2..], &[9, 9]);
    }

    #[tokio::test]
    async fn frames_follow_each_other_and_the_end_is_clean() {
        let a = Message::new("a", json!({}), vec![1]);
        let b = Message::new("b", json!({}), vec![]);
        let mut wire = encode(&a).unwrap();
        wire.extend(encode(&b).unwrap());
        let mut r = wire.as_slice();
        assert_eq!(read_message(&mut r, 1024).await.unwrap(), Read::Message(a));
        assert_eq!(read_message(&mut r, 1024).await.unwrap(), Read::Message(b));
        assert_eq!(read_message(&mut r, 1024).await.unwrap(), Read::End);
    }

    #[tokio::test]
    async fn an_oversize_frame_is_skipped_and_the_next_one_read() {
        let big = Message::new("frame", json!({}), vec![0; 5000]);
        let ok = Message::new("save", json!({}), vec![]);
        let mut wire = encode(&big).unwrap();
        wire.extend(encode(&ok).unwrap());
        let mut r = wire.as_slice();
        assert_eq!(
            read_message(&mut r, 1000).await.unwrap(),
            Read::Dropped(Dropped::TooLarge)
        );
        assert_eq!(read_message(&mut r, 1000).await.unwrap(), Read::Message(ok));
    }

    fn raw(payload: &[u8]) -> Vec<u8> {
        let mut out = (payload.len() as u32).to_be_bytes().to_vec();
        out.extend_from_slice(payload);
        out
    }

    fn with_header(header: &[u8]) -> Vec<u8> {
        let mut p = (header.len() as u32).to_be_bytes().to_vec();
        p.extend_from_slice(header);
        raw(&p)
    }

    #[tokio::test]
    async fn a_payload_that_is_not_a_message_is_dropped() {
        let cases: Vec<Vec<u8>> = vec![
            raw(&[0, 0]),                       // shorter than the header length
            raw(&[0, 0, 0, 99, 1]),             // header longer than the payload
            with_header(b"not json"),           // header not JSON
            with_header(b"[1,2]"),              // not an object
            with_header(br#"{"v":1}"#),         // no t
            with_header(br#"{"t":"x"}"#),       // no v
            with_header(br#"{"v":2,"t":"x"}"#), // wrong v
            with_header(br#"{"v":1,"t":5}"#),   // t not a string
        ];
        for wire in cases {
            let got = read_message(&mut wire.as_slice(), 1024).await.unwrap();
            assert_eq!(got, Read::Dropped(Dropped::Malformed));
        }
    }

    #[tokio::test]
    async fn a_cut_off_frame_is_an_error() {
        let m = Message::new("frame", json!({}), vec![1; 50]);
        let mut wire = encode(&m).unwrap();
        wire.truncate(wire.len() - 10);
        assert!(read_message(&mut wire.as_slice(), 1024).await.is_err());
        assert!(read_message(&mut [0u8, 0].as_slice(), 1024).await.is_err());
    }

    #[test]
    fn a_header_over_16_kib_is_refused() {
        let m = Message::new("x", json!({"pad": "a".repeat(MAX_HEADER_BYTES)}), vec![]);
        assert!(matches!(encode(&m), Err(CodecError::HeaderTooLarge)));
    }
}
