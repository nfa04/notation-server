//! Device-sync and relay rooms: the server side of the signalling protocol of the app
//! (`tool/signaling/README.md`), for members of this server only.
//!
//! * [`hub`]: the rooms in memory (bounded queues, a room disappears with its last peer) and the
//!   per-account socket cap.
//! * [`proof`]: the Ed25519 proof of `/sync` rooms.
//! * [`ws`]: the WebSocket sessions (limits, ping/pong, the challenge).

pub mod hub;
pub mod proof;
pub mod ws;

use std::sync::Arc;
use std::time::Duration;

use hub::{AccountSockets, Hub};

/// Everything the room endpoints can be tuned with (tests shorten the times).
#[derive(Clone, Debug)]
pub struct Limits {
    /// Devices per `/live` room, and proven devices per `/sync` room.
    pub max_peers: usize,
    /// Devices that are still proving themselves, per `/sync` room.
    pub max_waiting: usize,
    /// Frames each peer may have waiting; a peer that falls further behind is closed.
    pub queue: usize,
    /// Concurrent sockets of one account (all rooms).
    pub max_sockets_per_account: usize,
    /// How long a `/sync` device has to answer the challenge.
    pub auth_timeout: Duration,
    /// A proven `/sync` device that sent no text frame (not even `ping`) for this long is closed.
    pub sync_idle: Duration,
    /// A `/live` device that sent nothing at all for this long is closed.
    pub live_idle: Duration,
    /// How often the server sends a protocol-level ping to find dead connections.
    pub ping_every: Duration,
    /// How long one write to a client may take before the client is taken for stuck.
    pub send_timeout: Duration,
    /// Largest binary frame a device may send into a transparent room.
    pub room_frame_bytes: usize,
    /// Frames a device may send into a transparent room in one second.
    pub room_frames_per_second: u32,
    /// Frames a device of a transparent room may have waiting.
    pub room_queue: usize,
    /// Maximum bytes a device may send into a transparent room in one second.
    pub room_bytes_per_second: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_peers: 8,
            max_waiting: 16,
            queue: 64,
            max_sockets_per_account: 32,
            auth_timeout: Duration::from_secs(8),
            sync_idle: Duration::from_secs(70),
            live_idle: Duration::from_secs(90),
            ping_every: Duration::from_secs(25),
            send_timeout: Duration::from_secs(10),
            room_frame_bytes: 1024 * 1024,
            room_frames_per_second: 200,
            room_queue: 256,
            room_bytes_per_second: 4 * 1024 * 1024,
        }
    }
}

/// The rooms of this process. Nothing here is ever written to disk or logged.
pub struct Rooms {
    pub limits: Limits,
    pub live: Arc<Hub>,
    pub sync: Arc<Hub>,
    pub sockets: Arc<AccountSockets>,
}

impl Rooms {
    pub fn new(limits: Limits) -> Arc<Self> {
        Arc::new(Self {
            live: Hub::new(limits.max_peers, limits.max_waiting, limits.queue, false),
            sync: Hub::new(limits.max_peers, limits.max_waiting, limits.queue, true),
            sockets: AccountSockets::new(limits.max_sockets_per_account),
            limits,
        })
    }
}

/// 32 lowercase hex digits.
pub fn valid_room(name: &str) -> bool {
    name.len() == 32 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_names() {
        assert!(valid_room(&"a0".repeat(16)));
        assert!(!valid_room(&"A0".repeat(16)));
        assert!(!valid_room(&"a0".repeat(15)));
        assert!(!valid_room(&format!("{}g", "a".repeat(31))));
        assert!(!valid_room(""));
    }
}
