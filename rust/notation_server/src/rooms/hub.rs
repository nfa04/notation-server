//! The rooms in memory. A room exists only while somebody is in it (or on the way in); the last
//! one to leave takes it away. Every peer has a bounded queue: a peer that does not keep up is
//! told to go (it is never waited for), so one slow device cannot hold the others back.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::ids::AccountId;
use crate::revocation::Watch;

/// What the others of a `/sync` room are told when a proven device's connection closes.
pub const LEFT: &str = r#"{"s":"left"}"#;

/// The room has no place left.
#[derive(Debug, PartialEq, Eq)]
pub struct Full;

struct Peer {
    id: u64,
    tx: mpsc::Sender<Arc<str>>,
    kick: CancellationToken,
}

#[derive(Default)]
struct Room {
    peers: Vec<Peer>,
    /// `/sync` devices that have a place in the antechamber (not heard, not hearing).
    waiting: usize,
}

impl Room {
    fn is_empty(&self) -> bool {
        self.peers.is_empty() && self.waiting == 0
    }

    /// Hands `text` to the peers other than `except`; one whose queue is full is told to go.
    fn deliver(&self, except: Option<u64>, text: &Arc<str>) {
        for peer in &self.peers {
            if Some(peer.id) == except {
                continue;
            }
            let sent = peer.tx.try_send(Arc::clone(text));
            if let Err(mpsc::error::TrySendError::Full(_)) = sent {
                peer.kick.cancel();
            }
        }
    }
}

/// A set of rooms with one rule set. `/live` and `/sync` use one each.
pub struct Hub {
    rooms: Mutex<HashMap<String, Room>>,
    next_id: AtomicU64,
    max_peers: usize,
    max_waiting: usize,
    queue: usize,
    /// Tell the others when a peer leaves (`/sync` rooms do, `/live` rooms do not).
    announce_left: bool,
}

impl Hub {
    pub fn new(
        max_peers: usize,
        max_waiting: usize,
        queue: usize,
        announce_left: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            rooms: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            max_peers,
            max_waiting,
            queue: queue.max(1),
            announce_left,
        })
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Room>> {
        self.rooms.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The number of rooms that exist right now (a room with nobody in it does not).
    pub fn room_count(&self) -> usize {
        self.lock().len()
    }

    /// The number of peers (proven devices) in `room`.
    pub fn peer_count(&self, room: &str) -> usize {
        self.lock().get(room).map_or(0, |r| r.peers.len())
    }

    /// Takes a place in `room` at once (the `/live` way).
    pub fn join(self: &Arc<Self>, room: &str) -> Result<Member, Full> {
        let mut rooms = self.lock();
        let entry = rooms.entry(room.to_owned()).or_default();
        if entry.peers.len() >= self.max_peers {
            let gone = entry.is_empty();
            if gone {
                rooms.remove(room);
            }
            return Err(Full);
        }
        Ok(self.add_peer(entry, room))
    }

    /// Takes a place in the antechamber of `room` (the `/sync` way): the device is not heard and
    /// does not hear until [`Waiting::admit`].
    pub fn wait(self: &Arc<Self>, room: &str) -> Result<Waiting, Full> {
        let mut rooms = self.lock();
        let entry = rooms.entry(room.to_owned()).or_default();
        if entry.waiting >= self.max_waiting {
            return Err(Full);
        }
        entry.waiting += 1;
        Ok(Waiting {
            hub: Arc::clone(self),
            room: room.to_owned(),
            released: false,
        })
    }

    fn add_peer(self: &Arc<Self>, room: &mut Room, name: &str) -> Member {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(self.queue);
        let kick = CancellationToken::new();
        room.peers.push(Peer {
            id,
            tx,
            kick: kick.clone(),
        });
        Member {
            hub: Arc::clone(self),
            room: name.to_owned(),
            id,
            rx,
            kick,
        }
    }

    fn remove(&self, room: &str, id: u64) {
        let mut rooms = self.lock();
        let Some(entry) = rooms.get_mut(room) else {
            return;
        };
        let before = entry.peers.len();
        entry.peers.retain(|p| p.id != id);
        if self.announce_left && entry.peers.len() != before {
            entry.deliver(None, &Arc::from(LEFT));
        }
        if entry.is_empty() {
            rooms.remove(room);
        }
    }
}

/// A place in the antechamber of a `/sync` room. Dropping it gives the place back.
pub struct Waiting {
    hub: Arc<Hub>,
    room: String,
    released: bool,
}

impl Waiting {
    /// The device proved itself: it takes a place in the room (the 9th gets [`Full`]).
    pub fn admit(mut self) -> Result<Member, Full> {
        self.released = true;
        let mut rooms = self.hub.lock();
        let Some(entry) = rooms.get_mut(&self.room) else {
            return Err(Full);
        };
        entry.waiting = entry.waiting.saturating_sub(1);
        if entry.peers.len() >= self.hub.max_peers {
            if entry.is_empty() {
                rooms.remove(&self.room);
            }
            return Err(Full);
        }
        Ok(self.hub.add_peer(entry, &self.room))
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        let mut rooms = self.hub.lock();
        if let Some(entry) = rooms.get_mut(&self.room) {
            entry.waiting = entry.waiting.saturating_sub(1);
            if entry.is_empty() {
                rooms.remove(&self.room);
            }
        }
    }
}

/// A device that is in a room. Dropping it takes it out (and the room with it if it was the last).
pub struct Member {
    hub: Arc<Hub>,
    room: String,
    id: u64,
    rx: mpsc::Receiver<Arc<str>>,
    kick: CancellationToken,
}

impl Member {
    /// Sends `text` to every other device of the room; never to this one, never waits.
    pub fn relay(&self, text: &str) {
        let rooms = self.hub.lock();
        if let Some(room) = rooms.get(&self.room) {
            room.deliver(Some(self.id), &Arc::from(text));
        }
    }

    /// The next frame for this device (None: the room is gone).
    pub async fn next(&mut self) -> Option<Arc<str>> {
        self.rx.recv().await
    }

    /// Resolves when this device fell too far behind and has to go.
    pub fn kicked(&self) -> CancellationToken {
        self.kick.clone()
    }
}

impl Drop for Member {
    fn drop(&mut self) {
        self.hub.remove(&self.room, self.id);
    }
}

/// How many sockets each account has open (all rooms together).
pub struct AccountSockets {
    cap: usize,
    open: Mutex<HashMap<Uuid, usize>>,
}

impl AccountSockets {
    pub fn new(cap: usize) -> Arc<Self> {
        Arc::new(Self {
            cap,
            open: Mutex::new(HashMap::new()),
        })
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<Uuid, usize>> {
        self.open.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A permit for one more socket of `account`, or [`Full`] at the cap.
    pub fn acquire(self: &Arc<Self>, account: AccountId) -> Result<SocketPermit, Full> {
        let mut open = self.lock();
        let n = open.entry(account.as_uuid()).or_insert(0);
        if *n >= self.cap {
            return Err(Full);
        }
        *n += 1;
        Ok(SocketPermit {
            sockets: Arc::clone(self),
            account: account.as_uuid(),
            watch: None,
        })
    }

    pub fn count(&self, account: AccountId) -> usize {
        self.lock().get(&account.as_uuid()).copied().unwrap_or(0)
    }
}

/// One open socket of an account; dropping it frees the place.
pub struct SocketPermit {
    sockets: Arc<AccountSockets>,
    account: Uuid,
    watch: Option<Watch>,
}

impl SocketPermit {
    /// The same permit that also notices when its account or device is revoked.
    pub fn watching(mut self, watch: Watch) -> Self {
        self.watch = Some(watch);
        self
    }

    /// Completes when the account was disabled or deleted or the device was revoked; never for a
    /// permit without a watch.
    pub async fn revoked(&mut self) {
        match self.watch.as_mut() {
            Some(w) => w.fired().await,
            None => std::future::pending().await,
        }
    }
}

impl Drop for SocketPermit {
    fn drop(&mut self) {
        let mut open = self.sockets.lock();
        if let Some(n) = open.get_mut(&self.account) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                open.remove(&self.account);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn live() -> Arc<Hub> {
        Hub::new(8, 16, 4, false)
    }

    fn sync() -> Arc<Hub> {
        Hub::new(8, 16, 4, true)
    }

    #[tokio::test]
    async fn relays_to_the_others_but_not_the_sender() {
        let hub = live();
        let mut a = hub.join("r").unwrap();
        let mut b = hub.join("r").unwrap();
        let mut c = hub.join("r").unwrap();
        a.relay("hello");
        assert_eq!(&*b.next().await.unwrap(), "hello");
        assert_eq!(&*c.next().await.unwrap(), "hello");
        b.relay("back");
        assert_eq!(&*a.next().await.unwrap(), "back");
        assert_eq!(&*c.next().await.unwrap(), "back");
        // nothing came back to the senders
        assert!(a.rx.try_recv().is_err());
        assert!(b.rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn rooms_are_separate() {
        let hub = live();
        let a = hub.join("one").unwrap();
        let mut b = hub.join("two").unwrap();
        a.relay("x");
        assert!(b.rx.try_recv().is_err());
    }

    #[test]
    fn the_ninth_is_refused_and_a_place_frees_up() {
        let hub = live();
        let mut held: Vec<Member> = (0..8).map(|_| hub.join("r").unwrap()).collect();
        assert_eq!(hub.join("r").err(), Some(Full));
        assert_eq!(hub.peer_count("r"), 8);
        held.pop();
        assert!(hub.join("r").is_ok());
    }

    #[test]
    fn a_room_disappears_with_its_last_peer() {
        let hub = live();
        assert_eq!(hub.room_count(), 0);
        let a = hub.join("r").unwrap();
        let b = hub.join("r").unwrap();
        assert_eq!(hub.room_count(), 1);
        drop(a);
        assert_eq!(hub.room_count(), 1);
        drop(b);
        assert_eq!(hub.room_count(), 0);
        // a refused join leaves nothing behind either
        let full = Hub::new(0, 0, 1, false);
        assert!(full.join("r").is_err());
        assert_eq!(full.room_count(), 0);
    }

    #[test]
    fn a_slow_peer_is_kicked_and_the_others_are_not_held_up() {
        let hub = live();
        let a = hub.join("r").unwrap();
        let mut slow = hub.join("r").unwrap();
        let mut fast = hub.join("r").unwrap();
        let kick = slow.kicked();
        for i in 0..4 {
            a.relay(&format!("m{i}"));
            assert!(fast.rx.try_recv().is_ok());
        }
        assert!(!kick.is_cancelled());
        a.relay("one too many");
        assert!(kick.is_cancelled());
        assert!(!fast.kicked().is_cancelled());
        assert_eq!(&*fast.rx.try_recv().unwrap(), "one too many");
        assert!(slow.rx.try_recv().is_ok());
    }

    #[test]
    fn waiting_devices_neither_hear_nor_count() {
        let hub = sync();
        let a = hub.wait("r").unwrap();
        assert_eq!(hub.peer_count("r"), 0);
        assert_eq!(hub.room_count(), 1);
        drop(a);
        assert_eq!(hub.room_count(), 0, "the antechamber alone keeps nothing");
    }

    #[test]
    fn sixteen_may_wait_the_seventeenth_may_not() {
        let hub = sync();
        let mut held: Vec<Waiting> = (0..16).map(|_| hub.wait("r").unwrap()).collect();
        assert_eq!(hub.wait("r").err(), Some(Full));
        held.pop();
        assert!(hub.wait("r").is_ok());
    }

    #[tokio::test]
    async fn admitted_devices_hear_each_other_and_the_ninth_is_full() {
        let hub = sync();
        let mut members = Vec::new();
        for _ in 0..8 {
            members.push(hub.wait("r").unwrap().admit().unwrap());
        }
        let ninth = hub.wait("r").unwrap();
        assert_eq!(ninth.admit().err(), Some(Full));
        assert_eq!(hub.peer_count("r"), 8);
        members[0].relay("hi");
        for m in &mut members[1..] {
            assert_eq!(&*m.next().await.unwrap(), "hi");
        }
        // the refused one gave its waiting place back
        drop(members);
        assert_eq!(hub.room_count(), 0);
    }

    #[tokio::test]
    async fn leaving_tells_the_others_in_sync_rooms_only() {
        let hub = sync();
        let a = hub.wait("r").unwrap().admit().unwrap();
        let mut b = hub.wait("r").unwrap().admit().unwrap();
        drop(a);
        assert_eq!(&*b.next().await.unwrap(), LEFT);
        let hub = live();
        let a = hub.join("r").unwrap();
        let mut b = hub.join("r").unwrap();
        drop(a);
        assert!(b.rx.try_recv().is_err());
    }

    #[test]
    fn a_device_that_leaves_while_waiting_says_nothing() {
        let hub = sync();
        let mut b = hub.wait("r").unwrap().admit().unwrap();
        drop(hub.wait("r").unwrap());
        assert!(b.rx.try_recv().is_err());
    }

    #[test]
    fn socket_cap_per_account() {
        let sockets = AccountSockets::new(2);
        let me = AccountId::new();
        let other = AccountId::new();
        let a = sockets.acquire(me).unwrap();
        let b = sockets.acquire(me).unwrap();
        assert!(sockets.acquire(me).is_err());
        assert!(
            sockets.acquire(other).is_ok(),
            "another account is not affected"
        );
        drop(a);
        assert_eq!(sockets.count(me), 1);
        assert!(sockets.acquire(me).is_ok());
        drop(b);
        assert_eq!(sockets.count(me), 0);
    }
}
