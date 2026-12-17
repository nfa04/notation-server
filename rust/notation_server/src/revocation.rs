//! Tells open WebSockets that their account was disabled or deleted, that their device was
//! revoked, or that the share they came through was removed or made read-only, so they close at
//! once instead of at the next connect.
//!
//! One broadcast channel carries the events (they are rare). Every open socket holds a [`Watch`]
//! and waits on [`Watch::fired`] next to its other work. A socket that falls behind the channel
//! cannot know whether an event for it was lost, so it counts as revoked: the client reconnects
//! and is checked against the database again.

use tokio::sync::broadcast;
use uuid::Uuid;

use crate::ids::{AccountId, DeviceId};

const CAPACITY: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Revoked {
    /// Every device of the account (disabled or deleted).
    Account(Uuid),
    /// One device (logout, revoke).
    Device(Uuid),
    /// One share (removed, left, or no longer writable).
    Share(Uuid),
}

/// The sender side, kept in the application state.
pub struct Revocations {
    tx: broadcast::Sender<Revoked>,
}

impl Default for Revocations {
    fn default() -> Self {
        Self::new()
    }
}

impl Revocations {
    pub fn new() -> Self {
        Self {
            tx: broadcast::channel(CAPACITY).0,
        }
    }

    /// A watch for a socket of `device` of `account`.
    pub fn watch(&self, account: AccountId, device: DeviceId) -> Watch {
        Watch {
            rx: self.tx.subscribe(),
            account: account.as_uuid(),
            device: device.as_uuid(),
            share: None,
        }
    }

    /// Closes every socket of the account. Call after the change is committed.
    pub fn account(&self, account: Uuid) {
        // No receiver just means no open socket.
        let _ = self.tx.send(Revoked::Account(account));
    }

    /// Closes the sockets of one device. Call after the change is committed.
    pub fn device(&self, device: Uuid) {
        let _ = self.tx.send(Revoked::Device(device));
    }

    /// Closes the sockets opened through one share. Call after the change is committed.
    pub fn share(&self, share: Uuid) {
        let _ = self.tx.send(Revoked::Share(share));
    }
}

/// What one open socket waits on.
pub struct Watch {
    rx: broadcast::Receiver<Revoked>,
    account: Uuid,
    device: Uuid,
    /// For a socket opened through a share: the share and the owner's account.
    share: Option<(Uuid, Uuid)>,
}

impl Watch {
    /// Also fires when `share` ends or stops being writable, or when its owner's account is
    /// disabled or deleted. Take the watch before the share is checked, so that a change committed
    /// between the check and the upgrade still reaches the socket.
    pub fn through_share(mut self, share: Uuid, owner: AccountId) -> Self {
        self.share = Some((share, owner.as_uuid()));
        self
    }

    /// Completes when this socket's account, device or share was revoked (or events were
    /// missed). Never completes otherwise. Safe to use in `select!`: it loses nothing when it is
    /// dropped.
    pub async fn fired(&mut self) {
        loop {
            match self.rx.recv().await {
                Ok(Revoked::Account(a)) if a == self.account => return,
                Ok(Revoked::Device(d)) if d == self.device => return,
                Ok(Revoked::Share(s)) if self.share.is_some_and(|(id, _)| id == s) => return,
                Ok(Revoked::Account(a)) if self.share.is_some_and(|(_, owner)| owner == a) => {
                    return;
                }
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(_)) => return,
                Err(broadcast::error::RecvError::Closed) => {
                    std::future::pending::<()>().await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::timeout;

    use super::*;

    fn ids() -> (AccountId, DeviceId) {
        (AccountId::new(), DeviceId::new())
    }

    async fn fires(w: &mut Watch) -> bool {
        timeout(Duration::from_millis(100), w.fired()).await.is_ok()
    }

    #[tokio::test]
    async fn an_account_event_reaches_all_its_devices_and_no_other_account() {
        let r = Revocations::new();
        let (a, d1) = ids();
        let d2 = DeviceId::new();
        let (other, od) = ids();
        let (mut w1, mut w2, mut wo) = (r.watch(a, d1), r.watch(a, d2), r.watch(other, od));
        r.account(a.as_uuid());
        assert!(fires(&mut w1).await);
        assert!(fires(&mut w2).await);
        assert!(!fires(&mut wo).await);
    }

    #[tokio::test]
    async fn a_device_event_reaches_only_that_device() {
        let r = Revocations::new();
        let (a, d1) = ids();
        let d2 = DeviceId::new();
        let (mut w1, mut w2) = (r.watch(a, d1), r.watch(a, d2));
        r.device(d1.as_uuid());
        assert!(fires(&mut w1).await);
        assert!(!fires(&mut w2).await);
    }

    #[tokio::test]
    async fn a_share_event_reaches_only_sockets_of_that_share() {
        let r = Revocations::new();
        let (a, d) = ids();
        let owner = AccountId::new();
        let (share, other) = (Uuid::new_v4(), Uuid::new_v4());
        let mut through = r.watch(a, d).through_share(share, owner);
        let mut through_other = r.watch(a, d).through_share(other, owner);
        let mut own = r.watch(a, d);
        r.share(share);
        assert!(fires(&mut through).await);
        assert!(!fires(&mut through_other).await);
        assert!(!fires(&mut own).await);
    }

    #[tokio::test]
    async fn the_owner_account_event_reaches_sockets_through_its_shares() {
        let r = Revocations::new();
        let (a, d) = ids();
        let owner = AccountId::new();
        let mut through = r.watch(a, d).through_share(Uuid::new_v4(), owner);
        let mut own = r.watch(a, d);
        r.account(owner.as_uuid());
        assert!(fires(&mut through).await);
        assert!(!fires(&mut own).await);
    }

    #[tokio::test]
    async fn a_watch_that_fell_behind_counts_as_revoked() {
        let r = Revocations::new();
        let (a, d) = ids();
        let mut w = r.watch(a, d);
        for _ in 0..(CAPACITY + 10) {
            r.device(Uuid::new_v4());
        }
        assert!(fires(&mut w).await);
    }

    #[tokio::test]
    async fn events_before_the_watch_do_not_count() {
        let r = Revocations::new();
        let (a, d) = ids();
        r.account(a.as_uuid());
        let mut w = r.watch(a, d);
        assert!(!fires(&mut w).await);
    }
}
