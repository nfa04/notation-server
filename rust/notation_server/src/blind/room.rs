//! In-memory + PostgreSQL state for blind-mode live rooms.
//!
//! Each open room is serialized by an async mutex so sequence numbers, op-log persistence,
//! snapshots, op-log pruning, and collection watermarks stay strictly consistent.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::json;
use sqlx::PgPool;
use tokio::fs;
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::codec::encode_frame;
use crate::db::unix_now;
use crate::fsstore::AtomicWriter;
use crate::ids::{AccountId, DeviceId, DeviceToken, StorePath, TokenHash};
use crate::rooms::Limits;

/// Threshold of ops since the last snapshot after which `welcome` asks a client to upload one.
const SNAPSHOT_INTERVAL_OPS: u64 = 50;
const MAX_PENDING_OPS_PER_ROOM: i64 = 1_000;
const MAX_PENDING_OP_BYTES_PER_ROOM: i64 = 16 * 1024 * 1024;
const MAX_CATCHUP_OPS: i64 = 1_000;

fn sqlstate(e: &sqlx::Error) -> Option<String> {
    e.as_database_error()
        .and_then(|d| d.code())
        .map(|c| c.into_owned())
}

async fn account_used_bytes(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account: Uuid,
) -> Result<i64, sqlx::Error> {
    let (used,): (i64,) = sqlx::query_as(
        "SELECT (\
            COALESCE((SELECT SUM(size) FROM files WHERE account_id = $1), 0) \
            + COALESCE((SELECT SUM(snapshot_size) FROM blind_rooms WHERE account_id = $1), 0) \
            + COALESCE((SELECT SUM(octet_length(o.payload)) \
                        FROM blind_room_ops o \
                        JOIN blind_rooms r ON r.id = o.room_id \
                        WHERE r.account_id = $1), 0)\
        )::BIGINT",
    )
    .bind(account)
    .fetch_one(&mut **tx)
    .await?;
    Ok(used)
}

#[derive(Debug)]
pub enum JoinBlindError {
    Full,
    PeerIdInUse,
    QuotaExceeded,
    Internal,
}

struct PeerEntry {
    conn_id: u64,
    peer_id: String,
    caller_account: AccountId,
    caller_device: DeviceId,
    resume_hash: TokenHash,
    tx: mpsc::Sender<Vec<u8>>,
    kick: CancellationToken,
    seen_seq: u64,
}

struct RoomInner {
    active: bool,
    room_id: Option<Uuid>,
    current_seq: u64,
    snapshot_seq: u64,
    last_watermark: u64,
    peers: Vec<PeerEntry>,
    peer_owners: HashMap<String, (AccountId, DeviceId, TokenHash)>,
}

impl RoomInner {
    fn new() -> Self {
        Self {
            active: true,
            room_id: None,
            current_seq: 0,
            snapshot_seq: 0,
            last_watermark: 0,
            peers: Vec::new(),
            peer_owners: HashMap::new(),
        }
    }

    fn peer_ids(&self) -> Vec<&str> {
        self.peers.iter().map(|p| p.peer_id.as_str()).collect()
    }

    fn min_seen(&self) -> u64 {
        self.peers.iter().map(|p| p.seen_seq).min().unwrap_or(0)
    }

    fn deliver_to(&self, target_conn: u64, frame: &[u8]) {
        let Some(p) = self.peers.iter().find(|p| p.conn_id == target_conn) else {
            return;
        };
        if let Err(mpsc::error::TrySendError::Full(_)) = p.tx.try_send(frame.to_vec()) {
            p.kick.cancel();
        }
    }

    fn broadcast(&self, except_conn: Option<u64>, frame: &[u8]) {
        for p in &self.peers {
            if Some(p.conn_id) == except_conn {
                continue;
            }
            if let Err(mpsc::error::TrySendError::Full(_)) = p.tx.try_send(frame.to_vec()) {
                p.kick.cancel();
            }
        }
    }
}

pub struct BlindRoom {
    account: AccountId,
    path: String,
    inner: AsyncMutex<RoomInner>,
}

/// Handle held by a connected peer's WebSocket task.
pub struct BlindPeerSession {
    rooms: Arc<BlindRooms>,
    room: Arc<BlindRoom>,
    conn_id: u64,
    peer_id: String,
    rx: mpsc::Receiver<Vec<u8>>,
    kick: CancellationToken,
    /// Catch-up frames (`snapshot`, `ops`, `welcome`) to flush before reading live `rx`.
    pub initial_frames: Vec<Vec<u8>>,
    left: bool,
}

impl BlindPeerSession {
    pub fn kicked(&self) -> CancellationToken {
        self.kick.clone()
    }

    pub async fn recv(&mut self) -> Option<Vec<u8>> {
        self.rx.recv().await
    }

    pub async fn send_op(&self, client_seq: Option<u64>, payload: Vec<u8>) {
        self.rooms
            .handle_op(&self.room, self.conn_id, &self.peer_id, client_seq, payload)
            .await;
    }

    pub async fn send_ephemeral(&self, payload: Vec<u8>) {
        self.rooms
            .handle_ephemeral(&self.room, self.conn_id, &self.peer_id, &payload)
            .await;
    }

    pub async fn send_seen(&self, seq: u64) {
        self.rooms.handle_seen(&self.room, self.conn_id, seq).await;
    }

    pub async fn send_snapshot(&self, seq: u64, payload: Vec<u8>) {
        self.rooms
            .handle_snapshot(&self.room, self.conn_id, seq, payload)
            .await;
    }

    pub async fn leave(mut self) {
        if !self.left {
            self.left = true;
            self.rooms.leave_room(&self.room, self.conn_id).await;
        }
    }
}

impl Drop for BlindPeerSession {
    fn drop(&mut self) {
        if !self.left {
            self.left = true;
            let rooms = Arc::clone(&self.rooms);
            let room = Arc::clone(&self.room);
            let conn_id = self.conn_id;
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    rooms.leave_room(&room, conn_id).await;
                });
            }
        }
    }
}

/// Registry of active blind-mode rooms backed by PostgreSQL + disk snapshots.
pub struct BlindRooms {
    db: PgPool,
    dir: PathBuf,
    tmp_dir: PathBuf,
    max_file_bytes: u64,
    limits: Limits,
    rooms: Mutex<HashMap<(AccountId, String), Arc<BlindRoom>>>,
    next_conn_id: AtomicU64,
}

impl BlindRooms {
    pub fn new(
        db: PgPool,
        dir: PathBuf,
        tmp_dir: PathBuf,
        max_file_bytes: u64,
        limits: Limits,
    ) -> Arc<Self> {
        Arc::new(Self {
            db,
            dir,
            tmp_dir,
            max_file_bytes,
            limits,
            rooms: Mutex::new(HashMap::new()),
            next_conn_id: AtomicU64::new(1),
        })
    }

    pub fn max_file_bytes(&self) -> u64 {
        self.max_file_bytes
    }

    fn lock_map(&self) -> MutexGuard<'_, HashMap<(AccountId, String), Arc<BlindRoom>>> {
        self.rooms.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn room_count(&self) -> usize {
        self.lock_map().len()
    }

    fn snapshot_path(&self, account: AccountId, room_id: Uuid) -> PathBuf {
        self.dir
            .join(account.to_string())
            .join(format!("{room_id}.snap"))
    }

    /// Tears down all in-memory blind rooms belonging to `account`.
    pub async fn drop_account_rooms(&self, account: AccountId) {
        let rooms: Vec<Arc<BlindRoom>> = {
            let mut map = self.lock_map();
            let keys: Vec<(AccountId, String)> =
                map.keys().filter(|k| k.0 == account).cloned().collect();
            keys.into_iter().filter_map(|k| map.remove(&k)).collect()
        };
        for room in rooms {
            let mut inner = room.inner.lock().await;
            inner.active = false;
            for p in &inner.peers {
                p.kick.cancel();
            }
            inner.peers.clear();
            inner.peer_owners.clear();
        }
    }

    /// Admits a peer after receiving its `hello` frame.
    #[allow(clippy::too_many_arguments)]
    pub async fn join(
        self: &Arc<Self>,
        account: AccountId,
        path: &StorePath,
        caller_account: AccountId,
        caller_device: DeviceId,
        peer_id: String,
        resume_token: Option<String>,
        last_seq: u64,
    ) -> Result<BlindPeerSession, JoinBlindError> {
        let path_str = path.as_str().to_owned();
        loop {
            let room = {
                let mut map = self.lock_map();
                Arc::clone(map.entry((account, path_str.clone())).or_insert_with(|| {
                    Arc::new(BlindRoom {
                        account,
                        path: path_str.clone(),
                        inner: AsyncMutex::new(RoomInner::new()),
                    })
                }))
            };
            let mut inner = room.inner.lock().await;
            if !inner.active {
                continue;
            }
            return self
                .join_locked(
                    &room,
                    &mut inner,
                    caller_account,
                    caller_device,
                    peer_id,
                    resume_token,
                    last_seq,
                )
                .await;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn join_locked(
        self: &Arc<Self>,
        room: &Arc<BlindRoom>,
        inner: &mut RoomInner,
        caller_account: AccountId,
        caller_device: DeviceId,
        peer_id: String,
        resume_token: Option<String>,
        last_seq: u64,
    ) -> Result<BlindPeerSession, JoinBlindError> {
        let already_in = if let Some(existing) = inner.peers.iter().find(|p| p.peer_id == peer_id) {
            let same_device = existing.caller_account == caller_account
                && existing.caller_device == caller_device;
            let valid_resume = resume_token
                .as_deref()
                .and_then(DeviceToken::parse)
                .is_some_and(|t| t.hash() == existing.resume_hash);
            if !(same_device && valid_resume) {
                return Err(JoinBlindError::PeerIdInUse);
            }
            true
        } else {
            if let Some(&(owner_acc, owner_dev, _)) = inner.peer_owners.get(&peer_id)
                && (owner_acc != caller_account || owner_dev != caller_device)
            {
                return Err(JoinBlindError::PeerIdInUse);
            }
            false
        };

        if !already_in && inner.peers.len() >= self.limits.max_peers {
            if inner.peers.is_empty() {
                inner.active = false;
                let mut map = self.lock_map();
                if map
                    .get(&(room.account, room.path.clone()))
                    .is_some_and(|r| Arc::ptr_eq(r, room))
                {
                    map.remove(&(room.account, room.path.clone()));
                }
            }
            return Err(JoinBlindError::Full);
        }

        let room_id = match inner.room_id {
            Some(id) => id,
            None => {
                let new_id = Uuid::new_v4();
                let now = unix_now();
                sqlx::query(
                    "INSERT INTO blind_rooms (id, account_id, path, next_seq, snapshot_seq, snapshot_size, updated_at) \
                     VALUES ($1, $2, $3, 1, 0, 0, $4) \
                     ON CONFLICT (account_id, path) DO NOTHING",
                )
                .bind(new_id)
                .bind(room.account.as_uuid())
                .bind(&room.path)
                .bind(now)
                .execute(&self.db)
                .await
                .map_err(|e| {
                    tracing::error!(sqlstate = ?sqlstate(&e), "blind room insert failed");
                    JoinBlindError::Internal
                })?;

                let row: (Uuid, i64, i64) = sqlx::query_as(
                    "SELECT id, next_seq, snapshot_seq FROM blind_rooms WHERE account_id = $1 AND path = $2",
                )
                .bind(room.account.as_uuid())
                .bind(&room.path)
                .fetch_one(&self.db)
                .await
                .map_err(|e| {
                    tracing::error!(sqlstate = ?sqlstate(&e), "blind room load failed");
                    JoinBlindError::Internal
                })?;

                inner.room_id = Some(row.0);
                inner.current_seq = u64::try_from(row.1.saturating_sub(1)).unwrap_or(0);
                inner.snapshot_seq = u64::try_from(row.2).unwrap_or(0);
                row.0
            }
        };

        let effective_last = if last_seq > inner.current_seq {
            0
        } else {
            last_seq
        };

        let mut initial_frames = Vec::new();
        let need_snapshot_delivery =
            inner.snapshot_seq > 0 && (effective_last == 0 || effective_last < inner.snapshot_seq);
        let ops_after = if need_snapshot_delivery {
            let snap_path = self.snapshot_path(room.account, room_id);
            match fs::read(&snap_path).await {
                Ok(bytes) => {
                    if let Ok(frame) =
                        encode_frame(&json!({"t": "snapshot", "seq": inner.snapshot_seq}), &bytes)
                    {
                        initial_frames.push(frame);
                    }
                    inner.snapshot_seq
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    tracing::warn!(room_id = %room_id, "blind snapshot file missing on disk");
                    0
                }
                Err(e) => {
                    tracing::error!(kind = ?e.kind(), "blind snapshot read failed");
                    return Err(JoinBlindError::Internal);
                }
            }
        } else {
            effective_last
        };

        let ops: Vec<(i64, String, Vec<u8>)> = sqlx::query_as(
            "SELECT seq, sender_id, payload FROM blind_room_ops \
             WHERE room_id = $1 AND seq > $2 ORDER BY seq ASC LIMIT $3",
        )
        .bind(room_id)
        .bind(i64::try_from(ops_after).unwrap_or(i64::MAX))
        .bind(MAX_CATCHUP_OPS)
        .fetch_all(&self.db)
        .await
        .map_err(|e| {
            tracing::error!(sqlstate = ?sqlstate(&e), "blind room ops load failed");
            JoinBlindError::Internal
        })?;

        for (seq, sender_id, payload) in ops {
            let seq_u64 = u64::try_from(seq).unwrap_or(0);
            if let Ok(frame) = encode_frame(
                &json!({"t": "op", "seq": seq_u64, "from": sender_id}),
                &payload,
            ) {
                initial_frames.push(frame);
            }
        }

        let resume_tok = DeviceToken::generate().map_err(|_| JoinBlindError::Internal)?;
        let resume_hash = resume_tok.hash();
        let conn_id = self.next_conn_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(self.limits.room_queue.max(1));
        let kick = CancellationToken::new();

        // Replace any stale connection for the same peer_id cleanly.
        for p in inner.peers.iter().filter(|p| p.peer_id == peer_id) {
            p.kick.cancel();
        }
        inner.peers.retain(|p| p.peer_id != peer_id);
        inner.peer_owners.insert(
            peer_id.clone(),
            (caller_account, caller_device, resume_hash),
        );
        inner.peers.push(PeerEntry {
            conn_id,
            peer_id: peer_id.clone(),
            caller_account,
            caller_device,
            resume_hash,
            tx,
            kick: kick.clone(),
            seen_seq: effective_last,
        });
        inner.last_watermark = inner.min_seen();

        let need_snapshot = (inner.snapshot_seq == 0 && inner.current_seq > 0)
            || inner.current_seq.saturating_sub(inner.snapshot_seq) >= SNAPSHOT_INTERVAL_OPS;
        let peers_list = inner.peer_ids();

        if let Ok(welcome) = encode_frame(
            &json!({
                "t": "welcome",
                "peer_id": peer_id,
                "resume_token": resume_tok.expose(),
                "seq": inner.current_seq,
                "snapshot_seq": inner.snapshot_seq,
                "peers": peers_list,
                "watermark": inner.last_watermark,
                "need_snapshot": need_snapshot,
            }),
            &[],
        ) {
            initial_frames.push(welcome);
        }

        if let Ok(joined) = encode_frame(
            &json!({
                "t": "peer_joined",
                "peer_id": peer_id,
                "peers": peers_list,
            }),
            &[],
        ) {
            inner.broadcast(Some(conn_id), &joined);
        }

        Ok(BlindPeerSession {
            rooms: Arc::clone(self),
            room: Arc::clone(room),
            conn_id,
            peer_id,
            rx,
            kick,
            initial_frames,
            left: false,
        })
    }

    async fn handle_op(
        &self,
        room: &BlindRoom,
        conn_id: u64,
        peer_id: &str,
        client_seq: Option<u64>,
        payload: Vec<u8>,
    ) {
        let mut inner = room.inner.lock().await;
        if !inner.peers.iter().any(|p| p.conn_id == conn_id) {
            return;
        }
        let Some(room_id) = inner.room_id else {
            return;
        };
        let payload_i64 = i64::try_from(payload.len()).unwrap_or(i64::MAX);
        let now = unix_now();
        let Ok(mut tx) = self.db.begin().await else {
            return;
        };
        let Some((quota,)) = sqlx::query_as::<_, (i64,)>(
            "SELECT quota_bytes FROM accounts WHERE id = $1 FOR UPDATE",
        )
        .bind(room.account.as_uuid())
        .fetch_optional(&mut *tx)
        .await
        .ok()
        .flatten() else {
            return;
        };
        let Ok((pending_count, pending_bytes)) = sqlx::query_as::<_, (i64, i64)>(
            "SELECT COUNT(*)::BIGINT, COALESCE(SUM(octet_length(payload)), 0)::BIGINT \
             FROM blind_room_ops WHERE room_id = $1",
        )
        .bind(room_id)
        .fetch_one(&mut *tx)
        .await
        else {
            return;
        };
        if pending_count >= MAX_PENDING_OPS_PER_ROOM
            || pending_bytes.saturating_add(payload_i64) > MAX_PENDING_OP_BYTES_PER_ROOM
        {
            if let Ok(err) = encode_frame(
                &json!({"t": "error", "code": "quota_exceeded", "message": "room op log limit exceeded"}),
                &[],
            ) {
                inner.deliver_to(conn_id, &err);
            }
            return;
        }
        let Ok(used_total) = account_used_bytes(&mut tx, room.account.as_uuid()).await else {
            return;
        };
        if used_total.saturating_add(payload_i64) > quota {
            if let Ok(err) = encode_frame(
                &json!({"t": "error", "code": "quota_exceeded", "message": "account quota exceeded"}),
                &[],
            ) {
                inner.deliver_to(conn_id, &err);
            }
            return;
        }
        let Ok((assigned,)) = sqlx::query_as::<_, (i64,)>(
            "UPDATE blind_rooms SET next_seq = next_seq + 1, updated_at = $2 \
             WHERE id = $1 RETURNING next_seq - 1",
        )
        .bind(room_id)
        .bind(now)
        .fetch_one(&mut *tx)
        .await
        else {
            return;
        };
        if sqlx::query(
            "INSERT INTO blind_room_ops (room_id, seq, sender_id, payload, created_at) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(room_id)
        .bind(assigned)
        .bind(peer_id)
        .bind(&payload)
        .bind(now)
        .execute(&mut *tx)
        .await
        .is_err()
        {
            return;
        }
        if tx.commit().await.is_err() {
            return;
        }
        let seq = u64::try_from(assigned).unwrap_or(0);
        inner.current_seq = inner.current_seq.max(seq);

        if let Ok(ack) = encode_frame(
            &json!({
                "t": "ack",
                "seq": seq,
                "client_seq": client_seq,
            }),
            &[],
        ) {
            inner.deliver_to(conn_id, &ack);
        }
        if let Ok(out) = encode_frame(
            &json!({
                "t": "op",
                "seq": seq,
                "from": peer_id,
            }),
            &payload,
        ) {
            inner.broadcast(Some(conn_id), &out);
        }
    }

    async fn handle_ephemeral(
        &self,
        room: &BlindRoom,
        conn_id: u64,
        peer_id: &str,
        payload: &[u8],
    ) {
        let inner = room.inner.lock().await;
        if !inner.peers.iter().any(|p| p.conn_id == conn_id) {
            return;
        }
        if let Ok(out) = encode_frame(&json!({"t": "ephemeral", "from": peer_id}), payload) {
            inner.broadcast(Some(conn_id), &out);
        }
    }

    async fn handle_seen(&self, room: &BlindRoom, conn_id: u64, seq: u64) {
        let mut inner = room.inner.lock().await;
        let capped = seq.min(inner.current_seq);
        let Some(p) = inner.peers.iter_mut().find(|p| p.conn_id == conn_id) else {
            return;
        };
        if capped > p.seen_seq {
            p.seen_seq = capped;
        }
        let min = inner.min_seen();
        if min > inner.last_watermark {
            inner.last_watermark = min;
            if let Ok(frame) = encode_frame(&json!({"t": "watermark", "seq": min}), &[]) {
                inner.broadcast(None, &frame);
            }
        }
    }

    async fn handle_snapshot(&self, room: &BlindRoom, conn_id: u64, seq: u64, payload: Vec<u8>) {
        let mut inner = room.inner.lock().await;
        if !inner.peers.iter().any(|p| p.conn_id == conn_id) {
            return;
        }
        if payload.len() as u64 > self.max_file_bytes {
            if let Ok(err) = encode_frame(
                &json!({"t": "error", "code": "file_too_large", "message": "snapshot exceeds max_file_bytes"}),
                &[],
            ) {
                inner.deliver_to(conn_id, &err);
            }
            return;
        }
        if seq > inner.current_seq {
            if let Ok(err) = encode_frame(
                &json!({"t": "error", "code": "bad_seq", "message": "snapshot seq exceeds room seq"}),
                &[],
            ) {
                inner.deliver_to(conn_id, &err);
            }
            return;
        }
        if seq <= inner.snapshot_seq {
            if let Ok(ok) =
                encode_frame(&json!({"t": "snapshot_ok", "seq": inner.snapshot_seq}), &[])
            {
                inner.deliver_to(conn_id, &ok);
            }
            return;
        }
        let Some(room_id) = inner.room_id else {
            return;
        };

        let seq_i64 = i64::try_from(seq).unwrap_or(i64::MAX);
        let size_i64 = i64::try_from(payload.len()).unwrap_or(i64::MAX);
        let now = unix_now();
        let Ok(mut tx) = self.db.begin().await else {
            return;
        };
        let Some((quota,)) = sqlx::query_as::<_, (i64,)>(
            "SELECT quota_bytes FROM accounts WHERE id = $1 FOR UPDATE",
        )
        .bind(room.account.as_uuid())
        .fetch_optional(&mut *tx)
        .await
        .ok()
        .flatten() else {
            return;
        };
        let Some((old_snapshot_size,)) = sqlx::query_as::<_, (i64,)>(
            "SELECT snapshot_size FROM blind_rooms WHERE id = $1 FOR UPDATE",
        )
        .bind(room_id)
        .fetch_optional(&mut *tx)
        .await
        .ok()
        .flatten() else {
            return;
        };
        let Ok(used_total) = account_used_bytes(&mut tx, room.account.as_uuid()).await else {
            return;
        };
        if (used_total.saturating_sub(old_snapshot_size)).saturating_add(size_i64) > quota {
            if let Ok(err) = encode_frame(
                &json!({"t": "error", "code": "quota_exceeded", "message": "account quota exceeded"}),
                &[],
            ) {
                inner.deliver_to(conn_id, &err);
            }
            return;
        }

        let account_dir = self.dir.join(room.account.to_string());
        if fs::create_dir_all(&account_dir).await.is_err() {
            return;
        }
        let snap_path = self.snapshot_path(room.account, room_id);
        let Ok(mut writer) = AtomicWriter::create(&self.tmp_dir).await else {
            return;
        };
        if writer.write(&payload).await.is_err() {
            return;
        }
        if writer.finish(&snap_path).await.is_err() {
            return;
        }

        if sqlx::query(
            "UPDATE blind_rooms SET snapshot_seq = $2, snapshot_size = $3, updated_at = $4 \
             WHERE id = $1 AND snapshot_seq < $2",
        )
        .bind(room_id)
        .bind(seq_i64)
        .bind(size_i64)
        .bind(now)
        .execute(&mut *tx)
        .await
        .is_err()
        {
            return;
        }
        if sqlx::query("DELETE FROM blind_room_ops WHERE room_id = $1 AND seq <= $2")
            .bind(room_id)
            .bind(seq_i64)
            .execute(&mut *tx)
            .await
            .is_err()
        {
            return;
        }
        if tx.commit().await.is_err() {
            return;
        }

        inner.snapshot_seq = seq;
        if let Ok(ok) = encode_frame(&json!({"t": "snapshot_ok", "seq": seq}), &[]) {
            inner.deliver_to(conn_id, &ok);
        }
        if let Ok(saved) = encode_frame(&json!({"t": "snapshot_saved", "seq": seq}), &[]) {
            inner.broadcast(Some(conn_id), &saved);
        }
    }

    async fn leave_room(&self, room: &Arc<BlindRoom>, conn_id: u64) {
        let mut inner = room.inner.lock().await;
        let Some(pos) = inner.peers.iter().position(|p| p.conn_id == conn_id) else {
            return;
        };
        let removed = inner.peers.remove(pos);
        if inner.peers.is_empty() {
            inner.active = false;
            let mut map = self.lock_map();
            if map
                .get(&(room.account, room.path.clone()))
                .is_some_and(|r| Arc::ptr_eq(r, room))
            {
                map.remove(&(room.account, room.path.clone()));
            }
            return;
        }
        let peers_list = inner.peer_ids();
        if let Ok(left) = encode_frame(
            &json!({
                "t": "peer_left",
                "peer_id": removed.peer_id,
                "peers": peers_list,
            }),
            &[],
        ) {
            inner.broadcast(None, &left);
        }
        let min = inner.min_seen();
        if min > inner.last_watermark {
            inner.last_watermark = min;
            if let Ok(frame) = encode_frame(&json!({"t": "watermark", "seq": min}), &[]) {
                inner.broadcast(None, &frame);
            }
        }
    }
}
