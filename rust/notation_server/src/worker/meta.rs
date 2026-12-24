//! What the server keeps about the worker's work: the room secret and the file metadata of notes
//! the worker has written.

use std::io;
use std::path::Path;
use std::sync::Arc;

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio::fs;
use tokio::io::AsyncReadExt;
use zeroize::{Zeroize, Zeroizing};

use super::host::{BackupFile, SavedEvent, SavedOutcome};
use crate::config::Config;
use crate::db::unix_now;
use crate::error::ApiError;
use crate::fsstore::{AtomicWriter, existing_path, prune_empty_parents, remove_entry};
use crate::ids::{AccountId, StorePath, random_bytes};
use crate::storemeta::{RecordError, content_etag, fetch_file, record_write};

/// 32 random bytes that live in `DATA_DIR/server_secret` (mode 0600, made on first start). They
/// are outside the store directory the worker is rooted in. Every live-room secret is derived from
/// them, so losing the file changes every room's invite (clients fetch it again; nothing else is
/// lost), and anyone who reads it can join every transparent room of this server.
pub struct ServerSecret([u8; 32]);

impl Drop for ServerSecret {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl ServerSecret {
    pub fn from_bytes(b: [u8; 32]) -> Self {
        Self(b)
    }

    /// Reads `<data_dir>/server_secret`, making it when it does not exist.
    pub async fn load_or_create(data_dir: &Path) -> io::Result<Self> {
        let path = data_dir.join("server_secret");
        fs::create_dir_all(data_dir).await?;
        let mut open = fs::OpenOptions::new();
        open.write(true).create_new(true);
        #[cfg(unix)]
        open.mode(0o600);
        match open.open(&path).await {
            Ok(mut f) => {
                use tokio::io::AsyncWriteExt;
                let bytes = random_bytes::<32>().map_err(|_| io::Error::other("no random"))?;
                f.write_all(&bytes).await?;
                f.sync_all().await?;
                Ok(Self(bytes))
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                let raw = Zeroizing::new(fs::read(&path).await?);
                let bytes = <[u8; 32]>::try_from(raw.as_slice())
                    .map_err(|_| io::Error::other("server_secret is not 32 bytes"))?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let mode = fs::metadata(&path).await?.permissions().mode();
                    if mode & 0o077 != 0 {
                        tracing::warn!("server_secret is readable by others: chmod 600 it");
                    }
                }
                Ok(Self(bytes))
            }
            Err(e) => Err(e),
        }
    }

    /// `HMAC-SHA256(server_secret, "<account_id>|<epoch>|<path>")`: the secret of that note's live room.
    pub fn room_secret(
        &self,
        account: AccountId,
        path: &StorePath,
        epoch: i64,
    ) -> Result<[u8; 32], ApiError> {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.0).map_err(|_| ApiError::Internal)?;
        mac.update(format!("{account}|{epoch}|{path}").as_bytes());
        Ok(mac.finalize().into_bytes().into())
    }
}

/// Copies an existing note file to `DATA_DIR/tmp/bak-<random>.part` so a refused live save can
/// be rolled back cleanly on disk. Returns `None` if the note does not exist on disk yet.
pub async fn backup_note(
    cfg: &Config,
    account: AccountId,
    path: &StorePath,
) -> io::Result<Option<Arc<BackupFile>>> {
    let root = cfg.store_dir().join(account.to_string());
    let Some(disk) = existing_path(&root, path).await? else {
        return Ok(None);
    };
    let tmp_dir = cfg.tmp_dir();
    fs::create_dir_all(&tmp_dir).await?;
    let name = random_bytes::<16>()
        .map_err(|_| io::Error::other("no random bytes"))
        .map(|b| crate::ids::hex(&b))?;
    let backup = tmp_dir.join(format!("bak-{name}.part"));
    fs::copy(&disk, &backup).await?;
    Ok(Some(BackupFile::new(backup)))
}

async fn restore_from_backup(backup: &Path, disk: &Path, tmp_dir: &Path) -> io::Result<()> {
    let mut src = fs::File::open(backup).await?;
    let mut writer = AtomicWriter::create(tmp_dir).await?;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = src.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        writer.write(&buf[..n]).await?;
    }
    writer.finish(disk).await
}

/// Restores the last valid version of a note (from `backup`) or removes un-accounted bytes so
/// refused worker writes (over quota or `max_file_bytes`) can never linger on disk.
async fn rollback_note(pool: &PgPool, cfg: &Config, ev: &SavedEvent) {
    let root = cfg.store_dir().join(ev.account.to_string());
    let existing_row = match pool.acquire().await {
        Ok(mut conn) => fetch_file(&mut conn, ev.account.as_uuid(), ev.path.as_str())
            .await
            .ok()
            .flatten(),
        Err(_) => return,
    };
    match existing_row {
        None => {
            // File did not exist in DB: remove the un-accounted file written by the worker.
            if let Ok(Some(disk)) = existing_path(&root, &ev.path).await {
                let _ = remove_entry(&disk).await;
                prune_empty_parents(&root, &disk).await;
            }
        }
        Some((_, expected_size, expected_etag)) => {
            if let Some(backup) = &ev.backup
                && let Ok(Some(disk)) = existing_path(&root, &ev.path).await
                && restore_from_backup(backup.path(), &disk, &cfg.tmp_dir())
                    .await
                    .is_ok()
            {
                return;
            }
            // Fallback: if disk file no longer matches DB metadata, remove it so oversized
            // un-accounted bytes cannot remain readable on disk.
            if let Ok(Some((actual_size, actual_digest))) =
                hash_file(&root, &ev.path, u64::MAX).await
            {
                let actual_etag = content_etag(actual_digest);
                let size_ok = i64::try_from(actual_size).ok() == Some(expected_size);
                if !(size_ok && actual_etag == expected_etag)
                    && let Ok(Some(disk)) = existing_path(&root, &ev.path).await
                {
                    let _ = remove_entry(&disk).await;
                    prune_empty_parents(&root, &disk).await;
                }
            }
        }
    }
}

/// Updates the file metadata (size, ETag, quota use) for a note the worker wrote. The ETag is the
/// SHA-256 of what is on disk now, as the store API would give it.
pub async fn record_saved(pool: &PgPool, cfg: &Config, ev: &SavedEvent) -> SavedOutcome {
    let root = cfg.store_dir().join(ev.account.to_string());
    let hashed = match hash_file(&root, &ev.path, cfg.max_file_bytes).await {
        Ok(Some(h)) => h,
        Ok(None) => {
            rollback_note(pool, cfg, ev).await;
            return SavedOutcome::Refused;
        }
        Err(_) => {
            tracing::error!("a note written by the host worker could not be read back");
            return SavedOutcome::Failed;
        }
    };
    let Ok(size) = i64::try_from(hashed.0) else {
        rollback_note(pool, cfg, ev).await;
        return SavedOutcome::Refused;
    };
    let etag = content_etag(hashed.1);
    match record_write(
        pool,
        ev.account.as_uuid(),
        ev.path.as_str(),
        size,
        &etag,
        unix_now(),
    )
    .await
    {
        Ok(()) => {
            if let Some(backup) = &ev.backup
                && let Ok(Some(disk)) = existing_path(&root, &ev.path).await
            {
                let _ = fs::copy(&disk, backup.path()).await;
            }
            SavedOutcome::Recorded
        }
        Err(RecordError::QuotaExceeded) => {
            tracing::warn!("a live note write was refused: over the quota");
            rollback_note(pool, cfg, ev).await;
            SavedOutcome::Refused
        }
        Err(RecordError::NoAccount) => {
            if let Ok(Some(disk)) = existing_path(&root, &ev.path).await {
                let _ = remove_entry(&disk).await;
                prune_empty_parents(&root, &disk).await;
            }
            SavedOutcome::Refused
        }
        Err(RecordError::Db(_)) => {
            tracing::error!("the file metadata of a live note could not be updated");
            SavedOutcome::Failed
        }
    }
}

/// The size and SHA-256 of the file; None when it is over `max` bytes.
async fn hash_file(root: &Path, path: &StorePath, max: u64) -> io::Result<Option<(u64, [u8; 32])>> {
    let Some(disk) = existing_path(root, path).await? else {
        return Err(io::Error::from(io::ErrorKind::NotFound));
    };
    let mut file = fs::File::open(disk).await?;
    let mut hasher = Sha256::new();
    let mut size = 0u64;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        size += n as u64;
        if size > max {
            return Ok(None);
        }
        hasher.update(&buf[..n]);
    }
    Ok(Some((size, hasher.finalize().into())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_secrets_differ_by_account_path_and_server_secret() {
        let a = AccountId::from_uuid(uuid::Uuid::from_u128(1));
        let b = AccountId::from_uuid(uuid::Uuid::from_u128(2));
        let p = StorePath::parse("n/a.uninote").unwrap();
        let q = StorePath::parse("n/b.uninote").unwrap();
        let s = ServerSecret::from_bytes([7; 32]);
        let base = s.room_secret(a, &p, 0).unwrap();
        assert_eq!(base, s.room_secret(a, &p, 0).unwrap());
        assert_ne!(base, s.room_secret(a, &p, 1).unwrap());
        assert_ne!(base, s.room_secret(b, &p, 0).unwrap());
        assert_ne!(base, s.room_secret(a, &q, 0).unwrap());
        assert_ne!(
            base,
            ServerSecret::from_bytes([8; 32])
                .room_secret(a, &p, 0)
                .unwrap()
        );
    }

    #[tokio::test]
    async fn the_server_secret_is_made_once_and_kept_private() {
        let dir = tempfile::tempdir().unwrap();
        let a = ServerSecret::load_or_create(dir.path()).await.unwrap();
        let b = ServerSecret::load_or_create(dir.path()).await.unwrap();
        assert_eq!(a.0, b.0);
        assert_ne!(a.0, [0; 32]);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let m = std::fs::metadata(dir.path().join("server_secret")).unwrap();
            assert_eq!(m.permissions().mode() & 0o777, 0o600);
        }
        std::fs::write(dir.path().join("server_secret"), b"short").unwrap();
        assert!(ServerSecret::load_or_create(dir.path()).await.is_err());
    }

    #[tokio::test]
    async fn backup_file_stays_alive_while_cloned_arc_is_held_and_cleans_up_on_last_drop() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bak-test.part");
        std::fs::write(&path, b"abc").unwrap();
        let room_ref = BackupFile::new(path.clone());
        let saved_ref = Arc::clone(&room_ref);
        drop(room_ref);
        assert_eq!(std::fs::read(saved_ref.path()).unwrap(), b"abc");
        drop(saved_ref);
        for _ in 0..50 {
            if !path.exists() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(!path.exists());
    }
}
