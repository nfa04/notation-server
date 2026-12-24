//! Files on disk under `DATA_DIR/store/<account_id>/<path>`: atomic writes and traversal-proof paths.

use std::io;
use std::path::{Path, PathBuf};

use tokio::fs;
use tokio::io::AsyncWriteExt;

use crate::ids::{StorePath, hex, random_bytes};

/// Writes a file so that readers see either the old content or the whole new content: the bytes go
/// to a temporary file in `tmp_dir` (same file system as the store), are synced, and are renamed
/// into place. A writer that is dropped before [`AtomicWriter::finish`] removes its temporary file.
pub struct AtomicWriter {
    file: Option<fs::File>,
    tmp: PathBuf,
    done: bool,
}

impl AtomicWriter {
    pub async fn create(tmp_dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(tmp_dir).await?;
        let name = random_bytes::<16>()
            .map_err(|_| io::Error::other("no random bytes"))
            .map(|b| hex(&b))?;
        let tmp = tmp_dir.join(format!("{name}.part"));
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .await?;
        Ok(Self {
            file: Some(file),
            tmp,
            done: false,
        })
    }

    pub async fn write(&mut self, data: &[u8]) -> io::Result<()> {
        match self.file.as_mut() {
            Some(f) => f.write_all(data).await,
            None => Err(io::Error::other("writer finished")),
        }
    }

    /// Syncs the data and moves it to `dest` (its directory must exist), replacing what was there.
    pub async fn finish(mut self, dest: &Path) -> io::Result<()> {
        if let Some(mut f) = self.file.take() {
            f.flush().await?;
            f.sync_all().await?;
        }
        fs::rename(&self.tmp, dest).await?;
        self.done = true;
        if let Some(parent) = dest.parent() {
            // Makes the rename durable; not every platform can sync a directory.
            if let Ok(d) = fs::File::open(parent).await {
                let _ = d.sync_all().await;
            }
        }
        Ok(())
    }
}

impl Drop for AtomicWriter {
    fn drop(&mut self) {
        if !self.done {
            let tmp = std::mem::take(&mut self.tmp);
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn_blocking(move || {
                    let _ = std::fs::remove_file(tmp);
                });
            } else {
                let _ = std::fs::remove_file(tmp);
            }
        }
    }
}

/// Removes leftovers of interrupted writes (at start-up, before any request is served).
pub async fn clean_tmp(tmp_dir: &Path) {
    if let Ok(mut rd) = fs::read_dir(tmp_dir).await {
        while let Ok(Some(e)) = rd.next_entry().await {
            let _ = fs::remove_file(e.path()).await;
        }
    }
}

fn escapes(root: &Path, p: &Path) -> io::Error {
    tracing::warn!(root = %root.display(), "path left the account directory");
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("outside root: {}", p.display()),
    )
}

/// Where the file for `path` goes: makes the directories on the way and checks, on the resolved
/// paths, that the result is still inside the account's directory.
pub async fn dest_path(account_root: &Path, path: &StorePath) -> io::Result<PathBuf> {
    fs::create_dir_all(account_root).await?;
    let root = fs::canonicalize(account_root).await?;
    let segs: Vec<&str> = path.as_str().split('/').filter(|s| !s.is_empty()).collect();
    let Some((name, parents)) = segs.split_last() else {
        return Err(escapes(&root, &root));
    };
    let mut cur = root.clone();
    for seg in parents {
        cur.push(seg);
        match fs::symlink_metadata(&cur).await {
            Ok(m) if m.file_type().is_symlink() => return Err(escapes(&root, &cur)),
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                fs::create_dir(&cur).await?;
            }
            Err(e) => return Err(e),
        }
    }
    let parent = fs::canonicalize(&cur).await?;
    if !parent.starts_with(&root) {
        return Err(escapes(&root, &cur));
    }
    Ok(parent.join(name))
}

/// The location of an existing entry (file or directory), or None when there is none; refuses
/// anything that resolves outside the account's directory.
pub async fn existing_path(account_root: &Path, path: &StorePath) -> io::Result<Option<PathBuf>> {
    let Ok(root) = fs::canonicalize(account_root).await else {
        return Ok(None);
    };
    let full = path.join_on(&root);
    // Resolve the parent, not the entry: a symlink as the entry itself is not followed.
    let Some(parent) = full.parent() else {
        return Ok(None);
    };
    let Some(name) = full.file_name() else {
        return Ok(None);
    };
    let parent = match fs::canonicalize(parent).await {
        Ok(p) => p,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    if !parent.starts_with(&root) {
        return Err(escapes(&root, &full));
    }
    let resolved = parent.join(name);
    match fs::symlink_metadata(&resolved).await {
        Ok(m) if m.file_type().is_symlink() => Err(escapes(&root, &resolved)),
        Ok(_) => Ok(Some(resolved)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Removes a file or a whole directory; nothing happens when there is none.
pub async fn remove_entry(p: &Path) -> io::Result<()> {
    match fs::symlink_metadata(p).await {
        Ok(m) if m.is_dir() => fs::remove_dir_all(p).await,
        Ok(_) => fs::remove_file(p).await,
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Removes the empty directories above `p`, stopping at `account_root` or at the first that is not empty.
pub async fn prune_empty_parents(account_root: &Path, p: &Path) {
    let Ok(root) = fs::canonicalize(account_root).await else {
        return;
    };
    let mut cur = p.parent().map(Path::to_path_buf);
    while let Some(dir) = cur {
        if dir == root || !dir.starts_with(&root) || fs::remove_dir(&dir).await.is_err() {
            break;
        }
        cur = dir.parent().map(Path::to_path_buf);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn atomic_write_replaces_whole_file() {
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir.path().join("tmp");
        let dest = dir.path().join("out.bin");

        let mut w = AtomicWriter::create(&tmp).await.unwrap();
        w.write(b"hello ").await.unwrap();
        w.write(b"world").await.unwrap();
        assert!(!dest.exists(), "not visible before finish");
        w.finish(&dest).await.unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"hello world");

        let mut w = AtomicWriter::create(&tmp).await.unwrap();
        w.write(b"second").await.unwrap();
        assert_eq!(
            std::fs::read(&dest).unwrap(),
            b"hello world",
            "old content until finish"
        );
        w.finish(&dest).await.unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"second");
        assert_eq!(std::fs::read_dir(&tmp).unwrap().count(), 0, "no temp left");
    }

    #[tokio::test]
    async fn dropped_writer_leaves_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir.path().join("tmp");
        let dest = dir.path().join("out.bin");
        let mut w = AtomicWriter::create(&tmp).await.unwrap();
        w.write(b"half").await.unwrap();
        drop(w);
        assert!(!dest.exists());
        for _ in 0..50 {
            if std::fs::read_dir(&tmp).unwrap().count() == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(std::fs::read_dir(&tmp).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn dest_path_makes_directories_inside_root() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("acct");
        let p = StorePath::parse("a/b/c.txt").unwrap();
        let d = dest_path(&root, &p).await.unwrap();
        assert!(d.starts_with(std::fs::canonicalize(&root).unwrap()));
        assert!(d.parent().unwrap().is_dir());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn symlink_out_of_root_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("acct");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(&outside, root.join("link")).unwrap();
        let p = StorePath::parse("link/x.txt").unwrap();
        assert!(dest_path(&root, &p).await.is_err());
        assert!(existing_path(&root, &p).await.is_err());
        assert!(!outside.join("x.txt").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn leaf_symlink_out_of_root_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("acct");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let secret = outside.join("secret.txt");
        std::fs::write(&secret, b"secret").unwrap();
        std::os::unix::fs::symlink(&secret, root.join("leaf.txt")).unwrap();
        let p = StorePath::parse("leaf.txt").unwrap();
        assert!(existing_path(&root, &p).await.is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ancestor_symlink_does_not_create_dirs_outside() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("acct");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(&outside, root.join("link")).unwrap();
        let p = StorePath::parse("link/nested/file.txt").unwrap();
        assert!(dest_path(&root, &p).await.is_err());
        assert!(!outside.join("nested").exists());
    }

    #[tokio::test]
    async fn existing_and_remove() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("acct");
        let p = StorePath::parse("a/b.txt").unwrap();
        assert!(existing_path(&root, &p).await.unwrap().is_none());
        let d = dest_path(&root, &p).await.unwrap();
        std::fs::write(&d, b"x").unwrap();
        let found = existing_path(&root, &p).await.unwrap().unwrap();
        remove_entry(&found).await.unwrap();
        remove_entry(&found).await.unwrap();
        prune_empty_parents(&root, &found).await;
        assert!(!root.join("a").exists());
        assert!(root.exists());
    }
}
