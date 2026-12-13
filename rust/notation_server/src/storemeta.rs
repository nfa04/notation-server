//! The file metadata in PostgreSQL: listings, directory ETags and the queries the store API shares.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};
use sqlx::PgConnection;
use uuid::Uuid;

use crate::ids::hex;

/// One file's metadata row: path, size, ETag.
pub type FileRow = (String, i64, String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub name: String,
    pub is_dir: bool,
    pub size: i64,
    pub etag: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Summary {
    /// Changes whenever anything below the directory does; None when nothing is below it.
    pub dir_etag: Option<String>,
    pub entries: Vec<Entry>,
}

/// The ETag of a file's content: SHA-256 as hex.
pub fn content_etag(digest: [u8; 32]) -> String {
    hex(&digest)
}

fn tree_etag(items: &mut [(String, String)]) -> String {
    items.sort();
    let mut h = Sha256::new();
    for (p, e) in items.iter() {
        h.update(p.as_bytes());
        h.update([0]);
        h.update(e.as_bytes());
        h.update(b"\n");
    }
    hex(&h.finalize())
}

/// Builds the listing of the directory `prefix` (`""` or `"dir/"`) from the rows below it.
pub fn summarize(prefix: &str, rows: &[FileRow]) -> Summary {
    struct Group {
        is_dir: bool,
        size: i64,
        etag: String,
        inner: Vec<(String, String)>,
    }
    let mut groups: BTreeMap<String, Group> = BTreeMap::new();
    let mut all: Vec<(String, String)> = Vec::new();
    for (path, size, etag) in rows {
        let Some(rest) = path.strip_prefix(prefix) else {
            continue;
        };
        all.push((rest.to_owned(), etag.clone()));
        match rest.split_once('/') {
            Some((name, inner)) => {
                let g = groups.entry(name.to_owned()).or_insert_with(|| Group {
                    is_dir: true,
                    size: 0,
                    etag: String::new(),
                    inner: Vec::new(),
                });
                g.size += size;
                g.inner.push((inner.to_owned(), etag.clone()));
            }
            None => {
                groups.insert(
                    rest.to_owned(),
                    Group {
                        is_dir: false,
                        size: *size,
                        etag: etag.clone(),
                        inner: Vec::new(),
                    },
                );
            }
        }
    }
    let entries = groups
        .into_iter()
        .map(|(name, mut g)| {
            if g.is_dir {
                g.etag = tree_etag(&mut g.inner);
            }
            Entry {
                name,
                is_dir: g.is_dir,
                size: g.size,
                etag: g.etag,
            }
        })
        .collect();
    let dir_etag = if all.is_empty() {
        None
    } else {
        Some(tree_etag(&mut all))
    };
    Summary { dir_etag, entries }
}

/// A `LIKE` pattern that matches everything starting with `prefix` (wildcards in it escaped).
pub fn like_prefix(prefix: &str) -> String {
    let mut out = String::with_capacity(prefix.len() + 1);
    for c in prefix.chars() {
        if matches!(c, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('%');
    out
}

/// Every file below `prefix` (`""` for the whole account).
pub async fn fetch_below(
    conn: &mut PgConnection,
    account: Uuid,
    prefix: &str,
) -> Result<Vec<FileRow>, sqlx::Error> {
    sqlx::query_as::<_, FileRow>(
        "SELECT path, size, etag FROM files WHERE account_id = $1 AND path LIKE $2",
    )
    .bind(account)
    .bind(like_prefix(prefix))
    .fetch_all(conn)
    .await
}

pub async fn fetch_file(
    conn: &mut PgConnection,
    account: Uuid,
    path: &str,
) -> Result<Option<FileRow>, sqlx::Error> {
    sqlx::query_as::<_, FileRow>(
        "SELECT path, size, etag FROM files WHERE account_id = $1 AND path = $2",
    )
    .bind(account)
    .bind(path)
    .fetch_optional(conn)
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(p: &str, size: i64, etag: &str) -> FileRow {
        (p.to_owned(), size, etag.to_owned())
    }

    #[test]
    fn lists_files_and_directories() {
        let rows = vec![
            row("a.txt", 1, "e1"),
            row("d/x", 2, "e2"),
            row("d/sub/y", 4, "e3"),
            row("z", 8, "e4"),
        ];
        let s = summarize("", &rows);
        let names: Vec<_> = s
            .entries
            .iter()
            .map(|e| (e.name.as_str(), e.is_dir, e.size))
            .collect();
        assert_eq!(
            names,
            vec![("a.txt", false, 1), ("d", true, 6), ("z", false, 8)]
        );
        let inner = summarize("d/", &rows);
        let names: Vec<_> = inner.entries.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(names, vec!["sub", "x"]);
        assert!(summarize("nothing/", &rows).dir_etag.is_none());
    }

    #[test]
    fn directory_etag_follows_content_and_not_order() {
        let a = vec![row("d/x", 1, "e1"), row("d/y", 1, "e2")];
        let b = vec![row("d/y", 1, "e2"), row("d/x", 1, "e1")];
        let c = vec![row("d/x", 1, "e1"), row("d/y", 1, "CHANGED")];
        let ea = summarize("", &a).entries[0].etag.clone();
        assert_eq!(ea, summarize("", &b).entries[0].etag);
        assert_ne!(ea, summarize("", &c).entries[0].etag);
        assert_eq!(summarize("d/", &a).dir_etag, Some(ea));
    }

    #[test]
    fn like_escapes_wildcards() {
        assert_eq!(like_prefix("a/"), "a/%");
        assert_eq!(like_prefix("50%_x\\"), "50\\%\\_x\\\\%");
        assert_eq!(like_prefix(""), "%");
    }
}
