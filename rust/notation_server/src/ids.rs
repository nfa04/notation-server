//! Newtypes for identifiers, tokens and store paths.

use std::fmt;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;
use zeroize::Zeroize;

use crate::error::ApiError;

/// Fills `N` bytes from the operating system's random source.
pub fn random_bytes<const N: usize>() -> Result<[u8; N], ApiError> {
    let mut buf = [0u8; N];
    getrandom::fill(&mut buf).map_err(|_| {
        tracing::error!("no random bytes available");
        ApiError::Internal
    })?;
    Ok(buf)
}

pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(char::from(DIGITS[usize::from(b >> 4)]));
        out.push(char::from(DIGITS[usize::from(b & 15)]));
    }
    out
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AccountId(Uuid);

impl AccountId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
    pub fn from_uuid(u: Uuid) -> Self {
        Self(u)
    }
    pub fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl Default for AccountId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for AccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DeviceId(Uuid);

impl DeviceId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
    pub fn from_uuid(u: Uuid) -> Self {
        Self(u)
    }
    pub fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl Default for DeviceId {
    fn default() -> Self {
        Self::new()
    }
}

/// The SHA-256 of a token: the only form in which tokens are stored. Compared in constant time.
#[derive(Clone, Copy)]
pub struct TokenHash([u8; 32]);

impl TokenHash {
    pub fn from_slice(b: &[u8]) -> Option<Self> {
        <[u8; 32]>::try_from(b).ok().map(Self)
    }
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
    pub fn ct_eq_bytes(&self, other: &[u8]) -> bool {
        self.0.ct_eq(other).into()
    }
}

impl PartialEq for TokenHash {
    fn eq(&self, other: &Self) -> bool {
        self.0.ct_eq(&other.0).into()
    }
}
impl Eq for TokenHash {}

impl fmt::Debug for TokenHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TokenHash(..)")
    }
}

#[derive(Clone, Copy, Debug)]
pub struct DeviceKind;
#[derive(Clone, Copy, Debug)]
pub struct InviteKind;

/// A random 256-bit secret, written as 43 characters of URL-safe base64. Never printed in `Debug`.
pub struct Token<K> {
    text: String,
    kind: PhantomData<K>,
}

pub type DeviceToken = Token<DeviceKind>;
pub type InviteToken = Token<InviteKind>;

impl<K> Token<K> {
    pub fn generate() -> Result<Self, ApiError> {
        let raw = random_bytes::<32>()?;
        Ok(Self {
            text: URL_SAFE_NO_PAD.encode(raw),
            kind: PhantomData,
        })
    }

    /// Accepts only what [`Token::generate`] makes (43 characters decoding to 32 bytes).
    pub fn parse(s: &str) -> Option<Self> {
        let raw = zeroize::Zeroizing::new(URL_SAFE_NO_PAD.decode(s.trim()).ok()?);
        if raw.len() != 32 {
            return None;
        }
        Some(Self {
            text: URL_SAFE_NO_PAD.encode(&*raw),
            kind: PhantomData,
        })
    }

    pub fn expose(&self) -> &str {
        &self.text
    }

    pub fn hash(&self) -> TokenHash {
        let mut h = Sha256::new();
        h.update(self.text.as_bytes());
        TokenHash(h.finalize().into())
    }
}

impl<K> Drop for Token<K> {
    fn drop(&mut self) {
        self.text.zeroize();
    }
}

impl<K> fmt::Debug for Token<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token(..)")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PathError {
    #[error("empty path")]
    Empty,
    #[error("absolute path")]
    Absolute,
    #[error("empty path segment")]
    EmptySegment,
    #[error("`.` or `..` in path")]
    DotSegment,
    #[error("backslash in path")]
    Backslash,
    #[error("NUL or control character in path")]
    Control,
    #[error("path too long")]
    TooLong,
}

const MAX_PATH_BYTES: usize = 1024;
const MAX_SEGMENT_BYTES: usize = 255;

/// A path inside one account's store: `dir/name`, `/` between segments, no `.`/`..`, no empty
/// segment, no leading `/`, no backslash, no NUL. The empty path is the root (directories only).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct StorePath(String);

impl StorePath {
    /// A file path (not empty).
    pub fn parse(s: &str) -> Result<Self, PathError> {
        if s.is_empty() {
            return Err(PathError::Empty);
        }
        Self::parse_dir(s)
    }

    /// A directory path; the empty string is the root.
    pub fn parse_dir(s: &str) -> Result<Self, PathError> {
        if s.is_empty() {
            return Ok(Self(String::new()));
        }
        if s.len() > MAX_PATH_BYTES {
            return Err(PathError::TooLong);
        }
        if s.starts_with('/') {
            return Err(PathError::Absolute);
        }
        if s.contains('\\') {
            return Err(PathError::Backslash);
        }
        if s.chars().any(|c| c.is_control()) {
            return Err(PathError::Control);
        }
        for seg in s.split('/') {
            if seg.is_empty() {
                return Err(PathError::EmptySegment);
            }
            if seg == "." || seg == ".." {
                return Err(PathError::DotSegment);
            }
            if seg.len() > MAX_SEGMENT_BYTES {
                return Err(PathError::TooLong);
            }
        }
        Ok(Self(s.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_root(&self) -> bool {
        self.0.is_empty()
    }

    /// What every path below this directory starts with: `""` for the root, else `"dir/"`.
    pub fn prefix(&self) -> String {
        if self.0.is_empty() {
            String::new()
        } else {
            format!("{}/", self.0)
        }
    }

    /// The directories above this path, not counting the root (`a/b/c` gives `a/b`, `a`).
    pub fn ancestors(&self) -> Vec<String> {
        let mut out = Vec::new();
        let mut cur = self.0.as_str();
        while let Some(i) = cur.rfind('/') {
            cur = &cur[..i];
            out.push(cur.to_owned());
        }
        out
    }

    /// Whether `other` is this path or lies below it.
    pub fn contains(&self, other: &StorePath) -> bool {
        self.is_root() || other.0 == self.0 || other.0.starts_with(&self.prefix())
    }

    /// `rel` (a path validated on its own) placed below this directory. `rel` cannot climb out:
    /// it has no `..` segment and no leading `/`, and the joined result is validated again.
    pub fn under(&self, rel: &StorePath) -> Result<StorePath, PathError> {
        if rel.is_root() {
            return Ok(self.clone());
        }
        if self.is_root() {
            return Ok(rel.clone());
        }
        Self::parse_dir(&format!("{}/{}", self.0, rel.0))
    }

    /// The last segment (empty for the root).
    pub fn name(&self) -> &str {
        self.0.rsplit('/').next().unwrap_or("")
    }

    /// The location on disk below `root` (the account's directory). Only joins validated segments.
    pub fn join_on(&self, root: &Path) -> PathBuf {
        let mut p = root.to_path_buf();
        for seg in self.0.split('/').filter(|s| !s.is_empty()) {
            p.push(seg);
        }
        p
    }
}

impl fmt::Display for StorePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_normal_paths() {
        for ok in [
            "a",
            "a/b",
            "dir/some file.txt",
            ".notation-sync/x/y",
            "ü/日本",
        ] {
            assert!(StorePath::parse(ok).is_ok(), "{ok}");
        }
        assert!(StorePath::parse_dir("").is_ok());
    }

    #[test]
    fn rejects_bad_paths() {
        let cases = [
            ("", PathError::Empty),
            ("/a", PathError::Absolute),
            ("a//b", PathError::EmptySegment),
            ("a/", PathError::EmptySegment),
            ("..", PathError::DotSegment),
            ("a/../b", PathError::DotSegment),
            ("a/./b", PathError::DotSegment),
            ("a\\b", PathError::Backslash),
            ("a\0b", PathError::Control),
            ("a\nb", PathError::Control),
        ];
        for (s, e) in cases {
            assert_eq!(StorePath::parse(s), Err(e), "{s:?}");
        }
        assert_eq!(StorePath::parse(&"x".repeat(2000)), Err(PathError::TooLong));
        assert_eq!(StorePath::parse(&"x".repeat(300)), Err(PathError::TooLong));
    }

    #[test]
    fn dots_inside_names_are_fine() {
        assert!(StorePath::parse("..a").is_ok());
        assert!(StorePath::parse("a..").is_ok());
        assert!(StorePath::parse("a/...").is_ok());
    }

    #[test]
    fn ancestors_and_prefix() {
        let p = StorePath::parse("a/b/c").unwrap();
        assert_eq!(p.ancestors(), vec!["a/b", "a"]);
        assert_eq!(p.prefix(), "a/b/c/");
        assert!(StorePath::parse("a").unwrap().ancestors().is_empty());
        assert!(StorePath::parse("a").unwrap().contains(&p));
        assert!(!StorePath::parse("a/b/c/d").unwrap().contains(&p));
        assert!(
            !StorePath::parse("a/bc")
                .unwrap()
                .contains(&StorePath::parse("a/b").unwrap())
        );
    }

    #[test]
    fn join_stays_below_root() {
        let p = StorePath::parse("a/b").unwrap();
        assert_eq!(p.join_on(Path::new("/r")), PathBuf::from("/r/a/b"));
    }

    #[test]
    fn token_roundtrip_and_hash() {
        let t = DeviceToken::generate().unwrap();
        assert_eq!(t.expose().len(), 43);
        let back = DeviceToken::parse(t.expose()).unwrap();
        assert_eq!(t.hash(), back.hash());
        let other = DeviceToken::generate().unwrap();
        assert_ne!(t.hash(), other.hash());
        assert!(!t.hash().ct_eq_bytes(other.hash().as_bytes()));
        assert!(t.hash().ct_eq_bytes(back.hash().as_bytes()));
        assert_eq!(format!("{t:?}"), "Token(..)");
    }

    #[test]
    fn token_hash_is_sha256_of_text() {
        let t = DeviceToken::parse("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA").unwrap();
        let mut h = Sha256::new();
        h.update(t.expose().as_bytes());
        let want: [u8; 32] = h.finalize().into();
        assert_eq!(t.hash().as_bytes(), want);
    }

    #[test]
    fn token_parse_rejects_garbage() {
        assert!(DeviceToken::parse("").is_none());
        assert!(DeviceToken::parse("short").is_none());
        assert!(DeviceToken::parse(&"A".repeat(44)).is_none());
        assert!(DeviceToken::parse(&"!".repeat(43)).is_none());
    }

    #[test]
    fn hex_encodes() {
        assert_eq!(hex(&[0, 15, 16, 255]), "000f10ff");
    }
}
