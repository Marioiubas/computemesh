//! Error type of the artifact store.
//!
//! The variants are deliberately coarse but distinct enough for the
//! transfer protocol to map them to responses (for example
//! [`ArtifactError::DigestMismatch`] means "the sender sent bad bytes",
//! [`ArtifactError::QuotaExceeded`] means "try again after GC or elsewhere").

use std::fmt;
use std::io;
use std::path::PathBuf;

use super::digest::Digest;

/// Result alias used throughout [`crate::artifacts`].
pub type Result<T, E = ArtifactError> = std::result::Result<T, E>;

/// Everything that can go wrong in the artifact store.
#[derive(Debug)]
pub enum ArtifactError {
    /// Underlying filesystem error.
    Io(io::Error),
    /// Error from the store's SQLite index.
    Index(rusqlite::Error),
    /// A string is not a valid `sha256:<64 lowercase hex>` digest.
    InvalidDigest(String),
    /// A relative path or glob pattern breaks the path rules.
    InvalidPath { path: String, reason: String },
    /// Content hashed to something other than the expected digest.
    DigestMismatch { expected: Digest, actual: Digest },
    /// A single blob is larger than allowed.
    TooLarge { limit: u64 },
    /// Storing this would push the store above its total size quota, even
    /// after evicting every evictable blob.
    QuotaExceeded { needed: u64, available: u64 },
    /// The blob is not in the store.
    NotFound(Digest),
    /// Resumable-upload protocol violation (unknown id, gap, overlap that
    /// disagrees with written bytes, write past the declared size, ...).
    Upload(String),
    /// A symlink was found where a regular file or directory was required.
    /// Symlinks are never followed.
    Symlink(PathBuf),
    /// Something that is neither a regular file, a directory nor a symlink
    /// (FIFO, socket, device).
    UnsupportedFileType(PathBuf),
    /// A filesystem layout that would be unsafe to use (non-empty staging
    /// directory, a created path resolving outside its root, ...).
    Unsafe(String),
    /// A collection limit (files, bytes) was exceeded.
    LimitExceeded(String),
    /// A manifest is malformed, not canonical, or inconsistent.
    InvalidManifest(String),
}

impl fmt::Display for ArtifactError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ArtifactError::Io(e) => write!(f, "artifact store I/O error: {e}"),
            ArtifactError::Index(e) => write!(f, "artifact index error: {e}"),
            ArtifactError::InvalidDigest(s) => write!(f, "invalid digest {s:?}"),
            ArtifactError::InvalidPath { path, reason } => {
                write!(f, "invalid path {path:?}: {reason}")
            }
            ArtifactError::DigestMismatch { expected, actual } => {
                write!(f, "digest mismatch: expected {expected}, got {actual}")
            }
            ArtifactError::TooLarge { limit } => {
                write!(f, "blob exceeds the size limit of {limit} bytes")
            }
            ArtifactError::QuotaExceeded { needed, available } => write!(
                f,
                "artifact store quota exceeded: need {needed} bytes, {available} available"
            ),
            ArtifactError::NotFound(d) => write!(f, "blob {d} not found"),
            ArtifactError::Upload(s) => write!(f, "upload error: {s}"),
            ArtifactError::Symlink(p) => {
                write!(
                    f,
                    "refusing symlink {} (symlinks are never followed)",
                    p.display()
                )
            }
            ArtifactError::UnsupportedFileType(p) => {
                write!(f, "unsupported file type at {}", p.display())
            }
            ArtifactError::Unsafe(s) => write!(f, "unsafe filesystem layout: {s}"),
            ArtifactError::LimitExceeded(s) => write!(f, "limit exceeded: {s}"),
            ArtifactError::InvalidManifest(s) => write!(f, "invalid manifest: {s}"),
        }
    }
}

impl std::error::Error for ArtifactError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ArtifactError::Io(e) => Some(e),
            ArtifactError::Index(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for ArtifactError {
    fn from(e: io::Error) -> Self {
        ArtifactError::Io(e)
    }
}

impl From<rusqlite::Error> for ArtifactError {
    fn from(e: rusqlite::Error) -> Self {
        ArtifactError::Index(e)
    }
}

impl ArtifactError {
    /// Did this fail only because the disk (or the user's quota on it) is
    /// full? Then the same request can succeed once there is space.
    pub fn is_disk_full(&self) -> bool {
        match self {
            ArtifactError::Io(e) => matches!(
                e.kind(),
                io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
            ),
            ArtifactError::Index(rusqlite::Error::SqliteFailure(e, _)) => {
                e.code == rusqlite::ErrorCode::DiskFull
                    // The WAL index could not grow.
                    || e.extended_code == rusqlite::ffi::SQLITE_IOERR_SHMSIZE
            }
            _ => false,
        }
    }

    pub(crate) fn path(path: &str, reason: impl Into<String>) -> Self {
        ArtifactError::InvalidPath {
            path: truncate_for_display(path),
            reason: reason.into(),
        }
    }
}

/// Keeps error messages bounded when a hostile peer sends a huge path.
fn truncate_for_display(s: &str) -> String {
    const MAX: usize = 200;
    if s.len() <= MAX {
        return s.to_string();
    }
    let mut end = MAX;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &s[..end])
}
