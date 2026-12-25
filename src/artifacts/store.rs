//! The per-node content-addressed blob store.
//!
//! See the [module docs](super) for the layout, guarantees and concurrency
//! rules. Everything here is synchronous except [`BlobStore::put_stream`];
//! from async code, call the synchronous methods via
//! `tokio::task::spawn_blocking` (the store is `Clone + Send + Sync`).

use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use tokio::io::{AsyncRead, AsyncReadExt};

use super::digest::{Digest, Hasher, IO_BUF_SIZE};
use super::error::{ArtifactError, Result};
use super::index::Index;
use super::manifest::Manifest;

/// Largest manifest [`BlobStore::get_manifest`] will load into memory.
pub const MAX_MANIFEST_BYTES: u64 = 256 * 1024 * 1024;

/// Store limits and behaviour.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreConfig {
    /// Largest single blob accepted (bytes).
    pub max_blob_bytes: u64,
    /// Quota for all published blobs plus the declared sizes of in-progress
    /// resumable uploads (bytes). Temporary files of
    /// [`BlobStore::put_reader`]/[`BlobStore::put_stream`] are bounded by
    /// `max_blob_bytes` each but not counted until published.
    pub max_total_bytes: u64,
    /// When an ingest would exceed the quota, unpinned, unread blobs idle for
    /// at least this long are evicted (LRU first) to make room. A blob just
    /// stored but not yet pinned is protected for this long.
    pub eviction_min_idle: Duration,
    /// fsync blob files before publishing and directories after renames,
    /// and run the index with `synchronous=FULL`. Turn off only in tests.
    pub durable: bool,
}

impl Default for StoreConfig {
    fn default() -> Self {
        StoreConfig {
            max_blob_bytes: 64 * 1024 * 1024 * 1024,
            max_total_bytes: 256 * 1024 * 1024 * 1024,
            eviction_min_idle: Duration::from_secs(600),
            durable: true,
        }
    }
}

/// Garbage-collection policy for [`BlobStore::gc`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcPolicy {
    /// Delete unpinned blobs, least recently used first, until published
    /// bytes plus in-progress upload reservations are at most this. `None`:
    /// the configured `max_total_bytes`. `Some(0)`: delete every evictable
    /// blob.
    pub target_bytes: Option<u64>,
    /// Never delete a blob accessed (stored, opened or pinned) more recently
    /// than this.
    pub min_idle: Duration,
}

impl Default for GcPolicy {
    fn default() -> Self {
        GcPolicy {
            target_bytes: None,
            min_idle: Duration::from_secs(600),
        }
    }
}

/// What [`BlobStore::gc`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GcReport {
    pub deleted: usize,
    pub freed_bytes: u64,
    /// Published bytes remaining.
    pub remaining_bytes: u64,
}

/// Point-in-time store statistics.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoreStats {
    pub blob_count: u64,
    /// Bytes of published blobs.
    pub total_bytes: u64,
    /// Declared sizes of in-progress resumable uploads.
    pub reserved_bytes: u64,
    pub active_uploads: usize,
    /// Blobs currently held open by readers.
    pub open_readers: usize,
}

/// Identifier of an in-progress resumable upload: 128 random bits, rendered
/// as 32 lowercase hex characters. Not guessable, so it can be handed to a
/// remote peer.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct UploadId([u8; 16]);

impl UploadId {
    fn random() -> Self {
        let mut b = [0u8; 16];
        getrandom::getrandom(&mut b).expect("OS random number generator failed");
        UploadId(b)
    }
}

impl fmt::Display for UploadId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for UploadId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UploadId({self})")
    }
}

impl FromStr for UploadId {
    type Err = ArtifactError;
    fn from_str(s: &str) -> Result<Self> {
        let bad = || {
            ArtifactError::Upload(format!(
                "invalid upload id {:?}",
                s.chars().take(40).collect::<String>()
            ))
        };
        if s.len() != 32 {
            return Err(bad());
        }
        let mut b = [0u8; 16];
        for (i, chunk) in s.as_bytes().as_chunks::<2>().0.iter().enumerate() {
            let txt = std::str::from_utf8(chunk.as_slice()).map_err(|_| bad())?;
            if txt.bytes().any(|c| !matches!(c, b'0'..=b'9' | b'a'..=b'f')) {
                return Err(bad());
            }
            b[i] = u8::from_str_radix(txt, 16).map_err(|_| bad())?;
        }
        Ok(UploadId(b))
    }
}

impl Serialize for UploadId {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for UploadId {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let s = <std::borrow::Cow<'de, str>>::deserialize(d)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

/// Progress of a resumable upload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UploadStatus {
    pub expected: Digest,
    pub size: u64,
    /// Bytes received so far; the next write must start at or before this.
    pub offset: u64,
}

/// A content-addressed blob store rooted at one directory.
///
/// Cheap to clone (an `Arc`); all clones share state. Open at most one
/// `BlobStore` per root directory per process, and do not share a root
/// between processes: the in-process locks are what make GC safe.
#[derive(Clone)]
pub struct BlobStore {
    inner: Arc<Inner>,
}

struct Inner {
    root: PathBuf,
    config: StoreConfig,
    /// Lock order: `state` before `index`, and an upload's own mutex before
    /// `state`. Never take `state` while holding `index`.
    state: Mutex<State>,
    index: Mutex<Index>,
    tmp_counter: AtomicU64,
}

#[derive(Default)]
struct State {
    total_bytes: u64,
    reserved_bytes: u64,
    readers: HashMap<Digest, usize>,
    uploads: HashMap<UploadId, Arc<UploadHandle>>,
    /// In-progress uploads per digest (several senders may upload the same
    /// digest at once, each into its own temp file).
    uploads_of: HashMap<Digest, Vec<UploadId>>,
}

struct UploadHandle {
    id: UploadId,
    expected: Digest,
    size: u64,
    /// Who may resume this upload ([`BlobStore::claim_upload`]); `""` for
    /// [`BlobStore::begin_upload`].
    holder: String,
    /// Held by a live sender ([`BlobStore::claim_upload`]); only changed
    /// under the `state` lock.
    claimed: AtomicBool,
    inner: Mutex<UploadInner>,
}

struct UploadInner {
    tmp: Option<TempFile>,
    hasher: Hasher,
    offset: u64,
    last_activity: Instant,
}

/// A file under `tmp/` that is deleted on drop unless persisted.
struct TempFile {
    path: PathBuf,
    file: Option<File>,
}

impl TempFile {
    fn file(&mut self) -> &mut File {
        self.file.as_mut().expect("temp file already closed")
    }

    /// Closes the handle and hands the path to the caller; the file is no
    /// longer deleted on drop.
    fn into_path(mut self) -> PathBuf {
        self.file.take();
        std::mem::take(&mut self.path)
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        self.file.take();
        if !self.path.as_os_str().is_empty() {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // State is only mutated in short sections that leave it consistent, so a
    // panic elsewhere does not make it unusable.
    m.lock().unwrap_or_else(|p| p.into_inner())
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn sync_dir(dir: &Path, durable: bool) -> io::Result<()> {
    if cfg!(unix) && durable {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}

fn set_readonly(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o444))
    }
    #[cfg(not(unix))]
    {
        let mut p = fs::metadata(path)?.permissions();
        p.set_readonly(true);
        fs::set_permissions(path, p)
    }
}

/// Deletes a published (read-only) blob file. Missing files are fine.
#[allow(clippy::permissions_set_readonly_false)]
fn remove_readonly_file(path: &Path) -> io::Result<()> {
    if cfg!(not(unix)) {
        // Windows refuses to delete read-only files.
        if let Ok(md) = fs::metadata(path) {
            let mut p = md.permissions();
            p.set_readonly(false);
            let _ = fs::set_permissions(path, p);
        }
    }
    match fs::remove_file(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        r => r,
    }
}

/// Marks a blob as used just now. That only orders eviction, so reading
/// blobs keeps working when the disk is too full to write it down.
fn touch(idx: &mut Index, d: &Digest, now: i64) -> Result<()> {
    match idx.touch(d, now) {
        Err(e) if !e.is_disk_full() => Err(e),
        _ => Ok(()),
    }
}

/// Bytes that can still be written to the file system of `path`; `None` if
/// it cannot tell.
#[cfg(unix)]
#[allow(clippy::unnecessary_cast)] // The field types differ per OS.
fn free_space(path: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    // SAFETY: `path` is NUL-terminated, the struct is plain data that the
    // call fills in, and it is only read if the call succeeded.
    unsafe {
        // On macOS `statvfs` counts blocks in 32 bits.
        #[cfg(target_os = "macos")]
        {
            let mut s: libc::statfs = std::mem::zeroed();
            (libc::statfs(path.as_ptr(), &mut s) == 0)
                .then(|| (s.f_bavail as u64).saturating_mul(s.f_bsize as u64))
        }
        #[cfg(not(target_os = "macos"))]
        {
            let mut s: libc::statvfs = std::mem::zeroed();
            (libc::statvfs(path.as_ptr(), &mut s) == 0)
                .then(|| (s.f_bavail as u64).saturating_mul(s.f_frsize as u64))
        }
    }
}

#[cfg(not(unix))]
fn free_space(_: &Path) -> Option<u64> {
    None
}

/// Space [`BlobStore::check_space`] leaves for the index and file system
/// metadata.
const SPACE_MARGIN: u64 = 1024 * 1024;

impl BlobStore {
    /// Opens (creating if needed) the store at `root`.
    ///
    /// Recovery on open: everything under `tmp/` (interrupted ingests and
    /// all resumable uploads) is deleted; blob files that exist without an
    /// index row (crash between rename and index insert) are indexed; index
    /// rows without a file are dropped; stray files under `blobs/` that are
    /// not named like a digest are moved to `quarantine/`.
    pub fn open_dir(root: impl Into<PathBuf>, config: StoreConfig) -> Result<BlobStore> {
        let root = root.into();
        fs::create_dir_all(root.join("blobs").join("sha256"))?;
        fs::create_dir_all(root.join("quarantine"))?;
        let tmp = root.join("tmp");
        if tmp.exists() {
            fs::remove_dir_all(&tmp)?;
        }
        fs::create_dir_all(&tmp)?;
        let mut index = Index::open(&root.join("index.db"), config.durable)?;
        reconcile(&root, &mut index)?;
        let state = State {
            total_bytes: index.total_size()?,
            ..State::default()
        };
        Ok(BlobStore {
            inner: Arc::new(Inner {
                root,
                config,
                state: Mutex::new(state),
                index: Mutex::new(index),
                tmp_counter: AtomicU64::new(0),
            }),
        })
    }

    pub fn root(&self) -> &Path {
        &self.inner.root
    }

    pub fn config(&self) -> &StoreConfig {
        &self.inner.config
    }

    /// For tests: index writes fail as on a full disk.
    #[cfg(test)]
    pub(crate) fn set_index_full(&self, full: bool) {
        lock(&self.inner.index).full = full;
    }

    fn blob_path(&self, d: &Digest) -> PathBuf {
        let h = d.hex();
        self.inner
            .root
            .join("blobs")
            .join("sha256")
            .join(&h[..2])
            .join(&h[2..])
    }

    fn create_temp(&self) -> Result<TempFile> {
        let n = self.inner.tmp_counter.fetch_add(1, Ordering::Relaxed);
        let path = self.inner.root.join("tmp").join(format!(
            "{}-{n}-{}.part",
            std::process::id(),
            UploadId::random()
        ));
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(TempFile {
            path,
            file: Some(file),
        })
    }

    fn effective_limit(&self, max_size: Option<u64>) -> u64 {
        let cfg = &self.inner.config;
        let lim = cfg.max_blob_bytes.min(cfg.max_total_bytes);
        max_size.map_or(lim, |m| m.min(lim))
    }

    // ----------------------------------------------------------------- ingest

    /// Streams `reader` into the store. See [`Self::put_reader_pinned`].
    pub fn put_reader<R: Read>(
        &self,
        reader: R,
        expected: Option<Digest>,
        max_size: Option<u64>,
    ) -> Result<(Digest, u64)> {
        self.put_reader_pinned(reader, expected, max_size, None)
    }

    /// Streams `reader` into a temp file under `tmp/`, hashing as it
    /// writes, with one [`IO_BUF_SIZE`] buffer. Then fsyncs, verifies against
    /// `expected` (if given), makes the file read-only and atomically renames
    /// it into place. If the blob already exists the temp file is discarded
    /// (deduplication). If `pin_owner` is given the blob is pinned in the same
    /// critical section that publishes it, so GC can never observe it
    /// unpinned.
    ///
    /// Fails with [`ArtifactError::TooLarge`] as soon as more than
    /// `min(max_size, max_blob_bytes)` bytes arrive, with
    /// [`ArtifactError::DigestMismatch`] if the content does not hash to
    /// `expected`, and with [`ArtifactError::QuotaExceeded`] if no room can be
    /// made. In every failure case the temp file is removed.
    pub fn put_reader_pinned<R: Read>(
        &self,
        mut reader: R,
        expected: Option<Digest>,
        max_size: Option<u64>,
        pin_owner: Option<&str>,
    ) -> Result<(Digest, u64)> {
        let limit = self.effective_limit(max_size);
        let mut tmp = self.create_temp()?;
        let mut hasher = Hasher::new();
        let mut buf = vec![0u8; IO_BUF_SIZE];
        loop {
            let n = match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            };
            if hasher.len() + n as u64 > limit {
                return Err(ArtifactError::TooLarge { limit });
            }
            hasher.update(&buf[..n]);
            tmp.file().write_all(&buf[..n])?;
        }
        self.finalize_temp(tmp, hasher, expected, pin_owner)
    }

    /// Async variant of [`Self::put_reader`]: reads from an [`AsyncRead`]
    /// (for example a transfer stream) and performs the blocking file writes
    /// on tokio's blocking pool, one [`IO_BUF_SIZE`] chunk at a time.
    pub async fn put_stream<R: AsyncRead + Unpin>(
        &self,
        reader: R,
        expected: Option<Digest>,
        max_size: Option<u64>,
    ) -> Result<(Digest, u64)> {
        self.put_stream_pinned(reader, expected, max_size, None)
            .await
    }

    /// [`Self::put_stream`] that pins the published blob to `pin_owner`.
    pub async fn put_stream_pinned<R: AsyncRead + Unpin>(
        &self,
        mut reader: R,
        expected: Option<Digest>,
        max_size: Option<u64>,
        pin_owner: Option<&str>,
    ) -> Result<(Digest, u64)> {
        let limit = self.effective_limit(max_size);
        let mut tmp = self.create_temp()?;
        let mut hasher = Hasher::new();
        let mut buf = vec![0u8; IO_BUF_SIZE];
        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            if hasher.len() + n as u64 > limit {
                return Err(ArtifactError::TooLarge { limit });
            }
            let job = move || -> Result<(TempFile, Hasher, Vec<u8>)> {
                hasher.update(&buf[..n]);
                tmp.file().write_all(&buf[..n])?;
                Ok((tmp, hasher, buf))
            };
            (tmp, hasher, buf) = run_blocking(job).await?;
        }
        let store = self.clone();
        let owner = pin_owner.map(str::to_string);
        run_blocking(move || store.finalize_temp(tmp, hasher, expected, owner.as_deref())).await
    }

    /// Streams a local file into the store. Symlinks are refused (not
    /// followed); the file must be a regular file.
    pub fn put_file(&self, path: &Path) -> Result<(Digest, u64)> {
        let (d, n, _) = super::manifest::ingest_local_file(self, path, None, None)?;
        Ok((d, n))
    }

    fn finalize_temp(
        &self,
        mut tmp: TempFile,
        hasher: Hasher,
        expected: Option<Digest>,
        pin_owner: Option<&str>,
    ) -> Result<(Digest, u64)> {
        let (digest, size) = hasher.finish();
        if let Some(exp) = expected {
            if exp != digest {
                return Err(ArtifactError::DigestMismatch {
                    expected: exp,
                    actual: digest,
                });
            }
        }
        if self.inner.config.durable {
            tmp.file().sync_all()?;
        }
        let mut st = lock(&self.inner.state);
        self.publish_locked(&mut st, tmp, digest, size, pin_owner)?;
        Ok((digest, size))
    }

    /// Publishes a fully written, verified, synced temp file. Must be called
    /// with `state` held.
    fn publish_locked(
        &self,
        st: &mut State,
        tmp: TempFile,
        digest: Digest,
        size: u64,
        pin_owner: Option<&str>,
    ) -> Result<()> {
        let mut idx = lock(&self.inner.index);
        let now = now_ms();
        let dst = self.blob_path(&digest);
        let known = idx.blob_size(&digest)?.is_some();
        if known && dst.is_file() {
            drop(tmp); // dedup: discard our copy
            idx.touch(&digest, now)?;
        } else {
            self.make_room_locked(st, &mut idx, size, self.inner.config.eviction_min_idle)?;
            let parent = dst.parent().expect("blob path has a parent");
            fs::create_dir_all(parent)?;
            let tmp_path = tmp.path.clone();
            set_readonly(&tmp_path)?;
            // Rename while the TempFile guard is still alive so a failure
            // still deletes the temp file.
            fs::rename(&tmp_path, &dst)?;
            let _ = tmp.into_path();
            let indexed = sync_dir(parent, self.inner.config.durable)
                .map_err(ArtifactError::from)
                // Pinned first: a blob its owner cannot pin is of no use.
                .and_then(|()| match pin_owner {
                    Some(owner) => idx.pin(&digest, owner, now),
                    None => Ok(()),
                })
                .and_then(|()| idx.insert_blob(&digest, size, now));
            if let Err(e) = indexed {
                // Unknown to the index, the file would only take up space
                // (most likely the reason this failed).
                let _ = remove_readonly_file(&dst);
                return Err(e);
            }
            if !known {
                st.total_bytes += size;
            }
            return Ok(());
        }
        if let Some(owner) = pin_owner {
            idx.pin(&digest, owner, now)?;
        }
        Ok(())
    }

    /// Ensures `needed` more bytes fit under the quota, evicting if
    /// necessary. Called with `state` and `index` held.
    fn make_room_locked(
        &self,
        st: &mut State,
        idx: &mut Index,
        needed: u64,
        min_idle: Duration,
    ) -> Result<()> {
        let max = self.inner.config.max_total_bytes;
        let used = st.total_bytes + st.reserved_bytes;
        if used.saturating_add(needed) <= max {
            return Ok(());
        }
        let target = max.saturating_sub(needed).saturating_sub(st.reserved_bytes);
        self.evict_locked(st, idx, target, min_idle)?;
        let used = st.total_bytes + st.reserved_bytes;
        if used.saturating_add(needed) > max {
            return Err(ArtifactError::QuotaExceeded {
                needed,
                available: max.saturating_sub(used),
            });
        }
        Ok(())
    }

    /// Deletes evictable blobs, LRU first, until `total_bytes <= target`.
    fn evict_locked(
        &self,
        st: &mut State,
        idx: &mut Index,
        target: u64,
        min_idle: Duration,
    ) -> Result<GcReport> {
        let mut report = GcReport::default();
        if st.total_bytes > target {
            let cutoff = now_ms().saturating_sub(min_idle.as_millis() as i64);
            for (d, size) in idx.eviction_candidates(cutoff)? {
                if st.total_bytes <= target {
                    break;
                }
                if st.readers.get(&d).copied().unwrap_or(0) > 0 || st.uploads_of.contains_key(&d) {
                    continue;
                }
                remove_readonly_file(&self.blob_path(&d))?;
                idx.remove_blob(&d)?;
                st.total_bytes = st.total_bytes.saturating_sub(size);
                report.deleted += 1;
                report.freed_bytes += size;
            }
        }
        report.remaining_bytes = st.total_bytes;
        Ok(report)
    }

    // ------------------------------------------------------------------ reads

    /// Is the blob present?
    pub fn has(&self, d: &Digest) -> Result<bool> {
        Ok(lock(&self.inner.index).blob_size(d)?.is_some())
    }

    /// Size of the blob, or `None` if absent.
    pub fn size(&self, d: &Digest) -> Result<Option<u64>> {
        lock(&self.inner.index).blob_size(d)
    }

    /// Digests from `digests` that are not in the store (deduplicated,
    /// sorted).
    pub fn missing_of(&self, digests: &[Digest]) -> Result<Vec<Digest>> {
        let idx = lock(&self.inner.index);
        let mut out = Vec::new();
        for d in digests {
            if idx.blob_size(d)?.is_none() {
                out.push(*d);
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// Blobs referenced by `manifest` that are not in the store.
    pub fn missing(&self, manifest: &Manifest) -> Result<Vec<Digest>> {
        self.missing_of(&manifest.blob_digests())
    }

    /// Opens a blob for reading. The returned reader re-hashes as it is read
    /// and returns an [`io::ErrorKind::InvalidData`] error at end of file if
    /// the content no longer matches the digest (bit rot, tampering). While
    /// the reader is alive, GC will not delete the blob.
    pub fn open(&self, d: &Digest) -> Result<BlobReader> {
        self.open_inner(d, 0, true)
    }

    /// Opens a blob positioned at `offset`, for serving a resumed download.
    /// Such a reader cannot verify the digest (it has not seen the prefix);
    /// the receiving side must verify the complete blob, which
    /// [`Self::finish_upload`] does.
    pub fn open_from(&self, d: &Digest, offset: u64) -> Result<BlobReader> {
        self.open_inner(d, offset, offset == 0)
    }

    fn open_inner(&self, d: &Digest, offset: u64, verify: bool) -> Result<BlobReader> {
        let mut st = lock(&self.inner.state);
        let size = {
            let mut idx = lock(&self.inner.index);
            let Some(size) = idx.blob_size(d)? else {
                return Err(ArtifactError::NotFound(*d));
            };
            touch(&mut idx, d, now_ms())?;
            size
        };
        if offset > size {
            return Err(ArtifactError::Upload(format!(
                "offset {offset} beyond blob size {size}"
            )));
        }
        let mut file = match File::open(self.blob_path(d)) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(ArtifactError::NotFound(*d))
            }
            Err(e) => return Err(e.into()),
        };
        if offset > 0 {
            file.seek(SeekFrom::Start(offset))?;
        }
        *st.readers.entry(*d).or_insert(0) += 1;
        Ok(BlobReader {
            file,
            digest: *d,
            size,
            pos: offset,
            hasher: verify.then(Hasher::new),
            store: self.clone(),
        })
    }

    /// Re-hashes a blob from disk. On mismatch the file is moved to
    /// `quarantine/`, removed from the index (its pins are kept, so a
    /// re-fetched copy is protected again) and `Ok(false)` is returned.
    pub fn verify(&self, d: &Digest) -> Result<bool> {
        let (actual, len) = {
            let mut r = self.open_inner(d, 0, false)?;
            super::digest::hash_reader(&mut r)?
        };
        let size = self.size(d)?;
        if actual == *d && Some(len) == size {
            return Ok(true);
        }
        let mut st = lock(&self.inner.state);
        let mut idx = lock(&self.inner.index);
        if let Some(size) = idx.blob_size(d)? {
            let path = self.blob_path(d);
            if path.exists() {
                quarantine_path(&self.inner.root, &path, &d.hex())?;
            }
            idx.remove_blob(d)?;
            st.total_bytes = st.total_bytes.saturating_sub(size);
        }
        Ok(false)
    }

    /// Stores a manifest's canonical JSON as a blob and returns the manifest
    /// digest (equal to [`Manifest::digest`]).
    pub fn put_manifest(&self, m: &Manifest, pin_owner: Option<&str>) -> Result<Digest> {
        let json = m.to_canonical_json();
        let expected = Digest::of_bytes(&json);
        let (d, _) = self.put_reader_pinned(&json[..], Some(expected), None, pin_owner)?;
        Ok(d)
    }

    /// Loads, verifies and parses a manifest blob.
    pub fn get_manifest(&self, d: &Digest) -> Result<Manifest> {
        let r = self.open(d)?;
        if r.len() > MAX_MANIFEST_BYTES {
            return Err(ArtifactError::InvalidManifest(format!(
                "manifest blob is larger than {MAX_MANIFEST_BYTES} bytes"
            )));
        }
        let mut bytes = Vec::with_capacity(r.len() as usize);
        let mut r = r;
        r.read_to_end(&mut bytes)?;
        Manifest::from_canonical_json(&bytes)
    }

    /// Fails with a disk-full error if `size` more bytes clearly do not fit
    /// on the disk now. An estimate: a write can fail after this passed, and
    /// on some file systems one could succeed although this fails.
    pub fn check_space(&self, size: u64) -> Result<()> {
        match free_space(&self.inner.root) {
            Some(free) if free < size.saturating_add(SPACE_MARGIN) => Err(io::Error::new(
                io::ErrorKind::StorageFull,
                format!("No space left on device: {size} bytes needed, {free} free"),
            )
            .into()),
            _ => Ok(()),
        }
    }

    // ------------------------------------------------------------------- pins

    /// Records that `owner` (e.g. `job:42`, `lease:1001`) needs `d`. Pins are
    /// persistent and may be taken before the blob arrives (pin first, then
    /// fetch, closes the race with GC). Returns whether the blob is present.
    pub fn pin(&self, d: &Digest, owner: &str) -> Result<bool> {
        let mut idx = lock(&self.inner.index);
        let now = now_ms();
        idx.pin(d, owner, now)?;
        touch(&mut idx, d, now)?;
        Ok(idx.blob_size(d)?.is_some())
    }

    /// Pins every blob of a manifest (and the manifest blob itself if
    /// `manifest_digest` is given) to `owner`.
    pub fn pin_manifest(
        &self,
        m: &Manifest,
        manifest_digest: Option<&Digest>,
        owner: &str,
    ) -> Result<()> {
        let mut ds = m.blob_digests();
        ds.extend(manifest_digest);
        self.pin_all(&ds, owner)
    }

    /// Pins every digest in `ds` to `owner` in a single index transaction.
    pub fn pin_all(&self, ds: &[Digest], owner: &str) -> Result<()> {
        lock(&self.inner.index).pin_many(ds, owner, now_ms())
    }

    /// Owners currently pinning `d`, sorted.
    pub fn pin_owners(&self, d: &Digest) -> Result<Vec<String>> {
        lock(&self.inner.index).owners_of(d)
    }

    /// Every distinct pin owner whose name starts with `prefix` (for example
    /// `"candidate:"`), sorted. Used to reconcile pins after a restart.
    pub fn owners_with_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        lock(&self.inner.index).owners_with_prefix(prefix)
    }

    /// Releases every pin held by `owner`; returns how many were removed.
    pub fn unpin(&self, owner: &str) -> Result<usize> {
        lock(&self.inner.index).unpin_owner(owner)
    }

    /// Releases one pin.
    pub fn unpin_one(&self, d: &Digest, owner: &str) -> Result<bool> {
        lock(&self.inner.index).unpin_one(d, owner)
    }

    /// Digests pinned by `owner`, sorted.
    pub fn pins(&self, owner: &str) -> Result<Vec<Digest>> {
        lock(&self.inner.index).pins_of(owner)
    }

    pub fn is_pinned(&self, d: &Digest) -> Result<bool> {
        lock(&self.inner.index).is_pinned(d)
    }

    // --------------------------------------------------------------------- gc

    /// Deletes unpinned blobs, least recently used first, until the store is
    /// at or below the policy target. Never deletes a pinned blob, a blob
    /// with an open [`BlobReader`] (including one being staged), or a blob
    /// accessed within `policy.min_idle`.
    pub fn gc(&self, policy: &GcPolicy) -> Result<GcReport> {
        let mut st = lock(&self.inner.state);
        let mut idx = lock(&self.inner.index);
        let target = policy
            .target_bytes
            .unwrap_or(self.inner.config.max_total_bytes)
            .saturating_sub(st.reserved_bytes);
        self.evict_locked(&mut st, &mut idx, target, policy.min_idle)
    }

    pub fn stats(&self) -> Result<StoreStats> {
        let st = lock(&self.inner.state);
        let idx = lock(&self.inner.index);
        Ok(StoreStats {
            blob_count: idx.blob_count()?,
            total_bytes: st.total_bytes,
            reserved_bytes: st.reserved_bytes,
            active_uploads: st.uploads.len(),
            open_readers: st.readers.values().sum(),
        })
    }

    // ---------------------------------------------------------------- uploads

    /// Starts (or resumes) a resumable upload of a blob of exactly `size`
    /// bytes that must hash to `expected`.
    ///
    /// There is at most one upload per digest started through this method:
    /// if one is already in progress with the same size, its id is returned
    /// and [`Self::upload_offset`] says where to continue (this is how a
    /// single sender resumes after a dropped connection). Callers must not
    /// write to one upload from two senders at once; independent concurrent
    /// senders use [`Self::claim_upload`]. `size` is reserved against the
    /// quota until the upload finishes or is aborted. Uploads do not survive
    /// a restart of the store.
    ///
    /// Callers should check [`Self::has`] first; uploading a blob that is
    /// already present works but wastes the transfer.
    pub fn begin_upload(&self, expected: Digest, size: u64) -> Result<UploadId> {
        self.start_upload(expected, size, "", false)
    }

    /// Starts an upload owned by one sender. Unlike [`Self::begin_upload`],
    /// concurrent senders of the same digest never share an upload: each
    /// gets its own temp file and offset, and whoever finishes first
    /// publishes (the others deduplicate at [`Self::finish_upload`], after
    /// verifying their own bytes).
    ///
    /// An unclaimed upload of the same digest, size and `holder` (one whose
    /// sender called [`Self::release_upload`], e.g. after its connection
    /// dropped) is resumed and claimed again; otherwise a new one starts,
    /// claimed. `holder` names who may resume it (for example `lease:7`):
    /// one holder never sees or continues another's partial uploads.
    pub fn claim_upload(&self, expected: Digest, size: u64, holder: &str) -> Result<UploadId> {
        self.start_upload(expected, size, holder, true)
    }

    fn start_upload(
        &self,
        expected: Digest,
        size: u64,
        holder: &str,
        claim: bool,
    ) -> Result<UploadId> {
        let limit = self.effective_limit(None);
        if size > limit {
            return Err(ArtifactError::TooLarge { limit });
        }
        let mut st = lock(&self.inner.state);
        for id in st.uploads_of.get(&expected).into_iter().flatten() {
            let h = &st.uploads[id];
            if h.holder != holder {
                continue;
            }
            if !claim {
                if h.size != size {
                    return Err(ArtifactError::Upload(format!(
                        "an upload of {expected} with size {} is already in progress (asked for {size})",
                        h.size
                    )));
                }
                return Ok(*id);
            }
            if h.size == size && !h.claimed.load(Ordering::Relaxed) {
                h.claimed.store(true, Ordering::Relaxed);
                return Ok(*id);
            }
        }
        {
            let mut idx = lock(&self.inner.index);
            self.make_room_locked(&mut st, &mut idx, size, self.inner.config.eviction_min_idle)?;
        }
        let tmp = self.create_temp()?;
        let id = UploadId::random();
        let handle = Arc::new(UploadHandle {
            id,
            expected,
            size,
            holder: holder.to_string(),
            claimed: AtomicBool::new(claim),
            inner: Mutex::new(UploadInner {
                tmp: Some(tmp),
                hasher: Hasher::new(),
                offset: 0,
                last_activity: Instant::now(),
            }),
        });
        st.reserved_bytes += size;
        st.uploads.insert(id, handle);
        st.uploads_of.entry(expected).or_default().push(id);
        Ok(id)
    }

    /// Gives up a sender's claim on an upload (its connection ended) while
    /// keeping the bytes received, so the same holder can resume it with
    /// [`Self::claim_upload`]. Unknown ids are ignored.
    pub fn release_upload(&self, id: &UploadId) {
        if let Some(h) = lock(&self.inner.state).uploads.get(id) {
            h.claimed.store(false, Ordering::Relaxed);
        }
    }

    /// Aborts every upload of `holder` that no sender currently claims;
    /// returns how many. For holders that can never resume (an ended
    /// lease), so their quota reservations are released at once.
    pub fn abort_unclaimed_uploads_of(&self, holder: &str) -> usize {
        let ids: Vec<UploadId> = lock(&self.inner.state)
            .uploads
            .values()
            .filter(|h| h.holder == holder && !h.claimed.load(Ordering::Relaxed))
            .map(|h| h.id)
            .collect();
        ids.iter()
            .filter(|id| self.abort_upload(id).is_ok())
            .count()
    }

    fn upload_handle(&self, id: &UploadId) -> Result<Arc<UploadHandle>> {
        lock(&self.inner.state)
            .uploads
            .get(id)
            .cloned()
            .ok_or_else(|| ArtifactError::Upload(format!("unknown or finished upload {id}")))
    }

    /// Writes `data` at `offset` of an upload and returns the new offset.
    ///
    /// The *sequential-or-verified-prefix* rule: let `cur` be the bytes
    /// received so far.
    /// * `offset == cur`: appended.
    /// * `offset > cur`: rejected (a gap; the store never holds holes).
    /// * `offset < cur`: the part of `data` below `cur` must be byte-equal to
    ///   what was already received (it is read back and compared); the rest
    ///   is appended. A disagreeing overlap is rejected and nothing is
    ///   written. This makes retransmissions after a lost acknowledgement
    ///   safe and idempotent.
    /// * `offset + len > size`: rejected.
    pub fn write_at(&self, id: &UploadId, offset: u64, data: &[u8]) -> Result<u64> {
        let h = self.upload_handle(id)?;
        let mut guard = lock(&h.inner);
        let u = &mut *guard;
        let cur = u.offset;
        let Some(tmp) = u.tmp.as_mut() else {
            return Err(ArtifactError::Upload(format!("upload {id} was closed")));
        };
        let end = offset
            .checked_add(data.len() as u64)
            .filter(|&e| e <= h.size)
            .ok_or_else(|| {
                ArtifactError::Upload(format!(
                    "write of {} bytes at offset {offset} exceeds declared size {}",
                    data.len(),
                    h.size
                ))
            })?;
        if offset > cur {
            return Err(ArtifactError::Upload(format!(
                "gap: write at offset {offset} but only {cur} bytes received"
            )));
        }
        let overlap = (end.min(cur) - offset) as usize;
        if overlap > 0 {
            let f = tmp.file();
            f.seek(SeekFrom::Start(offset))?;
            let mut buf = vec![0u8; IO_BUF_SIZE.min(overlap)];
            let mut checked = 0usize;
            while checked < overlap {
                let n = buf.len().min(overlap - checked);
                f.read_exact(&mut buf[..n])?;
                if buf[..n] != data[checked..checked + n] {
                    f.seek(SeekFrom::Start(cur))?;
                    return Err(ArtifactError::Upload(format!(
                        "overlapping write at offset {offset} disagrees with bytes already received"
                    )));
                }
                checked += n;
            }
        }
        let new = &data[overlap..];
        if !new.is_empty() {
            let f = tmp.file();
            f.seek(SeekFrom::Start(cur))?;
            f.write_all(new)?;
            u.hasher.update(new);
            u.offset = cur + new.len() as u64;
        }
        u.last_activity = Instant::now();
        Ok(u.offset)
    }

    /// Bytes received so far by an upload.
    pub fn upload_offset(&self, id: &UploadId) -> Result<u64> {
        Ok(self.upload_status(id)?.offset)
    }

    pub fn upload_status(&self, id: &UploadId) -> Result<UploadStatus> {
        let h = self.upload_handle(id)?;
        let u = lock(&h.inner);
        Ok(UploadStatus {
            expected: h.expected,
            size: h.size,
            offset: u.offset,
        })
    }

    /// Completes an upload: requires all `size` bytes, verifies the digest,
    /// fsyncs and publishes (deduplicating if the blob appeared meanwhile).
    /// On a digest mismatch the upload is discarded and its temp file
    /// deleted. If not all bytes have arrived, the upload is kept and an
    /// error is returned. `pin_owner` pins atomically with publication.
    pub fn finish_upload(&self, id: &UploadId, pin_owner: Option<&str>) -> Result<(Digest, u64)> {
        let h = self.upload_handle(id)?;
        let mut u = lock(&h.inner);
        if u.tmp.is_none() {
            return Err(ArtifactError::Upload(format!("upload {id} was closed")));
        }
        if u.offset != h.size {
            return Err(ArtifactError::Upload(format!(
                "upload {id} incomplete: {} of {} bytes received",
                u.offset, h.size
            )));
        }
        let (actual, _) = u.hasher.clone().finish();
        if actual != h.expected {
            let tmp = u.tmp.take();
            drop(u);
            self.forget_upload(&h);
            drop(tmp);
            return Err(ArtifactError::DigestMismatch {
                expected: h.expected,
                actual,
            });
        }
        let mut tmp = u.tmp.take().expect("checked above");
        if self.inner.config.durable {
            tmp.file().sync_all()?;
        }
        let mut st = lock(&self.inner.state);
        if !Self::forget_upload_locked(&mut st, &h) {
            // Aborted concurrently; the TempFile guard deletes the data.
            return Err(ArtifactError::Upload(format!("upload {id} was aborted")));
        }
        self.publish_locked(&mut st, tmp, h.expected, h.size, pin_owner)?;
        Ok((h.expected, h.size))
    }

    /// Removes the upload from the tables and releases its reservation.
    /// Returns false if it was already gone.
    fn forget_upload_locked(st: &mut State, h: &UploadHandle) -> bool {
        if st.uploads.remove(&h.id).is_none() {
            return false;
        }
        if let Some(ids) = st.uploads_of.get_mut(&h.expected) {
            ids.retain(|i| *i != h.id);
            if ids.is_empty() {
                st.uploads_of.remove(&h.expected);
            }
        }
        st.reserved_bytes = st.reserved_bytes.saturating_sub(h.size);
        true
    }

    fn forget_upload(&self, h: &UploadHandle) -> bool {
        Self::forget_upload_locked(&mut lock(&self.inner.state), h)
    }

    /// Discards an upload and its temp file. Unknown ids are an error.
    pub fn abort_upload(&self, id: &UploadId) -> Result<()> {
        let h = self.upload_handle(id)?;
        self.forget_upload(&h);
        let tmp = lock(&h.inner).tmp.take();
        drop(tmp);
        Ok(())
    }

    /// Aborts uploads with no write for at least `idle`; returns how many.
    /// Call periodically so abandoned uploads do not hold quota forever.
    pub fn expire_uploads(&self, idle: Duration) -> usize {
        let handles: Vec<Arc<UploadHandle>> =
            lock(&self.inner.state).uploads.values().cloned().collect();
        let mut n = 0;
        for h in handles {
            let stale = lock(&h.inner).last_activity.elapsed() >= idle;
            if stale && self.abort_upload(&h.id).is_ok() {
                n += 1;
            }
        }
        n
    }

    fn release_reader(&self, d: &Digest) {
        let mut st = lock(&self.inner.state);
        if let Some(c) = st.readers.get_mut(d) {
            *c -= 1;
            if *c == 0 {
                st.readers.remove(d);
            }
        }
    }

    /// The on-disk path of a blob, for the staging code's copy-on-write
    /// clone. Never hand this to anything that might hard-link or write it.
    #[allow(dead_code)]
    pub(crate) fn blob_path_for_staging(&self, d: &Digest) -> PathBuf {
        self.blob_path(d)
    }
}

/// Brings the index in line with the files under `blobs/` (see
/// [`BlobStore::open_dir`]).
fn reconcile(root: &Path, index: &mut Index) -> Result<()> {
    let base = root.join("blobs").join("sha256");
    let mut on_disk: HashMap<Digest, u64> = HashMap::new();
    for fan in fs::read_dir(&base)? {
        let fan = fan?;
        let fan_name = fan.file_name().to_string_lossy().into_owned();
        let fan_ok = fan.file_type()?.is_dir() && fan_name.len() == 2;
        if !fan_ok {
            quarantine_path(root, &fan.path(), &fan_name)?;
            continue;
        }
        for f in fs::read_dir(fan.path())? {
            let f = f?;
            let name = f.file_name().to_string_lossy().into_owned();
            let ft = f.file_type()?; // does not follow symlinks
            match Digest::from_hex(&format!("{fan_name}{name}")) {
                Ok(d) if ft.is_file() => {
                    on_disk.insert(d, f.metadata()?.len());
                }
                _ => quarantine_path(root, &f.path(), &format!("{fan_name}{name}"))?,
            }
        }
    }
    let now = now_ms();
    for (d, _) in index.all_blobs()? {
        if on_disk.remove(&d).is_none() {
            index.remove_blob(&d)?;
        }
    }
    for (d, size) in on_disk {
        index.insert_blob(&d, size, now)?;
    }
    Ok(())
}

/// Moves a file or directory into `quarantine/` under a unique name.
fn quarantine_path(root: &Path, path: &Path, label: &str) -> Result<()> {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let safe: String = label
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .take(80)
        .collect();
    let dst = root.join("quarantine").join(format!(
        "{safe}.{}.{}.{}",
        now_ms(),
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    fs::rename(path, dst)?;
    Ok(())
}

async fn run_blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| ArtifactError::Io(io::Error::other(format!("blocking task failed: {e}"))))?
}

/// A reader over one blob. Holds a GC guard for the blob until dropped.
///
/// When opened with [`BlobStore::open`], it hashes everything it returns and
/// fails the read that reaches end of file with [`io::ErrorKind::InvalidData`]
/// if the content or length does not match. Consumers must therefore read to
/// EOF (as `io::copy` and `read_to_end` do) to get the guarantee.
pub struct BlobReader {
    file: File,
    digest: Digest,
    size: u64,
    pos: u64,
    hasher: Option<Hasher>,
    store: BlobStore,
}

impl BlobReader {
    pub fn digest(&self) -> &Digest {
        &self.digest
    }

    /// Size of the whole blob (not of the remaining part).
    pub fn len(&self) -> u64 {
        self.size
    }

    pub fn is_empty(&self) -> bool {
        self.size == 0
    }

    #[allow(dead_code)]
    pub(crate) fn file(&self) -> &File {
        &self.file
    }
}

impl Read for BlobReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.file.read(buf)?;
        self.pos += n as u64;
        if self.hasher.is_some() && self.pos > self.size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("blob {} is longer than its recorded size", self.digest),
            ));
        }
        if let Some(h) = self.hasher.as_mut() {
            if n > 0 {
                h.update(&buf[..n]);
            } else {
                let h = self.hasher.take().expect("present");
                let (actual, len) = h.finish();
                if actual != self.digest || len != self.size {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "blob {} is corrupt on disk (hashes to {actual}); run verify() to quarantine it",
                            self.digest
                        ),
                    ));
                }
            }
        }
        Ok(n)
    }
}

impl Drop for BlobReader {
    fn drop(&mut self) {
        self.store.release_reader(&self.digest);
    }
}
