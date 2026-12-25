//! Client side of the 1.1 data protocol (see `docs/TRANSFER_PROTOCOL.md`).
//!
//! Large bytes never travel in JSON control frames. Each transfer opens its
//! own TLS connection to the coordinator (same pinned fingerprint), starts
//! with [`Msg::HelloData`], then alternates small JSON request frames with
//! raw length-prefixed chunks of at most [`MAX_CHUNK`] bytes (a zero-length
//! chunk ends a stream).
//!
//! Used by `cmesh submit --input` (upload inputs straight from the user's
//! files, without copying them into a local store), by `cmesh fetch`
//! (download outputs into a directory, never outside it) and by workers
//! (download inputs into, and upload outputs from, their local
//! [`BlobStore`]).

use std::collections::HashMap;
use std::fs;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use tokio::io::{ReadHalf, WriteHalf};

use crate::artifacts::{
    hash_reader, BlobStore, Digest, Entry, Hasher, Manifest, RelPath, MAX_MANIFEST_BYTES,
};
use crate::client::ServerError;
use crate::protocol::{
    read_chunk, read_msg, send_msg, write_chunk, DataPurpose, Msg, MAX_CHUNK, MAX_MISSING_DIGESTS,
    PROTOCOL_VERSION,
};
use crate::transport::{self, ClientStream};

/// How long to wait for the coordinator's answer to `HelloData` (it may
/// queue the connection while its data-connection limit is reached).
const HELLO_TIMEOUT: Duration = Duration::from_secs(60);
/// How long to wait for any single reply frame or chunk.
const READ_TIMEOUT: Duration = Duration::from_secs(120);

/// Where and as whom to open data connections. Cheap to clone; every
/// [`DataConn`] opened from it is a separate TLS connection.
#[derive(Clone, Debug)]
pub struct Connector {
    pub addr: String,
    pub fingerprint: String,
    pub token: String,
    pub purpose: DataPurpose,
}

impl Connector {
    pub async fn connect(&self) -> Result<DataConn> {
        DataConn::connect(self).await
    }
}

/// One open data connection.
pub struct DataConn {
    rd: ReadHalf<ClientStream>,
    wr: WriteHalf<ClientStream>,
    buf: Vec<u8>,
}

/// How a [`DataConn::put`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PutOutcome {
    /// Payload bytes actually sent (0 when the hub already had the blob or
    /// the whole upload had already arrived in an earlier attempt).
    pub sent: u64,
}

/// Retries of a data connection the coordinator refused as busy (too many
/// connections), with exponential backoff from [`BUSY_BACKOFF`]: about 6 s
/// in total before giving up.
const BUSY_RETRIES: u32 = 5;
const BUSY_BACKOFF: Duration = Duration::from_millis(200);

impl DataConn {
    /// Opens a data connection. A `coordinator busy` refusal is retried up
    /// to [`BUSY_RETRIES`] times with exponential backoff; any other
    /// failure is returned at once.
    pub async fn connect(c: &Connector) -> Result<Self> {
        let mut attempt = 0;
        loop {
            match Self::connect_once(c).await {
                Err(e) if attempt < BUSY_RETRIES && is_busy(&e) => {
                    tokio::time::sleep(BUSY_BACKOFF * 2u32.pow(attempt)).await;
                    attempt += 1;
                }
                r => return r,
            }
        }
    }

    async fn connect_once(c: &Connector) -> Result<Self> {
        let stream = transport::connect(&c.addr, &c.fingerprint).await?;
        let (rd, wr) = tokio::io::split(stream);
        let mut conn = DataConn {
            rd,
            wr,
            buf: Vec::new(),
        };
        let hello = Msg::HelloData {
            version: PROTOCOL_VERSION,
            token: c.token.clone(),
            purpose: c.purpose.clone(),
        };
        send_msg(&mut conn.wr, &hello).await?;
        match tokio::time::timeout(HELLO_TIMEOUT, read_msg(&mut conn.rd)).await {
            Ok(Ok(Some(Msg::Welcome { .. }))) => Ok(conn),
            Ok(Ok(Some(Msg::Rejected { reason }))) => {
                if reason.starts_with(crate::hub::BUSY) {
                    return Err(Busy(reason).into());
                }
                bail!("coordinator rejected data connection: {reason}")
            }
            Ok(Ok(Some(Msg::Error { message }))) => Err(ServerError(message).into()),
            Ok(Ok(other)) => bail!("unexpected data handshake reply: {other:?}"),
            Ok(Err(e)) => Err(e.context("data handshake failed")),
            Err(_) => bail!("coordinator did not answer the data handshake"),
        }
    }

    async fn reply(&mut self) -> Result<Msg> {
        match tokio::time::timeout(READ_TIMEOUT, read_msg(&mut self.rd)).await {
            Ok(Ok(Some(Msg::Error { message }))) => Err(ServerError(message).into()),
            Ok(Ok(Some(m))) => Ok(m),
            Ok(Ok(None)) => bail!("coordinator closed the data connection"),
            Ok(Err(e)) => Err(e),
            Err(_) => bail!("coordinator did not answer within {READ_TIMEOUT:?}"),
        }
    }

    async fn request(&mut self, msg: Msg) -> Result<Msg> {
        send_msg(&mut self.wr, &msg).await?;
        self.reply().await
    }

    /// Digests from `digests` the hub does not have (sorted, deduplicated).
    pub async fn missing(&mut self, digests: &[Digest]) -> Result<Vec<Digest>> {
        let mut out = Vec::new();
        for batch in digests.chunks(MAX_MISSING_DIGESTS) {
            match self
                .request(Msg::Missing {
                    digests: batch.to_vec(),
                })
                .await?
            {
                Msg::MissingReply { missing } => out.extend(missing),
                other => bail!("unexpected reply to missing: {other:?}"),
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// Uploads one blob (or manifest) of `size` bytes. `open(offset)` must
    /// return a reader positioned at `offset` of the content; it is only
    /// called if the hub lacks the blob, with the resume offset the hub
    /// reported. Exactly `size - offset` bytes are sent; the hub verifies the
    /// digest of the whole blob. `progress` is called with each chunk's size.
    pub async fn put<O>(
        &mut self,
        digest: Digest,
        size: u64,
        manifest: bool,
        open: O,
        progress: &mut (dyn FnMut(u64) + Send),
    ) -> Result<PutOutcome>
    where
        O: FnOnce(u64) -> io::Result<Box<dyn Read + Send>> + Send + 'static,
    {
        let req = if manifest {
            Msg::PutManifest { digest, size }
        } else {
            Msg::PutBlob { digest, size }
        };
        let offset = match self.request(req).await? {
            Msg::Stored { .. } => return Ok(PutOutcome { sent: 0 }),
            Msg::UploadOffset { offset } if offset <= size => offset,
            other => bail!("unexpected reply to upload: {other:?}"),
        };
        let mut reader = Some(
            tokio::task::spawn_blocking(move || open(offset))
                .await
                .map_err(|e| anyhow!("reader task failed: {e}"))??,
        );
        let mut remaining = size - offset;
        let mut sent = 0u64;
        let mut buf = Vec::with_capacity(MAX_CHUNK);
        // A local failure (the source shrank, a read error) leaves the hub
        // waiting for more chunks: the connection is unusable, so return at
        // once. The hub only answers before the end to refuse the rest, so
        // stop sending then. A failed *write* usually means the same: read
        // the `Error` frame that explains it.
        let mut answer = std::pin::pin!(read_msg(&mut self.rd));
        let mut write_failed = None;
        while remaining > 0 {
            let want = remaining.min(MAX_CHUNK as u64) as usize;
            let mut r = reader.take().expect("reader present");
            let mut b = std::mem::take(&mut buf);
            let (r, b, n) = tokio::task::spawn_blocking(move || {
                b.clear();
                b.resize(want, 0);
                let n = read_full(&mut r, &mut b)?;
                io::Result::Ok((r, b, n))
            })
            .await
            .map_err(|e| anyhow!("reader task failed: {e}"))??;
            reader = Some(r);
            buf = b;
            if n < want {
                bail!(
                    "source of {digest} ended {} bytes early (did the file change while \
                     uploading?)",
                    remaining - n as u64
                );
            }
            let written = tokio::select! {
                biased;
                early = &mut answer => return Err(refused(early)),
                w = write_chunk(&mut self.wr, &buf[..n]) => w,
            };
            if let Err(e) = written {
                write_failed = Some(e);
                break;
            }
            remaining -= n as u64;
            sent += n as u64;
            progress(n as u64);
        }
        if write_failed.is_none() {
            if let Err(e) = write_chunk(&mut self.wr, &[]).await {
                write_failed = Some(e);
            }
        }
        if let Some(e) = write_failed {
            return match tokio::time::timeout(Duration::from_secs(5), answer).await {
                Ok(Ok(Some(Msg::Error { message }))) => Err(ServerError(message).into()),
                _ => Err(e),
            };
        }
        match tokio::time::timeout(READ_TIMEOUT, answer).await {
            Ok(Ok(Some(Msg::Stored { .. }))) => Ok(PutOutcome { sent }),
            Ok(other) => Err(refused(other)),
            Err(_) => bail!("coordinator did not answer within {READ_TIMEOUT:?}"),
        }
    }

    /// Starts downloading a blob (or manifest) from `offset`. Returns the
    /// blob's total size; then call [`Self::next_chunk`] until it returns
    /// false.
    pub async fn get_begin(&mut self, digest: Digest, manifest: bool, offset: u64) -> Result<u64> {
        let req = if manifest {
            Msg::GetManifest { digest, offset }
        } else {
            Msg::GetBlob { digest, offset }
        };
        match self.request(req).await? {
            Msg::Sending { size, offset: o } if o == offset && offset <= size => Ok(size),
            other => bail!("unexpected reply to download: {other:?}"),
        }
    }

    /// The next chunk of a download started with [`Self::get_begin`], or
    /// `None` at the end of the stream.
    pub async fn next_chunk(&mut self) -> Result<Option<&[u8]>> {
        let more = tokio::time::timeout(READ_TIMEOUT, read_chunk(&mut self.rd, &mut self.buf))
            .await
            .map_err(|_| anyhow!("download stalled for {READ_TIMEOUT:?}"))??;
        Ok(more.then_some(&self.buf[..]))
    }

    /// Downloads a whole manifest into memory and verifies it.
    pub async fn get_manifest(&mut self, digest: Digest) -> Result<Manifest> {
        let size = self.get_begin(digest, true, 0).await?;
        if size > MAX_MANIFEST_BYTES {
            bail!("manifest {digest} is {size} bytes, larger than {MAX_MANIFEST_BYTES}");
        }
        let mut bytes = Vec::with_capacity(size as usize);
        while let Some(c) = self.next_chunk().await? {
            if bytes.len() + c.len() > size as usize {
                bail!("hub sent more than the announced {size} bytes of {digest}");
            }
            bytes.extend_from_slice(c);
        }
        if Digest::of_bytes(&bytes) != digest {
            bail!("manifest {digest} arrived corrupted (digest mismatch)");
        }
        Ok(Manifest::from_canonical_json(&bytes)?)
    }
}

/// The error for an answer to an upload that is not `Stored`.
fn refused(answer: Result<Option<Msg>>) -> anyhow::Error {
    match answer {
        Ok(Some(Msg::Error { message })) => ServerError(message).into(),
        Ok(Some(other)) => anyhow!("unexpected reply to upload: {other:?}"),
        Ok(None) => anyhow!("coordinator closed the data connection"),
        Err(e) => e,
    }
}

/// The coordinator refused a data connection because too many are open.
#[derive(Debug)]
pub struct Busy(pub String);

impl std::fmt::Display for Busy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "coordinator rejected data connection: {}", self.0)
    }
}

impl std::error::Error for Busy {}

fn is_busy(e: &anyhow::Error) -> bool {
    e.downcast_ref::<Busy>().is_some()
}

/// Did the coordinator say it refused because its disk is full? (Up to
/// 1.5.0 it does not, so this is false.)
pub fn is_disk_full(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<ServerError>()
            .is_some_and(|s| s.0.starts_with(crate::hub::DISK_FULL))
    })
}

/// Reads until `buf` is full or EOF; returns the bytes read.
fn read_full(r: &mut dyn Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match r.read(&mut buf[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}

// ---------------------------------------------------------------- workers

/// Downloads blob (or manifest) `digest` from the hub into `store`, pinned
/// to `owner` as it is published. Verified by the store before publication.
/// A dropped connection is retried (up to 3 attempts, reconnecting through
/// `connector`) and resumes from the bytes already received.
pub async fn download_into_store(
    conn: &mut DataConn,
    connector: &Connector,
    store: &BlobStore,
    digest: Digest,
    manifest: bool,
    owner: &str,
) -> Result<u64> {
    let mut size_known: Option<u64> = None;
    let mut last_err = None;
    // Unless the download is published, its store session is aborted: on
    // a final failure and when this future is dropped (task cancelled or
    // timed out, session lost). Otherwise its quota reservation and temp
    // file stayed until the worker restarted (1.2.1).
    let mut guard = AbortUpload {
        store,
        id: None,
        armed: true,
    };
    for attempt in 0..3 {
        if attempt > 0 {
            match connector.connect().await {
                Ok(c) => *conn = c,
                Err(e) => {
                    last_err = Some(e);
                    tokio::time::sleep(Duration::from_millis(200 << attempt)).await;
                    continue;
                }
            }
        }
        match download_once(
            conn,
            store,
            digest,
            manifest,
            owner,
            &mut size_known,
            &mut guard.id,
        )
        .await
        {
            Ok(n) => {
                guard.armed = false;
                return Ok(n);
            }
            // The hub refused (not authorised, not found): retrying won't help.
            Err(e) if e.downcast_ref::<ServerError>().is_some() => return Err(e),
            Err(e) => last_err = Some(e),
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow!("download failed")))
}

/// Aborts a worker's download session in `store` when dropped while armed.
struct AbortUpload<'a> {
    store: &'a BlobStore,
    id: Option<crate::artifacts::UploadId>,
    armed: bool,
}

impl Drop for AbortUpload<'_> {
    fn drop(&mut self) {
        if let (true, Some(id)) = (self.armed, self.id.take()) {
            // Unknown once finished or discarded: nothing to free then.
            let _ = self.store.abort_upload(&id);
        }
    }
}

async fn download_once(
    conn: &mut DataConn,
    store: &BlobStore,
    digest: Digest,
    manifest: bool,
    owner: &str,
    size_known: &mut Option<u64>,
    session: &mut Option<crate::artifacts::UploadId>,
) -> Result<u64> {
    let start = match *size_known {
        Some(size) => {
            let s = store.clone();
            tokio::task::spawn_blocking(move || {
                let id = s.begin_upload(digest, size)?;
                s.upload_offset(&id)
            })
            .await??
        }
        None => 0,
    };
    let size = conn.get_begin(digest, manifest, start).await?;
    *size_known = Some(size);
    let s = store.clone();
    let id = tokio::task::spawn_blocking(move || s.begin_upload(digest, size)).await??;
    *session = Some(id);
    let mut pos = start;
    while let Some(chunk) = conn.next_chunk().await? {
        let data = chunk.to_vec();
        let s = store.clone();
        pos = tokio::task::spawn_blocking(move || s.write_at(&id, pos, &data)).await??;
    }
    let s = store.clone();
    let owner = owner.to_string();
    match tokio::task::spawn_blocking(move || s.finish_upload(&id, Some(&owner))).await? {
        Ok((_, n)) => Ok(n),
        Err(e) => {
            // A corrupt transfer is discarded by the store; start over.
            *size_known = None;
            Err(e.into())
        }
    }
}

/// Uploads blob (or manifest) `digest` from `store` to the hub.
pub async fn upload_from_store(
    conn: &mut DataConn,
    store: &BlobStore,
    digest: Digest,
    manifest: bool,
) -> Result<u64> {
    let size = store
        .size(&digest)?
        .ok_or_else(|| anyhow!("blob {digest} vanished from the local store"))?;
    let s = store.clone();
    let open = move |offset: u64| -> io::Result<Box<dyn Read + Send>> {
        let r = s.open_from(&digest, offset).map_err(io::Error::other)?;
        Ok(Box::new(r))
    };
    Ok(conn
        .put(digest, size, manifest, open, &mut |_| {})
        .await?
        .sent)
}

// ----------------------------------------------------------- admin inputs

/// One `--input PATH[:DEST]` argument.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputArg {
    pub local: PathBuf,
    /// Where it appears in the workspace.
    pub dest: RelPath,
}

/// Parses `PATH[:DEST]`. The split is at the **last** `:`, except that a
/// Windows drive path (`C:\x`, `C:/x`) is never split after its drive
/// letter. A local path that contains a colon needs an explicit `:DEST`. `DEST` must
/// be a valid relative path (no `..`, not absolute; see
/// `docs/ARTIFACT_STORE.md`); it defaults to the last component of `PATH`.
pub fn parse_input_arg(s: &str) -> Result<InputArg> {
    let (local, dest) = match s.rsplit_once(':') {
        // `C:\x` / `C:/x` is a Windows drive path, not `C` + DEST.
        Some((l, d))
            if !l.is_empty()
                && !(l.len() == 1
                    && l.as_bytes()[0].is_ascii_alphabetic()
                    && (d.starts_with('\\') || d.starts_with('/'))) =>
        {
            (l, Some(d))
        }
        _ => (s, None),
    };
    if local.is_empty() {
        bail!("--input {s:?}: empty path");
    }
    let local = PathBuf::from(local);
    let dest = match dest {
        Some(d) => RelPath::parse(d).with_context(|| format!("--input {s:?}: bad DEST"))?,
        None => {
            let name = match local.file_name() {
                Some(n) => n.to_os_string(),
                None => fs::canonicalize(&local)
                    .with_context(|| format!("--input {}", local.display()))?
                    .file_name()
                    .map(|n| n.to_os_string())
                    .ok_or_else(|| anyhow!("--input {s:?}: give a DEST (PATH:DEST)"))?,
            };
            let name = name
                .to_str()
                .ok_or_else(|| anyhow!("--input {s:?}: name is not UTF-8; give a DEST"))?;
            RelPath::parse(name).with_context(|| format!("--input {s:?}: give a valid DEST"))?
        }
    };
    Ok(InputArg { local, dest })
}

/// Inputs hashed into a manifest, with where each blob's bytes come from.
pub struct PreparedInputs {
    pub manifest: Manifest,
    /// One local source file per distinct blob.
    pub sources: HashMap<Digest, PathBuf>,
}

/// Walks and hashes every input (never following symlinks) into a manifest.
/// Nothing is copied: the bytes are read again from the same files when
/// uploading, and the hub rejects a file that changed in between.
pub fn prepare_inputs(inputs: &[InputArg]) -> Result<PreparedInputs> {
    let mut entries = Vec::new();
    let mut sources = HashMap::new();
    let mut add = |native: &Path, rel: RelPath| -> Result<()> {
        let f = crate::artifacts::open_nofollow(native)
            .with_context(|| format!("reading {}", native.display()))?;
        let md = f.metadata()?;
        if !md.is_file() {
            bail!("{} is not a regular file", native.display());
        }
        let (digest, size) =
            hash_reader(f).with_context(|| format!("hashing {}", native.display()))?;
        sources
            .entry(digest)
            .or_insert_with(|| native.to_path_buf());
        entries.push(Entry {
            digest,
            executable: crate::artifacts::is_executable(&md),
            path: rel,
            size,
        });
        Ok(())
    };
    for i in inputs {
        let md = fs::symlink_metadata(&i.local)
            .with_context(|| format!("--input {}", i.local.display()))?;
        if md.file_type().is_symlink() {
            bail!(
                "--input {}: is a symlink (symlinks are never followed; name the target)",
                i.local.display()
            );
        } else if md.is_file() {
            add(&i.local, i.dest.clone())?;
        } else if md.is_dir() {
            let mut files = Vec::new();
            crate::artifacts::walk(&i.local, None, &mut files, &mut |_| true)
                .with_context(|| format!("--input {}", i.local.display()))?;
            for (native, rel) in files {
                add(&native, i.dest.join(&rel)?)?;
            }
        } else {
            bail!("--input {}: not a file or directory", i.local.display());
        }
    }
    let manifest = Manifest::new(entries).context("inputs")?;
    Ok(PreparedInputs { manifest, sources })
}

/// What [`upload_inputs`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UploadReport {
    pub manifest: Digest,
    pub files: usize,
    pub total_bytes: u64,
    /// Bytes sent over the network.
    pub uploaded_bytes: u64,
    /// Bytes the hub already had (deduplicated per whole file).
    pub skipped_bytes: u64,
}

/// Uploads every blob of `p` the hub lacks, then the manifest. `progress`
/// gets `(bytes_sent_so_far, bytes_to_send)`.
pub async fn upload_inputs(
    conn: &mut DataConn,
    p: &PreparedInputs,
    progress: &mut (dyn FnMut(u64, u64) + Send),
) -> Result<UploadReport> {
    let json = p.manifest.to_canonical_json();
    let md = Digest::of_bytes(&json);
    let mut all = p.manifest.blob_digests();
    all.push(md);
    let missing = conn.missing(&all).await?;
    let sizes: HashMap<Digest, u64> = p
        .manifest
        .entries()
        .iter()
        .map(|e| (e.digest, e.size))
        .collect();
    let to_send: u64 = missing.iter().filter_map(|d| sizes.get(d)).sum();
    let unique_total: u64 = sizes.values().sum();
    let mut sent_total = 0u64;
    for d in missing.iter().filter(|d| **d != md) {
        let path = p.sources[d].clone();
        let size = sizes[d];
        let open = move |offset: u64| -> io::Result<Box<dyn Read + Send>> {
            let mut f = crate::artifacts::open_nofollow(&path).map_err(io::Error::other)?;
            f.seek(SeekFrom::Start(offset))?;
            Ok(Box::new(f))
        };
        let mut tick = |n: u64| {
            sent_total += n;
            progress(sent_total, to_send);
        };
        conn.put(*d, size, false, open, &mut tick)
            .await
            .with_context(|| format!("uploading {}", p.sources[d].display()))?;
    }
    if missing.contains(&md) {
        let bytes = json.clone();
        let open = move |offset: u64| -> io::Result<Box<dyn Read + Send>> {
            Ok(Box::new(io::Cursor::new(bytes[offset as usize..].to_vec())))
        };
        conn.put(md, json.len() as u64, true, open, &mut |_| {})
            .await
            .context("uploading the input manifest")?;
    }
    Ok(UploadReport {
        manifest: md,
        files: p.manifest.len(),
        total_bytes: p.manifest.total_size(),
        uploaded_bytes: sent_total,
        skipped_bytes: unique_total.saturating_sub(sent_total),
    })
}

// ------------------------------------------------------------ admin fetch

/// What [`fetch_outputs`] wrote.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FetchReport {
    pub files: usize,
    pub bytes: u64,
}

/// Downloads the outputs manifest `digest` and writes every file below
/// `dest` (created if needed), verifying each digest. Never writes outside
/// `dest`: manifest paths cannot contain `..` or be absolute, and existing
/// symlinks below `dest` are refused, not followed. Existing files are an
/// error unless `force`.
pub async fn fetch_outputs(
    conn: &mut DataConn,
    digest: Digest,
    root: &SafeDir,
    force: bool,
) -> Result<FetchReport> {
    let manifest = conn.get_manifest(digest).await?;
    let mut report = FetchReport::default();
    let mut written = WrittenFiles::new();
    for e in manifest.entries() {
        fetch_file(conn, e, root, &e.path, force, &mut written).await?;
        report.files += 1;
        report.bytes += e.size;
    }
    Ok(report)
}

/// Files written by one fetch, by on-disk identity: two manifest paths the
/// filesystem maps to one file (Unicode NFC/NFD on macOS) must not silently
/// overwrite each other, even with `--force`.
type WrittenFiles = std::collections::HashSet<(u64, u64)>;

/// Downloads the blob of `e` to `path` below `root`, verified before it
/// gets its final name.
async fn fetch_file(
    conn: &mut DataConn,
    e: &Entry,
    root: &SafeDir,
    path: &RelPath,
    force: bool,
    written: &mut WrittenFiles,
) -> Result<()> {
    if root.file_id(path).is_some_and(|id| written.contains(&id)) {
        bail!(
            "{path}: this filesystem treats the name as the same file as another output \
             (Unicode normalisation or case folding); refusing to merge \
             them. Fetch to a filesystem that distinguishes them (e.g. Linux ext4)"
        );
    }
    let mut out = root.open_file(path, force)?;
    let size = conn.get_begin(e.digest, false, 0).await?;
    if size != e.size {
        bail!("{path}: hub has {size} bytes, manifest says {}", e.size);
    }
    let mut h = Hasher::new();
    while let Some(c) = conn.next_chunk().await? {
        if h.len() + c.len() as u64 > size {
            bail!("{path}: hub sent more than {size} bytes");
        }
        h.update(c);
        out.file.write_all(c)?;
    }
    let (actual, n) = h.finish();
    if actual != e.digest || n != size {
        bail!("{path}: download corrupted (digest mismatch)");
    }
    out.finish(e.executable)?;
    written.extend(root.file_id(path));
    Ok(())
}

/// A directory that files are written into without ever leaving it.
pub struct SafeDir {
    root: PathBuf,
}

/// A file being written by [`SafeDir::open_file`], under a temp name next
/// to its target; deleted unless [`PendingFile::finish`] is called.
pub struct PendingFile {
    file: fs::File,
    tmp: PathBuf,
    target: PathBuf,
    force: bool,
    done: bool,
}

impl SafeDir {
    /// Creates `dir` (and parents) if needed. `dir` itself must not be a
    /// symlink.
    pub fn create(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        let md = fs::symlink_metadata(dir)?;
        if md.file_type().is_symlink() || !md.is_dir() {
            bail!("{} is not a plain directory", dir.display());
        }
        Ok(SafeDir {
            root: fs::canonicalize(dir)?,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The directory `name` (a single plain component) inside this one,
    /// created if needed; a symlink or non-directory there is refused.
    pub fn subdir(&self, name: &str) -> Result<SafeDir> {
        let rel = RelPath::parse(name)?;
        if rel.depth() != 1 {
            bail!("{name:?} is not a single path component");
        }
        let p = self.root.join(name);
        match fs::symlink_metadata(&p) {
            Ok(md) if md.file_type().is_symlink() => {
                bail!("refusing to write through symlink {}", p.display())
            }
            Ok(md) if md.is_dir() => {}
            Ok(_) => bail!("{} exists and is not a directory", p.display()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                fs::create_dir(&p).with_context(|| format!("creating {}", p.display()))?
            }
            Err(e) => return Err(e.into()),
        }
        let canon = fs::canonicalize(&p)?;
        if !canon.starts_with(&self.root) {
            bail!("{} resolves outside {}", p.display(), self.root.display());
        }
        Ok(SafeDir { root: canon })
    }

    /// Creates the parent directories of `rel` (refusing to traverse any
    /// symlink or non-directory) and opens the file for writing.
    pub fn open_file(&self, rel: &RelPath, force: bool) -> Result<PendingFile> {
        let mut dir = self.root.clone();
        let comps: Vec<&str> = rel.components().collect();
        for c in &comps[..comps.len() - 1] {
            dir.push(c);
            match fs::symlink_metadata(&dir) {
                Ok(md) if md.file_type().is_symlink() => {
                    bail!("refusing to write through symlink {}", dir.display())
                }
                Ok(md) if md.is_dir() => {}
                Ok(_) => bail!("{} exists and is not a directory", dir.display()),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    fs::create_dir(&dir).with_context(|| format!("creating {}", dir.display()))?
                }
                Err(e) => return Err(e.into()),
            }
        }
        let canon = fs::canonicalize(&dir)?;
        if !canon.starts_with(&self.root) {
            bail!("{} resolves outside {}", dir.display(), self.root.display());
        }
        let name = comps[comps.len() - 1];
        let target = canon.join(name);
        Self::check_target(&target, force)?;
        // The bytes always go to a temp name next to the target and are
        // renamed into place only after the caller verified them, so an
        // interrupted fetch (even a killed process) never leaves an
        // unverified file under the final name. Temp files a killed fetch
        // left behind are removed first.
        remove_stale_parts(&canon, name);
        let tmp = canon.join(format!(
            ".{name}{PART_MARK}{}",
            crate::protocol::generate_token()
        ));
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .with_context(|| format!("creating {}", tmp.display()))?;
        Ok(PendingFile {
            file,
            tmp,
            target,
            force,
            done: false,
        })
    }

    /// Refuses a target that is not a regular file, or that exists without
    /// `force`.
    fn check_target(target: &Path, force: bool) -> Result<()> {
        match fs::symlink_metadata(target) {
            Ok(md) if md.file_type().is_symlink() || !md.is_file() => {
                bail!(
                    "{} exists and is not a regular file; not replacing it",
                    target.display()
                )
            }
            Ok(_) if !force => bail!(
                "{} already exists (use --force to overwrite)",
                target.display()
            ),
            Ok(_) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Identity of the file `rel` names on disk, if it exists (Unix: device
    /// and inode). Two manifest paths that the filesystem maps to the same
    /// file (APFS and HFS+ ignore Unicode normalisation, so `café` in NFC
    /// and NFD is one file) have the same identity.
    fn file_id(&self, rel: &RelPath) -> Option<(u64, u64)> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let md = fs::symlink_metadata(self.root.join(rel.as_str())).ok()?;
            Some((md.dev(), md.ino()))
        }
        #[cfg(not(unix))]
        {
            // NTFS does not fold Unicode normalisation, and case collisions
            // are already rejected in manifests.
            let _ = rel;
            None
        }
    }
}

/// Marks a fetch's temp files: `.<name>.cmesh-part-<random>`.
const PART_MARK: &str = ".cmesh-part-";

/// Removes `.<name>.cmesh-part-*` files in `dir` (left by a killed fetch).
/// Never follows symlinks (removing a symlink removes only the link).
fn remove_stale_parts(dir: &Path, name: &str) {
    let prefix = format!(".{name}{PART_MARK}");
    let Ok(rd) = fs::read_dir(dir) else { return };
    for e in rd.flatten() {
        let stale = e
            .file_name()
            .to_str()
            .is_some_and(|n| n.starts_with(&prefix));
        if stale && e.file_type().is_ok_and(|t| !t.is_dir()) {
            let _ = fs::remove_file(e.path());
        }
    }
}

impl PendingFile {
    pub fn file(&mut self) -> &mut fs::File {
        &mut self.file
    }

    /// Flushes, sets the mode and renames the file into place. Call only
    /// once its content is verified.
    pub fn finish(mut self, executable: bool) -> Result<()> {
        self.file.flush()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = if executable { 0o755 } else { 0o644 };
            self.file
                .set_permissions(fs::Permissions::from_mode(mode))?;
        }
        #[cfg(not(unix))]
        let _ = executable;
        // Re-checked: something may have appeared at the target meanwhile.
        SafeDir::check_target(&self.target, self.force)?;
        fs::rename(&self.tmp, &self.target)?;
        self.done = true;
        Ok(())
    }
}

impl Drop for PendingFile {
    fn drop(&mut self) {
        if !self.done {
            let _ = fs::remove_file(&self.tmp);
        }
    }
}

/// What [`fetch_job`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FetchJobReport {
    /// Tasks whose outputs were written.
    pub tasks: usize,
    pub files: usize,
    pub bytes: u64,
    /// Tasks (matching the filter) with no published outputs yet: not
    /// finished, failed, cancelled, or the job collects nothing.
    pub without_outputs: usize,
}

/// Downloads the published outputs of every task of `job` (or only the
/// task with index `task`) to `out/<task index>/<path>`. Needs a
/// coordinator with the `artifacts` feature.
pub async fn fetch_job(
    client: &mut crate::client::Client,
    job: crate::protocol::JobId,
    out: &Path,
    task: Option<i64>,
    force: bool,
) -> Result<FetchJobReport> {
    let (todo, without_outputs) = published_outputs(client, job, task).await?;
    let mut report = FetchJobReport {
        without_outputs,
        ..Default::default()
    };
    if todo.is_empty() {
        return Ok(report);
    }
    let root = SafeDir::create(out)?;
    let mut conn = client.data_connector().connect().await?;
    for (index, md) in todo {
        let dir = root.subdir(&index.to_string())?;
        let r = fetch_outputs(&mut conn, md, &dir, force)
            .await
            .with_context(|| format!("task {index}"))?;
        report.tasks += 1;
        report.files += r.files;
        report.bytes += r.bytes;
    }
    Ok(report)
}

/// The outputs manifest of every task of `job` (or only task `task`) that
/// has published one, by task index, and how many tasks have none.
async fn published_outputs(
    client: &mut crate::client::Client,
    job: crate::protocol::JobId,
    task: Option<i64>,
) -> Result<(Vec<(i64, Digest)>, usize)> {
    client.require_artifacts()?;
    let mut todo = Vec::new();
    let mut without_outputs = 0;
    let mut offset = 0;
    loop {
        let (_, tasks, truncated) = client
            .job_tasks_from(job, false, false, offset, None)
            .await?;
        offset += tasks.len();
        for t in tasks {
            if task.is_some_and(|i| i != t.index) {
                continue;
            }
            match (t.status, t.last.as_ref().and_then(|r| r.outputs)) {
                (crate::protocol::TaskStatus::Succeeded, Some(md)) => todo.push((t.index, md)),
                _ => without_outputs += 1,
            }
        }
        if !truncated {
            break;
        }
    }
    if let Some(i) = task {
        if todo.is_empty() && without_outputs == 0 {
            bail!("job {job} has no task with index {i}");
        }
    }
    todo.sort_by_key(|(index, _)| *index);
    Ok((todo, without_outputs))
}

/// What [`fetch_job_flat`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FlatFetchReport {
    pub fetched: FetchJobReport,
    /// Outputs not written because another one with the same file name was
    /// kept instead (only with `force`).
    pub left_out: usize,
}

/// Like [`fetch_job`], but writes every file to `out/<file name>`, without
/// the task index and the directories of its path. File names used by more
/// than one output are an error that lists them, before anything is
/// written; with `force` the output of the highest task index is kept
/// (within one task, the last path). Names that differ only in case count
/// as the same, so the result does not depend on the filesystem.
pub async fn fetch_job_flat(
    client: &mut crate::client::Client,
    job: crate::protocol::JobId,
    out: &Path,
    task: Option<i64>,
    force: bool,
) -> Result<FlatFetchReport> {
    let (todo, without_outputs) = published_outputs(client, job, task).await?;
    let mut report = FlatFetchReport {
        fetched: FetchJobReport {
            tasks: todo.len(),
            without_outputs,
            ..Default::default()
        },
        left_out: 0,
    };
    if todo.is_empty() {
        return Ok(report);
    }
    let mut conn = client.data_connector().connect().await?;
    let mut outputs = Vec::new();
    for (index, md) in todo {
        let m = conn
            .get_manifest(md)
            .await
            .with_context(|| format!("task {index}"))?;
        outputs.extend(m.entries().iter().map(|e| (index, e.clone())));
    }
    let total = outputs.len();
    let keep = plan_flat(outputs, force)?;
    report.left_out = total - keep.len();
    let root = SafeDir::create(out)?;
    let mut written = WrittenFiles::new();
    for (index, e) in keep {
        let name = RelPath::parse(e.path.file_name())?;
        fetch_file(&mut conn, &e, &root, &name, force, &mut written)
            .await
            .with_context(|| format!("task {index}"))?;
        report.fetched.files += 1;
        report.fetched.bytes += e.size;
    }
    Ok(report)
}

/// Chooses the outputs a flat fetch writes: all of them, or an error if two
/// have the same file name. With `force` the last one of each name.
/// `outputs` is ordered by task index, then path, and so is the result.
fn plan_flat(outputs: Vec<(i64, Entry)>, force: bool) -> Result<Vec<(i64, Entry)>> {
    const MAX_NAMES: usize = 10;
    const MAX_PATHS: usize = 3;
    let mut by_name = std::collections::BTreeMap::<String, Vec<usize>>::new();
    for (i, (_, e)) in outputs.iter().enumerate() {
        let name = e.path.file_name().to_lowercase();
        by_name.entry(name).or_default().push(i);
    }
    let clashes: Vec<&Vec<usize>> = by_name.values().filter(|v| v.len() > 1).collect();
    if !clashes.is_empty() && !force {
        let mut msg = format!(
            "{} file name(s) are used by more than one output, so nothing was fetched:",
            clashes.len()
        );
        for at in clashes.iter().take(MAX_NAMES) {
            let paths: Vec<String> = at
                .iter()
                .take(MAX_PATHS)
                .map(|&i| format!("{}/{}", outputs[i].0, outputs[i].1.path))
                .collect();
            let name = outputs[at[0]].1.path.file_name();
            msg += &format!("\n  {name}: {}", paths.join(", "));
            if at.len() > MAX_PATHS {
                msg += &format!(" and {} more", at.len() - MAX_PATHS);
            }
        }
        if clashes.len() > MAX_NAMES {
            msg += &format!("\n  and {} more name(s)", clashes.len() - MAX_NAMES);
        }
        msg += "\nFetch without --flatten to keep every file, or add --force to keep only \
                the one from the highest task index";
        bail!(msg);
    }
    let last: std::collections::HashSet<usize> =
        by_name.values().filter_map(|v| v.last().copied()).collect();
    Ok(outputs
        .into_iter()
        .enumerate()
        .filter(|(i, _)| last.contains(i))
        .map(|(_, o)| o)
        .collect())
}

/// Human-readable byte count (`1.5 MiB`).
pub fn fmt_bytes(n: u64) -> String {
    const U: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i + 1 < U.len() {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{n} B")
    } else {
        format!("{v:.1} {}", U[i])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_flat_plan_lists_clashes_and_with_force_keeps_the_last() {
        let out = |task: i64, path: &str| {
            let e = Entry {
                digest: Digest::of_bytes(path.as_bytes()),
                executable: false,
                path: RelPath::parse(path).unwrap(),
                size: 1,
            };
            (task, e)
        };
        let shown = |v: &[(i64, Entry)]| -> Vec<String> {
            v.iter().map(|(t, e)| format!("{t}/{}", e.path)).collect()
        };
        // No clash: everything, in order.
        let v = vec![out(1, "a/x.png"), out(2, "a/y.png"), out(10, "x.txt")];
        assert_eq!(plan_flat(v.clone(), false).unwrap(), v);
        assert_eq!(plan_flat(v.clone(), true).unwrap(), v);

        // Within one task, across tasks, and names that differ in case.
        let v = vec![
            out(1, "a/x.png"),
            out(1, "b/x.png"),
            out(2, "Log.txt"),
            out(9, "log.txt"),
            out(10, "only.txt"),
        ];
        let e = plan_flat(v.clone(), false).unwrap_err().to_string();
        assert!(e.starts_with("2 file name(s)"), "{e}");
        assert!(e.contains("x.png: 1/a/x.png, 1/b/x.png\n"), "{e}");
        assert!(e.contains("Log.txt: 2/Log.txt, 9/log.txt\n"), "{e}");
        assert!(!e.contains("only.txt"), "{e}");
        assert_eq!(
            shown(&plan_flat(v, true).unwrap()),
            ["1/b/x.png", "9/log.txt", "10/only.txt"]
        );

        // Long lists are cut.
        let many: Vec<_> = (1..=5)
            .flat_map(|t| (0..12).map(move |n| (t, format!("f{n:02}"))))
            .map(|(t, n)| out(t, &n))
            .collect();
        let e = plan_flat(many, false).unwrap_err().to_string();
        assert!(e.contains("f00: 1/f00, 2/f00, 3/f00 and 2 more"), "{e}");
        assert!(e.contains("and 2 more name(s)"), "{e}");
        assert!(!e.contains("f10"), "{e}");
    }

    #[test]
    fn input_args_parse_and_reject_traversal() {
        let a = parse_input_arg("./scene.blend").unwrap();
        assert_eq!(a.local, PathBuf::from("./scene.blend"));
        assert_eq!(a.dest.as_str(), "scene.blend");
        let b = parse_input_arg("/data/tex:assets/textures").unwrap();
        assert_eq!(b.local, PathBuf::from("/data/tex"));
        assert_eq!(b.dest.as_str(), "assets/textures");
        // A Windows drive letter is not PATH:DEST.
        let c = parse_input_arg(r"C:\proj\scene.blend:scene.blend").unwrap();
        assert_eq!(c.local, PathBuf::from(r"C:\proj\scene.blend"));
        assert_eq!(c.dest.as_str(), "scene.blend");
        #[cfg(windows)]
        {
            let c = parse_input_arg(r"C:\proj\scene.blend").unwrap();
            assert_eq!(c.dest.as_str(), "scene.blend");
        }
        for bad in [
            "x:../escape",
            "dir:/etc/passwd",
            "x:a/../../b",
            "x:a//b",
            "x:.",
            ":x",
            "x:C:",
        ] {
            assert!(parse_input_arg(bad).is_err(), "{bad} accepted");
        }
    }

    #[test]
    fn prepare_inputs_hashes_files_and_trees() {
        let tmp = tempfile::tempdir().unwrap();
        let d = tmp.path();
        fs::write(d.join("scene.blend"), b"scene").unwrap();
        fs::create_dir_all(d.join("textures/sub")).unwrap();
        fs::write(d.join("textures/a.png"), b"A").unwrap();
        fs::write(d.join("textures/sub/b.png"), b"scene").unwrap();
        let args = [
            parse_input_arg(d.join("scene.blend").to_str().unwrap()).unwrap(),
            parse_input_arg(d.join("textures").to_str().unwrap()).unwrap(),
        ];
        let p = prepare_inputs(&args).unwrap();
        let paths: Vec<&str> = p
            .manifest
            .entries()
            .iter()
            .map(|e| e.path.as_str())
            .collect();
        assert_eq!(
            paths,
            ["scene.blend", "textures/a.png", "textures/sub/b.png"]
        );
        // Identical content is one blob.
        assert_eq!(p.sources.len(), 2);
        // Two inputs landing on the same path are refused.
        let dup = [args[0].clone(), args[0].clone()];
        assert!(prepare_inputs(&dup).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn safe_dir_never_writes_outside() {
        let tmp = tempfile::tempdir().unwrap();
        let outside = tmp.path().join("outside");
        fs::create_dir(&outside).unwrap();
        let out = tmp.path().join("out");
        let root = SafeDir::create(&out).unwrap();
        // A symlinked directory planted inside the output directory.
        std::os::unix::fs::symlink(&outside, out.join("1")).unwrap();
        let rel = RelPath::parse("1/frame.png").unwrap();
        let e = root.open_file(&rel, true).err().unwrap();
        assert!(format!("{e:#}").contains("symlink"), "{e:#}");
        // A symlinked file is not replaced even with --force.
        std::os::unix::fs::symlink(outside.join("t"), out.join("f")).unwrap();
        assert!(root.open_file(&RelPath::parse("f").unwrap(), true).is_err());
        assert!(fs::read_dir(&outside).unwrap().next().is_none());
        // Existing files need --force; unfinished files are removed.
        let rel = RelPath::parse("2/a.txt").unwrap();
        let mut f = root.open_file(&rel, false).unwrap();
        f.file().write_all(b"x").unwrap();
        f.finish(false).unwrap();
        assert!(root.open_file(&rel, false).is_err());
        let mut f = root.open_file(&rel, true).unwrap();
        f.file().write_all(b"y").unwrap();
        f.finish(true).unwrap();
        assert_eq!(fs::read(out.join("2/a.txt")).unwrap(), b"y");
        drop(root.open_file(&RelPath::parse("2/b.txt").unwrap(), false));
        assert!(!out.join("2/b.txt").exists());
    }

    #[test]
    fn bytes_are_human_readable() {
        assert_eq!(fmt_bytes(12), "12 B");
        assert_eq!(fmt_bytes(1536), "1.5 KiB");
        assert_eq!(fmt_bytes(3 * 1024 * 1024), "3.0 MiB");
    }
}
