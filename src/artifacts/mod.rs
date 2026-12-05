//! Content-addressed artifact store (storage foundation of ComputeMesh 1.1
//! "portable workloads").
//!
//! Each node (coordinator and every worker) owns one [`BlobStore`] rooted at
//! a directory such as `<state_dir>/artifacts`. Files are stored once per
//! distinct content, named by their SHA-256 [`Digest`]; directory trees are
//! described by [`Manifest`]s, which are themselves stored as blobs and
//! named by the digest of their canonical JSON. See `docs/ARTIFACT_STORE.md`
//! for the full design and `docs/decisions/0001-content-addressed-artifacts.md`
//! for why.
//!
//! # On-disk layout
//!
//! ```text
//! <root>/
//!   blobs/sha256/ab/cdef…   immutable, read-only (0444) blob files,
//!                           two-level fan-out on the first hex byte
//!   tmp/                    in-progress ingests and resumable uploads;
//!                           wiped on every open
//!   quarantine/             blobs that failed verification, stray files
//!   index.db                SQLite (WAL): blob sizes, LRU order, pins
//! ```
//!
//! # Integration guide
//!
//! Everything is synchronous except [`BlobStore::put_stream`]. The store is
//! `Clone + Send + Sync`; from async code wrap calls in
//! `tokio::task::spawn_blocking`.
//!
//! **Submitting a job with inputs (client side).**
//! ```no_run
//! # use computemesh::artifacts::*;
//! # fn f(store: &BlobStore) -> Result<()> {
//! let mut b = ManifestBuilder::new(store).pin_as("job:42");
//! b.add_path("project/".as_ref(), None)?;               // whole tree at root
//! b.add_path("scene.blend".as_ref(), Some(&RelPath::parse("scene.blend")?))?;
//! let manifest = b.finish()?;
//! let manifest_digest = store.put_manifest(&manifest, Some("job:42"))?;
//! // send `manifest_digest` in the job spec; upload the manifest blob and
//! // every digest in `manifest.blob_digests()` the coordinator lacks.
//! # Ok(()) }
//! ```
//!
//! **Receiving blobs (transfer protocol, either direction).**
//! 1. Peer offers digests; reply with [`BlobStore::missing_of`].
//! 2. Pin first ([`BlobStore::pin`] with e.g. `lease:1001`), then fetch:
//!    pinning an absent digest is allowed and closes the race with GC.
//! 3. For each missing blob: [`BlobStore::begin_upload`]`(digest, size)`
//!    (returns the existing id when resuming; one sender per digest), or
//!    [`BlobStore::claim_upload`]`(digest, size, holder)` when several
//!    independent senders may upload the same digest at once (each gets
//!    its own upload; release it with [`BlobStore::release_upload`] when
//!    the sender goes away), [`BlobStore::upload_offset`]
//!    tells the sender where to restart, stream chunks with
//!    [`BlobStore::write_at`], then [`BlobStore::finish_upload`] (verifies
//!    and publishes). On disconnect do nothing (the sender resumes) or
//!    [`BlobStore::abort_upload`]; call [`BlobStore::expire_uploads`]
//!    periodically. Alternatively, for a one-shot stream, use
//!    [`BlobStore::put_stream`] with `expected = Some(digest)`.
//!    Map [`ArtifactError::DigestMismatch`] to "sender sent bad data" and
//!    [`ArtifactError::QuotaExceeded`] to "no room on this node".
//! 4. To serve a blob: [`BlobStore::open`] (verifying) or
//!    [`BlobStore::open_from`]`(digest, offset)` to resume a download.
//!
//! **Running a task (worker side).**
//! ```no_run
//! # use computemesh::artifacts::*;
//! # fn f(store: &BlobStore, md: Digest, ws: &std::path::Path) -> Result<()> {
//! let owner = "lease:1001";
//! store.pin(&md, owner)?;
//! let manifest = store.get_manifest(&md)?;     // after fetching it
//! store.pin_manifest(&manifest, Some(&md), owner)?;
//! // fetch store.missing(&manifest)? from the coordinator, then:
//! stage(store, &manifest, ws)?;                // ws: fresh, empty dir
//! // ... run the task in ws ...
//! let pats = [GlobPattern::parse("out/**/*.png")?];
//! let outputs = collect(store, ws, &pats, &CollectLimits::default(), Some(owner))?;
//! let out_digest = store.put_manifest(&outputs, Some(owner))?;
//! // report out_digest with the lease-fenced TaskDone; upload the blobs;
//! // once the coordinator acknowledges: store.unpin(owner)?;
//! # Ok(()) }
//! ```
//!
//! # Guarantees
//!
//! * A published blob's bytes hash to its name: ingest verifies before
//!   publishing, publication is an atomic rename of an fsynced file, and
//!   blobs are read-only. [`BlobStore::open`] re-verifies on read and
//!   [`BlobStore::verify`] quarantines a corrupted blob.
//! * A crash at any point leaves either the old state or the fully
//!   published blob; never a partial blob under `blobs/`. Partial data
//!   lives only in `tmp/`, which [`BlobStore::open_dir`] wipes.
//! * Pins are durable (SQLite, `synchronous=FULL` when
//!   [`StoreConfig::durable`]).
//! * [`RelPath`] can only name something below the root it is joined to.
//!
//! # Concurrency rule
//!
//! One in-process `Mutex<State>` serialises *publication*, *opening a
//! reader* and *GC*. GC (explicit or quota-triggered) runs entirely under
//! that lock and skips any blob that is pinned, has an open [`BlobReader`]
//! (staging holds one per file while copying), has an upload in progress,
//! or was accessed within the idle threshold. A blob can therefore only be
//! deleted when nobody can be reading it and nobody has declared they need
//! it. Pins are taken under the index lock, which GC also holds, so a pin
//! either happens before GC looks (and protects) or after GC deleted the
//! blob (and the caller sees `pin(...) == false` and re-fetches).
//! **One process per store root**: the locks are in-process only.

mod digest;
mod error;
mod glob;
mod index;
mod manifest;
mod paths;
mod stage;
mod store;

#[cfg(test)]
mod tests;

pub use digest::{hash_async_reader, hash_reader, Digest, Hasher, IO_BUF_SIZE};
pub use error::{ArtifactError, Result};
pub use glob::GlobPattern;
pub(crate) use manifest::{is_executable, open_nofollow, walk};
pub use manifest::{Entry, Manifest, ManifestBuilder, MANIFEST_VERSION, MAX_ENTRIES, WALK_LIMIT};
pub use paths::{RelPath, MAX_COMPONENT_BYTES, MAX_DEPTH, MAX_PATH_BYTES};
pub use stage::{collect, stage, CollectLimits, DEFAULT_MAX_OUTPUT_BYTES, MAX_OUTPUT_FILES};
pub use store::{
    BlobReader, BlobStore, GcPolicy, GcReport, StoreConfig, StoreStats, UploadId, UploadStatus,
    MAX_MANIFEST_BYTES,
};
