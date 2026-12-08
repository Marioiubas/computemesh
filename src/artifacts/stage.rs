//! Materialising manifests into workspaces, and collecting outputs back.
//!
//! # Staging safety
//!
//! [`stage`] writes into a directory that a task will then own and may
//! modify, so:
//!
//! * files are **copied**, never hard-linked (a task writing to a hard link
//!   would corrupt the store). On macOS an APFS copy-on-write clone
//!   (`fclonefileat`) is used when possible; that is a new inode whose
//!   writes never reach the blob. Elsewhere, and when cloning is not
//!   supported, bytes are copied with a [`super::IO_BUF_SIZE`] buffer and
//!   re-verified against the digest while copying;
//! * the destination must be an existing, real (not symlinked), **empty**
//!   directory, so nothing a previous task left behind (a planted symlink,
//!   a FIFO) can redirect a write;
//! * every directory is created with `create_dir` and every file with
//!   `O_CREAT | O_EXCL` (`create_new`), which never follows or reuses an
//!   existing entry, and after creation every path is canonicalised and
//!   checked to still be inside the destination;
//! * file modes are set explicitly: `0755` for executable entries, `0644`
//!   otherwise (Unix). Windows has no executable bit.
//!
//! On error the destination is left partially populated; the caller owns
//! it and should delete it.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use super::digest::IO_BUF_SIZE;
use super::error::{ArtifactError, Result};
use super::glob::GlobPattern;
use super::manifest::{ingest_local_file, walk, Entry, Manifest};
use super::paths::RelPath;
use super::store::BlobStore;

/// Materialises `manifest` into the empty directory `dest_dir`.
///
/// Fails with [`ArtifactError::NotFound`] (before writing anything) if a
/// referenced blob is missing; call [`BlobStore::missing`] first to fetch
/// them. Each blob is held open (and so protected from GC) while it is
/// copied; pin the manifest beforehand if it must survive longer.
pub fn stage(store: &BlobStore, manifest: &Manifest, dest_dir: &Path) -> Result<()> {
    stage_with(store, manifest, dest_dir, true)
}

pub(crate) fn stage_with(
    store: &BlobStore,
    manifest: &Manifest,
    dest_dir: &Path,
    allow_clone: bool,
) -> Result<()> {
    let root = checked_root(dest_dir)?;
    if fs::read_dir(&root)?.next().is_some() {
        return Err(ArtifactError::Unsafe(format!(
            "staging directory {} is not empty",
            dest_dir.display()
        )));
    }
    if let Some(d) = store.missing(manifest)?.first() {
        return Err(ArtifactError::NotFound(*d));
    }
    let mut made_dirs: HashSet<&str> = HashSet::new();
    let mut buf = vec![0u8; IO_BUF_SIZE];
    for e in manifest.entries() {
        let path = e.path.as_str();
        for (idx, _) in path.match_indices('/') {
            let prefix = &path[..idx];
            if made_dirs.insert(prefix) {
                let p = RelPath::parse(prefix)?.to_native(&root);
                fs::create_dir(&p).map_err(|err| match err.kind() {
                    io::ErrorKind::AlreadyExists => ArtifactError::Unsafe(format!(
                        "{} appeared in the staging directory while staging",
                        p.display()
                    )),
                    _ => err.into(),
                })?;
                ensure_inside(&root, &p, true)?;
            }
        }
        if let Err(err) = stage_file(store, &root, e, allow_clone, &mut buf) {
            // If the cached copy is corrupt (the copy path reports that as a
            // read error), re-hashing it moves it to quarantine, so the next
            // attempt fetches a good copy instead of failing the same way.
            let _ = store.verify(&e.digest);
            return Err(err);
        }
    }
    Ok(())
}

/// The canonical form of `dir`, which must be a real directory (not a
/// symlink to one).
fn checked_root(dir: &Path) -> Result<PathBuf> {
    let md = fs::symlink_metadata(dir)?;
    if md.file_type().is_symlink() {
        return Err(ArtifactError::Symlink(dir.to_path_buf()));
    }
    if !md.is_dir() {
        return Err(ArtifactError::Unsafe(format!(
            "{} is not a directory",
            dir.display()
        )));
    }
    Ok(fs::canonicalize(dir)?)
}

/// After creating `p`, check it is what we created (not a symlink) and
/// that it resolves inside `root`.
fn ensure_inside(root: &Path, p: &Path, want_dir: bool) -> Result<()> {
    let md = fs::symlink_metadata(p)?;
    if md.file_type().is_symlink() {
        return Err(ArtifactError::Symlink(p.to_path_buf()));
    }
    if md.is_dir() != want_dir {
        return Err(ArtifactError::Unsafe(format!(
            "{} changed type during staging",
            p.display()
        )));
    }
    let canon = fs::canonicalize(p)?;
    if !canon.starts_with(root) || canon == root {
        return Err(ArtifactError::Unsafe(format!(
            "{} resolves outside the staging directory",
            p.display()
        )));
    }
    Ok(())
}

fn stage_file(
    store: &BlobStore,
    root: &Path,
    e: &Entry,
    allow_clone: bool,
    buf: &mut [u8],
) -> Result<()> {
    let target = e.path.to_native(root);
    let mut reader = store.open(&e.digest)?; // GC guard for the whole copy
    let cloned = allow_clone && try_clone(reader.file(), &target)?;
    let file = if cloned {
        let mut f = super::manifest::open_nofollow(&target)?;
        // A clone bypasses the store's read-time verification, and a task
        // (same OS user) could have rewritten the cached blob in place, so
        // hash the clone (1.2.1). Cheap next to a transfer.
        let (actual, size) = super::digest::hash_reader(&mut f)?;
        if actual != e.digest || size != e.size {
            drop(f);
            let _ = fs::remove_file(&target);
            return Err(ArtifactError::DigestMismatch {
                expected: e.digest,
                actual,
            });
        }
        f
    } else {
        let mut out = fs::OpenOptions::new()
            .write(true)
            .create_new(true) // O_EXCL: never follows or reuses an entry
            .open(&target)?;
        let copy = (|| -> Result<()> {
            let mut copied: u64 = 0;
            loop {
                let n = match reader.read(buf) {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) => return Err(err.into()),
                };
                out.write_all(&buf[..n])?;
                copied += n as u64;
            }
            if copied != e.size {
                return Err(ArtifactError::InvalidManifest(format!(
                    "{}: manifest says {} bytes, blob {} has {copied}",
                    e.path, e.size, e.digest
                )));
            }
            Ok(())
        })();
        if let Err(err) = copy {
            // The read verifies the blob as it goes, so a corrupt blob fails
            // here after some of its bytes were written: never leave them
            // behind (we created the file, O_EXCL, so it is ours to remove).
            drop(out);
            let _ = fs::remove_file(&target);
            return Err(err);
        }
        out
    };
    set_mode(&file, e.executable)?;
    drop(file);
    ensure_inside(root, &target, false)
}

#[cfg(unix)]
fn set_mode(f: &File, executable: bool) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mode = if executable { 0o755 } else { 0o644 };
    f.set_permissions(fs::Permissions::from_mode(mode))?;
    Ok(())
}

#[cfg(not(unix))]
#[allow(clippy::permissions_set_readonly_false)]
fn set_mode(f: &File, _executable: bool) -> Result<()> {
    // Blobs are read-only in the store; workspace copies must be writable.
    let mut p = f.metadata()?.permissions();
    p.set_readonly(false);
    f.set_permissions(p)?;
    Ok(())
}

/// Tries an APFS copy-on-write clone of `src` to `target`. Returns
/// `Ok(false)` if the filesystem cannot clone (the caller then copies).
/// `fclonefileat` creates the destination itself and fails with `EEXIST`
/// if anything (including a symlink) is already there; the parent is opened
/// with `O_NOFOLLOW | O_DIRECTORY`.
#[cfg(target_os = "macos")]
fn try_clone(src: &File, target: &Path) -> Result<bool> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::OpenOptionsExt;
    use std::os::unix::io::AsRawFd;

    let (Some(parent), Some(name)) = (target.parent(), target.file_name()) else {
        return Ok(false);
    };
    let dir = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(parent)?;
    let cname = CString::new(name.as_bytes())
        .map_err(|_| ArtifactError::path(&name.to_string_lossy(), "NUL in file name"))?;
    // SAFETY: both fds are open for the duration of the call and `cname` is a
    // valid NUL-terminated string.
    let r = unsafe { libc::fclonefileat(src.as_raw_fd(), dir.as_raw_fd(), cname.as_ptr(), 0) };
    if r == 0 {
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    match err.raw_os_error() {
        Some(libc::ENOTSUP) | Some(libc::EXDEV) | Some(libc::ENOSYS) | Some(libc::EINVAL) => {
            Ok(false)
        }
        _ => Err(err.into()),
    }
}

#[cfg(not(target_os = "macos"))]
fn try_clone(_src: &File, _target: &Path) -> Result<bool> {
    Ok(false)
}

/// Most files one task's outputs may have. Shared by the worker's
/// collection ([`CollectLimits::default`]) and the hub's check of reported
/// output manifests, so both sides agree.
pub const MAX_OUTPUT_FILES: usize = 100_000;

/// Default output limit per task (bytes) when a job sets no
/// `max_output_bytes`. Deliberately smaller than a worker's default cache
/// (`--cache-max-bytes`, 50 GiB): collected outputs pass through that cache
/// before they are uploaded.
pub const DEFAULT_MAX_OUTPUT_BYTES: u64 = 16 * 1024 * 1024 * 1024;

/// Limits for [`collect`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectLimits {
    /// Most files that may match.
    pub max_files: usize,
    /// Most bytes across all matched files.
    pub max_total_bytes: u64,
    /// Largest single matched file.
    pub max_file_bytes: u64,
}

impl Default for CollectLimits {
    fn default() -> Self {
        CollectLimits {
            max_files: MAX_OUTPUT_FILES,
            max_total_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            max_file_bytes: 16 * 1024 * 1024 * 1024,
        }
    }
}

/// Walks `workspace` (without following symlinks), ingests every regular
/// file matching any of `patterns` into the store, and returns their
/// manifest (paths relative to `workspace`).
///
/// * A matched symlink, FIFO, socket or device, or a matched file whose name
///   is not a valid [`RelPath`] (including non-UTF-8 names), is an error:
///   outputs are never silently dropped. Unmatched ones are ignored.
///   Symlinked directories are never descended into.
/// * Limits are checked from metadata before hashing and enforced again
///   while streaming (a file that grows during collection cannot exceed
///   them). Exceeding any limit fails the whole collection.
/// * Matched outputs that collide case-insensitively (`A.txt` and `a.txt`)
///   fail the collection, as for any manifest.
/// * With `pin_owner`, each blob is pinned as it is published.
pub fn collect(
    store: &BlobStore,
    workspace: &Path,
    patterns: &[GlobPattern],
    limits: &CollectLimits,
    pin_owner: Option<&str>,
) -> Result<Manifest> {
    let root = checked_root(workspace)?;
    let mut files = Vec::new();
    let mut want = |rel: &str| patterns.iter().any(|p| p.matches_str(rel));
    walk(&root, None, &mut files, &mut want)?;
    if files.len() > limits.max_files {
        return Err(ArtifactError::LimitExceeded(format!(
            "{} files match, limit is {}",
            files.len(),
            limits.max_files
        )));
    }
    let mut total: u64 = 0;
    let mut entries = Vec::with_capacity(files.len());
    for (native, rel) in files {
        let len = fs::symlink_metadata(&native)?.len();
        check_limits(&rel, len, total, limits)?;
        let remaining = limits.max_total_bytes - total;
        let cap = limits.max_file_bytes.min(remaining);
        let (digest, size, executable) =
            match ingest_local_file(store, &native, Some(cap), pin_owner) {
                Err(ArtifactError::TooLarge { .. }) => {
                    return Err(ArtifactError::LimitExceeded(format!(
                        "{rel} grew past the collection limit while being read"
                    )))
                }
                r => r?,
            };
        total += size;
        entries.push(Entry {
            digest,
            executable,
            path: rel,
            size,
        });
    }
    Manifest::new(entries)
}

fn check_limits(rel: &RelPath, len: u64, total: u64, limits: &CollectLimits) -> Result<()> {
    if len > limits.max_file_bytes {
        return Err(ArtifactError::LimitExceeded(format!(
            "{rel} is {len} bytes, single-file limit is {}",
            limits.max_file_bytes
        )));
    }
    if total.saturating_add(len) > limits.max_total_bytes {
        return Err(ArtifactError::LimitExceeded(format!(
            "outputs exceed the total limit of {} bytes",
            limits.max_total_bytes
        )));
    }
    Ok(())
}
