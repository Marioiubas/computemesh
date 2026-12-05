//! Manifests: content-addressed descriptions of a directory tree.
//!
//! A [`Manifest`] lists files only (empty directories are not represented),
//! each with its [`RelPath`], blob [`Digest`], size and executable bit.
//!
//! # Canonical form
//!
//! The canonical serialization is compact JSON with object keys in
//! lexicographic order and entries sorted bytewise by path:
//!
//! ```text
//! {"entries":[{"digest":"sha256:…","executable":false,"path":"a/b.txt","size":3}],"version":1}
//! ```
//!
//! Strings use `serde_json`'s minimal RFC 8259 escaping (only `"`, `\` and
//! control characters are escaped; non-ASCII is emitted as raw UTF-8).
//! The manifest digest is the SHA-256 of exactly these bytes, so equal trees
//! have equal manifest digests. [`Manifest::from_canonical_json`] rejects any
//! input that is not byte-identical to its own canonical re-serialization,
//! so a digest can never be attached to two different encodings.
//!
//! # Invariants (checked on every construction and parse)
//!
//! * `version == 1`, at most [`MAX_ENTRIES`] entries;
//! * paths strictly increasing (sorted, no duplicates);
//! * no two paths equal after case folding (`A.txt` / `a.txt`);
//! * no path is used as both a file and a directory (`a` and `a/b`), also
//!   case-insensitively;
//! * every directory prefix is spelled the same way everywhere
//!   (`Dir/a` and `dir/b` are rejected: they are one directory on macOS and
//!   Windows and two on Linux);
//! * total size fits in a `u64`.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};

use super::digest::Digest;
use super::error::{ArtifactError, Result};
use super::paths::RelPath;
use super::store::BlobStore;

/// The only manifest version this build reads and writes.
pub const MANIFEST_VERSION: u32 = 1;
/// Upper bound on entries in one manifest.
pub const MAX_ENTRIES: usize = 1_000_000;

/// One file in a manifest. Field order is the canonical (alphabetical) order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub digest: Digest,
    /// The file's executable bit (on staging: mode 0755 if set, else 0644).
    pub executable: bool,
    pub path: RelPath,
    pub size: u64,
}

/// A versioned, canonical description of a file tree.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Manifest {
    // Field order is the canonical (alphabetical) key order.
    entries: Vec<Entry>,
    version: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawManifest {
    entries: Vec<Entry>,
    version: u32,
}

impl Manifest {
    /// Builds a manifest from entries in any order; sorts and validates.
    pub fn new(mut entries: Vec<Entry>) -> Result<Self> {
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        let m = Manifest {
            entries,
            version: MANIFEST_VERSION,
        };
        m.validate()?;
        Ok(m)
    }

    /// The empty manifest.
    pub fn empty() -> Self {
        Manifest {
            entries: Vec::new(),
            version: MANIFEST_VERSION,
        }
    }

    pub fn version(&self) -> u32 {
        self.version
    }

    /// Entries in canonical (bytewise path) order.
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Sum of all entry sizes.
    pub fn total_size(&self) -> u64 {
        self.entries.iter().map(|e| e.size).sum()
    }

    /// Distinct blob digests referenced, sorted.
    pub fn blob_digests(&self) -> Vec<Digest> {
        let mut v: Vec<Digest> = self.entries.iter().map(|e| e.digest).collect();
        v.sort();
        v.dedup();
        v
    }

    pub fn get(&self, path: &RelPath) -> Option<&Entry> {
        self.entries
            .binary_search_by(|e| e.path.cmp(path))
            .ok()
            .map(|i| &self.entries[i])
    }

    /// Canonical JSON bytes (see the [module docs](self)).
    pub fn to_canonical_json(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("manifest serialization cannot fail")
    }

    /// SHA-256 of [`Self::to_canonical_json`].
    pub fn digest(&self) -> Digest {
        Digest::of_bytes(&self.to_canonical_json())
    }

    /// Parses and validates canonical JSON. Rejects unknown fields, other
    /// versions, invariant violations and any non-canonical encoding
    /// (whitespace, key order, unsorted entries, escaped non-ASCII, ...).
    pub fn from_canonical_json(bytes: &[u8]) -> Result<Self> {
        if bytes.len() as u64 > super::store::MAX_MANIFEST_BYTES {
            return Err(ArtifactError::InvalidManifest(format!(
                "larger than {} bytes",
                super::store::MAX_MANIFEST_BYTES
            )));
        }
        let raw: RawManifest = serde_json::from_slice(bytes)
            .map_err(|e| ArtifactError::InvalidManifest(format!("bad JSON: {e}")))?;
        if raw.version != MANIFEST_VERSION {
            return Err(ArtifactError::InvalidManifest(format!(
                "unsupported version {} (this build reads {MANIFEST_VERSION})",
                raw.version
            )));
        }
        let m = Manifest {
            entries: raw.entries,
            version: raw.version,
        };
        m.validate()?;
        if m.to_canonical_json() != bytes {
            return Err(ArtifactError::InvalidManifest(
                "not in canonical form".to_string(),
            ));
        }
        Ok(m)
    }

    fn validate(&self) -> Result<()> {
        let bad = |s: String| Err(ArtifactError::InvalidManifest(s));
        if self.version != MANIFEST_VERSION {
            return bad(format!("unsupported version {}", self.version));
        }
        if self.entries.len() > MAX_ENTRIES {
            return bad(format!("more than {MAX_ENTRIES} entries"));
        }
        let mut total: u64 = 0;
        let mut files: HashSet<String> = HashSet::with_capacity(self.entries.len());
        // folded directory prefix -> exact spelling
        let mut dirs: HashMap<String, &str> = HashMap::new();
        for (i, e) in self.entries.iter().enumerate() {
            if i > 0 && self.entries[i - 1].path >= e.path {
                if self.entries[i - 1].path == e.path {
                    return bad(format!("duplicate path {}", e.path));
                }
                return bad("entries are not sorted by path".to_string());
            }
            total = match total.checked_add(e.size) {
                Some(t) => t,
                None => return bad("total size overflows".to_string()),
            };
            if !files.insert(e.path.fold_key()) {
                return bad(format!(
                    "{} collides with another path on case-insensitive filesystems",
                    e.path
                ));
            }
            let s = e.path.as_str();
            for (idx, _) in s.match_indices('/') {
                let prefix = &s[..idx];
                let folded = prefix.to_lowercase();
                match dirs.get(&folded) {
                    Some(existing) if *existing != prefix => {
                        return bad(format!(
                            "directory {prefix:?} is also spelled {existing:?} (case collision)"
                        ));
                    }
                    Some(_) => {}
                    None => {
                        dirs.insert(folded, prefix);
                    }
                }
            }
        }
        for e in &self.entries {
            if dirs.contains_key(&e.path.fold_key()) {
                return bad(format!("{} is used as both a file and a directory", e.path));
            }
        }
        Ok(())
    }
}

/// Builds a [`Manifest`] from local files, streaming every file into a
/// [`BlobStore`].
///
/// Symlinks are never followed: a symlink anywhere in the input (the path
/// given, or anything found while walking a directory) is an error, as is
/// any FIFO, socket or device. Empty directories are not recorded.
///
/// If [`ManifestBuilder::pin_as`] is set, every ingested blob is pinned to
/// that owner as it is stored, so GC cannot remove it before the caller has
/// finished. Without it, blobs are only protected by
/// [`super::GcPolicy::min_idle`].
pub struct ManifestBuilder<'a> {
    store: &'a BlobStore,
    entries: Vec<Entry>,
    pin_owner: Option<String>,
}

impl<'a> ManifestBuilder<'a> {
    pub fn new(store: &'a BlobStore) -> Self {
        ManifestBuilder {
            store,
            entries: Vec::new(),
            pin_owner: None,
        }
    }

    /// Pin every blob ingested by this builder to `owner`.
    pub fn pin_as(mut self, owner: impl Into<String>) -> Self {
        self.pin_owner = Some(owner.into());
        self
    }

    /// Adds `local` to the manifest.
    ///
    /// * a regular file is recorded at `as_relative` (which is required);
    /// * a directory is walked recursively and its files are recorded below
    ///   `as_relative`, or at the root of the manifest if it is `None`.
    pub fn add_path(&mut self, local: &Path, as_relative: Option<&RelPath>) -> Result<&mut Self> {
        let md = fs::symlink_metadata(local)?;
        let ft = md.file_type();
        if ft.is_symlink() {
            return Err(ArtifactError::Symlink(local.to_path_buf()));
        }
        if ft.is_file() {
            let Some(rel) = as_relative else {
                return Err(ArtifactError::path(
                    &local.to_string_lossy(),
                    "a single file needs a relative name in the manifest",
                ));
            };
            self.add_file(local, rel.clone())?;
        } else if ft.is_dir() {
            let mut files = Vec::new();
            walk(local, None, &mut files, &mut |_| true)?;
            for (native, rel) in files {
                let rel = match as_relative {
                    Some(base) => base.join(&rel)?,
                    None => rel,
                };
                self.add_file(&native, rel)?;
            }
        } else {
            return Err(ArtifactError::UnsupportedFileType(local.to_path_buf()));
        }
        Ok(self)
    }

    fn add_file(&mut self, native: &Path, rel: RelPath) -> Result<()> {
        let (digest, size, executable) =
            ingest_local_file(self.store, native, None, self.pin_owner.as_deref())?;
        self.entries.push(Entry {
            digest,
            executable,
            path: rel,
            size,
        });
        Ok(())
    }

    /// Validates and returns the manifest. Duplicate or colliding paths
    /// (for example from two overlapping `add_path` calls) are an error.
    pub fn finish(self) -> Result<Manifest> {
        Manifest::new(self.entries)
    }
}

/// Opens a local file without following a symlink at its final component,
/// checks it is a regular file, and streams it into the store.
pub(crate) fn ingest_local_file(
    store: &BlobStore,
    native: &Path,
    max_size: Option<u64>,
    pin_owner: Option<&str>,
) -> Result<(Digest, u64, bool)> {
    let file = open_nofollow(native)?;
    let md = file.metadata()?;
    if !md.file_type().is_file() {
        return Err(ArtifactError::UnsupportedFileType(native.to_path_buf()));
    }
    let executable = is_executable(&md);
    let (digest, size) = store.put_reader_pinned(file, None, max_size, pin_owner)?;
    Ok((digest, size, executable))
}

/// `File::open` that refuses to follow a symlink at the final component
/// (`O_NOFOLLOW` on Unix; on other platforms, a `symlink_metadata` check).
pub(crate) fn open_nofollow(p: &Path) -> Result<fs::File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        match fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(p)
        {
            Ok(f) => Ok(f),
            Err(e) if e.raw_os_error() == Some(libc::ELOOP) => {
                Err(ArtifactError::Symlink(p.to_path_buf()))
            }
            Err(e) => Err(e.into()),
        }
    }
    #[cfg(not(unix))]
    {
        if fs::symlink_metadata(p)?.file_type().is_symlink() {
            return Err(ArtifactError::Symlink(p.to_path_buf()));
        }
        Ok(fs::File::open(p)?)
    }
}

#[cfg(unix)]
pub(crate) fn is_executable(md: &fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    md.permissions().mode() & 0o111 != 0
}

#[cfg(not(unix))]
pub(crate) fn is_executable(_md: &fs::Metadata) -> bool {
    false
}

/// Recursively lists regular files under `dir` without following symlinks.
///
/// `want(rel_str)` is called for every file with its `/`-joined relative path
/// (lossy for non-UTF-8 names); only wanted files are returned, and only
/// wanted files are required to be valid [`RelPath`]s. A wanted symlink or
/// special file is an error; unwanted ones are ignored. Symlinked
/// directories are never descended into. With `want = |_| true` (manifest
/// building), every symlink and special file is an error.
pub(crate) fn walk(
    dir: &Path,
    prefix: Option<&str>,
    out: &mut Vec<(std::path::PathBuf, RelPath)>,
    want: &mut dyn FnMut(&str) -> bool,
) -> Result<()> {
    let mut stack: Vec<(std::path::PathBuf, Option<String>)> =
        vec![(dir.to_path_buf(), prefix.map(str::to_string))];
    let mut visited: u64 = 0;
    while let Some((d, pre)) = stack.pop() {
        let mut names: Vec<fs::DirEntry> = fs::read_dir(&d)?.collect::<std::io::Result<_>>()?;
        names.sort_by_key(|e| e.file_name());
        for entry in names {
            visited += 1;
            if visited > WALK_LIMIT {
                return Err(ArtifactError::LimitExceeded(format!(
                    "more than {WALK_LIMIT} directory entries under {}",
                    dir.display()
                )));
            }
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            let rel_str = match &pre {
                Some(p) => format!("{p}/{name_str}"),
                None => name_str.to_string(),
            };
            let native = entry.path();
            let ft = entry.file_type()?; // does not follow symlinks
            if ft.is_dir() {
                stack.push((native, Some(rel_str)));
                continue;
            }
            if !want(&rel_str) {
                continue;
            }
            if ft.is_symlink() {
                return Err(ArtifactError::Symlink(native));
            }
            if !ft.is_file() {
                return Err(ArtifactError::UnsupportedFileType(native));
            }
            if name.to_str().is_none() {
                return Err(ArtifactError::path(
                    &rel_str,
                    "file name is not valid UTF-8",
                ));
            }
            let rel = RelPath::parse(&rel_str)?;
            out.push((native, rel));
        }
    }
    Ok(())
}

/// Bound on directory entries visited by one walk.
pub const WALK_LIMIT: u64 = 2_000_000;

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(path: &str, content: &[u8], exec: bool) -> Entry {
        Entry {
            digest: Digest::of_bytes(content),
            executable: exec,
            path: RelPath::parse(path).unwrap(),
            size: content.len() as u64,
        }
    }

    #[test]
    fn canonical_form_is_sorted_and_stable() {
        let a = Manifest::new(vec![entry("b/x", b"2", true), entry("a", b"1", false)]).unwrap();
        let b = Manifest::new(vec![entry("a", b"1", false), entry("b/x", b"2", true)]).unwrap();
        assert_eq!(a, b);
        assert_eq!(a.to_canonical_json(), b.to_canonical_json());
        assert_eq!(a.digest(), b.digest());
        let json = String::from_utf8(a.to_canonical_json()).unwrap();
        let expected = format!(
            "{{\"entries\":[{{\"digest\":\"{}\",\"executable\":false,\"path\":\"a\",\"size\":1}},\
             {{\"digest\":\"{}\",\"executable\":true,\"path\":\"b/x\",\"size\":1}}],\"version\":1}}",
            Digest::of_bytes(b"1"),
            Digest::of_bytes(b"2")
        );
        assert_eq!(json, expected);
        // Golden digest: changing the canonical encoding is a breaking change.
        assert_eq!(
            Manifest::empty().to_canonical_json(),
            br#"{"entries":[],"version":1}"#
        );
        assert_eq!(
            Manifest::empty().digest(),
            Digest::of_bytes(br#"{"entries":[],"version":1}"#)
        );
        let back = Manifest::from_canonical_json(json.as_bytes()).unwrap();
        assert_eq!(back, a);
        assert_eq!(a.total_size(), 2);
        assert_eq!(a.get(&RelPath::parse("b/x").unwrap()).unwrap().size, 1);
    }

    #[test]
    fn non_canonical_input_rejected() {
        let m = Manifest::new(vec![entry("a", b"1", false), entry("b", b"2", false)]).unwrap();
        let json = String::from_utf8(m.to_canonical_json()).unwrap();
        let pretty = serde_json::to_string_pretty(&m).unwrap();
        assert!(Manifest::from_canonical_json(pretty.as_bytes()).is_err());
        // Swap entry order.
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        let mut es = v["entries"].as_array().unwrap().clone();
        es.reverse();
        let swapped = format!(
            "{{\"entries\":{},\"version\":1}}",
            serde_json::to_string(&es).unwrap()
        );
        assert!(Manifest::from_canonical_json(swapped.as_bytes()).is_err());
        // Unknown field, wrong version, key order.
        let extra = json.replacen("\"version\":1", "\"version\":1,\"x\":0", 1);
        assert!(Manifest::from_canonical_json(extra.as_bytes()).is_err());
        let v2 = json.replacen("\"version\":1", "\"version\":2", 1);
        assert!(Manifest::from_canonical_json(v2.as_bytes()).is_err());
        let reordered = format!(
            "{{\"version\":1,\"entries\":{}}}",
            serde_json::to_string(&v["entries"]).unwrap()
        );
        assert!(Manifest::from_canonical_json(reordered.as_bytes()).is_err());
        // Escaped non-ASCII is not canonical.
        let u = Manifest::new(vec![entry("é", b"1", false)]).unwrap();
        let uj = String::from_utf8(u.to_canonical_json()).unwrap();
        assert!(uj.contains('é'));
        assert!(Manifest::from_canonical_json(uj.as_bytes()).is_ok());
        let escaped = uj.replace('é', "\\u00e9");
        assert!(Manifest::from_canonical_json(escaped.as_bytes()).is_err());
        // Traversal paths are rejected at parse time.
        let evil = json.replacen("\"path\":\"a\"", "\"path\":\"../a\"", 1);
        assert!(Manifest::from_canonical_json(evil.as_bytes()).is_err());
    }

    #[test]
    fn duplicates_and_collisions_rejected() {
        assert!(Manifest::new(vec![entry("a", b"1", false), entry("a", b"2", false)]).is_err());
        assert!(Manifest::new(vec![
            entry("A.txt", b"1", false),
            entry("a.txt", b"2", false)
        ])
        .is_err());
        assert!(Manifest::new(vec![entry("a", b"1", false), entry("a/b", b"2", false)]).is_err());
        assert!(Manifest::new(vec![entry("A", b"1", false), entry("a/b", b"2", false)]).is_err());
        assert!(Manifest::new(vec![
            entry("Dir/a", b"1", false),
            entry("dir/b", b"2", false)
        ])
        .is_err());
        assert!(Manifest::new(vec![entry("ab", b"1", false), entry("a/b", b"2", false)]).is_ok());
        assert!(Manifest::new(vec![entry("d/a", b"1", false), entry("d/b", b"1", false)]).is_ok());
    }

    #[test]
    fn digest_changes_with_any_field() {
        let base = Manifest::new(vec![entry("a", b"1", false)])
            .unwrap()
            .digest();
        let variants = [
            Manifest::new(vec![entry("a", b"1", true)]).unwrap(),
            Manifest::new(vec![entry("b", b"1", false)]).unwrap(),
            Manifest::new(vec![entry("a", b"2", false)]).unwrap(),
        ];
        for v in variants {
            assert_ne!(v.digest(), base);
        }
    }
}
