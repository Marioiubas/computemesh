//! Cross-module tests: store, uploads, quotas, GC, crash recovery, staging,
//! collection, and property tests.

use std::fs;
use std::io::{self, Read};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use proptest::prelude::*;

use super::stage::stage_with;
use super::*;

fn cfg() -> StoreConfig {
    StoreConfig {
        max_blob_bytes: 1 << 30,
        max_total_bytes: 1 << 34,
        eviction_min_idle: Duration::ZERO,
        durable: false,
    }
}

fn open_store(dir: &Path, cfg: StoreConfig) -> BlobStore {
    BlobStore::open_dir(dir.join("artifacts"), cfg).unwrap()
}

fn count_entries(dir: &Path) -> usize {
    fs::read_dir(dir).map(|r| r.count()).unwrap_or(0)
}

fn tmp_count(store: &BlobStore) -> usize {
    count_entries(&store.root().join("tmp"))
}

fn put(store: &BlobStore, data: &[u8]) -> Digest {
    store.put_reader(data, None, None).unwrap().0
}

fn read_all(store: &BlobStore, d: &Digest) -> Vec<u8> {
    let mut v = Vec::new();
    store.open(d).unwrap().read_to_end(&mut v).unwrap();
    v
}

fn no_idle() -> GcPolicy {
    GcPolicy {
        target_bytes: Some(0),
        min_idle: Duration::ZERO,
    }
}

// ------------------------------------------------------------------- ingest

#[test]
fn put_and_read_back() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let (d, n) = s.put_reader(&b"hello world"[..], None, None).unwrap();
    assert_eq!(d, Digest::of_bytes(b"hello world"));
    assert_eq!(n, 11);
    assert!(s.has(&d).unwrap());
    assert_eq!(s.size(&d).unwrap(), Some(11));
    assert_eq!(read_all(&s, &d), b"hello world");
    let hex = d.hex();
    let path = s
        .root()
        .join("blobs/sha256")
        .join(&hex[..2])
        .join(&hex[2..]);
    assert!(path.is_file(), "two-level fan-out layout");
    assert_eq!(tmp_count(&s), 0);
    let empty = put(&s, b"");
    assert_eq!(read_all(&s, &empty), b"");
}

#[cfg(unix)]
#[test]
fn published_blobs_are_read_only() {
    use std::os::unix::fs::PermissionsExt;
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let d = put(&s, b"immutable");
    let hex = d.hex();
    let p = s
        .root()
        .join("blobs/sha256")
        .join(&hex[..2])
        .join(&hex[2..]);
    assert_eq!(fs::metadata(p).unwrap().permissions().mode() & 0o777, 0o444);
}

#[test]
fn identical_content_is_deduplicated() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let a = put(&s, b"same bytes");
    let b = put(&s, b"same bytes");
    let (c, _) = s.put_reader(&b"same bytes"[..], Some(a), None).unwrap();
    assert_eq!(a, b);
    assert_eq!(a, c);
    let st = s.stats().unwrap();
    assert_eq!(st.blob_count, 1);
    assert_eq!(st.total_bytes, 10);
    assert_eq!(tmp_count(&s), 0, "dedup discards the temp copy");
}

#[test]
fn digest_mismatch_rejected_and_temp_removed() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let wrong = Digest::of_bytes(b"something else");
    let err = s
        .put_reader(&b"payload"[..], Some(wrong), None)
        .unwrap_err();
    match err {
        ArtifactError::DigestMismatch { expected, actual } => {
            assert_eq!(expected, wrong);
            assert_eq!(actual, Digest::of_bytes(b"payload"));
        }
        e => panic!("unexpected {e}"),
    }
    assert!(!s.has(&Digest::of_bytes(b"payload")).unwrap());
    assert_eq!(tmp_count(&s), 0);
    assert_eq!(s.stats().unwrap().blob_count, 0);
}

#[test]
fn max_blob_size_enforced_while_streaming() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(
        t.path(),
        StoreConfig {
            max_blob_bytes: 100,
            ..cfg()
        },
    );
    let big = [7u8; 101];
    assert!(matches!(
        s.put_reader(&big[..], None, None),
        Err(ArtifactError::TooLarge { limit: 100 })
    ));
    assert!(matches!(
        s.put_reader(&big[..50], None, Some(49)),
        Err(ArtifactError::TooLarge { limit: 49 })
    ));
    assert!(s.put_reader(&big[..100], None, None).is_ok());
    assert_eq!(tmp_count(&s), 0);
}

#[test]
fn failing_reader_leaves_no_temp_file() {
    struct Failing(usize);
    impl Read for Failing {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.0 == 0 {
                return Err(io::Error::other("connection reset"));
            }
            self.0 -= 1;
            buf[0] = 1;
            Ok(1)
        }
    }
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    assert!(matches!(
        s.put_reader(Failing(3), None, None),
        Err(ArtifactError::Io(_))
    ));
    assert_eq!(tmp_count(&s), 0);
}

#[tokio::test]
async fn put_stream_async() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let data: Vec<u8> = (0..(3 * IO_BUF_SIZE + 11))
        .map(|i| (i % 251) as u8)
        .collect();
    let (d, n) = s.put_stream(&data[..], None, None).await.unwrap();
    assert_eq!(d, Digest::of_bytes(&data));
    assert_eq!(n, data.len() as u64);
    // Expected mismatch and size limit on the async path too.
    let err = s.put_stream(&data[..10], Some(d), None).await.unwrap_err();
    assert!(matches!(err, ArtifactError::DigestMismatch { .. }));
    let err = s.put_stream(&data[..], None, Some(10)).await.unwrap_err();
    assert!(matches!(err, ArtifactError::TooLarge { .. }));
    let (d2, _) = s
        .put_stream_pinned(&b"pinned"[..], None, None, Some("job:1"))
        .await
        .unwrap();
    assert_eq!(s.pins("job:1").unwrap(), vec![d2]);
    assert_eq!(tmp_count(&s), 0);
    let s2 = s.clone();
    let back = tokio::task::spawn_blocking(move || read_all(&s2, &d))
        .await
        .unwrap();
    assert_eq!(back, data);
}

/// Deterministic generated byte stream (never materialised) that records
/// the largest read request it ever received: the structural bound on how
/// much of the input the consumer buffers at once.
struct GenReader {
    remaining: u64,
    pos: u64,
    table: Vec<u8>,
    max_request: usize,
    calls: u64,
}

impl GenReader {
    fn new(len: u64) -> Self {
        // A 64 KiB + 7 pseudo-random table, read at a shifting phase, so the
        // stream does not repeat with any small period.
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        let table = (0..IO_BUF_SIZE + 7)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        GenReader {
            remaining: len,
            pos: 0,
            table,
            max_request: 0,
            calls: 0,
        }
    }
}

impl Read for GenReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.max_request = self.max_request.max(buf.len());
        self.calls += 1;
        let n = (buf.len() as u64).min(self.remaining) as usize;
        let mut filled = 0;
        while filled < n {
            let start = (self.pos % self.table.len() as u64) as usize;
            let take = (self.table.len() - start).min(n - filled);
            buf[filled..filled + take].copy_from_slice(&self.table[start..start + take]);
            filled += take;
            self.pos += take as u64 + 1; // skip one byte: phase shifts every lap
        }
        self.remaining -= n as u64;
        Ok(n)
    }
}

#[test]
fn large_file_ingested_with_bounded_buffer() {
    const SIZE: u64 = 200 * 1024 * 1024;
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let mut src = GenReader::new(SIZE);
    let (d, n) = s.put_reader(&mut src, None, None).unwrap();
    assert_eq!(n, SIZE);
    // The store never asked for more than one IO_BUF_SIZE buffer at a time,
    // so it never held more than that much of the input in memory.
    assert_eq!(src.max_request, IO_BUF_SIZE);
    assert!(src.calls >= SIZE / IO_BUF_SIZE as u64);
    assert_eq!(s.size(&d).unwrap(), Some(SIZE));
    // An independent streaming re-hash of what landed on disk agrees.
    assert!(s.verify(&d).unwrap());
    assert_eq!(tmp_count(&s), 0);
}

#[test]
fn put_file_refuses_symlinks() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let f = t.path().join("real.txt");
    fs::write(&f, b"data").unwrap();
    assert_eq!(s.put_file(&f).unwrap().0, Digest::of_bytes(b"data"));
    #[cfg(unix)]
    {
        let link = t.path().join("link.txt");
        std::os::unix::fs::symlink(&f, &link).unwrap();
        assert!(matches!(s.put_file(&link), Err(ArtifactError::Symlink(_))));
    }
}

// ------------------------------------------------------------ verification

#[cfg(unix)]
#[test]
fn corruption_detected_on_read_and_quarantined_by_verify() {
    use std::os::unix::fs::PermissionsExt;
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let d = put(&s, b"original content");
    s.pin(&d, "job:1").unwrap();
    let hex = d.hex();
    let p = s
        .root()
        .join("blobs/sha256")
        .join(&hex[..2])
        .join(&hex[2..]);
    fs::set_permissions(&p, fs::Permissions::from_mode(0o644)).unwrap();
    fs::write(&p, b"tampered content").unwrap();
    let mut v = Vec::new();
    let err = s.open(&d).unwrap().read_to_end(&mut v).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(!s.verify(&d).unwrap());
    assert!(!s.has(&d).unwrap());
    assert_eq!(s.stats().unwrap().total_bytes, 0);
    assert_eq!(count_entries(&s.root().join("quarantine")), 1);
    assert!(!p.exists());
    // The pin survives, so a re-fetched copy is protected again.
    assert_eq!(s.pins("job:1").unwrap(), vec![d]);
    assert_eq!(put(&s, b"original content"), d);
    assert!(s.verify(&d).unwrap());
    assert!(matches!(
        s.verify(&Digest::of_bytes(b"absent")),
        Err(ArtifactError::NotFound(_))
    ));
}

#[test]
fn open_from_offset() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let d = put(&s, b"0123456789");
    let mut v = Vec::new();
    s.open_from(&d, 4).unwrap().read_to_end(&mut v).unwrap();
    assert_eq!(v, b"456789");
    assert!(s.open_from(&d, 11).is_err());
    assert!(matches!(
        s.open(&Digest::of_bytes(b"nope")),
        Err(ArtifactError::NotFound(_))
    ));
}

// ------------------------------------------------------- crash consistency

#[test]
fn crash_leftovers_cleaned_on_reopen() {
    let t = tempfile::tempdir().unwrap();
    let (kept, lost, upload);
    {
        let s = open_store(t.path(), cfg());
        kept = put(&s, b"kept blob");
        lost = put(&s, b"file vanished");
        upload = s.begin_upload(Digest::of_bytes(b"partial"), 7).unwrap();
        s.write_at(&upload, 0, b"par").unwrap();
        assert_eq!(tmp_count(&s), 1);
    }
    let root = t.path().join("artifacts");
    // Simulate a crash mid-ingest: partial temp files and a nested dir.
    fs::write(root.join("tmp/123-4-x.part"), b"half a blob").unwrap();
    fs::create_dir_all(root.join("tmp/nested")).unwrap();
    fs::write(root.join("tmp/nested/y"), b"junk").unwrap();
    // Crash between rename and index insert: a blob file with no index row.
    let orphan = Digest::of_bytes(b"orphan after rename");
    let oh = orphan.hex();
    fs::create_dir_all(root.join("blobs/sha256").join(&oh[..2])).unwrap();
    fs::write(
        root.join("blobs/sha256").join(&oh[..2]).join(&oh[2..]),
        b"orphan after rename",
    )
    .unwrap();
    // An index row whose file is gone.
    let lh = lost.hex();
    let lp = root.join("blobs/sha256").join(&lh[..2]).join(&lh[2..]);
    #[cfg(not(unix))]
    {
        let mut p = fs::metadata(&lp).unwrap().permissions();
        p.set_readonly(!p.readonly());
        fs::set_permissions(&lp, p).unwrap();
    }
    fs::remove_file(&lp).unwrap();
    // A stray file that is not a digest.
    fs::write(
        root.join("blobs/sha256").join(&kept.hex()[..2]).join("zz"),
        b"?",
    )
    .unwrap();

    let s = open_store(t.path(), cfg());
    assert_eq!(tmp_count(&s), 0, "tmp/ wiped on open");
    assert!(s.has(&kept).unwrap());
    assert!(s.has(&orphan).unwrap(), "orphan blob indexed");
    assert_eq!(read_all(&s, &orphan), b"orphan after rename");
    assert!(!s.has(&lost).unwrap(), "stale index row dropped");
    assert_eq!(count_entries(&root.join("quarantine")), 1);
    assert_eq!(
        s.stats().unwrap().total_bytes,
        (b"kept blob".len() + b"orphan after rename".len()) as u64
    );
    assert!(
        s.upload_offset(&upload).is_err(),
        "uploads do not survive restart"
    );
    assert_eq!(s.stats().unwrap().reserved_bytes, 0);
}

#[test]
fn pins_survive_restart() {
    let t = tempfile::tempdir().unwrap();
    let d;
    {
        let s = open_store(t.path(), cfg());
        d = put(&s, b"pinned across restarts");
        assert!(s.pin(&d, "job:42").unwrap());
        assert!(!s.pin(&Digest::of_bytes(b"not yet"), "job:42").unwrap());
    }
    let s = open_store(t.path(), cfg());
    assert_eq!(s.pins("job:42").unwrap().len(), 2);
    assert_eq!(s.gc(&no_idle()).unwrap().deleted, 0);
    assert!(s.has(&d).unwrap());
    assert_eq!(s.unpin("job:42").unwrap(), 2);
    assert_eq!(s.gc(&no_idle()).unwrap().deleted, 1);
    assert!(!s.has(&d).unwrap());
}

// --------------------------------------------------------- quotas and GC

#[test]
fn quota_enforced_with_lru_eviction() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(
        t.path(),
        StoreConfig {
            max_total_bytes: 100,
            ..cfg()
        },
    );
    let a = s
        .put_reader_pinned(&[1u8; 60][..], None, None, Some("job:a"))
        .unwrap()
        .0;
    // Pinned A cannot be evicted: B does not fit.
    let err = s.put_reader(&[2u8; 60][..], None, None).unwrap_err();
    assert!(
        matches!(
            err,
            ArtifactError::QuotaExceeded {
                needed: 60,
                available: 40
            }
        ),
        "{err}"
    );
    assert_eq!(tmp_count(&s), 0);
    assert!(s.has(&a).unwrap());
    // Single blob larger than the total quota.
    assert!(matches!(
        s.put_reader(&[3u8; 101][..], None, None),
        Err(ArtifactError::TooLarge { limit: 100 })
    ));
    // Unpinned, A is evicted to make room.
    s.unpin("job:a").unwrap();
    let b = put(&s, &[2u8; 60]);
    assert!(!s.has(&a).unwrap());
    assert!(s.has(&b).unwrap());
    assert_eq!(s.stats().unwrap().total_bytes, 60);
    // Resumable uploads reserve their size up front.
    s.pin(&b, "job:b").unwrap();
    assert!(matches!(
        s.begin_upload(Digest::of_bytes(&[9u8; 50]), 50),
        Err(ArtifactError::QuotaExceeded { .. })
    ));
    let up = s.begin_upload(Digest::of_bytes(&[9u8; 40]), 40).unwrap();
    assert_eq!(s.stats().unwrap().reserved_bytes, 40);
    assert!(matches!(
        s.put_reader(&[5u8; 1][..], None, None),
        Err(ArtifactError::QuotaExceeded { .. })
    ));
    s.write_at(&up, 0, &[9u8; 40]).unwrap();
    s.finish_upload(&up, None).unwrap();
    let st = s.stats().unwrap();
    assert_eq!((st.total_bytes, st.reserved_bytes), (100, 0));
}

#[test]
fn eviction_respects_min_idle() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(
        t.path(),
        StoreConfig {
            max_total_bytes: 100,
            eviction_min_idle: Duration::from_secs(3600),
            ..cfg()
        },
    );
    let a = put(&s, &[1u8; 60]);
    // A was just stored (not yet pinned by its caller): protected.
    assert!(matches!(
        s.put_reader(&[2u8; 60][..], None, None),
        Err(ArtifactError::QuotaExceeded { .. })
    ));
    let r = s.gc(&GcPolicy {
        target_bytes: Some(0),
        min_idle: Duration::from_secs(3600),
    });
    assert_eq!(r.unwrap().deleted, 0);
    assert!(s.has(&a).unwrap());
}

#[test]
fn gc_is_lru_and_never_deletes_pinned_or_open_blobs() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let a = put(&s, b"aaaa");
    let b = put(&s, b"bbbb");
    let c = put(&s, b"cccc");
    let p = put(&s, b"pppp");
    let o = put(&s, b"oooo");
    s.pin(&p, "lease:7").unwrap();
    let reader = s.open(&o).unwrap();
    // Touch A so it becomes most recently used.
    drop(s.open(&a).unwrap());
    // Target 12 bytes of 20: two LRU unpinned blobs go: B then C.
    let r = s
        .gc(&GcPolicy {
            target_bytes: Some(12),
            min_idle: Duration::ZERO,
        })
        .unwrap();
    assert_eq!((r.deleted, r.freed_bytes, r.remaining_bytes), (2, 8, 12));
    assert!(!s.has(&b).unwrap() && !s.has(&c).unwrap());
    assert!(s.has(&a).unwrap() && s.has(&p).unwrap() && s.has(&o).unwrap());
    // Delete everything evictable: A goes; pinned P and open O stay.
    let r = s.gc(&no_idle()).unwrap();
    assert_eq!(r.deleted, 1);
    assert!(!s.has(&a).unwrap());
    assert!(s.has(&p).unwrap() && s.has(&o).unwrap());
    // The open reader still reads verified content.
    let mut v = Vec::new();
    let mut reader = reader;
    reader.read_to_end(&mut v).unwrap();
    assert_eq!(v, b"oooo");
    drop(reader);
    assert_eq!(s.gc(&no_idle()).unwrap().deleted, 1);
    assert!(!s.has(&o).unwrap());
    s.unpin_one(&p, "lease:7").unwrap();
    assert_eq!(s.gc(&no_idle()).unwrap().deleted, 1);
    assert_eq!(s.stats().unwrap(), StoreStats::default());
}

#[test]
fn gc_concurrent_with_readers_never_breaks_an_open_reader() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let stop = Arc::new(AtomicBool::new(false));
    let gc = {
        let (s, stop) = (s.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut runs = 0u64;
            while !stop.load(Ordering::Relaxed) {
                s.gc(&no_idle()).unwrap();
                runs += 1;
                // std's Mutex is not fair; give the other threads a turn.
                std::thread::sleep(Duration::from_micros(200));
            }
            runs
        })
    };
    let mut readers = Vec::new();
    for w in 0..4u8 {
        let s = s.clone();
        readers.push(std::thread::spawn(move || {
            for i in 0..150u32 {
                let data: Vec<u8> = format!("w{w}-i{}-", i % 7).repeat(50).into_bytes();
                let d = put(&s, &data);
                match s.open(&d) {
                    Ok(mut r) => {
                        // Once open succeeded, the blob must stay readable
                        // and verified even while GC runs.
                        let mut v = Vec::new();
                        r.read_to_end(&mut v).unwrap();
                        assert_eq!(v, data);
                    }
                    Err(ArtifactError::NotFound(_)) => {} // GC won the race
                    Err(e) => panic!("{e}"),
                }
            }
        }));
    }
    for r in readers {
        r.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    assert!(gc.join().unwrap() > 0);
    assert_eq!(s.stats().unwrap().open_readers, 0);
}

// ---------------------------------------------------------------- uploads

#[test]
fn resumable_upload_sequential_and_resume() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let data: Vec<u8> = (0..1000u32).map(|i| (i * 7 % 256) as u8).collect();
    let d = Digest::of_bytes(&data);
    let id = s.begin_upload(d, 1000).unwrap();
    assert_eq!(s.write_at(&id, 0, &data[..300]).unwrap(), 300);
    // "Connection drops"; the sender asks again and resumes.
    let again = s.begin_upload(d, 1000).unwrap();
    assert_eq!(again, id);
    assert_eq!(s.upload_offset(&id).unwrap(), 300);
    let st = s.upload_status(&id).unwrap();
    assert_eq!((st.expected, st.size, st.offset), (d, 1000, 300));
    // Same digest, different size: refused.
    assert!(s.begin_upload(d, 999).is_err());
    // Finishing early is refused but keeps the upload.
    assert!(s.finish_upload(&id, None).is_err());
    assert_eq!(s.upload_offset(&id).unwrap(), 300);
    assert_eq!(s.write_at(&id, 300, &data[300..1000]).unwrap(), 1000);
    assert_eq!(s.finish_upload(&id, Some("lease:9")).unwrap(), (d, 1000));
    assert_eq!(read_all(&s, &d), data);
    assert_eq!(s.pins("lease:9").unwrap(), vec![d]);
    assert!(s.upload_offset(&id).is_err(), "finished uploads are gone");
    assert_eq!(tmp_count(&s), 0);
    assert_eq!(s.stats().unwrap().reserved_bytes, 0);
    // Upload ids round-trip through their string form.
    let parsed: UploadId = id.to_string().parse().unwrap();
    assert_eq!(parsed, id);
    assert!("zz".parse::<UploadId>().is_err());
    assert!(id.to_string().to_uppercase().parse::<UploadId>().is_err());
}

#[test]
fn upload_rejects_gaps_bad_overlaps_and_overflow() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let data = b"abcdefghijklmnopqrstuvwxyz";
    let d = Digest::of_bytes(data);
    let id = s.begin_upload(d, 26).unwrap();
    // Out of order / gap.
    assert!(matches!(
        s.write_at(&id, 5, b"fgh"),
        Err(ArtifactError::Upload(_))
    ));
    assert_eq!(s.upload_offset(&id).unwrap(), 0);
    assert_eq!(s.write_at(&id, 0, b"abcdefghij").unwrap(), 10);
    assert!(s.write_at(&id, 11, b"lm").is_err(), "gap of one byte");
    // Overlap that agrees: idempotent retransmission, plus extension.
    assert_eq!(s.write_at(&id, 0, b"abcdefghij").unwrap(), 10);
    assert_eq!(s.write_at(&id, 5, b"fghijklmno").unwrap(), 15);
    assert_eq!(s.write_at(&id, 3, b"de").unwrap(), 15);
    // Overlap that disagrees: rejected, nothing written.
    assert!(matches!(
        s.write_at(&id, 10, b"KLMNOpq"),
        Err(ArtifactError::Upload(_))
    ));
    assert!(s.write_at(&id, 14, b"Xpq").is_err());
    assert_eq!(s.upload_offset(&id).unwrap(), 15);
    // Past the declared size.
    assert!(s.write_at(&id, 15, b"pqrstuvwxyz!").is_err());
    assert!(s.write_at(&id, u64::MAX, b"x").is_err());
    assert_eq!(s.write_at(&id, 15, b"pqrstuvwxyz").unwrap(), 26);
    // Zero-length writes are harmless.
    assert_eq!(s.write_at(&id, 26, b"").unwrap(), 26);
    assert_eq!(s.finish_upload(&id, None).unwrap(), (d, 26));
    assert_eq!(read_all(&s, &d), data);
}

#[test]
fn upload_digest_mismatch_discards_everything() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let claimed = Digest::of_bytes(b"the real thing");
    let id = s.begin_upload(claimed, 14).unwrap();
    s.write_at(&id, 0, b"a forged thing").unwrap();
    assert!(matches!(
        s.finish_upload(&id, None),
        Err(ArtifactError::DigestMismatch { .. })
    ));
    assert!(!s.has(&claimed).unwrap());
    assert!(s.upload_offset(&id).is_err());
    assert_eq!(tmp_count(&s), 0);
    assert_eq!(s.stats().unwrap().reserved_bytes, 0);
    // A fresh upload of the same digest starts from zero.
    let id2 = s.begin_upload(claimed, 14).unwrap();
    assert_ne!(id2, id);
    assert_eq!(s.upload_offset(&id2).unwrap(), 0);
}

#[test]
fn abort_and_expire_uploads() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let id = s.begin_upload(Digest::of_bytes(b"x"), 1).unwrap();
    assert_eq!(tmp_count(&s), 1);
    s.abort_upload(&id).unwrap();
    assert_eq!(tmp_count(&s), 0);
    assert!(s.abort_upload(&id).is_err());
    assert!(s.write_at(&id, 0, b"x").is_err());
    let id = s.begin_upload(Digest::of_bytes(b"y"), 1).unwrap();
    assert_eq!(s.expire_uploads(Duration::from_secs(3600)), 0);
    assert_eq!(s.expire_uploads(Duration::ZERO), 1);
    assert!(s.upload_offset(&id).is_err());
    assert_eq!(tmp_count(&s), 0);
    assert_eq!(s.stats().unwrap().reserved_bytes, 0);
    assert!(s
        .begin_upload(Digest::of_bytes(b"z"), (1 << 30) + 1)
        .is_err());
}

#[test]
fn claimed_uploads_are_independent_per_sender() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let data: Vec<u8> = (0..1000u32).map(|i| (i * 13 % 256) as u8).collect();
    let d = Digest::of_bytes(&data);
    // Two live senders of the same digest get separate uploads.
    let a = s.claim_upload(d, 1000, "admin").unwrap();
    let b = s.claim_upload(d, 1000, "admin").unwrap();
    assert_ne!(a, b);
    assert_eq!(s.stats().unwrap().reserved_bytes, 2000);
    assert_eq!(s.write_at(&a, 0, &data[..600]).unwrap(), 600);
    assert_eq!(s.upload_offset(&b).unwrap(), 0);
    assert_eq!(s.write_at(&b, 0, &data).unwrap(), 1000);
    assert_eq!(s.finish_upload(&b, None).unwrap(), (d, 1000));
    // A finishes later: verified in full, then deduplicated.
    assert_eq!(s.write_at(&a, 600, &data[600..]).unwrap(), 1000);
    assert_eq!(s.finish_upload(&a, Some("lease:1")).unwrap(), (d, 1000));
    assert_eq!(s.pins("lease:1").unwrap(), vec![d]);
    let st = s.stats().unwrap();
    assert_eq!(
        (st.blob_count, st.reserved_bytes, st.active_uploads),
        (1, 0, 0)
    );
    assert_eq!(tmp_count(&s), 0);

    // A released upload is resumed by the same holder only.
    let e = Digest::of_bytes(&data[..500]);
    let a = s.claim_upload(e, 500, "lease:7").unwrap();
    s.write_at(&a, 0, &data[..200]).unwrap();
    let spare = s.claim_upload(e, 500, "lease:7").unwrap();
    assert_ne!(spare, a, "a is still claimed");
    s.release_upload(&a);
    assert_ne!(
        s.claim_upload(e, 500, "lease:8").unwrap(),
        a,
        "other holder"
    );
    assert_eq!(s.claim_upload(e, 500, "lease:7").unwrap(), a);
    assert_eq!(s.upload_offset(&a).unwrap(), 200);
    // Ending a holder aborts its unclaimed uploads, not claimed ones.
    s.release_upload(&spare);
    assert_eq!(s.abort_unclaimed_uploads_of("lease:7"), 1, "the spare one");
    assert!(s.upload_offset(&spare).is_err());
    assert!(s.upload_offset(&a).is_ok());
    s.release_upload(&a);
    assert_eq!(s.abort_unclaimed_uploads_of("lease:7"), 1);
    assert!(s.upload_offset(&a).is_err());
    assert_eq!(s.abort_unclaimed_uploads_of("lease:8"), 0, "still claimed");
}

#[test]
fn upload_of_existing_blob_deduplicates() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let d = put(&s, b"already here");
    let id = s.begin_upload(d, 12).unwrap();
    s.write_at(&id, 0, b"already here").unwrap();
    s.finish_upload(&id, None).unwrap();
    let st = s.stats().unwrap();
    assert_eq!((st.blob_count, st.total_bytes), (1, 12));
    assert_eq!(tmp_count(&s), 0);
}

// ---------------------------------------------------------------- manifests

fn write_tree(root: &Path, files: &[(&str, &[u8], bool)]) {
    for (p, data, exec) in files {
        let path = root.join(p);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, data).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = if *exec { 0o755 } else { 0o644 };
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
        }
        let _ = exec;
    }
}

#[test]
fn manifest_builder_walks_and_dedups() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let src = t.path().join("project");
    write_tree(
        &src,
        &[
            ("scene.blend", b"big scene", false),
            ("textures/a.png", b"same", false),
            ("textures/b.png", b"same", false),
            ("bin/render.sh", b"#!/bin/sh\n", true),
        ],
    );
    fs::create_dir_all(src.join("empty_dir")).unwrap();
    let mut b = ManifestBuilder::new(&s).pin_as("job:1");
    b.add_path(&src, None).unwrap();
    let extra = t.path().join("extra.txt");
    fs::write(&extra, b"extra").unwrap();
    b.add_path(&extra, Some(&RelPath::parse("conf/extra.txt").unwrap()))
        .unwrap();
    let m = b.finish().unwrap();
    let paths: Vec<&str> = m.entries().iter().map(|e| e.path.as_str()).collect();
    assert_eq!(
        paths,
        [
            "bin/render.sh",
            "conf/extra.txt",
            "scene.blend",
            "textures/a.png",
            "textures/b.png"
        ]
    );
    assert_eq!(m.entries()[0].executable, cfg!(unix));
    assert!(!m.entries()[2].executable);
    assert_eq!(
        s.stats().unwrap().blob_count,
        4,
        "identical textures stored once"
    );
    assert_eq!(s.pins("job:1").unwrap().len(), 4);
    // Directory under a prefix, and a single file without a name.
    let mut b = ManifestBuilder::new(&s);
    b.add_path(&src.join("textures"), Some(&RelPath::parse("tex").unwrap()))
        .unwrap();
    assert!(b.add_path(&extra, None).is_err());
    let m2 = b.finish().unwrap();
    assert_eq!(m2.entries()[0].path.as_str(), "tex/a.png");
    // Same tree, same digest.
    let mut b = ManifestBuilder::new(&s);
    b.add_path(&src.join("textures"), Some(&RelPath::parse("tex").unwrap()))
        .unwrap();
    assert_eq!(b.finish().unwrap().digest(), m2.digest());
    // Overlapping add_path calls produce duplicates: rejected.
    let mut b = ManifestBuilder::new(&s);
    b.add_path(&extra, Some(&RelPath::parse("x").unwrap()))
        .unwrap();
    b.add_path(&extra, Some(&RelPath::parse("x").unwrap()))
        .unwrap();
    assert!(b.finish().is_err());
    // Manifests round-trip through the store.
    let md = s.put_manifest(&m, None).unwrap();
    assert_eq!(md, m.digest());
    assert_eq!(s.get_manifest(&md).unwrap(), m);
    assert!(s.missing(&m).unwrap().is_empty());
}

#[cfg(unix)]
#[test]
fn manifest_builder_rejects_symlinks_and_special_files() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let outside = t.path().join("secret");
    fs::write(&outside, b"do not ingest").unwrap();

    let src = t.path().join("src1");
    write_tree(&src, &[("ok.txt", b"ok", false)]);
    std::os::unix::fs::symlink(&outside, src.join("link")).unwrap();
    let err = ManifestBuilder::new(&s)
        .add_path(&src, None)
        .map(|_| ())
        .unwrap_err();
    assert!(matches!(err, ArtifactError::Symlink(_)), "{err}");
    assert!(err.to_string().contains("symlink"));

    let src2 = t.path().join("src2");
    write_tree(&src2, &[("ok.txt", b"ok", false)]);
    std::os::unix::fs::symlink(t.path(), src2.join("dirlink")).unwrap();
    let err = ManifestBuilder::new(&s)
        .add_path(&src2, None)
        .map(|_| ())
        .unwrap_err();
    assert!(matches!(err, ArtifactError::Symlink(_)));

    let top = t.path().join("toplink");
    std::os::unix::fs::symlink(&src, &top).unwrap();
    let err = ManifestBuilder::new(&s)
        .add_path(&top, None)
        .map(|_| ())
        .unwrap_err();
    assert!(matches!(err, ArtifactError::Symlink(_)));

    let src3 = t.path().join("src3");
    fs::create_dir(&src3).unwrap();
    let fifo = src3.join("pipe");
    let c = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o644) }, 0);
    let err = ManifestBuilder::new(&s)
        .add_path(&src3, None)
        .map(|_| ())
        .unwrap_err();
    assert!(
        matches!(err, ArtifactError::UnsupportedFileType(_)),
        "{err}"
    );
    assert!(!s.has(&Digest::of_bytes(b"do not ingest")).unwrap());

    // Invalid (non-portable) names are rejected, not silently renamed.
    let src4 = t.path().join("src4");
    write_tree(&src4, &[("a:b", b"x", false)]);
    assert!(matches!(
        ManifestBuilder::new(&s).add_path(&src4, None).map(|_| ()),
        Err(ArtifactError::InvalidPath { .. })
    ));
}

// ------------------------------------------------------------------ staging

fn manifest_of(s: &BlobStore, files: &[(&str, &[u8], bool)]) -> Manifest {
    let entries = files
        .iter()
        .map(|(p, data, exec)| Entry {
            digest: put(s, data),
            executable: *exec,
            path: RelPath::parse(p).unwrap(),
            size: data.len() as u64,
        })
        .collect();
    Manifest::new(entries).unwrap()
}

fn check_staged(ws: &Path, files: &[(&str, &[u8], bool)]) {
    for (p, data, exec) in files {
        let path = RelPath::parse(p).unwrap().to_native(ws);
        assert_eq!(&fs::read(&path).unwrap()[..], *data, "{p}");
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            let md = fs::symlink_metadata(&path).unwrap();
            assert!(md.file_type().is_file());
            let want = if *exec { 0o755 } else { 0o644 };
            assert_eq!(md.permissions().mode() & 0o777, want, "{p}");
            assert_eq!(md.nlink(), 1, "{p} must be a copy, not a hard link");
        }
        let _ = exec;
    }
}

#[test]
fn stage_copies_with_modes_both_paths() {
    let files: &[(&str, &[u8], bool)] = &[
        ("run.sh", b"#!/bin/sh\necho hi\n", true),
        ("data/in.txt", b"input", false),
        ("data/deep/er/x.bin", &[0u8, 1, 2, 255], false),
        ("data/empty", b"", false),
        ("dup1", b"same", false),
        ("dup2", b"same", true),
    ];
    for allow_clone in [true, false] {
        let t = tempfile::tempdir().unwrap();
        let s = open_store(t.path(), cfg());
        let m = manifest_of(&s, files);
        let ws = t.path().join("ws");
        fs::create_dir(&ws).unwrap();
        stage_with(&s, &m, &ws, allow_clone).unwrap();
        check_staged(&ws, files);
        // Writing to the workspace never touches the store.
        fs::write(ws.join("data/in.txt"), b"modified by the task").unwrap();
        for d in m.blob_digests() {
            assert!(s.verify(&d).unwrap());
        }
        assert_eq!(s.stats().unwrap().open_readers, 0);
    }
}

/// 1.2.1: a cached blob rewritten in place (e.g. by a task running as the
/// worker's user) is never staged, on either path. The copy path checks it
/// while reading; the macOS clone path hashes the clone.
#[test]
fn stage_refuses_tampered_blob_both_paths() {
    for allow_clone in [true, false] {
        let t = tempfile::tempdir().unwrap();
        let s = open_store(t.path(), cfg());
        let m = manifest_of(&s, &[("in.txt", b"original bytes", false)]);
        let d = m.blob_digests().into_iter().next().unwrap();
        let blob = s.blob_path_for_staging(&d);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&blob, fs::Permissions::from_mode(0o644)).unwrap();
        }
        #[cfg(not(unix))]
        {
            let mut p = fs::metadata(&blob).unwrap().permissions();
            #[allow(clippy::permissions_set_readonly_false)]
            p.set_readonly(false);
            fs::set_permissions(&blob, p).unwrap();
        }
        fs::write(&blob, b"tampered bytes").unwrap();
        let ws = t.path().join("ws");
        fs::create_dir(&ws).unwrap();
        assert!(
            stage_with(&s, &m, &ws, allow_clone).is_err(),
            "tampered blob staged (allow_clone={allow_clone})"
        );
        // Neither path leaves the tampered bytes in the workspace (the copy
        // path detects the mismatch at the end of the read and removes the
        // partial file; without APFS the clone path is the copy path).
        assert!(
            !ws.join("in.txt").exists(),
            "tampered file left in the workspace (allow_clone={allow_clone})"
        );
        // The corrupt copy is quarantined, so a retry fetches it again.
        assert!(
            !s.has(&d).unwrap(),
            "tampered blob still in the store (allow_clone={allow_clone})"
        );
    }
}

#[test]
fn stage_refuses_unsafe_destinations() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let m = manifest_of(&s, &[("a/b.txt", b"payload", false)]);

    // Non-empty destination (left over from a previous task).
    let ws = t.path().join("ws1");
    fs::create_dir(&ws).unwrap();
    fs::write(ws.join("leftover"), b"x").unwrap();
    assert!(matches!(stage(&s, &m, &ws), Err(ArtifactError::Unsafe(_))));

    // Missing destination.
    assert!(stage(&s, &m, &t.path().join("absent")).is_err());

    // Destination is a file.
    let f = t.path().join("file");
    fs::write(&f, b"").unwrap();
    assert!(stage(&s, &m, &f).is_err());

    #[cfg(unix)]
    {
        let outside = t.path().join("outside");
        fs::create_dir(&outside).unwrap();
        // A symlink planted in the destination by a previous task.
        let ws = t.path().join("ws2");
        fs::create_dir(&ws).unwrap();
        std::os::unix::fs::symlink(&outside, ws.join("a")).unwrap();
        assert!(matches!(stage(&s, &m, &ws), Err(ArtifactError::Unsafe(_))));
        assert_eq!(
            count_entries(&outside),
            0,
            "nothing written through the link"
        );
        // The destination itself is a symlink.
        let link = t.path().join("ws3");
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        assert!(matches!(
            stage(&s, &m, &link),
            Err(ArtifactError::Symlink(_))
        ));
        assert_eq!(count_entries(&outside), 0);
    }
}

#[test]
fn stage_fails_before_writing_if_blobs_missing() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let m = Manifest::new(vec![Entry {
        digest: Digest::of_bytes(b"never stored"),
        executable: false,
        path: RelPath::parse("x").unwrap(),
        size: 12,
    }])
    .unwrap();
    assert_eq!(
        s.missing(&m).unwrap(),
        vec![Digest::of_bytes(b"never stored")]
    );
    let ws = t.path().join("ws");
    fs::create_dir(&ws).unwrap();
    assert!(matches!(
        stage(&s, &m, &ws),
        Err(ArtifactError::NotFound(_))
    ));
    assert_eq!(count_entries(&ws), 0);
}

// --------------------------------------------------------------- collection

fn pats(p: &[&str]) -> Vec<GlobPattern> {
    p.iter().map(|s| GlobPattern::parse(s).unwrap()).collect()
}

#[test]
fn collect_matches_patterns() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let ws = t.path().join("ws");
    write_tree(
        &ws,
        &[
            ("out/frame_001.png", b"f1", false),
            ("out/sub/frame_002.png", b"f2", false),
            ("out/notes.txt", b"n", false),
            ("log.txt", b"log", false),
            ("tool", b"bin", true),
            ("scratch/big.tmp", b"ignored", false),
        ],
    );
    let m = collect(
        &s,
        &ws,
        &pats(&["out/**/*.png", "*.txt", "too?"]),
        &CollectLimits::default(),
        Some("lease:5"),
    )
    .unwrap();
    let paths: Vec<&str> = m.entries().iter().map(|e| e.path.as_str()).collect();
    assert_eq!(
        paths,
        [
            "log.txt",
            "out/frame_001.png",
            "out/sub/frame_002.png",
            "tool"
        ]
    );
    assert_eq!(
        m.get(&RelPath::parse("tool").unwrap()).unwrap().executable,
        cfg!(unix)
    );
    assert_eq!(s.pins("lease:5").unwrap().len(), 4);
    assert!(collect(
        &s,
        &ws,
        &pats(&["nothing/*"]),
        &CollectLimits::default(),
        None
    )
    .unwrap()
    .is_empty());
}

#[test]
fn collect_enforces_limits() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let ws = t.path().join("ws");
    write_tree(
        &ws,
        &[
            ("a", &[1u8; 10], false),
            ("b", &[2u8; 10], false),
            ("c", &[3u8; 30], false),
        ],
    );
    let all = pats(&["**"]);
    let lim = |files, total, single| CollectLimits {
        max_files: files,
        max_total_bytes: total,
        max_file_bytes: single,
    };
    assert!(collect(&s, &ws, &all, &lim(3, 50, 30), None).is_ok());
    for l in [lim(2, 50, 30), lim(3, 49, 30), lim(3, 50, 29)] {
        assert!(
            matches!(
                collect(&s, &ws, &all, &l, None),
                Err(ArtifactError::LimitExceeded(_))
            ),
            "{l:?}"
        );
    }
    // Limits only count matched files.
    assert!(collect(&s, &ws, &pats(&["[ab]"]), &lim(2, 20, 10), None).is_ok());
}

#[cfg(unix)]
#[test]
fn collect_never_follows_symlinks() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let secret_dir = t.path().join("secret");
    write_tree(&secret_dir, &[("key.pem", b"PRIVATE", false)]);
    let ws = t.path().join("ws");
    write_tree(&ws, &[("out/real.txt", b"real", false)]);
    std::os::unix::fs::symlink(secret_dir.join("key.pem"), ws.join("out/leak.txt")).unwrap();
    std::os::unix::fs::symlink(&secret_dir, ws.join("dirlink")).unwrap();
    // A matched symlink is an error, never followed.
    let err = collect(&s, &ws, &pats(&["out/*"]), &CollectLimits::default(), None).unwrap_err();
    assert!(matches!(err, ArtifactError::Symlink(_)), "{err}");
    // Unmatched symlinks (file or directory) are ignored, and the symlinked
    // directory is not descended into even by `**`-style patterns.
    let m = collect(
        &s,
        &ws,
        &pats(&["out/real.txt", "dirlink/**"]),
        &CollectLimits::default(),
        None,
    )
    .unwrap();
    assert_eq!(m.len(), 1);
    assert!(!s.has(&Digest::of_bytes(b"PRIVATE")).unwrap());
    // Invalid names that match are reported, not dropped.
    write_tree(&ws, &[("out2/CON", b"x", false)]);
    assert!(matches!(
        collect(&s, &ws, &pats(&["out2/*"]), &CollectLimits::default(), None),
        Err(ArtifactError::InvalidPath { .. })
    ));
    // The workspace itself must not be a symlink.
    let link = t.path().join("wslink");
    std::os::unix::fs::symlink(&ws, &link).unwrap();
    assert!(matches!(
        collect(&s, &link, &pats(&["**"]), &CollectLimits::default(), None),
        Err(ArtifactError::Symlink(_))
    ));
}

#[test]
fn collect_rejects_case_collisions_where_creatable() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let ws = t.path().join("ws");
    fs::create_dir(&ws).unwrap();
    fs::write(ws.join("A.txt"), b"upper").unwrap();
    fs::write(ws.join("a.txt"), b"lower").unwrap();
    if count_entries(&ws) < 2 {
        return; // case-insensitive filesystem: the collision cannot exist
    }
    assert!(matches!(
        collect(&s, &ws, &pats(&["*.txt"]), &CollectLimits::default(), None),
        Err(ArtifactError::InvalidManifest(_))
    ));
}

// ---------------------------------------------------------- property tests

fn path_token() -> impl Strategy<Value = &'static str> {
    prop::sample::select(vec![
        "a", "B", "x.txt", "..", ".", "/", "//", "\\", ":", "C:", "\0", " ", "CON", "nul.txt", "é",
        "*", "?", "-", "_", "...", "a.", "\n", "%2e%2e",
    ])
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 512, .. ProptestConfig::default() })]

    /// Anything `RelPath::parse` accepts, joined onto a root, stays strictly
    /// below that root on both Unix and Windows path semantics.
    #[test]
    fn relpath_never_escapes(tokens in prop::collection::vec(path_token(), 0..10),
                             noise in "\\PC{0,12}") {
        for s in [tokens.concat(), noise.clone(), format!("{}{}", tokens.concat(), noise)] {
            let Ok(p) = RelPath::parse(&s) else { continue };
            prop_assert!(!s.is_empty());
            prop_assert!(!s.starts_with('/'));
            prop_assert!(!s.contains('\\') && !s.contains(':') && !s.contains('\0'));
            for c in s.split('/') {
                prop_assert!(!c.is_empty() && c != "." && c != "..");
            }
            let root = Path::new("/srv/ws");
            let joined = p.to_native(root);
            prop_assert!(joined.starts_with(root) && joined != root);
            let mut depth: i64 = 0;
            for c in joined.strip_prefix(root).unwrap().components() {
                match c {
                    std::path::Component::Normal(_) => depth += 1,
                    _ => prop_assert!(false, "non-normal component in {s:?}"),
                }
            }
            prop_assert_eq!(depth as usize, p.depth());
            prop_assert_eq!(RelPath::parse(p.as_str()).unwrap(), p.clone());
        }
    }
}

fn arb_files() -> impl Strategy<Value = Vec<(Vec<String>, Vec<u8>, bool)>> {
    let comp = prop::sample::select(vec!["a", "b", "C", "dir", "x.txt", "Y.bin", "é", "日本"])
        .prop_map(str::to_string);
    prop::collection::vec(
        (
            prop::collection::vec(comp, 1..4),
            prop::collection::vec(any::<u8>(), 0..300),
            any::<bool>(),
        ),
        0..8,
    )
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 48, .. ProptestConfig::default() })]

    /// stage(manifest) followed by collect(**) reproduces the manifest
    /// exactly (same entries, same digest), via both copy paths.
    #[test]
    fn stage_then_collect_round_trips(files in arb_files(), allow_clone in any::<bool>()) {
        let t = tempfile::tempdir().unwrap();
        let s = open_store(t.path(), cfg());
        let mut entries = Vec::new();
        for (comps, data, exec) in &files {
            let Ok(path) = RelPath::parse(&comps.join("/")) else { continue };
            entries.push(Entry {
                digest: put(&s, data),
                executable: *exec && cfg!(unix),
                path,
                size: data.len() as u64,
            });
        }
        let Ok(m) = Manifest::new(entries) else {
            return Ok(()); // generated a collision; covered by unit tests
        };
        let ws = t.path().join("ws");
        fs::create_dir(&ws).unwrap();
        stage_with(&s, &m, &ws, allow_clone).unwrap();
        let back = collect(&s, &ws, &pats(&["**"]), &CollectLimits::default(), None).unwrap();
        prop_assert_eq!(&back, &m);
        prop_assert_eq!(back.digest(), m.digest());
        let md = s.put_manifest(&m, None).unwrap();
        prop_assert_eq!(s.get_manifest(&md).unwrap(), m);
    }
}

#[test]
fn store_is_send_sync_clone() {
    fn is<T: Send + Sync + Clone + 'static>() {}
    is::<BlobStore>();
}

// ---------------------------------------------------------------- full disk

/// The index cannot record a new blob: its file does not stay behind to
/// take up the space that is missing, and the same upload works later.
#[test]
fn a_blob_the_full_index_cannot_record_is_deleted_again() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    let old = put(&s, b"old");
    let data = b"new";
    let d = Digest::of_bytes(data);
    let path = {
        let hex = d.hex();
        s.root()
            .join("blobs/sha256")
            .join(&hex[..2])
            .join(&hex[2..])
    };
    let upload = |owner| {
        let id = s.claim_upload(d, 3, "w").unwrap();
        s.write_at(&id, 0, data).unwrap();
        s.finish_upload(&id, owner)
    };
    for owner in [None, Some("lease:1")] {
        s.set_index_full(true);
        let e = upload(owner).unwrap_err();
        assert!(e.is_disk_full(), "{e}");
        assert!(!path.exists() && !s.has(&d).unwrap());
        assert_eq!((tmp_count(&s), s.stats().unwrap().reserved_bytes), (0, 0));
        // Reading does not need space.
        assert_eq!(read_all(&s, &old), b"old");
    }
    s.set_index_full(false);
    upload(Some("lease:1")).unwrap();
    assert_eq!(read_all(&s, &d), data);
    assert_eq!(s.pins("lease:1").unwrap(), [d]);
    assert_eq!(s.stats().unwrap().total_bytes, 6);
}

#[test]
fn space_is_checked_against_the_real_disk() {
    let t = tempfile::tempdir().unwrap();
    let s = open_store(t.path(), cfg());
    s.check_space(1).unwrap();
    if cfg!(unix) {
        let e = s.check_space(1 << 60).unwrap_err();
        assert!(e.is_disk_full(), "{e}");
    }
}
