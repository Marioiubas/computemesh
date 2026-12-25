//! The store's private SQLite index (`<root>/index.db`).
//!
//! Records which blobs exist (with size and last access), and which owners
//! pin which digests. The blob files on disk are the source of truth for
//! *existence*: on open, [`super::BlobStore`] reconciles the `blobs` table
//! against the directory. Pins exist only here, so the database uses
//! `synchronous=FULL` when the store is configured as durable.

use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension};

use super::digest::Digest;
use super::error::{ArtifactError, Result};

const MIGRATIONS: &[&str] = &["CREATE TABLE blobs (
         digest         TEXT    PRIMARY KEY,
         size           INTEGER NOT NULL,
         created_ms     INTEGER NOT NULL,
         last_access_ms INTEGER NOT NULL,
         access_seq     INTEGER NOT NULL
     ) WITHOUT ROWID;
     CREATE INDEX blobs_lru ON blobs(access_seq);
     CREATE TABLE pins (
         owner      TEXT    NOT NULL,
         digest     TEXT    NOT NULL,
         created_ms INTEGER NOT NULL,
         PRIMARY KEY (owner, digest)
     ) WITHOUT ROWID;
     CREATE INDEX pins_digest ON pins(digest);"];

pub(crate) struct Index {
    conn: Connection,
    /// Next value of the monotonic access counter used for LRU order.
    /// (Wall-clock milliseconds tie and can go backwards; a counter cannot.)
    next_seq: i64,
    /// For tests: writes that take space fail as on a full disk.
    #[cfg(test)]
    pub(crate) full: bool,
}

fn hex(d: &Digest) -> String {
    d.hex()
}

fn parse_hex(s: String) -> Result<Digest> {
    Digest::from_hex(&s)
}

impl Index {
    pub(crate) fn open(path: &Path, durable: bool) -> Result<Index> {
        let mut conn = Connection::open(path)?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        let mode: String =
            conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(ArtifactError::Io(std::io::Error::other(format!(
                "artifact index refused WAL mode ({mode})"
            ))));
        }
        conn.pragma_update(None, "synchronous", if durable { "FULL" } else { "NORMAL" })?;
        let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
        let target = MIGRATIONS.len() as i64;
        if version > target {
            return Err(ArtifactError::Io(std::io::Error::other(format!(
                "artifact index schema v{version} is newer than this build (v{target})"
            ))));
        }
        for (i, sql) in MIGRATIONS.iter().enumerate().skip(version as usize) {
            let tx = conn.transaction()?;
            tx.execute_batch(sql)?;
            tx.pragma_update(None, "user_version", i as i64 + 1)?;
            tx.commit()?;
        }
        let max_seq: Option<i64> =
            conn.query_row("SELECT MAX(access_seq) FROM blobs", [], |r| r.get(0))?;
        Ok(Index {
            conn,
            next_seq: max_seq.unwrap_or(0) + 1,
            #[cfg(test)]
            full: false,
        })
    }

    fn space(&self) -> Result<()> {
        #[cfg(test)]
        if self.full {
            let e = rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL);
            return Err(rusqlite::Error::SqliteFailure(e, None).into());
        }
        Ok(())
    }

    fn seq(&mut self) -> i64 {
        let s = self.next_seq;
        self.next_seq += 1;
        s
    }

    pub(crate) fn insert_blob(&mut self, d: &Digest, size: u64, now_ms: i64) -> Result<()> {
        self.space()?;
        let seq = self.seq();
        self.conn.execute(
            "INSERT INTO blobs (digest, size, created_ms, last_access_ms, access_seq)
             VALUES (?1, ?2, ?3, ?3, ?4)
             ON CONFLICT(digest) DO UPDATE SET last_access_ms = ?3, access_seq = ?4",
            params![hex(d), size as i64, now_ms, seq],
        )?;
        Ok(())
    }

    pub(crate) fn touch(&mut self, d: &Digest, now_ms: i64) -> Result<()> {
        self.space()?;
        let seq = self.seq();
        self.conn.execute(
            "UPDATE blobs SET last_access_ms = ?2, access_seq = ?3 WHERE digest = ?1",
            params![hex(d), now_ms, seq],
        )?;
        Ok(())
    }

    pub(crate) fn remove_blob(&mut self, d: &Digest) -> Result<()> {
        self.conn
            .execute("DELETE FROM blobs WHERE digest = ?1", params![hex(d)])?;
        Ok(())
    }

    pub(crate) fn blob_size(&self, d: &Digest) -> Result<Option<u64>> {
        let v: Option<i64> = self
            .conn
            .query_row(
                "SELECT size FROM blobs WHERE digest = ?1",
                params![hex(d)],
                |r| r.get(0),
            )
            .optional()?;
        Ok(v.map(|s| s as u64))
    }

    pub(crate) fn all_blobs(&self) -> Result<Vec<(Digest, u64)>> {
        let mut st = self.conn.prepare("SELECT digest, size FROM blobs")?;
        let rows = st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
        let mut out = Vec::new();
        for row in rows {
            let (h, s) = row?;
            out.push((parse_hex(h)?, s as u64));
        }
        Ok(out)
    }

    pub(crate) fn total_size(&self) -> Result<u64> {
        let v: Option<i64> = self
            .conn
            .query_row("SELECT SUM(size) FROM blobs", [], |r| r.get(0))?;
        Ok(v.unwrap_or(0) as u64)
    }

    pub(crate) fn blob_count(&self) -> Result<u64> {
        let v: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))?;
        Ok(v as u64)
    }

    pub(crate) fn pin(&mut self, d: &Digest, owner: &str, now_ms: i64) -> Result<()> {
        self.space()?;
        self.conn.execute(
            "INSERT OR IGNORE INTO pins (owner, digest, created_ms) VALUES (?1, ?2, ?3)",
            params![owner, hex(d), now_ms],
        )?;
        Ok(())
    }

    pub(crate) fn unpin_owner(&mut self, owner: &str) -> Result<usize> {
        Ok(self
            .conn
            .execute("DELETE FROM pins WHERE owner = ?1", params![owner])?)
    }

    pub(crate) fn unpin_one(&mut self, d: &Digest, owner: &str) -> Result<bool> {
        Ok(self.conn.execute(
            "DELETE FROM pins WHERE owner = ?1 AND digest = ?2",
            params![owner, hex(d)],
        )? > 0)
    }

    pub(crate) fn pins_of(&self, owner: &str) -> Result<Vec<Digest>> {
        let mut st = self
            .conn
            .prepare("SELECT digest FROM pins WHERE owner = ?1 ORDER BY digest")?;
        let rows = st.query_map(params![owner], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(parse_hex(row?)?);
        }
        Ok(out)
    }

    /// Owners pinning `d`, sorted.
    pub(crate) fn owners_of(&self, d: &Digest) -> Result<Vec<String>> {
        let mut st = self
            .conn
            .prepare("SELECT owner FROM pins WHERE digest = ?1 ORDER BY owner")?;
        let rows = st.query_map(params![hex(d)], |r| r.get::<_, String>(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Distinct owners whose name starts with `prefix`, sorted.
    pub(crate) fn owners_with_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let mut st = self
            .conn
            .prepare("SELECT DISTINCT owner FROM pins ORDER BY owner")?;
        let rows = st.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            let o = row?;
            if o.starts_with(prefix) {
                out.push(o);
            }
        }
        Ok(out)
    }

    /// Pins (and touches) every digest in `ds` for `owner` in one
    /// transaction, so a large manifest costs one commit, not one per blob.
    pub(crate) fn pin_many(&mut self, ds: &[Digest], owner: &str, now_ms: i64) -> Result<()> {
        self.space()?;
        let first = self.next_seq;
        self.next_seq += ds.len() as i64;
        let tx = self.conn.transaction()?;
        for (i, d) in ds.iter().enumerate() {
            tx.execute(
                "INSERT OR IGNORE INTO pins (owner, digest, created_ms) VALUES (?1, ?2, ?3)",
                params![owner, hex(d), now_ms],
            )?;
            tx.execute(
                "UPDATE blobs SET last_access_ms = ?2, access_seq = ?3 WHERE digest = ?1",
                params![hex(d), now_ms, first + i as i64],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn is_pinned(&self, d: &Digest) -> Result<bool> {
        let v: Option<i64> = self
            .conn
            .query_row(
                "SELECT 1 FROM pins WHERE digest = ?1 LIMIT 1",
                params![hex(d)],
                |r| r.get(0),
            )
            .optional()?;
        Ok(v.is_some())
    }

    /// Unpinned blobs last accessed at or before `cutoff_ms`, least recently
    /// used first.
    pub(crate) fn eviction_candidates(&self, cutoff_ms: i64) -> Result<Vec<(Digest, u64)>> {
        let mut st = self.conn.prepare(
            "SELECT digest, size FROM blobs b
             WHERE last_access_ms <= ?1
               AND NOT EXISTS (SELECT 1 FROM pins p WHERE p.digest = b.digest)
             ORDER BY access_seq ASC",
        )?;
        let rows = st.query_map(params![cutoff_ms], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (h, s) = row?;
            out.push((parse_hex(h)?, s as u64));
        }
        Ok(out)
    }
}
