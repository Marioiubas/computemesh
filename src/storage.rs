//! Durable coordinator state in a single SQLite file.
//!
//! The coordinator keeps its live state in memory ([`crate::scheduler`]);
//! this module persists enough of it to rebuild that state after a restart.
//! The API is synchronous: call it from a dedicated thread or from
//! `tokio::task::spawn_blocking`. [`Storage`] is `Send` (but not `Sync`).
//!
//! # Layout
//!
//! * `jobs`: one row per job. The job spec is stored as opaque JSON text so
//!   this module does not depend on the exact shape of `JobSpec`.
//! * `tasks`: **sparse**. Submitting a job writes no task rows at all, even
//!   for a job with a million tasks. A row is upserted only when a task
//!   changes state; a task without a row is implicitly pending with zero
//!   attempts and losses, and the integrator recomputes its index from the
//!   spec. The last result is stored as opaque JSON text.
//! * `meta`: small key/value table (restart epoch, id counters, …).
//! * `submissions` (schema v2, 1.0.1): idempotency key → job id. Deleted
//!   with its job (`ON DELETE CASCADE`), so a key is remembered exactly as
//!   long as the job it created is retained.
//! * `worker_tokens` (schema v3): per-worker credentials
//!   (see [`crate::tokens`]). Only the SHA-256 of each token is stored.
//!   `last_used_ms` is written in batches, so it may lag (and, after a
//!   crash, miss) the most recent uses by up to the flush interval.
//!
//! # Durability
//!
//! The database runs in WAL mode. With the default
//! [`OpenOptions { durable_fsync: false }`](OpenOptions) it uses
//! `synchronous=NORMAL`: every committed transaction survives a crash or kill
//! of the *process* (the data is in the OS page cache / WAL file), but on a
//! power loss or kernel crash the most recent transactions (those since the
//! last WAL checkpoint) may be lost. The database itself is never corrupted
//! in either case: you get a consistent prefix of the committed transactions.
//! With `durable_fsync: true` it uses `synchronous=FULL`, which fsyncs the
//! WAL on every commit so committed transactions also survive power loss, at
//! the cost of one fsync per commit (batch writes with [`Storage::apply`]).
//!
//! Each call to a write method, and each [`Storage::apply`] batch, is one
//! transaction: either all of it is persisted or none of it is.

use std::path::Path;
use std::str::FromStr;

use anyhow::{anyhow, bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::de::DeserializeOwned;
use serde::Serialize;

/// Schema migrations. Entry `i` upgrades the database from
/// `user_version = i` to `user_version = i + 1`. Never edit an existing
/// entry once released; append a new one instead.
const MIGRATIONS: &[&str] = &[
    // v1: initial schema.
    "CREATE TABLE jobs (
         id          INTEGER PRIMARY KEY,
         spec_json   TEXT    NOT NULL,
         created_ms  INTEGER NOT NULL,
         cancelled   INTEGER NOT NULL DEFAULT 0,
         finished_ms INTEGER
     );
     CREATE TABLE tasks (
         job_id    INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
         slot      INTEGER NOT NULL,
         status    TEXT    NOT NULL,
         attempts  INTEGER NOT NULL,
         losses    INTEGER NOT NULL,
         last_json TEXT,
         PRIMARY KEY (job_id, slot)
     ) WITHOUT ROWID;
     CREATE TABLE meta (
         key   TEXT PRIMARY KEY,
         value TEXT NOT NULL
     );",
    // v2 (1.0.1): idempotency keys of submissions. A key lives exactly as
    // long as its job: deleting the job (retention GC) deletes the key.
    "CREATE TABLE submissions (
         request_id TEXT    PRIMARY KEY,
         job_id     INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE
     ) WITHOUT ROWID;
     CREATE INDEX submissions_by_job ON submissions(job_id);",
    // v3 (1.2): per-worker tokens, and why the coordinator cancelled a job
    // on its own (a dependency did not succeed). A token name is unique
    // among tokens that are not revoked, so a retired machine's name can be
    // reused.
    "CREATE TABLE worker_tokens (
         id            TEXT    PRIMARY KEY,
         name          TEXT,
         secret_sha256 BLOB    NOT NULL CHECK (length(secret_sha256) = 32),
         created_ms    INTEGER NOT NULL,
         expires_ms    INTEGER,
         revoked_ms    INTEGER,
         last_used_ms  INTEGER
     ) WITHOUT ROWID;
     CREATE UNIQUE INDEX worker_tokens_active_name ON worker_tokens(name)
         WHERE name IS NOT NULL AND revoked_ms IS NULL;
     ALTER TABLE jobs ADD COLUMN cancel_reason TEXT;",
    // v4 (1.3): no schema change. The version bump is the point: job specs
    // may now carry `isolation: broker`, which a 1.2 coordinator would not
    // understand and would run natively. 1.2 refuses a database newer than
    // its schema, so a downgrade fails closed instead.
    "INSERT OR REPLACE INTO meta (key, value) VALUES ('min_version', '1.3.0');",
];

/// Schema version this build creates and understands.
pub const SCHEMA_VERSION: u32 = MIGRATIONS.len() as u32;

const META_EPOCH: &str = "epoch";
const META_NEXT_JOB: &str = "next_job";
const META_NEXT_LEASE: &str = "next_lease";

/// Options for [`Storage::open_with`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenOptions {
    /// `false` (default): `synchronous=NORMAL`, committed data survives
    /// process crashes but the last transactions may be lost on power loss.
    /// `true`: `synchronous=FULL`, committed data also survives power loss.
    pub durable_fsync: bool,
}

/// Task status as persisted. Stored as lowercase text; the integrator maps
/// it to and from the scheduler's `TaskStatus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StoredStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl StoredStatus {
    pub const ALL: [StoredStatus; 5] = [
        StoredStatus::Pending,
        StoredStatus::Running,
        StoredStatus::Succeeded,
        StoredStatus::Failed,
        StoredStatus::Cancelled,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            StoredStatus::Pending => "pending",
            StoredStatus::Running => "running",
            StoredStatus::Succeeded => "succeeded",
            StoredStatus::Failed => "failed",
            StoredStatus::Cancelled => "cancelled",
        }
    }
}

impl std::fmt::Display for StoredStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for StoredStatus {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        StoredStatus::ALL
            .into_iter()
            .find(|st| st.as_str() == s)
            .ok_or_else(|| anyhow!("unknown task status {s:?} in database"))
    }
}

/// One write. A slice of these is applied atomically by [`Storage::apply`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    /// Insert a new job. Fails if the id already exists.
    InsertJob {
        id: u64,
        spec_json: String,
        created_ms: u64,
    },
    /// Set the job's `cancelled` flag and, for a cancel the coordinator
    /// decided on its own, why (a stored reason is never cleared). Fails if
    /// the job does not exist.
    MarkCancelled { id: u64, reason: Option<String> },
    /// Set the job's `finished_ms`. Fails if the job does not exist.
    MarkFinished { id: u64, finished_ms: u64 },
    /// Delete a job and (by cascade) its task rows. No-op if absent.
    DeleteJob { id: u64 },
    /// Insert or replace one task row. Fails if the job does not exist.
    UpsertTask {
        job_id: u64,
        slot: u64,
        status: StoredStatus,
        attempts: u32,
        losses: u32,
        last_json: Option<String>,
    },
    /// Insert or replace a `meta` entry.
    SetMeta { key: String, value: String },
    /// Record the idempotency key of a submission. Fails if the key is
    /// already taken or the job does not exist; put it in the same batch as
    /// the job's [`Op::InsertJob`] so both commit or neither does.
    InsertSubmission { request_id: String, job_id: u64 },
    /// Store a new worker token. Fails if the id, or the name among
    /// non-revoked tokens, is taken.
    InsertWorkerToken {
        id: String,
        name: Option<String>,
        secret_sha256: [u8; 32],
        created_ms: u64,
        expires_ms: Option<u64>,
    },
    /// Revoke a worker token (an earlier revocation time is kept). Fails if
    /// the token does not exist.
    RevokeWorkerToken { id: String, revoked_ms: u64 },
    /// Advance `last_used_ms` of worker tokens (never moves it back; unknown
    /// ids are ignored).
    TouchWorkerTokens { used: Vec<(String, u64)> },
    /// Delete worker tokens (unknown ids are ignored). Used for tokens
    /// revoked or expired long ago.
    DeleteWorkerTokens { ids: Vec<String> },
}

/// A row of `worker_tokens`, as returned by [`Storage::load_worker_tokens`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredWorkerToken {
    pub id: String,
    pub name: Option<String>,
    pub secret_sha256: [u8; 32],
    pub created_ms: u64,
    pub expires_ms: Option<u64>,
    pub revoked_ms: Option<u64>,
    pub last_used_ms: Option<u64>,
}

/// A job row plus its (sparse) task rows, as returned by [`Storage::load_all`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredJob {
    pub id: u64,
    pub spec_json: String,
    pub created_ms: u64,
    pub cancelled: bool,
    /// Why the coordinator cancelled the job on its own, if it did.
    pub cancel_reason: Option<String>,
    pub finished_ms: Option<u64>,
    /// Only tasks that have changed state since submission, ordered by slot.
    /// Every slot not listed here is pending with no attempts or losses.
    pub tasks: Vec<StoredTask>,
}

impl StoredJob {
    /// Deserialize `spec_json` (e.g. into `protocol::JobSpec`).
    pub fn spec<T: DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_str(&self.spec_json)
            .with_context(|| format!("decoding spec of job {}", self.id))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredTask {
    pub slot: u64,
    pub status: StoredStatus,
    pub attempts: u32,
    pub losses: u32,
    pub last_json: Option<String>,
}

impl StoredTask {
    /// Deserialize `last_json` (e.g. into `protocol::TaskResult`).
    pub fn last<T: DeserializeOwned>(&self) -> Result<Option<T>> {
        self.last_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .with_context(|| format!("decoding last result of slot {}", self.slot))
    }
}

/// Handle to the coordinator database.
#[derive(Debug)]
pub struct Storage {
    conn: Connection,
}

fn to_i64(v: u64, what: &str) -> Result<i64> {
    i64::try_from(v).map_err(|_| anyhow!("{what} {v} does not fit in SQLite INTEGER"))
}

fn to_u64(v: i64, what: &str) -> Result<u64> {
    u64::try_from(v).map_err(|_| anyhow!("negative {what} {v} in database"))
}

fn to_u32(v: i64, what: &str) -> Result<u32> {
    u32::try_from(v).map_err(|_| anyhow!("{what} {v} out of range in database"))
}

impl Storage {
    /// Open (creating if missing) with default options.
    pub fn open(path: &Path) -> Result<Storage> {
        Storage::open_with(path, OpenOptions::default())
    }

    /// Open (creating if missing), configure and migrate the database.
    ///
    /// Refuses to open a database whose schema version is newer than
    /// [`SCHEMA_VERSION`] (written by a newer ComputeMesh).
    pub fn open_with(path: &Path, opts: OpenOptions) -> Result<Storage> {
        let conn = Connection::open(path)
            .with_context(|| format!("opening database {}", path.display()))?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;

        let mode: String =
            conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            bail!(
                "could not enable WAL mode on {} (got {mode})",
                path.display()
            );
        }
        let sync = if opts.durable_fsync { "FULL" } else { "NORMAL" };
        conn.pragma_update(None, "synchronous", sync)?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        let fk: i64 = conn.pragma_query_value(None, "foreign_keys", |r| r.get(0))?;
        if fk != 1 {
            bail!("could not enable foreign keys");
        }

        let mut storage = Storage { conn };
        storage
            .migrate()
            .with_context(|| format!("migrating database {}", path.display()))?;
        Ok(storage)
    }

    /// Current `PRAGMA user_version`.
    pub fn schema_version(&self) -> Result<u32> {
        let v: i64 = self
            .conn
            .pragma_query_value(None, "user_version", |r| r.get(0))?;
        u32::try_from(v).map_err(|_| anyhow!("invalid user_version {v}"))
    }

    fn migrate(&mut self) -> Result<()> {
        let current = self.schema_version()?;
        if current > SCHEMA_VERSION {
            bail!(
                "database schema version {current} is newer than this build supports \
                 ({SCHEMA_VERSION}); upgrade ComputeMesh"
            );
        }
        for (i, sql) in MIGRATIONS.iter().enumerate().skip(current as usize) {
            let target = i as u32 + 1;
            // Immediate: a transaction that reads before it writes does not
            // wait for a lock (the busy timeout does not apply to it).
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            // Re-check inside the write transaction in case another process
            // migrated concurrently.
            let v: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
            if v >= i64::from(target) {
                continue;
            }
            tx.execute_batch(sql)
                .with_context(|| format!("applying migration to v{target}"))?;
            tx.pragma_update(None, "user_version", target)?;
            tx.commit()?;
        }
        Ok(())
    }

    /// Apply a batch of writes in ONE transaction. If any op fails, nothing
    /// from the batch is written and the error is returned.
    pub fn apply<'a>(&mut self, ops: impl IntoIterator<Item = &'a Op>) -> Result<()> {
        let tx = self.conn.transaction()?;
        for (i, op) in ops.into_iter().enumerate() {
            // Not the op itself: it can hold a task's output, and clients get
            // to see this message.
            apply_one(&tx, op).with_context(|| match op.job_id() {
                Some(id) => format!("op {i} of batch (job {id})"),
                None => format!("op {i} of batch"),
            })?;
        }
        tx.commit()?;
        Ok(())
    }

    /// For tests that inject faults.
    #[cfg(test)]
    pub(crate) fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Is there a row for job `id`?
    pub fn has_job(&self, id: u64) -> Result<bool> {
        Ok(self
            .conn
            .prepare_cached("SELECT 1 FROM jobs WHERE id = ?1")?
            .exists([to_i64(id, "job id")?])?)
    }

    pub fn insert_job(&mut self, id: u64, spec_json: &str, created_ms: u64) -> Result<()> {
        self.apply(&[Op::InsertJob {
            id,
            spec_json: spec_json.to_owned(),
            created_ms,
        }])
    }

    /// Convenience: serialize `spec` to JSON and [`insert_job`](Self::insert_job).
    pub fn insert_job_spec<T: Serialize>(
        &mut self,
        id: u64,
        spec: &T,
        created_ms: u64,
    ) -> Result<()> {
        let json = serde_json::to_string(spec).context("serializing job spec")?;
        self.insert_job(id, &json, created_ms)
    }

    pub fn mark_cancelled(&mut self, id: u64) -> Result<()> {
        self.apply(&[Op::MarkCancelled { id, reason: None }])
    }

    pub fn mark_finished(&mut self, id: u64, finished_ms: u64) -> Result<()> {
        self.apply(&[Op::MarkFinished { id, finished_ms }])
    }

    pub fn delete_job(&mut self, id: u64) -> Result<()> {
        self.apply(&[Op::DeleteJob { id }])
    }

    pub fn upsert_task(
        &mut self,
        job_id: u64,
        slot: u64,
        status: StoredStatus,
        attempts: u32,
        losses: u32,
        last_json: Option<&str>,
    ) -> Result<()> {
        self.apply(&[Op::UpsertTask {
            job_id,
            slot,
            status,
            attempts,
            losses,
            last_json: last_json.map(str::to_owned),
        }])
    }

    /// Every job ordered by id, each with its task rows ordered by slot.
    pub fn load_all(&self) -> Result<Vec<StoredJob>> {
        // One read transaction so jobs and tasks come from the same snapshot.
        let tx = self.conn.unchecked_transaction()?;
        let mut jobs = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT id, spec_json, created_ms, cancelled, finished_ms, cancel_reason \
                 FROM jobs ORDER BY id",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(r) = rows.next()? {
                jobs.push(StoredJob {
                    id: to_u64(r.get(0)?, "job id")?,
                    spec_json: r.get(1)?,
                    created_ms: to_u64(r.get(2)?, "created_ms")?,
                    cancelled: r.get::<_, i64>(3)? != 0,
                    finished_ms: r
                        .get::<_, Option<i64>>(4)?
                        .map(|v| to_u64(v, "finished_ms"))
                        .transpose()?,
                    cancel_reason: r.get(5)?,
                    tasks: Vec::new(),
                });
            }
        }
        {
            let mut stmt = tx.prepare(
                "SELECT job_id, slot, status, attempts, losses, last_json FROM tasks \
                 ORDER BY job_id, slot",
            )?;
            let mut rows = stmt.query([])?;
            // Both lists are sorted by job id: merge them in one pass.
            let mut idx = 0usize;
            while let Some(r) = rows.next()? {
                let job_id = to_u64(r.get(0)?, "job id")?;
                while idx < jobs.len() && jobs[idx].id < job_id {
                    idx += 1;
                }
                if idx == jobs.len() || jobs[idx].id != job_id {
                    // Impossible with foreign keys on; skip defensively.
                    continue;
                }
                let status: String = r.get(2)?;
                jobs[idx].tasks.push(StoredTask {
                    slot: to_u64(r.get(1)?, "slot")?,
                    status: status.parse()?,
                    attempts: to_u32(r.get(3)?, "attempts")?,
                    losses: to_u32(r.get(4)?, "losses")?,
                    last_json: r.get(5)?,
                });
            }
        }
        tx.finish()?;
        Ok(jobs)
    }

    /// Every recorded submission idempotency key with its job id.
    pub fn load_submissions(&self) -> Result<Vec<(String, u64)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT request_id, job_id FROM submissions ORDER BY job_id")?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            out.push((r.get(0)?, to_u64(r.get(1)?, "job id")?));
        }
        Ok(out)
    }

    /// Every worker token, ordered by id.
    pub fn load_worker_tokens(&self) -> Result<Vec<StoredWorkerToken>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, name, secret_sha256, created_ms, expires_ms, revoked_ms, last_used_ms \
             FROM worker_tokens ORDER BY id",
        )?;
        let mut rows = stmt.query([])?;
        let opt = |v: Option<i64>, what: &str| v.map(|v| to_u64(v, what)).transpose();
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            let id: String = r.get(0)?;
            let hash: Vec<u8> = r.get(2)?;
            out.push(StoredWorkerToken {
                secret_sha256: hash
                    .try_into()
                    .map_err(|_| anyhow!("bad hash length for worker token {id}"))?,
                name: r.get(1)?,
                created_ms: to_u64(r.get(3)?, "created_ms")?,
                expires_ms: opt(r.get(4)?, "expires_ms")?,
                revoked_ms: opt(r.get(5)?, "revoked_ms")?,
                last_used_ms: opt(r.get(6)?, "last_used_ms")?,
                id,
            });
        }
        Ok(out)
    }

    pub fn get_meta(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0))
            .optional()?)
    }

    pub fn set_meta(&mut self, key: &str, value: &str) -> Result<()> {
        self.apply(&[Op::SetMeta {
            key: key.to_owned(),
            value: value.to_owned(),
        }])
    }

    fn meta_u64(&self, key: &str) -> Result<Option<u64>> {
        self.get_meta(key)?
            .map(|v| {
                v.parse::<u64>()
                    .with_context(|| format!("meta {key} = {v:?} is not a u64"))
            })
            .transpose()
    }

    /// Current coordinator restart epoch: 0 if [`bump_epoch`](Self::bump_epoch)
    /// was never called.
    pub fn epoch(&self) -> Result<u64> {
        Ok(self.meta_u64(META_EPOCH)?.unwrap_or(0))
    }

    /// Atomically increment and return the restart epoch (1 on first call).
    /// Call once per coordinator start.
    ///
    /// Always flushed to disk, whatever [`OpenOptions::durable_fsync`] says:
    /// leases are numbered from the epoch, so if a power loss took it back,
    /// the next start would hand out leases that workers still hold.
    pub fn bump_epoch(&mut self) -> Result<u64> {
        let sync: i64 = self
            .conn
            .pragma_query_value(None, "synchronous", |r| r.get(0))?;
        self.conn.pragma_update(None, "synchronous", "FULL")?;
        // On macOS a plain fsync may leave data in the drive's cache.
        self.conn.pragma_update(None, "fullfsync", "ON")?;
        let next = self.increment_epoch();
        self.conn.pragma_update(None, "fullfsync", "OFF")?;
        self.conn.pragma_update(None, "synchronous", sync)?;
        next
    }

    fn increment_epoch(&mut self) -> Result<u64> {
        // Immediate, as in `migrate`: it waits for a lock.
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let cur: Option<String> = tx
            .query_row("SELECT value FROM meta WHERE key = ?1", [META_EPOCH], |r| {
                r.get(0)
            })
            .optional()?;
        let cur = match cur {
            Some(v) => v
                .parse::<u64>()
                .with_context(|| format!("meta epoch = {v:?} is not a u64"))?,
            None => 0,
        };
        let next = cur.checked_add(1).context("epoch overflow")?;
        set_meta_tx(&tx, META_EPOCH, &next.to_string())?;
        tx.commit()?;
        Ok(next)
    }

    /// Persisted `(next_job_id, next_lease_id)`, or `None` if never set.
    pub fn next_ids(&self) -> Result<Option<(u64, u64)>> {
        match (
            self.meta_u64(META_NEXT_JOB)?,
            self.meta_u64(META_NEXT_LEASE)?,
        ) {
            (Some(j), Some(l)) => Ok(Some((j, l))),
            _ => Ok(None),
        }
    }

    pub fn set_next_ids(&mut self, next_job: u64, next_lease: u64) -> Result<()> {
        self.apply(&Op::set_next_ids(next_job, next_lease))
    }
}

/// Did a write fail because the database as a whole cannot be written now
/// (locked by another process, disk full, I/O error, read-only)? Any other
/// failure is about the write itself; that includes a damaged page, which
/// only stops the writes that touch it.
pub fn is_unavailable(e: &anyhow::Error) -> bool {
    use rusqlite::ErrorCode::*;
    e.chain()
        .filter_map(|c| c.downcast_ref::<rusqlite::Error>())
        .filter_map(rusqlite::Error::sqlite_error_code)
        .any(|c| {
            matches!(
                c,
                DatabaseBusy
                    | DatabaseLocked
                    | DiskFull
                    | SystemIoFailure
                    | ReadOnly
                    | CannotOpen
                    | OutOfMemory
                    | NotADatabase
            )
        })
}

impl Op {
    /// The job this op writes to, if any.
    pub fn job_id(&self) -> Option<u64> {
        match self {
            Op::InsertJob { id, .. }
            | Op::MarkCancelled { id, .. }
            | Op::MarkFinished { id, .. }
            | Op::DeleteJob { id } => Some(*id),
            Op::UpsertTask { job_id, .. } | Op::InsertSubmission { job_id, .. } => Some(*job_id),
            Op::SetMeta { .. }
            | Op::InsertWorkerToken { .. }
            | Op::RevokeWorkerToken { .. }
            | Op::TouchWorkerTokens { .. }
            | Op::DeleteWorkerTokens { .. } => None,
        }
    }

    /// The two ops that persist the id counters; append them to a batch to
    /// update the counters atomically with other writes.
    pub fn set_next_ids(next_job: u64, next_lease: u64) -> [Op; 2] {
        [
            Op::SetMeta {
                key: META_NEXT_JOB.to_owned(),
                value: next_job.to_string(),
            },
            Op::SetMeta {
                key: META_NEXT_LEASE.to_owned(),
                value: next_lease.to_string(),
            },
        ]
    }

    /// Convenience: an [`Op::InsertJob`] with `spec` serialized to JSON.
    pub fn insert_job_spec<T: Serialize>(id: u64, spec: &T, created_ms: u64) -> Result<Op> {
        Ok(Op::InsertJob {
            id,
            spec_json: serde_json::to_string(spec).context("serializing job spec")?,
            created_ms,
        })
    }
}

fn set_meta_tx(tx: &Transaction<'_>, key: &str, value: &str) -> Result<()> {
    tx.prepare_cached(
        "INSERT INTO meta (key, value) VALUES (?1, ?2) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )?
    .execute(params![key, value])?;
    Ok(())
}

fn apply_one(tx: &Transaction<'_>, op: &Op) -> Result<()> {
    match op {
        Op::InsertJob {
            id,
            spec_json,
            created_ms,
        } => {
            tx.prepare_cached("INSERT INTO jobs (id, spec_json, created_ms) VALUES (?1, ?2, ?3)")?
                .execute(params![
                    to_i64(*id, "job id")?,
                    spec_json,
                    to_i64(*created_ms, "created_ms")?
                ])?;
        }
        Op::MarkCancelled { id, reason } => {
            let n = tx
                .prepare_cached(
                    "UPDATE jobs SET cancelled = 1, \
                     cancel_reason = COALESCE(?2, cancel_reason) WHERE id = ?1",
                )?
                .execute(params![to_i64(*id, "job id")?, reason])?;
            if n == 0 {
                bail!("job {id} not found");
            }
        }
        Op::MarkFinished { id, finished_ms } => {
            let n = tx
                .prepare_cached("UPDATE jobs SET finished_ms = ?2 WHERE id = ?1")?
                .execute(params![
                    to_i64(*id, "job id")?,
                    to_i64(*finished_ms, "finished_ms")?
                ])?;
            if n == 0 {
                bail!("job {id} not found");
            }
        }
        Op::DeleteJob { id } => {
            tx.prepare_cached("DELETE FROM jobs WHERE id = ?1")?
                .execute([to_i64(*id, "job id")?])?;
        }
        Op::UpsertTask {
            job_id,
            slot,
            status,
            attempts,
            losses,
            last_json,
        } => {
            tx.prepare_cached(
                "INSERT INTO tasks (job_id, slot, status, attempts, losses, last_json) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
                 ON CONFLICT(job_id, slot) DO UPDATE SET status = excluded.status, \
                 attempts = excluded.attempts, losses = excluded.losses, \
                 last_json = excluded.last_json",
            )?
            .execute(params![
                to_i64(*job_id, "job id")?,
                to_i64(*slot, "slot")?,
                status.as_str(),
                attempts,
                losses,
                last_json
            ])?;
        }
        Op::SetMeta { key, value } => set_meta_tx(tx, key, value)?,
        Op::InsertSubmission { request_id, job_id } => {
            tx.prepare_cached("INSERT INTO submissions (request_id, job_id) VALUES (?1, ?2)")?
                .execute(params![request_id, to_i64(*job_id, "job id")?])?;
        }
        Op::InsertWorkerToken {
            id,
            name,
            secret_sha256,
            created_ms,
            expires_ms,
        } => {
            tx.prepare_cached(
                "INSERT INTO worker_tokens (id, name, secret_sha256, created_ms, expires_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?
            .execute(params![
                id,
                name,
                &secret_sha256[..],
                to_i64(*created_ms, "created_ms")?,
                expires_ms.map(|e| to_i64(e, "expires_ms")).transpose()?
            ])?;
        }
        Op::RevokeWorkerToken { id, revoked_ms } => {
            let n = tx
                .prepare_cached(
                    "UPDATE worker_tokens SET revoked_ms = COALESCE(revoked_ms, ?2) WHERE id = ?1",
                )?
                .execute(params![id, to_i64(*revoked_ms, "revoked_ms")?])?;
            if n == 0 {
                bail!("worker token {id} not found");
            }
        }
        Op::TouchWorkerTokens { used } => {
            let mut stmt = tx.prepare_cached(
                "UPDATE worker_tokens SET last_used_ms = ?2 \
                 WHERE id = ?1 AND (last_used_ms IS NULL OR last_used_ms < ?2)",
            )?;
            for (id, t) in used {
                stmt.execute(params![id, to_i64(*t, "last_used_ms")?])?;
            }
        }
        Op::DeleteWorkerTokens { ids } => {
            let mut stmt = tx.prepare_cached("DELETE FROM worker_tokens WHERE id = ?1")?;
            for id in ids {
                stmt.execute([id])?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn tmp() -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        (dir, path)
    }

    fn count(s: &Storage, table: &str) -> i64 {
        s.conn
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }

    /// Another program (a backup, `sqlite3`) that holds the write lock for a
    /// moment delays a start, it does not make it fail.
    #[test]
    fn a_start_waits_for_a_short_lock() {
        let locked = |path: &std::path::Path| {
            let c = Connection::open(path).unwrap();
            c.pragma_update(None, "journal_mode", "WAL").unwrap();
            c.execute_batch("BEGIN IMMEDIATE").unwrap();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(300));
                c.execute_batch("ROLLBACK").unwrap();
            })
        };
        let (_d, path) = tmp();
        // Creates the tables, as an upgrade changes them.
        let other = locked(&path);
        let mut s = Storage::open(&path).unwrap();
        other.join().unwrap();
        let other = locked(&path);
        assert_eq!(s.bump_epoch().unwrap(), 1);
        other.join().unwrap();
    }

    fn upsert(job_id: u64, slot: u64, status: StoredStatus) -> Op {
        Op::UpsertTask {
            job_id,
            slot,
            status,
            attempts: 0,
            losses: 0,
            last_json: None,
        }
    }

    #[test]
    fn storage_is_send() {
        fn assert_send<T: Send>() {}
        assert_send::<Storage>();
    }

    #[test]
    fn status_text_round_trip() {
        for st in StoredStatus::ALL {
            assert_eq!(st.as_str().parse::<StoredStatus>().unwrap(), st);
        }
        assert_eq!(StoredStatus::Cancelled.to_string(), "cancelled");
        assert!("bogus".parse::<StoredStatus>().is_err());
    }

    #[test]
    fn creates_schema_and_reopens() {
        let (_d, path) = tmp();
        assert!(!path.exists());
        {
            let mut s = Storage::open(&path).unwrap();
            assert!(path.exists());
            assert_eq!(s.schema_version().unwrap(), SCHEMA_VERSION);
            s.insert_job(1, "{}", 10).unwrap();
        }
        let s = Storage::open(&path).unwrap();
        assert_eq!(s.schema_version().unwrap(), SCHEMA_VERSION);
        assert_eq!(s.load_all().unwrap().len(), 1);
        for t in ["jobs", "tasks", "meta"] {
            count(&s, t);
        }
    }

    #[test]
    fn migrations_are_idempotent() {
        let (_d, path) = tmp();
        {
            let mut s = Storage::open(&path).unwrap();
            s.insert_job(7, r#"{"a":1}"#, 1).unwrap();
            s.set_meta("k", "v").unwrap();
        }
        for _ in 0..3 {
            let mut s = Storage::open(&path).unwrap();
            assert_eq!(s.schema_version().unwrap(), SCHEMA_VERSION);
            // Running migrate again on an up-to-date db is a no-op.
            s.migrate().unwrap();
            assert_eq!(s.schema_version().unwrap(), SCHEMA_VERSION);
            assert_eq!(s.load_all().unwrap()[0].id, 7);
            assert_eq!(s.get_meta("k").unwrap().as_deref(), Some("v"));
        }
    }

    #[test]
    fn a_1_0_0_database_migrates_to_v2() {
        let (_d, path) = tmp();
        {
            // Exactly what ComputeMesh 1.0.0 creates: schema v1 only.
            let c = Connection::open(&path).unwrap();
            c.execute_batch(MIGRATIONS[0]).unwrap();
            c.pragma_update(None, "user_version", 1).unwrap();
            c.execute(
                "INSERT INTO jobs (id, spec_json, created_ms) VALUES (3, '{}', 1)",
                [],
            )
            .unwrap();
        }
        let mut s = Storage::open(&path).unwrap();
        assert_eq!(s.schema_version().unwrap(), SCHEMA_VERSION);
        assert_eq!(s.load_all().unwrap()[0].id, 3, "1.0.0 jobs survive");
        assert!(s.load_submissions().unwrap().is_empty());
        s.apply(&[Op::InsertSubmission {
            request_id: "r".into(),
            job_id: 3,
        }])
        .unwrap();
        assert_eq!(s.load_submissions().unwrap(), vec![("r".to_string(), 3)]);
    }

    fn token_op(id: &str, name: Option<&str>) -> Op {
        Op::InsertWorkerToken {
            id: id.into(),
            name: name.map(str::to_string),
            secret_sha256: [7; 32],
            created_ms: 5,
            expires_ms: Some(99),
        }
    }

    #[test]
    fn a_1_1_database_migrates_to_v3_keeping_everything() {
        let (_d, path) = tmp();
        {
            // Exactly what ComputeMesh 1.0.1 to 1.1 create: schema v2.
            let c = Connection::open(&path).unwrap();
            c.execute_batch(MIGRATIONS[0]).unwrap();
            c.execute_batch(MIGRATIONS[1]).unwrap();
            c.pragma_update(None, "user_version", 2).unwrap();
            c.execute_batch(
                "INSERT INTO jobs (id, spec_json, created_ms) VALUES (4, '{}', 1);
                 INSERT INTO tasks VALUES (4, 0, 'succeeded', 1, 0, NULL);
                 INSERT INTO submissions VALUES ('key', 4);
                 INSERT INTO meta VALUES ('epoch', '7');",
            )
            .unwrap();
        }
        let mut s = Storage::open(&path).unwrap();
        assert_eq!(s.schema_version().unwrap(), SCHEMA_VERSION);
        let jobs = s.load_all().unwrap();
        assert_eq!((jobs[0].id, jobs[0].tasks.len()), (4, 1));
        assert_eq!(
            (jobs[0].cancelled, jobs[0].cancel_reason.as_deref()),
            (false, None)
        );
        assert_eq!(s.load_submissions().unwrap(), vec![("key".to_string(), 4)]);
        assert_eq!(s.epoch().unwrap(), 7);
        assert!(s.load_worker_tokens().unwrap().is_empty());
        s.apply(&[token_op("aaaaaaaaaaaa", Some("box"))]).unwrap();
        // The migrated jobs table stores cancel reasons.
        s.apply(&[Op::MarkCancelled {
            id: 4,
            reason: Some("why".into()),
        }])
        .unwrap();
        drop(s);
        let s = Storage::open(&path).unwrap();
        assert_eq!(s.load_worker_tokens().unwrap().len(), 1);
        assert_eq!(
            s.load_all().unwrap()[0].cancel_reason.as_deref(),
            Some("why")
        );
    }

    #[test]
    fn cancel_reasons_are_stored_and_never_cleared() {
        let (_d, path) = tmp();
        let mut s = Storage::open(&path).unwrap();
        s.apply(&[
            Op::insert_job_spec(1, &"a", 0).unwrap(),
            Op::insert_job_spec(2, &"b", 0).unwrap(),
            Op::MarkCancelled {
                id: 1,
                reason: Some("dependency job 9 failed".into()),
            },
            Op::MarkCancelled {
                id: 2,
                reason: None,
            },
        ])
        .unwrap();
        // A later cancel without a reason keeps the stored one.
        s.apply(&[Op::MarkCancelled {
            id: 1,
            reason: None,
        }])
        .unwrap();
        let jobs = s.load_all().unwrap();
        assert_eq!(
            jobs.iter()
                .map(|j| (j.cancelled, j.cancel_reason.as_deref()))
                .collect::<Vec<_>>(),
            vec![(true, Some("dependency job 9 failed")), (true, None)]
        );
    }

    #[test]
    fn worker_tokens_can_be_deleted() {
        let (_d, path) = tmp();
        let mut s = Storage::open(&path).unwrap();
        s.apply(&[
            token_op("aaaaaaaaaaaa", Some("box")),
            token_op("bbbbbbbbbbbb", None),
        ])
        .unwrap();
        s.apply(&[Op::DeleteWorkerTokens {
            ids: vec!["aaaaaaaaaaaa".into(), "unknown".into()],
        }])
        .unwrap();
        let all = s.load_worker_tokens().unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].id, "bbbbbbbbbbbb");
        // The name is free again.
        s.apply(&[token_op("cccccccccccc", Some("box"))]).unwrap();
    }

    #[test]
    fn worker_tokens_round_trip_revoke_and_touch() {
        let (_d, path) = tmp();
        let mut s = Storage::open(&path).unwrap();
        s.apply(&[
            token_op("aaaaaaaaaaaa", Some("box")),
            token_op("bbbbbbbbbbbb", None),
        ])
        .unwrap();
        // Same id, or same active name: rejected.
        assert!(s.apply(&[token_op("aaaaaaaaaaaa", None)]).is_err());
        assert!(s.apply(&[token_op("cccccccccccc", Some("box"))]).is_err());
        // Revoking frees the name; the first revocation time is kept.
        let revoke = |t| Op::RevokeWorkerToken {
            id: "aaaaaaaaaaaa".into(),
            revoked_ms: t,
        };
        s.apply(&[revoke(10)]).unwrap();
        s.apply(&[revoke(20)]).unwrap();
        assert!(s
            .apply(&[Op::RevokeWorkerToken {
                id: "zzzzzzzzzzzz".into(),
                revoked_ms: 1
            }])
            .is_err());
        s.apply(&[token_op("cccccccccccc", Some("box"))]).unwrap();
        let touch = |t| Op::TouchWorkerTokens {
            used: vec![("bbbbbbbbbbbb".into(), t), ("unknown".into(), t)],
        };
        s.apply(&[touch(50)]).unwrap();
        s.apply(&[touch(40)]).unwrap(); // never moves back
        let all = s.load_worker_tokens().unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(
            all[0],
            StoredWorkerToken {
                id: "aaaaaaaaaaaa".into(),
                name: Some("box".into()),
                secret_sha256: [7; 32],
                created_ms: 5,
                expires_ms: Some(99),
                revoked_ms: Some(10),
                last_used_ms: None,
            }
        );
        assert_eq!(all[1].last_used_ms, Some(50));
        assert_eq!(all[2].revoked_ms, None);
    }

    #[test]
    fn submissions_are_unique_and_expire_with_their_job() {
        let (_d, path) = tmp();
        let mut s = Storage::open(&path).unwrap();
        let sub = |id: &str, job_id| Op::InsertSubmission {
            request_id: id.into(),
            job_id,
        };
        s.apply(&[Op::insert_job_spec(1, &"a", 0).unwrap(), sub("k1", 1)])
            .unwrap();
        // Same key again: the whole batch (including the job) is rolled back.
        assert!(s
            .apply(&[Op::insert_job_spec(2, &"b", 0).unwrap(), sub("k1", 2)])
            .is_err());
        assert_eq!(s.load_all().unwrap().len(), 1);
        // A key cannot point at a job that does not exist.
        assert!(s.apply(&[sub("k2", 99)]).is_err());
        s.apply(&[Op::insert_job_spec(2, &"b", 0).unwrap(), sub("k2", 2)])
            .unwrap();
        s.delete_job(1).unwrap();
        assert_eq!(s.load_submissions().unwrap(), vec![("k2".to_string(), 2)]);
    }

    #[test]
    fn refuses_newer_schema() {
        let (_d, path) = tmp();
        drop(Storage::open(&path).unwrap());
        {
            let c = Connection::open(&path).unwrap();
            c.pragma_update(None, "user_version", SCHEMA_VERSION + 1)
                .unwrap();
        }
        let err = Storage::open(&path).unwrap_err();
        assert!(format!("{err:#}").contains("newer"), "{err:#}");
    }

    #[test]
    fn a_1_3_database_is_refused_by_older_coordinators() {
        // 1.0-1.2 understand schema 3 at most and refuse anything newer
        // (`refuses_newer_schema`), so they never replay broker jobs as
        // native ones.
        let (_d, path) = tmp();
        let s = Storage::open(&path).unwrap();
        assert!(s.schema_version().unwrap() > 3);
        let v: String = s
            .conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'min_version'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(v, "1.3.0");
    }

    #[test]
    fn wal_mode_is_enabled() {
        let (_d, path) = tmp();
        let mut s = Storage::open(&path).unwrap();
        let mode: String = s
            .conn
            .pragma_query_value(None, "journal_mode", |r| r.get(0))
            .unwrap();
        assert_eq!(mode.to_lowercase(), "wal");
        let sync: i64 = s
            .conn
            .pragma_query_value(None, "synchronous", |r| r.get(0))
            .unwrap();
        assert_eq!(sync, 1, "NORMAL");
        s.insert_job(1, "{}", 0).unwrap();
        assert!(path.with_file_name("state.db-wal").exists());

        let (_d2, path2) = tmp();
        let s2 = Storage::open_with(
            &path2,
            OpenOptions {
                durable_fsync: true,
            },
        )
        .unwrap();
        let sync: i64 = s2
            .conn
            .pragma_query_value(None, "synchronous", |r| r.get(0))
            .unwrap();
        assert_eq!(sync, 2, "FULL");
    }

    #[test]
    fn round_trip_with_sparse_tasks() {
        #[derive(Serialize, serde::Deserialize, PartialEq, Debug)]
        struct Spec {
            command: String,
            count: u64,
        }
        let (_d, path) = tmp();
        {
            let mut s = Storage::open(&path).unwrap();
            let spec = Spec {
                command: "echo {i}".into(),
                count: 100,
            };
            s.insert_job_spec(2, &spec, 1000).unwrap();
            s.insert_job(1, "{}", 999).unwrap();
            s.upsert_task(2, 50, StoredStatus::Running, 0, 0, None)
                .unwrap();
            s.upsert_task(2, 3, StoredStatus::Failed, 2, 1, Some(r#"{"x":1}"#))
                .unwrap();
            // Upsert replaces the earlier row for the same slot.
            s.upsert_task(2, 50, StoredStatus::Succeeded, 1, 0, Some("{}"))
                .unwrap();
            s.mark_cancelled(1).unwrap();
            s.mark_finished(1, 2000).unwrap();
            assert!(s.mark_cancelled(99).is_err());
        }
        let s = Storage::open(&path).unwrap();
        let jobs = s.load_all().unwrap();
        assert_eq!(jobs.len(), 2);
        assert_eq!(
            jobs[0],
            StoredJob {
                id: 1,
                spec_json: "{}".into(),
                created_ms: 999,
                cancelled: true,
                cancel_reason: None,
                finished_ms: Some(2000),
                tasks: vec![],
            }
        );
        let j = &jobs[1];
        assert_eq!(j.id, 2);
        assert!(!j.cancelled);
        assert_eq!(j.finished_ms, None);
        assert_eq!(j.spec::<Spec>().unwrap().count, 100);
        assert_eq!(
            j.tasks,
            vec![
                StoredTask {
                    slot: 3,
                    status: StoredStatus::Failed,
                    attempts: 2,
                    losses: 1,
                    last_json: Some(r#"{"x":1}"#.into()),
                },
                StoredTask {
                    slot: 50,
                    status: StoredStatus::Succeeded,
                    attempts: 1,
                    losses: 0,
                    last_json: Some("{}".into()),
                },
            ]
        );
        assert_eq!(
            j.tasks[0].last::<serde_json::Value>().unwrap().unwrap()["x"],
            1
        );
        // Only the two touched slots have rows; the other 98 are implicit.
        assert_eq!(count(&s, "tasks"), 2);
    }

    #[test]
    fn delete_cascades_to_tasks() {
        let (_d, path) = tmp();
        let mut s = Storage::open(&path).unwrap();
        s.insert_job(1, "{}", 0).unwrap();
        s.insert_job(2, "{}", 0).unwrap();
        s.apply(&[
            upsert(1, 0, StoredStatus::Running),
            upsert(1, 1, StoredStatus::Failed),
            upsert(2, 0, StoredStatus::Running),
        ])
        .unwrap();
        s.delete_job(1).unwrap();
        s.delete_job(1).unwrap(); // idempotent
        assert_eq!(count(&s, "tasks"), 1);
        let jobs = s.load_all().unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].id, 2);
        assert_eq!(jobs[0].tasks.len(), 1);
        // Foreign keys are enforced: no task rows for unknown jobs.
        assert!(s
            .upsert_task(1, 0, StoredStatus::Pending, 0, 0, None)
            .is_err());
    }

    #[test]
    fn apply_is_atomic() {
        let (_d, path) = tmp();
        let mut s = Storage::open(&path).unwrap();
        s.insert_job(1, "{}", 0).unwrap();
        s.upsert_task(1, 0, StoredStatus::Running, 0, 0, None)
            .unwrap();
        let before = s.load_all().unwrap();

        // Each batch fails in the middle in a different way.
        let failing_middles = [
            Op::InsertJob {
                id: 1,
                spec_json: "dup".into(),
                created_ms: 0,
            }, // duplicate primary key
            upsert(42, 0, StoredStatus::Running), // foreign key violation
            Op::MarkFinished {
                id: 42,
                finished_ms: 1,
            }, // missing job
        ];
        for bad in failing_middles {
            let batch = vec![
                Op::InsertJob {
                    id: 5,
                    spec_json: "{}".into(),
                    created_ms: 0,
                },
                upsert(1, 0, StoredStatus::Succeeded),
                upsert(1, 9, StoredStatus::Failed),
                Op::MarkCancelled {
                    id: 1,
                    reason: None,
                },
                Op::SetMeta {
                    key: "k".into(),
                    value: "v".into(),
                },
                bad,
                upsert(5, 0, StoredStatus::Running),
            ];
            assert!(s.apply(&batch).is_err());
            assert_eq!(s.load_all().unwrap(), before);
            assert_eq!(s.get_meta("k").unwrap(), None);
        }
        // The connection is still usable after a failed batch.
        s.apply(&[Op::MarkCancelled {
            id: 1,
            reason: None,
        }])
        .unwrap();
        assert!(s.load_all().unwrap()[0].cancelled);
        // And reopening shows the same thing.
        drop(s);
        let s = Storage::open(&path).unwrap();
        let jobs = s.load_all().unwrap();
        assert_eq!(jobs.len(), 1);
        assert!(jobs[0].cancelled);
        assert_eq!(jobs[0].tasks[0].status, StoredStatus::Running);
    }

    #[test]
    fn epoch_and_ids_persist() {
        let (_d, path) = tmp();
        {
            let mut s = Storage::open(&path).unwrap();
            assert_eq!(s.epoch().unwrap(), 0);
            assert_eq!(s.bump_epoch().unwrap(), 1);
            assert_eq!(s.bump_epoch().unwrap(), 2);
            assert_eq!(s.next_ids().unwrap(), None);
            s.set_next_ids(10, 300).unwrap();
        }
        {
            let mut s = Storage::open(&path).unwrap();
            assert_eq!(s.epoch().unwrap(), 2);
            assert_eq!(s.bump_epoch().unwrap(), 3);
            assert_eq!(s.next_ids().unwrap(), Some((10, 300)));
            // Counters can ride along with another write atomically.
            let mut batch = vec![Op::insert_job_spec(10, &serde_json::json!({}), 0).unwrap()];
            batch.extend(Op::set_next_ids(11, 301));
            s.apply(&batch).unwrap();
        }
        let s = Storage::open(&path).unwrap();
        assert_eq!(s.epoch().unwrap(), 3);
        assert_eq!(s.next_ids().unwrap(), Some((11, 301)));
    }

    const CRASH_ENV: &str = "CMESH_STORAGE_CRASH_CHILD_DIR";

    /// Child half of `survives_sigkill`. Does nothing unless the env var is
    /// set (so it passes trivially in a normal test run).
    #[test]
    fn crash_child_helper() {
        let Some(dir) = std::env::var_os(CRASH_ENV) else {
            return;
        };
        let dir = std::path::PathBuf::from(dir);
        let mut s = Storage::open(&dir.join("state.db")).unwrap();
        for id in 1..=20u64 {
            let mut batch = vec![Op::InsertJob {
                id,
                spec_json: format!("{{\"job\":{id}}}"),
                created_ms: id,
            }];
            batch.extend((0..50).map(|slot| upsert(id, slot, StoredStatus::Succeeded)));
            s.apply(&batch).unwrap();
        }
        s.bump_epoch().unwrap();
        // Start a transaction that will never commit.
        let tx = s.conn.transaction().unwrap();
        tx.execute(
            "INSERT INTO jobs (id, spec_json, created_ms) VALUES (999, 'uncommitted', 0)",
            [],
        )
        .unwrap();
        std::fs::write(dir.join("ready"), b"1").unwrap();
        loop {
            std::thread::sleep(Duration::from_secs(1));
        }
    }

    #[cfg(unix)]
    #[test]
    fn survives_sigkill() {
        let (dir, path) = tmp();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "storage::tests::crash_child_helper",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CRASH_ENV, dir.path())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        while !dir.path().join("ready").exists() {
            if let Some(status) = child.try_wait().unwrap() {
                panic!("child exited early: {status}");
            }
            assert!(Instant::now() < deadline, "child never became ready");
            std::thread::sleep(Duration::from_millis(20));
        }
        // Child::kill sends SIGKILL on unix: no destructors, no checkpoint.
        child.kill().unwrap();
        let status = child.wait().unwrap();
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(status.signal(), Some(libc::SIGKILL));
        }

        let s = Storage::open(&path).unwrap();
        let jobs = s.load_all().unwrap();
        assert_eq!(
            jobs.len(),
            20,
            "all committed jobs present, uncommitted absent"
        );
        assert_eq!(jobs.last().unwrap().id, 20);
        assert!(jobs.iter().all(|j| j.tasks.len() == 50));
        assert_eq!(s.epoch().unwrap(), 1);
    }

    #[test]
    fn million_task_job_is_one_row_and_batched_upserts_are_fast() {
        let (_d, path) = tmp();
        let mut s = Storage::open(&path).unwrap();
        let spec = serde_json::json!({ "command": "render {i}", "range": [0, 999_999] });
        s.insert_job_spec(1, &spec, 0).unwrap();
        assert_eq!(count(&s, "jobs"), 1);
        assert_eq!(count(&s, "tasks"), 0);
        assert!(s.load_all().unwrap()[0].tasks.is_empty());

        let result = r#"{"success":true,"stdout_tail":"ok","stderr_tail":""}"#;
        let ops: Vec<Op> = (0..10_000u64)
            .map(|slot| Op::UpsertTask {
                job_id: 1,
                slot: slot * 100,
                status: StoredStatus::Succeeded,
                attempts: 1,
                losses: 0,
                last_json: Some(result.into()),
            })
            .collect();
        let t = Instant::now();
        s.apply(&ops).unwrap();
        let elapsed = t.elapsed();
        assert!(
            elapsed < Duration::from_secs(3),
            "10k upserts took {elapsed:?}"
        );
        assert_eq!(count(&s, "tasks"), 10_000);
        let t = Instant::now();
        let jobs = s.load_all().unwrap();
        assert_eq!(jobs[0].tasks.len(), 10_000);
        assert!(t.elapsed() < Duration::from_secs(3));
    }
}
