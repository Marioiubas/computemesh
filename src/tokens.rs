//! Per-worker credentials (`cmesh token create|list|revoke`).
//!
//! Besides the one shared worker token in `credentials.json`, the coordinator
//! can issue any number of **worker tokens**, one per machine, each of which
//! can be revoked on its own.
//!
//! # Format
//!
//! `cmw_<id>_<secret>`: `id` is 12 lowercase hex characters (48 random bits,
//! not secret: it names the token in `cmesh token list`), `secret` is 64
//! lowercase hex characters (256 random bits).
//!
//! # Storage
//!
//! Only the SHA-256 of the whole token string is kept (in memory and in the
//! `worker_tokens` table, schema v3); the token itself is shown once, by
//! `cmesh token create`. A slow password KDF (bcrypt, Argon2) is not needed:
//! those exist to make guessing *low-entropy* human passwords expensive after
//! a database leak. A 256-bit random secret cannot be guessed whatever the
//! hash speed, so one SHA-256 is as strong as any KDF here, and it keeps the
//! handshake cheap.
//!
//! # Verification
//!
//! Lookup is by `id` (a hash-map access whose timing reveals nothing about
//! the secret); the presented token's hash is then compared in constant time
//! with the stored hash, or with a random dummy hash when the id is unknown,
//! so a well-formed id with a wrong secret, an unknown id, a revoked or
//! expired token and a malformed token all take the same path and get the
//! same `invalid token` answer.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::protocol::{token_eq, WorkerId};
use crate::storage::{Op, StoredWorkerToken};

/// Prefix of every per-worker token.
pub const TOKEN_PREFIX: &str = "cmw_";
/// Hex characters of a token id.
pub const ID_HEX: usize = 12;
/// Hex characters of a token secret (256 bits).
pub const SECRET_HEX: usize = 64;
/// Longest token name.
pub const MAX_NAME: usize = 64;
/// Most worker tokens that are not revoked. Revoked tokens do not count, so
/// revoking frees room for a new one.
pub const MAX_TOKENS: usize = 10_000;
/// Most worker tokens kept in all, revoked ones included, so a `token list`
/// reply always fits in one frame. Tokens revoked or expired longer than
/// the retention ago (`CoordinatorConfig::token_retention`, 30 days by
/// default) are deleted by housekeeping, which frees room again.
pub const MAX_STORED_TOKENS: usize = 2 * MAX_TOKENS;
/// Longest accepted `--expires` (100 years).
pub const MAX_EXPIRES_SECS: u64 = 100 * 365 * 24 * 3600;

/// What a worker connection authenticated with.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Credential {
    /// The shared worker token from `credentials.json`.
    Shared,
    /// A per-worker token, by id.
    Token(String),
}

/// A token as shown to admins (never contains the secret or its hash).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerTokenInfo {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub created_ms: u64,
    /// Last successful authentication (worker or data connection). Kept in
    /// memory at once, written to disk at most once per flush interval.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_used_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_ms: Option<u64>,
    /// Workers connected with this token right now.
    #[serde(default)]
    pub workers: Vec<WorkerRef>,
}

impl WorkerTokenInfo {
    /// `name (id)` or just the id.
    pub fn label(&self) -> String {
        label(&self.id, self.name.as_deref())
    }
}

/// `name (id)` or just the id.
pub fn label(id: &str, name: Option<&str>) -> String {
    match name {
        Some(n) => format!("{n} ({id})"),
        None => id.to_string(),
    }
}

/// A connected worker, as listed under the token it used.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerRef {
    pub id: WorkerId,
    pub name: String,
}

/// Which token a connected worker used (`WorkerView.token`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TokenRef {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// A freshly generated token: the string to hand out (once) and the record
/// to store.
pub struct NewToken {
    pub token: String,
    pub record: Record,
}

/// One stored token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub id: String,
    pub name: Option<String>,
    pub hash: [u8; 32],
    pub created_ms: u64,
    pub expires_ms: Option<u64>,
    pub revoked_ms: Option<u64>,
    pub last_used_ms: Option<u64>,
}

impl Record {
    /// Not revoked and not expired at `now_ms`.
    pub fn usable(&self, now_ms: u64) -> bool {
        self.revoked_ms.is_none() && self.expires_ms.is_none_or(|e| now_ms < e)
    }

    pub fn info(&self, workers: Vec<WorkerRef>) -> WorkerTokenInfo {
        WorkerTokenInfo {
            id: self.id.clone(),
            name: self.name.clone(),
            created_ms: self.created_ms,
            last_used_ms: self.last_used_ms,
            expires_ms: self.expires_ms,
            revoked_ms: self.revoked_ms,
            workers,
        }
    }

    pub fn insert_op(&self) -> Op {
        Op::InsertWorkerToken {
            id: self.id.clone(),
            name: self.name.clone(),
            secret_sha256: self.hash,
            created_ms: self.created_ms,
            expires_ms: self.expires_ms,
        }
    }

    fn from_stored(s: StoredWorkerToken) -> Self {
        Self {
            id: s.id,
            name: s.name,
            hash: s.secret_sha256,
            created_ms: s.created_ms,
            expires_ms: s.expires_ms,
            revoked_ms: s.revoked_ms,
            last_used_ms: s.last_used_ms,
        }
    }
}

fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    getrandom::getrandom(&mut buf).expect("OS random source unavailable");
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

fn is_lower_hex(s: &str) -> bool {
    s.bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// SHA-256 of the whole token string.
pub fn hash_token(token: &str) -> [u8; 32] {
    Sha256::digest(token.as_bytes()).into()
}

/// Is `token` shaped like a per-worker token (`cmw_` prefix)? Such a token is
/// never compared with the shared token.
pub fn is_worker_token(token: &str) -> bool {
    token.starts_with(TOKEN_PREFIX)
}

/// The id of a well-formed per-worker token.
pub fn parse_id(token: &str) -> Option<&str> {
    let rest = token.strip_prefix(TOKEN_PREFIX)?;
    let (id, secret) = rest.split_once('_')?;
    (id.len() == ID_HEX && secret.len() == SECRET_HEX && is_lower_hex(id) && is_lower_hex(secret))
        .then_some(id)
}

/// Is `s` shaped like a token id (12 lowercase hex characters)?
pub fn is_id(s: &str) -> bool {
    s.len() == ID_HEX && is_lower_hex(s)
}

/// Checks a token name: 1 to [`MAX_NAME`] characters from `[A-Za-z0-9._-]`,
/// and not shaped like a token id (so `revoke <ID|NAME>` is unambiguous).
pub fn validate_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > MAX_NAME {
        return Err(format!("token name must be 1 to {MAX_NAME} characters"));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err("token name may only contain letters, digits, '.', '_' and '-'".into());
    }
    if is_id(name) {
        return Err("token name must not look like a token id (12 hex characters)".into());
    }
    Ok(())
}

/// Generates a new token (with a fresh, random id).
pub fn generate(name: Option<String>, created_ms: u64, expires_ms: Option<u64>) -> NewToken {
    let id = random_hex(ID_HEX / 2);
    let token = format!("{TOKEN_PREFIX}{id}_{}", random_hex(SECRET_HEX / 2));
    NewToken {
        record: Record {
            id,
            name,
            hash: hash_token(&token),
            created_ms,
            expires_ms,
            revoked_ms: None,
            last_used_ms: None,
        },
        token,
    }
}

/// Why a worker token was refused. Only ever logged by the coordinator,
/// never sent to the peer; it names a token by its (non-secret) id at most.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rejection {
    /// Has the `cmw_` prefix but is not `cmw_<12 hex>_<64 hex>`.
    Malformed,
    /// Well formed, but no token has this id (never created, or purged).
    UnknownId(String),
    /// A known id with the wrong secret.
    WrongSecret(String),
    /// The right token, revoked.
    Revoked(String),
    /// The right token, expired.
    Expired(String),
    /// Not a per-worker token and not the shared token.
    WrongShared,
    /// The shared token, refused by `--no-shared-worker-token`.
    SharedDisabled,
}

impl std::fmt::Display for Rejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Rejection::Malformed => write!(f, "malformed worker token"),
            Rejection::UnknownId(id) => write!(f, "unknown worker token id {id}"),
            Rejection::WrongSecret(id) => write!(f, "wrong secret for worker token {id}"),
            Rejection::Revoked(id) => write!(f, "worker token {id} is revoked"),
            Rejection::Expired(id) => write!(f, "worker token {id} has expired"),
            Rejection::WrongShared => write!(f, "wrong shared worker token"),
            Rejection::SharedDisabled => {
                write!(f, "shared worker token refused (--no-shared-worker-token)")
            }
        }
    }
}

/// In-memory copy of the `worker_tokens` table plus the shared-token policy.
pub struct Registry {
    by_id: HashMap<String, Record>,
    /// Ids whose `last_used_ms` changed since the last flush.
    dirty: HashSet<String>,
    /// Compared against when a token's id is unknown, so that path costs
    /// the same as a wrong secret. Random per process.
    dummy: [u8; 32],
    shared_token: String,
    shared_enabled: bool,
}

impl Registry {
    pub fn new(stored: Vec<StoredWorkerToken>, shared_token: String, shared_enabled: bool) -> Self {
        Self {
            by_id: stored
                .into_iter()
                .map(|s| (s.id.clone(), Record::from_stored(s)))
                .collect(),
            dirty: HashSet::new(),
            dummy: hash_token(&random_hex(32)),
            shared_token,
            shared_enabled,
        }
    }

    pub fn shared_enabled(&self) -> bool {
        self.shared_enabled
    }

    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    pub fn get(&self, id: &str) -> Option<&Record> {
        self.by_id.get(id)
    }

    /// Every token, oldest first.
    pub fn records(&self) -> Vec<&Record> {
        let mut v: Vec<_> = self.by_id.values().collect();
        v.sort_by(|a, b| (a.created_ms, &a.id).cmp(&(b.created_ms, &b.id)));
        v
    }

    /// Checks a worker token (either kind). On success, records the use
    /// (`last_used_ms`, flushed later) and returns what it authenticated as.
    /// Every failure is the same `None`, reached through the same work.
    pub fn verify(&mut self, token: &str, now_ms: u64) -> Option<Credential> {
        self.verify_detailed(token, now_ms).ok()
    }

    /// [`Self::verify`], saying why a token was refused. The [`Rejection`]
    /// is for the coordinator's own log only: peers always get the same
    /// `invalid token`. It is worked out *after* the constant-time
    /// comparison, from values every path computes, so the work done up to
    /// the comparison does not depend on why the token is wrong.
    pub fn verify_detailed(&mut self, token: &str, now_ms: u64) -> Result<Credential, Rejection> {
        if is_worker_token(token) {
            let hash = hash_token(token);
            let id = parse_id(token);
            let rec = id.and_then(|id| self.by_id.get(id));
            let expected = rec.map_or(&self.dummy, |r| &r.hash);
            let hash_ok = ct_eq(&hash, expected);
            let usable = rec.is_some_and(|r| r.usable(now_ms));
            let (Some(id), true, true) = (id, hash_ok, usable) else {
                return Err(match (id, rec) {
                    (None, _) => Rejection::Malformed,
                    (Some(id), None) => Rejection::UnknownId(id.to_string()),
                    (Some(id), Some(_)) if !hash_ok => Rejection::WrongSecret(id.to_string()),
                    (Some(id), Some(r)) if r.revoked_ms.is_some() => {
                        Rejection::Revoked(id.to_string())
                    }
                    (Some(id), Some(_)) => Rejection::Expired(id.to_string()),
                });
            };
            let id = id.to_string();
            self.touch(&id, now_ms);
            Ok(Credential::Token(id))
        } else {
            let ok = token_eq(token, &self.shared_token);
            match (ok, self.shared_enabled) {
                (true, true) => Ok(Credential::Shared),
                (true, false) => Err(Rejection::SharedDisabled),
                (false, _) => Err(Rejection::WrongShared),
            }
        }
    }

    /// Is this credential still acceptable at `now_ms`?
    pub fn still_valid(&self, c: &Credential, now_ms: u64) -> bool {
        match c {
            Credential::Shared => self.shared_enabled,
            Credential::Token(id) => self.by_id.get(id).is_some_and(|r| r.usable(now_ms)),
        }
    }

    fn touch(&mut self, id: &str, now_ms: u64) {
        if let Some(r) = self.by_id.get_mut(id) {
            if r.last_used_ms.is_none_or(|t| t < now_ms) {
                r.last_used_ms = Some(now_ms);
                self.dirty.insert(id.to_string());
            }
        }
    }

    /// The pending `last_used_ms` updates as one op (or `None`), clearing
    /// them.
    pub fn take_dirty(&mut self) -> Option<Op> {
        if self.dirty.is_empty() {
            return None;
        }
        let mut used: Vec<(String, u64)> = self
            .dirty
            .drain()
            .filter_map(|id| {
                let t = self.by_id.get(&id)?.last_used_ms?;
                Some((id, t))
            })
            .collect();
        used.sort();
        Some(Op::TouchWorkerTokens { used })
    }

    /// Why a token named `name` cannot be created now, if it can't.
    pub fn check_new(&self, name: Option<&str>) -> Result<(), String> {
        if let Some(n) = name {
            validate_name(n)?;
            if self
                .by_id
                .values()
                .any(|r| r.revoked_ms.is_none() && r.name.as_deref() == Some(n))
            {
                return Err(format!(
                    "a token named {n:?} already exists (revoke it first)"
                ));
            }
        }
        let active = self
            .by_id
            .values()
            .filter(|r| r.revoked_ms.is_none())
            .count();
        if active >= MAX_TOKENS {
            return Err(format!(
                "at most {MAX_TOKENS} worker tokens can exist (revoke unused ones first)"
            ));
        }
        if self.by_id.len() >= MAX_STORED_TOKENS {
            return Err(format!(
                "at most {MAX_STORED_TOKENS} worker tokens are kept, revoked ones included; \
                 revoked and expired tokens are deleted after the retention period"
            ));
        }
        Ok(())
    }

    /// Adds a committed token. Fails if its id or active name is taken
    /// (e.g. by a concurrent create).
    pub fn insert(&mut self, r: Record) -> Result<(), String> {
        if self.by_id.contains_key(&r.id) {
            return Err("token id collision, try again".into());
        }
        self.check_new(r.name.as_deref())?;
        self.by_id.insert(r.id.clone(), r);
        Ok(())
    }

    /// Finds a token by id, by the name of a non-revoked token, or by a full
    /// token string (its id).
    pub fn resolve(&self, key: &str) -> Result<String, String> {
        let key = parse_id(key).unwrap_or(key);
        if self.by_id.contains_key(key) {
            return Ok(key.to_string());
        }
        let mut named = self
            .by_id
            .values()
            .filter(|r| r.name.as_deref() == Some(key));
        let active = named.clone().find(|r| r.revoked_ms.is_none());
        match (active, named.next()) {
            (Some(r), _) => Ok(r.id.clone()),
            (None, Some(_)) => Err(format!("the token named {key:?} is already revoked")),
            (None, None) => Err(format!("no worker token with id or name {key:?}")),
        }
    }

    /// Marks a token revoked (keeping the first revocation time). Returns
    /// the time to persist, or `None` if the id is unknown.
    pub fn revoke(&mut self, id: &str, now_ms: u64) -> Option<u64> {
        let r = self.by_id.get_mut(id)?;
        Some(*r.revoked_ms.get_or_insert(now_ms))
    }

    /// Forgets tokens revoked or expired at or before `before_ms` and
    /// returns their ids (sorted) to delete from storage. A forgotten
    /// token stays refused: its id is simply unknown from then on.
    pub fn purge(&mut self, before_ms: u64) -> Vec<String> {
        let mut gone: Vec<String> = self
            .by_id
            .values()
            .filter(|r| {
                r.revoked_ms.is_some_and(|t| t <= before_ms)
                    || r.expires_ms.is_some_and(|t| t <= before_ms)
            })
            .map(|r| r.id.clone())
            .collect();
        gone.sort();
        for id in &gone {
            self.by_id.remove(id);
            self.dirty.remove(id);
        }
        gone
    }

    /// Ids of tokens that expired in `(after_ms, now_ms]`.
    pub fn expired_between(&self, after_ms: u64, now_ms: u64) -> Vec<String> {
        self.by_id
            .values()
            .filter(|r| r.expires_ms.is_some_and(|e| e > after_ms && e <= now_ms))
            .map(|r| r.id.clone())
            .collect()
    }
}

/// Constant-time equality of two hashes.
fn ct_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Parses a duration such as `90s`, `45m`, `12h`, `30d`, `2w` (a bare
/// number is seconds) into seconds.
pub fn parse_duration_secs(s: &str) -> Result<u64, String> {
    let t = s.trim();
    let (num, mult) = match t.char_indices().last() {
        Some((i, c)) if c.is_ascii_alphabetic() => {
            let m: u64 = match c.to_ascii_lowercase() {
                's' => 1,
                'm' => 60,
                'h' => 3600,
                'd' => 86_400,
                'w' => 7 * 86_400,
                _ => {
                    return Err(format!(
                        "unknown duration unit in {s:?} (use s, m, h, d or w)"
                    ))
                }
            };
            (&t[..i], m)
        }
        _ => (t, 1),
    };
    let n: u64 = num
        .trim()
        .parse()
        .map_err(|_| format!("bad duration {s:?} (e.g. 12h, 30d)"))?;
    let secs = n
        .checked_mul(mult)
        .filter(|&v| v > 0 && v <= MAX_EXPIRES_SECS)
        .ok_or_else(|| format!("duration {s:?} must be between 1s and 100 years"))?;
    Ok(secs)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registry(shared: bool) -> Registry {
        Registry::new(vec![], "w_shared_secret_token".into(), shared)
    }

    fn add(r: &mut Registry, name: Option<&str>, expires: Option<u64>) -> String {
        let t = generate(name.map(str::to_string), 1, expires);
        r.insert(t.record).unwrap();
        t.token
    }

    #[test]
    fn format_is_prefix_id_secret() {
        let t = generate(None, 0, None);
        assert_eq!(t.token.len(), 4 + ID_HEX + 1 + SECRET_HEX);
        assert_eq!(parse_id(&t.token), Some(t.record.id.as_str()));
        assert_eq!(t.record.hash, hash_token(&t.token));
        assert_ne!(t.token, generate(None, 0, None).token);
        for bad in [
            "cmw_",
            "cmw_abc_def",
            &t.token[..t.token.len() - 1],
            &t.token.to_uppercase(),
            &format!("{}x", t.token),
            "w_0123",
        ] {
            assert_eq!(parse_id(bad), None, "{bad}");
        }
    }

    #[test]
    fn verify_accepts_only_the_exact_token() {
        let mut r = registry(true);
        let tok = add(&mut r, Some("render-01"), None);
        let id = parse_id(&tok).unwrap().to_string();
        assert_eq!(r.verify(&tok, 10), Some(Credential::Token(id.clone())));
        // Right id, wrong secret.
        let mut wrong = tok.clone();
        let last = wrong.pop().unwrap();
        wrong.push(if last == '0' { '1' } else { '0' });
        assert_eq!(r.verify(&wrong, 10), None);
        // Unknown id, well formed.
        assert_eq!(r.verify(&generate(None, 0, None).token, 10), None);
        // Malformed.
        assert_eq!(r.verify("cmw_nope", 10), None);
        // Shared token still works by default, and only exactly.
        assert_eq!(
            r.verify("w_shared_secret_token", 10),
            Some(Credential::Shared)
        );
        assert_eq!(r.verify("w_shared_secret_tokeX", 10), None);
        assert_eq!(r.verify("", 10), None);
    }

    /// Review 1.2: the coordinator log says why a token was refused (the
    /// peer still gets the same answer); the reason never holds the secret.
    #[test]
    fn rejections_say_why_without_the_secret() {
        let mut r = registry(true);
        let tok = add(&mut r, Some("a"), Some(100));
        let id = parse_id(&tok).unwrap().to_string();
        let mut wrong = tok.clone();
        let last = wrong.pop().unwrap();
        wrong.push(if last == '0' { '1' } else { '0' });
        let unknown = generate(None, 0, None).token;
        let unknown_id = parse_id(&unknown).unwrap().to_string();
        assert_eq!(r.verify_detailed("cmw_nope", 1), Err(Rejection::Malformed));
        assert_eq!(
            r.verify_detailed(&unknown, 1),
            Err(Rejection::UnknownId(unknown_id))
        );
        assert_eq!(
            r.verify_detailed(&wrong, 1),
            Err(Rejection::WrongSecret(id.clone()))
        );
        assert_eq!(
            r.verify_detailed(&tok, 100),
            Err(Rejection::Expired(id.clone()))
        );
        r.revoke(&id, 50);
        assert_eq!(
            r.verify_detailed(&tok, 60),
            Err(Rejection::Revoked(id.clone()))
        );
        assert_eq!(r.verify_detailed("nope", 1), Err(Rejection::WrongShared));
        let mut off = registry(false);
        assert_eq!(
            off.verify_detailed("w_shared_secret_token", 1),
            Err(Rejection::SharedDisabled)
        );
        let secret = &tok[TOKEN_PREFIX.len() + ID_HEX + 1..];
        for e in [
            Rejection::WrongSecret(id.clone()),
            Rejection::Revoked(id.clone()),
            Rejection::Expired(id),
        ] {
            assert!(!e.to_string().contains(secret), "{e}");
        }
    }

    #[test]
    fn shared_token_can_be_disabled() {
        let mut r = registry(false);
        let tok = add(&mut r, None, None);
        assert_eq!(r.verify("w_shared_secret_token", 1), None);
        assert!(r.verify(&tok, 1).is_some());
        assert!(!r.still_valid(&Credential::Shared, 1));
    }

    #[test]
    fn revoked_and_expired_tokens_fail() {
        let mut r = registry(true);
        let a = add(&mut r, Some("a"), None);
        let b = add(&mut r, Some("b"), Some(100));
        let ida = r.resolve("a").unwrap();
        assert_eq!(r.revoke(&ida, 50), Some(50));
        assert_eq!(r.revoke(&ida, 60), Some(50), "first revocation time kept");
        assert_eq!(r.verify(&a, 51), None);
        assert!(!r.still_valid(&Credential::Token(ida.clone()), 51));
        assert!(r.verify(&b, 99).is_some());
        assert_eq!(r.verify(&b, 100), None, "expired");
        assert_eq!(r.expired_between(50, 100), vec![r.resolve("b").unwrap()]);
        assert!(r.expired_between(100, 200).is_empty());
        assert_eq!(r.revoke("000000000000", 1), None);
    }

    #[test]
    fn names_resolve_and_are_unique_among_active_tokens() {
        let mut r = registry(true);
        let tok = add(&mut r, Some("box"), None);
        let id = parse_id(&tok).unwrap().to_string();
        assert!(r.check_new(Some("box")).is_err());
        assert_eq!(r.resolve("box").unwrap(), id);
        assert_eq!(r.resolve(&id).unwrap(), id);
        assert_eq!(
            r.resolve(&tok).unwrap(),
            id,
            "a full token resolves to its id"
        );
        assert!(r.resolve("nope").is_err());
        r.revoke(&id, 5);
        let e = r.resolve("box").unwrap_err();
        assert!(e.contains("already revoked"), "{e}");
        // The name is free again; it now resolves to the new token.
        let tok2 = add(&mut r, Some("box"), None);
        assert_eq!(r.resolve("box").unwrap(), parse_id(&tok2).unwrap());
        for bad in ["", "a b", "x/y", "0123456789ab", &"n".repeat(MAX_NAME + 1)] {
            assert!(validate_name(bad).is_err(), "{bad:?}");
        }
        validate_name("render-01.lab_A").unwrap();
    }

    /// Review 1.2: revoked tokens used to count toward the cap and could
    /// never be deleted, so a long-lived coordinator eventually could not
    /// create tokens at all.
    #[test]
    fn revoked_tokens_free_the_cap_and_are_purged() {
        let mut r = registry(true);
        let mut ids = Vec::new();
        for _ in 0..MAX_TOKENS {
            let t = generate(None, 1, None);
            ids.push(t.record.id.clone());
            r.insert(t.record).unwrap();
        }
        assert!(r.check_new(None).is_err(), "cap on usable tokens");
        r.revoke(&ids[0], 10);
        r.check_new(None).unwrap();
        // Revoked tokens still count toward the hard bound on stored ones.
        for (i, id) in ids.iter().enumerate().skip(1) {
            r.revoke(id, 10 + i as u64);
        }
        let mut last = String::new();
        for _ in 0..MAX_TOKENS {
            let t = generate(None, 1, None);
            last = t.record.id.clone();
            r.insert(t.record).unwrap();
        }
        r.revoke(&last, 1_000_000);
        assert_eq!(r.len(), MAX_STORED_TOKENS);
        let e = r.check_new(None).unwrap_err();
        assert!(e.contains("retention"), "{e}");
        // Purging what was revoked by t=10..=12 frees room again.
        assert_eq!(r.purge(12), {
            let mut v = ids[..3].to_vec();
            v.sort();
            v
        });
        assert_eq!(r.len(), MAX_STORED_TOKENS - 3);
        r.check_new(None).unwrap();
        // An expired token is purged too; a usable one never is.
        let mut r = registry(true);
        let old = add(&mut r, Some("old"), Some(100));
        let keep = add(&mut r, Some("keep"), None);
        r.verify(&old, 50);
        assert!(r.purge(99).is_empty());
        assert_eq!(r.purge(100), vec![parse_id(&old).unwrap().to_string()]);
        assert_eq!(r.verify(&old, 50), None, "a purged token stays refused");
        assert!(r.verify(&keep, 10_000).is_some());
        assert_eq!(
            r.take_dirty(),
            Some(Op::TouchWorkerTokens {
                used: vec![(parse_id(&keep).unwrap().to_string(), 10_000)]
            }),
            "a purged token's pending last_used is dropped"
        );
    }

    #[test]
    fn last_used_is_batched() {
        let mut r = registry(true);
        let a = add(&mut r, None, None);
        let id = parse_id(&a).unwrap().to_string();
        assert!(r.take_dirty().is_none());
        for t in 0..1000 {
            r.verify(&a, 10 + t);
        }
        // A thousand connections: one row update.
        assert_eq!(
            r.take_dirty(),
            Some(Op::TouchWorkerTokens {
                used: vec![(id.clone(), 1009)]
            })
        );
        assert!(r.take_dirty().is_none());
        assert_eq!(r.get(&id).unwrap().last_used_ms, Some(1009));
        // Failed attempts are not "uses".
        r.verify("cmw_bad", 5000);
        assert!(r.take_dirty().is_none());
    }

    #[test]
    fn durations() {
        assert_eq!(parse_duration_secs("90"), Ok(90));
        assert_eq!(parse_duration_secs("90s"), Ok(90));
        assert_eq!(parse_duration_secs("45m"), Ok(2700));
        assert_eq!(parse_duration_secs("12h"), Ok(43_200));
        assert_eq!(parse_duration_secs("30d"), Ok(2_592_000));
        assert_eq!(parse_duration_secs("2W"), Ok(1_209_600));
        for bad in ["", "0", "x", "5y", "-1d", "999999999999d"] {
            assert!(parse_duration_secs(bad).is_err(), "{bad}");
        }
    }
}
