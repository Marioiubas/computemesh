//! Fencing and leases for brokered attempts (proposal; Sandbox ADR-068 and
//! ADR-071, features `fencing/v1` and `leases/v1`).
//!
//! **Fence.** A task's lease number is never reused and grows across
//! coordinator restarts (`epoch << 40 | counter`), so it is the attempt's
//! fencing token: the broker refuses an equal or lower fence for the same
//! workload (`superseded`) and ends an older attempt still running there.
//! That is per host only.
//!
//! **Lease.** Across hosts, the coordinator's authority over an attempt is
//! its assignment, and the coordinator takes it back by evicting a silent
//! worker after its heartbeat timeout (15 s). The worker gives each fenced
//! attempt a broker lease that lapses [`LEASE_TTL_SECS`] after the worker
//! last heard from the coordinator, and renews it only when it hears from
//! the coordinator again. A worker cut off from the coordinator therefore
//! stops renewing, and the broker ends the attempt (`expired` /
//! `lease_expired`) before the coordinator hands the task to another
//! machine, provided the budget below holds.
//!
//! **The budget** (all defaults; see `docs/failure-semantics.md`). Let `P`
//! be the last time the worker heard the coordinator. The coordinator last
//! heard the worker no earlier than one worker heartbeat (3 s) before `P`,
//! so it evicts no earlier than `P - 3 + 15`. The lease is anchored at `P`
//! and lapses by `P + 8`, plus however late a renewal reaches the broker
//! (bounded by the renewal timeout, 1 s, as far as the worker can bound it).
//! The broker notices within 250 ms and tears the attempt down (2 s
//! allowed), and the host's wall clock may step backwards (1 s allowed):
//! `3 + 1 + 8 + 1 + 2 = 15`. Within that, only one attempt runs.
//!
//! What the budget does not cover is said in the failure notes: a one-way
//! partition where the coordinator's pings still reach the worker, a
//! coordinator started with a shorter `--heartbeat-timeout`, clock steps
//! larger than the allowance, a broker daemon that processes a renewal
//! late, and effects an attempt sent before its lease lapsed.

use crate::protocol::Lease;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long after the worker last heard the coordinator a brokered
/// attempt's lease lapses.
pub const LEASE_TTL_SECS: u64 = 8;
/// A renewal that has not finished after this long is abandoned (the CLI
/// is killed). Counted in the budget as the latest a renewal lands.
pub const RENEW_TIMEOUT: Duration = Duration::from_secs(1);
/// Allowance for the worker host's wall clock stepping backwards during a
/// lease (the broker checks leases against the wall clock).
pub const CLOCK_STEP_ALLOWANCE_SECS: u64 = 1;
/// Allowance between a lease lapsing and the attempt's processes being
/// gone (the broker's 250 ms check, then teardown).
pub const TEARDOWN_ALLOWANCE_SECS: u64 = 2;
/// How often the worker retries renewals the broker refused (an attempt
/// that has not registered its lease yet) or that timed out.
pub const RENEW_RETRY: Duration = Duration::from_secs(1);

/// The defaults the budget is computed against. A test checks they are the
/// real defaults of `WorkerConfig` and `CoordinatorConfig`.
pub const BUDGET_WORKER_HEARTBEAT_SECS: u64 = 3;
pub const BUDGET_EVICTION_SECS: u64 = 15;
/// The coordinator pings each worker every `heartbeat_timeout / 3`, at most
/// 5 s: a healthy worker hears it at least this often.
pub const BUDGET_MAX_PING_SECS: u64 = 5;

// Lease, renewal delay, clock allowance and teardown fit in the time the
// coordinator waits before requeueing, after the heartbeat that may be lost.
const _: () = assert!(
    BUDGET_WORKER_HEARTBEAT_SECS
        + RENEW_TIMEOUT.as_secs()
        + LEASE_TTL_SECS
        + CLOCK_STEP_ALLOWANCE_SECS
        + TEARDOWN_ALLOWANCE_SECS
        <= BUDGET_EVICTION_SECS
);
// A healthy worker renews before its lease lapses: a ping arrives at least
// every 5 s and the renewal lands within 1 s, leaving 2 s for delays.
const _: () = assert!(BUDGET_MAX_PING_SECS + RENEW_TIMEOUT.as_secs() < LEASE_TTL_SECS);

/// Sandbox's bound on fences: exact in every JSON reader.
pub const MAX_FENCE: u64 = 1 << 53;
/// Sandbox refuses a fenced request whose `not_after` is more than 7 days
/// ahead (it keeps fences for 7 days).
pub const FENCE_HORIZON_SECS: i64 = 7 * 24 * 3600;

/// What the broker on this host supports, from `broker capabilities`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BrokerFeatures {
    /// `fencing/v1`: the request may carry `fence`.
    pub fencing: bool,
    /// `leases/v1` (with `fencing/v1`): it may carry `lease_expires_at`,
    /// and `broker renew` exists.
    pub leases: bool,
}

/// The fencing fields one request carries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Fencing {
    pub fence: Option<u64>,
    pub lease_expires_at: Option<i64>,
}

/// Decides what an attempt's request carries. A field is sent only when
/// the broker advertised it, so an older broker never sees one. `now` and
/// `not_after` are unix seconds; `secs_left` is what remains of the lease
/// from the worker's last contact with the coordinator ([`LeaseBook::start`]).
///
/// The fence is omitted (with a note saying why) when the lease is outside
/// Sandbox's 1..=2^53 or `not_after` is past its 7-day fence horizon. A
/// leased start without any lease left is refused: the worker has lost the
/// coordinator, and the attempt must not start.
pub fn fencing(
    lease: Lease,
    features: BrokerFeatures,
    now: i64,
    not_after: i64,
    secs_left: Option<u64>,
) -> Result<(Fencing, Option<String>), String> {
    if !features.fencing {
        return Ok((Fencing::default(), None));
    }
    if !(1..=MAX_FENCE).contains(&lease) {
        return Ok((
            Fencing::default(),
            Some(format!(
                "lease {lease} is above the broker's fence limit 2^53: sent without a fence"
            )),
        ));
    }
    if not_after - now > FENCE_HORIZON_SECS {
        return Ok((
            Fencing::default(),
            Some(
                "the task's timeout is longer than the broker keeps fences (7 days): \
                 sent without a fence"
                    .into(),
            ),
        ));
    }
    let mut f = Fencing {
        fence: Some(lease),
        lease_expires_at: None,
    };
    if features.leases {
        let Some(left) = secs_left else {
            return Err(
                "failed to start: the worker has lost contact with the coordinator \
                 (a leased broker attempt would start without authority)"
                    .into(),
            );
        };
        // A lease may not run past `not_after` (it never needs to: the
        // broker ends the attempt there anyway).
        f.lease_expires_at = Some((now + left as i64).min(not_after));
    }
    Ok((f, None))
}

/// One renewal to send: `broker renew --workspace --workload --fence --ttl`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Renewal {
    pub fence: u64,
    pub workspace_id: String,
    pub workload_id: String,
    pub ttl_secs: u64,
    /// The contact the renewal is anchored at; recorded when it succeeds.
    pub anchor: Instant,
}

struct Held {
    workspace_id: String,
    workload_id: String,
    /// The contact the broker's lease is currently anchored at.
    anchored: Instant,
    in_flight: bool,
}

struct Book {
    contact: Instant,
    held: HashMap<u64, Held>,
}

/// Per worker session: when the coordinator was last heard, and the leased
/// broker attempts running now. Every lease the worker asks for lapses
/// [`LEASE_TTL_SECS`] after a contact, so no lease outlives the last
/// contact by more than that (plus the renewal's delay).
pub struct LeaseBook {
    features: BrokerFeatures,
    book: Mutex<Book>,
}

impl LeaseBook {
    /// A session whose handshake was just answered (a contact).
    pub fn new(features: BrokerFeatures) -> Self {
        Self::new_at(features, Instant::now())
    }

    pub fn new_at(features: BrokerFeatures, contact: Instant) -> Self {
        Self {
            features,
            book: Mutex::new(Book {
                contact,
                held: HashMap::new(),
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Book> {
        self.book.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn features(&self) -> BrokerFeatures {
        self.features
    }

    /// Any message from the coordinator arrived at `at`.
    pub fn heard(&self, at: Instant) {
        let mut b = self.lock();
        b.contact = b.contact.max(at);
    }

    /// Whole seconds of lease left at `now` from the last contact; `None`
    /// when less than one.
    fn left(contact: Instant, now: Instant) -> Option<u64> {
        let left = Duration::from_secs(LEASE_TTL_SECS)
            .checked_sub(now.saturating_duration_since(contact))?;
        Some(left.as_secs()).filter(|s| *s >= 1)
    }

    /// For a leased start at `now`: the contact it is anchored at and the
    /// whole seconds left, or `None` if the lease would already be spent.
    pub fn start(&self, now: Instant) -> Option<(Instant, u64)> {
        let contact = self.lock().contact;
        Self::left(contact, now).map(|s| (contact, s))
    }

    /// Records a leased attempt as running until the returned guard drops.
    pub fn hold(
        self: &Arc<Self>,
        fence: u64,
        workspace_id: String,
        workload_id: String,
        anchored: Instant,
    ) -> LeaseHold {
        self.lock().held.insert(
            fence,
            Held {
                workspace_id,
                workload_id,
                anchored,
                in_flight: false,
            },
        );
        LeaseHold {
            book: self.clone(),
            fence,
        }
    }

    /// The renewals to send at `now`: for each held lease not yet anchored
    /// at the latest contact, if that contact leaves at least a second.
    /// Without a new contact nothing is renewed, so leases run out.
    pub fn due(&self, now: Instant) -> Vec<Renewal> {
        let mut b = self.lock();
        let contact = b.contact;
        let Some(ttl_secs) = Self::left(contact, now) else {
            return vec![];
        };
        b.held
            .iter_mut()
            .filter(|(_, h)| !h.in_flight && h.anchored < contact)
            .map(|(fence, h)| {
                h.in_flight = true;
                Renewal {
                    fence: *fence,
                    workspace_id: h.workspace_id.clone(),
                    workload_id: h.workload_id.clone(),
                    ttl_secs,
                    anchor: contact,
                }
            })
            .collect()
    }

    /// A renewal finished; a refused or failed one is retried at the next
    /// [`LeaseBook::due`] (if there is still contact).
    pub fn finished(&self, r: &Renewal, ok: bool) {
        if let Some(h) = self.lock().held.get_mut(&r.fence) {
            h.in_flight = false;
            if ok {
                h.anchored = h.anchored.max(r.anchor);
            }
        }
    }

    #[cfg(test)]
    fn held(&self) -> usize {
        self.lock().held.len()
    }
}

/// A running leased attempt; dropping it stops its renewals.
pub struct LeaseHold {
    book: Arc<LeaseBook>,
    fence: u64,
}

impl Drop for LeaseHold {
    fn drop(&mut self) {
        self.book.lock().held.remove(&self.fence);
    }
}

/// Sends one renewal through `bin renew`, killed after [`RENEW_TIMEOUT`].
#[cfg(unix)]
pub async fn renew(bin: &std::path::Path, r: &Renewal) -> Result<(), String> {
    let mut cmd = tokio::process::Command::new(bin);
    cmd.arg("renew")
        .arg("--workspace")
        .arg(&r.workspace_id)
        .arg("--workload")
        .arg(&r.workload_id)
        .arg("--fence")
        .arg(r.fence.to_string())
        .arg("--ttl")
        .arg(r.ttl_secs.to_string())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    // `broker renew` may start brokerd, which then keeps this environment.
    for (k, _) in std::env::vars_os() {
        if crate::protocol::is_reserved_env(&k.to_string_lossy()) {
            cmd.env_remove(&k);
        }
    }
    let out = tokio::time::timeout(RENEW_TIMEOUT, cmd.output())
        .await
        .map_err(|_| format!("no answer within {RENEW_TIMEOUT:?}"))?
        .map_err(|e| format!("cannot run {}: {e}", bin.display()))?;
    if out.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).trim().to_string())
    }
}

/// Sends every renewal due now, each in its own task, so the session loop
/// never waits on the broker.
#[cfg(unix)]
pub fn spawn_renewals(book: &Arc<LeaseBook>, bin: &std::path::Path) {
    for r in book.due(Instant::now()) {
        let (book, bin) = (book.clone(), bin.to_path_buf());
        tokio::spawn(async move {
            let res = renew(&bin, &r).await;
            if let Err(e) = &res {
                tracing::debug!(fence = r.fence, workload = %r.workload_id, "lease renewal not applied: {e}");
            }
            book.finished(&r, res.is_ok());
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOTH: BrokerFeatures = BrokerFeatures {
        fencing: true,
        leases: true,
    };
    const NOW: i64 = 1_800_000_000;

    #[test]
    fn fields_are_sent_only_when_advertised() {
        let na = NOW + 3600;
        let (f, note) = fencing(7, BrokerFeatures::default(), NOW, na, Some(8)).unwrap();
        assert_eq!(f, Fencing::default());
        assert!(note.is_none());
        let fence_only = BrokerFeatures {
            fencing: true,
            leases: false,
        };
        let (f, _) = fencing(7, fence_only, NOW, na, None).unwrap();
        assert_eq!((f.fence, f.lease_expires_at), (Some(7), None));
        let (f, _) = fencing(7, BOTH, NOW, na, Some(6)).unwrap();
        assert_eq!((f.fence, f.lease_expires_at), (Some(7), Some(NOW + 6)));
    }

    #[test]
    fn fences_outside_the_brokers_bounds_are_omitted() {
        let na = NOW + 3600;
        let (f, note) = fencing(MAX_FENCE, BOTH, NOW, na, Some(8)).unwrap();
        assert_eq!(f.fence, Some(MAX_FENCE), "2^53 itself is a valid fence");
        assert!(note.is_none());
        for lease in [MAX_FENCE + 1, (8192u64 << 40) | 1, u64::MAX, 0] {
            let (f, note) = fencing(lease, BOTH, NOW, na, Some(8)).unwrap();
            assert_eq!(f, Fencing::default(), "lease {lease}");
            assert!(note.is_some(), "an omitted fence is noted");
        }
        // A lease from epoch 8191 still fits.
        assert!(fencing((8191u64 << 40) | 5, BOTH, NOW, na, Some(8))
            .unwrap()
            .0
            .fence
            .is_some());
        // A fenced request may not run past the broker's 7-day horizon.
        let (f, note) = fencing(7, BOTH, NOW, NOW + FENCE_HORIZON_SECS + 1, Some(8)).unwrap();
        assert_eq!(f, Fencing::default());
        assert!(note.unwrap().contains("7 days"));
        assert!(fencing(7, BOTH, NOW, NOW + FENCE_HORIZON_SECS, Some(8))
            .unwrap()
            .0
            .fence
            .is_some());
    }

    #[test]
    fn a_lease_never_outlives_not_after_and_needs_contact() {
        let (f, _) = fencing(7, BOTH, NOW, NOW + 3, Some(8)).unwrap();
        assert_eq!(f.lease_expires_at, Some(NOW + 3));
        let e = fencing(7, BOTH, NOW, NOW + 3600, None).unwrap_err();
        assert!(
            e.starts_with("failed to start") && e.contains("lost contact"),
            "{e}"
        );
    }

    #[test]
    fn the_budget_matches_the_real_defaults() {
        let w = crate::worker::WorkerConfig::new("a", "b", "c", test_node());
        assert_eq!(
            w.heartbeat,
            Duration::from_secs(BUDGET_WORKER_HEARTBEAT_SECS)
        );
        assert!(
            w.idle_timeout > Duration::from_secs(LEASE_TTL_SECS),
            "the lease ends attempts before the worker gives up on the connection"
        );
        let c = crate::coordinator::CoordinatorConfig::new("/nonexistent");
        assert_eq!(
            c.heartbeat_timeout,
            Duration::from_secs(BUDGET_EVICTION_SECS)
        );
        assert!(c.heartbeat_timeout / 3 <= Duration::from_secs(BUDGET_MAX_PING_SECS));
    }

    fn test_node() -> crate::protocol::NodeInfo {
        crate::protocol::NodeInfo {
            name: "w".into(),
            os: "t".into(),
            arch: "t".into(),
            cpus: 1,
            slots: 1,
            mem_mb: 0,
            tags: vec![],
            features: vec![],
            gpus: vec![],
            cpu_model: None,
            broker: None,
            tiers: None,
        }
    }

    #[test]
    fn a_start_is_anchored_at_the_last_contact() {
        let t0 = Instant::now();
        let book = LeaseBook::new_at(BOTH, t0);
        assert_eq!(book.start(t0), Some((t0, 8)));
        assert_eq!(book.start(t0 + Duration::from_millis(2500)), Some((t0, 5)));
        assert_eq!(
            book.start(t0 + Duration::from_millis(7100)),
            None,
            "under a second left"
        );
        assert_eq!(book.start(t0 + Duration::from_secs(60)), None);
        book.heard(t0 + Duration::from_secs(60));
        assert_eq!(
            book.start(t0 + Duration::from_secs(61)),
            Some((t0 + Duration::from_secs(60), 7))
        );
    }

    /// Renewals follow contact with the coordinator: each new contact
    /// renews every held lease once, anchored at that contact; without
    /// contact nothing is renewed and the leases run out.
    #[test]
    fn renewals_stop_when_the_coordinator_falls_silent() {
        let t0 = Instant::now();
        let s = |n: u64| t0 + Duration::from_millis(n);
        let book = Arc::new(LeaseBook::new_at(BOTH, t0));
        let hold = book.hold(9, "cmesh:w".into(), "job-1.task-0".into(), t0);
        assert!(
            book.due(s(500)).is_empty(),
            "already anchored at the last contact"
        );

        book.heard(s(5000));
        let due = book.due(s(5100));
        assert_eq!(due.len(), 1);
        assert_eq!((due[0].fence, due[0].ttl_secs), (9, 7));
        assert_eq!(due[0].workload_id, "job-1.task-0");
        assert!(
            book.due(s(5200)).is_empty(),
            "one renewal in flight at a time"
        );
        book.finished(&due[0], true);
        assert!(book.due(s(6000)).is_empty(), "renewed for that contact");

        // A refused renewal (the attempt not registered yet) is retried
        // while the contact still leaves time, with less ttl.
        book.heard(s(10_000));
        let r = book.due(s(10_000)).remove(0);
        book.finished(&r, false);
        let r = book.due(s(12_400)).remove(0);
        assert_eq!(r.ttl_secs, 5);
        book.finished(&r, true);

        // Silence: no contact after 10 s, so nothing more, ever.
        for ms in [13_000, 17_000, 17_999, 18_000, 30_000] {
            assert!(
                book.due(s(ms)).is_empty(),
                "renewed without contact at {ms} ms"
            );
        }
        // A stale contact arriving late never leaves a lease past it + TTL.
        book.heard(s(9_000));
        assert!(book.due(s(30_000)).is_empty());

        drop(hold);
        assert_eq!(book.held(), 0);
        book.heard(s(31_000));
        assert!(
            book.due(s(31_000)).is_empty(),
            "an ended attempt is not renewed"
        );
    }

    /// A contact that leaves less than a second renews nothing (a renewal
    /// could otherwise carry the lease past contact + TTL).
    #[test]
    fn a_renewal_never_extends_past_contact_plus_ttl() {
        let t0 = Instant::now();
        let book = Arc::new(LeaseBook::new_at(BOTH, t0));
        let _h = book.hold(3, "w".into(), "l".into(), t0 - Duration::from_secs(1));
        for ms in (0..9000).step_by(250) {
            let now = t0 + Duration::from_millis(ms);
            for r in book.due(now) {
                // The broker sets now + ttl; that must not pass t0 + TTL.
                assert!(
                    now + Duration::from_secs(r.ttl_secs)
                        <= t0 + Duration::from_secs(LEASE_TTL_SECS)
                );
                book.finished(&r, false);
            }
        }
    }
}
