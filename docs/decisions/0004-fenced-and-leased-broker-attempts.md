# ADR 0004: Fenced and leased broker attempts

* **Status:** Proposed. Not part of the 1.3.0 release candidate; awaiting
  the owner's decision. Branch `claude/broker-fencing-leases`, based on
  `rc/1.3`.
* **Date:** 2026-12-21
* **Context:** In a half-open partition the coordinator evicts a silent
  worker after 15 s and requeues its tasks, while the worker keeps running
  them until it has heard nothing for 20 s
  ([failure-semantics.md](../failure-semantics.md#half-open-connection-network-partition)).
  For that window one task can run on two machines. ComputeMesh already
  fences *results* by lease, so only one set of outputs is accepted, but the
  duplicate run itself, and anything it does outside, is not prevented.
  Sandbox now offers two opt-in fields in `broker.exec/v1` (Sandbox
  ADR-068 and ADR-071): `fence` (feature `fencing/v1`), with which the
  broker keeps at most one attempt per workload on one host, and
  `lease_expires_at` with `broker renew` (feature `leases/v1`), with which
  the broker ends an attempt whose lease the scheduler stopped renewing.
  Sandbox leaves cluster-wide authority to the scheduler, under one rule:
  hand a workload to another host only after the old lease's expiry, plus
  a clock-skew bound, plus teardown time, has passed.

## Decision

* **The lease number is the fence.** Leases are never reused and grow
  across coordinator restarts (`epoch << 40 | counter`), which is what a
  fencing token needs. A brokered request carries `fence: <lease>` when the
  broker advertised `fencing/v1`. It is omitted, with a warning in the
  worker's log, when the lease is above Sandbox's 2^53 limit (restart epoch
  8192 or later) or when the task's `not_after` is beyond Sandbox's 7-day
  fence horizon (a timeout longer than about 7 days).
* **The lease is anchored at coordinator contact.** When the broker also
  advertised `leases/v1`, the request carries `lease_expires_at` = the
  worker's last message from the coordinator + 8 s (never past
  `not_after`). While the attempt runs, the worker renews it (`broker renew
  --workspace --workload --fence --ttl`) on each message from the
  coordinator, and retries a refused or timed-out renewal every second.
  Every renewal is anchored at the last message: its `ttl` is what is left
  of 8 s since that message, so no lease ever runs more than 8 s past the
  last contact (plus the renewal's own delay). A start whose lease would
  already be spent fails as not started.
* **Gated on advertised features.** The worker reads `features` from
  `broker capabilities --json` when it probes the broker (at start and on
  each reconnect). These features stay on the worker; `NodeInfo.broker` on
  the wire is unchanged. An older broker never receives an unknown field.
* **Results.** `lease_expired` and `superseded` are not successes: they are
  failed attempts (or, for a refused start, not started), with an
  explanation in the task's error. Nothing is published from them.
* **The budget** (defaults), checked at compile time and by a test against
  the real `WorkerConfig` and `CoordinatorConfig` defaults:

  | Term | Seconds |
  |---|---|
  | Worker heartbeat: the coordinator may last have heard the worker this long before the worker last heard it | 3 |
  | Renewal timeout: the latest a renewal is taken to land | 1 |
  | Lease after the last contact | 8 |
  | Allowance for the worker host's wall clock stepping back | 1 |
  | Allowance for the broker to notice (250 ms) and tear down | 2 |
  | **Total, at most the coordinator's eviction delay** | **15** |

  And a healthy worker renews in time: the coordinator pings at least every
  5 s, and 5 + 1 < 8.

## Consequences

* With a broker that advertises both features and the default timeouts, a
  symmetric partition no longer runs a brokered task on two machines at
  once: the old attempt ends before the coordinator requeues the task.
  Native tasks and older brokers behave exactly as in 1.3.0.
* The limits are listed in
  [failure-semantics.md](../failure-semantics.md#brokered-tasks-with-fencing-and-leases-proposal-not-in-130):
  a one-way partition (pings still arrive) still overlaps, by up to about
  9 s plus teardown; a coordinator `--heartbeat-timeout` below 15 s voids
  the budget by the shortfall; clock steps beyond 1 s, a broker daemon that
  applies a renewal late, and effects an attempt sent before it ended are
  not covered.
* The budget has no slack. A coordinator or network that delays pings by
  more than about 2 s can make a healthy attempt's lease lapse; it is then
  retried like any failed attempt.
* Each renewal is a `broker renew` process and a `lease.renewed` audit row
  in the broker, about one per running brokered task every 5 s.
* Once a workload has been fenced on a host, the broker refuses an
  unfenced start of it there for 7 days. ComputeMesh only stops sending
  fences for a task when its lease passes 2^53, which grows monotonically,
  so this would only bite a coordinator restarted more than 8191 times.
* No protocol, storage or CLI change. Coordinator scheduling is unchanged:
  the worker keeps the lease short enough for the coordinator's existing
  eviction delay, instead of the coordinator waiting longer.

## Alternatives considered

* **Renew on the worker's heartbeat tick while contact is recent.** A
  renewal made some time after the last contact extends the lease past it;
  anchoring each renewal at the last message keeps the bound exact.
* **Make the coordinator wait for the lease to lapse before requeueing.**
  Would also cover the one-way case, but changes scheduling for every
  brokered task and needs the coordinator to know each worker's broker
  features. Left as a possible follow-up.
* **Longer leases (minutes).** Fewer renewals, but the overlap bound is the
  lease length, and 15 s is what the coordinator gives.

## Tests

* `src/isolation/lease.rs`: fields only when advertised; fences outside
  1..=2^53 or past the 7-day horizon omitted; a lease never past
  `not_after` and never without contact; the budget against the real
  defaults; a start anchored at the last contact; renewals follow contact
  and stop when the coordinator falls silent; no renewal extends past
  contact + 8 s.
* `src/isolation/tests.rs`: the request carries exactly `fence` and
  `lease_expires_at` beyond the 1.3 shape; the probe reads features
  (`leases/v1` without `fencing/v1` counts as neither, and features never
  reach the wire); `lease_expired` and `superseded` results are failures
  with an explanation.
* `tests/broker.rs` step 8, against a real broker that advertises
  `leases/v1`: a task that runs 13 s (longer than one lease) succeeds
  because the worker renews it. Negative control: with renewals disabled,
  the same step fails with `expired: lease_expired`.
