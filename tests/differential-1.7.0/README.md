# Differential harness for the services of ComputeMesh 1.7.0

This harness runs Chronos's 31 service scenarios against the **published v1.7.0 release** and records what the program
does. Chronos predicts each scenario on its own, in a deterministic simulation, and compares (Chronos ADR-0078;
predictions in its EXP-0122). The harness never decides whether a prediction holds.

It follows `tests/differential-1.3.0` (draft PR 36), which found that a service whose stop could not be saved stayed down
after a coordinator restart (Chronos's finding C1-1). 1.4.1 repaired that. Nine scenarios here are about the repair, and
the same harness runs 1.3.0 as a control: it must still see the fault there.

It is test code only. `src/`, the Cargo files and `build.rs` are untouched, and ComputeMesh is not instrumented.

## What it is evidence of

- An observation is an **implementation test on one host**. It is not a production observation, and no count or time in
  it is a performance figure.
- A Chronos prediction is a **simulated result**. The two are kept apart in every file (`evidence_class`).
- A finite number of runs shows what happened in them. It proves nothing about the runs that were not made.
- The revisions and the release named here are research pins of this harness. They are not acceptance pins.

## Running it

```sh
tests/differential-1.7.0/fetch-candidate.sh CANDIDATE           # needs gh; checks the release
python3 tests/differential-1.7.0/test_judges.py                 # no ComputeMesh process
tests/differential-1.7.0/run.sh CANDIDATE OUT                   # every scenario once
tests/differential-1.7.0/run.sh CANDIDATE OUT service-stop:10   # one scenario, ten times
CMESH_VERSION=1.3.0 tests/differential-1.7.0/run.sh CANDIDATE_130 OUT service-stop-not-saved   # the control
```

It needs Python 3 and bash, nothing else. `service-start-fails` needs an ordinary user, because root ignores the
read-only directory it depends on.

`fetch-candidate.sh` compares `SHA256SUMS` with a digest pinned in the script, every archive with `SHA256SUMS`, and the
commit in every `.buildinfo` with the pinned one. The digest was taken from the release itself on 2027-01-01, because
`evidence/release-candidates` holds nothing for 1.7.0. Before every run `harness.py` checks the
archive and the unpacked binary again; the hashes go into the observation.

CI (`.github/workflows/differential-1.7.0.yml`) runs one job per scenario on pull requests that change this folder. The
head commit's trailers set the size: `Differential-Runs: N` (1 to 20, default 1), and `Differential-Milestone: true`
keeps the bundles 90 days instead of 30. A bundle is uploaded whether or not its job passed.

## The scenarios

`harness.py list` describes each one. `SCENARIOS.sha256` names the exact Chronos files, and every observation carries the
hash of its own.

| Group | Scenarios |
|---|---|
| From rc.3 (draft PR 17): no health check, or an exec one | `replica-crash`, `replica-crash-loop`, `replica-unhealthy`, `replica-worker-kill`, `replica-coordinator-restart`, `replica-stale-report`, `service-stop` |
| From rc.9 (draft PR 32): an HTTP server with a tcp check | `service-replica-exit`, `service-worker-kill`, `service-coordinator-kill-after-commit`, `-before-commit`, `-before-start`, `service-worker-kill-before-start`, `-while-committing`, `service-commit-fails`, `service-start-fails`, `service-stop-during-backoff`, `service-two-replicas-backoff`, `service-stop-while-running` |
| From 1.3.0 (draft PR 36) | `service-stop-while-held`, `service-stop-not-saved`, `replica-unhealthy-commit-held`, `replica-unhealthy-coordinator-restart` |
| New, each named `service-stop-not-saved-…` | `two-replicas`, `short-hold`, `killed-while-held`, `again-in-time`, `again-after-restart`, `second-restart`, `during-backoff`, `before-its-start` |

In the nine `service-stop-not-saved` scenarios the disk is released by the clock, counted from the hold, so that it meets
the coordinator's retries where the scenario means it to.

"The disk is held" means that another process holds SQLite's write lock on `state.db`. It stands in for a disk that does
not answer; it is not a disk fault. A real one may fail in other ways.

Chronos predicts that `h4-no-orphans` **fails** in the two scenarios that kill a worker with a running replica. That is a
prediction about 1.7.0, not an expected-failure switch: the harness treats these runs like any other.

## What is checked, and from what

`judges.py` holds the rules. It reads one plain record (`record.json` in the bundle) and starts no process, so a kept run
can be judged again: `python3 judges.py BUNDLE/record.json`.

| Property | Rule | Source |
|---|---|---|
| `s1-replicas-stay-up` | No replica ends succeeded or failed; none is cancelled unless its service is stopped; none waits longer than its backoff, one 3.75 s sweep and 3 s while a worker is connected | `cmesh job --json` every 250 ms |
| `s2-restart-backoff` | A replica that exits starts again after 1, 2, 4 … s, at most `--max-backoff`, and at most one sweep and 1.5 s later | marker files, process table |
| `s3-endpoints-ready` | The endpoints are exactly those of the running, ready replicas; `service list` counts as many | `cmesh job` and `service list --json` |
| `s5-health-kills` | A replica ends only while its check fails, not before three failures can count, and soon after they have | markers, process table, when the harness made the check fail |
| `s6-cancel-stops-service`, `i7-no-requeue-after-cancel` | After a stop is answered nothing starts, every replica ends within 10 s, and the service is no longer listed | all of the above |
| `s3c-restart-bound` | `restarts` lies within the documented bound | markers, coordinator and worker logs |
| `h3-…`, `h4-no-orphans` | A restart keeps the service and raises the epoch; no replica outlives its killed worker | process table, database copies |
| `s4-fenced-reports` | `not_observable`: 1.7.0 does not log the reports it refuses | – |

What a judge leaves out:

- **s2** leaves out a replica lost to a killed worker, a killed coordinator or a partition, since a loss has no backoff. It
  also leaves out the 1 s retry after a start record that failed to commit: then it judges when the coordinator first
  placed the replica again.
- **s1** does not count a stop that its client was told had failed, that the database does not hold, and that a
  coordinator restart followed. From that restart on the service was never stopped. With several stops, each counts on
  its own.
- **s5** is judged only for the exec check, whose outcome the harness decides, and only for replicas no loss touched.

`test_judges.py` gives every rule a record that keeps it and records that break it.

## A run that missed its moment

A scenario checks that its fault met what it was meant to meet, for example that a stop really was not saved, or that a
start record really failed to commit. If not, the run is `inconclusive`. Its observation then holds **no** results (what
was seen is kept under `volatile.seen`), so no comparison can count it as an agreement, and its CI job fails.

## A bundle

`OUT/<scenario>/run-N/` holds `observation.json` (`chronos-observation/1`), `record.json`, `status`, `events.log`,
`commands.log`, the coordinator's and workers' logs, the marker files, and copies of the state directory without its key
and credentials. Tokens are redacted.
