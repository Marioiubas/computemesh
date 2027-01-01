#!/usr/bin/env python3
"""Judges Chronos's service checks s1, s2, s3, s5, s6, i7 and s3c on one recorded run (Chronos ADR-0065, ADR-0078).

A judge reads a plain record of what the harness saw and nothing else: no process, no clock, no file. So
test_judges.py can hand each one a record that breaks its rule, and a kept bundle can be judged again:

  judges.py BUNDLE/record.json

Every time in a record is integer milliseconds after its t0. The record's fields:

  replicas, max_backoff (s)
  health      {interval, threshold, start_period} in seconds, or null when the scenario has no health check
  samples     [{asked, t, finished, restarts, endpoints, replicas: [{slot, index, status, replica, endpoint}]}]
              from `cmesh job --json`; a poll that failed is {asked, t, error: true}
  lists       [{t, listed, ready, endpoints}] from `cmesh service list --json`
  workers     [{t, connected}] from `cmesh status --json`
  runs        [{index, attempt, pid, start, end, gone, killed}]: the replica processes. `end` is null while alive;
              `gone` is the first sample that found it dead; `killed` is true if the harness killed it
  unspawned   [{index, start}]: attempts that failed before a process existed
  failed_commits  [t]: start records the coordinator logged as not committed
  stops       [{asked, answered, ok, saved}], oldest first: `saved` is the job row's `cancelled` flag, last read before
              the next crash or stop
  outages     [[down, up]]: the coordinator killed and started again
  losses      [[from, to]]: when a replica can end or be placed again for a reason other than its own exit
  worker_killed   a worker holding a replica was killed
  fails       [[index, from, to]]: when the replica's health check was made to fail
  end         when watching ended
"""

import json
import sys

SWEEP = 3750           # the coordinator applies restart waits about every quarter of its 15 s heartbeat timeout
STABLE_RUN = 60_000    # scheduler.rs STABLE_RUN: a run this long resets the backoff streak
EARLY = 300            # sampling margin: a process's end is known to about 100 ms
LATE = 1500            # process start and sampling after a restart is applied
PENDING_MARGIN = 3000


def backoff(streak, max_backoff):
    """services.md: 1 s after a stable run or a first quick exit, doubled each time, at most --max-backoff (ms)."""
    return min(2 ** min(streak, 20), max(max_backoff, 1)) * 1000


def meets(windows, a, b):
    return any(x <= b and a <= y for x, y in windows)


def void_from(rec, stop):
    """When a stop stopped counting: its client was told it failed, the database does not hold it, and the coordinator
    then restarted. From there on the service was never stopped by it."""
    if not stop["ok"] and stop["saved"] is False:
        for _, up in rec["outages"]:
            if up > stop["asked"]:
                return up
    return None


def stopped_at(rec, t):
    """Does a stop count at `t`?"""
    return any(t >= s["asked"] and (void is None or t < void) for s in rec["stops"] for void in [void_from(rec, s)])


def stop_window(rec, stop):
    """From a stop's answer to the end, or to the crash after which it no longer counts."""
    void = void_from(rec, stop)
    until = rec["end"] if void is None else max(d for d, up in rec["outages"] if up <= void)
    return stop["answered"], until


def by_index(rec):
    out = {}
    for r in sorted(rec["runs"], key=lambda r: (r["start"], r["attempt"])):
        out.setdefault(r["index"], []).append(r)
    return out


def good_samples(rec):
    return [s for s in rec["samples"] if not s.get("error")]


def verdict(bad):
    return "fail" if bad else "pass"


def s1(rec):
    """No replica ever ends succeeded or failed, none is cancelled while its service is not stopped, and none waits
    `pending` longer than its restart backoff, one sweep and a margin while a worker is connected."""
    bad, since = [], {}
    connected = sorted((w["t"], w["connected"]) for w in rec["workers"])
    ends = {i: [r["end"] for r in l if r["end"] is not None] for i, l in by_index(rec).items()}
    for u in rec["unspawned"]:
        ends.setdefault(u["index"], []).append(u["start"])
    for s in rec["samples"]:
        if s.get("error"):
            since.clear()  # the coordinator is down: nothing is known about how long a replica waits
            continue
        t = s["t"]
        now = [n for at, n in connected if at <= t]
        for r in s["replicas"]:
            who = f"{t} ms: replica {r['index']} is {r['status']}"
            if r["status"] in ("succeeded", "failed"):
                bad.append(who)
            if r["status"] == "cancelled" and not stopped_at(rec, t):
                bad.append(who + (", but its stop was never saved" if rec["stops"] else ", but nobody stopped it"))
            if r["status"] != "pending" or stopped_at(rec, t) or not now or now[-1] == 0:
                since.pop(r["index"], None)
                continue
            past = [e for e in ends.get(r["index"], []) if e <= t]
            ended = len(past)
            # A start that fails within milliseconds is never sampled as `running`; the next wait begins at its end.
            first = since[r["index"]] = max([since.get(r["index"], t), *past])
            limit = backoff(max(ended - 1, 0), rec["max_backoff"]) + SWEEP + PENDING_MARGIN
            if t - first > limit:
                bad.append(f"{who} for {t - first} ms, longer than {limit} ms")
    exercised = (any(r["end"] is not None for r in rec["runs"]) or any(len(l) > 1 for l in by_index(rec).values())
                 or rec["outages"] or rec["worker_killed"] or rec["failed_commits"] or rec["unspawned"])
    if not good_samples(rec) or not exercised:
        return "not_exercised", bad
    return verdict(bad), bad


def s2(rec):
    """A replica that exits runs again no sooner than its backoff and no later than that plus one sweep. A lost
    replica (worker or coordinator killed, partition) has no backoff and is left out. When the next start's record
    failed to commit, the start is late by that failure and its 1 s retry, which is no backoff: then the time the
    coordinator first placed the replica again is judged instead."""
    bad, judged = [], 0
    runs = by_index(rec)
    for u in rec["unspawned"]:
        runs.setdefault(u["index"], []).append(dict(index=u["index"], start=u["start"], end=u["start"], gone=u["start"]))
    for index, attempts in runs.items():
        attempts.sort(key=lambda r: r["start"])
        streak = 0  # None once a loss has made it unknown
        for a, b in zip(attempts, attempts[1:]):
            if a["end"] is None:
                continue
            if meets(rec["losses"], a["start"], b["start"]):
                streak = None
                continue
            if a["end"] - a["start"] >= STABLE_RUN:
                streak = 1
            elif streak is not None:
                streak += 1
            if streak is None:
                continue
            again, extra = b["start"], 0
            if any(a["end"] <= f <= b["start"] for f in rec["failed_commits"]):
                seen = [(s["t"], r["status"]) for s in good_samples(rec) if s["asked"] > a["gone"]
                        for r in s["replicas"] if r["index"] == index]
                waited = [t for t, status in seen if status == "pending"]
                placed = [t for t, status in seen if status == "running" and waited and t > waited[0]]
                if not placed:
                    continue
                again, extra = placed[0], 500
            wait, gap = backoff(streak - 1, rec["max_backoff"]), again - a["end"]
            judged += 1
            if gap + EARLY < wait:
                bad.append(f"replica {index} ran again {gap} ms after exit {streak}, before its backoff of {wait} ms")
            if gap > wait + SWEEP + LATE + extra:
                bad.append(f"replica {index} ran again {gap} ms after exit {streak}, long after its backoff of {wait} ms")
    return ("not_exercised" if not judged else verdict(bad)), bad


def s3(rec):
    """In every sample the endpoints are exactly those of the running replicas in state `ready`, and `service list`
    counts as many ready replicas as it lists endpoints."""
    bad = []
    for s in good_samples(rec):
        ready = sorted(r["endpoint"] for r in s["replicas"]
                       if r["status"] == "running" and r["replica"] == "ready" and r["endpoint"])
        if sorted(s["endpoints"]) != ready:
            bad.append(f"{s['t']} ms: endpoints {sorted(s['endpoints'])}, but the ready replicas' are {ready}")
    for l in rec["lists"]:
        if l["listed"] and l["ready"] != len(l["endpoints"]):
            bad.append(f"{l['t']} ms: service list says {l['ready']} ready with endpoints {l['endpoints']}")
    return ("not_exercised" if not good_samples(rec) else verdict(bad)), bad


def s5(rec):
    """A replica no loss touched ends only while its check fails, not before `threshold` failures can have counted and
    soon after they have, and is shown `unhealthy` only while its check fails or just after. Returns (status, reasons,
    health kills or None when a loss makes the count unclear)."""
    h = rec["health"]
    if h is None:
        return "not_observable", [], None
    interval, grace = h["interval"] * 1000, h["start_period"] * 1000
    bad, judged, kills, unclear = [], 0, 0, False
    for index, runs in by_index(rec).items():
        fails = [(a, b) for i, a, b in rec["fails"] if i == index]
        for r in runs:
            # A run the stop ended is judged up to the stop.
            stop = None if r["end"] is None else next((s["asked"] for s in rec["stops"]
                                                       if r["start"] <= s["asked"] <= (r["gone"] or s["asked"])), None)
            end = None if stop is not None else r["end"]
            until = stop if stop is not None else rec["end"] if r["end"] is None else r["end"]
            if meets(rec["losses"], r["start"], until):
                unclear = unclear or end is not None
                continue
            if r["killed"]:
                continue
            judged += 1
            who = f"replica {index} (pid {r['pid']})"
            if end is not None:
                during = [a for a, b in fails if a <= end <= b + 1500]
                if not during:
                    bad.append(f"{who} ended at {end} ms while its check passed")
                else:
                    kills += 1
                    if end + 600 < max(during[0], r["start"] + grace) + interval * (h["threshold"] - 1):
                        bad.append(f"{who} was killed at {end} ms, before {h['threshold']} failures could count")
            for a, b in fails:
                due = max(a, r["start"] + grace) + interval * h["threshold"] + 2500
                if r["start"] < b and due < min(b, until):
                    bad.append(f"{who} still ran at {min(b, until)} ms, though its check failed from {a} ms")
    for s in good_samples(rec):
        for r in s["replicas"]:
            if r["replica"] == "unhealthy" and r["status"] == "running" and not meets(rec["losses"], s["t"], s["t"]) \
                    and not any(i == r["index"] and a <= s["t"] and s["asked"] <= b + 2000 for i, a, b in rec["fails"]):
                bad.append(f"{s['t']} ms: replica {r['index']} is unhealthy while its check passed")
    return ("not_exercised" if not judged else verdict(bad)), bad, None if unclear else kills


def s6(rec):
    """After a stop is answered no replica starts, every one ends within 10 s, no endpoint is listed, the service
    leaves `service list` within 5 s, and every replica ends cancelled."""
    bad, seen = [], False
    for stop in rec["stops"]:
        answered, until = stop_window(rec, stop)
        for r in rec["runs"]:
            if answered < r["start"] < until:
                bad.append(f"replica {r['index']} (pid {r['pid']}) started at {r['start']} ms, after the stop")
            elif r["start"] <= answered and answered + 10_000 < (until if r["end"] is None else min(r["end"], until)):
                bad.append(f"replica {r['index']} (pid {r['pid']}) still ran 10 s after the stop")
        after = [s for s in good_samples(rec) if answered < s["asked"] and s["t"] <= until]
        for s in after:
            if s["endpoints"]:
                bad.append(f"{s['t']} ms: endpoints {s['endpoints']} after the stop")
        for l in rec["lists"]:
            if l["listed"] and answered + 5000 < l["t"] <= until:
                bad.append(f"{l['t']} ms: the stopped service is still listed")
        if after:
            seen = True
            if not after[-1]["finished"] or any(r["status"] != "cancelled" for r in after[-1]["replicas"]):
                bad.append(f"at {after[-1]['t']} ms the stopped service's replicas had not all ended cancelled")
    return ("not_exercised" if not seen else verdict(bad)), bad


def i7(rec):
    """No replica process starts after a stop was answered, while that stop counts."""
    if not rec["stops"]:
        return "not_exercised", []
    bad = [f"replica {r['index']} started at {r['start']} ms" for stop in rec["stops"] for r in rec["runs"]
           for answered, until in [stop_window(rec, stop)] if answered < r["start"] < until]
    return verdict(bad), bad


def replica_bounds(states, started, dispatches):
    """ComputeMesh's bound (docs/failure-semantics.md) for each replica: `restarts` is at least its starts less one, and at
    most that plus k, or one more while a restart is due but not started. Starts are the replica processes' own
    markers, k its logged Assigns no worker started, and the state comes from the process table and the job view:
    `running`, `due`, `held` (dispatched, its start record not yet committed, never started) or None (unclear)."""
    out = []
    for index, state in sorted(states.items()):
        n = started.get(index, 0)
        k = sum(1 for d in dispatches if d["index"] == index and not d["started"])
        least = max(n - 1, 0)
        most = None if state is None else (n if state == "due" else least) + k
        out.append(dict(index=index, state=state, starts=n, k=k, least=least, most=most))
    return out


def s3c(restarts, bounds, replicas):
    """Is the service's `restarts` within the sum of its replicas' bounds? Not observable if a replica's state is
    unclear or a number is missing."""
    if restarts is None or len(bounds) != replicas or any(b["most"] is None for b in bounds):
        return "not_observable"
    return "pass" if sum(b["least"] for b in bounds) <= restarts <= sum(b["most"] for b in bounds) else "fail"


def judge(rec):
    """({property: status}, {property: reasons}, health kills or None)."""
    status, why = {}, {}
    status["s5-health-kills"], why["s5-health-kills"], kills = s5(rec)
    for name, f in (("s1-replicas-stay-up", s1), ("s2-restart-backoff", s2), ("s3-endpoints-ready", s3),
                    ("s6-cancel-stops-service", s6), ("i7-no-requeue-after-cancel", i7)):
        status[name], why[name] = f(rec)
    # 1.7.0 logs the health reports it accepts, not the ones it refuses.
    status["s4-fenced-reports"] = "not_observable"
    return status, {k: v[:20] for k, v in why.items() if v}, kills


if __name__ == "__main__":
    print(json.dumps(judge(json.load(open(sys.argv[1]))), indent=1))
