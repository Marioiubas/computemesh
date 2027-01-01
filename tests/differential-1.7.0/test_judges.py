#!/usr/bin/env python3
"""Tests of the judges and of the harness's own tables. No ComputeMesh process is started.

Every rule has a record that keeps it and records that break it: a judge that cannot fail proves nothing.

Run: python3 tests/differential-1.7.0/test_judges.py"""

import copy
import os
import re
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness as h
import judges as j

END = 60_000


def run(start, end=None, index=0, pid=None, **extra):
    return dict(dict(index=index, attempt=start, pid=pid or 1000 + start, start=start, end=end,
                     gone=None if end is None else end + 50, killed=False), **extra)


def record(runs, replicas=1, **extra):
    """A record in which the client's view follows the replica processes exactly: `ready` with an endpoint while a
    process lives, `pending` without one, and `cancelled` once a stop was answered. A test then spoils one thing."""
    rec = dict(replicas=replicas, max_backoff=300, health=None, samples=[], lists=[],
               workers=[dict(t=0, connected=2)], runs=runs, unspawned=[], failed_commits=[], stops=[], outages=[],
               losses=[], worker_killed=False, fails=[], end=END)
    rec.update(extra)
    for t in range(500, END + 1, 250):
        if any(a <= t < b for a, b in rec["outages"]):
            rec["samples"].append(dict(asked=t - 20, t=t, error=True))
            continue
        stopped = any(s["ok"] and t > s["answered"] for s in rec["stops"])
        view = []
        for i in range(replicas):
            up = any(r["index"] == i and r["start"] <= t and (r["end"] is None or t < r["end"]) for r in runs)
            status = "cancelled" if stopped else "running" if up else "pending"
            view.append(dict(slot=i, index=i, status=status, replica="ready" if status == "running" else None,
                             endpoint=f"127.0.0.1:{9000 + i}" if status == "running" else None))
        ends = [r["endpoint"] for r in view if r["endpoint"]]
        rec["samples"].append(dict(asked=t - 20, t=t, finished=bool(stopped), restarts=0, endpoints=ends, replicas=view))
        if t % 1000 == 0:
            rec["lists"].append(dict(t=t, listed=not stopped, ready=0 if stopped else len(ends),
                                     endpoints=[] if stopped else ends))
    return rec


def at(rec, t):
    return next(s for s in rec["samples"] if s["t"] == t)


def spoil(rec, frm, to, **fields):
    for s in rec["samples"]:
        if frm <= s["t"] <= to and not s.get("error"):
            s["replicas"][0].update(fields)


def crashed(gap=1000, **extra):
    return record([run(1000, 25_000, killed=True), run(25_000 + gap)], **extra)


STOP = dict(asked=25_000, answered=25_100, ok=True, saved=True)


class S1(unittest.TestCase):
    def test_a_restarted_replica_is_exercised_and_passes(self):
        self.assertEqual(j.s1(crashed())[0], "pass")

    def test_without_an_end_a_loss_or_a_restart_it_is_not_exercised(self):
        self.assertEqual(j.s1(record([run(1000)]))[0], "not_exercised")

    def test_an_ended_replica_fails(self):
        for status in ("succeeded", "failed", "cancelled"):
            rec = crashed()
            spoil(rec, 40_000, 40_000, status=status)
            self.assertEqual(j.s1(rec)[0], "fail", status)

    def test_a_replica_left_waiting_fails(self):
        self.assertEqual(j.s1(crashed(gap=7_500))[0], "pass", "1 s of backoff, one sweep and the margin")
        self.assertEqual(j.s1(crashed(gap=9_000))[0], "fail")
        self.assertEqual(j.s1(record([run(1000, 25_000)]))[0], "fail", "never started again")

    def test_a_failed_start_ends_one_wait_and_begins_the_next(self):
        def rec(*attempts):
            r = record([run(26_000)], unspawned=[dict(index=0, start=t) for t in attempts])
            r["samples"] = [s for s in r["samples"] if s["t"] >= 1000]
            return r
        self.assertEqual(j.s1(rec(1000, 4000, 8000, 14_000, 19_500))[0], "pass", "no wait is longer than its own limit")
        self.assertEqual(j.s1(rec(1000, 4000))[0], "fail", "22 s after the second failed start")

    def test_waiting_with_no_worker_connected_is_no_failure(self):
        rec = crashed(gap=20_000)
        rec["workers"] += [dict(t=25_000, connected=0), dict(t=44_000, connected=1)]
        self.assertEqual(j.s1(rec)[0], "pass")

    def test_a_saved_stop_may_cancel(self):
        self.assertEqual(j.s1(record([run(1000, 25_200)], stops=[STOP]))[0], "pass")

    def test_a_stop_that_was_never_saved_does_not_count_after_the_restart(self):
        def rec(after, saved=False):
            r = record([run(1000, 25_200), run(36_000)], stops=[dict(asked=25_000, answered=35_000, ok=False, saved=saved)],
                       outages=[[34_000, 35_500]], losses=[[34_000, END]])
            spoil(r, 25_250, 33_900, status="cancelled", replica=None, endpoint=None)
            spoil(r, 35_500, END, status=after)
            return r
        self.assertEqual(j.s1(rec("cancelled"))[0], "fail")
        self.assertIn("never saved", j.s1(rec("cancelled"))[1][0])
        self.assertEqual(j.s1(rec("running"))[0], "pass")
        self.assertEqual(j.s1(rec("cancelled", saved=True))[0], "pass", "a stop that was saved after all stays")
        never = rec("pending")
        never["runs"].pop()
        spoil(never, 35_500, END, replica=None, endpoint=None)
        self.assertEqual(j.s1(never)[0], "fail", "a replica that the restart gives back must be placed again")

    def test_a_repeated_stop_that_was_saved_counts_after_the_restart(self):
        def rec(*stops):
            r = record([run(1000, 25_200)], stops=list(stops), outages=[[34_000, 35_500]], losses=[[34_000, END]])
            for a, b in ((25_250, 33_900), (35_500, END)):
                spoil(r, a, b, status="cancelled", replica=None, endpoint=None)
            return r
        lost = dict(asked=25_000, answered=30_000, ok=False, saved=False)
        self.assertEqual(j.s1(rec(lost, dict(asked=31_000, answered=31_100, ok=True, saved=True)))[0], "pass")
        self.assertEqual(j.s1(rec(lost, dict(lost, asked=31_000, answered=33_000)))[0], "fail", "both were lost")


class S2(unittest.TestCase):
    def test_the_backoff_doubles(self):
        runs = [run(1000, 2000), run(3000, 4000), run(6000, 7000), run(11_000)]
        self.assertEqual(j.s2(record(runs))[0], "pass")

    def test_too_soon_fails(self):
        runs = [run(1000, 2000), run(3000, 4000), run(5000)]
        self.assertEqual(j.s2(record(runs))[0], "fail", "the second exit waits 2 s")

    def test_too_late_fails(self):
        self.assertEqual(j.s2(crashed(gap=6200))[0], "pass")
        self.assertEqual(j.s2(crashed(gap=6300))[0], "fail")

    def test_the_cap_holds(self):
        runs = [run(1000, 2000), run(3000, 4000), run(6000, 7000), run(9000)]
        self.assertEqual(j.s2(record(runs, max_backoff=2))[0], "pass")
        self.assertEqual(j.s2(record(runs, max_backoff=4))[0], "fail")

    def test_a_stable_run_resets_the_streak(self):
        self.assertEqual(j.s2(record([run(0, 1000), run(2000, 62_000), run(63_000)], end=70_000))[0], "pass")
        self.assertEqual(j.s2(record([run(0, 1000), run(2000, 61_000), run(62_000)], end=70_000))[0], "fail")

    def test_a_loss_is_not_judged(self):
        self.assertEqual(j.s2(crashed(gap=20_000, losses=[[24_900, 45_000]]))[0], "not_exercised")

    def test_a_failed_commit_judges_the_first_placement(self):
        def rec(placed):
            r = crashed(gap=12_500, failed_commits=[36_400])
            spoil(r, placed, 36_250, status="running", replica="starting")
            return r
        self.assertEqual(j.s2(rec(26_250))[0], "pass", "placed after 1 s; the commit failed 10 s later")
        self.assertEqual(j.s2(rec(33_000))[0], "fail", "placed long after its backoff")
        self.assertEqual(j.s2(crashed(gap=12_500))[0], "fail", "without the failure the start is just late")


class S3(unittest.TestCase):
    def test_the_right_endpoints_pass(self):
        self.assertEqual(j.s3(crashed())[0], "pass")

    def test_a_missing_or_extra_endpoint_fails(self):
        rec = crashed()
        at(rec, 10_000)["endpoints"] = []
        self.assertEqual(j.s3(rec)[0], "fail")
        rec = crashed()
        at(rec, 25_500)["endpoints"] = ["127.0.0.1:9000"]
        self.assertEqual(j.s3(rec)[0], "fail", "the endpoint of a replica that is down")
        rec = crashed()
        spoil(rec, 10_000, 10_000, replica="unhealthy")
        self.assertEqual(j.s3(rec)[0], "fail", "the endpoint of an unhealthy replica")

    def test_a_wrong_ready_count_fails(self):
        rec = crashed()
        rec["lists"][5]["ready"] = 0
        self.assertEqual(j.s3(rec)[0], "fail")

    def test_no_view_is_no_verdict(self):
        self.assertEqual(j.s3(dict(crashed(), samples=[]))[0], "not_exercised")


class S5(unittest.TestCase):
    def rec(self, end, fails=((25_000, 40_000),), **extra):
        runs = [run(1000, end)] + ([run(end + 1000)] if end else [])
        return record(runs, health=h.HEALTH, fails=[[0, a, b] for a, b in fails], **extra)

    def test_a_kill_after_three_failures_passes_and_is_counted(self):
        # The next start fails its check too, from 2 s after it on, so it is killed as well.
        rec = record([run(1000, 27_500), run(28_500, 33_000), run(36_000)], health=h.HEALTH, fails=[[0, 25_000, 35_000]])
        self.assertEqual(j.s5(rec), ("pass", [], 2))

    def test_a_kill_too_soon_fails(self):
        self.assertEqual(j.s5(self.rec(26_000, [(25_000, 26_500)]))[0], "fail")

    def test_failures_in_the_start_period_do_not_count(self):
        def rec(second):
            return record([run(1000, 27_500), run(28_500, second), run(second + 2000)], health=h.HEALTH,
                          fails=[[0, 25_000, second + 100]])
        self.assertEqual(j.s5(rec(30_500))[0], "fail", "killed inside its start period")
        self.assertEqual(j.s5(rec(32_500))[0], "pass")

    def test_an_end_while_healthy_fails(self):
        self.assertEqual(j.s5(self.rec(20_000, []))[0], "fail")

    def test_a_replica_never_killed_fails(self):
        self.assertEqual(j.s5(self.rec(None))[0], "fail")
        self.assertEqual(j.s5(self.rec(None, []))[0], "pass")

    def test_unhealthy_while_its_check_passes_fails(self):
        rec = self.rec(None, [])
        spoil(rec, 10_000, 10_000, replica="unhealthy", endpoint=None)
        self.assertEqual(j.s5(rec)[0], "fail")

    def test_the_harness_kill_and_a_loss_are_not_health_kills(self):
        rec = record([run(1000, 20_000, killed=True), run(21_000)], health=h.HEALTH)
        self.assertEqual(j.s5(rec), ("pass", [], 0))
        rec = record([run(1000, 20_000), run(21_000)], health=h.HEALTH, losses=[[19_000, 22_000]])
        self.assertEqual(j.s5(rec)[0], "not_exercised")
        self.assertIsNone(j.s5(rec)[2])

    def test_a_run_that_a_stop_ended_is_judged_up_to_it(self):
        stops = [dict(asked=25_000, answered=30_000, ok=False, saved=False), dict(STOP, asked=50_000, answered=50_100)]
        runs = [run(1000, 25_200), run(37_000, 50_200)]
        rec = record(runs, health=h.HEALTH, stops=stops, outages=[[34_000, 35_500]], losses=[[34_000, 36_000]])
        self.assertEqual(j.s5(rec), ("pass", [], 0))
        runs[1]["end"], runs[1]["gone"] = 45_000, 45_050
        self.assertEqual(j.s5(rec)[0], "fail", "it ended before the second stop, and the first no longer counts")

    def test_without_a_health_check_nothing_is_observed(self):
        self.assertEqual(j.s5(crashed())[0], "not_observable")


class S6(unittest.TestCase):
    def rec(self, *runs, **extra):
        return record(list(runs) or [run(1000, 25_200)], stops=[copy.deepcopy(STOP)], **extra)

    def test_a_clean_stop_passes(self):
        self.assertEqual(j.s6(self.rec())[0], "pass")
        self.assertEqual(j.i7(self.rec())[0], "pass")

    def test_without_a_stop_it_is_not_exercised(self):
        self.assertEqual(j.s6(crashed())[0], "not_exercised")
        self.assertEqual(j.i7(crashed())[0], "not_exercised")

    def test_a_start_after_the_stop_fails(self):
        rec = self.rec(run(1000, 25_200), run(30_000, 30_500))
        self.assertEqual(j.s6(rec)[0], "fail")
        self.assertEqual(j.i7(rec)[0], "fail")

    def test_a_replica_that_keeps_running_fails(self):
        self.assertEqual(j.s6(self.rec(run(1000, 35_000)))[0], "pass")
        self.assertEqual(j.s6(self.rec(run(1000, 35_200)))[0], "fail")
        self.assertEqual(j.s6(self.rec(run(1000)))[0], "fail")

    def test_an_endpoint_or_a_listing_after_the_stop_fails(self):
        rec = self.rec()
        at(rec, 40_000)["endpoints"] = ["127.0.0.1:9000"]
        self.assertEqual(j.s6(rec)[0], "fail")
        rec = self.rec()
        next(l for l in rec["lists"] if l["t"] == 40_000)["listed"] = True
        self.assertEqual(j.s6(rec)[0], "fail")

    def test_a_replica_not_cancelled_at_the_end_fails(self):
        rec = self.rec()
        spoil(rec, END, END, status="pending")
        self.assertEqual(j.s6(rec)[0], "fail")

    def test_an_unsaved_stop_is_judged_until_the_crash(self):
        rec = record([run(1000, 25_200), run(50_000)], stops=[dict(asked=25_000, answered=35_000, ok=False, saved=False)],
                     outages=[[45_000, 48_000]], losses=[[45_000, END]])
        spoil(rec, 25_250, 44_900, status="cancelled", replica=None, endpoint=None)
        for s in rec["samples"]:
            if 25_250 <= s["t"] < 45_000:
                s["finished"] = True
        for l in rec["lists"]:
            l["listed"] = l["t"] < 25_000
        self.assertEqual(j.s6(rec)[0], "pass", "a start after the crash is no start after the stop")
        rec["runs"].append(run(40_000, 40_500))
        self.assertEqual(j.s6(rec)[0], "fail")

    def test_each_of_two_stops_is_judged(self):
        def rec(*more):
            r = record([run(1000, 25_200), run(37_000, 45_200), *more], outages=[[34_000, 35_500]],
                       losses=[[34_000, 40_000]], stops=[dict(asked=25_000, answered=30_000, ok=False, saved=False),
                                                         dict(asked=45_000, answered=45_100, ok=True, saved=True)])
            for s in r["samples"]:
                if 25_250 <= s["t"] < 34_000:
                    s["finished"] = True
            spoil(r, 25_250, 33_900, status="cancelled", replica=None, endpoint=None)
            for l in r["lists"]:
                l["listed"] = l["t"] < 25_000 or 36_000 < l["t"] < 45_000
            return r
        for judge in (j.s6, j.i7):
            self.assertEqual(judge(rec())[0], "pass", "the start at 37 s came after a stop that no longer counts")
            self.assertEqual(judge(rec(run(32_000, 32_500)))[0], "fail", "a start after the first stop")
            self.assertEqual(judge(rec(run(50_000, 50_500)))[0], "fail", "a start after the second stop")


class RestartBound(unittest.TestCase):
    """replicas: (state, starts, dispatches no worker started)."""

    def status(self, restarts, *replicas):
        states = {str(i): r[0] for i, r in enumerate(replicas)}
        started = {str(i): r[1] for i, r in enumerate(replicas)}
        dispatches = [dict(index=str(i), started=False) for i, r in enumerate(replicas) for _ in range(r[2])]
        return j.s3c(restarts, j.replica_bounds(states, started, dispatches), len(replicas))

    def test_waiting_allows_one_more_per_replica_and_no_more(self):
        self.assertEqual(self.status(3, ("due", 3, 0)), "pass")
        self.assertEqual(self.status(4, ("due", 3, 0)), "fail")
        self.assertEqual(self.status(6, ("due", 3, 0), ("due", 3, 0)), "pass")
        self.assertEqual(self.status(7, ("due", 3, 0), ("due", 3, 0)), "fail")

    def test_a_running_replica_is_not_ahead(self):
        self.assertEqual(self.status(2, ("running", 3, 0)), "pass")
        self.assertEqual(self.status(3, ("running", 3, 0)), "fail")
        self.assertEqual(self.status(0, ("running", 2, 0)), "fail", "CM13-04: a start not counted")
        self.assertEqual(self.status(4, ("running", 1, 0)), "fail", "CM13-06: starts that failed, counted")

    def test_a_replica_that_was_never_started_has_no_restart(self):
        self.assertEqual(self.status(0, ("held", 0, 0)), "pass")
        self.assertEqual(self.status(1, ("held", 0, 0)), "fail")

    def test_a_lost_dispatch_allows_one(self):
        self.assertEqual(self.status(1, ("running", 1, 1)), "pass")
        self.assertEqual(self.status(2, ("running", 1, 1)), "fail")

    def test_an_unclear_state_is_never_a_verdict(self):
        self.assertEqual(self.status(2, (None, 3, 0)), "not_observable")
        self.assertEqual(self.status(None, ("running", 3, 0)), "not_observable")
        self.assertEqual(j.s3c(0, [], 1), "not_observable", "a replica the job view did not show")


class Harness(unittest.TestCase):
    def test_every_chronos_scenario_is_here_and_in_the_workflow(self):
        with open(h.SCENARIO_HASHES) as f:
            listed = {l.split()[1] for l in f if not l.startswith("#")}
        self.assertEqual(listed, {s["file"] for s in h.SCENARIOS.values()})
        self.assertEqual(len(listed), 31)
        for name in h.SCENARIOS:
            self.assertRegex(h.scenario_hash(name), r"^[0-9a-f]{64}$", name)
        with open(os.path.join(h.HERE, "../../.github/workflows/differential-1.7.0.yml")) as f:
            flow = f.read()
        self.assertEqual(sorted(re.findall(r"^          - ([a-z0-9-]+)$", flow, re.M)), sorted(h.SCENARIOS))

    def test_only_integers_reach_an_observation(self):
        self.assertEqual(h.integers_only({1: [True, None, "a", 2]}), {"1": [True, None, "a", 2]})
        with self.assertRaises(ValueError):
            h.integers_only({"a": [1.5]})

    def test_a_missed_moment_is_inconclusive_and_hands_over_no_result(self):
        class Quiet:
            def log(self, _):
                pass
        x = object.__new__(h.Service)
        x.run, x.inconclusive = Quiet(), []
        x.missed("the stop was saved")
        self.assertEqual(x.inconclusive, ["the stop was saved"])
        facts = dict(inconclusive=x.inconclusive, outcome="1:C", properties={"s1": "pass"}, measurements={"n": 1},
                     volatile={})
        self.assertEqual(h.settle_status(facts), "inconclusive")
        self.assertEqual((facts["outcome"], facts["properties"], facts["measurements"]), (None, {}, {}))
        self.assertEqual(facts["volatile"]["seen"]["properties"], {"s1": "pass"})
        self.assertEqual(h.settle_status(dict(facts, inconclusive=[])), "success")


if __name__ == "__main__":
    unittest.main()
