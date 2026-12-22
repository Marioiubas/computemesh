#!/usr/bin/env python3
"""Checks of the harness's own restart-bound reading, with negative controls. No ComputeMesh process is started.

Run: python3 tests/differential-rc9/test_harness.py"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.dont_write_bytecode = True
import harness as h


def status(restarts, *replicas):
    """replicas: (state, starts, lost dispatches)."""
    states = {str(i): r[0] for i, r in enumerate(replicas)}
    started = {str(i): (r[1], 100 + i) for i, r in enumerate(replicas) if r[1]}
    dispatches = [dict(index=str(i), started=False) for i, r in enumerate(replicas) for _ in range(r[2])]
    dispatches += [dict(index=str(i), started=True) for i, r in enumerate(replicas) for _ in range(r[1])]
    return h.s3c_status(restarts, h.replica_bounds(states, started, dispatches), len(replicas))


class RestartBound(unittest.TestCase):
    def test_the_gap_allows_one_more_per_replica_and_no_more(self):
        self.assertEqual(status(3, ("due", 3, 0)), "pass")
        self.assertEqual(status(4, ("due", 3, 0)), "fail")
        self.assertEqual(status(6, ("due", 3, 0), ("due", 3, 0)), "pass")
        self.assertEqual(status(7, ("due", 3, 0), ("due", 3, 0)), "fail")

    def test_a_running_replica_is_not_ahead(self):
        self.assertEqual(status(2, ("running", 3, 0)), "pass")
        self.assertEqual(status(3, ("running", 3, 0)), "fail")
        self.assertEqual(status(6, ("due", 3, 0), ("running", 3, 0)), "fail")

    def test_earlier_defects_still_fail(self):
        self.assertEqual(status(0, ("running", 2, 0)), "fail", "CM13-04: a start not counted")
        self.assertEqual(status(1, ("running", 1, 0)), "fail", "CM13-05: a dispatch never sent, counted")
        self.assertEqual(status(4, ("running", 1, 0)), "fail", "CM13-06: starts that failed, counted")
        self.assertEqual(status(2, ("due", 0, 0)), "fail", "CM13-06 while the replica still fails")

    def test_a_lost_dispatch_allows_one(self):
        self.assertEqual(status(1, ("running", 1, 1)), "pass")
        self.assertEqual(status(0, ("running", 1, 1)), "pass")
        self.assertEqual(status(2, ("running", 1, 1)), "fail")

    def test_an_unclear_state_is_never_a_verdict(self):
        self.assertEqual(status(2, (None, 3, 0)), "not_observable")
        self.assertEqual(status(None, ("running", 3, 0)), "not_observable")
        self.assertEqual(h.s3c_status(0, [], 1), "not_observable", "a replica the job view did not show")


class Scenarios(unittest.TestCase):
    def test_every_scenario_has_a_listed_chronos_hash(self):
        for name in h.SCENARIOS:
            self.assertRegex(h.scenario_hash(name), r"^[0-9a-f]{64}$", name)


if __name__ == "__main__":
    unittest.main()
