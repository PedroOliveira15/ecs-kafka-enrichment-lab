"""Offline contract checks with synthetic failover evidence."""
import copy
import json
import unittest

from check_failover import unique_fields, verify


def sample(pair=1, assignment=41000, published=44500):
    before = {"worker-a": [0, 1], "worker-b": [2, 3]}
    control = dict(
        pair=pair, mode="control", seed=4217,
        workloadSha256="6c96c51668125d5c73513e486ad57d57a3bd95b00e9547f497485f2ecbb7f182",
        before=before, after=copy.deepcopy(before), inputStart=[1, 0, 0, 0],
        inputEnd=[276, 275, 275, 275], committed=[276, 275, 275, 275], lag=[0] * 4,
        pending=0, dlq=0, unexpected=0, counter=1000,
        output="1" * 1000, receipts="1" * 1000, effects="1" * 1000,
        sentinelAttempts=1, sentinelOffsets=[1], samePayload=True, exitCode=None,
        barrier=None, fresh=None, leaseAtExitMs=None, assignmentMs=None, publishedMs=None,
    )
    crash = copy.deepcopy(control)
    crash.update(
        mode="crash", after={"worker-b": [0, 1, 2, 3]}, exitCode=137,
        output="2" + "1" * 999, sentinelAttempts=2, sentinelOffsets=[1, 2 if published < assignment else 987],
        barrier=dict(worker="worker-a", eventId="fail-0001", attempt=1, partition=0,
                     offset=1, leaseMs=44900, unpublished=True),
        fresh=dict(eventId="fail-0005", partition=0, offset=2),
        leaseAtExitMs=44000, assignmentMs=assignment, publishedMs=published,
    )
    return [control, crash]


class FailoverTest(unittest.TestCase):
    def test_reports_independent_intervals_including_late_assignment(self):
        runs = sample(2, 46000, 44100) + sample(1, 40000, 49000) + sample(3, 41234, 45100)
        summary = verify(dict(schema=1, runs=runs))
        self.assertIn("assignment 41234 / 46000", summary)
        self.assertIn("SQL confirmation 45100 / 49000", summary)

    def test_either_worker_can_publish_the_sentinel(self):
        control, crash = sample()
        crash["barrier"]["worker"] = "worker-b"
        crash["after"] = {"worker-a": [0, 1, 2, 3]}
        crash["fresh"] = dict(eventId="fail-0003", partition=2, offset=0)
        verify(dict(schema=1, runs=[crash, control]), pairs=1)

    def reject(self, changes, index=1, nested=None):
        for field, value in changes:
            with self.subTest(field=field, index=index, nested=nested):
                runs = sample()
                row = runs[index] if nested is None else runs[index][nested]
                row[field] = value
                with self.assertRaises(ValueError):
                    verify(dict(schema=1, runs=runs), pairs=1)

    def test_counts_alone_cannot_hide_a_lost_id_and_duplicate_effect(self):
        for index in (0, 1):
            self.reject([("effects", "02" + "1" * 998), ("receipts", "20" + "1" * 998),
                         ("unexpected", 1), ("counter", 999), ("pending", 1), ("dlq", 1)], index)
        self.reject([("output", "12" + "1" * 998), ("output", "1" * 1000)])
        self.reject([("output", "02" + "1" * 998)], index=0)

    def test_workload_offsets_and_group_membership(self):
        self.reject([("seed", 1), ("workloadSha256", "0" * 64), ("inputStart", [0] * 4),
                     ("inputEnd", [275, 276, 275, 275]), ("committed", [276, 275, 274, 275]),
                     ("lag", [0, 0, 1, 0]), ("before", {"worker-a": [0, 1, 2, 3], "worker-b": []}),
                     ("before", {"worker-a": [0, 1], "worker-b": [1, 3]}),
                     ("after", {"worker-a": [0, 1, 2, 3]}), ("after", {"worker-b": [0, 1, 2]})])
        self.reject([("after", {"worker-b": [0, 1], "worker-a": [2, 3]}), ("exitCode", 137)], index=0)

    def test_matching_runs_must_still_use_the_specified_workload(self):
        runs = sample()
        for run in runs:
            run["workloadSha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "workloadSha256"):
            verify(dict(schema=1, runs=runs), pairs=1)

    def test_barrier_and_republication_witnesses(self):
        self.reject([("barrier", None), ("fresh", None), ("exitCode", 0), ("samePayload", False),
                     ("sentinelAttempts", 1), ("sentinelOffsets", [1]), ("sentinelOffsets", [1, 1]),
                     ("sentinelOffsets", [1, 1002])])
        self.reject([("attempt", 2), ("unpublished", False), ("worker", "unknown"),
                     ("eventId", "warmup"), ("offset", 0), ("partition", 1)], nested="barrier")
        self.reject([("offset", 1), ("partition", 2), ("eventId", "fail-0001")], nested="fresh")

    def test_expired_lease_and_impossible_timings(self):
        self.reject([("leaseMs", 45001), ("leaseMs", 0)], nested="barrier")
        self.reject([("leaseAtExitMs", 0), ("leaseAtExitMs", 44901), ("assignmentMs", -1),
                     ("publishedMs", 43999), ("publishedMs", float("nan")), ("assignmentMs", True)])

    def test_incomplete_repeated_and_malformed_evidence(self):
        with self.assertRaises(ValueError):
            verify(dict(schema=1, runs=sample()))
        with self.assertRaises(ValueError):
            verify(dict(schema=1, runs=sample() + sample()), pairs=2)
        with self.assertRaises(ValueError):
            json.loads('{"schema":1,"schema":1}', object_pairs_hook=unique_fields)
        runs = sample()
        del runs[1]["fresh"]
        with self.assertRaisesRegex(ValueError, "fresh"):
            verify(dict(schema=1, runs=runs), pairs=1)
        self.reject([("mode", "control"), ("pair", 2), ("pair", True), ("pending", False),
                     ("samePayload", 1), ("lag", [False] * 4)])


if __name__ == "__main__":
    unittest.main()
