import copy
from pathlib import Path
import unittest

from check_partitions import inspect, read_evidence, verify_live
from partition_scrapes import (HEALTH, OFFSETS, READY, SOURCE, STALL, Waiting, aligned, detect, exact, history, live, parse)


def record(name, readings, **labels):
    return {"metric": {"__name__": name, **labels},
            "values": [[100 + i * 5, str(n)] for i, n in enumerate(readings)]}


def source():
    base = [record(HEALTH[0], [1]*3, **SOURCE), record(HEALTH[1], [1]*3, **SOURCE),
            record(HEALTH[2], [100, 105, 110], **SOURCE)]
    for p in range(4):
        advancing = p in (1, 2)
        for k, values in zip(OFFSETS, ([10, 15, 20], [10, 15, 20] if advancing else [10]*3,
                                        [0]*3 if advancing else [0, 5, 10])):
            base.append(record(k, values, partition=str(p), **SOURCE))
    base.append(record(READY, [0, 0, 1]))
    for p in (0, 3):
        alert = record("ALERTS", [1], partition=str(p), alertname=STALL, severity="warning",
                       alertstate="firing", **SOURCE)
        alert["values"] = [[110, "1"]]
        base.append(alert)
    return base


class CaptureTests(unittest.TestCase):
    def test_three_real_scrapes_and_two_alerts(self):
        matrix = source()
        data, ticks = parse(matrix)
        self.assertEqual(ticks[-1], [110000, 1, [0, 3], False])
        self.assertEqual(detect([aligned(data, ms) for ms in sorted(data)]), [0, 3])
        result = live(matrix, 111)
        self.assertEqual(set(result), {"version", "windows"})
        self.assertEqual(result["version"], 2)
        self.assertEqual(result["windows"][0]["samples"][-1],
                         {"at": 110, "up": True, "end": [20]*4, "committed": [10, 20, 20, 10]})
        self.assertNotIn("instance", str(result))
        self.assertNotIn("alertname", str(result))

    def test_wait_for_a_firing_tick_matching_the_current_window(self):
        with self.assertRaises(Waiting):
            live(source()[:-1], 111)

    def test_refuse_repeated_series_and_unexpected_labels(self):
        matrix = source()
        with self.assertRaises(ValueError):
            parse(matrix + [matrix[1]])
        for key, value in [("partition", "4"), ("instance", "other"), ("device", "example")]:
            extra = copy.deepcopy(matrix)
            extra[3]["metric"][key] = value
            with self.assertRaises(ValueError):
                parse(extra)

    def test_partial_offset_or_stale_evaluation_never_reuses_values(self):
        matrix = source()
        with self.assertRaises(Waiting):
            live(matrix, 115)
        matrix[4]["values"].pop()
        with self.assertRaises(Waiting):
            live(matrix, 111)

    def test_bad_health_lag_or_unaligned_timestamps_are_rejected(self):
        for series, value, error in [(0, "0", Waiting), (1, "0", Waiting),
                                     (2, "99", ValueError), (5, "2", ValueError)]:
            matrix = source()
            matrix[series]["values"][-1][1] = value
            with self.assertRaises(error):
                live(matrix, 111)
        shifted = source()
        shifted[4]["values"][-1][0] += 1
        with self.assertRaises(Waiting):
            live(shifted, 111)

    def test_a_drained_queue_before_the_last_offer_is_not_a_final_scrape(self):
        matrix = source()[:-2]
        for item in matrix:
            name = item["metric"]["__name__"]
            if name == OFFSETS[1]:
                item["values"][-1][1] = "20"
            if name == OFFSETS[2]:
                item["values"][-1][1] = "0"
        with self.assertRaises(Waiting):
            history(matrix, 21000, 111, [20]*4)
        with self.assertRaises(Waiting):
            history(matrix, 20000, 111, [21]*4)
        self.assertEqual(len(history(matrix, 20000, 111, [20]*4)["scrapes"]), 3)

    def test_sensitive_bounds_and_numeric_formats(self):
        self.assertEqual(exact("1.5e3"), 1500)
        for value in ["-1", "1.1", "1.0000000000000000001", "NaN", "Inf", str(2**53)]:
            with self.assertRaises(ValueError):
                exact(value)


class PolicyTests(unittest.TestCase):
    def setUp(self):
        raw, _ = parse(source())
        self.rows = [aligned(raw, ms) for ms in sorted(raw)]

    def test_boundary_ten_and_only_one_slow_lane(self):
        self.rows[-1][2][3] = 19
        self.assertEqual(detect(self.rows), [0])

    def test_idle_or_resuming_commits_are_not_a_stall(self):
        self.rows[1][2][0] = 10
        self.rows[-1][3][3] = 11
        self.assertEqual(detect(self.rows), [])

    def test_commit_progress_despite_large_lag(self):
        for i, row in enumerate(self.rows):
            row[2] = [1000 + 200*i]*4
            row[3] = [10 + i]*4
        self.assertEqual(detect(self.rows), [])

    def test_unknown_regressing_and_inconsistent_partition_invalidate_whole_window(self):
        for value in (None, -1, 0, 21, True, 2**53):
            bad = copy.deepcopy(self.rows)
            bad[-1][3][2] = value
            with self.assertRaises(ValueError):
                detect(bad)
        self.rows[-1][1] += 2
        with self.assertRaises(ValueError):
            detect(self.rows)


class HistoricalCalibrationTests(unittest.TestCase):
    """Check the initial hypothesis separately from the fresh Prometheus trials."""

    def test_four_recorded_crashes_and_four_matched_controls(self):
        from check_continuous import read_evidence
        folder = Path(__file__).resolve().parents[1] / "docs/continuous"
        delays = []
        for path in (folder / "results.json", folder / "reproduction.json"):
            for run in read_evidence(path)["runs"]:
                crashed = run["mode"] == "crash"
                owners = sorted(run["before"][run["barrier"]["worker"]]) if crashed else []
                for phase in range(10):
                    first = {}
                    series = [[t, t // 1_000_000, end, committed]
                              for t, end, committed in run["samples"][phase::10]]
                    for i in range(2, len(series)):
                        for p in detect(series[i-2:i+1]):
                            first.setdefault(p, series[i][0])
                    self.assertEqual(sorted(first), owners)
                    if crashed:
                        self.assertLess(max(first.values()), run["takeoverUs"])
                        delays.append(max(first.values()) - run["exitUs"])
        # Ten correlated phase offsets per crash, not forty independent failures.
        self.assertEqual(len(delays), 40)
        self.assertEqual((min(delays), max(delays)), (9_170_618, 14_084_836))


class PublishedTraceTests(unittest.TestCase):
    """An isolated corrupt sample or late warning must invalidate the evidence."""
    base = Path(__file__).resolve().parents[1] / "docs/partitions"

    @classmethod
    def setUpClass(cls):
        cls.data = read_evidence(cls.base / "results.json")

    def run_for(self, mode):
        return copy.deepcopy(next(r for r in self.data["runs"] if r["mode"] == mode))

    def test_controls_cannot_hide_a_one_second_stall(self):
        control = self.run_for("control")
        control["observation"]["evaluations"][-3][2] = [0]
        with self.assertRaisesRegex(ValueError, "False alert"):
            inspect(control)

    def test_a_late_alert_after_recovery_fails_even_for_the_right_partition_pair(self):
        trial = self.run_for("crash")
        trial["observation"]["evaluations"][-3][2] = sorted(trial["before"][trial["barrier"]["worker"]])
        with self.assertRaisesRegex(ValueError, "outside its eligible"):
            inspect(trial)

    def test_missing_scrape_and_missing_evaluation_are_not_quiet_time(self):
        for field in ("scrapes", "evaluations"):
            control = self.run_for("control")
            del control["observation"][field][7]
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "Missing"):
                inspect(control)

    def test_incomplete_telemetry_never_supports_an_alert(self):
        for i, value in ((1, 0), (3, True)):
            trial = self.run_for("crash")
            next(t for t in trial["observation"]["evaluations"] if t[2])[i] = value
            with self.subTest(i=i), self.assertRaises(ValueError):
                inspect(trial)

    def test_reject_early_tail_and_a_false_zero_lag_endpoint(self):
        for index in (0, 2):
            control = self.run_for("control")
            row = control["observation"]["scrapes"][-1]
            if index == 0:
                row[0] = control["originMs"] + 89999
            else:
                row[2][0] -= 1
                row[3][0] -= 1
            with self.subTest(index=index), self.assertRaisesRegex(ValueError, "trailing scrapes|final input"):
                inspect(control)

    def test_live_report_requires_the_same_firing_partitions_at_capture_time(self):
        trial = self.run_for("crash")
        _, windows = inspect(trial)
        for tick in trial["observation"]["evaluations"]:
            tick[2] = []
        with self.assertRaisesRegex(ValueError, "matching firing tick"):
            verify_live(self.base, 1, "qwen3", trial, windows)

    def test_verify_rejects_modified_input_and_unsupported_review(self):
        import json
        from tempfile import TemporaryDirectory

        trial = self.run_for("crash")
        _, windows = inspect(trial)
        with TemporaryDirectory() as folder:
            copied = Path(folder)
            target = copied / "live-1-qwen3.json"
            original = (self.base / "live-1.json").read_bytes()
            report = read_evidence(self.base / target.name)
            target.write_text(json.dumps(report), encoding="utf8")
            (copied / "live-1.json").write_bytes(original + b" ")
            with self.assertRaisesRegex(ValueError, "Inconsistent live report"):
                verify_live(copied, 1, "qwen3", trial, windows)
            (copied / "live-1.json").write_bytes(original)
            report["predictions"][0]["decision"].update(runbook="REVIEW", reason="SUGGESTED")
            target.write_text(json.dumps(report), encoding="utf8")
            with self.assertRaisesRegex(ValueError, "guarded recommendation"):
                verify_live(copied, 1, "qwen3", trial, windows)
