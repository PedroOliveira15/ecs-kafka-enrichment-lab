"""Contract checks for the read-only exporter. Uses only the Python standard library."""
import copy
import json
import unittest

from prometheus_windows import FIELDS, window


def matrix():
    return [
        {"metric": {"__name__": name, "job": "enrichment", "instance": "worker:9400"},
         "values": [[100.25, "1"], [105.25, "1"], [110.25, "1"]]}
        for name in FIELDS
    ]


class CaptureTest(unittest.TestCase):
    def test_keeps_three_point_values_and_discards_all_labels(self):
        source = matrix()
        source[0]["metric"]["private"] = "redact-me"
        result = window(source, 111)
        self.assertEqual([s["at"] for s in result["samples"]], [100, 105, 110])
        self.assertEqual(set(result["samples"][0]), {"at", *FIELDS.values()})
        self.assertIs(result["samples"][0]["up"], True)
        self.assertNotIn("redact-me", json.dumps(result))
        self.assertNotIn("worker:9400", json.dumps(result))

    def test_never_fills_missing_or_misaligned_points(self):
        source = matrix()
        self.assertIsNone(window(source[1:], 111))
        source[-1]["values"][-1][0] = 109
        self.assertIsNone(window(source, 111))
        source[-1]["values"].pop()
        self.assertIsNone(window(source, 111))

    def test_does_not_relabel_old_scrapes_as_current(self):
        self.assertIsNone(window(matrix(), 121))
        self.assertIsNone(window(matrix(), 109))
        for bad in (105.25, 115.25):
            source = matrix()
            for series in source:
                series["values"][-1][0] = bad
            self.assertIsNone(window(source, 116))

    def test_rejects_restarts_and_torn_or_inconsistent_samples(self):
        for name in ("directoryFailures", "directoryTimeouts", "confirmationFailures", "quarantined"):
            source = matrix()
            row = next(r for r in source if FIELDS[r["metric"]["__name__"]] == name)
            row["values"][1][1] = "0"
            self.assertIsNone(window(source, 111))
        source = matrix()
        by_name = {FIELDS[row["metric"]["__name__"]]: row for row in source}
        by_name["directoryFailures"]["values"][1][1] = "2"
        by_name["directoryFailures"]["values"][2][1] = "2"
        by_name["directoryTimeouts"]["values"][2][1] = "2"
        self.assertIsNone(window(source, 111))  # Timeout increment on its own is impossible.

    def test_rejects_invalid_depth_and_age_pairs(self):
        for depth in ("0", "10002"):
            source = matrix()
            row = next(r for r in source if FIELDS[r["metric"]["__name__"]] == "pending")
            row["values"][1][1] = depth
            self.assertIsNone(window(source, 111))

    def test_rejects_duplicates_and_unexpected_targets(self):
        source = matrix()
        with self.assertRaises(ValueError):
            window([*source, copy.deepcopy(source[-1])], 111)
        source[0]["metric"]["instance"] = "other"
        with self.assertRaises(ValueError):
            window(source, 111)

    def test_never_exports_unhealthy_or_non_numeric_samples(self):
        for metric in (0, 1):
            source = matrix()
            source[metric]["values"][0][1] = "0"
            self.assertIsNone(window(source, 111))
        for metric, value in ((0, "2"), (-1, "1.5"), (-1, "-1"), (-1, "NaN"), (-1, "+Inf")):
            source = matrix()
            source[metric]["values"][1][1] = value
            with self.assertRaises(ValueError):
                window(source, 111)


if __name__ == "__main__":
    unittest.main()
