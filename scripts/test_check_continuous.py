"""Synthetic evidence for the offline continuous-traffic verifier. No broker is needed."""
import json
from pathlib import Path
import tempfile
import unittest

from check_continuous import MAX_BYTES, read_evidence, verify


def sample(pair=1):
    """Construct eighteen blocks of forty IDs each, plus four replays per block."""
    runs = []
    for mode in ("control", "crash"):
        crash = mode == "crash"
        before = {"worker-a": [0, 1], "worker-b": [2, 3]}
        end, sends, commits, samples = [2, 1, 1, 1], [], [], []
        for block in range(18):
            for tick in range(10):
                step = 10 * block + tick
                stalled = crash and 2 <= step <= 90
                for position in range(8 if tick == 9 else 4):
                    p = position % 4
                    number = 2 + 40 * block + (4 * tick if position < 4 else 0) + p
                    sent = step * 500_000 + position * 1_000
                    sends.append([number, p, end[p], sent, sent + 5_000])
                    end[p] += 1
                    if position < 4:
                        commits.append(45_300_000 + step * 1_000 if stalled and p >= 2
                                       else sent + 10_000 + p * 1_000)
                saved = end[:2] + [3, 3] if stalled else end.copy()
                samples.append([step * 500_000 + 100_000, end.copy(), saved])
        samples.append([90_100_000, end.copy(), end.copy()])
        run = dict(
            pair=pair, mode=mode, seed=4217, sends=sends, commitsUs=commits, samples=samples,
            workloadSha256="1b995219705e84ec6b79cccbaedb9453df1eda0288bc9f386deb3ec2665047df",
            inputStart=[1] * 4, inputEnd=end, committed=end.copy(), lag=[0] * 4,
            before=before, after={"worker-a": [0, 1, 2, 3]} if crash else dict(before),
            receipts="1" * 721, effects="1" * 721, output="1" * 721,
            pending=0, dlq=0, unexpected=0, counter=721, samePayload=True,
            sentinelOffsets=[4], sentinelAttempts=1, barrier=None, exitCode=None,
            leaseAtExitMs=None, requestedAfterReadyMs=None, exitAfterReadyMs=None, publishedMs=None,
            exitUs=None, takeoverUs=None,
        )
        if crash:
            run.update(
                barrier=dict(worker="worker-b", eventId="fail-0001", attempt=1, partition=0,
                             offset=4, leaseMs=44_900, unpublished=True),
                exitCode=137, requestedAfterReadyMs=300, exitAfterReadyMs=670,
                leaseAtExitMs=44_229, publishedMs=44_510, sentinelOffsets=[4, 302],
                sentinelAttempts=2, output="2" + "1" * 720, exitUs=750_000, takeoverUs=45_250_000,
            )
        runs.append(run)
    return runs


def report(runs):
    return verify(dict(schema=1, runs=runs), pairs=1)["pairs"][0]


class ContinuousTest(unittest.TestCase):
    def test_matched_latency_and_separate_recovery_witnesses(self):
        result = verify(dict(schema=1, runs=sample(2) + sample(3) + sample(1)))
        self.assertEqual([row["pair"] for row in result["pairs"]], [1, 2, 3])
        pair = result["pairs"][0]
        control, crash = pair["control"], pair["crash"]
        self.assertEqual(pair["assignmentUs"], 44_500_000)
        self.assertEqual(pair["lost"], [2, 3])
        self.assertEqual(crash["overlap"], [89] * 4)
        self.assertEqual(crash["producer"]["uniquePerSecond"], 8)
        self.assertEqual(crash["producer"]["replays"], 72)
        self.assertEqual(crash["streamUs"]["all"]["count"], 720)
        self.assertEqual(crash["lag"]["peak"], [0, 0, 98, 98])
        self.assertEqual(control["latencyUs"]["lost"], dict(count=178, p50=12_500, p95=13_000, max=13_000))
        self.assertEqual(crash["latencyUs"]["retained"], control["latencyUs"]["retained"])
        self.assertEqual(crash["latencyUs"]["lost"]["max"], 44_300_000)
        self.assertEqual(crash["latencyUs"]["partitions"][2]["p95"], 42_304_000)
        self.assertEqual(crash["cut"][2], dict(mark=101, ids=91, groupUs=45_600_000,
                                             effectsUs=45_390_000, groupAfterTakeoverUs=350_000,
                                             effectsAfterTakeoverUs=140_000))
        self.assertEqual(control["cut"][2]["effectsAfterTakeoverUs"], 0)

    def test_first_send_selects_ids_even_if_ack_or_control_send_is_outside_window(self):
        runs = sample()
        # The final P3 original before takeover reaches the observer after its effect.
        for run in runs:
            row = next(r for r in run["sends"] if r[0] == 365)
            row[4] = 45_420_000
            if run["mode"] == "control":
                row[3] = 45_260_000
                run["commitsUs"][363] = 45_310_000
                run["samples"][90][1][3] -= 1
                run["samples"][90][2][3] -= 1
        pair = report(runs)
        for mode in ("control", "crash"):
            arm = pair[mode]
            self.assertEqual(arm["latencyUs"]["partitions"][3]["count"], 89)
            self.assertEqual(arm["overlap"][3], 88)
            self.assertEqual(arm["cut"][3]["mark"], 100)
        self.assertEqual(pair["control"]["latencyUs"]["partitions"][3]["max"], 50_000)

    def test_unknown_positions_remain_visible_and_are_never_zero(self):
        runs = sample()
        runs[1]["samples"][9][2][1] = None
        runs[1]["samples"][10][1][3] = None
        lag = report(runs)["crash"]["lag"]
        self.assertEqual(lag["unknown"], [0, 1, 0, 1])
        self.assertEqual(lag["maxKnownGapUs"], [500_000, 1_000_000, 500_000, 1_000_000])
        for field in (1, 2):
            runs = sample()
            runs[1]["samples"][9][field][1] = 0
            with self.assertRaisesRegex(ValueError, "sampled offset"):
                report(runs)

    def test_empty_overlap_even_with_a_valid_schedule(self):
        # No sends at all, replays only, or a missing fresh ACK on P3 alone.
        for start, end in ((755_000, 995_000), (4_503_500, 4_513_000), (4_499_900, 4_507_001)):
            with self.subTest(start=start):
                runs = sample()
                runs[1].update(exitUs=start, takeoverUs=end)
                with self.assertRaisesRegex(ValueError, "overlap"):
                    report(runs)

    def test_crash_membership_selects_partitions_even_when_control_owners_differ(self):
        runs = sample()
        runs[1]["barrier"]["worker"] = "worker-a"
        runs[1]["before"] = {"worker-a": [2, 3], "worker-b": [0, 1]}
        runs[1]["after"] = {"worker-b": [0, 1, 2, 3]}
        pair = report(runs)
        self.assertEqual(pair["lost"], [2, 3])
        self.assertEqual(pair["control"]["latencyUs"]["lost"]["max"], 13_000)

    def test_pausing_until_takeover_or_stopping_before_recovery(self):
        runs = sample()
        for row in runs[1]["sends"]:
            row[3] = max(row[3], runs[1]["takeoverUs"])
            row[4] = row[3] + 1
        with self.assertRaisesRegex(ValueError, "producer schedule"):
            report(runs)
        runs = sample()
        runs[1]["commitsUs"][2] = 89_900_000
        with self.assertRaisesRegex(ValueError, "after recovery"):
            report(runs)

    def test_pilot_guard_accepts_one_control_and_rejects_late_completion(self):
        control, crash = sample(3)
        verify(dict(schema=1, runs=[control]), control_only=True)
        with self.assertRaises(ValueError):
            verify(dict(schema=1, runs=[crash]), control_only=True)
        control["commitsUs"][-1] = 92_010_000
        control["samples"].append([92_050_000, control["inputEnd"], control["committed"]])
        with self.assertRaisesRegex(ValueError, "Control failed"):
            verify(dict(schema=1, runs=[control]), control_only=True)

    def test_invalid_samples_or_inadequate_observation(self):
        for index, side, p, bad in ((-1, 2, 0, None), (0, 2, 1, True), (80, 1, 2, 190)):
            runs = sample()
            runs[1]["samples"][index][side][p] = bad
            with self.assertRaises(ValueError):
                report(runs)
        runs = sample()
        del runs[1]["samples"][1:6]
        with self.assertRaisesRegex(ValueError, "coverage"):
            report(runs)
        runs = sample()
        runs[1]["samples"].pop()
        with self.assertRaisesRegex(ValueError, "final stable"):
            report(runs)
        runs = sample()
        # Relabeling a stale baseline as zero lag must fail even when the last sample catches up.
        for row in runs[1]["samples"][:3]:
            row[1] = row[2] = [2, 1, 1, 1]
        with self.assertRaisesRegex(ValueError, "sampled offset"):
            report(runs)

    def test_omitted_half_second_slots_are_counted(self):
        runs = sample()
        del runs[1]["samples"][20]
        lag = report(runs)["crash"]["lag"]
        self.assertEqual((lag["slots"], lag["skipped"], lag["complete"]), (181, 1, 180))
        runs = sample()
        runs[1]["samples"] = runs[1]["samples"][::4]
        with self.assertRaisesRegex(ValueError, "coverage"):
            report(runs)

    def test_alternating_unknown_positions_do_not_erase_the_reassigned_group(self):
        runs = sample()
        for i, obs in enumerate(runs[1]["samples"][:-1]):
            obs[2][2 + i % 2] = None
        with self.assertRaisesRegex(ValueError, "coverage"):
            report(runs)

    def test_traffic_without_any_lag_observation_inside_the_window_is_inconclusive(self):
        runs = sample()
        runs[1]["takeoverUs"] = 1_010_000
        with self.assertRaisesRegex(ValueError, "overlap sampling"):
            report(runs)

    def test_exact_replays_offsets_and_producer_timestamps(self):
        for index, column, bad in ((40, 0, 6), (1, 1, 0), (4, 2, 2), (4, 3, 499_999),
                                   (4, 4, 499_999), (0, 3, False), (-1, 4, 92_000_001)):
            with self.subTest(index=index, column=column):
                runs = sample()
                runs[1]["sends"][index][column] = bad
                with self.assertRaises(ValueError):
                    report(runs)

    def test_incomplete_evidence_and_unchanged_totals_masking_a_missing_effect(self):
        for field, value in (("effects", "102" + "1" * 718), ("receipts", "20" + "1" * 719),
                             ("output", "12" + "1" * 719), ("counter", 720), ("unexpected", 1),
                             ("pending", False), ("dlq", 1), ("samePayload", 1), ("pair", True),
                             ("lag", [False] * 4), ("committed", [200, 199, 199, None]),
                             ("workloadSha256", "0" * 64), ("mode", "control"), ("sends", []),
                             ("commitsUs", [None] * 720), ("commitsUs", [0] * 720)):
            with self.subTest(field=field):
                runs = sample()
                runs[1][field] = value
                with self.assertRaises(ValueError):
                    report(runs)

    def test_gate_stop_and_takeover_evidence(self):
        for field, value in (("requestedAfterReadyMs", 671), ("exitAfterReadyMs", -1),
                             ("publishedMs", 44_228), ("leaseAtExitMs", 0), ("leaseAtExitMs", 44_228),
                             ("exitUs", True), ("takeoverUs", float("nan")), ("sentinelAttempts", 1),
                             ("sentinelOffsets", [4, 4]), ("sentinelOffsets", [4, 726]),
                             ("exitCode", 1), ("barrier", None), ("after", {"worker-b": [0, 1, 2, 3]})):
            with self.subTest(field=field):
                runs = sample()
                runs[1][field] = value
                with self.assertRaises(ValueError):
                    report(runs)

    def test_malformed_json_or_oversized_data(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sample.json"
            for malformed in ('{"a":0,"a":1}', '[NaN]', '[1.5]', ' ' * MAX_BYTES + '{}'):
                path.write_text(malformed, encoding="utf-8")
                with self.assertRaises(ValueError):
                    read_evidence(path)
            path.write_text(json.dumps(dict(schema=1, runs=sample())), encoding="utf-8")
            verify(read_evidence(path), pairs=1)
        for pairs in (0, 4, True):
            with self.assertRaises(ValueError):
                verify(dict(schema=1, runs=[]), pairs=pairs)


if __name__ == "__main__":
    unittest.main()
