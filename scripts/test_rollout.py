"""Independent synthetic traces for the offline verifier. No broker, process timing or cloud required."""
import json
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path

from check_rollout import BASELINE, MODES, read_evidence, verify


def pending_age(rows, at):
    return max((at - r[4] for r in rows if r[4] <= at < r[5]), default=0)


def trial(mode):
    fault, swap = mode == "canary", mode != "control"
    start = 20_020_002
    stop = start + (5_000_000 if fault else 6_000_000)
    cut = stop + 50_000
    rows = []
    for tick in range(120):
        for p in range(4):
            send = tick * 500_000 + 10_000 + p
            effect = send + 30_000
            if fault and p >= 2 and 40 <= tick < 54:
                effect = 27_010_000 + p
            shape = int(1_750_000 < send < cut and tick % 2 == 0)
            rows.append([len(rows)+1, p, tick+3, send, send+10_000, effect, shape])
    samples = [[at, pending_age(rows, at)] for at in range(start, stop+1, 100_000)]
    owners = {"worker-a": [0, 1], "worker-b": [2, 3]}
    warmup = {name: dict(phase=name, inputEnd=[i]*4, receipts=i*4, dlq=0)
              for i, name in enumerate(("legacy", "mixed", "compatible"), 1)}
    timeline = dict(enable=1_750_000, replace=6_000_000 if swap else None, ready=10_000_000 if swap else 6_010_000,
                    watch=start-1, trigger=stop if fault else None, disable=cut, rollback=cut+5_000 if swap else None,
                    removed=cut+200_000 if swap else None, takeover=cut+300_000 if swap else None,
                    restored=cut+4_000_000 if swap else cut+500, drained=27_010_003 if fault else cut)
    checkpoint = dict(blocked=163, retained=171, partition=2, offset=45, committed=43,
                      ackUs=21_020_002, atUs=cut+50, sqlAbsent=True)
    traffic = dict(rows=rows, p95Us=[30_000, 30_000, 4_000_000, 4_000_000] if fault else [30_000]*4,
                   extended=96 if fault else 100, overBudget=8 if fault else 0, counter=480, payloadChecks=492,
                   inputEnd=[123]*4, committed=[123]*4, lag=[0]*4, pending=0, dlq=0, missing=0,
                   effects="1"*480, outputs="1"*480, warmupOutputs="1"*12, outputEnd=492,
                   observedAtChecks="".join(str(row[6]) for row in rows), drainCutUs=cut,
                   drainCount=204 if fault else 212,
                   replay=dict(extended=17, legacy="warm-legacy-0", inputs=3, observationsPreserved=True),
                   negative=dict(dlq=3, committed=[129, 123, 123, 123],
                                 pointers=[f"network.readings.v1:0:{i}" for i in (126, 127, 128)]))
    return dict(mode=mode, budgetUs=5_000_000, conflicts=2, warmup=warmup,
                migration=dict(lockTimeout=True, populated=True, idempotent=True), timelineUs=timeline,
                candidateOwners=owners, restoredOwners=deepcopy(owners), blockedKey="roll-0163" if fault else None,
                checkpoint=checkpoint if fault else None, samples=samples, traffic=traffic)


class RolloutTest(unittest.TestCase):
    def setUp(self):
        self.doc = dict(schema=1, baseline=BASELINE, runs=[trial(mode) for mode in MODES])
        self.canary = self.doc["runs"][2]

    def rejects(self, path, replacement):
        changed = deepcopy(self.doc)
        target = changed["runs"][2]
        for step in path[:-1]:
            target = target[step]
        target[path[-1]] = replacement
        with self.subTest(path=path), self.assertRaises(ValueError):
            verify(changed)

    def test_exact_ack_limit_triggers_even_with_sub_budget_p95(self):
        report = verify(self.doc)
        canary = report["runs"][2]
        self.assertEqual(canary["watchToTriggerUs"], 5_000_001)
        self.assertEqual(canary["peakPendingUs"], 5_000_000)
        self.assertLess(max(canary["p95Us"]), 5_000_000)
        self.assertEqual(canary["overBudget"], 8)  # Two effects exactly at 5 s do not exceed it.
        self.assertEqual(canary["drainUs"], 1_940_001)
        self.assertEqual(canary["retained"], 171)

    def test_first_sample_cannot_blame_an_existing_five_second_backlog_on_the_canary(self):
        times = self.canary["timelineUs"]
        times["watch"] = times["trigger"]
        self.canary["samples"] = self.canary["samples"][-1:]
        with self.assertRaisesRegex(ValueError, "post-watch ACK"):
            verify(self.doc)

    def test_only_a_preexisting_sibling_ack_explains_the_trigger(self):
        rows = self.canary["traffic"]["rows"]
        rows[163][4] = 20_019_999  # P3 already pending. The blocked P2 ACK is fresh.
        for sample in self.canary["samples"]:
            sample[1] = pending_age(rows, sample[0])
        with self.assertRaisesRegex(ValueError, "post-watch ACK"):
            verify(self.doc)

    def test_a_fresh_ack_on_the_other_worker_cannot_explain_the_breach(self):
        self.canary["timelineUs"]["watch"] = 20_000_003
        traffic = self.canary["traffic"]
        traffic["rows"][160][5] = 25_050_000  # P0 on worker A
        traffic["overBudget"] += 1
        for sample in self.canary["samples"]:
            sample[1] = pending_age(traffic["rows"], sample[0])
        with self.assertRaisesRegex(ValueError, "post-watch ACK"):
            verify(self.doc)

    def test_fresh_sibling_can_reach_budget_just_before_the_blocked_ack(self):
        rows = self.canary["traffic"]["rows"]
        rows[162][4] += 69
        rows[163][4] = 20_020_002
        self.assertEqual(verify(self.doc)["runs"][2]["peakPendingUs"], 5_000_000)

    def test_partial_must_be_a_nonempty_ordered_prefix(self):
        for size in range(4):
            prefix = dict(self.doc, runs=self.doc["runs"][:size])
            if size:
                self.assertEqual(len(verify(prefix, partial=True)["runs"]), size)
            else:
                with self.assertRaises(ValueError):
                    verify(prefix, partial=True)
            if size != 3:
                with self.assertRaises(ValueError):
                    verify(prefix)
        self.doc["runs"].reverse()
        with self.assertRaises(ValueError):
            verify(self.doc, partial=True)

    def test_complete_effects_cannot_excuse_restoring_both_readers_after_the_traffic_window(self):
        # A real attempt recovered both assignments too late. Keep the release rule strict.
        self.canary["timelineUs"]["restored"] = 59_999_999
        self.assertEqual(verify(self.doc)["runs"][2]["effects"], 480)
        self.rejects(("timelineUs", "restored"), 60_000_000)
        self.rejects(("timelineUs", "restored"), 60_000_001)

    def test_migration_and_flag_boundaries(self):
        self.rejects(("traffic", "payload"), "unexpected")
        self.rejects(("timelineUs", "diagnostic"), "never archive diagnostics")
        self.rejects(("migration", "lockTimeout"), 1)
        self.rejects(("warmup", "mixed", "receipts"), 12)
        self.rejects(("candidateOwners", "worker-a"), [0, 2])
        self.rejects(("timelineUs", "enable"), 3_000_000)
        self.rejects(("timelineUs", "disable"), 24_000_000)
        self.rejects(("timelineUs", "removed"), 31_000_000)
        self.rejects(("timelineUs", "drained"), 27_010_002)
        self.doc["baseline"] = "main"
        with self.assertRaises(ValueError):
            verify(self.doc)

    def test_age_is_measured_from_ack_and_may_be_read_before_sample_end(self):
        samples = self.canary["samples"]
        samples[-1][0] += 100
        self.canary["timelineUs"]["trigger"] += 100
        verify(self.doc)
        # A send-based timestamp would cross early by the synthetic 10 ms ACK delay.
        self.rejects(("samples", -1, 1), 5_010_000)
        self.rejects(("samples", 10, 1), 0)
        self.rejects(("samples", 1, 0), samples[0][0])
        self.rejects(("samples",), samples[:-1])
        self.rejects(("timelineUs", "trigger"), None)

    def test_healthy_controls_need_complete_observations(self):
        self.doc["runs"][1]["samples"].pop()
        with self.assertRaises(ValueError):
            verify(self.doc, partial=True)

    def test_blocked_record_and_first_retained_sibling_are_distinct(self):
        self.rejects(("checkpoint", "sqlAbsent"), False)
        self.rejects(("checkpoint", "committed"), 44)
        self.rejects(("checkpoint", "retained"), 163)
        self.rejects(("checkpoint", "ackUs"), 21_020_001)
        self.rejects(("blockedKey",), "roll-0162")
        self.rejects(("candidateOwners",), {"worker-a": [2, 3], "worker-b": [0, 1]})

    def test_reconcile_every_send_and_every_effect(self):
        for index, bad in enumerate([1, 3, 4, 0, 0, 0, False]):
            self.rejects(("traffic", "rows", 1, index), bad)
        for key, bad in (("p95Us", [30_000]*4), ("overBudget", 10), ("extended", 100),
                         ("observedAtChecks", "0"*480), ("payloadChecks", 480), ("drainCount", 203),
                         ("lag", [0, 0, 0, False]), ("committed", [123]*3), ("counter", 479),
                         ("effects", "02"+"1"*478), ("outputEnd", 493), ("pending", 1), ("dlq", 1)):
            self.rejects(("traffic", key), bad)

    def test_duplicate_publication_is_safe_only_with_one_effect_per_id(self):
        traffic = self.canary["traffic"]
        traffic.update(outputs="2"+"1"*479, outputEnd=493)
        summary = verify(self.doc)["runs"][2]
        self.assertEqual((summary["outputs"], summary["effects"]), (481, 480))
        self.rejects(("traffic", "effects"), traffic["outputs"])
        self.rejects(("traffic", "outputs"), "0"+"1"*479)

    def test_replays_and_quarantine_are_reconciled_separately(self):
        self.rejects(("conflicts",), 1)
        self.rejects(("traffic", "replay", "observationsPreserved"), False)
        self.rejects(("traffic", "replay", "extended"), 21)
        self.rejects(("traffic", "negative", "pointers", 0), "network.readings.v1:0:123")
        self.rejects(("traffic", "negative", "committed"), [123]*4)

    def test_duplicate_keys_and_non_integral_evidence_fail_closed(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp, "rollout.json")
            path.write_text(json.dumps(self.doc), encoding="utf-8")
            verify(read_evidence(path))
            for invalid in ('{"schema":1,"schema":1}', '{"schema":1.0}', '{"schema":NaN}'):
                path.write_text(invalid, encoding="utf-8")
                with self.assertRaises(ValueError):
                    read_evidence(path)
