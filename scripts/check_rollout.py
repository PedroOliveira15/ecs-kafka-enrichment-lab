"""Replay the Kafka rollout gate and reconcile each scheduled ID against the archived observations."""
import argparse
import json
from pathlib import Path
from typing import NamedTuple

from check_continuous import read_evidence
from check_failover import WORKERS, assignments, expect


BASELINE = "84a377a8135ea6ec07c3b56ee39000baf279f660"
MODES = ("control", "restart", "canary")
PHASES = ("legacy", "mixed", "compatible")
TICKS, STEP = 120, 500_000
BUDGET, WINDOW, INTERVAL = 5_000_000, 6_000_000, 100_000
COUNT = 4 * TICKS
WARM = 4 * len(PHASES)
END = [len(PHASES) + TICKS] * 4
POINTERS = [f"network.readings.v1:0:{END[0] + i}" for i in range(3, 6)]


class Delivery(NamedTuple):
    number: int
    partition: int
    offset: int
    send: int
    ack: int
    effect: int
    extended: int


def require(condition, message):
    if not condition:
        raise ValueError(message)


def fields(value, names):
    # Only allow the public evidence schema. Never archive a stray payload or diagnostic field.
    require(isinstance(value, dict) and value.keys() == set(names.split()), "Unexpected evidence fields")


def natural(value):
    return type(value) is int and 0 <= value < 2**63


def vector(value, size):
    return isinstance(value, list) and len(value) == size and all(map(natural, value))


def check_phases(run, mode):
    fields(run, "mode budgetUs conflicts migration warmup timelineUs candidateOwners restoredOwners "
                "blockedKey checkpoint samples traffic")
    expect(run, mode=mode, budgetUs=BUDGET, conflicts=2)
    fields(run["migration"], "populated lockTimeout idempotent")
    expect(run["migration"], populated=True, lockTimeout=True, idempotent=True)
    fields(run["warmup"], " ".join(PHASES))
    for i, phase in enumerate(PHASES, 1):
        fields(run["warmup"][phase], "phase inputEnd receipts dlq")
        expect(run["warmup"][phase], phase=phase, inputEnd=[i] * 4, receipts=4 * i, dlq=0)
    for phase in ("candidateOwners", "restoredOwners"):
        assignments(run[phase], WORKERS)

    times = run["timelineUs"]
    order = ["enable", "replace", "ready", "watch", "trigger", "disable", "rollback", "removed",
             "takeover", "restored"]
    fields(times, " ".join(order + ["drained"]))
    if mode != "canary":
        expect(run, checkpoint=None, blockedKey=None)
        expect(times, trigger=None)
        order.remove("trigger")
    if mode == "control":
        expect(times, replace=None, rollback=None, removed=None, takeover=None)
        order = ["enable", "ready", "watch", "disable", "restored"]
        require(run["candidateOwners"] == run["restoredOwners"], "Control assignment changed")
    stamps = [times[k] for k in order]
    require(all(map(natural, stamps)) and stamps == sorted(stamps), "Invalid release sequence")
    require(times["enable"] >= 1_750_000 and times[order[1]] >= 6_000_000 and
            times["ready"] <= 35_000_000 and times["watch"] >= max(20_000_000, times["ready"] + 1_000_000)
            and times["restored"] < TICKS * STEP, "Release outside scheduled traffic")
    return times


def deliveries(traffic, times):
    """The single feed stamps offers, callbacks and flag changes under the same lock."""
    fields(traffic, "rows p95Us overBudget extended missing inputEnd committed lag pending dlq counter "
                    "effects outputs outputEnd warmupOutputs payloadChecks observedAtChecks drainCutUs "
                    "drainCount replay negative")
    require(isinstance(traffic["rows"], list) and len(traffic["rows"]) == COUNT, "Incomplete stream")
    enable, disable = times["enable"], times["disable"]
    stamps = {enable, disable}
    last_ack = [-1] * 4
    previous = -1
    rows = []
    for index, raw in enumerate(traffic["rows"]):
        require(vector(raw, 7), "Expected seven integer observations per ID")
        row = Delivery(*raw)
        tick, p = divmod(index, 4)
        require(row[:3] == (index + 1, p, len(PHASES) + tick), "Wrong ID, partition or Kafka offset")
        require(previous < row.send < row.ack and last_ack[p] < row.ack and row.effect >= row.send
                and 0 <= row.send - tick * STEP <= 2_000_000, "Impossible delivery time")
        require(row.send not in stamps and row.ack not in stamps, "Overlapping producer stamps")
        stamps.update((row.send, row.ack))
        require(row.extended == int(enable < row.send < disable and tick % 2 == 0), "Field outside its flag")
        rows.append(row)
        last_ack[p], previous = row.ack, row.send
    for p in range(4):
        lane = rows[p::4]
        require(any(r.extended for r in lane) and lane[-1].send > disable, "Incomplete flag coverage")
    return rows


def possible_age(ack_effects, start, end, age, eligible=None):
    """The feed reads its clock between the sampling deadline and the logged sample.

    At a possible observation time, all earlier ACKs must have a committed effect.
    Equality permits an ACK or effect landing in the same microsecond as the sample.
    For a breach, only eligible ACKs can explain the measured age, but every older
    ACK still participates in the oldest-pending check.
    """
    previous_effect = 0
    for ack, effect in ack_effects:
        if age == 0 and max(start, previous_effect) <= min(end, ack):
            return True
        if ack > end:
            return False
        if (age and max(start, previous_effect) <= ack + age <= min(end, effect)
                and (eligible is None or ack in eligible)):
            return True
        previous_effect = max(previous_effect, effect)
    return age == 0 and max(start, previous_effect) <= end


def check_gate(run, times, rows):
    samples = run["samples"]
    require(isinstance(samples, list) and 1 <= len(samples) <= 1 + WINDOW // INTERVAL, "Bad gate sample count")
    ack_effects = sorted((r.ack, r.effect) for r in rows)
    due = times["watch"]
    # Kafka may acknowledge the sibling partition first. Either lane on C can
    # explain the breach. Pre-existing backlog and the other worker cannot.
    candidate = run["candidateOwners"]["worker-b"]
    fresh = {r.ack for r in rows if r.ack > times["watch"] and r.partition in candidate}
    end = due + WINDOW
    for i, sample in enumerate(samples):
        require(vector(sample, 2), "Invalid gate observation")
        at, age = sample
        require(due <= at <= min(due + 1_000_000, times["disable"]), "Missing or late gate observation")
        if age >= BUDGET:
            require(possible_age(ack_effects, due, at, age, fresh),
                    "Breach not attributable to a post-watch ACK on the candidate")
        else:
            require(possible_age(ack_effects, due, at, age), "Pending age disagrees with ACK and effect evidence")
        stop = age >= BUDGET or at >= end
        require(stop == (i == len(samples) - 1), "Gate did not stop at the first breach or deadline")
        due = min(end, at + INTERVAL)
    trigger = at if age >= BUDGET else None
    expect(times, trigger=trigger)
    require((trigger is not None) == (run["mode"] == "canary"), "Unexpected gate decision")


def check_checkpoint(run, times, rows):
    proof = run["checkpoint"]
    fields(proof, "blocked retained partition offset committed ackUs atUs sqlAbsent")
    number = proof["blocked"]
    require(natural(number) and 1 <= number <= COUNT, "Unrecognized blocked ID")
    blocked = rows[number - 1]
    expect(run, blockedKey=f"roll-{number:04d}")
    require(times["watch"] < blocked.ack <= times["trigger"], "Blocked ACK outside the canary watch")
    lane = blocked.partition
    require(lane in run["candidateOwners"]["worker-b"], "Blocked partition not assigned to C")
    cut = times["disable"]
    retained = next((r for r in rows if r.partition == lane and r.offset > blocked.offset
                     and r.extended and r.ack < cut), None)
    require(retained is not None, "No extended reading behind C")
    expect(proof, partition=lane, retained=retained.number, offset=retained.offset,
           ackUs=retained.ack, sqlAbsent=True)
    committed, when = proof["committed"], proof["atUs"]
    require(natural(committed) and len(PHASES) <= committed <= blocked.offset, "Bad committed position")
    require(natural(when) and cut <= when <= times["rollback"] and
            blocked.ack + BUDGET <= min(when, cut + 2_000_000), "Unproven blocked ACK")
    require(min(blocked.effect, retained.effect) >= times["rollback"], "Effect preceded rollback")
    return dict(blocked=number, retained=retained.number, partition=lane,
                retainedWaitUs=retained.effect - retained.ack)


def output_count(digits, count):
    require(isinstance(digits, str) and len(digits) == count and all(c in "123456789" for c in digits),
            "Missing or invalid output multiplicities")
    return sum(map(int, digits))


def reconcile(traffic, rows, times):
    by_lane = [sorted(r.effect - r.send for r in rows[p::4]) for p in range(4)]
    p95 = [lane[(95 * len(lane) - 1) // 100] for lane in by_lane]
    over = sum(r.effect - r.send > BUDGET for r in rows)
    extended = sum(r.extended for r in rows)
    outputs = output_count(traffic["outputs"], COUNT)
    warm = output_count(traffic["warmupOutputs"], WARM)
    cut = times["disable"]
    cohort = [r.effect for r in rows if r.ack < cut]
    require(bool(cohort), "Empty drain checkpoint")
    expect(times, drained=max(cut, max(cohort)))
    expect(traffic, p95Us=p95, overBudget=over, extended=extended, effects="1" * COUNT,
           missing=0, counter=COUNT, dlq=0, pending=0, inputEnd=END, committed=END, lag=[0] * 4,
           observedAtChecks="".join(str(r.extended) for r in rows), payloadChecks=COUNT + WARM,
           outputEnd=outputs + warm, drainCutUs=cut, drainCount=len(cohort))
    first = next(r.number for r in rows if r.partition == 0 and r.extended)
    fields(traffic["replay"], "extended legacy inputs observationsPreserved")
    expect(traffic["replay"], extended=first, legacy="warm-legacy-0", inputs=3, observationsPreserved=True)
    fields(traffic["negative"], "pointers committed dlq")
    expect(traffic["negative"], committed=[END[0] + 6, *END[1:]], dlq=3)
    require(traffic["negative"]["pointers"] == POINTERS, "Unmatched quarantine pointer")
    return dict(readings=COUNT, extended=extended, outputs=outputs, effects=COUNT, missing=0,
                validQuarantined=0, conflicts=2, rejectedControls=3, p95Us=p95, overBudget=over,
                drainCohort=len(cohort), drainUs=times["drained"] - cut)


def verify(document, partial=False):
    fields(document, "schema baseline runs")
    expect(document, schema=1, baseline=BASELINE)
    runs = document.get("runs")
    require(isinstance(runs, list) and (1 if partial else 3) <= len(runs) <= 3, "Expected ordered trials")
    summaries = []
    for mode, run in zip(MODES, runs):
        try:
            t = check_phases(run, mode)
            rows = deliveries(run["traffic"], t)
            check_gate(run, t, rows)
            summary = reconcile(run["traffic"], rows, t)
            peak = max(s[1] for s in run["samples"])
            summary.update(mode=mode, peakPendingUs=peak, triggered=t["trigger"] is not None)
            if mode != "control":
                summary.update(removeUs=t["removed"] - t["rollback"], restoreUs=t["restored"] - t["rollback"])
            if mode == "canary":
                summary.update(check_checkpoint(run, t, rows))
                summary.update(watchToTriggerUs=t["trigger"] - t["watch"],
                               triggerToRemovalUs=t["removed"] - t["trigger"],
                               triggerToRestoreUs=t["restored"] - t["trigger"])
            summaries.append(summary)
        except (ValueError, KeyError, TypeError) as error:
            raise ValueError(f"{mode} | {error}") from error
    return dict(schema=1, baseline=BASELINE, budgetUs=BUDGET, runs=summaries)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("--partial", action="store_true", help="Allow an ordered prefix before the next trial")
    parser.add_argument("--summary", type=Path, help="Write verified measurements to a separate JSON file")
    args = parser.parse_args()
    try:
        report = verify(read_evidence(args.path), args.partial)
        if args.summary:
            require(args.summary.resolve() != args.path.resolve(), "Use a separate summary path")
            args.summary.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n")
        for run in report["runs"]:
            print(f"PASS | {run['mode']} | {run['effects']} effects | {run['overBudget']} over budget | "
                  f"p95 us {run['p95Us']} | peak pending ACK age {run['peakPendingUs']} us")
    except (OSError, ValueError, RecursionError) as failure:
        raise SystemExit(f"FAIL | {failure}")
