"""Verify continuous traffic during a worker exit and derive matched, offline measurements."""
import argparse
from bisect import bisect_right
import hashlib
import json
from pathlib import Path
from statistics import median

from check_failover import SEED, WORKERS, assignments, expect, unique_fields


PARTITIONS = range(4)
TICKS, PERIOD_US = 180, 500_000
DURATION_US = TICKS * PERIOD_US
SLACK_US = 2_000_000
MAX_BYTES = 4 * 1024 * 1024
ONCE = "1" * (1 + 4 * TICKS)
START = [2, 1, 1, 1]  # One warm-up per partition, then the isolated sentinel on P0.


def workload():
    """Plan every send, including its expected Kafka offset and exact replay bytes."""
    digest = hashlib.sha256()
    end = START.copy()
    plan = []

    def record(number, partition):
        key = f"fail-{number:04d}"
        reading = dict(eventId=key, deviceId="ONT-07", latencyMs=20 + (SEED + 37 * number) % 200)
        body = json.dumps(reading, separators=(",", ":"))
        digest.update(f"{partition}\t{key}\t{body}\n".encode())

    record(1, 0)
    for tick in range(TICKS):
        # Each tenth tick also repeats the four readings that opened its block.
        for source in ([tick, tick - 9] if tick % 10 == 9 else [tick]):
            for p in PARTITIONS:
                number = 2 + 4 * source + p
                record(number, p)
                plan.append((number, p, end[p], tick * PERIOD_US))
                end[p] += 1
    return digest.hexdigest(), end, plan


DIGEST, END, PLAN = workload()


def integer(value):
    return type(value) is int and value >= 0


def vector(values, size):
    return isinstance(values, list) and len(values) == size


def distribution(values):
    """Median interpolates the two middle observations. P95 uses nearest rank."""
    ordered = sorted(values)
    n = len(ordered)
    return dict(count=n, p50=median(ordered), p95=ordered[(95 * n - 1) // 100], max=ordered[-1])


def check_fault(run):
    assignments(run["before"], WORKERS)
    if run["mode"] == "control":
        expect(run, barrier=None, exitCode=None, exitUs=None, takeoverUs=None,
               requestedAfterReadyMs=None, exitAfterReadyMs=None, leaseAtExitMs=None, publishedMs=None,
               sentinelAttempts=1, sentinelOffsets=[4], output=ONCE)
        assignments(run["after"], WORKERS)
        if run["after"] != run["before"]:
            raise ValueError("Control assignments changed")
        return

    gate = run["barrier"]
    expect(gate, eventId="fail-0001", partition=0, offset=4, attempt=1, unpublished=True)
    victim = gate["worker"]
    if not isinstance(victim, str) or victim not in WORKERS:
        raise ValueError("Unknown gated worker")
    assignments(run["after"], WORKERS - {victim})
    expect(run, exitCode=137, sentinelAttempts=2, output="2" + ONCE[1:])
    offsets = run["sentinelOffsets"]
    if (not vector(offsets, 2) or not all(map(integer, offsets))
            or offsets[0] != 4 or not 4 < offsets[1] <= 4 + len(ONCE)):
        raise ValueError("Expected a distinct sentinel replay within the measured output")

    # SQL/Docker timestamps and the probe's monotonic observations are separate clocks.
    lease, left = gate["leaseMs"], run["leaseAtExitMs"]
    request, stopped = run["requestedAfterReadyMs"], run["exitAfterReadyMs"]
    published, exit_us, takeover = run["publishedMs"], run["exitUs"], run["takeoverUs"]
    if not all(map(integer, (lease, left, request, stopped, published, exit_us, takeover))):
        raise ValueError("Missing or invalid fault timing")
    # Each wall-clock duration is independently truncated to milliseconds.
    if not (request <= stopped and 0 < left <= lease <= 45_000
            and lease - stopped - left in (0, 1) and published >= left):
        raise ValueError("Inconsistent stop, lease or SQL confirmation")
    if not 0 < exit_us < takeover < DURATION_US:
        raise ValueError("Invalid observed exit or takeover window")


def check_sends(run):
    sends, commits = run["sends"], run["commitsUs"]
    if not vector(sends, len(PLAN)):
        raise ValueError("Incomplete send plan")
    if not vector(commits, len(ONCE) - 1) or not all(map(integer, commits)):
        raise ValueError("Incomplete first commit returns")
    first, slip, ack_delay = {}, [], []
    previous, last_by_partition = 0, [0] * 4
    for row, (number, p, offset, due) in zip(sends, PLAN):
        if not vector(row, 5) or not all(map(integer, row)) or row[:3] != [number, p, offset]:
            raise ValueError("Wrong ID, partition, offset or send evidence")
        sent, ack = row[3:]
        if not (previous <= sent <= ack and due <= sent <= due + SLACK_US and last_by_partition[p] <= ack):
            raise ValueError("Invalid producer schedule or acknowledgment")
        previous = sent
        last_by_partition[p] = ack
        first.setdefault(number, row)
        slip.append(sent - due)
        ack_delay.append(ack - sent)
    last_ack = max(row[4] for row in sends)
    if last_ack > DURATION_US + SLACK_US:
        raise ValueError("Late producer completion")
    if any(commits[number - 2] < row[3] for number, row in first.items()):
        raise ValueError("Effect before first send")
    span = max(DURATION_US, last_ack)
    producer = dict(unique=len(first), replays=len(sends) - len(first), missed=0,
                    firstSendUs=sends[0][3], lastSendUs=previous, lastAckUs=last_ack,
                    uniquePerSecond=len(first) * 1_000_000 / span,
                    recordsPerSecond=len(sends) * 1_000_000 / span,
                    slipUs=distribution(slip), ackDelayUs=distribution(ack_delay))
    return list(first.values()), producer


def complete_samples(samples):
    return [at for at, end, saved in samples if None not in end and None not in saved]


def check_samples(run, last_ack):
    samples = run["samples"]
    if not isinstance(samples, list) or not 1 <= len(samples) <= 1024:
        raise ValueError("Invalid sample count")
    sent = [[row[3] for row in run["sends"] if row[1] == p] for p in PARTITIONS]
    acks = [[row[4] for row in run["sends"] if row[1] == p] for p in PARTITIONS]
    latest = [START.copy(), START.copy()]
    valid, peak, known_at, gaps = ([0] * 4 for _ in range(4))
    previous, max_gap, drained = -1, 0, None
    for sample in samples:
        if (not vector(sample, 3) or not integer(sample[0]) or sample[0] <= previous
                or not vector(sample[1], 4) or not vector(sample[2], 4)):
            raise ValueError("Malformed or unordered offset sample")
        at, end, saved = sample
        max_gap = max(max_gap, at - max(previous, 0))
        for p in PARTITIONS:
            # A null position is unknown. Zero is impossible after the verified warm-ups.
            upper = START[p] + bisect_right(sent[p], at)
            # Reads are sequential. An ACK before the previous sample must be visible now.
            lower = START[p] + bisect_right(acks[p], previous)
            latest[0][p] = max(lower, latest[0][p], latest[1][p])
            for i, position in enumerate((end[p], saved[p])):
                if position is not None:
                    if not integer(position) or not latest[i][p] <= position <= upper:
                        raise ValueError(f"Invalid sampled offset on P{p}")
                    latest[i][p] = position
            if None in (end[p], saved[p]):
                continue
            if saved[p] > end[p]:
                raise ValueError(f"Negative sampled lag on P{p}")
            valid[p] += 1
            peak[p] = max(peak[p], end[p] - saved[p])
            gaps[p] = max(gaps[p], at - known_at[p])
            known_at[p] = at
        if drained is None and end == saved == END:
            drained = at
        previous = at
    if samples[-1][1:] != [END, END] or previous < max(DURATION_US, last_ack, max(run["commitsUs"])):
        raise ValueError("Missing final stable sample after completion")
    # The probe schedules from the previous end time and never backfills a missed slot.
    slots = previous // PERIOD_US + 1
    completed = complete_samples(samples)
    occupied = {at // PERIOD_US for at, _, _ in samples}
    if len(occupied) != len(samples) or 100 * len(completed) < 95 * slots or max(gaps) > SLACK_US:
        raise ValueError("Inadequate sampling coverage")
    if run["mode"] == "control" and max(drained, max(run["commitsUs"])) > DURATION_US + SLACK_US:
        raise ValueError("Control failed to drain at the offered rate")
    return dict(count=len(samples), slots=slots, skipped=slots - len(samples), complete=len(completed),
                valid=valid, unknown=[len(samples) - n for n in valid], peak=peak,
                firstUs=samples[0][0], lastUs=previous, maxGapUs=max_gap, maxKnownGapUs=gaps, drainedUs=drained)


def check_run(run):
    expect(run, seed=SEED, workloadSha256=DIGEST, inputStart=[1] * 4, inputEnd=END, committed=END,
           lag=[0] * 4, pending=0, dlq=0, unexpected=0, counter=len(ONCE), receipts=ONCE,
           effects=ONCE, samePayload=True)
    check_fault(run)
    first, producer = check_sends(run)
    lag = check_samples(run, producer["lastAckUs"])
    return first, dict(producer=producer, lag=lag, sentinelOffsets=run["sentinelOffsets"])


def compare(run, checked, cohort, lost, retained, exit_us, takeover):
    first, summary = checked
    commits = run["commitsUs"]
    overlap, after, cut = [], [], []
    for p in PARTITIONS:
        fresh = [row for row in first if row[1] == p]
        overlap.append(sum(exit_us < row[3] <= row[4] < takeover for row in fresh))
        if not overlap[-1]:
            raise ValueError(f"No fresh acknowledged overlap on P{p}")
        # Freeze a next-offset target, including exact replays. Never chase the moving log end.
        acknowledged = [row for row in run["sends"] if row[1] == p and row[4] <= takeover]
        mark = max(row[2] for row in acknowledged) + 1
        ids = {row[0] for row in acknowledged}
        group = next(t for t, _, saved in run["samples"] if saved[p] is not None and saved[p] >= mark)
        effects = max(commits[number - 2] for number in ids)
        after.append(sum(row[3] > max(takeover, group, effects) for row in fresh))
        if not after[-1]:
            raise ValueError(f"No fresh traffic after recovery on P{p}")
        cut.append(dict(mark=mark, ids=len(ids), groupUs=group, effectsUs=effects,
                        groupAfterTakeoverUs=max(0, group - takeover),
                        effectsAfterTakeoverUs=max(0, effects - takeover)))

    # A valid end state cannot substitute for observing the actual recovery window.
    observed = sum(exit_us < at < takeover for at in complete_samples(run["samples"]))
    if 100 * observed < 95 * max(1, (takeover - exit_us) // PERIOD_US):
        raise ValueError("Inadequate overlap sampling coverage")

    def latencies(rows):
        def stats(partitions):
            return distribution(commits[number - 2] - sent for number, p, _, sent, _ in rows if p in partitions)
        return dict(all=stats(PARTITIONS), lost=stats(lost), retained=stats(retained),
                    partitions=[stats([p]) for p in PARTITIONS])

    return dict(**summary, completeInWindow=observed, overlap=overlap, after=after, cut=cut, uncompleted=0,
                latencyUs=latencies([row for row in first if row[0] in cohort]), streamUs=latencies(first))


def verify(document, pairs=3, control_only=False):
    expect(document, schema=1)
    runs = document.get("runs")
    if type(pairs) is not int or not 1 <= pairs <= 3 or not vector(runs, 1 if control_only else 2 * pairs):
        raise ValueError("Expected one control and one crash per pair, or a single pilot control")
    indexed = {}
    for index, run in enumerate(runs, 1):
        try:
            if not isinstance(run, dict):
                raise ValueError("Expected a run object")
            pair, mode = run["pair"], run["mode"]
            if not integer(pair) or not 1 <= pair <= pairs or mode not in ("control", "crash"):
                raise ValueError("Invalid pair or mode")
            if (pair, mode) in indexed or (control_only and mode != "control"):
                raise ValueError("Repeated or unexpected run")
            first, summary = check_run(run)
            if control_only:
                return dict(schema=1, control=summary)
            indexed[pair, mode] = (run, (first, summary))
        except (KeyError, ValueError) as error:
            raise ValueError(f"Run {index} | {error}") from error
    results = []
    for pair in range(1, pairs + 1):
        crash, (first, _) = indexed[pair, "crash"]
        victim = crash["barrier"]["worker"]
        lost = sorted(crash["before"][victim])
        retained = sorted(set(PARTITIONS) - set(lost))
        exit_us, takeover = crash["exitUs"], crash["takeoverUs"]
        # First sends select the cohort. Using ACKs here would discard the slowest submissions.
        cohort = {row[0] for row in first if exit_us < row[3] < takeover}
        result = dict(pair=pair, victim=victim, lost=lost, retained=retained, exitUs=exit_us,
                      takeoverUs=takeover, assignmentUs=takeover - exit_us,
                      publishedMs=crash["publishedMs"], leaseAtExitMs=crash["leaseAtExitMs"])
        for mode in ("crash", "control"):
            try:
                result[mode] = compare(*indexed[pair, mode], cohort, lost, retained, exit_us, takeover)
            except ValueError as error:
                raise ValueError(f"Pair {pair} {mode} | {error}") from error
        results.append(result)
    return dict(schema=1, pairs=results)


def read_evidence(path):
    def invalid_number(_):
        raise ValueError("Evidence requires integer numbers")

    with path.open("rb") as source:
        raw = source.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("Evidence exceeds 4 MiB")
    return json.loads(raw, object_pairs_hook=unique_fields, parse_float=invalid_number, parse_constant=invalid_number)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--pairs", type=int, default=3, choices=range(1, 4))
    mode.add_argument("--control-only", action="store_true", help="Check one healthy control before a crash")
    parser.add_argument("--summary", type=Path, help="Write verified per-pair measurements as JSON")
    args = parser.parse_args()
    try:
        report = verify(read_evidence(args.path), args.pairs, args.control_only)
        if args.summary:
            if args.summary.resolve() == args.path.resolve():
                raise ValueError("Use a separate summary path")
            args.summary.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n")
        label = "healthy control" if args.control_only else f"{args.pairs} matched pair{'s' if args.pairs != 1 else ''}"
        print(f"PASS | Continuous traffic | {label} | 720 fresh IDs + 72 replays + 1 sentinel per run")
    except (OSError, ValueError, RecursionError) as failure:
        raise SystemExit(f"FAIL | {failure}")
