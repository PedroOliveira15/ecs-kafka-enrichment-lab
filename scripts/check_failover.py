"""Recheck the two-worker Kafka experiment offline using only the standard library."""
import argparse
import hashlib
import json
from pathlib import Path
from statistics import median


SEED = 4217
WORKERS = {"worker-a", "worker-b"}
ONCE = "1" * 1000  # Multiplicities in order from fail-0001 through fail-1000.


def workload():
    """Rebuild the input digest and end offsets independently of the probe."""
    digest = hashlib.sha256()
    end = [1, 0, 0, 0]  # Exclude the warm-up record.
    replays = [1 + (SEED + 73 * j) % 1000 for j in range(100)]
    for i in [*range(1, 1001), *replays]:
        partition = (i - 1) % 4
        key = f"fail-{i:04d}"
        reading = dict(eventId=key, deviceId="ONT-07", latencyMs=20 + (SEED + 37 * i) % 200)
        body = json.dumps(reading, separators=(",", ":"))
        digest.update(f"{partition}\t{key}\t{body}\n".encode())
        end[partition] += 1
    return digest.hexdigest(), end


def expect(row, **fields):
    """Compare scalar fields and integer vectors, keeping JSON booleans distinct from 0 and 1."""
    if not isinstance(row, dict):
        raise ValueError("Expected a JSON object")
    for key, value in fields.items():
        if key not in row or type(row[key]) is not type(value) or row[key] != value:
            raise ValueError(f"Missing or inconsistent {key}")
        if isinstance(value, list) and any(type(x) is not int for x in row[key]):
            raise ValueError(f"Expected integers in {key}")


def assignments(owners, workers):
    if not isinstance(owners, dict) or owners.keys() != workers:
        raise ValueError("Unexpected group members")
    partitions = []
    for assigned in owners.values():
        if not isinstance(assigned, list) or not assigned or any(type(p) is not int for p in assigned):
            raise ValueError("Each member must own input partitions")
        partitions.extend(assigned)
    if sorted(partitions) != [0, 1, 2, 3]:
        raise ValueError("Expected exclusive ownership of all four partitions")


def check_crash(run):
    barrier = run["barrier"]
    expect(barrier, eventId="fail-0001", attempt=1, partition=0, offset=1, unpublished=True)
    victim = barrier["worker"]
    if not isinstance(victim, str) or victim not in WORKERS:
        raise ValueError("Unknown worker at the barrier")
    assignments(run["after"], WORKERS - {victim})
    # After takeover, the probe sends four new IDs before completing the workload.
    partition = min(run["before"][victim])
    first_new_id = 5 if partition == 0 else partition + 1
    expect(run["fresh"], partition=partition, offset=2 if partition == 0 else 0,
           eventId=f"fail-{first_new_id:04d}")
    expect(run, exitCode=137, sentinelAttempts=2, output="2" + ONCE[1:])
    offsets = run["sentinelOffsets"]
    if (not isinstance(offsets, list) or len(offsets) != 2 or any(type(x) is not int for x in offsets)
            or offsets[0] != barrier["offset"] or not offsets[0] < offsets[1] <= 1001):
        raise ValueError("Expected two distinct sentinel offsets in the measured output")

    lease, remaining = barrier["leaseMs"], run["leaseAtExitMs"]
    assignment, published = run["assignmentMs"], run["publishedMs"]
    if any(type(ms) is not int for ms in (lease, remaining, assignment, published)):
        raise ValueError("Expected integer milliseconds")
    # Both intervals start at process exit. Reassignment may finish on either side of confirmation.
    if not 0 < remaining <= lease <= 45000 or published < remaining or assignment <= 0:
        raise ValueError("Inconsistent lease or recovery measurements")


def verify(document, pairs=3):
    expect(document, schema=1)
    runs = document.get("runs")
    if type(pairs) is not int or pairs < 1 or not isinstance(runs, list) or len(runs) != 2 * pairs:
        raise ValueError("Expected one control and one crash per pair")
    digest, end = workload()
    seen = set()
    crashes = []
    for index, run in enumerate(runs, 1):
        try:
            expect(run, seed=SEED, workloadSha256=digest, inputStart=[1, 0, 0, 0], inputEnd=end,
                   committed=end, lag=[0] * 4, pending=0, dlq=0, counter=1000, unexpected=0,
                   receipts=ONCE, effects=ONCE, samePayload=True)
            pair, mode = run["pair"], run["mode"]
            if type(pair) is not int or not 1 <= pair <= pairs or mode not in ("control", "crash"):
                raise ValueError("Invalid pair or mode")
            if (pair, mode) in seen:
                raise ValueError("Repeated run in pair")
            seen.add((pair, mode))
            assignments(run["before"], WORKERS)
            if mode == "control":
                expect(run, exitCode=None, sentinelAttempts=1, sentinelOffsets=[1], output=ONCE,
                       barrier=None, fresh=None, leaseAtExitMs=None, assignmentMs=None, publishedMs=None)
                assignments(run["after"], WORKERS)
                if run["before"] != run["after"]:
                    raise ValueError("Control assignments changed")
            else:
                check_crash(run)
                crashes.append(run)
        except (KeyError, ValueError) as error:
            raise ValueError(f"Run {index} | {error}") from error

    def times(field):
        values = [run[field] for run in crashes]
        return f"{median(values)} / {max(values)}"

    return (f"PASS | Failover | {pairs} matched pair{'s' if pairs != 1 else ''} | median / worst (ms) | "
            f"assignment {times('assignmentMs')} | SQL confirmation {times('publishedMs')}")


def unique_fields(items):
    row = dict(items)
    if len(row) != len(items):
        raise ValueError("Duplicate JSON field")
    return row


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("--pairs", type=int, default=3)
    args = parser.parse_args()
    try:
        data = json.loads(args.path.read_bytes(), object_pairs_hook=unique_fields)
        print(verify(data, args.pairs))
    except (OSError, ValueError) as failure:
        raise SystemExit(f"FAIL | {failure}")
