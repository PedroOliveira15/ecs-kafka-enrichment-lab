"""Allowlisted Prometheus reads from the disposable network. No Kafka messages or model calls."""
from base64 import b64encode
from collections import defaultdict
from decimal import Decimal
import http.client
import json
import math
import os
import sys
import time
from urllib.parse import urlencode


SOURCE = {"job": "partition-observer", "instance": "partition-observer:9405"}
HEALTH = ("up", "lab_kafka_snapshot_up", "lab_kafka_sample_timestamp_seconds")
OFFSETS = ("lab_kafka_end_offset", "lab_kafka_committed_offset", "lab_kafka_lag_records")
READY = "lab_kafka:window_ready"
STALL = "KafkaInputPartitionStalled"
UNKNOWN = "KafkaPartitionObservationUnavailable"
SELECTOR = '{__name__=~"' + "|".join(HEALTH + OFFSETS + (READY, "ALERTS")) + '"}'
MAX_RESPONSE = 512 * 1024


class Waiting(Exception):
    """A scrape or a rule evaluation has not arrived yet."""


def get(path, *, dashboard=False):
    conn = http.client.HTTPConnection("grafana" if dashboard else "prometheus",
                                      3000 if dashboard else 9090, timeout=4)
    try:
        headers = {}
        if dashboard:
            token = b64encode(("lab:" + os.environ["LAB_GRAFANA_PASSWORD"]).encode()).decode()
            headers["Authorization"] = "Basic " + token
        conn.request("GET", path, headers=headers)
        response = conn.getresponse()
        raw = response.read(MAX_RESPONSE + 1)
        if len(raw) > MAX_RESPONSE or response.status != 200:
            raise RuntimeError("Monitoring response unavailable or too large")
        return json.loads(raw)
    finally:
        conn.close()


def query(expr, dashboard=False):
    prefix = "/api/datasources/proxy/uid/lab-prometheus" if dashboard else ""
    result = get(prefix + "/api/v1/query?" + urlencode({"query": expr}), dashboard=dashboard)
    expected = "vector" if dashboard else "matrix"
    if result["status"] != "success" or result["data"]["resultType"] != expected or result.get("warnings"):
        raise ValueError("Incomplete Prometheus response")
    return result["data"]["result"]


def check_dashboard():
    document = get("/api/dashboards/uid/ecs-partitions", dashboard=True)["dashboard"]
    panels = document["panels"]
    if len(panels) != 9:
        raise ValueError("Unexpected dashboard layout")
    for panel in panels:
        if not panel["targets"]:
            raise ValueError("Panel without query")
        for target in panel["targets"]:
            rows = query(target["expr"], dashboard=True)
            if not rows or any(not math.isfinite(float(s["value"][1])) for s in rows):
                raise Waiting("Missing Grafana result")
    return len(panels)


def exact(value):
    n = Decimal(str(value))
    if not n.is_finite() or n < 0 or n > 2**53 - 1 or n != n.to_integral_value():
        raise ValueError("Expected an exact non-negative integer")
    return int(n)


def parse(matrix):
    """Return one tuple per original scrape and one per actual rule evaluation."""
    samples, alarms, readiness, unknown = defaultdict(dict), defaultdict(list), {}, set()
    seen = set()
    for entry in matrix:
        labels = dict(entry["metric"])
        name = labels.pop("__name__")
        part = labels.pop("partition", None)
        if part is not None and part not in ("0", "1", "2", "3"):
            raise ValueError("Unexpected partition")
        if name == "ALERTS":
            kind = labels.pop("alertname")
            state = labels.pop("alertstate")
            if state == "pending":
                continue
            if state != "firing" or kind not in (STALL, UNKNOWN) or (kind == STALL) != (part is not None):
                raise ValueError("Unexpected alert")
            if labels != ({**SOURCE, "severity": "warning"} if kind == STALL else {"severity": "warning"}):
                raise ValueError("Unexpected alert source")
            name = kind
        elif name == READY:
            if labels or part is not None:
                raise ValueError("Expected global readiness")
        elif labels != SOURCE or name not in HEALTH + OFFSETS or (name in OFFSETS) != (part is not None):
            raise ValueError("Unexpected measurement")
        key = (name, part)
        if key in seen:
            raise ValueError("Repeated series")
        seen.add(key)
        prior = -1
        for seconds, value in entry["values"]:
            ms = exact(Decimal(str(seconds)) * 1000)
            n = exact(value)
            if ms <= prior or (name in (*HEALTH[:2], READY) and n not in (0, 1)):
                raise ValueError("Invalid measurement sequence")
            prior = ms
            if name == READY:
                readiness[ms] = n
            elif name in (STALL, UNKNOWN):
                if n != 1:
                    raise ValueError("Unexpected alert state")
                if name == STALL:
                    alarms[ms].append(int(part))
                else:
                    unknown.add(ms)
            else:
                samples[ms][key] = n
    if not (set(alarms) | unknown) <= set(readiness):
        raise Waiting("Rules not yet aligned")
    ticks = [[ms, ready, sorted(alarms[ms]), ms in unknown] for ms, ready in sorted(readiness.items())]
    return samples, ticks


def aligned(samples, ms):
    row = samples[ms]
    if not all(row.get((k, None)) == 1 for k in HEALTH[:2]):
        raise Waiting("Unknown observer health")
    try:
        at = row[HEALTH[2], None]
        end, saved, lag = [[row[k, str(p)] for p in range(4)] for k in OFFSETS]
    except KeyError as exc:
        raise Waiting("Partial snapshot") from exc
    if not -1000 <= at * 1000 - ms <= 1000:
        raise ValueError("Unexpected observer clock")
    if lag != [e - c for e, c in zip(end, saved)]:
        raise ValueError("Inconsistent lag")
    return [ms, at, end, saved]


def capture(rows, now):
    return {"capturedAt": int(now), "samples": [
        {"at": at, "up": True, "end": e, "committed": c} for _, at, e, c in rows]}


def detect(rows):
    """Reference detector. No fault identity, trigger, ownership or final state as input."""
    if len(rows) != 3:
        raise ValueError("Need three snapshots")
    for _, at, end, saved in rows:
        if type(at) is not int or at < 0 or not all(isinstance(v, list) and len(v) == 4 for v in (end, saved)):
            raise ValueError("Incomplete observation")
        for e, c in zip(end, saved):
            if type(e) is not int or type(c) is not int or not 0 <= c <= e <= 2**53 - 1:
                raise ValueError("Invalid offset")
    for a, b in zip(rows, rows[1:]):
        if not 4 <= b[1] - a[1] <= 6:
            raise ValueError("Missed observation")
        if any(x > y for x, y in zip(a[2] + a[3], b[2] + b[3])):
            raise ValueError("Offset regression")
    a, b, c = rows
    return [p for p in range(4) if a[2][p] < b[2][p] < c[2][p]
            and a[3][p] == b[3][p] == c[3][p] and c[2][p] - c[3][p] >= 10]


def live(matrix, now):
    samples, ticks = parse(matrix)
    if len(samples) < 3 or not ticks:
        raise Waiting("Need three snapshots and a rule evaluation")
    evaluation, ready, fired, unavailable = ticks[-1]
    if not fired or not ready or unavailable or not 0 <= now * 1000 - evaluation <= 3000:
        raise Waiting("No current partition alert")
    # Use the latest actual scrape, not query_range steps or a replay of a former alert.
    rows = [aligned(samples, ms) for ms in sorted(samples)[-3:]]
    if not 0 <= now - rows[-1][1] <= 10 or rows[-1][0] > evaluation:
        raise Waiting("Waiting for the next evaluation")
    if detect(rows) != fired:
        raise Waiting("Current offsets and firing partitions are not aligned")
    return {"version": 2, "windows": [capture(rows, now)]}


def history(matrix, origin, now, final_end):
    samples, ticks = parse(matrix)
    rows = [aligned(samples, ms) for ms in sorted(samples) if ms >= origin]
    ticks = [t for t in ticks if t[0] >= origin]
    if len(rows) < 3 or not ticks or ticks[-1][0] < rows[-1][0] or now * 1000 - rows[-1][0] > 10000:
        raise Waiting("Incomplete observation")
    if (rows[-1][0] < origin + 90_000 or rows[-1][2:] != [final_end, final_end]
            or ticks[-1][1:] != [1, [], False]):
        raise Waiting("Waiting for a healthy, drained tail")
    # A window ending early in the trial can legitimately span the clock origin.
    # Keep at most two contiguous pre-roll samples. Never skip across a gap.
    for ms in sorted((t for t in samples if t < origin), reverse=True)[:2]:
        try:
            prev = aligned(samples, ms)
        except Waiting:
            break
        if not 4 <= rows[0][1] - prev[1] <= 6:
            break
        rows.insert(0, prev)
    return {"scrapes": rows, "evaluations": ticks}


def collect(origin=None, final_end=None):
    deadline = time.monotonic() + 35
    while True:
        try:
            data = query(SELECTOR + ("[25s]" if origin is None else "[240s]"))
            if origin is None:
                return live(data, time.time())
            archive = history(data, origin, time.time(), final_end)
            archive["panels"] = check_dashboard()
            return archive
        except Waiting:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.35)


if __name__ == "__main__":
    if sys.argv[1:] == ["--live"]:
        result = collect()
    elif len(sys.argv) == 4 and sys.argv[1] == "--history":
        final = [exact(n) for n in sys.argv[3].split(",")]
        if len(final) != 4:
            raise SystemExit("Expected four final offsets")
        result = collect(int(sys.argv[2]), final)
    else:
        raise SystemExit("Expected --live or --history <origin epoch ms> <final offsets>")
    print(json.dumps(result, separators=(",", ":"), allow_nan=False))
