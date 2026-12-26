"""Stream six fixed windows from the private, single-worker Prometheus. No payloads or labels."""
import http.client
import json
import math
import sys
import time
from urllib.parse import urlencode

# A range selector on the instant endpoint keeps actual scrape times instead of resampling.
FIELDS = {
    "up": "up",
    "lab_outbox_snapshot_up": "snapshotUp",
    "lab_outbox_pending": "pending",
    "lab_outbox_oldest_seconds": "oldestSeconds",
    "lab_directory_failures_total": "directoryFailures",
    "lab_directory_timeouts_total": "directoryTimeouts",
    "lab_readings_quarantined_total": "quarantined",
    "lab_outbox_confirmation_failures_total": "confirmationFailures",
}
QUERY = '{job="enrichment",__name__=~"' + "|".join(FIELDS) + '"}[22s]'
LIMIT = 64 * 1024


def read_matrix():
    client = http.client.HTTPConnection("prometheus", 9090, timeout=4)
    try:
        client.request("GET", "/api/v1/query?" + urlencode({"query": QUERY}))
        response = client.getresponse()
        body = response.read(LIMIT + 1)
        if response.status != 200 or len(body) > LIMIT:
            raise ValueError("Prometheus response unavailable or too large")
        result = json.loads(body)
        if result["status"] != "success" or result["data"]["resultType"] != "matrix" or result.get("warnings"):
            raise ValueError("Incomplete Prometheus response")
        return result["data"]["result"]
    finally:
        client.close()


def scalar(field, value):
    number = float(value)
    if not math.isfinite(number) or number < 0 or number > 2**53 - 1:
        raise ValueError("Invalid measurement")
    if field == "oldestSeconds":
        return number
    if not number.is_integer():
        raise ValueError("Expected a counter or gauge integer")
    if field in ("up", "snapshotUp"):
        if number not in (0, 1):
            raise ValueError("Invalid health flag")
        return bool(number)
    return int(number)


def window(matrix, captured):
    series = {}
    for row in matrix:
        labels = row["metric"]
        field = FIELDS[labels["__name__"]]
        if field in series or labels.get("job") != "enrichment" or labels.get("instance") != "worker:9400":
            raise ValueError("Expected one series from one worker per field")
        series[field] = row["values"][-3:]
    if len(series) != len(FIELDS) or any(len(points) != 3 for points in series.values()):
        return None
    times = [point[0] for point in series["up"]]
    if any([point[0] for point in points] != times for points in series.values()):
        return None  # Never fill a missing point using a different scrape.
    if not all(4 <= b - a <= 6 for a, b in zip(times, times[1:])) or not 0 <= captured - times[-1] <= 10:
        return None
    samples = []
    for i, instant in enumerate(times):
        sample = {key: scalar(key, points[i][1]) for key, points in series.items()}
        if not sample["up"] or not sample["snapshotUp"]:
            return None
        # A scrape can fall between two increments. Never equate a general failure with a timeout.
        if sample["pending"] > 10001 or (not sample["pending"] and sample["oldestSeconds"] > 0):
            return None
        if sample["directoryTimeouts"] > sample["directoryFailures"]:
            return None
        if samples:
            prior = samples[-1]
            if any(sample[k] < prior[k] for k in ("directoryFailures", "directoryTimeouts",
                                                "quarantined", "confirmationFailures")):
                return None
            if sample["directoryTimeouts"] - prior["directoryTimeouts"] > (
                    sample["directoryFailures"] - prior["directoryFailures"]):
                return None
        samples.append({"at": int(instant), **sample})
    return {"capturedAt": int(captured), "samples": samples}


def matches(index, samples):
    first, middle, last = samples
    if index == 0:  # Original 503 and conflicting replay are already in the past.
        return all(s["pending"] == 0 and s["quarantined"] == s["directoryFailures"] == 1
                   and s["directoryTimeouts"] == s["confirmationFailures"] == 0 for s in samples)
    if index == 1:
        return first["confirmationFailures"] == 0 and last["confirmationFailures"] == 1
    if index == 2:
        return (first["confirmationFailures"] == 1 and last["pending"] == 0
                and last["quarantined"] > middle["quarantined"] and last["directoryFailures"] == 1)
    if index == 3:  # The last increment has aged out. Old positive totals are not an incident.
        return all(s["quarantined"] == 13 and s["directoryFailures"] == 1 for s in samples)
    if index == 4:
        return (last["directoryTimeouts"] > middle["directoryTimeouts"] and last["quarantined"] == 13
                and last["directoryFailures"] == 1 + last["directoryTimeouts"])
    return (last["directoryTimeouts"] == 3 and last["directoryFailures"] == 4
            and last["quarantined"] == 14 and first["directoryTimeouts"] < 3
            and first["quarantined"] == 13)


def collect():
    for phase in range(6):
        deadline = time.monotonic() + 80
        while time.monotonic() < deadline:
            data = window(read_matrix(), time.time())
            if data and matches(phase, data["samples"]):
                print(json.dumps(data, separators=(",", ":"), allow_nan=False), flush=True)
                break
            time.sleep(0.5)
        else:
            raise TimeoutError(f"No matching scrape window for checkpoint {phase + 1}")


if __name__ == "__main__":
    if sys.argv[1:] == ["--exercise"]:
        collect()
    elif not sys.argv[1:]:
        # Ad hoc observation has no scenario-specific thresholds or expected labels.
        current = window(read_matrix(), time.time())
        if current is None:
            raise RuntimeError("Need three consistent, healthy scrapes before suggesting a procedure")
        print(json.dumps(current, separators=(",", ":"), allow_nan=False))
    else:
        raise ValueError("Expected no arguments or --exercise")
