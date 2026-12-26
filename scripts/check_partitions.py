"""Reconcile Prometheus detections, broker assignments and the first committed database effects."""
import argparse
import hashlib
import json
from pathlib import Path

from check_continuous import END, PARTITIONS, integer, read_evidence, vector, verify
from partition_scrapes import capture, detect


def require(ok, description):
    if not ok:
        raise ValueError(description)


def inspect(run, paused=False):
    """Require a complete trace. A missing observation must never count as a clean control."""
    start, obs = run["originMs"], run["observation"]
    rows, ticks = obs["scrapes"], obs["evaluations"]
    require(integer(start) and 10**12 <= start < 10**13 and obs["panels"] == 9, "Invalid lab observation")
    require(17 <= len(rows) <= 35 and 85 <= len(ticks) <= 180, "Incomplete interval")
    expected = []
    if run["mode"] == "crash":
        stop = run["exitMs"]
        require(integer(stop) and start <= stop <= start + run["exitUs"] / 1000 + 100,
                "Invalid exit on the Docker clock")
        expected = sorted(run["before"][run["barrier"]["worker"]])
        require(len(expected) == 2, "Expected two transferred partitions")
    else:
        require(run["exitMs"] is None, "Unexpected exit")
    if paused:
        pause = obs["pause"]
        require(vector(pause, 2) and all(map(integer, pause)) and 3000 <= pause[1] - pause[0] <= 5000
                and 29900 <= pause[0] - start <= 36000, "Missing short pause at tick 60")
    else:
        require(obs["pause"] is None, "Unexpected pause")

    active = [r for r in rows if r[0] >= start]
    require(17 <= len(active) and len(rows) - len(active) <= 2 and
            start <= active[0][0] <= start + 6000 and active[-1][0] >= start + 90000,
            "Missing leading or trailing scrapes")
    require(rows[-1][2:] == [END, END], "Observer did not see the final input positions")
    windows, fired = [], {}
    for i, row in enumerate(rows):
        require(vector(row, 4) and integer(row[0]) and integer(row[1])
                and abs(row[0] - row[1] * 1000) <= 1000, "Invalid observer timestamp")
        require(not i or 4000 <= row[0] - rows[i-1][0] <= 6000, "Missing raw scrape")
        if i >= 2:
            group = rows[i-2:i+1]
            hit = detect(group)
            windows.append((group, hit))
            for p in hit:
                fired.setdefault(p, row[0])
    require(sorted(fired) == expected, "Reference detector and ownership disagree")
    require(start <= ticks[0][0] <= start + 2000 and ticks[-1][0] >= rows[-1][0],
            "Incomplete evaluation timeline")
    first, all_at, last = {}, None, None
    for i, (ms, ready, parts, unavailable) in enumerate(ticks):
        require(integer(ms) and (not i or 900 <= ms - ticks[i-1][0] <= 1100),
                "Missing or repeated rule evaluation")
        require(type(ready) is int and ready in (0, 1) and type(unavailable) is bool
                and isinstance(parts, list) and all(integer(p) for p in parts)
                and parts == sorted(set(parts)), "Invalid rule result")
        if ms >= rows[2][0] + 2000:
            require(not unavailable, "Observation became unavailable")
        require(not parts or (ready and not unavailable), "Alert without valid offsets")
        for p in parts:
            require(p in expected, "False alert on a retained partition or a control")
            first.setdefault(p, ms)
        if parts:
            # Reject even a single late or premature firing. A just-ingested scrape can
            # replace the previous decision up to four seconds after its own timestamp.
            require(any(parts == hit and group[-1][0] <= ms
                        and (j + 1 == len(windows) or ms < windows[j+1][0][-1][0] + 4000)
                        for j, (group, hit) in enumerate(windows)),
                    "Alert outside its eligible observation window")
            last = ms
            if parts == expected and all_at is None:
                all_at = ms
    require(ticks[-1][1:] == [1, [], False], "Alert is still active")
    require(sorted(first) == expected, "Prometheus and assignments disagree")
    # At least one successful evaluation of each measured window. During ingestion a
    # rule may still see the preceding scrape, so allow a bounded evaluation delay.
    for group, hit in windows:
        at = group[-1][0]
        if at + 4000 <= ticks[-1][0]:
            require(any(at <= t <= at + 4000 and valid and parts == hit
                        for t, valid, parts, down in ticks if not down), "Window never evaluated correctly")
    result = dict(scrapes=len(rows), evaluations=len(ticks), episode=expected,
                  unavailableTicks=sum(int(t[3]) for t in ticks),
                  stallTicks=sum(1 for t in ticks if t[2]),
                  peakLag=[max(r[2][p] - r[3][p] for r in rows) for p in PARTITIONS],
                  firstAlertMs=None, allAlertMs=None, lastFiringMs=None, resolvedMs=None,
                  verifiedEffects=run["counter"], endLag=run["lag"])
    if expected:
        require(all_at is not None and stop < min(first.values()) <= all_at,
                "No simultaneous post-exit alert for both affected partitions")
        require(0 < all_at - stop <= 20000, "Missed the lab detection budget of 20 s")
        require(all_at < start + run["takeoverUs"] / 1000, "Alert after observed takeover")
        for p in expected:
            require(0 <= first[p] - fired[p] <= 4000, "Alert time disagrees with the first eligible scrape")
        resolved = next(t for t, ready, parts, down in ticks if t > last and ready and not parts and not down)
        result.update(firstAlertMs=min(first.values()) - stop, allAlertMs=all_at - stop,
                      lastFiringMs=last - stop, resolvedMs=resolved - stop)
    if paused:
        result["pauseMs"] = obs["pause"][1] - obs["pause"][0]
    return result, windows


def verify_live(folder, pair, engine, run, windows):
    raw = (folder / f"live-{pair}.json").read_bytes()
    doc = read_evidence(folder / f"live-{pair}.json")
    report = read_evidence(folder / f"live-{pair}-{engine}.json")
    require(len(raw) <= 65536 and doc.get("version") == 2 and vector(doc["windows"], 1),
            "Invalid live envelope")
    actual = doc["windows"][0]
    at = actual["capturedAt"]
    require(integer(at), "Invalid capture timestamp")
    matches = [(group[-1][0], parts) for group, parts in windows if parts and capture(group, at) == actual]
    require(len(matches) == 1 and 0 <= at - actual["samples"][-1]["at"] <= 10,
            "Live input did not match a fresh, firing window")
    last_ms, hit = matches[0]
    require(any(max(last_ms, at * 1000 - 3000) <= ms < (at + 1) * 1000
                and ready and not down and parts == hit
                for ms, ready, parts, down in run["observation"]["evaluations"]),
            "No matching firing tick for the live input")
    require(run["exitMs"] // 1000 <= at <= (run["originMs"] + run["takeoverUs"] / 1000) // 1000,
            "Live capture outside the incident")
    name = "qwen3:4b-instruct" if engine == "qwen3" else "rules-v1"
    require(set(doc) == {"version", "windows"} and set(report) == {
        "inputSha256", "implementation", "mode", "engineCalls", "failedCalls", "predictions"
    }, "Unexpected fields in live input or report")
    require(report["inputSha256"] == hashlib.sha256(raw).hexdigest() and report["mode"] == "LIVE"
            and report["implementation"] == name and report["engineCalls"] == 1 and report["failedCalls"] == 0
            and vector(report["predictions"], 1), "Inconsistent live report or implementation")
    prediction = report["predictions"][0]
    decision = prediction["decision"]
    require(set(prediction) == {"window", "assessmentMicros", "decision"} and set(decision) == {
        "runbook", "reason", "signal", "partitions", "routed", "engineRunbook", "humanReviewRequired"
    }, "Unexpected live decision fields")
    require(integer(prediction["window"]) and prediction["window"] == 1 and integer(prediction["assessmentMicros"])
            and prediction["assessmentMicros"] > 0
            and decision["routed"] is True and decision["humanReviewRequired"] is True
            and decision["partitions"] == hit, "Unsafe or mismatched live decision")
    if decision["runbook"] == "QUEUE_BACKLOG":
        require(decision["signal"] == "PARTITION_STALL" and decision["reason"] == "SUGGESTED"
                and decision["engineRunbook"] == "QUEUE_BACKLOG", "Unsupported runbook")
    else:
        other = {"DB_POOL", "DB_LOCKS", "DEAD_LETTER", "UPSTREAM_TIMEOUT",
                 "RATE_LIMIT", "BAD_RELEASE", "CONFIG_DRIFT"}
        proposed, signal = decision["engineRunbook"], decision["signal"]
        valid_review = ((signal in ("STALE", "INVALID_TIMING") and proposed in other | {"QUEUE_BACKLOG", "REVIEW"})
                        or (signal == "DISAGREEMENT" and proposed in other)
                        or (signal == "PARTITION_STALL" and proposed == "REVIEW"))
        require(engine == "qwen3" and decision["runbook"] == "REVIEW"
                and decision["reason"] == "NEEDS_CONTEXT" and valid_review,
                "Expected a guarded recommendation")
    return dict(engine=name, inputSha256=report["inputSha256"], signal=decision["signal"],
                runbook=decision["runbook"],
                partitions=hit, assessmentMicros=prediction["assessmentMicros"])


def assess(doc, folder, worker="both", skip_pause=False, engine=None):
    leads = ["worker-a", "worker-b"] if worker == "both" else [worker]
    traffic = verify(doc, pairs=len(leads))
    require([(r["pair"], r["mode"]) for r in doc["runs"]] ==
            [(i, mode) for i in range(1, len(leads) + 1) for mode in ("control", "crash")],
            "Unexpected order of paired runs")
    require(len(traffic["pairs"]) == len(leads) and (doc["pause"] is None) == skip_pause,
            "Missing expected scenario")
    summary, replay, labels = [], [], []
    for pair, role in enumerate(leads, 1):
        for mode in ("control", "crash"):
            run = next(r for r in doc["runs"] if (r["pair"], r["mode"]) == (pair, mode))
            info, windows = inspect(run)
            if mode == "crash":
                require(run["barrier"]["worker"] == role, "Different publisher at the gate")
                if engine:
                    info["live"] = verify_live(folder, pair, engine, run, windows)
                # Preserve onset and recovery, without using the owner's identity to select partitions.
                selection = [next(w for w in windows if w[1]), windows[-1]]
            else:
                selection = [windows[len(windows) // 2]]
            summary.append(dict(lead=role, mode=mode, **info))
            for group, parts in selection:
                replay.append(capture(group, group[-1][1]))
                labels.append(parts)
    if not skip_pause:
        paused = doc["pause"]
        verify({"schema": 1, "runs": [paused]}, control_only=True)
        info, windows = inspect(paused, paused=True)
        start = paused["observation"]["pause"][0]
        group, parts = min(windows, key=lambda w: abs(w[0][1][0] - start))
        replay.append(capture(group, group[-1][1]))
        labels.append(parts)
        summary.append(dict(lead="worker-a", mode="pause", **info))
    return {"version": 2, "windows": replay}, {"schema": 1, "runs": summary, "replayPartitions": labels}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("--pilot", action="store_true")
    parser.add_argument("--skip-pause", action="store_true")
    parser.add_argument("--live", choices=("rules", "qwen3"))
    parser.add_argument("--worker", choices=("worker-a", "worker-b", "both"), default="both")
    parser.add_argument("--write", action="store_true", help="Produce the derived files instead of comparing them")
    options = parser.parse_args()
    doc = read_evidence(options.path)
    if options.pilot:
        verify(doc, control_only=True)
        inspect(doc["runs"][0])
        print("PASS | control | no partition alerts")
        return
    folder = options.path.parent
    replay, summary = assess(doc, folder, options.worker, options.skip_pause, options.live)
    for name, data in [("windows", replay), ("summary", summary)]:
        path = folder / (name + ".json")
        if path.resolve() == options.path.resolve():
            raise ValueError("Input cannot be a derived file")
        if options.write:
            path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf8", newline="\n")
        else:
            require(read_evidence(path) == data, "Stored " + name + " does not match measured data")
    for case in summary["runs"]:
        print("PASS |", case["lead"], case["mode"], "| affected", case["episode"],
              "| time to all (ms)", case["allAlertMs"], "| unique effects", case["verifiedEffects"])


if __name__ == "__main__":
    try:
        main()
    except (OSError, KeyError, TypeError, ValueError, IndexError, RecursionError, StopIteration) as failure:
        raise SystemExit(f"FAIL | {failure}")
