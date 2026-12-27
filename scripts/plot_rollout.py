"""Plot verified send-to-effect timing for the three local Kafka release trials."""

import argparse
from html import escape
from math import ceil
from pathlib import Path

from check_rollout import COUNT, STEP, TICKS, Delivery, read_evidence, verify


INK, MUTED, GRID = "#112f43", "#435d70", "#d6e1e8"
TEAL, RUST, PURPLE = "#00736d", "#b04415", "#5646a3"
SECOND = 1_000_000


def duration(us):
    if us >= 1_000 * SECOND:
        return f"{us / SECOND:.3g} s"
    if us >= SECOND:
        return f"{us / SECOND:.3f} s"
    return f"{us / 1_000:.1f} ms"


def vertical_step(peak):
    """Three equal intervals, rounded up to simple tick labels in seconds."""
    unit = SECOND // 10
    while peak > 3 * 5 * unit:
        unit *= 10
    return next(n * unit for n in (1, 2, 3, 4, 5) if 3 * n * unit >= peak)


def render(document):
    report = verify(document)
    canary = document["runs"][2]
    times = canary["timelineUs"]
    owners = canary["candidateOwners"]
    series = [[Delivery(*row) for row in run["traffic"]["rows"]] for run in document["runs"]]
    peaks = [max(r.effect - r.send for r in rows) for rows in series]
    span = max(TICKS * STEP, max(rows[-1].send for rows in series))
    span = 15 * SECOND * ceil(span / (15 * SECOND))
    baseline_step = vertical_step(max(peaks[:2]))
    budget = report["budgetUs"] // SECOND
    out = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="1120" height="778" viewBox="0 0 1120 778" '
        'role="img" aria-labelledby="title description">',
        '<title id="title">Reading latency during a Kafka rollback</title>',
        '<desc id="description">Two controls share a vertical scale. The lower plot uses its own scale. '
        f'Peak latency was {duration(peaks[0])} in the control, {duration(peaks[1])} during clean restarts '
        f'and {duration(peaks[2])} with the paused canary. Each run ended with {COUNT} unique effects.</desc>',
        '<rect width="1120" height="778" fill="#fff"/>',
        '<g font-family="Segoe UI, DejaVu Sans, sans-serif">',
    ]

    def text(x, y, value, size=16, color=INK, weight=400, align="start"):
        out.append(f'<text x="{x:g}" y="{y:g}" text-anchor="{align}" font-size="{size}" '
                   f'font-weight="{weight}" fill="{color}">{escape(str(value))}</text>')

    def line(x, y, x2, y2, color=GRID, width=1, dash=""):
        pattern = f' stroke-dasharray="{dash}"' if dash else ""
        out.append(f'<path d="M{x:.2f} {y:g} L{x2:.2f} {y2:g}" stroke="{color}" '
                   f'stroke-width="{width}"{pattern}/>')

    def plot(rows, left, right, top, height, step, fault=False):
        def x(us):
            return left + us / span * (right - left)

        def y(us):
            return top + height * (1 - us / (3 * step))

        if fault:
            start, end = x(times["watch"]), x(times["trigger"])
            out.append(f'<rect x="{start:.2f}" y="{top}" width="{end - start:.2f}" '
                       f'height="{height}" fill="#f0edfc"/>')
            line(end, top, end, top + height, PURPLE, 2.2, "7 5")
        for n in range(4):
            value = n * step
            line(left, y(value), right, y(value))
            text(left - 11, y(value) + 5, f"{value / SECOND:g} s", 15, MUTED, align="end")
        for t in range(0, span // SECOND + 1, 15):
            text(x(t * SECOND), top + height + 23, t, 15, MUTED, align="middle")

        def dots(lanes, color):
            out.append(f'<g fill="{color}" fill-opacity="0.72">')
            for row in rows:
                if row.partition in lanes:
                    out.append(f'<circle cx="{x(row.send):.2f}" cy="{y(row.effect - row.send):.2f}" r="2.6"/>')
            out.append('</g>')

        if fault:
            dots(owners["worker-a"], TEAL)
            dots(owners["worker-b"], RUST)
        else:
            dots(range(4), TEAL)

    text(36, 44, "Reading latency during a Kafka rollback", 29, INK, 700)
    text(36, 76, f"{COUNT} readings per run. Each dot shows the time from first send to PostgreSQL commit confirmation.",
         17, MUTED)
    for i, name in enumerate(("Healthy control", "Two clean restarts")):
        left = 36 + i * 547
        text(left, 122, name, 21, INK, 700)
        text(left + 484, 122, "Peak " + duration(peaks[i]), 17, TEAL, 600, "end")
        plot(series[i], left + 56, left + 478, 145, 102, baseline_step)

    line(36, 290, 1084, 290)
    text(36, 327, "Paused canary and rollback", 22, INK, 700)
    text(414, 327, "Independent latency scale", 15, MUTED)
    text(1084, 327, "Peak " + duration(peaks[2]), 18, INK, 700, "end")
    for left, worker, label, color in ((36, "worker-b", "Canary C", RUST), (332, "worker-a", "Reader B", TEAL)):
        lanes = " + ".join(f"P{i}" for i in owners[worker])
        out.append(f'<circle cx="{left + 6}" cy="357" r="5.5" fill="{color}"/>')
        text(left + 21, 363, f"{label} at the gate · {lanes}", 16, color, 600)
    line(656, 357, 688, 357, PURPLE, 2.5, "7 5")
    text(699, 363, "Rollback triggered at " + duration(times["trigger"]), 16, PURPLE, 600)
    plot(series[2], 92, 1061, 388, 171, vertical_step(peaks[2]), fault=True)
    text(560, 610, "First send in seconds from traffic start", 16, INK, 600, "middle")

    out.append('<rect x="36" y="627" width="1048" height="82" rx="6" fill="#edf5f5"/>')
    for x in (375, 743):
        line(x, 640, x, 696, "#bfd6d6")
    for x, label, key in ((206, "Canary stopped", "removed"), (559, "Queued effects committed", "drained"),
                          (914, "Both B readers assigned", "restored")):
        text(x, 660, "+" + duration(times[key] - times["trigger"]), 22, INK, 700, "middle")
        text(x, 689, label, 16, MUTED, 600, "middle")

    text(36, 735, f"The shaded window checks for a reading still pending at least {budget} s after its Kafka ACK.", 16, MUTED)
    text(36, 759, "Intervals start at the trigger. The queue covers IDs acknowledged before the new field was disabled.",
         16, MUTED)
    return "\n".join(out + ["</g>", "</svg>"]) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--output", type=Path)
    target.add_argument("--check", type=Path)
    args = parser.parse_args()
    try:
        svg = render(read_evidence(args.source))
        if args.check:
            if args.check.read_text(encoding="utf-8") != svg:
                raise ValueError("Chart differs from the checked rollout evidence")
            print("PASS | Rollout chart matches the three verified trials")
        else:
            if args.output.suffix != ".svg" or (args.output.exists() and args.output.samefile(args.source)):
                raise ValueError("Use a separate .svg output file")
            args.output.write_text(svg, encoding="utf-8", newline="\n")
    except (OSError, ValueError, RecursionError) as error:
        raise SystemExit(f"FAIL | {error}")
