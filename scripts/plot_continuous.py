"""Render measured lag and matched latency. Only validated numeric data enters the SVG."""

import argparse
from html import escape
from math import ceil
from pathlib import Path

from check_continuous import PERIOD_US, read_evidence, verify


INK, MUTED, GRID = "#132f44", "#435e70", "#d2dfe6"
MOVED, KEPT, WINDOW = "#b24816", "#086f73", "#fff0d6"


def lag_series(samples, group):
    """A missing member leaves a gap instead of an understated maximum."""
    for at, end, saved in samples:
        values = [(end[p], saved[p]) for p in group]
        unknown = any(high is None or low is None for high, low in values)
        yield at / 1_000_000, None if unknown else max(high - low for high, low in values)


def line_path(series, x, y):
    path = []
    command = "M"
    previous_slot = -1
    for when, value in series:
        slot = round(when * 1_000_000) // PERIOD_US
        if slot > previous_slot + 1:
            command = "M"
        previous_slot = slot
        if value is None:
            command = "M"
            continue
        path.append(f"{command}{x(when):.1f} {y(value):.1f}")
        command = "L"
    return " ".join(path)


def seconds(micros):
    return f"{micros / 1_000_000:.3f} s" if micros >= 1_000_000 else f"{micros / 1000:.1f} ms"


def render(data, pairs=3):
    summary = verify(data, pairs)["pairs"]
    crashes = {run["pair"]: run for run in data["runs"] if run["mode"] == "crash"}
    # Use the same axes across every matched pair, including the last complete sample.
    duration = max(pair["crash"]["lag"]["lastUs"] for pair in summary)
    span = 10 * ceil(duration / 10_000_000)
    peak = max(max(pair["crash"]["lag"]["peak"]) for pair in summary)
    upper = max(20, 20 * ceil(peak / 20))
    width = 1200
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="600" '
        f'viewBox="0 0 {width} 600" role="img" aria-labelledby="title desc">',
        '<title id="title">Kafka input lag and time to first committed effect</title>',
        '<desc id="desc">Each panel follows one crash. The shaded interval starts at observed '
        'worker exit and ends at observed stable ownership. Below, the healthy control and '
        'crash columns compare the same fresh reading IDs in each partition group.</desc>',
        '<rect width="100%" height="100%" fill="#fff"/>',
        '<g font-family="Arial, Helvetica, sans-serif">',
    ]

    def label(x, y, value, size=17, color=INK, weight=400, align="start"):
        out.append(f'<text x="{x:g}" y="{y:g}" text-anchor="{align}" font-size="{size}" '
                   f'font-weight="{weight}" fill="{color}">{escape(str(value))}</text>')

    def rule(x, y, right, color=GRID):
        out.append(f'<path d="M{x:g} {y:g} H{right:g}" stroke="{color}"/>')

    label(30, 39, "Kafka input lag during worker recovery", 29, weight=700)
    label(30, 70, "Highest sampled lag in each partition group, in records", 18, MUTED)
    out.append(f'<rect x="30" y="92" width="27" height="16" fill="{WINDOW}" stroke="#c9a367"/>')
    label(68, 106, "Observed exit to stable ownership", 17)
    for start, color, dash, title in [(410, MOVED, "", "Reassigned partitions"),
                                       (696, KEPT, ' stroke-dasharray="7 4"', "Retained partitions")]:
        out.append(f'<path d="M{start} 100 h33" stroke="{color}" stroke-width="3.5"{dash}/>')
        label(start + 44, 106, title)
    label(1170, 106, "LOCAL DOCKER", 15, MUTED, 700, "end")
    rule(30, 126, 1170)

    panel = width // pairs
    for i, pair in enumerate(summary):
        left, right = i * panel + 30, (i + 1) * panel - 30
        start, top, bottom = left + 42, 190, 367

        def x(t):
            return start + t / span * (right - start)

        def y(lag):
            return bottom - lag / upper * (bottom - top)

        label(left, 159, f'Pair {pair["pair"]}', 20, weight=700)
        label(right, 159, f'{seconds(pair["assignmentUs"])} observed', 16, MUTED, align="end")
        begin, end = x(pair["exitUs"] / 1e6), x(pair["takeoverUs"] / 1e6)
        out.append(f'<rect x="{begin:.1f}" y="{top}" width="{end - begin:.1f}" '
                   f'height="{bottom - top}" fill="{WINDOW}"/>')
        for n in range(5):
            value = upper * n // 4
            rule(start, y(value), right)
            label(start - 10, y(value) + 5, value, 15, MUTED, align="end")
            label(x(span * n / 4), bottom + 24, f"{span * n / 4:g}", 15, MUTED, align="middle")
        samples = crashes[pair["pair"]]["samples"]
        for key, color, dash in [("lost", MOVED, ""), ("retained", KEPT, ' stroke-dasharray="7 4"')]:
            path = line_path(lag_series(samples, pair[key]), x, y)
            out.append(f'<path d="{path}" stroke="{color}" fill="none" stroke-width="3" '
                       f'stroke-linejoin="round"{dash}/>')
        rule(left, 410, right)
        label(left, 438, "p95 by group", 16, MUTED, 700)
        label(right - 110, 438, "Control", 16, MUTED, 700, "end")
        label(right, 438, "Crash", 16, MUTED, 700, "end")
        for row, key, group, color in [(470, "lost", "Reassigned", MOVED), (504, "retained", "Retained", KEPT)]:
            label(left, row, group, 17, color, 700)
            for anchor, arm in [(right - 110, "control"), (right, "crash")]:
                value = pair[arm]["latencyUs"][key]["p95"]
                label(anchor, row, seconds(value), 17, INK, 700 if arm == "crash" else 400, "end")

    rule(30, 528, 1170)
    label(30, 555, "Horizontal axis in seconds from traffic start. Missing samples or positions interrupt the line.", 17, MUTED)
    label(30, 581, "p95 measures first send to inbox commit return for IDs first sent in the shaded window, matched in the control.", 17, MUTED)
    out += ["</g>", "</svg>"]
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--pairs", type=int, choices=(1, 2, 3), default=3)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--output", type=Path)
    target.add_argument("--check", type=Path)
    args = parser.parse_args()
    try:
        svg = render(read_evidence(args.source), args.pairs)
        if args.check:
            if args.check.read_text(encoding="utf-8") != svg:
                raise ValueError("The chart differs from the verified measurements")
            print("PASS | Continuous traffic chart matches the verified measurements")
        else:
            if args.output.suffix != ".svg" or args.output.resolve() == args.source.resolve():
                raise ValueError("Use a separate .svg output file")
            args.output.write_text(svg, encoding="utf-8", newline="\n")
    except (OSError, ValueError, RecursionError) as error:
        raise SystemExit(f"FAIL | {error}")
