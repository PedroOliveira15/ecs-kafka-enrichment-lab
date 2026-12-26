"""Draw the checked Prometheus scrapes and firing times without third-party chart dependencies."""
from pathlib import Path
import argparse
from html import escape
import math

from check_partitions import assess
from check_continuous import read_evidence

BASE = Path(__file__).resolve().parents[1] / "docs" / "partitions"
INK = "#143044"
MUTE = "#425c68"
TEAL = "#006e69"
ORANGE = "#ae3d13"
PURPLE = "#494b9a"


def svg(doc, summary):
    """Two measured failures, each aligned to the verified process exit on the Docker VM."""
    rows = [(run, stats) for run, stats in zip(doc["runs"], summary["runs"]) if run["mode"] == "crash"]
    items = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="1060" height="640" viewBox="0 0 1060 640" '
        'role="img" aria-labelledby="title description">',
        '<title id="title">Input lag and first Prometheus alert after each worker exit</title>',
        '<desc id="description">Five-second offset observations. Each line shows the largest lag in its pair '
        'of partitions. The dashed marker shows when both affected partitions were firing.</desc>',
        '<rect width="1060" height="640" fill="#ffffff"/>',
        '<g font-family="Segoe UI, DejaVu Sans, sans-serif">',
    ]

    def line(x0, y0, x1, y1, color="#d9e3e5", width=1, dash=""):
        dotted = f' stroke-dasharray="{dash}"' if dash else ""
        items.append(f'<line x1="{x0:.1f}" y1="{y0}" x2="{x1:.1f}" y2="{y1}" '
                     f'stroke="{color}" stroke-width="{width}"{dotted}/>')

    def text(x, y, s, size=14, color=MUTE, weight=400, align="start"):
        items.append(f'<text x="{x:.1f}" y="{y}" text-anchor="{align}" font-size="{size}" '
                     f'font-weight="{weight}" fill="{color}">{escape(s)}</text>')

    def xp(seconds):
        return 100 + seconds * 9.5

    top = math.ceil(max(max(stats["peakLag"]) for _, stats in rows) / 40) * 40
    text(38, 43, "How early did Prometheus catch the stalled partitions?", 28, INK, 700)
    text(39, 73, "Local Kafka   /   Two workers   /   Four input partitions   /   One scrape every 5 s", 16)
    for x, color, label in [(40, ORANGE, "Transferred"), (219, TEAL, "Retained"), (370, PURPLE, "Both alerts firing")]:
        line(x, 106, x+30, 106, color, 3, "6 4" if color == PURPLE else "")
        text(x + 41, 111, label, 15, color, 600)
    text(1018, 111, "Maximum lag in each pair · records", 14, MUTE, align="end")
    for idx, (run, stats) in enumerate(rows):
        y0 = 178 + idx * 212
        bottom = y0 + 140
        stalled = stats["episode"]
        names = " + ".join("P" + str(p) for p in stalled)
        seen = stats["allAlertMs"] / 1000
        text(40, y0 - 26, f'{stats["lead"]} exited   /   {names}', 18, INK, 700)
        text(1017, y0 - 26, f'{seen:.3f} s to both alerts', 17, PURPLE, 700, "end")
        for div in range(5):
            value = div * top // 4
            y = bottom - div * 35
            line(100, y, xp(95), y)
            text(83, y + 5, str(value), align="end")
        for t in range(0, 91, 15):
            text(xp(t), bottom + 21, str(t), align="middle")
        marker = xp(seen)
        line(marker, y0 - 4, marker, bottom, PURPLE, 2, "5 4")
        text(marker + 8, y0 + 12, f"{seen:.1f} s", 14, PURPLE, 600)
        for parts, color in [(stalled, ORANGE), (set(range(4)) - set(stalled), TEAL)]:
            samples = []
            for instant, _, end, saved in run["observation"]["scrapes"]:
                sec = (instant - run["exitMs"]) / 1000
                if 0 <= sec <= 95:
                    lag = max(end[p] - saved[p] for p in parts)
                    samples.append((xp(sec), bottom - 140 * lag / top))
            points = " ".join(f"{x:.1f},{y:.1f}" for x, y in samples)
            items.append(f'<polyline points="{points}" stroke="{color}" fill="none" stroke-width="2.8"/>')
            for x, y in samples:
                items.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3.6" fill="{color}"/>')
    text(543, 582, "Seconds since Docker recorded the worker exit", 16, INK, 600, "middle")
    text(39, 618, "Dots are observations. Lines connect samples. Notification delivery and model latency are excluded.", 15)
    return "\n".join(items + ["</g>", "</svg>"]) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    options = parser.parse_args()
    document = read_evidence(BASE / "results.json")
    _, report = assess(document, BASE, engine="qwen3")
    rendered = svg(document, report)
    output = BASE / "detection.svg"
    if options.check:
        if output.read_text(encoding="utf8") != rendered:
            raise SystemExit("FAIL | Regenerate the partition chart with the committed inputs")
        print("PASS | Both partition traces and alert times match the SVG")
    else:
        output.write_text(rendered, encoding="utf8", newline="\n")
