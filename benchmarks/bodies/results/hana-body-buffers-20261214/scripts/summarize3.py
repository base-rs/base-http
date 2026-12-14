"""Markdown rows for the bodies benchmark's three-way comparison: for each
case, main's median nanoseconds per unit with the range of its five runs, then
buffer-frames' and body-buffers', each with its change against main and
whether every run of one build was faster than every run of the other
("apart"), and body-buffers' change against buffer-frames; then the pooled
runs of both candidates against main's heap runs."""

import json
import statistics
import sys
from pathlib import Path


def load(directory, name):
    runs = {}
    for path in sorted(directory.glob(f"{name}-[0-9].jsonl")):
        for line in path.read_text().splitlines():
            record = json.loads(line)
            runs.setdefault((record["case"], record["size"]), []).append(record["ns_per_unit"])
    return runs


def change(base, other):
    value = (statistics.median(other) / statistics.median(base) - 1) * 100
    apart = max(other) < min(base) or min(other) > max(base)
    return f"{value:+.1f}%{' apart' if apart else ''}"


def show(values):
    median = statistics.median(values)
    digits = 0 if median >= 1000 else 1
    return f"{median:,.{digits}f} ({min(values):,.{digits}f}–{max(values):,.{digits}f})"


def label(key):
    case, size = key
    return case if size in (0,) or case.startswith(("channel", "read", "forward")) and str(size) in case else f"{case} {size}"


directory = Path(sys.argv[1])
main, frames, buffers = (load(directory, name) for name in ("main", "frames", "buffers"))
print("| Case | main ns | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |")
print("|---|---|---|---|---|---|---|")
for key in main:
    if key not in frames or key not in buffers:
        continue
    print(f"| {key[0]} {key[1]} | {show(main[key])} | {show(frames[key])} | {change(main[key], frames[key])} | "
          f"{show(buffers[key])} | {change(main[key], buffers[key])} | {change(frames[key], buffers[key])} |")
pooled_frames, pooled_buffers = load(directory, "frames-pooled"), load(directory, "buffers-pooled")
print()
print("| Case, pooled | main ns (heap) | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |")
print("|---|---|---|---|---|---|---|")
for key in pooled_buffers:
    if key not in main or key not in pooled_frames:
        continue
    print(f"| {key[0]} {key[1]} | {show(main[key])} | {show(pooled_frames[key])} | {change(main[key], pooled_frames[key])} | "
          f"{show(pooled_buffers[key])} | {change(main[key], pooled_buffers[key])} | {change(pooled_frames[key], pooled_buffers[key])} |")
