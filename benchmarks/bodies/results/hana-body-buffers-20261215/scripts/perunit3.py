"""Cycles and instructions per unit from the perf stat runs, for main,
buffer-frames and body-buffers: each case runs for a fixed time, so the counts
are divided by the units its JSON line reports."""

import json
import sys
from pathlib import Path


def per_unit(directory, name, case):
    units = sum(json.loads(line)["units"] for line in (directory / f"perf-{name}-{case}.jsonl").read_text().splitlines())
    counts = {}
    for line in (directory / f"perf-{name}-{case}.txt").read_text().splitlines():
        fields = line.split(",")
        if len(fields) > 2 and fields[0].replace(".", "").isdigit():
            counts[fields[2].split(":")[0]] = float(fields[0]) / units
    return counts


def cell(base, value):
    return f"{value:,.4g} ({(value / base - 1) * 100:+.1f}%)"


directory = Path(sys.argv[1])
print("| Case | main cycles | buffer-frames | body-buffers | main instructions | buffer-frames | body-buffers |")
print("|---|---|---|---|---|---|---|")
for path in sorted(directory.glob("perf-main-*.txt")):
    case = path.stem.removeprefix("perf-main-")
    m, f, b = (per_unit(directory, name, case) for name in ("main", "frames", "buffers"))
    print(f"| {case} | {m['cycles']:,.4g} | {cell(m['cycles'], f['cycles'])} | {cell(m['cycles'], b['cycles'])} | "
          f"{m['instructions']:,.4g} | {cell(m['instructions'], f['instructions'])} | {cell(m['instructions'], b['instructions'])} |")
