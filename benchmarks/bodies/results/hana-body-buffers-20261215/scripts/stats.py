"""Counts per unit from profile.sh's perf stat runs: cycles, instructions,
branch misses and instruction-cache misses, for main, frames and buffers."""
import json, sys
from pathlib import Path

directory = Path(sys.argv[1])
cases = sorted({p.name.split("-", 1)[1].removesuffix(".stat") for p in directory.glob("main-*.stat")})
for case in cases:
    row = []
    if any(not (directory / f"{t}-{case}.stat.jsonl").read_text().strip() for t in ("main", "frames", "buffers")):
        continue
    base = None
    for tree in ("main", "frames", "buffers"):
        units = sum(json.loads(l)["units"] for l in (directory / f"{tree}-{case}.stat.jsonl").read_text().splitlines()) or 1
        counts = {}
        for line in (directory / f"{tree}-{case}.stat").read_text().splitlines():
            f = line.split(",")
            if len(f) > 2 and f[0].replace(".", "").isdigit():
                counts[f[2].split(":")[0]] = float(f[0]) / units
        if base is None:
            base = counts
        row.append(f"{tree} c {counts['cycles']:,.0f} ({(counts['cycles']/base['cycles']-1)*100:+.1f}%) i {counts['instructions']:,.0f} ({(counts['instructions']/base['instructions']-1)*100:+.1f}%) bm {counts.get('branch-misses',0):.2f} ic {counts.get('L1-icache-load-misses',0):.1f}")
    print(f"{case}\n  " + "\n  ".join(row))
