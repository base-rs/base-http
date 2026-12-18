#!/usr/bin/env python3
# The floor round's table: per case, the aligned medians (and ranges) of the
# floor, this round (r9), the previous round (r5) and main, whether r9 is
# apart from r5 and main (every run beats every run), and perf stat
# instructions and cycles per message for each.
# Usage: table.py RESULTS_DIR [BENCH]
import glob, json, os, statistics, sys

directory = sys.argv[1]
bench = sys.argv[2] if len(sys.argv) > 2 else "aligned"
builds = ["floor", "r9", "r5", "main"]
runs = {}
for build in builds:
    for path in sorted(glob.glob(os.path.join(directory, f"{bench}-{build}-*.jsonl"))):
        for line in open(path):
            if line.startswith("{"):
                d = json.loads(line)
                runs.setdefault((d["case"], d["size"]), {}).setdefault(build, []).append(d["ns_per_message"])


def perf(build, case, size):
    path = os.path.join(directory, "perf", f"{build}-{case}-{size}.txt")
    out = os.path.join(directory, "perf", f"{build}-{case}-{size}.jsonl")
    if not os.path.exists(path):
        return None
    counts = {}
    for line in open(path):
        p = line.strip().split(",")
        if len(p) > 3 and p[0] and p[0][0].isdigit():
            counts[p[2]] = float(p[0])
    messages = [json.loads(l) for l in open(out) if l.startswith("{")][0]["messages"]
    return counts.get("instructions", 0) / messages, counts.get("cycles", 0) / messages


def fmt(v):
    if v >= 10000:
        return f"{v / 1000:,.1f}k"
    return f"{v:,.1f}"


def apart(a, b):
    if not a or not b:
        return ""
    if max(a) < min(b):
        return "faster"
    if min(a) > max(b):
        return "SLOWER"
    return "overlap"


print("| case | size | floor | r9 | r5 | main | r9/floor | r9 vs r5 | r9 vs main | instr floor / r9 / r5 / main | cycles floor / r9 / r5 / main |")
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
for (case, size), b in runs.items():
    med = {k: statistics.median(v) for k, v in b.items()}
    cells = []
    for k in builds:
        if k in b:
            cells.append(f"{fmt(med[k])} [{fmt(min(b[k]))}–{fmt(max(b[k]))}]")
        else:
            cells.append("—")
    ratio = f"{med['r9'] / med['floor']:.2f}×" if "floor" in med and "r9" in med else ""
    vs5 = f"{(med['r9'] / med['r5'] - 1) * 100:+.1f}% {apart(b.get('r9'), b.get('r5'))}" if "r5" in med else ""
    vsm = f"{(med['r9'] / med['main'] - 1) * 100:+.1f}% {apart(b.get('r9'), b.get('main'))}" if "main" in med else ""
    counts = [perf(k, case, size) for k in builds]
    instr = " / ".join(fmt(c[0]) if c else "—" for c in counts)
    cyc = " / ".join(fmt(c[1]) if c else "—" for c in counts)
    print(f"| {case} | {size} | " + " | ".join(cells) + f" | {ratio} | {vs5} | {vsm} | {instr} | {cyc} |")
