#!/usr/bin/env python3
# The round's table: per case, the medians (and ranges) of the floor, this
# round reading by decode_message (r11) and by decode_messages (r11b), the
# branch before freezing (r5) and main, whether each of r10 and r11b is apart
# from r5 and main (every run beats every run), and perf stat instructions
# and cycles per message.
# Usage: table10.py RESULTS_DIR [BENCH]
import glob, json, os, statistics, sys

directory = sys.argv[1]
bench = sys.argv[2] if len(sys.argv) > 2 else "aligned"
builds = ["floor", "r11", "r11b", "r5", "main"]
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
    return f"{v / 1000:,.1f}k" if v >= 10000 else f"{v:,.1f}"


def apart(a, b):
    if not a or not b:
        return ""
    if max(a) < min(b):
        return "faster"
    if min(a) > max(b):
        return "SLOWER"
    return "overlap"


def versus(b, med, ours, other):
    if ours not in med or other not in med:
        return ""
    return f"{(med[ours] / med[other] - 1) * 100:+.1f}% {apart(b.get(ours), b.get(other))}"


print("| case | size | floor | r11 | r11b | r5 | main | r11/floor | r11b/floor | r11 vs r5 | r11b vs r5 | r11 vs main | r11b vs main | instr floor / r11 / r11b / r5 / main | cycles floor / r11 / r11b / r5 / main |")
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
for (case, size), b in runs.items():
    med = {k: statistics.median(v) for k, v in b.items()}
    cells = [f"{fmt(med[k])} [{fmt(min(b[k]))}–{fmt(max(b[k]))}]" if k in b else "—" for k in builds]
    ratio = [f"{med[k] / med['floor']:.2f}×" if k in med else "" for k in ("r11", "r11b")]
    counts = [perf(k, case, size) for k in builds]
    instr = " / ".join(fmt(c[0]) if c else "—" for c in counts)
    cyc = " / ".join(fmt(c[1]) if c else "—" for c in counts)
    row = cells + ratio + [versus(b, med, "r11", "r5"), versus(b, med, "r11b", "r5"), versus(b, med, "r11", "main"), versus(b, med, "r11b", "main"), instr, cyc]
    print(f"| {case} | {size} | " + " | ".join(row) + " |")
