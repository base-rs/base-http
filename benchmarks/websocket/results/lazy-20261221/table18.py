#!/usr/bin/env python3
# The eight-way table: per case, medians (and ranges) of every build, this
# round's against r12 and main, apart or not, and perf stat instructions and
# cycles per message. Usage: table14.py RESULTS_DIR [BENCH]
import glob, json, os, statistics, sys

directory = sys.argv[1]
bench = sys.argv[2] if len(sys.argv) > 2 else "aligned"
builds = ["floor", "r18", "r18b", "r17", "r17b", "r12", "r5", "main"]
runs = {}
for build in builds:
    for path in sorted(glob.glob(os.path.join(directory, f"{bench}-{build}-*.jsonl"))):
        for line in open(path):
            if line.startswith("{"):
                d = json.loads(line)
                runs.setdefault((d["case"], d["size"]), {}).setdefault(build, []).append(d["ns_per_message"])

def perf(build, case, size):
    path = os.path.join(directory, "perf", f"{build}-{case}-{size}.txt")
    out = path[:-4] + ".jsonl"
    if not os.path.exists(path):
        return None
    counts = {}
    for line in open(path):
        p = line.strip().split(",")
        if len(p) > 3 and p[0] and p[0][0].isdigit():
            counts[p[2]] = float(p[0])
    m = [json.loads(l) for l in open(out) if l.startswith("{")][0]["messages"]
    return counts.get("instructions", 0) / m, counts.get("cycles", 0) / m

fmt = lambda v: f"{v / 1000:,.1f}k" if v >= 10000 else f"{v:,.1f}"

def apart(a, b):
    if max(a) < min(b): return "faster"
    if min(a) > max(b): return "SLOWER"
    return "overlap"

def vs(b, med, x, y):
    if x not in med or y not in med: return ""
    return f"{(med[x] / med[y] - 1) * 100:+.1f}% {apart(b[x], b[y])}"

print("| case | size | " + " | ".join(builds) + " | r18 vs r12 | r18b vs r12 | r18 vs main | r18b vs main | r18 vs r17 | instr " + " / ".join(builds) + " | cycles " + " / ".join(builds) + " |")
print("|" + " --- |" * (len(builds) + 9))
for (case, size), b in runs.items():
    med = {k: statistics.median(v) for k, v in b.items()}
    cells = [f"{fmt(med[k])} [{fmt(min(b[k]))}–{fmt(max(b[k]))}]" if k in b else "—" for k in builds]
    counts = [perf(k, case, size) for k in builds]
    instr = " / ".join(fmt(c[0]) if c else "—" for c in counts)
    cyc = " / ".join(fmt(c[1]) if c else "—" for c in counts)
    print(f"| {case} | {size} | " + " | ".join(cells) + f" | {vs(b, med, 'r18', 'r12')} | {vs(b, med, 'r18b', 'r12')} | {vs(b, med, 'r18', 'main')} | {vs(b, med, 'r18b', 'main')} | {vs(b, med, 'r18', 'r17')} | {instr} | {cyc} |")
