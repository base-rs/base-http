#!/usr/bin/env python3
# Large messages over limited reads: medians and ranges for the floor, this
# round lending pinned (r10), the last round lending counted (r9) and the
# branch before freezing (r5), apartness, and per-message perf counts.
# Usage: reads10.py RESULTS_DIR
import glob, json, os, statistics, sys

d = sys.argv[1]
builds = ["floor", "r10", "r9", "r5"]


def fmt(v):
    return f"{v / 1000:,.1f}k" if v >= 10000 else f"{v:,.1f}"


def apart(a, b):
    if max(a) < min(b):
        return "faster"
    if min(a) > max(b):
        return "SLOWER"
    return "overlap"


runs = {}
for path in glob.glob(os.path.join(d, "reads", "*-*-[0-9].jsonl")):
    name, limit, _ = os.path.basename(path)[:-6].split("-")
    for line in open(path):
        if line.startswith("{"):
            r = json.loads(line)
            runs.setdefault((int(limit), r["case"], r["size"]), {}).setdefault(name, []).append(r["ns_per_message"])


def counts(name, limit, case, size):
    f = os.path.join(d, "reads", f"perf-{name}-{limit}-{case}-{size}.txt")
    o = f[:-4] + ".jsonl"
    if not os.path.exists(f):
        return None
    c = {}
    for line in open(f):
        p = line.strip().split(",")
        if len(p) > 3 and p[0] and p[0][0].isdigit():
            c[p[2]] = float(p[0])
    m = [json.loads(l) for l in open(o) if l.startswith("{")][0]["messages"]
    return {k: v / m for k, v in c.items()}


print("## Large messages over limited reads (aligned, ns per message, median [range])\n")
print("| read | case | size | floor | r10 pinned | r9 counted | r5 | r10 vs r9 | r10 vs r5 | r9 vs r5 |")
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
for key in sorted(runs):
    b = runs[key]
    med = {k: statistics.median(v) for k, v in b.items()}
    cells = [f"{fmt(med[k])} [{fmt(min(b[k]))}–{fmt(max(b[k]))}]" if k in b else "—" for k in builds]
    vs = lambda x, y: f"{(med[x] / med[y] - 1) * 100:+.1f}% {apart(b[x], b[y])}"
    print(f"| {key[0]} | {key[1]} | {key[2]} | " + " | ".join(cells) + f" | {vs('r10', 'r9')} | {vs('r10', 'r5')} | {vs('r9', 'r5')} |")

print("\n## Their counts per message (one perf stat run each): floor / r10 / r9 / r5\n")
events = ["cycles", "instructions", "l1-dcache-load-misses", "l2_rqsts.miss", "llc-load-misses"]
print("| read | case | size | " + " | ".join(events) + " |")
print("| --- | --- | --- | " + " | ".join("---" for _ in events) + " |")
for key in sorted(runs):
    cs = [counts(n, key[0], key[1], key[2]) for n in builds]
    cells = [" / ".join(fmt(c.get(e, 0)) if c else "—" for c in cs) for e in events]
    print(f"| {key[0]} | {key[1]} | {key[2]} | " + " | ".join(cells) + " |")
