#!/usr/bin/env python3
# Tables for the round's extra measurements: large messages over limited
# reads (medians, ranges, apartness against r5 and the floor, and per-message
# perf counts with cache misses), and the kept forms.
# Usage: extra.py RESULTS_DIR
import glob, json, os, statistics, sys

d = sys.argv[1]
builds = ["floor", "r9", "r5", "main"]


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
print("| read | case | size | floor | r9 | r5 | main | r9 vs r5 | r9 vs floor |")
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
for key in sorted(runs):
    b = runs[key]
    med = {k: statistics.median(v) for k, v in b.items()}
    cells = [f"{fmt(med[k])} [{fmt(min(b[k]))}–{fmt(max(b[k]))}]" if k in b else "—" for k in builds]
    vs5 = f"{(med['r9'] / med['r5'] - 1) * 100:+.1f}% {apart(b['r9'], b['r5'])}"
    vsf = f"{med['r9'] / med['floor']:.2f}× {apart(b['r9'], b['floor'])}"
    print(f"| {key[0]} | {key[1]} | {key[2]} | " + " | ".join(cells) + f" | {vs5} | {vsf} |")

print("\n## Their counts per message (one perf stat run each): floor / r9 / r5 / main\n")
events = ["cycles", "instructions", "l1-dcache-load-misses", "l2_rqsts.miss", "llc-load-misses"]
print("| read | case | size | " + " | ".join(events) + " |")
print("| --- | --- | --- | " + " | ".join("---" for _ in events) + " |")
for key in sorted(runs):
    cs = [counts(n, key[0], key[1], key[2]) for n in builds]
    cells = [" / ".join(fmt(c.get(e, 0)) if c else "—" for c in cs) for e in events]
    print(f"| {key[0]} | {key[1]} | {key[2]} | " + " | ".join(cells) + " |")

keeps = ["shared", "box", "vec", "pool"]
kept = {}
for path in glob.glob(os.path.join(d, "keep", "*-[0-9].jsonl")):
    keep = os.path.basename(path).split("-")[0]
    for line in open(path):
        if line.startswith("{"):
            r = json.loads(line)
            kept.setdefault((r["case"], r["size"]), {}).setdefault(keep, []).append((r["ns_per_message"], r["allocations_per_message"]))
print("\n## Kept forms (r9 aligned, ns per message, median [range], allocations per message)\n")
print("| case | size | " + " | ".join(keeps) + " | fastest |")
print("| --- | --- | " + " | ".join("---" for _ in keeps) + " | --- |")
for key in sorted(kept):
    b = kept[key]
    med = {k: statistics.median(x for x, _ in v) for k, v in b.items()}
    cells = []
    for k in keeps:
        v = b.get(k)
        if not v:
            cells.append("—")
            continue
        ns = [x for x, _ in v]
        cells.append(f"{fmt(med[k])} [{fmt(min(ns))}–{fmt(max(ns))}] a{v[0][1]:.2f}")
    best = min(med, key=med.get)
    print(f"| {key[0]} | {key[1]} | " + " | ".join(cells) + f" | {best} |")
