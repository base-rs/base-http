#!/usr/bin/env python3
# Claim 1b's tables from fanout/<build>-<kind>-<via>-<run>.jsonl: median
# [min-max] nanoseconds a connection over five runs, and each build against
# r20's same mode and r20's one piece (shared) at the same size and count.
import collections, glob, json, os, re, sys
here = os.path.dirname(os.path.abspath(__file__))
builds = sys.argv[1].split(",") if len(sys.argv) > 1 else ["r20", "m2", "m2u", "at"]
runs = collections.defaultdict(list)
pattern = re.compile(r"^(" + "|".join(sorted(builds, key=len, reverse=True)) + r")-(aligned|default)-(gathered|http1-chunked|http1)-(\d)\.jsonl$")
for path in glob.glob(os.path.join(here, "fanout", "*.jsonl")):
    match = pattern.match(os.path.basename(path))
    if not match:
        continue
    build, kind, via, _ = match.groups()
    for line in open(path):
        row = json.loads(line)
        runs[(kind, via, row["case"], row["size"], row["recipients"], build)].append(row["ns_per_send"])
stats = lambda v: (sorted(v)[len(v) // 2], min(v), max(v))
cell = lambda v: "" if not v else "%.1f [%.1f–%.1f]" % stats(v)
def change(a, b):
    if not a or not b:
        return ""
    (m, lo, hi), (bm, blo, bhi) = stats(a), stats(b)
    return f"{(m / bm - 1) * 100:+.0f}% {'apart' if hi < blo or lo > bhi else 'overlap'}"
for kind in ["aligned", "default"]:
    for via in ["gathered", "http1", "http1-chunked"]:
        cases = sorted({k[2:5] for k in runs if k[:2] == (kind, via)})
        if not cases:
            continue
        print(f"\n### {kind}, {via}\n")
        others = [b for b in builds if b != "r20"]
        print("| mode | size | connections | " + " | ".join(builds) + " | " + " | ".join(f"{b} vs one piece" for b in others) + " | " + " | ".join(f"{b} vs r20 same mode" for b in others) + " |")
        print("|" + " --- |" * (3 + len(builds) + 2 * len(others)))
        for mode, size, recipients in sorted(cases, key=lambda c: (["shared", "built", "adopted", "assembled"].index(c[0]) if c[0] in ["shared", "built", "adopted", "assembled"] else 9, c[1], c[2])):
            key = (kind, via, mode, size, recipients)
            one = runs.get((kind, via, "shared", size, recipients, "r20"))
            print(f"| {mode} | {size} | {recipients} | " + " | ".join(cell(runs.get(key + (b,))) for b in builds)
                  + " | " + " | ".join(change(runs.get(key + (b,)), one) for b in others)
                  + " | " + " | ".join(change(runs.get(key + (b,)), runs.get(key + ("r20",))) for b in others) + " |")
