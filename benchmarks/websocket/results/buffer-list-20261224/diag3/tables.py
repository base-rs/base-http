#!/usr/bin/env python3
# The alignment test's tables: per case, each build's ns per send, median
# [min–max] over its rounds, with cycles, resource stalls and memory stalls
# per send, and each build against main, "apart" when the ranges do not
# overlap. Usage: diag3-tables.py RESULTS
import collections, glob, json, os, re, statistics, sys

d = sys.argv[1]
ns = collections.defaultdict(list)
counts = collections.defaultdict(lambda: collections.defaultdict(list))
pattern = re.compile(r"^(fanout|shift)-(aligned|default)-(main|new|al|blk)-(.+)-(\d)\.txt$")
for path in glob.glob(os.path.join(d, "*.txt")):
    m = pattern.match(os.path.basename(path))
    if not m:
        continue
    kind, build, tree, case, _ = m.groups()
    key = (build, kind, case, tree)
    row = [json.loads(l) for l in open(path[:-4] + ".jsonl") if l.startswith("{")][0]
    ns[key].append(row["ns_per_send"])
    for line in open(path):
        p = line.strip().split(",")
        if len(p) > 2 and p[0] and p[0][0].isdigit():
            counts[key][p[2].split(":")[0]].append(float(p[0]) / row["sent"])

med = statistics.median
cell = lambda v: f"{med(v):.1f} [{min(v):.1f}–{max(v):.1f}]"


def vs(a, b):
    tag = "faster" if max(a) < min(b) else "SLOWER" if min(a) > max(b) else "overlap"
    return f"{(med(a) / med(b) - 1) * 100:+.1f}% {tag}"


trees = ["main", "new", "al", "blk"]
for build in ["aligned", "default"]:
    print(f"\n### {build} build, ns per send\n")
    print("| case | " + " | ".join(trees) + " | new vs main | al vs main | blk vs main | al vs new | blk vs new |")
    print("|" + " --- |" * 10)
    for kind in ["fanout", "shift"]:
        cases = sorted({k[2] for k in ns if k[:2] == (build, kind)})
        for case in cases:
            g = lambda t: ns[(build, kind, case, t)]
            label = case + (" shifted 528" if kind == "shift" else "")
            print(f"| {label} | " + " | ".join(cell(g(t)) for t in trees)
                  + f" | {vs(g('new'), g('main'))} | {vs(g('al'), g('main'))} | {vs(g('blk'), g('main'))} | {vs(g('al'), g('new'))} | {vs(g('blk'), g('new'))} |")
    print(f"\n### {build} build, per send: cycles / resource-stall cycles / memory-stall cycles\n")
    print("| case | " + " | ".join(trees) + " |")
    print("|" + " --- |" * 5)
    for kind in ["fanout", "shift"]:
        for case in sorted({k[2] for k in ns if k[:2] == (build, kind)}):
            c = lambda t, e: med(counts[(build, kind, case, t)][e])
            label = case + (" shifted 528" if kind == "shift" else "")
            print(f"| {label} | " + " | ".join(
                f"{c(t, 'cycles'):.1f} / {c(t, 'resource_stalls.any'):.1f} / {c(t, 'cycle_activity.stalls_mem_any'):.1f}" for t in trees) + " |")
