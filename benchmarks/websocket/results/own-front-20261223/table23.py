#!/usr/bin/env python3
# Run 23's tables: medians [min–max] over five runs, each build against
# another, "apart" when the ranges do not overlap. Usage: table23.py RESULTS
import collections, glob, json, os, re, sys

d = sys.argv[1]
stats = lambda v: (sorted(v)[len(v) // 2], min(v), max(v))
fmt = lambda x: f"{x / 1000:,.1f}k" if x >= 10000 else f"{x:,.1f}"
cell = lambda v: "—" if not v else "%s [%s–%s]" % tuple(fmt(x) for x in stats(v))

def vs(a, b):
    if not a or not b:
        return ""
    (m, lo, hi), (bm, blo, bhi) = stats(a), stats(b)
    tag = "faster" if hi < blo else "SLOWER" if lo > bhi else "overlap"
    return f"{(m / bm - 1) * 100:+.1f}% {tag}"

def counts(path):
    if not os.path.exists(path):
        return None
    c = {}
    for line in open(path):
        p = line.strip().split(",")
        if len(p) > 3 and p[0] and p[0][0].isdigit():
            c[p[2].split(":")[0]] = float(p[0])
    out = path[:-4] + ".jsonl"
    row = [json.loads(l) for l in open(out) if l.startswith("{")][0]
    n = row.get("messages") or row.get("sent")
    return {k: v / n for k, v in c.items()}

# Session.
builds = ["new", "newb", "head", "headb", "main", "r12"]
for kind in ["aligned", "default"]:
    runs = collections.defaultdict(lambda: collections.defaultdict(list))
    for b in builds:
        for path in glob.glob(os.path.join(d, "session", f"{kind}-{b}-*.jsonl")):
            for line in open(path):
                if line.startswith("{"):
                    r = json.loads(line)
                    runs[(r["case"], r["size"])][b].append(r["ns_per_message"])
    print(f"\n### Session, {kind}\n")
    print("| case | size | " + " | ".join(builds) + " | new vs head | newb vs headb | new vs main | newb vs main | new vs r12 | newb vs r12 | instr new / newb / head / headb |")
    print("|" + " --- |" * (len(builds) + 9))
    for (case, size), b in runs.items():
        c = [counts(os.path.join(d, "perf", f"{x}-{case}-{size}.txt")) for x in ["new", "newb", "head", "headb"]]
        instr = " / ".join(fmt(x["instructions"]) if x else "—" for x in c) if kind == "aligned" else ""
        print(f"| {case} | {size} | " + " | ".join(cell(b.get(x)) for x in builds)
              + f" | {vs(b.get('new'), b.get('head'))} | {vs(b.get('newb'), b.get('headb'))} | {vs(b.get('new'), b.get('main'))} | {vs(b.get('newb'), b.get('main'))} | {vs(b.get('new'), b.get('r12'))} | {vs(b.get('newb'), b.get('r12'))} | {instr} |")

# Fan-out.
runs = collections.defaultdict(list)
allocs = collections.defaultdict(list)
slices = {}
pattern = re.compile(r"^(new|head|main)-(aligned|default)-(gathered|http1-chunked|http1)-(\d)\.jsonl$")
for path in glob.glob(os.path.join(d, "fanout", "*.jsonl")):
    m = pattern.match(os.path.basename(path))
    if not m:
        continue
    build, kind, via, _ = m.groups()
    for line in open(path):
        if line.startswith("{"):
            r = json.loads(line)
            key = (kind, via, r["case"], r["size"], r["recipients"], build)
            runs[key].append(r["ns_per_send"])
            allocs[key].append(r["allocations_per_send"])
            slices[key] = r.get("slices_per_write")
for kind in ["aligned", "default"]:
    for via in ["gathered", "http1", "http1-chunked"]:
        cases = sorted({k[2:5] for k in runs if k[:2] == (kind, via) and k[5] != "main"}, key=lambda c: (["shared", "built", "adopted", "assembled"].index(c[0]), c[1], c[2]))
        if not cases:
            continue
        print(f"\n### Fan-out, {kind}, {via}\n")
        print("| mode | size | connections | head | new | new vs head | new vs head's shared | allocations head / new | slices new | main's copy |")
        print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for mode, size, rec in cases:
            h = runs.get((kind, via, mode, size, rec, "head"))
            n = runs.get((kind, via, mode, size, rec, "new"))
            hs = runs.get((kind, via, "shared", size, rec, "head"))
            mc = runs.get((kind, via, "copy", size, rec, "main"))
            a = lambda b: max(allocs.get((kind, via, mode, size, rec, b), [0]))
            s = slices.get((kind, via, mode, size, rec, "new"))
            print(f"| {mode} | {size} | {rec} | {cell(h)} | {cell(n)} | {vs(n, h)} | {vs(n, hs)} | {a('head'):.3f} / {a('new'):.3f} | {s if s else ''} | {cell(mc)} |")

# Bodies.
runs = collections.defaultdict(list)
for path in glob.glob(os.path.join(d, "bodies", "*.jsonl")):
    m = re.match(r"^(new|head)-(aligned|default)(-pool)?-(\d)\.jsonl$", os.path.basename(path))
    if not m:
        continue
    build, kind, pool, _ = m.groups()
    for line in open(path):
        if line.startswith("{"):
            r = json.loads(line)
            runs[(kind, bool(pool), r["case"], r["size"], build)].append(r["ns_per_unit"])
for kind in ["aligned", "default"]:
    for pool in [False, True]:
        cases = sorted({k[2:4] for k in runs if k[:2] == (kind, pool)})
        print(f"\n### Bodies, {kind}{', pooled' if pool else ''}\n")
        print("| case | size | head | new | new vs head |")
        print("| --- | --- | --- | --- | --- |")
        for case, size in cases:
            h = runs.get((kind, pool, case, size, "head"))
            n = runs.get((kind, pool, case, size, "new"))
            print(f"| {case} | {size} | {cell(h)} | {cell(n)} | {vs(n, h)} |")
