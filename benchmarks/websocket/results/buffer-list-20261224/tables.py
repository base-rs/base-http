#!/usr/bin/env python3
# Step 1's tables from a results directory: medians [min–max] over the
# rounds, each build against another, "apart" when the ranges do not
# overlap, "faster" or "SLOWER" when apart. Usage: tables.py RESULTS
import collections, glob, json, os, re, statistics, sys

d = sys.argv[1]
stats = lambda v: (statistics.median(v), min(v), max(v))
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
    rows = [json.loads(l) for l in open(path[:-4] + ".jsonl") if l.startswith("{")]
    n = rows[0].get("messages") or rows[0].get("sent")
    return {k: v / n for k, v in c.items()}


def jsonl(path):
    return [json.loads(l) for l in open(path) if l.startswith("{")]


# Session.
builds = ["new", "newb", "held", "heldb", "main", "mainb", "mainws", "mainwsb"]
for kind in ["aligned", "default"]:
    runs = collections.defaultdict(lambda: collections.defaultdict(list))
    for b in builds:
        for path in glob.glob(os.path.join(d, "session", f"{kind}-{b}-*.jsonl")):
            for r in jsonl(path):
                runs[(r["case"], r["size"])][b].append(r["ns_per_message"])
    print(f"\n### Session, {kind}\n")
    print("| case | size | " + " | ".join(builds) + " | new vs main | newb vs mainb | new vs held | newb vs heldb | mainws vs main | new vs mainws | instructions new / newb / main / mainb |")
    print("|" + " --- |" * (len(builds) + 9))
    for (case, size), b in runs.items():
        c = [counts(os.path.join(d, "perf", f"session-{x}-{case}-{size}.txt")) for x in ["new", "newb", "main", "mainb"]]
        instr = " / ".join(fmt(x["instructions"]) if x else "—" for x in c) if kind == "aligned" else ""
        print(f"| {case} | {size} | " + " | ".join(cell(b.get(x)) for x in builds)
              + f" | {vs(b.get('new'), b.get('main'))} | {vs(b.get('newb'), b.get('mainb'))} | {vs(b.get('new'), b.get('held'))} | {vs(b.get('newb'), b.get('heldb'))} | {vs(b.get('mainws'), b.get('main'))} | {vs(b.get('new'), b.get('mainws'))} | {instr} |")

# Fan-out.
runs = collections.defaultdict(list)
allocs = collections.defaultdict(list)
pattern = re.compile(r"^(main|mainws|held|new)-(aligned|default)-(gathered|http1-chunked|http1)-(\d)\.jsonl$")
for path in glob.glob(os.path.join(d, "fanout", "*.jsonl")):
    m = pattern.match(os.path.basename(path))
    if not m:
        continue
    build, kind, via, _ = m.groups()
    for r in jsonl(path):
        key = (kind, via, r["case"], r["size"], r["recipients"], build)
        runs[key].append(r["ns_per_send"])
        allocs[key].append(r["allocations_per_send"])
modes = ["shared", "built", "adopted", "assembled", "direct"]
for kind in ["aligned", "default"]:
    for via in ["gathered", "http1", "http1-chunked"]:
        cases = sorted({k[2:5] for k in runs if k[:2] == (kind, via)}, key=lambda c: (modes.index(c[0]), c[1], c[2]))
        if not cases:
            continue
        print(f"\n### Fan-out, {kind}, {via}\n")
        print("| mode | size | connections | main | mainws | held | new | new vs main | new vs main's shared | new vs held | mainws vs main | new vs mainws | allocations main / new |")
        print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for mode, size, rec in cases:
            g = lambda b, m=mode: runs.get((kind, via, m, size, rec, b))
            a = lambda b: max(allocs.get((kind, via, mode, size, rec, b), [0]))
            print(f"| {mode} | {size} | {rec} | {cell(g('main'))} | {cell(g('mainws'))} | {cell(g('held'))} | {cell(g('new'))} | {vs(g('new'), g('main'))} | {vs(g('new'), g('main', 'shared'))} | {vs(g('new'), g('held'))} | {vs(g('mainws'), g('main'))} | {vs(g('new'), g('mainws'))} | {a('main'):.3f} / {a('new'):.3f} |")

# Small sends with their storage at eight places.
runs = collections.defaultdict(list)
for path in glob.glob(os.path.join(d, "shift", "*.jsonl")):
    build = os.path.basename(path).rsplit("-", 1)[0]
    for r in jsonl(path):
        runs[(r["case"], r["size"], r["recipients"], build)].append(r["ns_per_send"])
cases = sorted({k[:3] for k in runs}, key=lambda c: (modes.index(c[0]), c[1], c[2]))
print("\n### Small sends, gathered, aligned, storage at eight places, three rounds\n")
print("| mode | size | connections | main | mainws | held | new | new vs main | mainws vs main | new vs mainws | new vs held |")
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
for mode, size, rec in cases:
    g = lambda b: runs.get((mode, size, rec, b))
    print(f"| {mode} | {size} | {rec} | {cell(g('main'))} | {cell(g('mainws'))} | {cell(g('held'))} | {cell(g('new'))} | {vs(g('new'), g('main'))} | {vs(g('mainws'), g('main'))} | {vs(g('new'), g('mainws'))} | {vs(g('new'), g('held'))} |")

# Counts, fan-out.
print("\n### Fan-out counts a send, aligned, gathered, one run\n")
print("| mode | size | connections | instructions main / mainws / held / new | cycles main / mainws / held / new | store-forward blocks main / mainws / held / new | 4K aliases main / mainws / held / new |")
print("| --- | --- | --- | --- | --- | --- | --- |")
for mode in modes:
    for size in [16, 125, 1024, 65536]:
        for rec in [1, 16]:
            c = [counts(os.path.join(d, "perf", f"fanout-{b}-{mode}-{size}-{rec}.txt")) for b in ["main", "mainws", "held", "new"]]
            col = lambda k: " / ".join(f"{x.get(k, 0):.1f}" if x else "—" for x in c)
            print(f"| {mode} | {size} | {rec} | {col('instructions')} | {col('cycles')} | {col('ld_blocks.store_forward')} | {col('ld_blocks_partial.address_alias')} |")

# Bodies.
runs = collections.defaultdict(list)
for path in glob.glob(os.path.join(d, "bodies", "*.jsonl")):
    m = re.match(r"^(main|held|new)-(aligned|default)(-pool)?-(\d)\.jsonl$", os.path.basename(path))
    if not m:
        continue
    build, kind, pool, _ = m.groups()
    for r in jsonl(path):
        runs[(kind, bool(pool), r["case"], r["size"], build)].append(r["ns_per_unit"])
for kind in ["aligned", "default"]:
    for pool in [False, True]:
        cases = sorted({k[2:4] for k in runs if k[:2] == (kind, pool)})
        print(f"\n### Bodies, {kind}{', pooled' if pool else ''}\n")
        print("| case | size | main | held | new | new vs main | new vs held |")
        print("| --- | --- | --- | --- | --- | --- | --- |")
        for case, size in cases:
            g = lambda b: runs.get((kind, pool, case, size, b))
            print(f"| {case} | {size} | {cell(g('main'))} | {cell(g('held'))} | {cell(g('new'))} | {vs(g('new'), g('main'))} | {vs(g('new'), g('held'))} |")
