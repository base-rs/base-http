#!/usr/bin/env python3
# Fan-out: medians and ranges of nanoseconds per message sent to one
# connection, for this round's shared (write_message), direct (encoded
# and copied from the owned message) and copied (from a slice) sends and main's copied
# ones, allocations per send, and the same written to /dev/null.
# Usage: fanout15.py RESULTS_DIR
import glob, json, os, statistics, sys

d = os.path.join(sys.argv[1], "fanout")
runs, allocs, writes = {}, {}, {}
for path in glob.glob(os.path.join(d, "*.jsonl")):
    build, which = os.path.basename(path)[:-6].split("-")
    for line in open(path):
        if line.startswith("{"):
            r = json.loads(line)
            key = (r["size"], r["recipients"])
            name = f"{build} {r['case']}"
            if which == "write":
                writes.setdefault(key, {})[name] = r["ns_per_send"]
            else:
                runs.setdefault(key, {}).setdefault(name, []).append(r["ns_per_send"])
                allocs.setdefault(key, {})[name] = r["allocations_per_send"]

def apart(a, b):
    if max(a) < min(b):
        return "faster"
    if min(a) > max(b):
        return "SLOWER"
    return "overlap"

names = ["ours shared", "ours assembled", "ours built", "ours adopted", "ours direct", "ours copy", "main copy"]
print("| size | recipients | " + " | ".join(names) + " | shared vs direct | assembled vs shared | built vs shared | adopted vs shared | built vs main | assembled vs direct | shared vs copy | shared vs main | allocations per send | written: " + " / ".join(names) + " |")
print("|" + " --- |" * 18)
for key in sorted(runs):
    b = runs[key]
    med = {k: statistics.median(v) for k, v in b.items()}
    cells = [f"{med[k]:,.1f} [{min(b[k]):,.1f}–{max(b[k]):,.1f}]" if k in b else "—" for k in names]
    vs = lambda x, y: f"{(med[x] / med[y] - 1) * 100:+.1f}% {apart(b[x], b[y])}" if x in med and y in med else ""
    al = " / ".join(f"{allocs[key].get(k, 0):.2f}" for k in names)
    wr = " / ".join(f"{writes.get(key, {}).get(k, 0):,.1f}" for k in names)
    print(f"| {key[0]} | {key[1]} | " + " | ".join(cells) + f" | {vs('ours shared', 'ours direct')} | {vs('ours assembled', 'ours shared')} | {vs('ours built', 'ours shared')} | {vs('ours adopted', 'ours shared')} | {vs('ours built', 'main copy')} | {vs('ours assembled', 'ours direct')} | {vs('ours shared', 'ours copy')} | {vs('ours shared', 'main copy')} | {al} | {wr} |")
