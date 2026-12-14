"""Medians per case for main, old, buffers and variant, with each against
main and buffers against old and variant; "apart" when every run of one is
faster than every run of the other."""
import json, statistics, sys
from pathlib import Path
d = Path(sys.argv[1])
def load(n):
    r = {}
    for p in sorted(d.glob(f"{n}-[0-9].jsonl")):
        for l in p.read_text().splitlines():
            x = json.loads(l); r.setdefault((x["case"], x["size"]), []).append(x["ns_per_unit"])
    return r
def ch(b, o):
    v = (statistics.median(o) / statistics.median(b) - 1) * 100
    a = max(o) < min(b) or min(o) > max(b)
    return f"{v:+.1f}%{' apart' if a else ''}"
m, o, b, v = (load(n) for n in ("main", "old", "buffers", "variant"))
print("| Case | main ns | old vs main | new vs main | no threshold vs main | new vs old | new vs no threshold |")
print("|---|---|---|---|---|---|---|")
for k in m:
    print(f"| {k[0]} {k[1]} | {statistics.median(m[k]):,.0f} | {ch(m[k], o[k])} | {ch(m[k], b[k])} | {ch(m[k], v[k])} | {ch(o[k], b[k])} | {ch(v[k], b[k])} |")
