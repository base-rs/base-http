"""Self user instructions per unit by symbol from instruction-sampled perf
data (period given), for main, frames and buffers, sorted by buffers' excess."""
import json, re, subprocess, sys
from pathlib import Path

directory, case, period = Path(sys.argv[1]), sys.argv[2], float(sys.argv[3])
limit = int(sys.argv[4]) if len(sys.argv) > 4 else 30


def load(tree):
    units = sum(json.loads(l)["units"] for l in (directory / f"{tree}-{case}.jsonl").read_text().splitlines() if l.strip())
    report = subprocess.run(["perf", "report", "-i", str(directory / f"{tree}-{case}.data"), "--no-children", "-n",
                             "--sort", "symbol", "--stdio", "-g", "none"], capture_output=True, text=True).stdout
    symbols = {}
    for line in report.splitlines():
        m = re.match(r"\s+[\d.]+%\s+(\d+)\s+\[(.)\]\s+(.*)$", line)
        if m:
            name = re.sub(r"::\{closure#\d+\}", "{c}", m.group(3).strip())
            name = re.sub(r"0x[0-9a-f]+", "0x?", name)
            symbols[name] = symbols.get(name, 0) + int(m.group(1))
    return {n: c * period / units for n, c in symbols.items()}


trees = [t for t in ("main", "frames", "buffers") if (directory / f"{t}-{case}.data").exists()]
d = {t: load(t) for t in trees}
print("total instructions/unit: " + " ".join(f"{t} {sum(d[t].values()):,.0f}" for t in trees))
names = set().union(*d.values())
rows = sorted(names, key=lambda n: -(d["buffers"].get(n, 0) - d["main"].get(n, 0)))
for n in rows[:limit] + ["..."] + rows[-12:]:
    if n == "...":
        print("..."); continue
    print(" ".join(f"{d[t].get(n, 0):8.0f}" for t in trees) + f"  {d['buffers'].get(n,0)-d['main'].get(n,0):+7.0f}  {n[:140]}")
