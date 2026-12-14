"""Per-symbol self time in nanoseconds per unit for main, frames and buffers
from perf reports, sorted by buffers' excess over main."""
import json, re, subprocess, sys
from pathlib import Path

directory, case = Path(sys.argv[1]), sys.argv[2]
limit = int(sys.argv[3]) if len(sys.argv) > 3 else 25


def load(tree):
    units = sum(json.loads(line)["units"] for line in (directory / f"{tree}-{case}.jsonl").read_text().splitlines())
    report = subprocess.run(["perf", "report", "-i", str(directory / f"{tree}-{case}.data"), "--no-children", "-n",
                             "--sort", "symbol", "--stdio", "-g", "none"], capture_output=True, text=True).stdout
    header = re.search(r"# Samples: (\d+)", report)
    symbols = {}
    for line in report.splitlines():
        match = re.match(r"\s+([\d.]+)%\s+(\d+)\s+\[(.)\]\s+(.*)$", line)
        if match:
            name = re.sub(r"::\{closure#\d+\}", "{c}", match.group(4).strip())
            name = re.sub(r"0x[0-9a-f]+", "0x?", name)
            symbols[name] = symbols.get(name, 0) + int(match.group(2))
    # Samples at 2999 Hz, so each is 1/2999 s.
    return {name: count / 2999 * 1e9 / units for name, count in symbols.items()}


m, f, b = load("main"), load("frames"), load("buffers")
print(f"total ns/unit: main {sum(m.values()):.1f} frames {sum(f.values()):.1f} buffers {sum(b.values()):.1f}")
names = set(m) | set(f) | set(b)
rows = sorted(names, key=lambda name: -(b.get(name, 0) - m.get(name, 0)))
for name in rows[:limit] + rows[-8:]:
    print(f"{m.get(name, 0):7.1f} {f.get(name, 0):7.1f} {b.get(name, 0):7.1f}  {b.get(name,0)-m.get(name,0):+6.1f}  {name[:150]}")
