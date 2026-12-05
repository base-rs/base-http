import collections, json, re, subprocess, sys
impl = sys.argv[1]
B = "main/benchmarks/client/target/release/base-http-client-benchmark"
n = json.load(open(f"out/{impl}.json"))["server"]["requests"]
sections = []
for line in subprocess.run(["readelf", "-SW", B], capture_output=True, text=True).stdout.splitlines():
    m = re.match(r"\s*\[\s*\d+\]\s+(\S+)\s+\S+\s+([0-9a-f]+)\s+[0-9a-f]+\s+([0-9a-f]+)", line)
    if m and int(m.group(2), 16):
        sections.append((int(m.group(2), 16), int(m.group(2), 16) + int(m.group(3), 16), m.group(1)))
base = None
for line in subprocess.run(["perf", "script", "-i", f"out/{impl}.data", "--show-mmap-events", "-F", "comm"], capture_output=True, text=True).stdout.splitlines():
    if "PERF_RECORD_MMAP" in line and B.split("/")[-1] in line and "r-xp" not in line:
        m = re.search(r"\[(0x[0-9a-f]+)\((0x[0-9a-f]+)\) @ (0x[0-9a-f]+|0)", line)
        if m and base is None:
            base = int(m.group(1), 16) - int(m.group(3), 16)
by_section = collections.Counter(); by_code = collections.Counter(); by_line = collections.Counter()
out = subprocess.run(["perf", "script", "-G", "-i", f"out/{impl}.data", "-F", "event,ip,sym,addr"], capture_output=True, text=True).stdout
for line in out.splitlines():
    if "l1_miss" not in line:
        continue
    parts = line.split(None, 3)
    addr = int(parts[1], 16); sym = parts[3] if len(parts) > 3 else "?"
    if sym.strip() == "[unknown]":
        sym = "libc?"
    off = addr - base
    name = next((s for lo, hi, s in sections if lo <= off < hi), None)
    if name is None:
        continue
    by_section[name] += 1
    by_code[(name, re.sub(r"\+0x[0-9a-f]+$", "", sym.strip())[:150])] += 1
    by_line[(name, off & ~63)] += 1
scale = 2003 / n
print(f"{impl}: base {base:#x}")
for name, c in by_section.most_common():
    print(f"  {c*scale:6.1f}/response  {name}  distinct lines {sum(1 for (s, _) in by_line if s == name)}")
for (name, sym), c in by_code.most_common(30):
    print(f"  {c*scale:5.1f}  {name:13} {sym}")
