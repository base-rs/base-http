import json, re, subprocess
for impl in ("base-open", "hyper"):
    n = json.load(open(f"rfo/{impl}.json"))["server"]["requests"]
    text = subprocess.run(["perf", "report", "-i", f"rfo/{impl}.data", "--stdio", "--no-children",
                           "-s", "dso,sym", "--percent-limit", "1.5"], capture_output=True, text=True).stdout
    for section in text.split("# Samples:")[1:]:
        ev = re.search(r"of event '([^']+)'", section).group(1)
        total = int(re.search(r"Event count \(approx\.\): (\d+)", section).group(1))
        print(f"=== {impl} {ev}: {total/n:.1f} per response")
        for line in section.splitlines():
            m = re.match(r"\s+([\d.]+)%\s+(.*)", line)
            if m:
                print(f"  {float(m.group(1))*total/100/n:6.1f}  {m.group(2).strip()[:150]}")
