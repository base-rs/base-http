set -e
cd ~/cache-lines
exec 9</tmp/base-benchmark-host.lock
flock 9
B=main/benchmarks/client/target/release/base-http-client-benchmark
EV=l1d.replacement:u,mem_inst_retired.all_loads:u,mem_inst_retired.all_stores:u,mem_load_retired.l1_miss:u,mem_load_retired.fb_hit:u,l2_rqsts.all_rfo:u,l2_rqsts.all_demand_data_rd:u,l2_rqsts.all_pf:u
for r in 1 2 3; do for impl in base-open hyper; do
  python3 diag.py $B $impl --out fills --seconds 3 --label $impl-r$r --concurrency 32 --client-wrap "perf stat -x , -o fills/$impl-r$r.perf -e $EV" > /dev/null 2>&1
done; done
python3 - <<'PY'
import json, collections, statistics
rows = collections.defaultdict(lambda: collections.defaultdict(list))
for impl in ("base-open", "hyper"):
    for r in (1, 2, 3):
        n = json.load(open(f"fills/{impl}-r{r}.json"))["server"]["requests"]
        for line in open(f"fills/{impl}-r{r}.perf"):
            parts = line.strip().split(",")
            if len(parts) > 3 and parts[0].replace(".", "").isdigit():
                rows[parts[2]][impl].append(float(parts[0]) / n)
for event, by in rows.items():
    b, h = statistics.median(by["base-open"]), statistics.median(by["hyper"])
    print(f"{event:34} base {b:9.1f}  hyper {h:9.1f}  diff {b-h:+8.1f}")
PY
