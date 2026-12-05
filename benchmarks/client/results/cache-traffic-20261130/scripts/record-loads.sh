set -eu
cd ~/cache-lines
exec 9</tmp/base-benchmark-host.lock
flock 9
B=main/benchmarks/client/target/release/base-http-client-benchmark
for impl in base-open hyper; do
  python3 diag.py $B $impl --out out --seconds 3 --label $impl --concurrency 32 \
    --client-wrap "perf record -q -e mem_load_retired.l1_miss:upp,mem_load_retired.fb_hit:upp -d -c 2003 --call-graph fp --user-callchains -o out/$impl.data" > out-$impl.log 2>&1 || { echo "$impl failed"; tail -5 out-$impl.log; }
  grep -o '"requests": [0-9]*' out/$impl.json | head -1
done
