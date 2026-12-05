set -e
cd ~/cache-lines
exec 9</tmp/base-benchmark-host.lock
flock 9
B=main/benchmarks/client/target/release/base-http-client-benchmark
for impl in base-open hyper; do
  python3 diag.py $B $impl --out stores --seconds 3 --label $impl --concurrency 32 \
    --client-wrap "perf record -q -e mem_inst_retired.all_stores:upp -d -c 1009 -o stores/$impl.data" > /dev/null 2>&1
done
# stores-report.sh summarizes these recordings.
