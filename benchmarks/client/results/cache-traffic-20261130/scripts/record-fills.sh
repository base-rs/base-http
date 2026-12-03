set -e
cd ~/cache-lines
exec 9</tmp/base-benchmark-host.lock
flock 9
B=main/benchmarks/client/target/release/base-http-client-benchmark
for impl in base-open hyper; do
  python3 diag.py $B $impl --out rfo --seconds 3 --label $impl --concurrency 32 \
    --client-wrap "perf record -q -e l2_rqsts.all_rfo:u,l1d.replacement:u -c 1009 -o rfo/$impl.data" > /dev/null 2>&1
done
# reports.sh summarizes these recordings with rfo2.py.
