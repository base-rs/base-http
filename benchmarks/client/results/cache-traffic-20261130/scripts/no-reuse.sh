cd ~/cache-lines2
EV=task-clock,instructions:u,cycles:u,L1-dcache-load-misses:u,l2_rqsts.all_rfo:u,branch-misses:u
for CASE in "c32:--concurrency 32" "c1:--concurrency 1"; do
  name=${CASE%%:*}; extra=${CASE#*:}
  OUT=out/$name ROUNDS=6 EV=$EV EXTRA="$extra" flock /tmp/base-benchmark-host.lock bash compare.sh \
    main=main:base-open noreuse=noreuse:base-open hyper=main:hyper > out-$name.log 2>&1
  echo "== $name"; grep -E "^ +main|requests_per_second|client_cpu|client_user|instructions:u|client:cycles|L1-dcache|rfo" out-$name.log | grep -v "^server" | cut -c1-150
done
