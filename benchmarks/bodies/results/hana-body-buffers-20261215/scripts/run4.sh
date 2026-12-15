#!/usr/bin/env bash
# Is the 1 MiB response cost the first-storage sizing? old, buffers and
# firstsize (buffers with the read size as first storage), five alternating
# runs of respond, under the lock with falcon stopped.
set -euo pipefail
cd "$HOME/Developer/claude-bench/body-buffers-20261214"
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() { sudo -n systemctl start falcon.service; echo "falcon: $(systemctl is-active falcon.service)"; }
trap restart EXIT
mkdir -p results4
sudo -n systemctl stop falcon.service
sleep 30
declare -A BIN=([main]=main/benchmarks/bodies/target/release/base-http-bodies-benchmark [old]=old/base-http-body-buffers/benchmarks/bodies/target/release/base-http-bodies-benchmark [buffers]=buffers/base-http-body-buffers/benchmarks/bodies/target/release/base-http-bodies-benchmark [variant]=firstsize/base-http-body-buffers/benchmarks/bodies/target/release/base-http-bodies-benchmark)
for run in 1 2 3 4 5; do
  for name in main old buffers variant; do
    taskset -c 3 ${BIN[$name]} 1 respond >> results4/$name-$run.jsonl
  done
done
echo finished
