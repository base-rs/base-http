#!/usr/bin/env bash
# body-buffers before the small-message fixes (old), after them (buffers),
# and after them without the given-data copy threshold and the direct short
# body (variant), against main: five alternating runs of the respond,
# channel and small cases, under the lock with falcon stopped.
set -euo pipefail
cd "$HOME/Developer/claude-bench/body-buffers-20261214"
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() { sudo -n systemctl start falcon.service; echo "falcon: $(systemctl is-active falcon.service)"; }
trap restart EXIT
mkdir -p results3
sudo -n systemctl stop falcon.service
sleep 30
declare -A BIN=([main]=main/benchmarks/bodies/target/release/base-http-bodies-benchmark [old]=old/base-http-body-buffers/benchmarks/bodies/target/release/base-http-bodies-benchmark [buffers]=buffers/base-http-body-buffers/benchmarks/bodies/target/release/base-http-bodies-benchmark [variant]=variant/base-http-body-buffers/benchmarks/bodies/target/release/base-http-bodies-benchmark)
for run in 1 2 3 4 5; do
  for name in main old buffers variant; do
    for filter in respond channel small; do
      taskset -c 3 ${BIN[$name]} 1 $filter >> results3/$name-$run.jsonl
    done
  done
  echo "run $run"
done
echo finished
