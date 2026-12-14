#!/usr/bin/env bash
# Which earlier case makes owned 64 KiB responses slower in the same
# process: each earlier case alone before it, all before it, and none.
set -euo pipefail
cd "$HOME/Developer/claude-bench/body-buffers-20261214"
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() { sudo -n systemctl start falcon.service; echo "falcon: $(systemctl is-active falcon.service)"; }
trap restart EXIT
sudo -n systemctl stop falcon.service
sleep 20
declare -A BIN=([main]=diag/main/benchmarks/bodies/target/release/base-http-bodies-benchmark [buffers]=diag/buffers/base-http-body-buffers/benchmarks/bodies/target/release/base-http-bodies-benchmark)
OUT=results-diag1; mkdir -p $OUT
PRIORS="none read-length read-chunked-8k read-chunked-64k forward-length forward-chunked small-length-kept small-length-each small-chunked-kept small-chunked-each respond-owned/1024 respond-shared/1024 respond-static/1024 read,forward,small,respond-owned/1024,respond-shared/1024,respond-static/1024"
for run in 1 2 3; do
  for prior in $PRIORS; do
    for t in main buffers; do
      if [ $prior = none ]; then filter=respond-owned/65536; else filter="$prior,respond-owned/65536"; fi
      taskset -c 3 ${BIN[$t]} 1 "$filter" | grep '"respond-owned","size":65536' | sed "s|^|$t $prior |" >> $OUT/owned.txt
    done
  done
done
echo finished
