#!/usr/bin/env bash
# Instruction-sampled profiles, user only, pinned, under the benchmark lock.
set -euo pipefail
cd "$HOME/Developer/claude-bench/body-buffers-20261214"
exec 9>/tmp/base-benchmark-host.lock
flock 9
OUT=$1; shift
TREES=${TREES:-main frames buffers}
mkdir -p "$OUT"
declare -A BIN=([main]=main/benchmarks/bodies/target-fp/release/base-http-bodies-benchmark [frames]=frames/base-http-buffers/benchmarks/bodies/target-fp/release/base-http-bodies-benchmark [buffers]=buffers/base-http-body-buffers/benchmarks/bodies/target-fp/release/base-http-bodies-benchmark)
for case in "$@"; do
  name=${case//\//_}
  for t in $TREES; do
    perf record -q -e ${EVENT:-instructions:u} -c ${PERIOD:-1500007} -g -o "$OUT/$t-$name.data" taskset -c 3 "${BIN[$t]}" ${SECONDS_PER:-20} "$case" > "$OUT/$t-$name.jsonl" 2>/dev/null
  done
done
