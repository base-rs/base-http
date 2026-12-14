#!/usr/bin/env bash
# Sample the slow cases of each tree, pinned to CPU 3, with call graphs from
# frame pointers, and count cycles, instructions, branch misses and
# instruction-cache misses. Falcon is stopped only while this runs.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/body-buffers-20261214
cd "$HERE"
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
}
trap restart EXIT
OUT=${1:-prof}
shift || true
CASES=${*:-respond-static/1024 respond-owned/1024 respond-shared/1024 respond-static/65536 small-length-each small-length-kept small-chunked-each channel-64 read-chunked-8k/16384}
mkdir -p "$OUT"
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 10
declare -A BIN=(
	[main]=main/benchmarks/bodies/target-fp/release/base-http-bodies-benchmark
	[frames]=frames/base-http-buffers/benchmarks/bodies/target-fp/release/base-http-bodies-benchmark
	[buffers]=buffers/base-http-body-buffers/benchmarks/bodies/target-fp/release/base-http-bodies-benchmark
)
for case in $CASES; do
	name=${case//\//_}
	for tree in main frames buffers; do
		perf record -q -F 2999 -g -o "$OUT/$tree-$name.data" taskset -c 3 "${BIN[$tree]}" 2 "$case" > "$OUT/$tree-$name.jsonl"
		perf stat -x, -e cycles,instructions,branches,branch-misses,L1-icache-load-misses,iTLB-load-misses -o "$OUT/$tree-$name.stat" \
			taskset -c 3 "${BIN[$tree]}" 2 "$case" > "$OUT/$tree-$name.stat.jsonl"
	done
	echo "profiled $case"
done
echo finished
