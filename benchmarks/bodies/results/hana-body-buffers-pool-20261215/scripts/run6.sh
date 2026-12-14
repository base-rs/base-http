#!/usr/bin/env bash
# The fourth round, after the pool lease fix, of the three-way comparison on hana: main (0d1ec075 with main.patch), the
# reviewed buffer-frames branch on base-scheduler's buffers branch, and
# body-buffers on base-buffer. The bodies benchmark, five runs alternating,
# each candidate also with pooled storage for the buffers the harness keeps;
# instructions and cycles for selected cases; then the client benchmark's
# proxy role for each candidate against main's proxy, with heap and pooled
# storage. Falcon is stopped only while this runs, and restarted however it
# exits.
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
mkdir -p results6/bodies
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
declare -A BIN=(
	[main]=main/benchmarks/bodies/target/release/base-http-bodies-benchmark
	[frames]=frames/base-http-buffers/benchmarks/bodies/target/release/base-http-bodies-benchmark
	[buffers]=buffers/base-http-body-buffers/benchmarks/bodies/target/release/base-http-bodies-benchmark
)
for run in 1 2 3 4 5; do
	for name in main frames buffers; do
		taskset -c 3 ${BIN[$name]} 1 > results6/bodies/$name-$run.jsonl
	done
	for name in frames buffers; do
		for filter in read channel; do
			BODIES_POOL=1 taskset -c 3 ${BIN[$name]} 1 $filter >> results6/bodies/$name-pooled-$run.jsonl
		done
	done
	echo "bodies run $run"
done
for name in main frames buffers; do
	for case in read-length forward-length forward-chunked-8k small-length-kept small-chunked-kept respond-owned/1024 respond-static/1024 respond-owned/65536 respond-static/65536 respond-shared/65536 channel-64 channel-16384; do
		perf stat -e cycles,instructions -x, -o "results6/bodies/perf-$name-${case//\//_}.txt" \
			taskset -c 3 "${BIN[$name]}" 1 "$case" > "results6/bodies/perf-$name-${case//\//_}.jsonl"
	done
done
echo "perf done"
# 64 KiB responses each in a process of their own, so that no earlier case
# decides where the heap places their bodies.
for run in 1 2 3 4 5; do
	for name in main frames buffers; do
		for case in respond-owned/65536 respond-shared/65536 respond-static/65536; do
			taskset -c 3 ${BIN[$name]} 1 $case >> results6/bodies/$name-alone-$run.jsonl
		done
	done
done
echo finished
