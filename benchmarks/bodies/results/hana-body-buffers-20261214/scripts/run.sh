#!/usr/bin/env bash
# The three-way comparison on hana: main (0d1ec075 with main.patch), the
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
mkdir -p results/bodies results/proxy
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
		taskset -c 3 ${BIN[$name]} 1 > results/bodies/$name-$run.jsonl
	done
	for name in frames buffers; do
		for filter in read channel; do
			BODIES_POOL=1 taskset -c 3 ${BIN[$name]} 1 $filter >> results/bodies/$name-pooled-$run.jsonl
		done
	done
	echo "bodies run $run"
done
for name in main frames buffers; do
	for case in read-length forward-length forward-chunked-8k small-length-kept small-chunked-kept respond-owned/1024 respond-static/1024 respond-owned/65536 respond-static/65536 respond-shared/65536 channel-64 channel-16384; do
		perf stat -e cycles,instructions -x, -o "results/bodies/perf-$name-${case//\//_}.txt" \
			taskset -c 3 "${BIN[$name]}" 1 "$case" > "results/bodies/perf-$name-${case//\//_}.jsonl"
	done
done
echo "perf done"
measure() {
	local tree=$1 name=$2
	shift 2
	(cd $tree/benchmarks/client && python3 -I run.py --binary target/release/base-http-client-benchmark \
		--baseline-binary "$HERE/main/benchmarks/client/target/release/base-http-client-benchmark" \
		--baseline-sources "$HERE/main-sources/sources.tar.gz" \
		--toolchain '' --output "$HERE/results/proxy/$name" --transports tcp \
		--implementations proxy,before-proxy --repeats 5 --seconds 5 --warmup 1 --concurrency 1,32 \
		--client-cpus 1 --proxy-cpus 2 --server-cpus 3,7 "$@") > "results/proxy/$name.log" 2>&1
	echo "done $name"
}
for pool in heap pooled; do
	if [ $pool = pooled ]; then export PROXY_POOL=1; fi
	for candidate in frames:frames/base-http-buffers buffers:buffers/base-http-body-buffers; do
		label=${candidate%%:*}
		tree=${candidate##*:}
		measure $tree $label-$pool-hello
		measure $tree $label-$pool-response-1048576 --payload 1048576
		measure $tree $label-$pool-upload-1048576 --upload 1048576
		measure $tree $label-$pool-upload-chunked-1048576 --upload 1048576 --chunked
		measure $tree $label-$pool-both-65536 --upload 65536 --payload 65536
	done
done
echo finished
