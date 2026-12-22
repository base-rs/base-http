#!/usr/bin/env bash
# The decoder's fourth step after the fixes, against main on hana: the
# session benchmark (each case in a process of its own, glibc's defaults) and
# the codec benchmark, five runs alternating between main (6745e2e0 with
# main.patch) and websocket-decoder on base-buffer 0.1.1; the bodies
# benchmark, five runs alternating between websocket-decoder's tree on
# base-buffer 0.1.0 and on 0.1.1; then perf stat counts for every session
# case. Falcon is stopped only while this runs, and restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/websocket-decoder-r3
cd "$HERE"
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
}
trap restart EXIT
mkdir -p results
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
declare -A WS=([main]=main [branch]=branch)
declare -A BODIES=([buffer010]=bodies010 [buffer011]=branch)
for run in 1 2 3 4 5; do
	for name in main branch; do
		taskset -c 3 ${WS[$name]}/benchmarks/websocket/target/release/session 1 > results/session-$name-$run.jsonl
	done
	for name in main branch; do
		taskset -c 3 ${WS[$name]}/benchmarks/websocket/target/release/codec 1 > results/codec-$name-$run.jsonl
	done
	for name in buffer010 buffer011; do
		taskset -c 3 ${BODIES[$name]}/benchmarks/bodies/target/release/base-http-bodies-benchmark 1 > results/bodies-$name-$run.jsonl
	done
	echo "run $run $(date +%T)"
done
mkdir -p results/perf
for name in main branch; do
	bin=${WS[$name]}/benchmarks/websocket/target/release/session
	for kind in binary binary-kept text text-unchecked text-mixed text-mixed-unchecked fragmented; do
		for size in 16 125 1024 16384 65536 1048576; do
			if [ $name = main ] && [[ $kind == *-unchecked ]]; then continue; fi
			SESSION_CASE=$kind/$size perf stat -e task-clock,cycles,instructions,page-faults,ld_blocks.store_forward -x, \
				-o results/perf/$name-$kind-$size.txt taskset -c 3 $bin 1 > results/perf/$name-$kind-$size.jsonl
		done
	done
done
echo "perf done"
