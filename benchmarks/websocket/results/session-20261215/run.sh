#!/usr/bin/env bash
# The decoder's fourth step against main on hana: the session benchmark (each
# case in a process of its own) and the codec benchmark, five runs
# alternating between main (6745e2e0 with main.patch) and websocket-decoder,
# then perf stat counts for every session case of both. Falcon is stopped
# only while this runs, and restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/websocket-decoder-20261215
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
declare -A TREE=([main]=main [branch]=branch)
for run in 1 2 3 4 5; do
	for name in main branch; do
		taskset -c 3 ${TREE[$name]}/benchmarks/websocket/target/release/session 1 > results/session-$name-$run.jsonl
	done
	for name in main branch; do
		taskset -c 3 ${TREE[$name]}/benchmarks/websocket/target/release/codec 1 > results/codec-$name-$run.jsonl
	done
	echo "run $run $(date +%T)"
done
mkdir -p results/perf
for name in main branch; do
	bin=${TREE[$name]}/benchmarks/websocket/target/release/session
	for kind in binary binary-kept text text-unchecked text-mixed text-mixed-unchecked fragmented; do
		for size in 16 125 1024 16384 65536 1048576; do
			if [ $name = main ] && [[ $kind == *-unchecked ]]; then continue; fi
			SESSION_CASE=$kind/$size perf stat -e task-clock,cycles,instructions,page-faults,cache-misses -x, \
				-o results/perf/$name-$kind-$size.txt taskset -c 3 $bin 1 > results/perf/$name-$kind-$size.jsonl
		done
	done
done
echo "perf done"
