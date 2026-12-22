#!/usr/bin/env bash
# After review: the decoder's input lent as an append-only appender, the gap
# between fragments released once it outgrows what is held, sessions reading
# through session::read, and base-buffer's clear returning grown storage.
# Session benchmark (each case in a process of its own) for main, the
# previous round's branch (r4) and this one (r5), as built by default and
# with branches kept within 32-byte boundaries; the bodies benchmark on
# base-buffer 0.1.0 against this 0.1.1. Five runs alternating, then perf stat
# counts per session case of the default builds. Falcon is stopped only while
# this runs, and restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/websocket-decoder-r5
MAIN=$HOME/Developer/claude-bench/websocket-decoder-r3/main
R4=$HOME/Developer/claude-bench/websocket-decoder-r4
cd "$HERE"
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
}
trap restart EXIT
mkdir -p results/perf
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
declare -A WS=([main]=$MAIN [r4]=$R4/branch [r5]=branch)
declare -A BODIES=([buffer010]=$R4/bodies010 [buffer011]=branch)
for run in 1 2 3 4 5; do
	for name in main r4 r5; do
		taskset -c 3 ${WS[$name]}/benchmarks/websocket/target/release/session 1 > results/session-$name-$run.jsonl
	done
	for name in main r4 r5; do
		taskset -c 3 ${WS[$name]}/benchmarks/websocket/target-jcc/release/session 1 > results/aligned-$name-$run.jsonl
	done
	for name in buffer010 buffer011; do
		taskset -c 3 ${BODIES[$name]}/benchmarks/bodies/target/release/base-http-bodies-benchmark 1 > results/bodies-$name-$run.jsonl
	done
	echo "run $run $(date +%T)"
done
for name in main r4 r5; do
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
