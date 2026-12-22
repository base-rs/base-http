#!/usr/bin/env bash
# The floor round: the session benchmark for the floor (this round's build
# with SESSION_DECODER=floor), main at #128 with main.patch, the previous
# round's branch (r5) and this one (r7), all with the same harness, by default
# and with branches within 32-byte boundaries; five runs alternating, each
# case in a process of its own, then perf stat counts per case. Falcon is
# stopped only while this runs, and restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/websocket-decoder-r7
cd "$HERE"
echo $$ > run8.pid
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
	rm -f "$HERE/run8.pid"
}
trap restart EXIT
mkdir -p results/perf
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
R5=$HOME/Developer/claude-bench/websocket-decoder-r5/branch/benchmarks/websocket
declare -A DEFAULT=([floor]=$HERE/branch/benchmarks/websocket/target [main]=$HERE/main/benchmarks/websocket/target [r5]=$R5/target-h7 [r7]=$HERE/branch/benchmarks/websocket/target)
declare -A ALIGNED=([floor]=$HERE/branch/benchmarks/websocket/target-jcc [main]=$HERE/main/benchmarks/websocket/target-jcc [r5]=$R5/target-h7-jcc [r7]=$HERE/branch/benchmarks/websocket/target-jcc)
run() { # name dir output
	if [ "$1" = floor ]; then SESSION_DECODER=floor taskset -c 3 $2/release/session 1 > $3; else taskset -c 3 $2/release/session 1 > $3; fi
}
for n in 1 2 3 4 5; do
	for name in floor main r5 r7; do run $name ${DEFAULT[$name]} results/session-$name-$n.jsonl; done
	for name in floor main r5 r7; do run $name ${ALIGNED[$name]} results/aligned-$name-$n.jsonl; done
	echo "run $n $(date +%T)"
done
for name in floor main r5 r7; do
	bin=${DEFAULT[$name]}/release/session
	for kind in binary binary-kept text text-unchecked text-mixed text-mixed-unchecked fragmented text-kept fragmented-text; do
		for size in 16 125 1024 16384 65536 1048576; do
			if [ $name = main ] && [[ $kind == *-unchecked ]]; then continue; fi
			env $([ $name = floor ] && echo SESSION_DECODER=floor) SESSION_CASE=$kind/$size perf stat -e task-clock,cycles,instructions,page-faults,ld_blocks.store_forward -x, \
				-o results/perf/$name-$kind-$size.txt taskset -c 3 $bin 1 > results/perf/$name-$kind-$size.jsonl
		done
	done
done
echo "perf done"
