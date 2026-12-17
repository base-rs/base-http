#!/usr/bin/env bash
# After the second review: checked text taken out of the decoder's input as
# it is checked, frozen where it lies or, up to 2 KiB, copied, and the input
# a StreamBuffer again. The session benchmark, with kept and fragmented text
# added, each case in a process of its own, for main, the previous round's
# branch (r5) and this one (r6), all built with the same harness, by default
# and with branches kept within 32-byte boundaries; five runs alternating,
# then perf stat counts per case of the default builds. Falcon is stopped
# only while this runs, and restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/websocket-decoder-r6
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
MAIN=$HOME/Developer/claude-bench/websocket-decoder-r3/main/benchmarks/websocket
R5=$HOME/Developer/claude-bench/websocket-decoder-r5/branch/benchmarks/websocket
R6=$HERE/branch/benchmarks/websocket
declare -A DEFAULT=([main]=$MAIN/target-h6 [r5]=$R5/target-h6 [r6]=$R6/target)
declare -A ALIGNED=([main]=$MAIN/target-h6-jcc [r5]=$R5/target-h6-jcc [r6]=$R6/target-jcc)
for run in 1 2 3 4 5; do
	for name in main r5 r6; do
		taskset -c 3 ${DEFAULT[$name]}/release/session 1 > results/session-$name-$run.jsonl
	done
	for name in main r5 r6; do
		taskset -c 3 ${ALIGNED[$name]}/release/session 1 > results/aligned-$name-$run.jsonl
	done
	echo "run $run $(date +%T)"
done
for name in main r5 r6; do
	bin=${DEFAULT[$name]}/release/session
	for kind in binary binary-kept text text-unchecked text-mixed text-mixed-unchecked fragmented text-kept fragmented-text; do
		for size in 16 125 1024 16384 65536 1048576; do
			if [ $name = main ] && [[ $kind == *-unchecked ]]; then continue; fi
			SESSION_CASE=$kind/$size perf stat -e task-clock,cycles,instructions,page-faults,ld_blocks.store_forward -x, \
				-o results/perf/$name-$kind-$size.txt taskset -c 3 $bin 1 > results/perf/$name-$kind-$size.jsonl
		done
	done
done
echo "perf done"
