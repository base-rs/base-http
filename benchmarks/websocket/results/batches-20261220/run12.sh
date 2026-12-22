#!/usr/bin/env bash
# The final round, counted lending and decode_messages: the session benchmark for the
# floor (this round's build with SESSION_DECODER=floor), main at #128 with
# main.patch, the branch before freezing (r5), this round's build reading by
# decode_message (r10) and by decode_messages (r10b, SESSION_BATCH=1), all
# with the same harness, by default and with branches within 32-byte
# boundaries; five runs alternating, each case in a process of its own, then
# perf stat counts per case. Then large messages over reads of 4 and 16 KiB,
# with cache misses, against the last round's build lending with a counted
# share (r9). Falcon is stopped only while this runs, and restarted however it
# exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/websocket-decoder-r11
cd "$HERE"
echo $$ > run12.pid
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	sleep 5
	systemctl is-active --quiet falcon.service || sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
	rm -f "$HERE/run12.pid"
}
trap restart EXIT
mkdir -p results/perf results/reads
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
R5=$HOME/Developer/claude-bench/websocket-decoder-r5/branch/benchmarks/websocket
R9=$HOME/Developer/claude-bench/websocket-decoder-r9
B=$HERE/branch/benchmarks/websocket
declare -A DEFAULT=([floor]=$B/target [main]=$R9/main/benchmarks/websocket/target [r5]=$R5/target-h9 [r11]=$B/target [r11b]=$B/target [r9]=$R9/branch/benchmarks/websocket/target)
declare -A ALIGNED=([floor]=$B/target-jcc [main]=$R9/main/benchmarks/websocket/target-jcc [r5]=$R5/target-h9-jcc [r11]=$B/target-jcc [r11b]=$B/target-jcc [r9]=$R9/branch/benchmarks/websocket/target-jcc)
BUILDS="floor main r5 r11 r11b"
# The environment a build runs in.
envof() {
	case $1 in
		floor) echo SESSION_DECODER=floor ;;
		r11b) echo SESSION_BATCH=1 ;;
		*) echo X=1 ;;
	esac
}
run() { # name dir [env...]
	local name=$1 dir=$2
	shift 2
	env $(envof $name) "$@" taskset -c 3 $dir/release/session 1
}
for n in 1 2 3 4 5; do
	for name in $BUILDS; do run $name ${DEFAULT[$name]} > results/session-$name-$n.jsonl; done
	for name in $BUILDS; do run $name ${ALIGNED[$name]} > results/aligned-$name-$n.jsonl; done
	echo "run $n $(date +%T)"
done
for name in $BUILDS; do
	dir=${DEFAULT[$name]}
	for kind in binary binary-kept text text-unchecked text-mixed text-mixed-unchecked fragmented text-kept fragmented-text; do
		for size in 16 125 1024 16384 65536 1048576; do
			if [ $name = main ] && [[ $kind == *-unchecked ]]; then continue; fi
			env $(envof $name) SESSION_CASE=$kind/$size perf stat -e task-clock,cycles,instructions,page-faults,ld_blocks.store_forward -x, \
				-o results/perf/$name-$kind-$size.txt taskset -c 3 $dir/release/session 1 > results/perf/$name-$kind-$size.jsonl
		done
	done
done
echo "all done $(date +%T)"
