#!/usr/bin/env bash
# The round after the keep profile, nine ways: the floor, main at #128 with
# main.patch, r5, the per-read round keeping with take_payload (r12), the
# Copy Message kept as an OwnedMessage before (r15, and r15b by
# decode_messages) and after holding small payloads in the message (r16,
# and r16b), and the fenced-token prototype (tok), all with the same
# harness, by default and with branches within 32-byte boundaries; five runs
# alternating, each case in a process of its own, then perf stat counts per
# case. Then fan-out, this round's shared, direct and copied sends and
# main's copied ones, five runs alternating, aligned, and once written to
# /dev/null. Falcon is stopped only while this runs, and restarted however
# it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/websocket-decoder-r16
cd "$HERE"
echo $$ > run17.pid
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	sleep 5
	systemctl is-active --quiet falcon.service || sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
	rm -f "$HERE/run17.pid"
}
trap restart EXIT
mkdir -p results/perf results/reads
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
R5=$HOME/Developer/claude-bench/websocket-decoder-r5/branch/benchmarks/websocket
R9=$HOME/Developer/claude-bench/websocket-decoder-r9
R12=$HOME/Developer/claude-bench/websocket-decoder-r12/branch/benchmarks/websocket
R13=$HOME/Developer/claude-bench/websocket-decoder-r13/branch/benchmarks/websocket
M=$HOME/Developer/claude-bench/websocket-decoder-r13/main/benchmarks/websocket
R15=$HOME/Developer/claude-bench/websocket-decoder-r15/branch/benchmarks/websocket
T=$HERE/token/benchmarks/websocket
B=$HERE/branch/benchmarks/websocket
declare -A DEFAULT=([floor]=$B/target [main]=$M/target [r5]=$R5/target-h9 [r12]=$R12/target [r15]=$R15/target [r15b]=$R15/target [r16]=$B/target [r16b]=$B/target [tok]=$T/target)
declare -A ALIGNED=([floor]=$B/target-jcc [main]=$M/target-jcc [r5]=$R5/target-h9-jcc [r12]=$R12/target-jcc [r15]=$R15/target-jcc [r15b]=$R15/target-jcc [r16]=$B/target-jcc [r16b]=$B/target-jcc [tok]=$T/target-jcc)
BUILDS="floor main r5 r12 r15 r15b r16 r16b tok"
# The environment a build runs in.
envof() {
	case $1 in
		floor) echo SESSION_DECODER=floor ;;
		r15b | r16b) echo SESSION_BATCH=1 ;;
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
echo "perf done $(date +%T)"
mkdir -p results/fanout
for n in 1 2 3 4 5; do
	taskset -c 3 $B/target-jcc/release/fanout 1 > results/fanout/ours-$n.jsonl
	taskset -c 3 $M/target-jcc/release/fanout 1 > results/fanout/main-$n.jsonl
	echo "fanout $n $(date +%T)"
done
FANOUT_WRITE=1 taskset -c 3 $B/target-jcc/release/fanout 1 > results/fanout/ours-write.jsonl
FANOUT_WRITE=1 taskset -c 3 $M/target-jcc/release/fanout 1 > results/fanout/main-write.jsonl
echo "all done $(date +%T)"
