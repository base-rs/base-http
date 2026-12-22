#!/usr/bin/env bash
# Confirmation of #130 at e36e4ec5 (r22, and r22b by decode_messages), the
# fix for decode_messages on fragmented messages, against d9dea7c8 (r19,
# r19b), r12 and main at #128 with main.patch, same harness, by default and
# with branches within 32-byte boundaries; three runs alternating, each case
# in a process of its own, perf stat counts for the cases the fix touches and
# controls, and three fan-out runs, aligned. Built under the lock; falcon is
# stopped only while measuring, and restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/websocket-decoder-r22
cd "$HERE"
echo $$ > run22.pid
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	sleep 5
	systemctl is-active --quiet falcon.service || sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
	rm -f "$HERE/run22.pid"
}
trap restart EXIT
B=$HERE/branch/benchmarks/websocket
(cd $B && cargo build -q --release --bin session --bin fanout && CARGO_TARGET_DIR=target-jcc RUSTFLAGS="-C llvm-args=-x86-branches-within-32B-boundaries" cargo build -q --release --bin session --bin fanout)
echo "built $(date +%T)"
mkdir -p results/perf
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
R12=$HOME/Developer/claude-bench/websocket-decoder-r12/branch/benchmarks/websocket
M=$HOME/Developer/claude-bench/websocket-decoder-r13/main/benchmarks/websocket
R19=$HOME/Developer/claude-bench/websocket-decoder-r19/branch/benchmarks/websocket
declare -A DEFAULT=([main]=$M/target [r12]=$R12/target [r19]=$R19/target [r19b]=$R19/target [r22]=$B/target [r22b]=$B/target)
declare -A ALIGNED=([main]=$M/target-jcc [r12]=$R12/target-jcc [r19]=$R19/target-jcc [r19b]=$R19/target-jcc [r22]=$B/target-jcc [r22b]=$B/target-jcc)
BUILDS="main r12 r19 r19b r22 r22b"
envof() {
	case $1 in
		r19b|r22b) echo SESSION_BATCH=1 ;;
		*) echo X=1 ;;
	esac
}
run() { # name dir
	env $(envof $1) taskset -c 3 $2/release/session 1
}
for n in 1 2 3; do
	for name in $BUILDS; do run $name ${DEFAULT[$name]} > results/session-$name-$n.jsonl; done
	for name in $BUILDS; do run $name ${ALIGNED[$name]} > results/aligned-$name-$n.jsonl; done
	echo "run $n $(date +%T)"
done
for name in $BUILDS; do
	dir=${ALIGNED[$name]}
	for kind in binary text text-mixed fragmented fragmented-text; do
		for size in 16 125 1024; do
			env $(envof $name) SESSION_CASE=$kind/$size perf stat -e task-clock,cycles,instructions,ld_blocks.store_forward -x, \
				-o results/perf/$name-$kind-$size.txt taskset -c 3 $dir/release/session 1 > results/perf/$name-$kind-$size.jsonl
		done
	done
done
echo "perf done $(date +%T)"
mkdir -p results/fanout
for n in 1 2 3; do
	taskset -c 3 $B/target-jcc/release/fanout 1 > results/fanout/ours-$n.jsonl
	taskset -c 3 $M/target-jcc/release/fanout 1 > results/fanout/main-$n.jsonl
	echo "fanout $n $(date +%T)"
done
echo "all done $(date +%T)"
