#!/usr/bin/env bash
# The per-read round: the session benchmark for the floor (this round's build
# with SESSION_DECODER=floor), main at #128 with main.patch, the branch before
# freezing (r5), the last round's build (r11), and this round's, which reuses
# one body buffer lent the input's room for every read (r12), reading by
# decode_message and by decode_messages (r12b, SESSION_BATCH=1), all with the
# same harness, by default and with branches within 32-byte boundaries; five
# runs alternating, each case in a process of its own, then perf stat counts
# per case. Then large messages over reads of 4 and 16 KiB, with cache
# misses. Falcon is stopped only while this runs, and restarted however it
# exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/websocket-decoder-r12
cd "$HERE"
echo $$ > run13.pid
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	sleep 5
	systemctl is-active --quiet falcon.service || sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
	rm -f "$HERE/run13.pid"
}
trap restart EXIT
mkdir -p results/perf results/reads
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
R5=$HOME/Developer/claude-bench/websocket-decoder-r5/branch/benchmarks/websocket
R9=$HOME/Developer/claude-bench/websocket-decoder-r9
R11=$HOME/Developer/claude-bench/websocket-decoder-r11/branch/benchmarks/websocket
B=$HERE/branch/benchmarks/websocket
declare -A DEFAULT=([floor]=$B/target [main]=$R9/main/benchmarks/websocket/target [r5]=$R5/target-h9 [r12]=$B/target [r12b]=$B/target [r11]=$R11/target)
declare -A ALIGNED=([floor]=$B/target-jcc [main]=$R9/main/benchmarks/websocket/target-jcc [r5]=$R5/target-h9-jcc [r12]=$B/target-jcc [r12b]=$B/target-jcc [r11]=$R11/target-jcc)
BUILDS="floor main r5 r11 r12 r12b"
# The environment a build runs in.
envof() {
	case $1 in
		floor) echo SESSION_DECODER=floor ;;
		r12b) echo SESSION_BATCH=1 ;;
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
READS="text/65536 text/1048576 fragmented-text/65536 fragmented-text/1048576 binary/65536 binary/1048576"
RBUILDS="floor r5 r11 r12"
for n in 1 2 3 4 5; do
	for limit in 4096 16384; do
		for c in $READS; do
			for name in $RBUILDS; do
				run $name ${ALIGNED[$name]} SESSION_READ_LIMIT=$limit SESSION_CASE=$c >> results/reads/$name-$limit-$n.jsonl
			done
		done
	done
	echo "reads $n $(date +%T)"
done
for limit in 4096 16384; do
	for c in $READS; do
		for name in $RBUILDS; do
			f=${c/\//-}
			env $(envof $name) SESSION_READ_LIMIT=$limit SESSION_CASE=$c perf stat -e cycles,instructions,l1-dcache-load-misses,l2_rqsts.miss,llc-load-misses -x, \
				-o results/reads/perf-$name-$limit-$f.txt taskset -c 3 ${ALIGNED[$name]}/release/session 1 > results/reads/perf-$name-$limit-$f.jsonl
		done
	done
done
echo "all done $(date +%T)"
