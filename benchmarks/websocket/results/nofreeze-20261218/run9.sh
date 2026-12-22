#!/usr/bin/env bash
# The round without freezing: the session benchmark for the floor (this
# round's build with SESSION_DECODER=floor), main at #128 with main.patch, the
# previous round's branch before freezing (r5) and this one (r8), all with the
# same harness, by default and with branches within 32-byte boundaries; five
# runs alternating, each case in a process of its own, then perf stat counts
# per case. Then large text arriving over reads of 4 and 16 KiB, with cache
# misses, and the kept forms. Falcon is stopped only while this runs, and
# restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/websocket-decoder-r8
cd "$HERE"
echo $$ > run9.pid
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
	rm -f "$HERE/run9.pid"
}
trap restart EXIT
mkdir -p results/perf results/reads results/keep
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
R5=$HOME/Developer/claude-bench/websocket-decoder-r5/branch/benchmarks/websocket
declare -A DEFAULT=([floor]=$HERE/branch/benchmarks/websocket/target [main]=$HERE/main/benchmarks/websocket/target [r5]=$R5/target-h8 [r8]=$HERE/branch/benchmarks/websocket/target)
declare -A ALIGNED=([floor]=$HERE/branch/benchmarks/websocket/target-jcc [main]=$HERE/main/benchmarks/websocket/target-jcc [r5]=$R5/target-h8-jcc [r8]=$HERE/branch/benchmarks/websocket/target-jcc)
BUILDS="floor main r5 r8"
# name bin-dir [env...]: one run of the binary, the floor's when named so.
run() {
	local name=$1 dir=$2
	shift 2
	if [ "$name" = floor ]; then
		env SESSION_DECODER=floor "$@" taskset -c 3 $dir/release/session 1
	else
		env "$@" taskset -c 3 $dir/release/session 1
	fi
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
			e=X=1; [ $name = floor ] && e=SESSION_DECODER=floor
			env $e SESSION_CASE=$kind/$size perf stat -e task-clock,cycles,instructions,page-faults,ld_blocks.store_forward -x, \
				-o results/perf/$name-$kind-$size.txt taskset -c 3 $dir/release/session 1 > results/perf/$name-$kind-$size.jsonl
		done
	done
done
echo "perf done $(date +%T)"
# Large messages arriving over many reads: aligned builds, five runs
# alternating, then cache misses.
READS="text/65536 text/1048576 fragmented-text/65536 fragmented-text/1048576 binary/65536 binary/1048576"
for n in 1 2 3 4 5; do
	for limit in 4096 16384; do
		for c in $READS; do
			for name in $BUILDS; do
				run $name ${ALIGNED[$name]} SESSION_READ_LIMIT=$limit SESSION_CASE=$c >> results/reads/$name-$limit-$n.jsonl
			done
		done
	done
	echo "reads $n $(date +%T)"
done
for limit in 4096 16384; do
	for c in $READS; do
		for name in $BUILDS; do
			e=X=1; [ $name = floor ] && e=SESSION_DECODER=floor
			f=${c/\//-}
			env $e SESSION_READ_LIMIT=$limit SESSION_CASE=$c perf stat -e cycles,instructions,l1-dcache-load-misses,l2_rqsts.miss,llc-load-misses -x, \
				-o results/reads/perf-$name-$limit-$f.txt taskset -c 3 ${ALIGNED[$name]}/release/session 1 > results/reads/perf-$name-$limit-$f.jsonl
		done
	done
done
echo "reads perf done $(date +%T)"
# Kept forms, this round's aligned build, five runs alternating.
for n in 1 2 3 4 5; do
	for keep in shared box vec pool; do
		for kind in binary-kept text-kept; do
			for size in 16 125 1024 16384 65536 1048576; do
				run r8 ${ALIGNED[r8]} SESSION_KEEP=$keep SESSION_CASE=$kind/$size >> results/keep/$keep-$n.jsonl
			done
		done
	done
	echo "keep $n $(date +%T)"
done
echo "all done $(date +%T)"
