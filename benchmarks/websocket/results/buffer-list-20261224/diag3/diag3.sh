#!/usr/bin/env bash
# The 125-byte gathered fan-out stall on hana. 1: main against new against
# new with BufferList 64-byte aligned (al) and new with every block's storage
# 64-byte aligned (blk), scratch copies, unshifted to 1 and 16 connections in
# every mode, and three cases shifted 528 bytes, aligned and default builds,
# three alternating rounds, each case in a process of its own under perf
# stat. 2: precise samples of shared 125 bytes to one connection, unshifted,
# main against new, aligned build with line tables: cycles, and loads and
# stores with their data addresses. Pinned to CPU 3. Built under the lock;
# falcon and jellyfin are stopped only while measuring and restarted however
# it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/buffer-list-diag3
cd "$HERE"
echo $$ > run.pid
exec 9>/tmp/base-benchmark-host.lock
flock 9
stopped=0
restart() {
	if [ $stopped = 1 ]; then
		sudo -n systemctl start falcon.service
		sudo -n systemctl start jellyfin.service
		sleep 5
		systemctl is-active --quiet falcon.service || sudo -n systemctl start falcon.service
		systemctl is-active --quiet jellyfin.service || sudo -n systemctl start jellyfin.service
	fi
	echo "falcon: $(systemctl is-active falcon.service) jellyfin: $(systemctl is-active jellyfin.service)"
	rm -f "$HERE/run.pid"
}
trap restart EXIT
echo "lock held $(date +%T)"
JCC="-C llvm-args=-x86-branches-within-32B-boundaries"
declare -A DIR=([main]=$HERE/main [new]=$HERE/new [al]=$HERE/al/new [blk]=$HERE/blk/new)
for tree in main new al blk; do
	for kind in default aligned; do
		flags=""; target=target
		if [ $kind = aligned ]; then flags="$JCC"; target=target-jcc; fi
		(cd ${DIR[$tree]}/benchmarks/websocket && RUSTFLAGS="$flags" CARGO_TARGET_DIR=$target cargo build -q --release --bin fanout --bin session)
	done
done
for tree in main new; do
	(cd ${DIR[$tree]}/benchmarks/websocket && RUSTFLAGS="$JCC" CARGO_PROFILE_RELEASE_DEBUG=line-tables-only CARGO_TARGET_DIR=target-dbg cargo build -q --release --bin fanout)
done
echo "built $(date +%T)"
mkdir -p results samples
sudo -n systemctl stop falcon.service
sudo -n systemctl stop jellyfin.service
stopped=1
echo "falcon: $(systemctl is-active falcon.service || true) jellyfin: $(systemctl is-active jellyfin.service || true)"
sleep 30
uptime
EVENTS="{cycles,instructions,resource_stalls.any,cycle_activity.stalls_mem_any}"
measure() {
	local name=$1; shift
	perf stat -e "$EVENTS" -x, -o results/$name-$n.txt env "$@" > results/$name-$n.jsonl
}
for n in 1 2 3; do
	for kind in aligned default; do
		target=target; [ $kind = aligned ] && target=target-jcc
		for mode in shared built adopted assembled direct; do
			for recipients in 1 16; do
				for tree in main new al blk; do
					measure fanout-$kind-$tree-$mode-125-$recipients FANOUT_CASE=$mode/125/$recipients taskset -c 3 ${DIR[$tree]}/benchmarks/websocket/$target/release/fanout 0.5
				done
			done
		done
		for mode in shared adopted direct; do
			for tree in main new al blk; do
				measure shift-$kind-$tree-$mode-125-1 FANOUT_SHIFT=528 FANOUT_CASE=$mode/125/1 taskset -c 3 ${DIR[$tree]}/benchmarks/websocket/$target/release/fanout 0.5
			done
		done
	done
	echo "round $n $(date +%T)"
done
# Precise samples, each in a process of its own.
for tree in main new; do
	binary=${DIR[$tree]}/benchmarks/websocket/target-dbg/release/fanout
	cp $binary samples/fanout-$tree
	FANOUT_CASE=shared/125/1 perf record -q -e cycles:pp -c 20011 -o samples/cycles-$tree.data taskset -c 3 $binary 2 > samples/cycles-$tree.jsonl
	FANOUT_CASE=shared/125/1 perf record -q -d -e cpu/mem-loads,ldlat=4/P -c 20011 -o samples/loads-$tree.data taskset -c 3 $binary 2 > samples/loads-$tree.jsonl
	FANOUT_CASE=shared/125/1 perf record -q -d -e cpu/mem-stores/P -c 20011 -o samples/stores-$tree.data taskset -c 3 $binary 2 > samples/stores-$tree.jsonl
done
echo "sampled $(date +%T)"
# Reports, after measuring, with falcon and jellyfin still stopped so that
# nothing else runs before the trap.
for tree in main new; do
	perf report -q -i samples/cycles-$tree.data --stdio --no-children --sort sym 2> /dev/null | head -30 > samples/cycles-$tree-sym.txt
	perf script -i samples/cycles-$tree.data -F ip 2> /dev/null | sort | uniq -c | sort -rn | head -200 > samples/cycles-$tree-ip.txt
	for kind in loads stores; do
		perf script -i samples/$kind-$tree.data -F ip,addr,weight 2> /dev/null > samples/$kind-$tree-script.txt
	done
done
echo "all done $(date +%T)"
