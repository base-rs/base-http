#!/usr/bin/env bash
# Which backend resource fills in step 1's 125-byte gathered fan-out on hana:
# unshifted, to 1 and 16 connections, main against new, aligned and default,
# with three cases shifted 528 bytes as a control. Four groups of three
# events, each with cycles and instructions, in one pass without multiplexing,
# each in a process of its own, three alternating rounds, pinned to CPU 3.
# Built under the lock; falcon and jellyfin are stopped only while measuring
# and restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/buffer-list-diag2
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
for tree in main new; do
	for kind in default aligned; do
		flags=""; target=target
		if [ $kind = aligned ]; then flags="$JCC"; target=target-jcc; fi
		(cd $HERE/$tree/benchmarks/websocket && RUSTFLAGS="$flags" CARGO_TARGET_DIR=$target cargo build -q --release --bin fanout --bin session)
	done
done
echo "built $(date +%T)"
# Three events a group with cycles and instructions: the NMI watchdog
# holds one of the four general counters. Which backend resource fills.
G1=cycles,instructions,resource_stalls.any,resource_stalls.sb,exe_activity.bound_on_stores
G2=cycles,instructions,cycle_activity.stalls_mem_any,cycle_activity.stalls_l1d_miss,l1d_pend_miss.fb_full
G3=cycles,instructions,mem_inst_retired.all_stores,mem_load_retired.l1_miss,offcore_requests_buffer.sq_full
G4=cycles,instructions,rs_events.empty_cycles,uops_dispatched_port.port_4,mem_inst_retired.stlb_miss_stores
EVENT_GROUPS="g1:$G1 g2:$G2 g3:$G3 g4:$G4"
mkdir -p results
sudo -n systemctl stop falcon.service
sudo -n systemctl stop jellyfin.service
stopped=1
echo "falcon: $(systemctl is-active falcon.service || true) jellyfin: $(systemctl is-active jellyfin.service || true)"
sleep 30
uptime
# One case's counts, a process for each group of events: name, then the
# command's environment and binary.
measure() {
	local name=$1; shift
	for group in $EVENT_GROUPS; do
		local g=${group%%:*} events=${group#*:}
		perf stat -e "{$events}" -x, -o results/$name-$g-$n.txt env "$@" > results/$name-$g-$n.jsonl
	done
}
for n in 1 2 3; do
	for kind in aligned default; do
		target=target; [ $kind = aligned ] && target=target-jcc
		for mode in shared built adopted assembled direct; do
			for recipients in 1 16; do
				for tree in main new; do
					measure fanout-$kind-$tree-$mode-125-$recipients FANOUT_CASE=$mode/125/$recipients taskset -c 3 $HERE/$tree/benchmarks/websocket/$target/release/fanout 0.5
				done
			done
		done
	done
	for mode in shared adopted direct; do
		for tree in main new; do
			measure shift-aligned-$tree-$mode-125-1 FANOUT_SHIFT=528 FANOUT_CASE=$mode/125/1 taskset -c 3 $HERE/$tree/benchmarks/websocket/target-jcc/release/fanout 0.5
		done
	done
	echo "round $n $(date +%T)"
done
echo "all done $(date +%T)"
