#!/usr/bin/env bash
# Diagnostic counts for step 1's misses on hana, no timing claims beyond each
# process's own ns per send. 1: unshifted 125-byte gathered fan-out to 1 and
# 16 connections, main against new, aligned and default, with three cases
# shifted as a control. 2: the default-build session cases at 16 and 125
# bytes that missed, main against mainws against new. Seven groups of three
# events, each with cycles and instructions, in one pass without multiplexing,
# each in a process of its own, three alternating rounds, pinned to CPU 3.
# Built under the lock; falcon and jellyfin are stopped only while measuring
# and restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/buffer-list-diag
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
for tree in main mainws new; do
	for kind in default aligned; do
		flags=""; target=target
		if [ $kind = aligned ]; then flags="$JCC"; target=target-jcc; fi
		(cd $HERE/$tree/benchmarks/websocket && RUSTFLAGS="$flags" CARGO_TARGET_DIR=$target cargo build -q --release --bin fanout --bin session)
	done
done
echo "built $(date +%T)"
# Three events a group with cycles and instructions: the NMI watchdog
# holds one of the four general counters.
G1=cycles,instructions,mem_inst_retired.split_loads,mem_inst_retired.split_stores,ld_blocks.store_forward
G2=cycles,instructions,ld_blocks_partial.address_alias,ld_blocks.no_sr,machine_clears.count
G3=cycles,instructions,idq.dsb_uops,idq.mite_uops,idq.ms_uops
G4=cycles,instructions,frontend_retired.dsb_miss,icache_64b.iftag_miss,icache_64b.iftag_stall
G5=cycles,instructions,baclears.any,dsb2mite_switches.count,dsb2mite_switches.penalty_cycles
G6=cycles,instructions,cycle_activity.stalls_total,resource_stalls.any,int_misc.recovery_cycles
G7=cycles,instructions,uops_issued.any,lsd.uops
EVENT_GROUPS="g1:$G1 g2:$G2 g3:$G3 g4:$G4 g5:$G5 g6:$G6 g7:$G7"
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
	for case in binary/16 text-unchecked/16 text-mixed-unchecked/16 fragmented/125 fragmented-text/16 fragmented-text/125; do
		for tree in main mainws new; do
			measure session-default-$tree-${case/\//-} SESSION_CASE=$case taskset -c 3 $HERE/$tree/benchmarks/websocket/target/release/session 1
		done
	done
	echo "round $n $(date +%T)"
done
echo "all done $(date +%T)"
