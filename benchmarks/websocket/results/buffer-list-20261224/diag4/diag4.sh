#!/usr/bin/env bash
# Built 16-byte gathered fan-out on hana, slower than main at every swept
# placement: main against new, aligned and default, to 16 and 1 connections,
# at four swept placements and the harness's own, eight groups of three
# events with cycles and instructions; then precise cycles with the copy's
# operands at the slowest placement; then step 1's remaining session misses,
# main against mainws against new, with front-end and stall counts. Three
# alternating rounds, each case and group in a process of its own, pinned to
# CPU 3. Built under the lock; falcon and jellyfin are stopped only while
# measuring and restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/buffer-list-diag4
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
for tree in main new; do
	(cd $HERE/$tree/benchmarks/websocket && RUSTFLAGS="$JCC" CARGO_PROFILE_RELEASE_DEBUG=line-tables-only CARGO_TARGET_DIR=target-dbg cargo build -q --release --bin fanout)
done
echo "built $(date +%T)"
# Three events a group with cycles and instructions: the NMI watchdog holds
# one of the four general counters.
G1=cycles,instructions,mem_inst_retired.split_loads,mem_inst_retired.split_stores,ld_blocks.store_forward
G2=cycles,instructions,ld_blocks_partial.address_alias,ld_blocks.no_sr,machine_clears.count
G3=cycles,instructions,idq.dsb_uops,idq.mite_uops,idq.ms_uops
G4=cycles,instructions,frontend_retired.dsb_miss,icache_64b.iftag_miss,icache_64b.iftag_stall
G5=cycles,instructions,baclears.any,dsb2mite_switches.count,dsb2mite_switches.penalty_cycles
G6=cycles,instructions,cycle_activity.stalls_total,resource_stalls.any,int_misc.recovery_cycles
G7=cycles,instructions,resource_stalls.sb,cycle_activity.stalls_mem_any,mem_inst_retired.all_stores
G8=cycles,instructions,mem_inst_retired.all_loads,uops_issued.any,rs_events.empty_cycles
FANOUT_GROUPS="g1:$G1 g2:$G2 g3:$G3 g4:$G4 g5:$G5 g6:$G6 g7:$G7 g8:$G8"
SESSION_GROUPS="g3:$G3 g5:$G5 g6:$G6"
mkdir -p results regs
sudo -n systemctl stop falcon.service
sudo -n systemctl stop jellyfin.service
stopped=1
echo "falcon: $(systemctl is-active falcon.service || true) jellyfin: $(systemctl is-active jellyfin.service || true)"
sleep 30
uptime
# One case's counts, a process for each group: groups, name, then the
# command's environment and binary.
measure() {
	local groups=$1 name=$2; shift 2
	for group in $groups; do
		local g=${group%%:*} events=${group#*:}
		perf stat -e "{$events}" -x, -o results/$name-$g-$n.txt env "$@" > results/$name-$g-$n.jsonl
	done
}
for n in 1 2 3; do
	for kind in aligned default; do
		target=target; [ $kind = aligned ] && target=target-jcc
		for shift in own 0 1040 1552 2576; do
			for recipients in 16 1; do
				for tree in main new; do
					if [ $shift = own ]; then
						measure "$FANOUT_GROUPS" fanout-$kind-$tree-built-16-$recipients-$shift FANOUT_CASE=built/16/$recipients taskset -c 3 $HERE/$tree/benchmarks/websocket/$target/release/fanout 0.5
					else
						measure "$FANOUT_GROUPS" fanout-$kind-$tree-built-16-$recipients-$shift FANOUT_SHIFT=$shift FANOUT_CASE=built/16/$recipients taskset -c 3 $HERE/$tree/benchmarks/websocket/$target/release/fanout 0.5
					fi
				done
			done
		done
	done
	# Session: the default build's decode_messages misses, and the aligned
	# build's misses in the last three runs.
	for spec in default:b:fragmented/16 default:b:fragmented/125 aligned:b:binary/65536 aligned:b:binary-kept/1048576 aligned:b:text-mixed/65536 aligned:b:fragmented/1024 aligned:b:fragmented-text/125 aligned:b:fragmented-text/1024 aligned:b:fragmented-text/1048576 aligned:-:fragmented-text/16384; do
		kind=${spec%%:*}; rest=${spec#*:}; batch=${rest%%:*}; case=${rest#*:}
		target=target; [ $kind = aligned ] && target=target-jcc
		env=X=1; [ $batch = b ] && env=SESSION_BATCH=1
		for tree in main mainws new; do
			measure "$SESSION_GROUPS" session-$kind-$tree$([ $batch = b ] && echo b)-${case/\//-} $env SESSION_CASE=$case taskset -c 3 $HERE/$tree/benchmarks/websocket/$target/release/session 1
		done
	done
	echo "round $n $(date +%T)"
done
# Precise cycles with the copies' operands, at the slowest placement.
for tree in main new; do
	binary=$HERE/$tree/benchmarks/websocket/target-dbg/release/fanout
	cp $binary regs/fanout-$tree
	FANOUT_SHIFT=2576 FANOUT_CASE=built/16/16 perf record -q -e cycles:ppu --user-regs=si,di,dx -c 20011 -o regs/$tree.data taskset -c 3 $binary 2 > regs/$tree.jsonl
done
echo "sampled $(date +%T)"
