#!/usr/bin/env bash
# Buffer model step 1 on hana: base-http main (0.5, #130), main with only the
# held branch's WebSocket change (mainws), the held branch own-data-in-front
# (held), and base-buffer's BufferList with base-http's buffer-list branch
# (new), with `b` for decode_messages. The session table, by default and
# aligned; fan-out of shared, built, adopted, assembled and direct messages,
# 16 bytes to 1 MiB, to 1, 16 and 256 connections, gathered by default and
# aligned for every build, and through base-http1's writer, fixed and
# chunked, aligned, for main, held and new; the bodies benchmark, with and
# without a pool, for main, held and new. Five alternating rounds, each case
# in a process of its own, pinned to CPU 3. Then small sends gathered with
# their storage at eight places in memory, and perf stat counts once per
# case. Built under the lock; falcon is stopped only while measuring, and
# restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/buffer-list-step1
cd "$HERE"
echo $$ > run.pid
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	sleep 5
	systemctl is-active --quiet falcon.service || sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
	rm -f "$HERE/run.pid"
}
trap restart EXIT
echo "lock held $(date +%T)"
JCC="-C llvm-args=-x86-branches-within-32B-boundaries"
TREES="main mainws held new"
for tree in $TREES; do
	for kind in default aligned; do
		flags=""; target=target
		if [ $kind = aligned ]; then flags="$JCC"; target=target-jcc; fi
		(cd $HERE/$tree/benchmarks/websocket && RUSTFLAGS="$flags" CARGO_TARGET_DIR=$target cargo build -q --release --bin fanout --bin session)
		(cd $HERE/$tree/benchmarks/bodies && RUSTFLAGS="$flags" CARGO_TARGET_DIR=$target cargo build -q --release)
	done
done
echo "built $(date +%T)"
mkdir -p results/session results/fanout results/bodies results/shift results/perf
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
SESSIONS="main mainb mainws mainwsb held heldb new newb"
tree() { echo ${1%b}; }
session_env() {
	case $1 in
		*b) echo SESSION_BATCH=1 ;;
		*) echo X=1 ;;
	esac
}
fan() { # binary via
	local binary=$1 via=$2
	for mode in shared built adopted assembled direct; do
		for size in 16 125 1024 2049 2050 16384 65536 1048576; do
			for recipients in 1 16 256; do
				FANOUT_VIA=$via FANOUT_CASE=$mode/$size/$recipients taskset -c 3 $binary/release/fanout 0.5
			done
		done
	done
}
for n in 1 2 3 4 5; do
	for kind in default aligned; do
		target=target; [ $kind = aligned ] && target=target-jcc
		for name in $SESSIONS; do
			env $(session_env $name) taskset -c 3 $HERE/$(tree $name)/benchmarks/websocket/$target/release/session 1 > results/session/$kind-$name-$n.jsonl
		done
		for name in $TREES; do
			fan $HERE/$name/benchmarks/websocket/$target "" > results/fanout/$name-$kind-gathered-$n.jsonl
		done
		if [ $kind = aligned ]; then
			for name in main held new; do
				fan $HERE/$name/benchmarks/websocket/$target http1 > results/fanout/$name-$kind-http1-$n.jsonl
				fan $HERE/$name/benchmarks/websocket/$target http1-chunked > results/fanout/$name-$kind-http1-chunked-$n.jsonl
			done
		fi
		for name in main held new; do
			bodies=$HERE/$name/benchmarks/bodies/$target/release/base-http-bodies-benchmark
			taskset -c 3 $bodies 1 > results/bodies/$name-$kind-$n.jsonl
			BODIES_POOL=1 taskset -c 3 $bodies 1 > results/bodies/$name-$kind-pool-$n.jsonl
		done
	done
	echo "run $n $(date +%T)"
done
# Small sends, gathered, aligned, with their storage at eight places.
for n in 1 2 3; do
	for name in $TREES; do
		for mode in shared direct built; do
			for size in 16 125 1024; do
				for recipients in 1 16; do
					for shift in 0 528 1040 1552 2064 2576 3088 3600; do
						FANOUT_SHIFT=$shift FANOUT_CASE=$mode/$size/$recipients taskset -c 3 $HERE/$name/benchmarks/websocket/target-jcc/release/fanout 0.3 \
							| sed "s/^{/{\"shift\":$shift,/"
					done
				done
			done
		done > results/shift/$name-$n.jsonl
	done
	echo "shift $n $(date +%T)"
done
# Counts once per case, aligned.
EVENTS=task-clock,cycles,instructions,ld_blocks.store_forward,ld_blocks_partial.address_alias
for name in $SESSIONS; do
	for kind in binary binary-kept text text-mixed fragmented text-kept fragmented-text; do
		for size in 16 125 1024 16384 65536 1048576; do
			env $(session_env $name) SESSION_CASE=$kind/$size perf stat -e $EVENTS -x, -o results/perf/session-$name-$kind-$size.txt \
				taskset -c 3 $HERE/$(tree $name)/benchmarks/websocket/target-jcc/release/session 1 > results/perf/session-$name-$kind-$size.jsonl
		done
	done
done
for name in $TREES; do
	for mode in shared built adopted assembled direct; do
		for size in 16 125 1024 65536; do
			for recipients in 1 16; do
				FANOUT_CASE=$mode/$size/$recipients perf stat -e $EVENTS -x, -o results/perf/fanout-$name-$mode-$size-$recipients.txt \
					taskset -c 3 $HERE/$name/benchmarks/websocket/target-jcc/release/fanout 1 > results/perf/fanout-$name-$mode-$size-$recipients.jsonl
			done
		done
	done
done
echo "all done $(date +%T)"
