#!/usr/bin/env bash
# Own data in front of given data (984dd629, `new`, and `newb` by
# decode_messages) against #130's merged head (9ec338b3, `head`, `headb`)
# with the same benchmark harness, and main before #130 (`main`) and `r12`
# from earlier rounds: the session table, by default and aligned, five runs
# alternating, each case in a process of its own, perf stat counts per case
# aligned; fan-out, shared, built, adopted and assembled, 16 bytes to 1 MiB,
# to 1, 16 and 256 connections, gathered and through base-http1's writer,
# fixed and chunked, aligned, and gathered and fixed by default, five runs,
# with main's copy aligned; and the bodies benchmark, with and without a
# pool, both builds, five runs, one process per case. Built under the lock;
# falcon is stopped only while measuring, and restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/own-front-r23
cd "$HERE"
echo $$ > run23.pid
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	sleep 5
	systemctl is-active --quiet falcon.service || sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
	rm -f "$HERE/run23.pid"
}
trap restart EXIT
echo "lock held $(date +%T)"
JCC="-C llvm-args=-x86-branches-within-32B-boundaries"
build() { # dir target rustflags [cargo args...]
	local dir=$1 target=$2 flags=$3
	shift 3
	(cd "$dir" && RUSTFLAGS="$flags" CARGO_TARGET_DIR="$target" cargo build -q --release "$@")
}
for tree in new head; do
	build $HERE/$tree/benchmarks/websocket target "" --bin fanout --bin session
	build $HERE/$tree/benchmarks/websocket target-jcc "$JCC" --bin fanout --bin session
	build $HERE/$tree/benchmarks/bodies target ""
	build $HERE/$tree/benchmarks/bodies target-jcc "$JCC"
done
echo "built $(date +%T)"
M=$HOME/Developer/claude-bench/websocket-decoder-r13/main/benchmarks/websocket
R12=$HOME/Developer/claude-bench/websocket-decoder-r12/branch/benchmarks/websocket
N=$HERE/new/benchmarks/websocket
H=$HERE/head/benchmarks/websocket
declare -A DEFAULT=([main]=$M/target [r12]=$R12/target [head]=$H/target [headb]=$H/target [new]=$N/target [newb]=$N/target)
declare -A ALIGNED=([main]=$M/target-jcc [r12]=$R12/target-jcc [head]=$H/target-jcc [headb]=$H/target-jcc [new]=$N/target-jcc [newb]=$N/target-jcc)
BUILDS="main r12 head headb new newb"
envof() {
	case $1 in
		headb|newb) echo SESSION_BATCH=1 ;;
		*) echo X=1 ;;
	esac
}
mkdir -p results/session results/perf results/fanout results/bodies
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
fan() { # binary via
	local binary=$1 via=$2
	for mode in shared built adopted assembled; do
		for size in 16 125 1024 2049 2050 16384 65536 1048576; do
			for recipients in 1 16 256; do
				FANOUT_VIA=$via FANOUT_CASE=$mode/$size/$recipients taskset -c 3 $binary/release/fanout 0.5
			done
		done
	done
}
for n in 1 2 3 4 5; do
	for name in $BUILDS; do env $(envof $name) taskset -c 3 ${DEFAULT[$name]}/release/session 1 > results/session/default-$name-$n.jsonl; done
	for name in $BUILDS; do env $(envof $name) taskset -c 3 ${ALIGNED[$name]}/release/session 1 > results/session/aligned-$name-$n.jsonl; done
	for name in head new; do
		dir=$HERE/$name/benchmarks/websocket
		fan $dir/target-jcc "" > results/fanout/$name-aligned-gathered-$n.jsonl
		fan $dir/target-jcc http1 > results/fanout/$name-aligned-http1-$n.jsonl
		fan $dir/target-jcc http1-chunked > results/fanout/$name-aligned-http1-chunked-$n.jsonl
		fan $dir/target "" > results/fanout/$name-default-gathered-$n.jsonl
		fan $dir/target http1 > results/fanout/$name-default-http1-$n.jsonl
	done
	for size in 16 125 1024 2049 2050 16384 65536 1048576; do
		for recipients in 1 16 256; do
			FANOUT_CASE=copy/$size/$recipients taskset -c 3 $M/target-jcc/release/fanout 0.5
		done
	done > results/fanout/main-aligned-gathered-$n.jsonl
	for name in head new; do
		for kind in default aligned; do
			target=target; [ $kind = aligned ] && target=target-jcc
			bodies=$HERE/$name/benchmarks/bodies/$target/release/base-http-bodies-benchmark
			taskset -c 3 $bodies 1 > results/bodies/$name-$kind-$n.jsonl
			BODIES_POOL=1 taskset -c 3 $bodies 1 > results/bodies/$name-$kind-pool-$n.jsonl
		done
	done
	echo "run $n $(date +%T)"
done
for name in head headb new newb; do
	dir=${ALIGNED[$name]}
	for kind in binary binary-kept text text-mixed fragmented text-kept fragmented-text; do
		for size in 16 125 1024 16384 65536 1048576; do
			env $(envof $name) SESSION_CASE=$kind/$size perf stat -e task-clock,cycles,instructions,ld_blocks.store_forward -x, \
				-o results/perf/$name-$kind-$size.txt taskset -c 3 $dir/release/session 1 > results/perf/$name-$kind-$size.jsonl
		done
	done
done
for name in head new; do
	for mode in shared built adopted assembled; do
		for size in 16 125 65536; do
			FANOUT_CASE=$mode/$size/16 perf stat -x, -e task-clock,cycles,instructions,ld_blocks.store_forward \
				-o results/perf/fanout-$name-$mode-$size.txt taskset -c 3 $HERE/$name/benchmarks/websocket/target-jcc/release/fanout 1 > results/perf/fanout-$name-$mode-$size.jsonl
		done
	done
done
echo "all done $(date +%T)"
