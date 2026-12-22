#!/usr/bin/env bash
# The cost of a second segment, profiled (base-buffer design/buffer-model.md,
# claim 1): the model's two segments with its cheapest structural fix, the
# header kept as the body buffer's own data in front of the given payload
# (at: no split, no handle, one list entry), against r20's one piece and
# block and rest, m2 (an owned, counted handle, two segments inline) and m2u
# (m2 without the count, for measurement only: unsound beyond it). Fan-out
# of decoded, built, adopted and reassembled messages from 2049 bytes, to 1,
# 16 and 256 connections, gathered and through base-http1's writer, five
# runs alternating, 0.5 s a case, aligned and default (m2u aligned and
# gathered only), then perf stat once per build at 64 KiB to 16. Falcon is
# stopped only while this runs, and restarted however it exits.
set -euo pipefail
ROOT=$HOME/Developer/claude-bench/buffer-model
HERE=$ROOT/base-http-model-at/benchmarks/websocket/results/second-segment-20261222
cd "$HERE"
echo $$ > claim1b.pid
# After claims 2 to 5.
while [ -e $ROOT/base-http-model/benchmarks/websocket/results/model-20261222/claims2to5.pid ]; do sleep 30; done
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	sleep 5
	systemctl is-active --quiet falcon.service || sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
	rm -f "$HERE/claim1b.pid"
}
trap restart EXIT
echo "lock held $(date +%T)"
JCC="-C llvm-args=-x86-branches-within-32B-boundaries"
R20=$ROOT/base-http-model-r20/benchmarks/websocket
M=$ROOT/base-http-model/benchmarks/websocket
AT=$ROOT/base-http-model-at/benchmarks/websocket
build() { # dir target rustflags [cargo args...]
	local dir=$1 target=$2 flags=$3
	shift 3
	(cd "$dir" && RUSTFLAGS="$flags" CARGO_TARGET_DIR="$target" cargo build --release --bin fanout "$@" 2>&1 | tail -1)
}
build $R20 target ""
build $R20 target-jcc "$JCC"
build $M target-m2 "--cfg list_two_inline" --features model-send
build $M target-m2-jcc "--cfg list_two_inline $JCC" --features model-send
build $M target-m2u-jcc "--cfg list_two_inline --cfg owned_uncounted $JCC" --features model-send
build $AT target-at "" --features model-send
build $AT target-at-jcc "$JCC" --features model-send
echo "built $(date +%T)"
declare -A ALIGNED=([r20]=$R20/target-jcc [m2]=$M/target-m2-jcc [m2u]=$M/target-m2u-jcc [at]=$AT/target-at-jcc)
declare -A DEFAULT=([r20]=$R20/target [m2]=$M/target-m2 [at]=$AT/target-at)
mkdir -p fanout perf
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
cases() { # binary [env...]
	local binary=$1
	shift
	for mode in shared built adopted assembled; do
		for size in 2049 2050 16384 65536 1048576; do
			for recipients in 1 16 256; do
				env "$@" FANOUT_CASE=$mode/$size/$recipients taskset -c 3 $binary/release/fanout 0.5
			done
		done
	done
}
for n in 1 2 3 4 5; do
	for name in r20 m2 m2u at; do
		cases ${ALIGNED[$name]} X=1 > fanout/$name-aligned-gathered-$n.jsonl
	done
	for name in r20 m2 at; do
		cases ${DEFAULT[$name]} X=1 > fanout/$name-default-gathered-$n.jsonl
		cases ${ALIGNED[$name]} FANOUT_VIA=http1 > fanout/$name-aligned-http1-$n.jsonl
		cases ${ALIGNED[$name]} FANOUT_VIA=http1-chunked > fanout/$name-aligned-http1-chunked-$n.jsonl
	done
	echo "run $n $(date +%T)"
done
for name in r20 m2 m2u at; do
	for mode in shared adopted; do
		FANOUT_CASE=$mode/65536/16 perf stat -x, -e task-clock,cycles,instructions -o perf/$name-$mode.txt \
			taskset -c 3 ${ALIGNED[$name]}/release/fanout 1 > perf/$name-$mode.jsonl
	done
done
echo "all done $(date +%T)"
