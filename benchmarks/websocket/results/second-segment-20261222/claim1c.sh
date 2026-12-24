#!/usr/bin/env bash
# A second segment's cost with the cheapest fix on the published base-buffer
# 0.2.0 (base-buffer design/buffer-model.md, claim 1's profile): at0, a body
# buffer whose own data may precede its given data, so that a header written
# before a shared payload stays where it is, and the list holds shared bytes
# only; against r20 (#130) and at (the same body buffer on the model's list,
# whose segments may be owned). Fan-out from 2049 bytes, to 1, 16 and 256
# connections, gathered and through base-http1's writer; then, as at0
# changes the body buffer, the bodies benchmark (main against at0, with and
# without a pool) and the session benchmark (r20 against at0). Five runs
# alternating, aligned and default, each case in a process of its own.
# Falcon is stopped only while this runs, and restarted however it exits.
set -euo pipefail
ROOT=$HOME/Developer/claude-bench/buffer-model
HERE=$ROOT/base-http-model-at0/benchmarks/websocket/results/second-segment-20261222
cd "$HERE"
echo $$ > claim1c.pid
# After claim 1b.
while [ -e $ROOT/base-http-model-at/benchmarks/websocket/results/second-segment-20261222/claim1b.pid ]; do sleep 30; done
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	sleep 5
	systemctl is-active --quiet falcon.service || sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
	rm -f "$HERE/claim1c.pid"
}
trap restart EXIT
echo "lock held $(date +%T)"
JCC="-C llvm-args=-x86-branches-within-32B-boundaries"
R20=$ROOT/base-http-model-r20/benchmarks/websocket
AT=$ROOT/base-http-model-at/benchmarks/websocket
AT0=$ROOT/base-http-model-at0/benchmarks/websocket
BM=$ROOT/base-http-model-main/benchmarks/bodies
B0=$ROOT/base-http-model-at0/benchmarks/bodies
build() { # dir target rustflags [cargo args...]
	local dir=$1 target=$2 flags=$3
	shift 3
	(cd "$dir" && RUSTFLAGS="$flags" CARGO_TARGET_DIR="$target" cargo build --release "$@" 2>&1 | tail -1)
}
for kind in default aligned; do
	flags=""; suffix=""
	if [ $kind = aligned ]; then flags="$JCC"; suffix="-jcc"; fi
	build $R20 target$suffix "$flags" --bin fanout --bin session
	build $AT target-at$suffix "$flags" --bin fanout --features model-send
	build $AT0 target-at0$suffix "$flags" --bin fanout --bin session --features model-send
	build $BM target$suffix "$flags"
	build $B0 target$suffix "$flags"
done
echo "built $(date +%T)"
declare -A FAN=([r20]=$R20/target [at]=$AT/target-at [at0]=$AT0/target-at0)
declare -A SESSION=([r20]=$R20/target [at0]=$AT0/target-at0)
declare -A BODIES=([main]=$BM/target [at0]=$B0/target)
mkdir -p fanout bodies session perf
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
	for kind in aligned default; do
		suffix=""; [ $kind = aligned ] && suffix="-jcc"
		for name in r20 at at0; do
			cases ${FAN[$name]}$suffix X=1 > fanout/$name-$kind-gathered-$n.jsonl
		done
		if [ $kind = aligned ]; then
			for name in r20 at at0; do
				cases ${FAN[$name]}$suffix FANOUT_VIA=http1 > fanout/$name-$kind-http1-$n.jsonl
				cases ${FAN[$name]}$suffix FANOUT_VIA=http1-chunked > fanout/$name-$kind-http1-chunked-$n.jsonl
			done
		fi
		for name in main at0; do
			taskset -c 3 ${BODIES[$name]}$suffix/release/base-http-bodies-benchmark 1 > bodies/$name-$kind-$n.jsonl
			BODIES_POOL=1 taskset -c 3 ${BODIES[$name]}$suffix/release/base-http-bodies-benchmark 1 > bodies/$name-$kind-pool-$n.jsonl
		done
		for name in r20 at0; do
			taskset -c 3 ${SESSION[$name]}$suffix/release/session 1 > session/$name-$kind-$n.jsonl
		done
	done
	echo "run $n $(date +%T)"
done
for name in r20 at at0; do
	for mode in shared built adopted assembled; do
		FANOUT_CASE=$mode/65536/16 perf stat -x, -e task-clock,cycles,instructions -o perf/$name-$mode.txt \
			taskset -c 3 ${FAN[$name]}-jcc/release/fanout 1 > perf/$name-$mode.jsonl
	done
done
echo "all done $(date +%T)"
