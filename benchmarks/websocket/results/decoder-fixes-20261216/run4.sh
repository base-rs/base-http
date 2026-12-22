#!/usr/bin/env bash
# The final round: main (6745e2e0 with main.patch) against websocket-decoder
# on base-buffer 0.1.1. The session benchmark, each case in a process of its
# own, as built by default and with branches kept within 32-byte boundaries
# (LLVM's -x86-branches-within-32B-boundaries), which hana's Kaby Lake needs to
# avoid the jump erratum's penalty moving hot loops by up to 20% between
# builds; and the codec benchmark. Five runs alternating, then perf stat
# counts for every session case of the default builds. Falcon is stopped only
# while this runs, and restarted however it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/websocket-decoder-r3
cd "$HERE"
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
}
trap restart EXIT
mkdir -p final/perf
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
for run in 1 2 3 4 5; do
	for name in main branch; do
		taskset -c 3 $name/benchmarks/websocket/target/release/session 1 > final/session-$name-$run.jsonl
	done
	for name in main branch; do
		taskset -c 3 $name/benchmarks/websocket/target-jcc/release/session 1 > final/aligned-$name-$run.jsonl
	done
	for name in main branch; do
		taskset -c 3 $name/benchmarks/websocket/target/release/codec 1 > final/codec-$name-$run.jsonl
	done
	echo "run $run $(date +%T)"
done
for name in main branch; do
	bin=$name/benchmarks/websocket/target/release/session
	for kind in binary binary-kept text text-unchecked text-mixed text-mixed-unchecked fragmented; do
		for size in 16 125 1024 16384 65536 1048576; do
			if [ $name = main ] && [[ $kind == *-unchecked ]]; then continue; fi
			SESSION_CASE=$kind/$size perf stat -e task-clock,cycles,instructions,page-faults,ld_blocks.store_forward -x, \
				-o final/perf/$name-$kind-$size.txt taskset -c 3 $bin 1 > final/perf/$name-$kind-$size.jsonl
		done
	done
done
echo "perf done"
