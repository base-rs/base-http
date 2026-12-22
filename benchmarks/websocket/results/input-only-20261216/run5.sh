#!/usr/bin/env bash
# After feeding the decoder only through its input and base-buffer compacting
# no more than it frees: the codec benchmark (owned chunks adopted, the
# comparison read into the input, borrowed chunks extended), a spot-check of
# session cases, and the bodies benchmark on base-buffer 0.1.0 against 0.1.1,
# five runs alternating; main's builds are the previous round's, from the
# same sources. Falcon is stopped only while this runs, and restarted however
# it exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/websocket-decoder-r4
MAIN=$HOME/Developer/claude-bench/websocket-decoder-r3/main
cd "$HERE"
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
}
trap restart EXIT
mkdir -p results
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
declare -A WS=([main]=$MAIN [branch]=branch)
declare -A BODIES=([buffer010]=bodies010 [buffer011]=branch)
for run in 1 2 3 4 5; do
	for name in main branch; do
		taskset -c 3 ${WS[$name]}/benchmarks/websocket/target/release/codec 1 > results/codec-$name-$run.jsonl
	done
	for name in main branch; do
		bin=${WS[$name]}/benchmarks/websocket/target/release/session
		: > results/session-$name-$run.jsonl
		for case in binary/16 binary/1048576 binary-kept/16 binary-kept/1048576 fragmented/16 fragmented/1048576 text/1024; do
			SESSION_CASE=$case taskset -c 3 $bin 1 >> results/session-$name-$run.jsonl
		done
	done
	for name in buffer010 buffer011; do
		taskset -c 3 ${BODIES[$name]}/benchmarks/bodies/target/release/base-http-bodies-benchmark 1 > results/bodies-$name-$run.jsonl
	done
	echo "run $run $(date +%T)"
done
