#!/usr/bin/env bash
# The proxy role of the three-way comparison on hana, after the bodies runs of run.sh: main (0d1ec075 with main.patch), the
# reviewed buffer-frames branch on base-scheduler's buffers branch, and
# body-buffers on base-buffer. The bodies benchmark, five runs alternating,
# each candidate also with pooled storage for the buffers the harness keeps;
# instructions and cycles for selected cases; then the client benchmark's
# proxy role for each candidate against main's proxy, with heap and pooled
# storage. Falcon is stopped only while this runs, and restarted however it
# exits.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/body-buffers-20261214
cd "$HERE"
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() {
	sudo -n systemctl start falcon.service
	echo "falcon: $(systemctl is-active falcon.service)"
}
trap restart EXIT
mkdir -p results2/proxy
sudo -n systemctl stop falcon.service
echo "falcon: $(systemctl is-active falcon.service || true)"
sleep 30
uptime
measure() {
	local tree=$1 name=$2
	shift 2
	(cd $tree/benchmarks/client && python3 -I run.py --binary target/release/base-http-client-benchmark \
		--baseline-binary "$HERE/main/benchmarks/client/target/release/base-http-client-benchmark" \
		--baseline-sources "$HERE/main-sources/sources.tar.gz" \
		--toolchain '' --output "$HERE/results2/proxy/$name" --transports tcp \
		--implementations proxy,before-proxy --repeats 5 --seconds 5 --warmup 1 --concurrency 1,32 \
		--client-cpus 1 --proxy-cpus 2 --server-cpus 3,7 "$@") > "results2/proxy/$name.log" 2>&1
	echo "done $name"
}
for pool in heap pooled; do
	if [ $pool = pooled ]; then export PROXY_POOL=1; fi
	for candidate in frames:frames/base-http-buffers buffers:buffers/base-http-body-buffers; do
		label=${candidate%%:*}
		tree=${candidate##*:}
		measure $tree $label-$pool-hello
		measure $tree $label-$pool-response-1048576 --payload 1048576
		measure $tree $label-$pool-upload-1048576 --upload 1048576
		measure $tree $label-$pool-upload-chunked-1048576 --upload 1048576 --chunked
		measure $tree $label-$pool-both-65536 --upload 65536 --payload 65536
	done
done
echo finished
