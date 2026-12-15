#!/usr/bin/env bash
# The bodies benchmark both ways, every case in one process as before and
# each case in a fresh process, five runs alternating modes and builds, with
# each candidate's pooled runs too. Falcon is stopped only while this runs.
set -euo pipefail
cd "$HOME/Developer/claude-bench/body-buffers-20261214"
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() { sudo -n systemctl start falcon.service; echo "falcon: $(systemctl is-active falcon.service)"; }
trap restart EXIT
sudo -n systemctl stop falcon.service
sleep 30
declare -A BIN=(
	[main]=main/benchmarks/bodies/target/release/base-http-bodies-benchmark
	[frames]=frames/base-http-buffers/benchmarks/bodies/target/release/base-http-bodies-benchmark
	[buffers]=buffers/base-http-body-buffers/benchmarks/bodies/target/release/base-http-bodies-benchmark
)
mkdir -p results7/same results7/fresh
for run in 1 2 3 4 5; do
	for mode in same fresh; do
		if [ $mode = same ]; then export BODIES_SAME_PROCESS=1; else unset BODIES_SAME_PROCESS; fi
		for name in main frames buffers; do
			taskset -c 3 ${BIN[$name]} 1 > results7/$mode/$name-$run.jsonl
		done
		for name in frames buffers; do
			for filter in read channel; do
				BODIES_POOL=1 taskset -c 3 ${BIN[$name]} 1 $filter >> results7/$mode/$name-pooled-$run.jsonl
			done
		done
	done
	echo "run $run"
done
echo finished
