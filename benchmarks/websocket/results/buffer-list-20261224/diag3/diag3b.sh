#!/usr/bin/env bash
# The copy's operands where new's 125-byte gathered sends stall: precise
# cycles with rsi, rdi and rdx sampled, shared 125 bytes to one connection,
# main and new unshifted and new shifted 528 bytes, aligned build with line
# tables. Pinned to CPU 3, under the lock; falcon and jellyfin are stopped
# only while sampling and restarted however it exits.
set -uo pipefail
HERE=$HOME/Developer/claude-bench/buffer-list-diag3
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
mkdir -p regs
sudo -n systemctl stop falcon.service
sudo -n systemctl stop jellyfin.service
stopped=1
sleep 30
for run in main:new/../main: new:new: new-shift:new:528; do
	name=${run%%:*}; rest=${run#*:}; tree=${rest%%:*}; shift=${rest#*:}
	[ $name = main ] && tree=main
	binary=$HERE/$tree/benchmarks/websocket/target-dbg/release/fanout
	if [ -n "$shift" ]; then export FANOUT_SHIFT=$shift; else unset FANOUT_SHIFT; fi
	FANOUT_CASE=shared/125/1 perf record -q -e cycles:ppu --user-regs=si,di,dx -c 20011 -o regs/$name.data taskset -c 3 $binary 2 > regs/$name.jsonl
done
unset FANOUT_SHIFT
echo "sampled $(date +%T)"
