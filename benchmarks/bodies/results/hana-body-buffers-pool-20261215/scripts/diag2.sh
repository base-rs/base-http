#!/usr/bin/env bash
# Owned 64 KiB responses after chosen earlier cases, under glibc's
# defaults, with its mmap threshold fixed (no dynamic adjustment), with a
# large top pad, and with jemalloc preloaded, as diagnostics only.
set -euo pipefail
cd "$HOME/Developer/claude-bench/body-buffers-20261214"
exec 9>/tmp/base-benchmark-host.lock
flock 9
restart() { sudo -n systemctl start falcon.service; echo "falcon: $(systemctl is-active falcon.service)"; }
trap restart EXIT
sudo -n systemctl stop falcon.service
sleep 20
declare -A BIN=([main]=diag/main/benchmarks/bodies/target/release/base-http-bodies-benchmark [buffers]=diag/buffers/base-http-body-buffers/benchmarks/bodies/target/release/base-http-bodies-benchmark)
OUT=results-diag2; mkdir -p $OUT; : > $OUT/owned.txt
for run in 1 2 3; do
  for alloc in glibc mmap-fixed top-pad jemalloc; do
    case $alloc in
      glibc) ENV=() ;;
      mmap-fixed) ENV=(MALLOC_MMAP_THRESHOLD_=131072) ;;
      top-pad) ENV=(MALLOC_TOP_PAD_=67108864) ;;
      jemalloc) ENV=(LD_PRELOAD=/usr/lib/libjemalloc.so.2) ;;
    esac
    for prior in none read-chunked-64k small-length-kept read,forward,small,respond-owned/1024,respond-shared/1024,respond-static/1024; do
      for t in main buffers; do
        if [ $prior = none ]; then filter=respond-owned/65536; else filter="$prior,respond-owned/65536"; fi
        env "${ENV[@]}" taskset -c 3 ${BIN[$t]} 1 "$filter" | grep '"respond-owned","size":65536' | sed "s|^|$alloc $t $prior |" >> $OUT/owned.txt
      done
    done
  done
done
echo finished
