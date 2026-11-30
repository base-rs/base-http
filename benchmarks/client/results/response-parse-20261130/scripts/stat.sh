#!/bin/bash
# Interleaved counter comparison of the one-pass response parser against main.
set -e
cd ~/response-parse/scripts
for CASE in "c32:--concurrency 32" "c1:--concurrency 1" "tls-c32:--concurrency 32 --tls"; do
  name=${CASE%%:*}; extra=${CASE#*:}
  OUT=out/$name ROUNDS=${ROUNDS:-10} EXTRA="$extra" bash compare.sh \
    main-open=main:base-open head-open=candidate:base-open main-call=main:base-call head-call=candidate:base-call \
    > out-$name.log 2>&1
done
