#!/usr/bin/env bash
# User instructions and cycles per unit, one pinned run per tree and case,
# under the benchmark lock.
set -euo pipefail
cd "$HOME/Developer/claude-bench/body-buffers-20261214"
exec 9>/tmp/base-benchmark-host.lock
flock 9
TREES=${TREES:-main frames buffers}
declare -A BIN=([main]=main/benchmarks/bodies/target-fp/release/base-http-bodies-benchmark [frames]=frames/base-http-buffers/benchmarks/bodies/target-fp/release/base-http-bodies-benchmark [buffers]=buffers/base-http-body-buffers/benchmarks/bodies/target-fp/release/base-http-bodies-benchmark)
for case in "$@"; do
  for t in $TREES; do
    perf stat -x, -e instructions:u,cycles:u,cycles:k -o /tmp/st.$$ taskset -c 3 ${BIN[$t]} ${SECONDS_PER:-2} $case > /tmp/js.$$
    python3 -I - /tmp/st.$$ /tmp/js.$$ $t $case <<'PY'
import json,sys
lines=[json.loads(l) for l in open(sys.argv[2]) if l.strip()]
u=sum(l["units"] for l in lines) or 1
ns=lines[0]["ns_per_unit"] if lines else 0
c={}
for l in open(sys.argv[1]):
    f=l.split(",")
    if len(f)>2 and f[0].replace(".","").isdigit(): c[f[2]]=float(f[0])/u
print(f"{sys.argv[4]:22} {sys.argv[3]:7} ns={ns:,.1f} " + " ".join(f"{k}={v:,.0f}" for k,v in c.items()))
PY
  done
done
rm -f /tmp/st.$$ /tmp/js.$$
