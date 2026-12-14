#!/usr/bin/env bash
# Build each tree's bodies benchmark with frame pointers, same flags for all,
# release with line debug info, into a target directory of its own.
set -euo pipefail
cd "$HOME/Developer/claude-bench/body-buffers-20261214"
for tree in main frames/base-http-buffers buffers/base-http-body-buffers; do
	(cd "$tree/benchmarks/bodies" && RUSTFLAGS="-C force-frame-pointers=yes" CARGO_TARGET_DIR=target-fp cargo build --release -q)
done
sha256sum */benchmarks/bodies/target-fp/release/base-http-bodies-benchmark */*/benchmarks/bodies/target-fp/release/base-http-bodies-benchmark 2>/dev/null
echo build-fp-finished
