#!/usr/bin/env bash
# Build the bodies and client benchmarks of both candidates, with the same
# toolchain as main's build, and record what each resolved.
set -euo pipefail
HERE=$HOME/Developer/claude-bench/body-buffers-20261214
cd "$HERE"
for tree in frames/base-http-buffers buffers/base-http-body-buffers; do
	for bench in bodies client; do
		(cd "$tree/benchmarks/$bench" && cargo build --release -q)
	done
done
rustc --version
for tree in main frames/base-http-buffers buffers/base-http-body-buffers; do
	echo "$tree: $(cd "$tree/benchmarks/bodies" && grep -A2 'name = "base-scheduler"$' Cargo.lock | tr '\n' ' ')"
done
sha256sum main/benchmarks/*/target/release/base-http-*-benchmark frames/base-http-buffers/benchmarks/*/target/release/base-http-*-benchmark buffers/base-http-body-buffers/benchmarks/*/target/release/base-http-*-benchmark
echo build-finished
