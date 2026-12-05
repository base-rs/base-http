set -eu
rm -rf ~/cache-lines; mkdir -p ~/cache-lines/main; cd ~/cache-lines
tar -xzf ~/cl-main.tgz -C main; mv ~/cl-diag.py diag.py
cd main/benchmarks/client
CARGO_PROFILE_RELEASE_DEBUG=2 RUSTFLAGS="-C force-frame-pointers=yes" cargo build -q --locked --release
ls -la target/release/base-http-client-benchmark | cut -c25-
