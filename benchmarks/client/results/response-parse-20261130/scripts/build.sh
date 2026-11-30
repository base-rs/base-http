set -eu
rm -rf ~/response-parse; mkdir -p ~/response-parse/main ~/response-parse/candidate
cd ~/response-parse
tar -xzf ~/rp-main.tgz -C main; tar -xzf ~/rp-candidate.tgz -C candidate
for t in main candidate; do (cd $t/benchmarks/client && cargo build -q --locked --release && echo "$t built"); done
python3 main/benchmarks/client/run.py --binary main/benchmarks/client/target/release/base-http-client-benchmark --output main-sources --toolchain '' --repeats 0 > /dev/null 2>&1
ls main-sources
