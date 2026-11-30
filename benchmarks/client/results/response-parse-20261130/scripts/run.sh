set -eu
cd ~/response-parse
rm -rf run
python3 candidate/benchmarks/client/run.py --binary candidate/benchmarks/client/target/release/base-http-client-benchmark --output run --toolchain '' --modes reuse --repeats 7 --seconds 5 --warmup 1 --concurrency 1,32 --transports tcp,tls --implementations before-open,base-open,before-call,base-call,hyper --baseline-binary main/benchmarks/client/target/release/base-http-client-benchmark --baseline-sources main-sources/sources.tar.gz --client-cpus 1 --server-cpus 2,3 > run.log 2>&1
echo "run exit $?"
