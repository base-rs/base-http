# Response heads parsed in one pass: results

These results support the [report](../../response-parse-20261130.md). They compare main at `d26a8b6` with the candidate at `027faed`, which captures a response's HTTP/1 controls while its fields are read. The setup is the [client gap report](../../client-gap-20261124.md)'s: hana, the client on CPU 1 and the Hyper server on CPUs 2 and 3, under the host lock.

The executables have these SHA-256 hashes:

- **main:** `9d8a8b87f5e9a007abbadc53d35f6b6b786fd8f6a5bb33e821a7004049d16ab0`.
- **candidate:** `9c8abee3d6889f0d160e86eb6caad1f1ef928e6cc24fe4f8e6b1747f69f8d035`.

## Files

- [`counters/`](counters/): interleaved `perf stat` runs by `scripts/stat.sh`, 10 rounds of 3 seconds per variant, over HTTP at 32 and 1 connections (`c32`, `c1`) and over HTTPS at 32 (`tls-c32`). The variants are `main-open`, `head-open`, `main-call` and `head-call`. Each `<case>.jsonl`, from `scripts/counters.py`, holds one record per sample, normalized by the server's request count, which includes warmup. Each `<case>-summary.txt`, from `scripts/perfsum.py`, gives medians and ranges.
- [`formal/`](formal/): the benchmark's own `run.py`, 7 interleaved repetitions of 5 seconds after 1 second of warmup, over HTTP and HTTPS at 1 and 32 connections. `before-*` run main's executable. It has the runner's `summary.json`, `metadata.json` and `source-hashes.json`, and the baseline's metadata and source hashes in `baseline/`. `samples.jsonl` has every sample's measured fields, collected by `scripts/samples.py`. `paired.json`, from `scripts/paired.py`, gives each candidate path's change against main's executable in the same repetition.
- [`scripts/`](scripts/): the scripts as run, from the [client gap results](../client-gap-20261124/scripts/) with their paths changed. `build.sh` unpacks and builds both revisions under `~/response-parse`, `run.sh` runs the formal comparison, and `locked.sh` and `stat-run.sh` hold the host lock around it and around `stat.sh`.
