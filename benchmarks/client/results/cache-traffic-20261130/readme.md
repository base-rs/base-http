# Cache traffic at 32 connections: results

These results support proposal 4 of the [client gap report](../../client-gap-20261124.md), which asks why Base's client fills more L1 data-cache lines per response than Hyper's. They were measured on hana with `main` at `427928b`, the client on CPU 1 and the two-worker Hyper server on CPUs 2 and 3, over HTTP at 32 connections unless stated otherwise, under the host lock. Base ran the `base-open` path.

## Findings

- **Base does less memory work, but more of it is cold.** Per response, Base executes 5,625 loads and 4,660 stores against Hyper's 7,568 and 5,940, yet fills 558 L1 lines against 360. That is about 36 KB of lines per response, more than the 32 KB L1, against Hyper's 23 KB.
- **The largest identified share is writes to lines that are not in L1.** Base issues 189 requests for ownership (RFO) per response against Hyper's 92. Its demand reads reaching L2 are 297 against 219, and its L2 prefetches 773 against 423.
- **The writes come from a few places.** By share of sampled RFO events, scaled to the counted total:
  - each connection's reused exchange storage, `reuse::Entry<factory…>`, about 26 per response;
  - the benchmark's `request` future, about 19;
  - dropping each exchange's child `Cancellation`, about 15;
  - copies and fills in libc, about 8.
- **Retired store samples cannot see these misses.** Only 14 of Base's stores per response miss L1 when they retire, against Hyper's 53. The processor requests a store's line as soon as its address is known, so the line has usually arrived before the store retires.
- **Small read-only data is evicted between responses.** Loads that miss L1 and read from the executable's image are 89 per response for Base and 49 for Hyper. They fall on fewer than 120 distinct lines, including the HTTP/1 parser's lookup tables in `Lines::next`, `status_line`, `request_control` and `Fields::add`. These lines miss because the rest of each response evicts them, not because of their size. Misses on the heap and stacks are about 100 per response for both clients.
- **Allocating fresh storage does not help.** The [diagnostic patch](patches/diagnostic-no-reuse.patch) stops recycling exchange storage, so that every exchange allocates. At 32 connections it lowered throughput from 99,903 to 92,077 responses per second. User instructions rose from 18,121 to 20,774 and user cycles from 17,097 to 19,942. Lines filled rose from 582 to 634, and RFOs from 210 to 240. These blocks are too large for glibc's per-thread cache, so they are no warmer than the reused storage. At 32 connections all 32 exchanges are in flight at once, so 32 sets of exchange state are live wherever they are stored.
- **The lever is how much each exchange writes.** For example, the writing future is 2,330 bytes while it waits. 1,912 of those bytes are nested body-writer futures: `RequestWriter::write_frame` is 1,624 bytes, around `BodyEncoder::write_frame` at 1,296. A next step would break down the opening, writing and receiving futures by field, find the bytes each exchange writes, and estimate each reduction before changing any layout.

## Files

- [`fills/`](fills/): 3 interleaved rounds of `perf stat` per client, with the loads, stores, L1 misses, fill-buffer hits, L1 fills, RFOs, L2 demand reads and L2 prefetches, from `scripts/fills.sh`. Eight events share four counters, so `perf` scales each count from the time it was counted.
- [`reports/`](reports/): text reports from the sampled recordings, made by `scripts/reports.sh` and `scripts/stores-report.sh`:
  - `*-l1-miss-mappings.txt`: retired loads that missed L1 or hit the fill buffer, by the mapping of their data address;
  - `*-l1-miss-image-sections.txt`: those that read from the executable, by section and by the function that loaded them;
  - `*-data-types.txt`: `perf`'s data-type attribution, which could not resolve about half the samples because hana's `perf` is built without capstone;
  - `rfo-and-fills-by-function.txt`: sampled RFOs and L1 fills by function;
  - `stores-by-l1-outcome.txt`: retired stores by whether they hit L1.
- [`recordings/`](recordings/): each recorded run's result, with the server's request count used for normalization. The `perf` recordings themselves are not kept.
- [`no-reuse/`](no-reuse/): 6 interleaved `perf stat` rounds of main, main with the diagnostic patch (`noreuse`) and Hyper, at 32 and 1 connections, from `scripts/no-reuse.sh`. Each `*-summary.txt` gives medians and ranges, with the variants in alphabetical order.
- [`patches/`](patches/): the diagnostic patch as run.
- [`scripts/`](scripts/): the scripts as run, from the [client gap results](../client-gap-20261124/scripts/). `build-debug.sh` builds main with debug information and frame pointers. `record-loads.sh`, `record-fills.sh` and `record-stores.sh` make the sampled recordings, and `sections.py` and `rfo2.py` summarize them.

## Measuring on hana

- Use `--call-graph fp --user-callchains` with precise events. `-g` also requests kernel call chains, which `perf_event_paranoid` 2 forbids, and the events then fail to open.
- Take absolute counts from `perf stat`. The kernel throttled the sampled RFO and L1-fill recordings to about 32 events per response, against 189 and 558 counted. Throttling drops samples evenly over time, so the shares by function remain usable.
- Pass `-G` to `perf script` to print each sample's instruction and function on one line, rather than its call chain.
- `perf report --event` did not select an event in these recordings. Each report shows every event in its own section instead.
