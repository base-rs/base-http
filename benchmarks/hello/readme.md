# Static HTTP/1 hello benchmark

A separate benchmark package comparing native Base HTTP with Hyper/Tokio. No Hyper or Tokio dependency is added to the HTTP libraries. The [server source](src/main.rs), [runner](run.py), lockfile and raw results make the comparison reproducible.

The [connection placement report](connection-placement.md) reruns the benchmark for M6 against M5 and compares `Server::run`'s scoped and spawned modes: M6's library is within noise of M5 after base-http#90, serving through `Server::run` costs about 11% over the old benchmark loop, which passed `Cancellation::never()` where M5's `serve` did not, and the spawned mode is within noise of the scoped mode on one worker.

The [owned-receive experiment](owned-receive.md) changes only the raw server's receive API, retaining borrowed response writes. At 64 connections it improves paired throughput 8.62% over borrowed input and 5.42% over spawned Tokio, while increasing p99 latency. Single-connection CPU cost increases; production HTTP input remains unchanged.

The [equal offered-rate follow-up](fixed-rate.md) measures the same frozen controls at 200k, 220k and 240k requests/s. At 240k, borrowed and owned send-to-response p99 are approximately equal (339/344 µs). Scheduled-arrival p99 includes connection backlog and is 6.668/4.387 ms, with substantial variation between rounds. All 45 runs deliver within 0.03% of their targets and validate every response.

The [layered Linux investigation](layer-breakdown.md) separately compares task execution, driver polling, readiness, kernel event collection, and ready reads/writes. It identifies excessive empty polling for self-waking tasks and an extra io_uring receive per raw response; event collection and ready writes are close to Tokio. The [standalone controls](layers/readme.md) make those comparisons reproducible.

The [remaining Linux gap follow-up](raw-gap-followup.md) matches task context, counts socket/event/task operations and isolates HTTP processing in memory. Seven field-construction inline hints improve in-memory processing time by 10.7% and full HTTP user CPU per response by 3–9% across two cohorts. The longer paired throughput comparison still puts Base about 1.5% behind spawned Hyper, with mixed rounds. Scheduler experiments were reverted.

The [0.1.2 release comparison on Hana](scheduler-release-0.1.2.md) measures published scheduler 0.1.1 against 0.1.2 for Linux epoll and io_uring, with Hyper/Tokio as an interleaved control. The benchmark now resolves published 0.5.0 scheduler packages, so local scheduler edits do not affect it. The [previous release comparison](scheduler-release-0.1.1.md) covers 0.1.0 against 0.1.1 on macOS and a Linux VM.

The [Hana Linux investigation](hana-linux.md) measures epoll and io_uring on physical x86_64 hardware. It identifies redundant fallback accept/rearm calls, validates a default io_uring improvement, and evaluates opt-in TCP queue hints with their throughput and latency tradeoff. The experimental scheduler changes are preserved separately from this benchmark's published dependencies.

The [request target report](request-target.md) removes the codec's remaining request allocations and measures Linux instructions per request against Hyper/Tokio. The [raw read/write control](raw-io.md) bypasses all HTTP processing to compare Native and Tokio scheduler/I/O paths, including a spawned-supervisor control. It identifies readiness waiter bookkeeping and records a notifier change reducing raw user CPU 9.5% and complete HTTP user CPU 5.7% in the longer confirmation. The [HTTP ownership investigation](remaining-gap.md) isolates future ownership, corrects benchmark handler ownership, records rejected trailer layouts and measures the remaining Hyper lead. The [previous hot-path report](http-hot-path.md) covers writer registration, fused field facts, allocation-free empty exchanges and response planning against preserved binaries and interleaved Hyper controls. The [earlier cost-reduction report](hyper-target.md) covers borrowed wire planning, compact exchange state and inline fields.

The Hyper service follows the [official HTTP/1 hello-world guide](https://hyper.rs/guides/1/server/hello-world/), with connection supervision matched to Base. Load comes from an independent client, not either HTTP client under test: [base-benchmark-load](https://github.com/base-rs/base-benchmark-load) for the `base-benchmark` scenarios, and [wrk](https://github.com/wg/wrk) for `run.py` and the recorded results it produced.

`cargo test --locked` starts the server with every backend and checks its replies without timing them. CI runs it, with formatting and lint checks, so the benchmark keeps building against the libraries in this repository, and smokes every `base-benchmark` scenario below. The package is outside the workspace, with its own lockfile and exact pins so that results stay comparable across library changes, so it is not under the workspace's 100% coverage requirement; [#54](https://github.com/base-rs/base-http/issues/54) tracks moving it into the workspace.

## Run with base-benchmark

[base-benchmark](https://github.com/base-rs/base-benchmark) runs this benchmark as multi-process scenarios, declared in [Cargo.toml](Cargo.toml), and is the way forward for new measurements. The server is the subject: a service, started fresh for every sample, whose ready line is the address it bound, with its backends as the variants. The client is base-benchmark-load, an external program installed at a pinned version and identified by its SHA-256, the same for every subject. Rounds are seeded and interleaved, builds of each tree are frozen, a layout replica of the baseline shows how much build layout alone moves a result, and the server's CPU time is measured over the services' window, which the client marks around its measured window.

| Scenario | Client | Variants |
| --- | --- | --- |
| `http-closed` | Closed loop, 64 connections, one request outstanding on each. | The full HTTP modes: `base-native` (the baseline), `base-iouring`, `base-tokio`, `hyper-tokio`, `base-native-background`, `hyper-task-tokio`. |
| `http-rate` | Fixed rate of 100,000 requests per second over 64 connections. | As `http-closed`. |
| `http-closed-placement` | As `http-closed`. | Connection placement, from M6: `base-native` (the baseline), whose `Server::run` is given the scheduler, against `base-native-spawned` and `base-native-spawned-2`, given a scope. Every variant shares the server's CPUs, so give the server two. |
| `raw-closed` | As `http-closed`. | The raw controls: `base-native-raw` (the baseline), `base-iouring-raw`, `base-iouring-owned-raw`, `base-tokio-raw`, `tokio-raw`, `tokio-task-raw`. |
| `raw-rate` | As `http-rate`. | As `raw-closed`. |

The client runs two workers in the closed loop and one at the fixed rate, validates every response's status, body and fields, and measures a 2-second warmup and an 8-second window, or 100 ms and 200 ms in smoke runs. A smoke run only warns about invalid responses, so the smoke arguments add `--fail-on invalid`, which fails the sample on any: a correct server never sends one. Measured runs mark the window's start 500 ms before it (`--window-lead 500ms`), as [a late window start](#a-late-window-start) explains. The raw controls ignore request framing, so they are driven with one request outstanding per connection, the only load they serve correctly. In [base-benchmark-load's evaluation on hana](https://github.com/base-rs/base-benchmark-load/blob/main/results/2026-11-09-hana/readme.md), its one worker was busy for about 65% of the window at the fixed rate, and base-native and hyper-tokio served 185,000–205,000 requests per second in the closed loop, so the rate leaves headroom on both sides.

The package stays outside the workspace, so every command names its manifest with `--manifest-path`. Install the client at its pinned version anywhere; its path is given to every run, rather than in package metadata:

```sh
cargo install --locked --root ~/.cache/base-benchmark-load base-benchmark-load --version 0.2.0
```

From the repository root, check that every scenario and variant runs, once each, with smoke arguments. That is not performance evidence:

```sh
cargo bake benchmark:list --manifest-path benchmarks/hello/Cargo.toml
cargo bake benchmark:smoke --manifest-path benchmarks/hello/Cargo.toml \
  --program load=$HOME/.cache/base-benchmark-load/bin/base-benchmark-load
```

To compare revisions, give each tree as its `benchmarks/hello` directory, such as main checked out in another worktree. Each tree's server builds against that tree's libraries, through the `../..` path dependencies, with its own lockfile. Scenario arguments always come from this checkout. Prepare, then run one scenario, with each role pinned to its own CPUs:

```sh
git worktree add --detach ../base-http-main origin/main
cargo bake benchmark:prepare --manifest-path benchmarks/hello/Cargo.toml \
  --tree main=$PWD/../base-http-main/benchmarks/hello --tree candidate=$PWD/benchmarks/hello --scenario http-closed
cargo bake benchmark:run http-closed --manifest-path benchmarks/hello/Cargo.toml \
  --artifacts benchmarks/hello/target/base-benchmark/prepared-TIME/artifacts.json \
  --program load=$HOME/.cache/base-benchmark-load/bin/base-benchmark-load \
  --role-cpus client=1,2 --role-cpus server=3
```

`--role-cpus ROLE=CPUS` confines each role, and the client's workers and controller run within its set. Give each role physical cores of its own, with no role on another's SMT sibling: base-benchmark warns about shared cores in screening and refuses them in recorded campaigns. The closed-loop client's two workers need two cores, not the two threads of one: [on hana](results/client-layout-20261109/readme.md), two workers on one core's SMT siblings were both saturated just to match what two workers on two cores drove at two-thirds busy. The hello backends are single-threaded, so one server core suffices. The CPUs above suit a host where CPUs 1, 2 and 3 are on different cores; check `/sys/devices/system/cpu/cpuN/topology/thread_siblings_list`. The `base-benchmark` command (`cargo install --locked base-benchmark --version 0.4.0`) takes the same options, as `base-benchmark smoke`, `prepare` and `run`.

### On a measuring host

Each measuring host is described, for every Base repository that measures on it, in base-benchmark's [host documents](https://github.com/base-rs/base-benchmark/blob/main/hosts/readme.md), such as [hana's](https://github.com/base-rs/base-benchmark/blob/main/hosts/hana.md). This readme records the `--role-cpus` to use on each host for each scenario, as [on hana](#placement-on-hana). Measure there with `--host`. Install the client there once; a relative `--program` path is relative to the remote home directory:

```sh
ssh HOST cargo install --locked --root .cache/base-benchmark-load base-benchmark-load --version 0.2.0
cargo bake benchmark:prepare --host HOST --manifest-path benchmarks/hello/Cargo.toml \
  --tree main=$PWD/../base-http-main/benchmarks/hello --tree candidate=$PWD/benchmarks/hello --scenario http-closed
cargo bake benchmark:run http-closed --host HOST --manifest-path benchmarks/hello/Cargo.toml \
  --artifacts benchmarks/hello/target/base-benchmark/prepared-TIME/artifacts.json \
  --program load=.cache/base-benchmark-load/bin/base-benchmark-load \
  --role-cpus client=CPUS --role-cpus server=CPUS
```

The trees, and the libraries they depend on outside `benchmarks/hello`, are mirrored on the host with rsync, the host runs the crates.io release of the same `base-benchmark`, and the campaign comes back to `benchmarks/hello/target/base-benchmark` locally. Run prepared artifacts on the host that built them. [Measuring on another host](https://github.com/base-rs/base-benchmark/blob/main/context/usage.md#measuring-on-another-host) lists what both machines need. A recorded campaign also needs at least 10 rounds (`--rounds 10`), `--mode recorded`, a `--decision-rule`, `--idle-host true`, and committed trees.

### Placement on hana

[hana](https://github.com/base-rs/base-benchmark/blob/main/hosts/hana.md) has 4 cores and 8 threads, whose SMT siblings are CPUs `N` and `N + 4`. From the [client layout screen](results/client-layout-20261109/readme.md):

| CPUs | Use |
| --- | --- |
| 0 and 4 | The OS, the runner (`base-benchmark`) and the client's controller when it is pinned |
| 1 and 2 | The closed-loop client's two workers, one core each |
| 3 | The server; the hello backends are single-threaded |
| 5, 6 and 7 | Idle: the client's and the server's SMT siblings |

- `raw-closed` and `http-closed`: `--role-cpus client=1,2 --role-cpus server=3`. base-benchmark-load runs `--workers 2` within CPUs 1 and 2, its controller with them; it wakes only to mark the window. Run directly, without base-benchmark, pin them instead with `--cpus 1,2 --controller-cpu 0`, which measured the same.
- Not two workers on one core's siblings (`client=1,5`): both saturated to drive what two cores drove at two-thirds busy, and that layout changed the server's CPU per request. Not one worker: it limited `raw-closed` by 5–6%.
- The server's sibling (3,7) did not help a single-threaded backend.
- `http-rate` and `raw-rate` run one worker, and the screen did not measure them. They have used `--role-cpus client=1,5 --role-cpus server=2,3`, the client's one core with its controller on the sibling and the server on two cores, until a screen of them says otherwise.

Change this placement only with measurements behind it. Earlier investigations used other placements, recorded with their results, such as the server on CPU 0 and the client on CPUs 2, 3, 6 and 7 in the [Linux epoll and io_uring investigation](hana-linux.md) (Linux 7.2.11 then, [results](results/hana-linux-20261027/readme.md)), the [equal offered-rate follow-up](fixed-rate.md) and the [echo benchmark](../echo/readme.md).

### A late window start

The client's measured window and the server's CPU time are tied by a handshake: during the warmup, `--window-lead` before the window begins, the client marks the window's start, and the runner snapshots the server's CPU time and acknowledges it. The client's schedule cannot wait, so an acknowledgement after the window has begun fails the sample, and the run with it, once its load is done. With the client's default 100 ms lead, a load spike on the host lost a whole campaign this way: `acknowledged the window's start 550.967 ms after the window began`.

The measured arguments therefore use a 500 ms lead, which tolerates five times the default's delay. The cost is that the server's CPU time also covers up to 500 ms of the warmup's load, besides the 8-second window, which inflates CPU per request by up to about 6%. The warmup's load is the window's, so the inflation is alike for every subject, and comparisons between them stand. A lead at least as long as the 2-second warmup would mark the start before the load and could never be late, but would count all of the warmup. Smoke runs keep the default lead, as long as their warmup, so theirs is never late.

No lead covers every stall: the spike above delayed the acknowledgement by about 650 ms, the 100 ms lead and 551 ms more. Avoid it by measuring on an idle host. On a measuring host, run nothing else there while measuring, prepare before a campaign rather than during one, and declare it with `--idle-host true`, as recorded campaigns must. On a shared development machine, screen when it is quiet, and run again after such a failure rather than lengthening the lead further.

### Reading the results

Read the warnings first. Operations are the client's valid responses, so `wall_time` per operation is the inverse of the throughput and every per-operation value is per valid response; a screening comparison whose subject received any invalid response is reported as invalid, and a recorded campaign fails on one. `server/cpu_time_per_operation`, with its user and system parts, is the server's CPU per request, marked approximate: its CPU time over the services' window, which includes up to the [lead](#a-late-window-start) of the warmup's load and, in the fixed-rate scenarios, the drain after the window, divided by the valid responses in the client's window. It also leaves out softirq time spent on the server's network traffic, 16–24% of its CPU in base-benchmark-load's closed-loop evaluation on hana, so compare it between subjects measured alike rather than read it as the whole cost.

The closed loop can flag the client as saturated (`client_saturated`), since a faster server makes it busier. With one worker, the client was the limit in `raw-closed`, busy for the whole window and about 6% below two workers on hana, and close to it in `http-closed`, busy for 96–98% of it. With two workers on two cores, each was busy for about two-thirds of the window in `raw-closed` and about half in `http-closed`, so the servers are the limit; the [client layout screen](results/client-layout-20261109/readme.md) records them. If busy time grows in proportion to throughput, a raw control about 20% faster than today's would reach the 80% busy limit there, so check `client_saturated` all the same. Prefer the fixed-rate scenarios for latency.

`hyper-tokio` and `hyper-task-tokio` are variants built from each tree, with its lockfile, so they are controls within every build rather than competitors run against every build.

### What remains

The Python drivers still work, and remain how the results this readme links were produced and can be reproduced. They are not retired yet. That waits for their results and these scenarios' to be compared on the same host, and for:

- competitors, such as Hyper or nginx run in place of the server in every round and paired with every build, which arrive in base-benchmark's milestone M2;
- the [echo comparison](../echo/readme.md), whose scheduler echo workload also moves to roles in M2;
- latency histograms merged across samples, and hardware counters over the window, in M3;
- scenarios for the 1- and 16-connection loads of `run.py`, and for the 200k–240k rates of `fixed_rate.py`, which on hana need more than one client core; and
- profiling (`profile.py`, `experiment*.py`, `compare_*.py`).

## Run with the Python drivers

From this directory:

```sh
cargo build --release --locked
python3 run.py --wrk /absolute/path/to/wrk
```

On Linux, compare the released epoll and io_uring modes with Hyper:

```sh
python3 run.py --wrk /absolute/path/to/wrk \
  --backends base-native base-iouring hyper-tokio --output results/linux-recheck
```

The default run takes approximately four minutes after compilation. Options include `--backends`, `--concurrency`, `--repetitions`, `--duration`, `--warmup`, `--threads`, and `--output`. Files with matching names are overwritten; select a new output directory to retain earlier measurements. The runner starts isolated server processes and terminates only those processes after each sample. It records a JSONL journal, aggregate JSON, configuration and complete wrk output.

The initial macOS run uses wrk 4.2.0, revision `a211dd5a7050b1f9e8a9870b95513060e72ac4a0`. It was built in a temporary directory against the installed OpenSSL library:

```sh
git clone --depth 1 --branch 4.2.0 https://github.com/wg/wrk.git /tmp/base-http-wrk
make -C /tmp/base-http-wrk -j4 WITH_OPENSSL=/opt/homebrew/opt/openssl@3
```

The Python drivers measure only plaintext HTTP; OpenSSL is a build dependency of wrk, not part of the measured protocol. The HTTPS backends below are for `SCHEME=https ./instructions.sh`, which counts a server's instructions per request over TLS.

## Matched workload

- Release builds with identical compiler/profile settings.
- HTTP/1.1 `GET /`, loopback TCP, persistent connections, one outstanding request per connection, no TLS or pipelining.
- Full HTTP modes serve static `200 OK`, `Content-Type: text/plain`, `Content-Length: 13`, body `Hello, world!`. Hyper's automatic Date field is disabled to match Base's response. Responses are constructed per request; neither server caches an encoded response.
- Both full HTTP services drop an unused request before returning a future, then construct a fresh response when that future is polled. Base uses a plain `Handler::call` returning an uncapturing async block, matching Hyper's closure.
- `TCP_NODELAY` is enabled on every accepted socket. Both sides have a 1,024 connection admission bound, above the measured loads.
- Each server has one application execution thread and one `FuturesUnordered` supervisor polling connection futures. No per-connection task is spawned. The accept loop preserves its outstanding accept when an existing connection finishes, as in `base_http_server::serve`. Base uses the actual `serve_connection` implementation and generic handler/body API.
- The native server supervisor executes on one native worker. The Base/Tokio and Hyper/Tokio supervisors execute on current-thread Tokio runtimes. One application worker does not mean one total OS thread.
- Separate wrk processes use one load thread at one connection, four at 16 and 64 connections. Client and server run on the same machine.
- Three five-second measurements per backend/concurrency pair, each preceded by one second of warmup. A fresh server starts for every sample. Order is interleaved with fixed random seed 20261026. Reported aggregates are medians across repetitions; the minimum and maximum throughput are retained.

Before every sample, an independent Python HTTP client checks body/status/fields, reuse for two requests on one socket and closure for a third. The runner rejects reported wrk socket/time-out and non-success status errors. Raw modes instead check three persistent replies and client-initiated closure, plus independent arbitrary-byte/reuse/EOF validation; they deliberately ignore request framing and `Connection: close`. Wrk does not validate response body bytes during the timed phase.

## Backend meanings

| Mode | HTTP implementation | I/O and execution |
| --- | --- | --- |
| `base-native` | Base HTTP/1 and application handler | Published `base-scheduler-native` 0.9.0, worker-owned readiness selector (direct kqueue on macOS and epoll on Linux), one native task worker. |
| `base-native-spawned` | Same Base HTTP implementation | As `base-native`, but `Server::run` is given a scope of the scheduler's scoped spawn, so each connection runs as its own task. The accept loop runs as a task of the scope too, on the worker, so the process has `base-native`'s threads. |
| `base-native-spawned-2` | Same Base HTTP implementation | As `base-native-spawned`, with two native task workers. |
| `base-iouring` (Linux) | Same Base HTTP implementation | Published `base-scheduler-iouring` 0.9.0 with one Native task/ring worker and one readiness fallback worker. Default ring settings; borrowed payload buffers use nonblocking receive/send syscalls. |
| `base-iouring-raw` (Linux) | One read then one fixed response write | Same released io_uring configuration. |
| `base-iouring-owned-raw` (Linux) | Same raw loop | Uses `read_owned` with one reusable 16 KiB buffer; response writes remain borrowed. The borrowed Base raw controls use identical buffer storage. |
| `base-native-background` | Same Base HTTP implementation | Published Native executor with the standalone `async-io` readiness selector, preserving the previous reactor handoff for comparison. |
| `base-tokio` | Same Base HTTP implementation | Published `base-scheduler-tokio` 0.9.0 on a current-thread Tokio runtime. |
| `hyper-tokio` | Hyper HTTP/1 and `Full<Bytes>` body | Tokio TCP stream through `hyper-util::rt::TokioIo`, current-thread runtime. |
| `hyper-task-tokio` | Same Hyper HTTP implementation | Connection supervisor runs in one spawned task on the current-thread Tokio runtime, matching Base's spawned supervisor context. |
| `base-native-raw` | One read then one fixed response write | Native bound reader/writer, one native worker. |
| `base-tokio-raw` | Same raw loop | Base bound capabilities on current-thread Tokio. |
| `tokio-raw` | Same raw loop | Direct Tokio TCP, supervisor in the `block_on` root. |
| `tokio-task-raw` | Same raw loop | Direct Tokio TCP, supervisor spawned as one task. |
| `base-native-tls` | Same Base HTTP implementation over TLS | As `base-native`, with `Endpoint::with_tls` and base-endpoint's rustls acceptor. |
| `hyper-tokio-tls` | Same Hyper HTTP implementation over TLS | As `hyper-tokio`, through `tokio-rustls`. |

The two HTTPS backends share one rustls configuration from `src/tls.rs`: TLS 1.3 only, ALPN `http/1.1`, the aws-lc-rs provider named explicitly, and a fixed ECDSA P-256 certificate for `localhost` in `src/localhost.pem`, valid until 2126, which `tests/backends.rs` verifies.

The benchmark pins the interface and Native, Selector, Tokio and Linux io_uring packages to registry release 0.9.0, the release the HTTP libraries use; its lockfile fixes the transitive timer crate to the same release. Native runs with stall rescue, the default, set explicitly as `stall_rescue: true` so the benchmark measures what users get. base-scheduler's documentation suggests disabling it for benchmarks, but here it had no measurable cost: over about 1.1 million requests, the rescue monitor thread used no CPU ticks. Scheduler 0.5 removed the Direct backend, so the `base-direct` mode is gone; recorded results that include it were measured with earlier releases. Historical local-patch, 0.1.0, 0.1.2 and 0.3.0 results retain their original provenance. Libraries in the parent directories retain their own development patches, which do not override this benchmark package's dependency resolution. The lockfile pins Hyper 1.12.0 and Tokio 1.54.1. Base/Tokio is a useful control, but a comparison against Hyper still includes differences in HTTP handling, I/O bindings, allocation and write batching. It does not isolate the semantic message model's cost.

## Interpretation

The [results](results.md) describe one host and workload. Latency is wrk's closed-loop distribution, not a fixed-arrival-rate overload test. Aggregate p99 is the median of per-run p99 values, not a pooled percentile. CPU readings are process CPU-time deltas from `ps` over the measurement interval, with 100% meaning one core; RSS is observed after the run, not peak memory. CPU affinity is not controlled, and normal host activity can introduce variation.

This benchmark checks small persistent static responses. It does not establish multi-worker scaling, connection-churn cost, large/streaming body performance, proxy behavior, TLS, HTTP/2/3 or production tail latency. On macOS, `base-native` uses readiness I/O, not io_uring. The Hana release comparison measures Linux epoll and io_uring separately with controlled affinity and whole-process CPU accounting.

## Profiling

The [profiling findings](profiling.md) cover the initial macOS stack samples, codec allocation counts, and isolated write-coalescing/buffer-reuse experiments. General output batching and allocation reductions are now integrated; see the [production HTTP comparison](http-optimization.md).

```sh
cargo build --release --locked --features profile-tools --bins
python3 profile.py --wrk /absolute/path/to/wrk
python3 summarize_profile.py
target/release/allocation-probe
python3 experiment.py --wrk /absolute/path/to/wrk
```

`profile.py` uses macOS `/usr/bin/sample`; its samples include blocked time and are not on-CPU percentages. `summarize_profile.py` selects the application thread and computes disjoint exclusive categories. The allocation probe uses in-memory input/output, after warming connection-local storage, and excludes networking and runtime allocation. With `--lent` it measures the server's path, in which each request body borrows its connection's `LentInput` for one read at a time; both paths allocated nothing per request on 2026-11-21.

The historical `experiment.py` builds four disposable codec copies under `target/profile-experiments` before timing anything. It saves the patches, allocation counts, source/binary hashes, preflight observations and raw wrk measurements under `results/experiments`. The coalescing treatment is deliberately restricted to this static workload; it does not implement generic streaming, interim or upgrade policy. `--output` selects a fresh results directory and `--skip-build` reuses existing diagnostic executables. Avoid running compilation or a profiler during these timing experiments.

The [follow-up findings](profiling-followup.md) cover worker-owned readiness and the remaining HTTP ownership costs. `experiment_next.py` builds further disposable HTTP/scheduler variants, `validate_http.py` checks general HTTP changes independently of the static benchmark patches, and `profile.py --no-sample --seconds 0` records five seconds of process user/kernel CPU accounting without a stack sampler. `summarize_profile.py --directory ... --backends ...` handles the additional profiles. Full reproduction commands and limitations are in the follow-up document.

## Local scheduler implementation

The [worker-owned kqueue implementation and results](scheduler.md) describe the local scheduler fix, lifecycle validation, and unchanged-HTTP comparisons. `compare_local_scheduler.py` includes the previous background-reactor arrangement as a matched control. Historical result directories retain their original registry/experimental provenance.

The subsequent [readiness policy and results](readiness.md) remove the ordinary redundant receive from the Native scalar stream path. The report includes urgent-data/EOF correctness checks, socket-call counts and an uninstrumented before/after/Hyper confirmation.

## Integrated HTTP optimizations

[Production integration and results](http-optimization.md) documents the bounded batching and allocation changes, their semantic regressions, and a comparison against saved production binaries using the same local scheduler. From this directory, after preserving a pre-change binary and building the revised code:

```sh
python3 compare_http.py --wrk /absolute/path/to/wrk \
  --before-binary /absolute/path/to/before/base-http-hello-benchmark \
  --binary target/release/base-http-hello-benchmark \
  --output results/http-recheck --repetitions 5 --duration 8
```

The comparison interleaves the before/after Native and Base/Tokio modes plus Hyper/Tokio, using the same handler and independent preflight checks. The original experimental patch scripts expect the earlier source layout; use their saved staged trees or the preserved pre-integration sources when reproducing historical experiments. They are not patch applicators for the revised production code.
