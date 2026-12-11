# Bodies

This measures reading and writing bodies through the HTTP/1 codec, from and to memory, as each step of [body frames](../../design/body-frames.md) is compared with the release before it:

- **`read`** reads a 64 MiB request body with `Content-Length`, and chunked in 8 KiB and 64 KiB chunks, into frames of 16 KiB and 64 KiB.
- **`forward`** echoes the same body as a response through `ResponseWriter`, as a proxy forwards it.
- **`small`** reads 1,024 requests of 1 KiB on one connection through `LentInput`, as the server reads them, by one reader kept across requests and by one created for each, with `Content-Length` and chunked.
- **`respond`** writes responses through `ResponseWriter`, each answering a request: a body the application builds for it, a cached body shared by every response, and a static body, of 1 KiB, 64 KiB, 1 MiB and 16 MiB, each built in the timed region.

Every input comes from memory, at most 256 KiB per read, as a socket's receive buffer would hold, and every output is copied into memory, as a `write` system call would copy it. Transport reads and writes are counted, as system calls would be. The harness reads bodies only through [`src/reads.rs`](src/reads.rs), so the same harness measures the previous release with that file replaced, as each result's `before.patch` records.

```sh
cargo build --release --locked
taskset -c 3 target/release/base-http-bodies-benchmark [SECONDS [FILTER]]
```

A filter selects cases by name, or by name and size for responses, as `respond-static/1024`.

## Results: the first step, hana, 2026-12-11

The first step, both body traits reading into and writing from frames, as merged, against `main` at `4da63f7` with [`before.patch`](results/hana-20261211/before.patch) applied, which reads by owned chunks. On hana, with its other services stopped, pinned to CPU 3, holding the host's benchmark lock, three runs of each, alternating; medians. The JSON lines are in [`results/hana-20261211`](results/hana-20261211).

| Reading a 64 MiB request body | Frame | `main` | Frames | Change | Transport reads |
| --- | --- | --- | --- | --- | --- |
| `Content-Length` | 16 KiB | 4.98 ms | 3.39 ms | −32% | 4,097, as `main` |
| `Content-Length` | 64 KiB | 5.18 ms | 3.33 ms | −36% | 1,025, against 4,097 |
| Chunked, 8 KiB chunks | 16 KiB | 5.47 ms | 4.89 ms | −11% | 4,101, as `main` |
| Chunked, 8 KiB chunks | 64 KiB | 5.44 ms | 4.90 ms | −10% | 4,101, as `main` |
| Chunked, 64 KiB chunks | 16 KiB | 4.97 ms | 3.91 ms | −21% | 4,097, as `main` |
| Chunked, 64 KiB chunks | 64 KiB | 4.97 ms | 3.80 ms | −24% | 2,049, against 4,097 |
| Forwarded, `Content-Length` |  | 6.57 ms | 5.19 ms | −21% | 4,097, as `main` |
| Forwarded, chunked |  | 7.19 ms | 6.28 ms | −13% | 4,097, as `main` |

| 1,024 requests of 1 KiB, per request | `main` | Frames | Change |
| --- | --- | --- | --- |
| `Content-Length`, frame kept | 482 ns | 472 ns | −2% |
| `Content-Length`, frame for each | 479 ns | 519 ns | +8% |
| Chunked, frame kept | 651 ns | 592 ns | −9% |
| Chunked, frame for each | 652 ns | 638 ns | −2% |

| Response, per response | Size | `main` | Frames | Change |
| --- | --- | --- | --- | --- |
| Built for the response | 1 KiB | 447 ns | 489 ns | +9% |
|  | 64 KiB | 4.70 µs | 2.83 µs | −40% |
|  | 1 MiB | 864 µs | 444 µs | −49% |
|  | 16 MiB | 5.72 ms | 3.09 ms | −46% |
| Cached, shared | 1 KiB | 425 ns | 448 ns | +5% |
|  | 64 KiB | 1.79 µs | 1.73 µs | −3% |
|  | 1 MiB | 31.0 µs | 32.0 µs | +3% |
|  | 16 MiB | 785 µs | 795 µs | +1% |
| Static | 1 KiB | 399 ns | 435 ns | +9% |
|  | 64 KiB | 1.80 µs | 1.75 µs | −3% |
|  | 1 MiB | 31.9 µs | 31.1 µs | −3% |
|  | 16 MiB | 784 µs | 785 µs | 0% |

Writes per response are the same as `main`'s throughout.

- **Reading** costs 21–36% less at equal frame sizes, the copy and allocation `main` made for each read, with as many transport reads; a 64 KiB frame reads a quarter or half as often. With 8 KiB chunks, reads go through the connection's buffer, so a chunk's delimiter and size line come with its data, and cost 10–11% less.
- **Forwarding** through the writer costs 13–21% less.
- **Responses** the application builds cost 40–49% less from 64 KiB up, sharing their vector where `main` cloned it for each read. Cached and static responses cost the same, within 3%, from 64 KiB up. At 1 KiB, responses cost 5–9% more, 23–42 ns, likely the writer reading each body through its frame and then copying it into its separate batch buffer, not measured apart; the second step makes the frame the writer's batch buffer.
- **Small requests** cost about the same with a frame kept, or 9% less chunked, where `try_read` parses a buffered chunk's size line and end; a frame created for each `Content-Length` request costs 8% more, allocating what the body needs.

### The hello and client benchmarks

The same trees, on hana. [`hello-http-closed.json`](results/hana-20261211/hello-http-closed.json) holds a recorded 10-round campaign of the hello benchmark's `http-closed` scenario, with the client on CPUs 1 and 2 and the server on CPU 3, and its predeclared rule: a variant regresses if its median change in server CPU time per request or median service time is worse than the range between two builds of `main`, in at least 8 of 10 rounds. No variant regresses by that rule. The epoll server's CPU time per request changed +2.3% (range ±3.9%) and its median service time +3.1% (±4.7%), each within its range but worse in 9 and 8 of 10 rounds, consistent with the small responses' cost above; io_uring's +0.4% (±3.3%) and +0.8% (±3.8%); epoll with a background thread −2.1% (±5.9%) and −1.1% (±3.7%).

[`client-main.log`](results/hana-20261211/client-main.log) and [`client-branch.log`](results/hana-20261211/client-branch.log) hold the client benchmark, over TCP with reused connections, three runs of 3 seconds: requests per second changed from −4.8% to +1.3% across `open` and `call` at concurrency 1 and 32, with each run's range overlapping `main`'s, while Hyper, which neither tree changes, moved −1.0% to +0.6%, and its CPU time per request +2.5% at concurrency 1, against +3.3% and +3.9% for `base`.
