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

## Results: the second step, aiko, 2026-12-12

The second step, HTTP/1's writer reading bodies into the frame that is its batch buffer, against the first step, `main` at `bda72ce`, and before body frames, `4da63f7` with [`before.patch`](results/aiko-20261212/before.patch) applied. On aiko, an AMD Ryzen 9 9950X3D on Linux 7.3.7 with Rust 1.100.1, otherwise idle, pinned to CPU 3, three runs of each, alternating; medians. hana was busy with a file transfer. All three trees ran this branch's harness, with `before.patch` applied to the tree before body frames. The JSON lines are in [`results/aiko-20261212`](results/aiko-20261212).

| Reading a 64 MiB request body | Frame | Before frames | First step | Second step | Against before | Against the first step |
| --- | --- | --- | --- | --- | --- | --- |
| `Content-Length` | 16 KiB | 835 µs | 589 µs | 593 µs | −29% | +1% |
| `Content-Length` | 64 KiB | 880 µs | 816 µs | 823 µs | −7% | +1% |
| Chunked, 8 KiB chunks | 16 KiB | 1.37 ms | 1.12 ms | 1.12 ms | −18% | 0% |
| Chunked, 8 KiB chunks | 64 KiB | 1.37 ms | 1.12 ms | 1.12 ms | −18% | 0% |
| Chunked, 64 KiB chunks | 16 KiB | 1.08 ms | 859 µs | 853 µs | −21% | −1% |
| Chunked, 64 KiB chunks | 64 KiB | 1.09 ms | 937 µs | 928 µs | −15% | −1% |

| Forwarding a 64 MiB body | Before frames | First step | Second step | Against before | Against the first step | Writes |
| --- | --- | --- | --- | --- | --- | --- |
| `Content-Length` | 1.87 ms | 1.11 ms | 1.14 ms | −39% | +3% | 4,097 → 4,097 → 4,097 |
| Chunked, 64 KiB chunks | 2.42 ms | 1.89 ms | 1.52 ms | −37% | −19% | 11,264 → 11,264 → 4,097 |
| Chunked, 8 KiB chunks | 3.50 ms | 3.10 ms | 2.29 ms | −35% | −26% | 8,196 → 8,196 → 4,101 |

| 1,024 requests of 1 KiB, per request | Before frames | First step | Second step | Against before | Against the first step |
| --- | --- | --- | --- | --- | --- |
| `Content-Length`, frame kept | 279 ns | 272 ns | 276 ns | −1% | +1% |
| `Content-Length`, frame for each | 279 ns | 295 ns | 300 ns | +7% | +2% |
| Chunked, frame kept | 370 ns | 332 ns | 342 ns | −8% | +3% |
| Chunked, frame for each | 369 ns | 356 ns | 365 ns | −1% | +3% |

| Response, per response | Size | Before frames | First step | Second step | Against before | Against the first step |
| --- | --- | --- | --- | --- | --- | --- |
| Built for the response | 1 KiB | 271 ns | 286 ns | 256 ns | −6% | −11% |
|  | 64 KiB | 1.55 µs | 1.14 µs | 1.09 µs | −30% | −4% |
|  | 1 MiB | 212 µs | 109 µs | 109 µs | −49% | 0% |
|  | 16 MiB | 1.08 ms | 594 µs | 594 µs | −45% | 0% |
| Cached, shared | 1 KiB | 259 ns | 272 ns | 235 ns | −9% | −14% |
|  | 64 KiB | 833 ns | 861 ns | 809 ns | −3% | −6% |
|  | 1 MiB | 11.6 µs | 11.3 µs | 11.5 µs | −1% | +2% |
|  | 16 MiB | 199 µs | 200 µs | 199 µs | 0% | 0% |
| Static | 1 KiB | 245 ns | 256 ns | 233 ns | −5% | −9% |
|  | 64 KiB | 793 ns | 838 ns | 781 ns | −1% | −7% |
|  | 1 MiB | 11.6 µs | 11.2 µs | 11.2 µs | −4% | −1% |
|  | 16 MiB | 200 µs | 199 µs | 199 µs | 0% | 0% |

Writes per response are the same in all three throughout, and transport reads as in the first step.

- **Responses** of 1 KiB cost 9–14% less than in the first step, and 5–9% less than before body frames, as each body is read into the batch after its head rather than into a frame and then copied into the batch; 64 KiB responses 4–7% less than in the first step.
- **Forwarding** a chunked body costs 19–26% less than in the first step, sending each read in one write rather than two or three, as each chunk's closing line goes in front of the next size line. Forwarding a `Content-Length` body measures 3% more in every run, with 5% fewer instructions. Its cycles, in [`perf-stat.txt`](results/aiko-20261212/perf-stat.txt), depend on where the writer's data starts in its frame: 0 to 64 bytes of room in front range from 13% below the first step to 8% above it, not in order of the room, with the writer's work unchanged and the same instructions at 20 and 64 bytes. That is an alignment or layout effect whose cause is not isolated, likely how the frame's data falls against the buffers it is copied from and to, which real transports' copies may share; 20 bytes is what a chunk's size line needs.
- **Reading** requests is unchanged from the first step, within 3%, with the same instructions and cycles for small requests in [`perf-stat.txt`](results/aiko-20261212/perf-stat.txt); the second step does not change the reader's code, though the frame it reads into changed.

### The hello and client benchmarks

The same trees, on aiko. [`hello-http-closed.json`](results/aiko-20261212/hello-http-closed.json) holds the server CPU time per request and service times of a recorded 10-round campaign of the hello benchmark's `http-closed` scenario, with the client on CPUs 1 and 2 and the server on CPU 3, and its predeclared rule: a variant regresses if its median change from `main`, the first step, in server CPU time per request or median service time is worse than the range between two builds of `main`, in at least 8 of 10 rounds. No variant regresses. The epoll server's CPU time per request and median service time changed −2.7% and −2.7%, better in all 10 rounds, and io_uring's −2.2% and −2.2%, while before body frames measured −2.2% and −2.0%, and −1.5% and −1.4%, so the second step recovers the first step's cost to the full server, about as much as before body frames measured; the server on Tokio's runtime changed −1.5% and −1.2%, against before body frames' −1.7% and −1.5%, and Hyper, which no tree changes, −2.0% and −3.1%, better in 9 of 10 rounds, so differences of this size between the second step and before body frames are within the campaign's noise. Epoll with a background thread changed +0.1% and −0.5%, within its range.

[`client-before.log`](results/aiko-20261212/client-before.log), [`client-step1.log`](results/aiko-20261212/client-step1.log) and [`client-step2.log`](results/aiko-20261212/client-step2.log) hold the client benchmark, over TCP with reused connections, three runs of 3 seconds: requests per second changed from −1.0% to +1.4% against the first step across `open` and `call` at concurrency 1 and 32, and from −2.1% to −1.0% against before body frames, while Hyper, which no tree changes, moved from −1.6% to +0.4%; the client changes with the third step.
