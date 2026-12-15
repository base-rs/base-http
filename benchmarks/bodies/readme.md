# Bodies

This measures reading and writing bodies through the HTTP/1 codec, from and to memory, as each step of [body frames](../../design/body-frames.md) is compared with the release before it:

- **`read`** reads a 64 MiB request body with `Content-Length`, and chunked in 8 KiB and 64 KiB chunks, into frames of 16 KiB and 64 KiB.
- **`forward`** echoes the same body as a response through `ResponseWriter`, as a proxy forwards it.
- **`small`** reads 1,024 requests of 1 KiB on one connection through `LentInput`, as the server reads them, by one reader kept across requests and by one created for each, with `Content-Length` and chunked.
- **`respond`** writes responses through `ResponseWriter`, each answering a request: a body the application builds for it, a cached body shared by every response, and a static body, of 1 KiB, 64 KiB, 1 MiB and 16 MiB, each built in the timed region.
- **`channel`** writes a 64 MiB response from a `BodyReader` channel whose producer writes pieces of 64 B to 16 KiB from its own buffer, through `ResponseWriter`.

With `BODIES_POOL` set, the buffers the harness keeps take their storage from a pool.

Every input comes from memory, at most 256 KiB per read, as a socket's receive buffer would hold, and every output is copied into memory, as a `write` system call would copy it. Transport reads and writes are counted, as system calls would be. The harness reads bodies only through [`src/reads.rs`](src/reads.rs), so the same harness measures the previous release with that file replaced, as each result's `before.patch` records.

```sh
cargo build --release --locked
taskset -c 3 target/release/base-http-bodies-benchmark [SECONDS [FILTER]]
```

A filter selects the cases whose name and size contain it, as `respond-static/1024` or `channel`. Each selected case runs in a fresh process of its own, which the benchmark starts with `BODIES_CASE` naming the case, so that no case runs on a heap the cases before it left, as the user [decided](../../design/body-frames.md#each-bodies-case-in-a-process-of-its-own) on 2026-12-15; with `BODIES_SAME_PROCESS` set, every selected case runs in one process, as the rounds before that did.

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

## Results: body buffers, hana, 2026-12-14

Bodies read into base-http's `BodyBuffer`, given data in a base-buffer `SharedBytesList` followed by own data in a base-buffer `StreamBuffer`, with a limit for each read, returning `Read` and `End`, and HTTP/1's writer keeping a head buffer apart from its body buffer, against `main` at `0d1ec075` with the earlier rounds' `main.patch` adding the channel case, and against the reviewed `buffer-frames` branch on base-scheduler's `buffers` branch, whose fused `StreamBuffer` held given segments. On hana, an Intel Xeon E3-1240 v6, with its other services stopped, pinned to CPU 3, holding the host's benchmark lock, five runs of each build alternating, main, `buffer-frames`, `body-buffers`, then each candidate's pooled runs; the same toolchain, rustc 1.99.1, built in one session, with each tree's sources checked against the local branches by checksum before the build. Medians of nanoseconds per unit, with the range of the five runs; "apart" means every run of one build was faster than every run of the other. The JSON lines, instruction and cycle counts and scripts are in [`results/hana-body-buffers-20261214`](results/hana-body-buffers-20261214).

| Case | main ns | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| read-length 16384 | 3,642,181 (3,619,594–3,692,543) | 3,670,727 (3,625,163–3,737,790) | +0.8% | 3,740,697 (3,704,351–3,778,417) | +2.7% apart | +1.9% |
| read-length 65536 | 3,586,907 (3,549,401–3,608,190) | 3,442,808 (3,426,400–3,577,395) | -4.0% | 3,613,484 (3,570,323–3,638,800) | +0.7% | +5.0% |
| read-chunked-8k 16384 | 4,939,464 (4,918,551–4,996,501) | 4,958,059 (4,943,641–4,989,588) | +0.4% | 5,154,378 (5,118,931–5,183,821) | +4.4% apart | +4.0% apart |
| read-chunked-8k 65536 | 4,937,360 (4,908,769–5,021,782) | 4,991,901 (4,943,885–5,004,772) | +1.1% | 5,149,040 (5,095,876–5,180,453) | +4.3% apart | +3.1% apart |
| read-chunked-64k 16384 | 3,971,770 (3,954,657–4,027,769) | 4,018,714 (4,004,379–4,056,965) | +1.2% | 4,057,664 (4,034,429–4,101,057) | +2.2% apart | +1.0% |
| read-chunked-64k 65536 | 3,845,336 (3,821,527–3,869,709) | 3,901,351 (3,867,130–3,983,651) | +1.5% | 3,917,020 (3,868,200–3,965,749) | +1.9% | +0.4% |
| forward-length 0 | 5,462,232 (5,433,484–5,501,116) | 5,660,032 (5,649,945–5,728,971) | +3.6% apart | 5,743,541 (5,727,240–5,821,136) | +5.2% apart | +1.5% |
| forward-chunked 0 | 5,982,570 (5,918,370–6,027,743) | 6,118,516 (6,099,519–6,163,239) | +2.3% apart | 6,140,861 (6,084,251–6,192,109) | +2.6% apart | +0.4% |
| forward-chunked-8k 0 | 7,428,619 (7,400,481–7,486,522) | 7,164,325 (7,076,984–7,235,928) | -3.6% apart | 7,252,500 (7,153,496–7,301,456) | -2.4% apart | +1.2% |
| small-length-kept 1024 | 467.7 (464.4–475.6) | 469.5 (468.1–478.7) | +0.4% | 490.5 (479.3–495.2) | +4.9% apart | +4.5% apart |
| small-length-each 1024 | 507.7 (503.0–510.8) | 528.8 (524.3–548.2) | +4.2% apart | 563.9 (548.9–570.5) | +11.1% apart | +6.6% apart |
| small-chunked-kept 1024 | 584.6 (582.3–594.8) | 588.6 (588.0–600.0) | +0.7% | 613.4 (603.5–622.5) | +4.9% apart | +4.2% apart |
| small-chunked-each 1024 | 629.3 (624.5–635.2) | 651.1 (647.6–677.2) | +3.5% apart | 690.8 (674.1–706.9) | +9.8% apart | +6.1% |
| respond-owned 1024 | 442.4 (441.6–450.9) | 461.9 (456.6–469.1) | +4.4% apart | 495.8 (482.8–506.8) | +12.1% apart | +7.3% apart |
| respond-shared 1024 | 409.8 (403.3–426.8) | 420.6 (413.5–430.5) | +2.6% | 452.2 (442.6–463.6) | +10.4% apart | +7.5% apart |
| respond-static 1024 | 406.5 (401.4–410.9) | 418.9 (409.9–436.1) | +3.0% | 447.8 (446.0–472.8) | +10.2% apart | +6.9% apart |
| respond-owned 65536 | 2,833 (2,759–2,960) | 2,855 (2,842–2,880) | +0.8% | 2,983 (2,968–3,104) | +5.3% apart | +4.5% apart |
| respond-shared 65536 | 1,705 (1,661–1,913) | 1,775 (1,755–1,831) | +4.1% | 1,926 (1,899–1,980) | +13.0% | +8.5% apart |
| respond-static 65536 | 1,735 (1,648–1,780) | 1,773 (1,735–1,787) | +2.2% | 1,871 (1,858–1,920) | +7.8% apart | +5.5% apart |
| respond-owned 1048576 | 447,036 (446,146–455,340) | 447,912 (446,076–450,351) | +0.2% | 446,117 (445,519–449,430) | -0.2% | -0.4% |
| respond-shared 1048576 | 33,284 (32,611–34,657) | 32,971 (32,646–33,713) | -0.9% | 31,860 (31,752–31,945) | -4.3% apart | -3.4% apart |
| respond-static 1048576 | 32,980 (32,435–33,771) | 32,936 (32,560–33,659) | -0.1% | 32,137 (31,954–32,206) | -2.6% apart | -2.4% apart |
| respond-owned 16777216 | 3,117,654 (3,112,937–8,562,086) | 3,112,241 (3,095,380–3,946,197) | -0.2% | 3,095,353 (3,077,509–3,102,968) | -0.7% apart | -0.5% |
| respond-shared 16777216 | 801,034 (795,941–869,916) | 804,550 (785,961–814,472) | +0.4% | 789,416 (784,891–795,406) | -1.5% apart | -1.9% |
| respond-static 16777216 | 802,207 (789,686–815,820) | 798,474 (792,046–812,261) | -0.5% | 794,959 (787,108–800,490) | -0.9% | -0.4% |
| channel-64 64 | 183,442,636 (181,870,719–188,146,344) | 187,413,322 (185,230,589–192,492,225) | +2.2% | 221,270,939 (219,683,467–223,997,910) | +20.6% apart | +18.1% apart |
| channel-1024 1024 | 16,326,865 (16,073,617–16,450,320) | 16,359,993 (16,046,858–16,617,651) | +0.2% | 17,163,243 (17,022,093–17,427,115) | +5.1% apart | +4.9% apart |
| channel-4096 4096 | 8,314,081 (8,116,970–8,654,982) | 8,440,110 (8,358,935–8,685,788) | +1.5% | 7,274,597 (7,121,577–7,393,591) | -12.5% apart | -13.8% apart |
| channel-8192 8192 | 6,638,232 (6,303,468–6,911,064) | 6,379,162 (6,304,664–6,506,096) | -3.9% | 5,447,200 (5,400,139–5,493,099) | -17.9% apart | -14.6% apart |
| channel-16384 16384 | 4,598,213 (4,334,759–4,666,885) | 4,481,956 (4,444,877–4,526,030) | -2.5% | 4,571,228 (4,489,274–4,641,183) | -0.6% | +2.0% |

The pooled runs of each candidate, `read` and `channel` with `BODIES_POOL` set, against `main`'s heap runs, which have no pool:

| Case, pooled | main ns (heap) | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| read-length 16384 | 3,642,181 (3,619,594–3,692,543) | 3,744,467 (3,710,800–3,767,822) | +2.8% apart | 3,793,397 (3,748,009–3,903,364) | +4.2% apart | +1.3% |
| read-length 65536 | 3,586,907 (3,549,401–3,608,190) | 3,588,500 (3,552,739–3,688,979) | +0.0% | 3,621,711 (3,560,588–3,734,285) | +1.0% | +0.9% |
| read-chunked-8k 16384 | 4,939,464 (4,918,551–4,996,501) | 5,019,423 (4,970,667–5,128,980) | +1.6% | 5,095,320 (5,033,497–5,338,371) | +3.2% apart | +1.5% |
| read-chunked-8k 65536 | 4,937,360 (4,908,769–5,021,782) | 5,018,572 (4,983,360–5,144,975) | +1.6% | 5,079,030 (5,032,990–5,211,917) | +2.9% apart | +1.2% |
| read-chunked-64k 16384 | 3,971,770 (3,954,657–4,027,769) | 4,059,833 (4,023,176–4,198,173) | +2.2% | 4,128,114 (4,065,091–4,318,580) | +3.9% apart | +1.7% |
| read-chunked-64k 65536 | 3,845,336 (3,821,527–3,869,709) | 3,823,682 (3,768,183–3,948,210) | -0.6% | 3,838,045 (3,825,197–3,877,682) | -0.2% | +0.4% |
| channel-64 64 | 183,442,636 (181,870,719–188,146,344) | 190,503,805 (184,150,470–196,164,588) | +3.8% | 221,535,208 (219,110,718–222,370,539) | +20.8% apart | +16.3% apart |
| channel-1024 1024 | 16,326,865 (16,073,617–16,450,320) | 16,696,508 (16,210,690–17,228,574) | +2.3% | 17,553,574 (17,278,996–17,651,021) | +7.5% apart | +5.1% apart |
| channel-4096 4096 | 8,314,081 (8,116,970–8,654,982) | 8,464,645 (8,356,271–8,730,106) | +1.8% | 7,725,829 (7,639,413–7,942,199) | -7.1% apart | -8.7% apart |
| channel-8192 8192 | 6,638,232 (6,303,468–6,911,064) | 5,931,407 (5,912,496–6,055,646) | -10.6% apart | 5,189,310 (4,984,467–5,194,752) | -21.8% apart | -12.5% apart |
| channel-16384 16384 | 4,598,213 (4,334,759–4,666,885) | 4,213,597 (4,111,294–4,293,964) | -8.4% apart | 4,266,451 (4,219,067–4,324,704) | -7.2% apart | +1.3% |

Cycles and instructions per unit from one `perf stat` run of each case:

| Case | main cycles | buffer-frames | body-buffers | main instructions | buffer-frames | body-buffers |
|---|---|---|---|---|---|---|
| channel-16384 | 2e+07 | 1.956e+07 (-2.2%) | 1.9e+07 (-5.0%) | 1.021e+07 | 1.259e+07 (+23.3%) | 1.245e+07 (+21.9%) |
| channel-64 | 7.942e+08 | 7.916e+08 (-0.3%) | 9.332e+08 (+17.5%) | 1.494e+09 | 1.359e+09 (-9.0%) | 1.698e+09 (+13.7%) |
| forward-chunked-8k | 3.262e+07 | 3.086e+07 (-5.4%) | 3.11e+07 (-4.7%) | 2.18e+07 | 1.878e+07 (-13.9%) | 1.906e+07 (-12.5%) |
| forward-length | 2.338e+07 | 2.314e+07 (-1.0%) | 2.317e+07 (-0.9%) | 3.974e+06 | 4.474e+06 (+12.6%) | 5.873e+06 (+47.8%) |
| read-length | 1.499e+07 | 1.528e+07 (+2.0%) | 1.491e+07 (-0.5%) | 1.253e+06 | 1.284e+06 (+2.5%) | 1.527e+06 (+21.9%) |
| respond-owned_1024 | 1,940 | 1,975 (+1.8%) | 2,212 (+14.0%) | 4,374 | 4,379 (+0.1%) | 4,781 (+9.3%) |
| respond-owned_65536 | 1.136e+04 | 1.275e+04 (+12.2%) | 1.154e+04 (+1.6%) | 4,579 | 4,964 (+8.4%) | 4,949 (+8.1%) |
| respond-shared_65536 | 7,101 | 7,591 (+6.9%) | 7,370 (+3.8%) | 4,060 | 4,408 (+8.6%) | 4,392 (+8.2%) |
| respond-static_1024 | 1,753 | 1,785 (+1.8%) | 1,874 (+6.9%) | 4,042 | 4,012 (-0.7%) | 4,423 (+9.4%) |
| respond-static_65536 | 7,070 | 7,225 (+2.2%) | 7,408 (+4.8%) | 4,048 | 4,389 (+8.4%) | 4,396 (+8.6%) |
| small-chunked-kept | 2,627 | 2,530 (-3.7%) | 2,658 (+1.2%) | 4,841 | 4,927 (+1.8%) | 5,104 (+5.4%) |
| small-length-kept | 2,027 | 2,033 (+0.3%) | 2,110 (+4.1%) | 3,821 | 3,845 (+0.6%) | 4,014 (+5.0%) |

- **Faster.** Channel writes of 4 KiB and 8 KiB cost 12.5–17.9% less than `main` with heap storage and 7.1–21.8% less pooled, and 8.7–14.6% less than `buffer-frames`, all apart: a queued piece is given to the reader's buffer as it is. 1 MiB cached and static responses cost 2.6–4.3% less, apart, and forwarding 8 KiB chunks 2.4% less, as with `buffer-frames`.
- **Slower, open.** Small requests cost 4.9–11.1% more than `main` and 4.2–6.6% more than `buffer-frames`, with runs apart but one, a buffer created for each request costing the most; 1 KiB responses 10.2–12.1% more than `main` and 6.9–7.5% more than `buffer-frames`, apart, with 9.3–9.4% more instructions; 64 KiB responses 5.3–13.0% more than `main`, apart but the shared one; 64-byte channel writes 20.6% more than `main` and 18.1% more than `buffer-frames`, apart, with 17.5% more cycles; chunked reads of 8 KiB chunks 4.3–4.4% more, and `Content-Length` reads into 16 KiB buffers 2.7% more, apart; and forwarding a `Content-Length` body 5.2% more than `main`, 1.5% more than `buffer-frames`. These are per-message and per-piece costs, of the two buffers the writer keeps, giving into a list, and the extra branches of a read that takes a limit and reports its size, not isolated: neither hana nor the development machine allows a sampling profile.


## Results: body buffers after the small-message fixes, hana, 2026-12-14 and 15

The first body buffers round, above, repeated after the fixes the [profiles](profiles-body-buffers-20261215.md) describe, with `body-buffers` at `3eb0b56b` on base-buffer at `b4bfb01`, and `main` and `buffer-frames` as before, by the same method: hana with its other services stopped, the host's benchmark lock held, pinned to CPU 3, five runs of each build alternating, rustc 1.99.1, sources checked by checksum. The JSON lines, counts and scripts are in [`results/hana-body-buffers-20261215`](results/hana-body-buffers-20261215).

| Case | main ns | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| read-length 16384 | 3,674,091 (3,636,525–3,741,555) | 3,687,083 (3,664,573–3,747,087) | +0.4% | 3,714,491 (3,696,820–3,789,683) | +1.1% | +0.7% |
| read-length 65536 | 3,589,322 (3,564,117–3,769,787) | 3,450,227 (3,422,429–3,667,195) | -3.9% | 3,580,438 (3,559,869–3,888,836) | -0.2% | +3.8% |
| read-chunked-8k 16384 | 4,947,962 (4,910,923–5,133,070) | 4,954,903 (4,938,666–5,023,220) | +0.1% | 5,058,573 (4,999,146–5,143,561) | +2.2% | +2.1% |
| read-chunked-8k 65536 | 4,974,516 (4,927,345–5,036,313) | 4,997,133 (4,951,084–5,008,991) | +0.5% | 5,022,776 (5,007,097–5,104,185) | +1.0% | +0.5% |
| read-chunked-64k 16384 | 3,989,273 (3,968,876–4,039,944) | 4,002,275 (3,979,998–4,032,379) | +0.3% | 4,046,361 (4,018,720–4,127,419) | +1.4% | +1.1% |
| read-chunked-64k 65536 | 3,844,095 (3,808,421–4,012,492) | 3,866,216 (3,829,300–4,029,641) | +0.6% | 3,856,262 (3,844,569–4,016,578) | +0.3% | -0.3% |
| forward-length 0 | 5,450,461 (5,407,888–5,489,533) | 5,645,141 (5,592,539–5,691,469) | +3.6% apart | 5,483,463 (5,404,529–5,518,581) | +0.6% | -2.9% apart |
| forward-chunked 0 | 5,938,084 (5,901,757–6,186,275) | 6,121,674 (5,999,243–6,154,771) | +3.1% | 6,157,165 (6,110,451–6,211,502) | +3.7% | +0.6% |
| forward-chunked-8k 0 | 7,436,009 (7,358,113–7,501,671) | 7,171,259 (7,020,304–7,183,526) | -3.6% apart | 7,173,006 (7,073,758–7,242,236) | -3.5% apart | +0.0% |
| small-length-kept 1024 | 467.4 (466.7–474.2) | 472.5 (468.0–480.3) | +1.1% | 466.4 (461.9–468.2) | -0.2% | -1.3% |
| small-length-each 1024 | 511.5 (503.6–519.6) | 532.3 (521.8–548.2) | +4.1% apart | 516.8 (513.4–531.0) | +1.0% | -2.9% |
| small-chunked-kept 1024 | 586.1 (580.7–595.2) | 593.8 (589.7–610.8) | +1.3% | 585.5 (580.9–603.3) | -0.1% | -1.4% |
| small-chunked-each 1024 | 632.8 (626.4–647.9) | 656.4 (649.5–692.5) | +3.7% apart | 646.9 (632.3–651.9) | +2.2% | -1.5% |
| respond-owned 1024 | 453.8 (443.7–458.8) | 461.1 (449.1–466.0) | +1.6% | 459.6 (450.4–463.9) | +1.3% | -0.3% |
| respond-shared 1024 | 414.2 (400.7–417.7) | 423.1 (407.6–425.3) | +2.1% | 412.3 (409.0–419.8) | -0.5% | -2.6% |
| respond-static 1024 | 411.1 (398.1–431.7) | 416.4 (405.3–426.3) | +1.3% | 405.4 (401.1–411.9) | -1.4% | -2.6% |
| respond-owned 65536 | 2,810 (2,774–2,909) | 2,817 (2,798–2,878) | +0.2% | 2,959 (2,947–3,086) | +5.3% apart | +5.1% apart |
| respond-shared 65536 | 1,686 (1,640–1,844) | 1,775 (1,740–1,872) | +5.2% | 1,759 (1,723–1,775) | +4.3% | -0.9% |
| respond-static 65536 | 1,676 (1,641–1,686) | 1,734 (1,707–1,858) | +3.5% apart | 1,745 (1,726–1,830) | +4.2% apart | +0.6% |
| respond-owned 1048576 | 447,473 (446,707–448,013) | 447,751 (446,775–450,750) | +0.1% | 447,680 (447,219–452,715) | +0.0% | -0.0% |
| respond-shared 1048576 | 32,970 (32,446–33,518) | 33,646 (32,792–35,139) | +2.0% | 33,006 (32,697–33,868) | +0.1% | -1.9% |
| respond-static 1048576 | 32,737 (32,700–33,223) | 33,057 (32,472–33,282) | +1.0% | 33,042 (32,929–33,477) | +0.9% | -0.0% |
| respond-owned 16777216 | 8,581,124 (7,855,582–8,656,479) | 8,596,044 (8,558,453–8,712,934) | +0.2% | 8,580,732 (8,143,156–8,682,863) | -0.0% | -0.2% |
| respond-shared 16777216 | 880,031 (866,369–887,003) | 874,136 (864,178–885,727) | -0.7% | 871,146 (868,774–881,587) | -1.0% | -0.3% |
| respond-static 16777216 | 870,034 (859,303–884,917) | 864,615 (856,581–879,139) | -0.6% | 864,456 (854,075–869,177) | -0.6% | -0.0% |
| channel-64 64 | 186,189,315 (182,119,360–188,102,488) | 185,497,422 (184,777,758–189,328,852) | -0.4% | 188,333,914 (187,474,789–191,182,320) | +1.2% | +1.5% |
| channel-1024 1024 | 16,470,040 (16,273,007–16,529,529) | 16,210,224 (16,139,736–16,312,260) | -1.6% | 16,576,978 (16,160,172–17,247,255) | +0.6% | +2.3% |
| channel-4096 4096 | 8,290,711 (8,070,174–8,622,502) | 8,429,170 (8,380,368–8,480,693) | +1.7% | 7,135,674 (7,032,590–7,333,222) | -13.9% apart | -15.3% apart |
| channel-8192 8192 | 6,401,111 (6,239,323–6,769,881) | 6,405,676 (6,290,540–6,434,670) | +0.1% | 5,504,160 (5,299,017–5,822,399) | -14.0% apart | -14.1% apart |
| channel-16384 16384 | 4,427,719 (4,272,085–4,685,162) | 4,476,538 (4,455,245–4,533,437) | +1.1% | 4,619,761 (4,488,443–4,730,308) | +4.3% | +3.2% |

The pooled runs of each candidate, `read` and `channel` with `BODIES_POOL` set, against `main`'s heap runs:

| Case, pooled | main ns (heap) | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| read-length 16384 | 3,674,091 (3,636,525–3,741,555) | 3,714,155 (3,701,810–3,835,162) | +1.1% | 3,793,906 (3,768,821–3,853,195) | +3.3% apart | +2.1% |
| read-length 65536 | 3,589,322 (3,564,117–3,769,787) | 3,584,511 (3,561,913–3,747,212) | -0.1% | 3,607,059 (3,588,158–3,797,515) | +0.5% | +0.6% |
| read-chunked-8k 16384 | 4,947,962 (4,910,923–5,133,070) | 4,980,583 (4,960,260–5,025,827) | +0.7% | 5,033,508 (4,994,718–5,196,670) | +1.7% | +1.1% |
| read-chunked-8k 65536 | 4,974,516 (4,927,345–5,036,313) | 4,982,925 (4,966,067–4,988,204) | +0.2% | 5,041,371 (4,991,341–5,103,992) | +1.3% | +1.2% apart |
| read-chunked-64k 16384 | 3,989,273 (3,968,876–4,039,944) | 4,039,579 (4,022,209–4,063,219) | +1.3% | 4,164,555 (4,066,040–4,199,902) | +4.4% apart | +3.1% apart |
| read-chunked-64k 65536 | 3,844,095 (3,808,421–4,012,492) | 3,776,663 (3,760,841–3,936,269) | -1.8% | 3,837,959 (3,799,799–3,919,646) | -0.2% | +1.6% |
| channel-64 64 | 186,189,315 (182,119,360–188,102,488) | 185,973,648 (185,768,623–187,633,253) | -0.1% | 192,150,241 (190,670,601–198,772,900) | +3.2% apart | +3.3% apart |
| channel-1024 1024 | 16,470,040 (16,273,007–16,529,529) | 16,443,193 (16,249,855–16,782,508) | -0.2% | 16,524,745 (16,479,635–17,351,990) | +0.3% | +0.5% |
| channel-4096 4096 | 8,290,711 (8,070,174–8,622,502) | 8,437,194 (8,245,470–8,884,221) | +1.8% | 7,581,060 (7,411,773–7,685,333) | -8.6% apart | -10.1% apart |
| channel-8192 8192 | 6,401,111 (6,239,323–6,769,881) | 5,868,665 (5,808,651–5,952,489) | -8.3% apart | 5,057,286 (4,976,713–5,215,380) | -21.0% apart | -13.8% apart |
| channel-16384 16384 | 4,427,719 (4,272,085–4,685,162) | 4,150,665 (4,111,479–4,396,689) | -6.3% | 4,237,456 (4,210,507–4,281,279) | -4.3% | +2.1% |

Cycles and instructions per unit from one `perf stat` run of each case:

| Case | main cycles | buffer-frames | body-buffers | main instructions | buffer-frames | body-buffers |
|---|---|---|---|---|---|---|
| channel-16384 | 2.384e+07 | 2.353e+07 (-1.3%) | 2.303e+07 (-3.4%) | 1.337e+07 | 1.573e+07 (+17.7%) | 1.533e+07 (+14.7%) |
| channel-64 | 9.216e+08 | 9.214e+08 (-0.0%) | 9.701e+08 (+5.3%) | 1.607e+09 | 1.472e+09 (-8.4%) | 1.579e+09 (-1.7%) |
| forward-chunked-8k | 3.804e+07 | 3.671e+07 (-3.5%) | 3.798e+07 (-0.2%) | 2.689e+07 | 2.36e+07 (-12.2%) | 2.392e+07 (-11.0%) |
| forward-length | 2.839e+07 | 2.716e+07 (-4.3%) | 2.765e+07 (-2.6%) | 7.751e+06 | 7.998e+06 (+3.2%) | 9.124e+06 (+17.7%) |
| read-length | 1.615e+07 | 1.658e+07 (+2.7%) | 1.64e+07 (+1.5%) | 2.446e+06 | 2.512e+06 (+2.7%) | 2.581e+06 (+5.5%) |
| respond-owned_1024 | 2,325 | 2,338 (+0.6%) | 2,357 (+1.4%) | 4,671 | 4,688 (+0.4%) | 4,682 (+0.2%) |
| respond-owned_65536 | 1.333e+04 | 1.516e+04 (+13.7%) | 1.338e+04 (+0.4%) | 6,336 | 6,977 (+10.1%) | 6,551 (+3.4%) |
| respond-shared_65536 | 8,346 | 8,706 (+4.3%) | 8,508 (+1.9%) | 5,155 | 5,551 (+7.7%) | 5,353 (+3.9%) |
| respond-static_1024 | 2,085 | 2,128 (+2.0%) | 2,153 (+3.3%) | 4,320 | 4,306 (-0.3%) | 4,310 (-0.2%) |
| respond-static_65536 | 8,274 | 8,598 (+3.9%) | 8,546 (+3.3%) | 5,163 | 5,543 (+7.4%) | 5,359 (+3.8%) |
| small-chunked-kept | 3,000 | 3,066 (+2.2%) | 2,999 (-0.0%) | 5,240 | 5,323 (+1.6%) | 5,309 (+1.3%) |
| small-length-kept | 2,393 | 2,442 (+2.1%) | 2,387 (-0.3%) | 4,154 | 4,180 (+0.6%) | 4,138 (-0.4%) |

Each fix was also checked between builds of `body-buffers`, five runs alternating with `main`, of the respond, channel and small cases ([`builds`](results/hana-body-buffers-20261215/builds)): "old" is the first round's `c24e31ff` on base-buffer `1e31961`, "new" `3eb0b56b`, and "no threshold" the new build with no copy threshold for given data and no short body read after the head, giving as the design recorded before:

| Case | main ns | old vs main | new vs main | no threshold vs main | new vs old | new vs no threshold |
|---|---|---|---|---|---|---|
| respond-owned 1024 | 440 | +12.2% apart | +2.0% | +7.1% apart | -9.1% apart | -4.8% apart |
| respond-shared 1024 | 407 | +11.4% apart | +2.5% | +6.3% | -8.0% apart | -3.7% apart |
| respond-static 1024 | 408 | +8.9% apart | +0.5% | +3.3% apart | -7.7% apart | -2.7% |
| respond-owned 65536 | 2,722 | +0.7% | +2.8% | +8.4% | +2.1% | -5.2% |
| respond-shared 65536 | 1,663 | +9.9% apart | +1.9% | +2.4% | -7.3% apart | -0.5% |
| respond-static 65536 | 1,646 | +9.6% apart | +3.1% | +3.5% apart | -5.9% apart | -0.4% |
| respond-owned 1048576 | 449,539 | -0.6% apart | +0.4% | +1.0% | +1.1% | -0.5% |
| respond-shared 1048576 | 32,844 | -1.4% | +2.7% | +0.0% | +4.1% apart | +2.7% |
| respond-static 1048576 | 33,245 | -3.9% apart | -0.4% | -1.1% | +3.6% apart | +0.7% |
| respond-owned 16777216 | 6,652,371 | -16.3% | -5.1% | -5.4% | +13.3% | +0.3% |
| respond-shared 16777216 | 807,370 | -1.0% | +1.0% | +1.1% | +2.0% | -0.1% |
| respond-static 16777216 | 811,047 | -1.3% | +2.1% | +0.5% | +3.5% | +1.5% |
| channel-64 64 | 183,307,928 | +20.1% apart | +3.3% apart | +14.9% apart | -14.0% apart | -10.1% apart |
| channel-1024 1024 | 16,227,631 | +6.6% apart | +1.8% apart | +3.6% apart | -4.5% apart | -1.8% apart |
| channel-4096 4096 | 8,584,232 | -9.2% apart | -14.0% apart | -17.7% apart | -5.3% apart | +4.5% |
| channel-8192 8192 | 6,703,500 | -16.6% apart | -15.5% apart | -16.3% apart | +1.3% | +0.9% apart |
| channel-16384 16384 | 5,007,006 | -7.5% apart | -8.5% apart | -9.2% apart | -1.1% | +0.7% |
| small-length-kept 1024 | 471 | +2.6% | +1.1% | -0.9% | -1.4% apart | +2.1% |
| small-length-each 1024 | 516 | +6.6% apart | +1.7% | +0.7% | -4.6% apart | +1.0% |
| small-chunked-kept 1024 | 590 | +3.9% | +0.4% | +0.1% | -3.3% apart | +0.4% |
| small-chunked-each 1024 | 637 | +6.7% apart | +1.2% | +0.7% | -5.1% apart | +0.5% |

And whether the first storage's size explains the 1 MiB responses ([`first-storage`](results/hana-body-buffers-20261215/first-storage)), the new build against the new build with a buffer's first storage at the read size again:

| Case | main ns | old vs main | new vs main | first storage at the read size vs main | new vs old | new vs first storage at the read size |
|---|---|---|---|---|---|---|
| respond-owned 1024 | 445 | +10.1% | +2.0% | +1.9% | -7.4% apart | +0.1% |
| respond-shared 1024 | 406 | +11.2% | +1.2% | +0.8% | -9.0% apart | +0.4% |
| respond-static 1024 | 407 | +8.7% | +0.6% | -0.1% | -7.4% apart | +0.7% |
| respond-owned 65536 | 2,716 | +0.2% | +2.2% | +1.0% | +1.9% | +1.2% |
| respond-shared 65536 | 1,685 | +8.4% apart | +1.7% | +7.5% apart | -6.2% apart | -5.4% apart |
| respond-static 65536 | 1,655 | +9.7% apart | +2.0% | +10.2% apart | -7.0% apart | -7.5% apart |
| respond-owned 1048576 | 450,774 | -0.4% apart | -0.3% | -0.2% | +0.0% | -0.1% |
| respond-shared 1048576 | 32,940 | -1.6% | +2.7% | -1.3% | +4.4% apart | +4.1% apart |
| respond-static 1048576 | 33,278 | -3.1% apart | -0.4% | -2.6% apart | +2.7% apart | +2.2% apart |
| respond-owned 16777216 | 8,633,608 | -1.0% | -0.3% | -3.4% apart | +0.7% | +3.2% |
| respond-shared 16777216 | 879,218 | -4.0% | -2.2% | -4.8% | +1.9% | +2.8% |
| respond-static 16777216 | 805,097 | -0.7% | +1.3% | -0.2% | +1.9% | +1.5% |

- **Recovered.** Against `main`, with overlapping runs: 1 KiB responses −1.4% to +1.3%, from +10.2–12.1% apart; small requests −0.2% to +2.2%, from +4.9–11.1% apart; 64-byte channel writes +1.2%, from +20.6% apart, and +3.2% apart pooled, from +20.8%; chunked 8 KiB reads +1.0–2.2%, from +4.3%; forwarding a `Content-Length` body +0.6%, from +5.2%. Against `buffer-frames` all of these are −2.9% to +2.3%, overlapping, except forwarding, 2.9% less, and pooled 64-byte writes, 3.3% more, both apart.
- **Kept.** Channel writes of 4 KiB and 8 KiB cost 13.9–14.0% less than `main` with heap storage and 8.6–21.0% less pooled, apart.
- **Open.** 64 KiB responses cost 4.2–5.3% more than `main`, apart but the shared one, from +5.3–13.0%; owned ones also 5.1% more than `buffer-frames`, apart, which the builds' comparison puts at +2.2–2.8% overlapping. The 1 MiB responses' margin is lost: the first round's build is 2.7–4.4% faster than the new one, apart, and the new one level with `main`. The first storage's size moves it: at the read size again, 1 MiB responses are 2.2–4.1% faster, apart, and 64 KiB responses 5.4–7.5% slower, apart. `perf stat` counts the same instructions, cycles and cache and TLB misses for 1 MiB responses in all three builds, so this is where the buffers' storage lies relative to the 1 MiB copy in the timed process, not work per message; it is not isolated.

## Results: body buffers after the 64 KiB fixes, hana, 2026-12-15

The round above repeated after three more changes, each measured first by instruction counts, as the [profiles](profiles-body-buffers-20261215.md#the-64-kib-round) describe: an end's trailers behind a box, so `Read` is three words; a `SharedBytesList` keeping its first segment inline; and a buffered body of one chunk built directly. `body-buffers` at `4d6dccac` on base-buffer at `923e15b`; `main` and `buffer-frames` as before; the same method and host. The JSON lines, counts and scripts are in [`results/hana-body-buffers-64k-20261215`](results/hana-body-buffers-64k-20261215), and the proxy's in [its record](../client/proxy-body-buffers-64k-20261215.md).

| Case | main ns | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| read-length 16384 | 3,370,121 (3,281,597–3,753,271) | 3,374,061 (3,340,810–3,828,352) | +0.1% | 3,420,928 (3,398,975–3,745,706) | +1.5% | +1.4% |
| read-length 65536 | 3,193,142 (3,120,146–3,814,201) | 3,201,679 (3,147,611–3,697,472) | +0.3% | 3,146,514 (3,114,236–3,853,801) | -1.5% | -1.7% |
| read-chunked-8k 16384 | 4,866,705 (4,810,285–5,202,082) | 4,852,033 (4,774,894–5,133,544) | -0.3% | 4,796,352 (4,744,860–5,038,172) | -1.4% | -1.1% |
| read-chunked-8k 65536 | 4,879,905 (4,767,707–5,017,512) | 4,829,635 (4,788,444–5,168,720) | -1.0% | 4,796,277 (4,788,562–4,970,263) | -1.7% | -0.7% |
| read-chunked-64k 16384 | 3,874,426 (3,846,278–4,066,109) | 3,946,689 (3,871,097–4,238,128) | +1.9% | 3,883,999 (3,807,976–4,074,734) | +0.2% | -1.6% |
| read-chunked-64k 65536 | 3,764,524 (3,705,008–4,065,202) | 3,839,515 (3,746,588–4,214,948) | +2.0% | 3,759,937 (3,715,247–4,063,003) | -0.1% | -2.1% |
| forward-length 0 | 5,237,600 (5,213,640–5,610,332) | 5,442,267 (5,408,120–5,682,595) | +3.9% | 4,995,932 (4,916,125–5,445,723) | -4.6% | -8.2% |
| forward-chunked 0 | 5,912,690 (5,822,712–6,029,423) | 6,027,695 (5,958,310–6,266,073) | +1.9% | 5,893,594 (5,869,139–6,227,508) | -0.3% | -2.2% |
| forward-chunked-8k 0 | 7,398,108 (7,258,813–7,553,780) | 7,035,372 (6,960,030–7,291,174) | -4.9% | 6,918,552 (6,898,149–7,137,582) | -6.5% apart | -1.7% |
| small-length-kept 1024 | 470.6 (465.0–478.4) | 469.2 (466.9–477.4) | -0.3% | 466.4 (459.3–472.8) | -0.9% | -0.6% |
| small-length-each 1024 | 507.9 (504.6–517.7) | 530.6 (522.8–548.2) | +4.5% apart | 518.1 (511.5–532.3) | +2.0% | -2.4% |
| small-chunked-kept 1024 | 585.6 (584.3–587.9) | 593.0 (586.3–607.1) | +1.3% | 591.1 (584.7–593.1) | +0.9% | -0.3% |
| small-chunked-each 1024 | 629.3 (627.7–633.3) | 662.4 (643.4–676.9) | +5.3% apart | 649.0 (643.3–658.5) | +3.1% apart | -2.0% |
| respond-owned 1024 | 443.1 (435.1–447.1) | 461.2 (454.6–467.0) | +4.1% apart | 439.2 (431.8–459.2) | -0.9% | -4.8% |
| respond-shared 1024 | 399.6 (398.0–411.1) | 418.4 (412.5–428.1) | +4.7% apart | 408.9 (406.8–419.0) | +2.3% | -2.3% |
| respond-static 1024 | 398.9 (397.6–407.1) | 416.3 (410.3–426.4) | +4.4% apart | 400.8 (390.5–412.8) | +0.5% | -3.7% |
| respond-owned 65536 | 2,788 (2,748–2,799) | 2,839 (2,830–2,856) | +1.8% apart | 2,985 (2,951–3,004) | +7.1% apart | +5.1% apart |
| respond-shared 65536 | 1,678 (1,656–1,853) | 1,779 (1,749–1,892) | +6.1% | 1,794 (1,747–1,838) | +6.9% | +0.8% |
| respond-static 65536 | 1,685 (1,635–1,747) | 1,787 (1,745–1,812) | +6.1% | 1,744 (1,731–1,824) | +3.6% | -2.4% |
| respond-owned 1048576 | 448,292 (447,166–451,500) | 449,627 (448,190–452,524) | +0.3% | 451,061 (447,466–452,517) | +0.6% | +0.3% |
| respond-shared 1048576 | 32,852 (32,523–33,527) | 32,685 (32,406–33,503) | -0.5% | 32,805 (32,540–33,037) | -0.1% | +0.4% |
| respond-static 1048576 | 32,940 (32,759–33,288) | 33,622 (32,457–34,102) | +2.1% | 33,407 (32,330–34,322) | +1.4% | -0.6% |
| respond-owned 16777216 | 3,108,091 (3,100,301–3,117,139) | 3,108,284 (3,090,542–3,121,300) | +0.0% | 3,111,794 (3,091,933–3,120,544) | +0.1% | +0.1% |
| respond-shared 16777216 | 796,644 (788,936–800,650) | 793,581 (791,312–805,919) | -0.4% | 797,275 (794,463–803,425) | +0.1% | +0.5% |
| respond-static 16777216 | 800,140 (793,286–804,214) | 797,612 (792,749–803,309) | -0.3% | 798,005 (794,835–805,733) | -0.3% | +0.0% |
| channel-64 64 | 182,982,966 (182,553,844–184,806,234) | 185,626,584 (184,862,714–186,435,357) | +1.4% apart | 185,366,688 (184,525,370–186,627,243) | +1.3% | -0.1% |
| channel-1024 1024 | 16,147,903 (16,049,876–16,382,390) | 16,196,916 (15,991,736–16,249,707) | +0.3% | 15,971,194 (15,907,263–16,179,064) | -1.1% | -1.4% |
| channel-4096 4096 | 8,458,244 (8,133,838–8,567,531) | 8,390,402 (8,260,257–8,484,651) | -0.8% | 7,058,074 (6,934,722–7,330,616) | -16.6% apart | -15.9% apart |
| channel-8192 8192 | 6,657,276 (6,251,063–7,114,324) | 6,372,383 (6,310,785–6,397,397) | -4.3% | 5,227,134 (5,143,633–5,443,930) | -21.5% apart | -18.0% apart |
| channel-16384 16384 | 4,641,062 (4,295,370–4,909,458) | 4,499,748 (4,468,677–4,516,572) | -3.0% | 4,303,544 (4,246,502–4,572,236) | -7.3% | -4.4% |

The pooled runs of each candidate against `main`'s heap runs:

| Case, pooled | main ns (heap) | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| read-length 16384 | 3,370,121 (3,281,597–3,753,271) | 3,370,170 (3,347,700–3,821,967) | +0.0% | 3,350,043 (3,334,926–3,770,285) | -0.6% | -0.6% |
| read-length 65536 | 3,193,142 (3,120,146–3,814,201) | 3,140,310 (3,118,597–3,780,469) | -1.7% | 3,156,312 (3,125,748–3,724,055) | -1.2% | +0.5% |
| read-chunked-8k 16384 | 4,866,705 (4,810,285–5,202,082) | 4,800,631 (4,782,184–5,127,007) | -1.4% | 4,823,522 (4,805,100–5,027,678) | -0.9% | +0.5% |
| read-chunked-8k 65536 | 4,879,905 (4,767,707–5,017,512) | 4,814,764 (4,782,748–5,123,637) | -1.3% | 4,850,628 (4,783,510–5,118,026) | -0.6% | +0.7% |
| read-chunked-64k 16384 | 3,874,426 (3,846,278–4,066,109) | 3,862,472 (3,821,154–4,135,746) | -0.3% | 3,866,337 (3,828,066–4,056,854) | -0.2% | +0.1% |
| read-chunked-64k 65536 | 3,764,524 (3,705,008–4,065,202) | 3,708,484 (3,629,833–3,995,942) | -1.5% | 3,668,265 (3,650,708–3,877,029) | -2.6% | -1.1% |
| channel-64 64 | 182,982,966 (182,553,844–184,806,234) | 186,037,202 (184,522,262–196,748,688) | +1.7% | 190,570,554 (186,403,380–192,489,585) | +4.1% apart | +2.4% |
| channel-1024 1024 | 16,147,903 (16,049,876–16,382,390) | 16,564,924 (16,358,191–17,137,799) | +2.6% | 16,220,734 (16,062,295–16,277,850) | +0.5% | -2.1% apart |
| channel-4096 4096 | 8,458,244 (8,133,838–8,567,531) | 8,374,764 (8,329,398–8,829,154) | -1.0% | 7,503,516 (7,327,108–7,650,905) | -11.3% apart | -10.4% apart |
| channel-8192 8192 | 6,657,276 (6,251,063–7,114,324) | 5,967,276 (5,822,060–6,004,291) | -10.4% apart | 4,991,797 (4,915,668–5,022,211) | -25.0% apart | -16.3% apart |
| channel-16384 16384 | 4,641,062 (4,295,370–4,909,458) | 4,189,340 (4,103,463–4,219,103) | -9.7% apart | 4,118,819 (4,091,358–4,137,377) | -11.3% apart | -1.7% |

Cycles and instructions per unit from one `perf stat` run of each case:

| Case | main cycles | buffer-frames | body-buffers | main instructions | buffer-frames | body-buffers |
|---|---|---|---|---|---|---|
| channel-16384 | 2.08e+07 | 2.021e+07 (-2.8%) | 1.936e+07 (-7.0%) | 1.074e+07 | 1.309e+07 (+21.9%) | 1.213e+07 (+13.0%) |
| channel-64 | 8.046e+08 | 8.241e+08 (+2.4%) | 8.168e+08 (+1.5%) | 1.512e+09 | 1.377e+09 (-9.0%) | 1.423e+09 (-5.9%) |
| forward-chunked-8k | 3.188e+07 | 3.071e+07 (-3.6%) | 3.081e+07 (-3.3%) | 2.255e+07 | 1.946e+07 (-13.7%) | 1.897e+07 (-15.9%) |
| forward-length | 2.281e+07 | 2.2e+07 (-3.5%) | 2.171e+07 (-4.8%) | 4.492e+06 | 4.996e+06 (+11.2%) | 5.49e+06 (+22.2%) |
| read-length | 1.392e+07 | 1.385e+07 (-0.5%) | 1.416e+07 (+1.7%) | 1.403e+06 | 1.451e+06 (+3.4%) | 1.427e+06 (+1.7%) |
| respond-owned_1024 | 1,917 | 2,049 (+6.9%) | 1,907 (-0.5%) | 4,408 | 4,440 (+0.7%) | 4,361 (-1.1%) |
| respond-owned_65536 | 1.144e+04 | 1.32e+04 (+15.5%) | 1.199e+04 (+4.9%) | 4,860 | 5,287 (+8.8%) | 4,915 (+1.1%) |
| respond-shared_65536 | 7,515 | 8,089 (+7.6%) | 7,608 (+1.2%) | 4,251 | 4,594 (+8.1%) | 4,333 (+1.9%) |
| respond-static_1024 | 1,783 | 1,873 (+5.1%) | 1,777 (-0.3%) | 4,086 | 4,071 (-0.4%) | 4,027 (-1.4%) |
| respond-static_65536 | 7,927 | 7,558 (-4.6%) | 7,286 (-8.1%) | 4,258 | 4,591 (+7.8%) | 4,305 (+1.1%) |
| small-chunked-kept | 2,597 | 2,703 (+4.1%) | 2,607 (+0.4%) | 4,904 | 4,980 (+1.6%) | 5,018 (+2.3%) |
| small-length-kept | 2,044 | 2,066 (+1.0%) | 2,031 (-0.7%) | 3,871 | 3,907 (+0.9%) | 3,858 (-0.3%) |

- **64 KiB responses.** Static ones cost 3.6% more than `main`, overlapping, from 4.2% apart, and shared ones 6.9%, overlapping, as `buffer-frames`' 6.1%; both run 1.1–1.9% more instructions than `main`, from 3.4–3.9%. Owned ones cost 7.1% more, apart, and 5.1% more than `buffer-frames`, apart, with 1.1% more instructions; but in processes measuring that case alone, `body-buffers` takes 2,768–2,826 ns, `main` 2,697–2,806 and `buffer-frames` 3,081–3,110, with the same cache, LLC and TLB misses. The difference follows the heap's state after the cases before it in the same process, not work per response: the placement effect seen at 1 MiB.
- **Everything else** holds: small messages and pieces level with `main`, −1.1% to +3.1%, apart only for chunked requests with a buffer each, +3.1%; 4–8 KiB channel writes 16.6–21.5% faster with heap storage and 11.3–25.0% pooled, apart; 1 MiB responses level, −0.1% to +1.4%; pooled 64-byte channel writes 4.1% slower, apart.

## Results: body buffers after the pool lease fix, hana, 2026-12-15

The round above repeated after a pool lease that empties with nothing split from it starts again at its slot's front without reclaiming it ([profiles](profiles-body-buffers-20261215.md#the-placement-and-pool-round)), with `body-buffers` at `4d6dccac` on base-buffer at `882bc7d`; `main` and `buffer-frames` as before; the same method and host. This round adds the 64 KiB responses each in a process of its own, five runs alternating, so that no earlier case decides where the heap places their bodies. The JSON lines, counts, the placement diagnostics and scripts are in [`results/hana-body-buffers-pool-20261215`](results/hana-body-buffers-pool-20261215), and the proxy's in [its record](../client/proxy-body-buffers-pool-20261215.md).

| Case | main ns | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| read-length 16384 | 3,687,980 (3,614,807–3,712,600) | 3,699,369 (3,678,964–3,770,980) | +0.3% | 3,696,036 (3,659,574–3,711,026) | +0.2% | -0.1% |
| read-length 65536 | 3,590,840 (3,569,394–3,616,639) | 3,457,202 (3,451,455–3,501,234) | -3.7% apart | 3,603,887 (3,570,182–3,644,010) | +0.4% | +4.2% apart |
| read-chunked-8k 16384 | 4,982,621 (4,954,298–5,050,746) | 4,986,810 (4,963,348–5,034,128) | +0.1% | 4,976,729 (4,936,520–4,986,991) | -0.1% | -0.2% |
| read-chunked-8k 65536 | 4,981,335 (4,955,728–5,009,325) | 5,000,040 (4,964,850–5,028,545) | +0.4% | 4,979,200 (4,947,062–5,030,587) | -0.0% | -0.4% |
| read-chunked-64k 16384 | 3,996,764 (3,965,530–4,030,928) | 4,025,999 (3,985,120–4,083,589) | +0.7% | 3,995,215 (3,981,816–4,101,809) | -0.0% | -0.8% |
| read-chunked-64k 65536 | 3,862,945 (3,825,729–3,920,219) | 3,897,438 (3,869,803–3,963,390) | +0.9% | 3,889,336 (3,871,042–3,905,276) | +0.7% | -0.2% |
| forward-length 0 | 5,451,413 (5,396,819–5,469,959) | 5,644,245 (5,585,148–5,685,089) | +3.5% apart | 5,388,265 (5,350,403–5,454,245) | -1.2% | -4.5% apart |
| forward-chunked 0 | 5,956,670 (5,946,015–6,003,596) | 6,071,735 (6,065,495–6,301,788) | +1.9% apart | 6,057,510 (6,028,519–6,197,329) | +1.7% apart | -0.2% |
| forward-chunked-8k 0 | 7,446,747 (7,424,099–7,467,428) | 7,134,453 (7,068,452–7,155,212) | -4.2% apart | 7,073,740 (7,057,233–7,112,124) | -5.0% apart | -0.9% |
| small-length-kept 1024 | 471.8 (465.3–480.7) | 479.1 (469.1–495.1) | +1.5% | 466.9 (463.5–472.3) | -1.1% | -2.6% |
| small-length-each 1024 | 512.0 (507.1–514.6) | 537.1 (527.8–555.8) | +4.9% apart | 519.5 (515.4–530.3) | +1.4% apart | -3.3% |
| small-chunked-kept 1024 | 586.1 (584.5–598.3) | 599.6 (592.9–610.6) | +2.3% | 594.1 (592.5–609.5) | +1.4% | -0.9% |
| small-chunked-each 1024 | 632.2 (628.0–644.5) | 655.6 (651.9–661.6) | +3.7% apart | 656.6 (647.6–660.7) | +3.9% apart | +0.2% |
| respond-owned 1024 | 447.2 (443.8–452.6) | 460.9 (454.1–465.8) | +3.1% apart | 445.1 (430.9–449.9) | -0.5% | -3.4% apart |
| respond-shared 1024 | 404.0 (400.4–431.6) | 419.7 (410.1–426.2) | +3.9% | 410.1 (406.8–416.3) | +1.5% | -2.3% |
| respond-static 1024 | 399.3 (398.1–423.0) | 416.2 (407.8–422.8) | +4.3% | 396.9 (395.6–408.8) | -0.6% | -4.7% |
| respond-owned 65536 | 2,762 (2,757–3,056) | 2,827 (2,805–2,840) | +2.4% | 2,956 (2,926–2,989) | +7.0% | +4.6% apart |
| respond-shared 65536 | 1,686 (1,658–1,855) | 1,766 (1,723–1,807) | +4.7% | 1,746 (1,728–1,821) | +3.6% | -1.1% |
| respond-static 65536 | 1,667 (1,608–1,714) | 1,726 (1,718–1,885) | +3.5% apart | 1,731 (1,720–1,759) | +3.9% apart | +0.3% |
| respond-owned 1048576 | 450,045 (448,887–452,262) | 449,755 (447,871–452,101) | -0.1% | 449,920 (448,703–456,681) | -0.0% | +0.0% |
| respond-shared 1048576 | 33,847 (33,116–34,014) | 33,160 (32,813–33,560) | -2.0% | 33,094 (32,862–34,905) | -2.2% | -0.2% |
| respond-static 1048576 | 32,739 (32,423–34,131) | 32,845 (32,298–33,143) | +0.3% | 32,921 (32,492–33,189) | +0.6% | +0.2% |
| respond-owned 16777216 | 8,628,626 (6,314,018–8,634,583) | 8,388,742 (6,771,221–8,637,547) | -2.8% | 8,608,690 (6,971,466–8,631,116) | -0.2% | +2.6% |
| respond-shared 16777216 | 829,071 (810,278–881,718) | 844,877 (797,924–882,336) | +1.9% | 828,225 (794,681–865,358) | -0.1% | -2.0% |
| respond-static 16777216 | 803,516 (793,573–822,764) | 834,527 (788,879–863,610) | +3.9% | 814,761 (789,951–852,295) | +1.4% | -2.4% |
| channel-64 64 | 182,613,755 (181,969,274–186,323,506) | 188,048,830 (186,239,483–192,295,938) | +3.0% | 188,527,086 (186,708,999–194,291,882) | +3.2% apart | +0.3% |
| channel-1024 1024 | 16,161,362 (16,075,458–16,432,523) | 16,286,840 (16,246,314–16,379,608) | +0.8% | 16,233,327 (16,138,287–16,495,475) | +0.4% | -0.3% |
| channel-4096 4096 | 8,352,477 (8,041,421–8,454,254) | 8,511,788 (8,299,611–8,561,010) | +1.9% | 7,133,413 (7,094,925–7,255,761) | -14.6% apart | -16.2% apart |
| channel-8192 8192 | 6,550,804 (6,196,427–6,614,943) | 6,402,062 (6,341,279–6,559,717) | -2.3% | 5,425,526 (5,134,500–5,584,510) | -17.2% apart | -15.3% apart |
| channel-16384 16384 | 4,576,355 (4,333,688–4,678,746) | 4,461,483 (4,458,360–4,556,904) | -2.5% | 4,596,649 (4,193,633–4,674,718) | +0.4% | +3.0% |

The pooled runs of each candidate against `main`'s heap runs:

| Case, pooled | main ns (heap) | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| read-length 16384 | 3,687,980 (3,614,807–3,712,600) | 3,748,948 (3,715,045–3,793,445) | +1.7% apart | 3,742,887 (3,696,690–3,824,981) | +1.5% | -0.2% |
| read-length 65536 | 3,590,840 (3,569,394–3,616,639) | 3,604,945 (3,591,865–3,661,740) | +0.4% | 3,588,655 (3,568,340–3,682,093) | -0.1% | -0.5% |
| read-chunked-8k 16384 | 4,982,621 (4,954,298–5,050,746) | 4,985,393 (4,967,485–5,076,740) | +0.1% | 4,924,220 (4,908,396–4,956,094) | -1.2% | -1.2% apart |
| read-chunked-8k 65536 | 4,981,335 (4,955,728–5,009,325) | 5,014,752 (4,961,997–5,114,561) | +0.7% | 4,899,336 (4,870,383–4,949,862) | -1.6% apart | -2.3% apart |
| read-chunked-64k 16384 | 3,996,764 (3,965,530–4,030,928) | 4,046,467 (4,029,393–4,140,117) | +1.2% | 4,019,850 (3,975,753–4,044,001) | +0.6% | -0.7% |
| read-chunked-64k 65536 | 3,862,945 (3,825,729–3,920,219) | 3,817,283 (3,796,885–3,891,359) | -1.2% | 3,779,139 (3,761,208–3,808,518) | -2.2% apart | -1.0% |
| channel-64 64 | 182,613,755 (181,969,274–186,323,506) | 189,485,436 (184,366,196–193,147,389) | +3.8% | 185,521,290 (185,210,713–188,341,614) | +1.6% | -2.1% |
| channel-1024 1024 | 16,161,362 (16,075,458–16,432,523) | 16,445,086 (16,284,572–16,627,021) | +1.8% | 15,975,115 (15,859,772–16,109,810) | -1.2% | -2.9% apart |
| channel-4096 4096 | 8,352,477 (8,041,421–8,454,254) | 8,453,230 (8,401,517–8,578,578) | +1.2% | 7,438,910 (7,350,732–7,683,999) | -10.9% apart | -12.0% apart |
| channel-8192 8192 | 6,550,804 (6,196,427–6,614,943) | 5,892,455 (5,780,645–6,031,624) | -10.0% apart | 4,962,070 (4,875,230–5,047,365) | -24.3% apart | -15.8% apart |
| channel-16384 16384 | 4,576,355 (4,333,688–4,678,746) | 4,172,105 (4,159,372–4,240,917) | -8.8% apart | 4,127,063 (4,097,181–4,153,299) | -9.8% apart | -1.1% apart |

The 64 KiB responses, each in a process of its own:

| Case | main ns | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| respond-owned 65536 | 2,649 (2,629–2,693) | 3,063 (2,952–3,128) | +15.6% apart | 2,698 (2,639–2,723) | +1.9% | -11.9% apart |
| respond-shared 65536 | 1,665 (1,637–1,705) | 1,754 (1,693–1,782) | +5.3% | 1,709 (1,677–1,762) | +2.6% | -2.6% |
| respond-static 65536 | 1,706 (1,619–1,736) | 1,706 (1,689–1,734) | +0.0% | 1,714 (1,675–1,738) | +0.5% | +0.5% |

Cycles and instructions per unit from one `perf stat` run of each case:

| Case | main cycles | buffer-frames | body-buffers | main instructions | buffer-frames | body-buffers |
|---|---|---|---|---|---|---|
| channel-16384 | 2.352e+07 | 2.335e+07 (-0.7%) | 2.214e+07 (-5.8%) | 1.313e+07 | 1.548e+07 (+17.9%) | 1.449e+07 (+10.3%) |
| channel-64 | 9.404e+08 | 9.121e+08 (-3.0%) | 9.162e+08 (-2.6%) | 1.598e+09 | 1.462e+09 (-8.5%) | 1.524e+09 (-4.6%) |
| forward-chunked-8k | 3.728e+07 | 3.573e+07 (-4.2%) | 3.547e+07 (-4.9%) | 2.638e+07 | 2.315e+07 (-12.3%) | 2.257e+07 (-14.4%) |
| forward-length | 2.723e+07 | 2.698e+07 (-0.9%) | 2.685e+07 (-1.4%) | 7.377e+06 | 7.781e+06 (+5.5%) | 8.311e+06 (+12.7%) |
| read-length | 1.601e+07 | 1.637e+07 (+2.3%) | 1.616e+07 (+1.0%) | 2.354e+06 | 2.42e+06 (+2.8%) | 2.385e+06 (+1.3%) |
| respond-owned_1024 | 2,179 | 2,303 (+5.7%) | 2,204 (+1.2%) | 4,642 | 4,661 (+0.4%) | 4,584 (-1.3%) |
| respond-owned_65536 | 1.318e+04 | 1.497e+04 (+13.6%) | 1.308e+04 (-0.7%) | 6,194 | 6,799 (+9.8%) | 6,237 (+0.7%) |
| respond-shared_65536 | 8,322 | 8,535 (+2.6%) | 8,491 (+2.0%) | 5,082 | 5,447 (+7.2%) | 5,198 (+2.3%) |
| respond-static_1024 | 2,024 | 2,083 (+2.9%) | 2,045 (+1.0%) | 4,283 | 4,279 (-0.1%) | 4,245 (-0.9%) |
| respond-static_65536 | 8,258 | 8,522 (+3.2%) | 8,385 (+1.5%) | 5,089 | 5,453 (+7.2%) | 5,167 (+1.5%) |
| small-chunked-kept | 2,953 | 2,958 (+0.2%) | 3,030 (+2.6%) | 5,193 | 5,291 (+1.9%) | 5,358 (+3.2%) |
| small-length-kept | 2,339 | 2,421 (+3.5%) | 2,368 (+1.2%) | 4,110 | 4,143 (+0.8%) | 4,110 (-0.0%) |

- **Owned 64 KiB responses** cost 7.0% more than `main` after the cases before them, overlapping, `main`'s own runs spreading from 2,757 to 3,056 ns, and 1.9% more in a process of their own, overlapping, where they cost 11.9% less than `buffer-frames`, apart. Static and shared ones alone cost 0.5% and 2.6% more than `main`, overlapping.
- **Pooled 64-byte channel writes** cost 1.6% more than `main`, overlapping, from 4.1% apart, and 2.1% less than `buffer-frames`; with heap storage they cost 3.2% more, apart, with 4.6% fewer instructions and 2.6% fewer cycles than `main` counted by `perf stat`.
- **Small requests with a buffer each** cost 1.4% and 3.9% more than `main`, apart; the others, and 1 KiB responses, −1.1% to +1.5%, overlapping. 4–8 KiB channel writes keep their margin, below.

## Results: each case in a fresh process against one process, hana, 2026-12-15

The user decided on 2026-12-15 that the bodies benchmark runs each case in a process of its own, after the [placement round](profiles-body-buffers-20261215.md#the-placement-and-pool-round) showed that the cases run before a case decide where its data lands. The benchmark now starts a process for each selected case, by its name and size, such as `respond-owned/65536`, and `BODIES_SAME_PROCESS` keeps the earlier single process; a process started for one case prepares no other case's data. `main` and `buffer-frames` measured with the same harness change, [`fresh-process.patch`](results/hana-fresh-process-20261215/scripts/fresh-process.patch), applied to their benchmarks. Both ways once, five runs alternating the two modes and the three builds, by the usual method on hana: `body-buffers` at `4d6dccac` on base-buffer at `882bc7d`. Results: [`results/hana-fresh-process-20261215`](results/hana-fresh-process-20261215); a first attempt, in which `main`'s benchmark had not been rebuilt with the change, was discarded.

Every case in one process:

| Case | main ns | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| read-length 16384 | 3,630,432 (3,518,194–3,752,287) | 3,724,419 (3,547,934–3,789,996) | +2.6% | 3,721,577 (3,579,372–3,780,624) | +2.5% | -0.1% |
| read-length 65536 | 3,570,417 (3,402,866–3,883,111) | 3,633,923 (3,437,790–3,712,676) | +1.8% | 3,638,761 (3,493,834–3,743,010) | +1.9% | +0.1% |
| read-chunked-8k 16384 | 5,071,148 (4,962,598–5,156,360) | 5,117,883 (5,025,358–5,374,904) | +0.9% | 5,039,215 (4,955,225–5,211,886) | -0.6% | -1.5% |
| read-chunked-8k 65536 | 5,045,929 (4,962,663–5,333,337) | 5,122,544 (5,009,183–5,296,231) | +1.5% | 5,098,485 (4,944,932–5,220,496) | +1.0% | -0.5% |
| read-chunked-64k 16384 | 4,092,342 (3,977,026–4,207,729) | 4,139,198 (4,015,666–4,295,791) | +1.1% | 4,065,591 (3,950,382–4,187,194) | -0.7% | -1.8% |
| read-chunked-64k 65536 | 4,018,595 (3,831,970–4,116,841) | 4,088,634 (3,955,303–4,179,245) | +1.7% | 3,979,246 (3,919,743–4,161,499) | -1.0% | -2.7% |
| forward-length 0 | 5,536,416 (5,352,196–5,682,961) | 5,733,063 (5,492,787–5,817,796) | +3.6% | 5,286,114 (5,203,764–5,525,557) | -4.5% | -7.8% |
| forward-chunked 0 | 6,018,166 (5,904,871–6,346,634) | 6,168,712 (6,150,154–6,483,451) | +2.5% | 6,165,656 (6,064,229–6,254,109) | +2.5% | -0.0% |
| forward-chunked-8k 0 | 7,554,566 (7,417,548–7,813,837) | 7,267,924 (7,201,745–7,514,816) | -3.8% | 7,181,566 (7,093,280–7,353,901) | -4.9% apart | -1.2% |
| small-length-kept 1024 | 474.3 (467.8–498.8) | 476.0 (465.6–499.3) | +0.4% | 473.1 (465.8–485.6) | -0.3% | -0.6% |
| small-length-each 1024 | 512.6 (505.4–538.7) | 536.9 (529.6–561.6) | +4.7% | 525.0 (514.9–558.1) | +2.4% | -2.2% |
| small-chunked-kept 1024 | 588.6 (582.5–626.6) | 605.5 (588.6–639.6) | +2.9% | 599.3 (588.2–627.3) | +1.8% | -1.0% |
| small-chunked-each 1024 | 637.2 (628.5–672.6) | 662.9 (658.9–699.5) | +4.0% | 658.2 (643.5–669.1) | +3.3% | -0.7% |
| respond-owned 1024 | 456.2 (446.1–480.3) | 465.8 (456.3–468.5) | +2.1% | 443.1 (432.1–464.4) | -2.9% | -4.9% |
| respond-shared 1024 | 419.6 (415.1–436.9) | 415.3 (414.3–428.1) | -1.0% | 415.1 (402.8–429.9) | -1.1% | -0.1% |
| respond-static 1024 | 410.4 (398.9–425.2) | 412.4 (404.1–422.5) | +0.5% | 399.8 (396.2–418.1) | -2.6% | -3.1% |
| respond-owned 65536 | 2,860 (2,773–2,946) | 2,869 (2,769–3,188) | +0.3% | 3,012 (2,937–3,026) | +5.3% | +5.0% |
| respond-shared 65536 | 1,781 (1,752–2,003) | 1,832 (1,732–1,860) | +2.8% | 1,851 (1,743–1,939) | +3.9% | +1.1% |
| respond-static 65536 | 1,725 (1,665–2,005) | 1,777 (1,711–1,826) | +3.0% | 1,832 (1,760–1,873) | +6.2% | +3.1% |
| respond-owned 1048576 | 458,725 (446,797–472,486) | 450,007 (447,552–454,484) | -1.9% | 450,946 (448,908–458,760) | -1.7% | +0.2% |
| respond-shared 1048576 | 33,191 (33,035–35,153) | 33,416 (32,457–33,657) | +0.7% | 33,011 (32,466–34,937) | -0.5% | -1.2% |
| respond-static 1048576 | 33,634 (31,856–34,792) | 33,183 (32,830–34,372) | -1.3% | 33,661 (32,824–34,775) | +0.1% | +1.4% |
| respond-owned 16777216 | 3,210,289 (3,119,066–3,255,602) | 3,111,516 (3,097,525–3,197,558) | -3.1% | 3,113,164 (3,104,031–3,251,917) | -3.0% | +0.1% |
| respond-shared 16777216 | 837,755 (795,910–854,480) | 809,076 (798,932–840,340) | -3.4% | 814,082 (795,328–845,406) | -2.8% | +0.6% |
| respond-static 16777216 | 836,440 (803,223–855,380) | 796,500 (791,927–826,102) | -4.8% | 808,817 (797,357–861,770) | -3.3% | +1.5% |
| channel-64 64 | 189,478,866 (181,656,884–194,171,878) | 188,732,428 (187,277,697–194,796,474) | -0.4% | 187,211,268 (186,259,906–191,928,281) | -1.2% | -0.8% |
| channel-1024 1024 | 16,575,071 (16,339,001–17,811,659) | 16,396,056 (16,166,862–17,470,455) | -1.1% | 15,998,367 (15,858,585–16,368,319) | -3.5% | -2.4% |
| channel-4096 4096 | 8,645,208 (8,235,868–8,779,265) | 8,508,922 (8,296,992–8,587,100) | -1.6% | 7,465,478 (7,253,606–7,604,407) | -13.6% apart | -12.3% apart |
| channel-8192 8192 | 6,714,562 (6,394,661–7,067,878) | 6,509,011 (6,362,727–6,826,040) | -3.1% | 5,574,080 (5,381,214–5,725,515) | -17.0% apart | -14.4% apart |
| channel-16384 16384 | 4,482,481 (4,405,423–4,777,185) | 4,599,154 (4,497,363–4,847,603) | +2.6% | 4,642,409 (4,461,448–4,785,628) | +3.6% | +0.9% |

| Case, pooled | main ns (heap) | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| read-length 16384 | 3,630,432 (3,518,194–3,752,287) | 3,658,353 (3,613,084–3,789,314) | +0.8% | 3,642,857 (3,568,506–3,748,605) | +0.3% | -0.4% |
| read-length 65536 | 3,570,417 (3,402,866–3,883,111) | 3,550,428 (3,488,776–3,747,723) | -0.6% | 3,599,665 (3,553,767–3,784,110) | +0.8% | +1.4% |
| read-chunked-8k 16384 | 5,071,148 (4,962,598–5,156,360) | 5,014,657 (4,954,419–5,068,606) | -1.1% | 5,020,084 (4,958,098–5,219,739) | -1.0% | +0.1% |
| read-chunked-8k 65536 | 5,045,929 (4,962,663–5,333,337) | 4,945,288 (4,899,335–5,144,700) | -2.0% | 4,983,565 (4,862,742–5,221,483) | -1.2% | +0.8% |
| read-chunked-64k 16384 | 4,092,342 (3,977,026–4,207,729) | 4,072,742 (4,046,726–4,133,390) | -0.5% | 4,061,794 (4,041,812–4,271,085) | -0.7% | -0.3% |
| read-chunked-64k 65536 | 4,018,595 (3,831,970–4,116,841) | 3,950,404 (3,820,892–3,999,599) | -1.7% | 3,885,334 (3,865,498–4,013,124) | -3.3% | -1.6% |
| channel-64 64 | 189,478,866 (181,656,884–194,171,878) | 186,431,815 (184,258,440–197,447,871) | -1.6% | 189,272,303 (184,086,664–202,996,245) | -0.1% | +1.5% |
| channel-1024 1024 | 16,575,071 (16,339,001–17,811,659) | 16,681,626 (16,560,054–17,237,083) | +0.6% | 16,671,061 (15,907,323–17,255,019) | +0.6% | -0.1% |
| channel-4096 4096 | 8,645,208 (8,235,868–8,779,265) | 8,878,367 (8,779,206–9,023,561) | +2.7% | 7,463,309 (7,363,444–7,791,398) | -13.7% apart | -15.9% apart |
| channel-8192 8192 | 6,714,562 (6,394,661–7,067,878) | 5,770,057 (5,648,006–6,066,473) | -14.1% apart | 5,135,296 (4,989,723–5,296,146) | -23.5% apart | -11.0% apart |
| channel-16384 16384 | 4,482,481 (4,405,423–4,777,185) | 4,173,797 (4,105,739–4,380,692) | -6.9% apart | 4,220,047 (4,108,940–4,444,831) | -5.9% | +1.1% |

Each case in a fresh process:

| Case | main ns | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| read-length 16384 | 3,639,663 (3,582,510–3,730,739) | 3,641,368 (3,629,006–3,729,723) | +0.0% | 3,675,948 (3,581,117–3,747,689) | +1.0% | +0.9% |
| read-length 65536 | 3,549,754 (3,461,304–3,612,861) | 3,595,989 (3,525,223–3,689,884) | +1.3% | 3,578,213 (3,553,450–3,739,611) | +0.8% | -0.5% |
| read-chunked-8k 16384 | 5,130,860 (4,973,962–5,263,737) | 5,221,873 (4,977,301–5,420,367) | +1.8% | 5,177,827 (4,975,423–5,355,512) | +0.9% | -0.8% |
| read-chunked-8k 65536 | 5,088,382 (4,968,591–5,177,094) | 5,016,307 (4,964,029–5,280,636) | -1.4% | 5,154,904 (4,951,618–5,199,035) | +1.3% | +2.8% |
| read-chunked-64k 16384 | 4,103,132 (3,986,408–4,248,844) | 4,073,802 (4,038,774–4,264,253) | -0.7% | 4,157,967 (3,975,008–4,288,528) | +1.3% | +2.1% |
| read-chunked-64k 65536 | 3,968,444 (3,940,048–4,374,463) | 4,018,454 (3,911,070–4,200,218) | +1.3% | 4,175,385 (4,082,984–4,203,106) | +5.2% | +3.9% |
| forward-length 0 | 5,477,057 (5,376,648–5,802,727) | 5,401,050 (5,246,205–5,810,918) | -1.4% | 5,794,024 (5,640,555–5,827,908) | +5.8% | +7.3% |
| forward-chunked 0 | 6,191,180 (5,973,023–6,301,121) | 6,223,315 (6,096,837–6,746,028) | +0.5% | 6,220,906 (6,113,226–6,511,339) | +0.5% | -0.0% |
| forward-chunked-8k 0 | 7,762,620 (7,534,579–7,943,232) | 7,373,497 (7,134,240–7,711,788) | -5.0% | 7,335,470 (7,172,868–7,597,756) | -5.5% | -0.5% |
| small-length-kept 1024 | 494.4 (469.6–522.5) | 484.8 (465.0–490.5) | -2.0% | 495.2 (472.9–501.9) | +0.1% | +2.1% |
| small-length-each 1024 | 534.5 (507.2–546.1) | 534.0 (528.7–581.3) | -0.1% | 543.0 (519.7–548.4) | +1.6% | +1.7% |
| small-chunked-kept 1024 | 592.9 (589.5–627.1) | 605.1 (595.3–622.2) | +2.1% | 612.1 (594.2–632.8) | +3.2% | +1.2% |
| small-chunked-each 1024 | 654.4 (640.6–698.6) | 674.4 (654.3–723.5) | +3.1% | 676.3 (642.8–694.8) | +3.3% | +0.3% |
| respond-owned 1024 | 452.4 (439.7–462.6) | 471.0 (455.8–485.9) | +4.1% | 454.5 (442.2–462.4) | +0.4% | -3.5% |
| respond-shared 1024 | 412.2 (403.2–426.8) | 429.0 (420.0–441.2) | +4.1% | 421.8 (402.0–435.6) | +2.3% | -1.7% |
| respond-static 1024 | 407.4 (397.5–446.0) | 426.2 (407.8–440.6) | +4.6% | 421.2 (400.9–450.9) | +3.4% | -1.2% |
| respond-owned 65536 | 2,868 (2,779–2,969) | 2,965 (2,831–3,098) | +3.4% | 3,090 (2,965–3,156) | +7.7% | +4.2% |
| respond-shared 65536 | 1,906 (1,880–2,002) | 2,004 (1,940–2,070) | +5.1% | 1,975 (1,917–2,008) | +3.6% | -1.5% |
| respond-static 65536 | 1,950 (1,838–2,142) | 1,983 (1,908–2,020) | +1.7% | 1,963 (1,897–2,004) | +0.7% | -1.0% |
| respond-owned 1048576 | 459,870 (448,099–465,091) | 456,018 (449,056–468,392) | -0.8% | 456,510 (449,608–470,570) | -0.7% | +0.1% |
| respond-shared 1048576 | 33,403 (32,495–34,435) | 33,931 (32,674–34,167) | +1.6% | 34,085 (32,885–34,730) | +2.0% | +0.5% |
| respond-static 1048576 | 33,869 (32,616–35,900) | 33,704 (32,679–35,097) | -0.5% | 33,787 (32,712–34,404) | -0.2% | +0.2% |
| respond-owned 16777216 | 3,213,166 (3,108,665–3,350,473) | 3,170,670 (3,100,332–3,492,618) | -1.3% | 3,234,000 (3,100,927–3,236,433) | +0.6% | +2.0% |
| respond-shared 16777216 | 841,464 (812,797–862,725) | 860,096 (801,078–893,777) | +2.2% | 838,556 (797,097–851,798) | -0.3% | -2.5% |
| respond-static 16777216 | 848,003 (793,788–913,077) | 854,362 (802,308–876,577) | +0.7% | 831,047 (801,938–845,480) | -2.0% | -2.7% |
| channel-64 64 | 190,611,227 (184,343,698–196,230,470) | 195,851,721 (186,279,802–202,020,271) | +2.7% | 190,692,495 (185,303,224–194,017,234) | +0.0% | -2.6% |
| channel-1024 1024 | 16,746,151 (16,239,269–17,750,580) | 16,871,904 (16,323,766–16,889,857) | +0.8% | 16,220,460 (16,189,434–16,844,463) | -3.1% | -3.9% |
| channel-4096 4096 | 8,414,371 (8,204,005–8,864,830) | 8,642,365 (8,334,414–8,918,259) | +2.7% | 7,797,468 (7,367,313–7,868,188) | -7.3% apart | -9.8% apart |
| channel-8192 8192 | 6,655,822 (6,396,721–6,813,150) | 6,758,977 (6,608,470–6,873,203) | +1.5% | 5,638,084 (5,488,734–5,916,595) | -15.3% apart | -16.6% apart |
| channel-16384 16384 | 4,775,708 (4,621,604–5,065,402) | 4,572,810 (4,345,909–4,785,428) | -4.2% | 4,327,000 (4,211,931–4,428,530) | -9.4% apart | -5.4% |

| Case, pooled | main ns (heap) | buffer-frames ns | vs main | body-buffers ns | vs main | vs buffer-frames |
|---|---|---|---|---|---|---|
| read-length 16384 | 3,639,663 (3,582,510–3,730,739) | 3,686,932 (3,607,093–3,837,880) | +1.3% | 3,626,060 (3,603,773–3,741,223) | -0.4% | -1.7% |
| read-length 65536 | 3,549,754 (3,461,304–3,612,861) | 3,661,754 (3,526,504–3,675,908) | +3.2% | 3,526,213 (3,451,990–3,627,715) | -0.7% | -3.7% |
| read-chunked-8k 16384 | 5,130,860 (4,973,962–5,263,737) | 5,222,880 (4,939,022–5,295,086) | +1.8% | 5,008,026 (4,957,860–5,177,986) | -2.4% | -4.1% |
| read-chunked-8k 65536 | 5,088,382 (4,968,591–5,177,094) | 5,136,534 (5,053,537–5,299,042) | +0.9% | 5,009,389 (4,933,401–5,239,135) | -1.6% | -2.5% |
| read-chunked-64k 16384 | 4,103,132 (3,986,408–4,248,844) | 4,119,838 (4,058,063–4,268,607) | +0.4% | 4,027,919 (3,969,552–4,357,937) | -1.8% | -2.2% |
| read-chunked-64k 65536 | 3,968,444 (3,940,048–4,374,463) | 3,896,720 (3,808,100–4,047,799) | -1.8% | 3,852,846 (3,784,463–4,085,758) | -2.9% | -1.1% |
| channel-64 64 | 190,611,227 (184,343,698–196,230,470) | 190,676,046 (187,512,038–200,665,681) | +0.0% | 186,824,493 (184,810,417–191,622,377) | -2.0% | -2.0% |
| channel-1024 1024 | 16,746,151 (16,239,269–17,750,580) | 17,021,263 (16,498,335–17,284,844) | +1.6% | 16,271,449 (15,978,152–16,769,200) | -2.8% | -4.4% |
| channel-4096 4096 | 8,414,371 (8,204,005–8,864,830) | 8,439,786 (8,395,903–8,733,974) | +0.3% | 7,438,759 (7,304,116–7,564,046) | -11.6% apart | -11.9% apart |
| channel-8192 8192 | 6,655,822 (6,396,721–6,813,150) | 5,972,943 (5,854,993–6,188,345) | -10.3% apart | 5,113,565 (5,084,286–5,406,938) | -23.2% apart | -14.4% apart |
| channel-16384 16384 | 4,775,708 (4,621,604–5,065,402) | 4,221,354 (4,138,257–4,274,637) | -11.6% apart | 4,192,038 (4,111,306–4,287,368) | -12.2% apart | -0.7% |

- **Apart.** In one process, `body-buffers` is apart from `main` only for forwarding 8 KiB chunks, 4.9% less, and 4–8 KiB channel writes, 13.6–17.0% less. In fresh processes only its channel writes are apart: 4, 8 and 16 KiB pieces, 7.3–15.3% less. Against `buffer-frames`, only the channel writes are apart either way.
- **What changes.** No case's work changes, but where its data lands does: 1 KiB responses move from −1.1% to −2.9% in one process to +0.4% to +3.4% in fresh ones; 64 KiB static responses from +6.2% to +0.7%; forwarding a `Content-Length` body from −4.5% to +5.8%, overlapping. A fresh process measures a case as an application starting fresh would, independent of which cases ran before or are selected, which a one-process run cannot.
