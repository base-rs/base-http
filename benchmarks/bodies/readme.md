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

