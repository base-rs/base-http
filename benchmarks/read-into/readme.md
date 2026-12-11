# Reading into a buffer: prototype measurements

These measure a prototype of [body frames](../../design/body-frames.md) before it is decided: `IncomingBody::read_into`, an inherent method on HTTP/1's request body that copies buffered input or reads the transport directly into the caller's buffer, and the WebSocket decoder's `spare` and `filled`, through which it lends its own storage and leaves a message in one frame unread until it is whole.

- **`http1`** reads a 64 MiB request body by chunks, as `read` does today, and into buffers of 4 KiB, 64 KiB and 1 MiB, with `Content-Length` and with 64 KiB chunks of chunked framing.
- **`websocket`** decodes 32 MiB of masked messages carried as an HTTP/1 request body, through the real body read, by pushing each chunk into the decoder and by reading into the storage it lends, against fastwebsockets reading the same frames.
- **`respond`** writes a response body the application holds in memory, of 1 KiB to 16 MiB, as HTTP/1's writer does today, batching data under 16 KiB and writing larger data from where it is, which is also what a body writing itself would cost, against reading it into the writer's 16 KiB buffer first.
- **`forward`** copies a 64 MiB request body into an output that copies what it is given, as a `write` system call would, by chunks and through one 64 KiB buffer, as a proxy forwards a body.

Every input comes from memory, at most 256 KiB per read, as a socket's receive buffer would hold, so every implementation pays a system call's copy for each byte.

The prototype's source, which used interfaces the implementation replaced, was kept on a local branch and is not part of the repository; these results are kept as the record the [design](../../design/body-frames.md) cites. The implementation is measured with [the bodies benchmark](../bodies/readme.md).

## Results: hana, 2026-12-09

On hana's Intel Xeon E3-1240 v6, pinned to CPU 3, holding the host's benchmark lock, three runs; medians, with the range in brackets. The JSON lines are in [`results/hana-20261209`](results/hana-20261209).

| HTTP/1 request body | By chunks | Into 4 KiB | Into 64 KiB | Into 1 MiB |
| --- | --- | --- | --- | --- |
| `Content-Length` | 11.2 GiB/s \[11.1–11.5] | 14.4 GiB/s \[14.2–14.7] | 16.9 GiB/s \[16.6–17.4] | 14.8 GiB/s \[14.6–14.8] |
| Chunked | 11.9 GiB/s \[11.9–11.9] | 12.3 GiB/s \[12.0–12.4] | 15.3 GiB/s \[15.1–15.5] | 14.9 GiB/s \[14.7–15.4] |

| WebSocket message over HTTP/1 | Base, by chunks | Base, lent storage | fastwebsockets |
| --- | --- | --- | --- |
| 64 B | 32.5 ns \[32.2–33.3] | 30.9 ns \[30.7–31.6] | 69.8 ns \[69.4–71.0] |
| 4 KiB | 457 ns \[448–467] | 352 ns \[350–355] | 384 ns \[379–405] |
| 64 KiB | 7.66 µs \[7.65–7.77] | 4.89 µs \[4.82–4.92] | 4.86 µs \[4.69–5.14] |
| 1 MiB | 137 µs \[136–138] | 107 µs \[106–109] | 104 µs \[101–107] |

| Writing a response body held in memory | From where it is | Read into the writer's buffer first |
| --- | --- | --- |
| 1 KiB | 26.9 ns \[26.8–27.4] | 31.3 ns \[31.2–31.3], +16% |
| 64 KiB | 1.30 µs \[1.29–1.32] | 2.69 µs \[2.66–2.70], +107% |
| 1 MiB | 33.0 µs \[32.4–33.2] | 49.1 µs \[48.6–49.1], +49% |
| 16 MiB | 865 µs \[854–907] | 1,120 µs \[1,112–1,138], +29% |

| Forwarding a request body | By chunks | Through a 64 KiB buffer |
| --- | --- | --- |
| 64 MiB | 9.86 GiB/s \[9.68–9.91] | 11.71 GiB/s \[11.39–11.84] |

- **HTTP/1 bodies** read 28–52% faster into a 64 KiB buffer than by chunks: each read by chunks copies what it takes into a new allocation, which reading into the caller's buffer avoids, and once the connection's buffer is empty the transport reads into the caller's buffer directly. A 1 MiB buffer is slower than 64 KiB, as reads are still at most 256 KiB and a larger buffer leaves the cache; 4 KiB pays more calls per byte, which chunked framing's per-chunk parsing makes worse.
- **WebSocket messages** of 4 KiB and more decode 23–36% faster through lent storage than by chunks, which closes the gap to fastwebsockets: by chunks Base took 58% longer at 64 KiB and 32% longer at 1 MiB; through lent storage it is within 3%, and 8% faster at 4 KiB. Messages of 64 bytes, already 2.1–2.3 times as fast as fastwebsockets, gain 5%.
- **Forwarding** a body through one buffer is 19% faster than by chunks, which is what a proxy's forwarding through a writer's lent buffer would gain, before the writer's own copies.
- **Writing a body held in memory** by reading it into the writer's buffer first costs 16–107% more than writing it from where it is, measured with one buffer reused for every response, which stays in the cache; the frame results below give each response its own buffer. The output here copies into memory in place of a system call, so the share of a real write is smaller.

## Results: frames, hana, 2026-12-09

A second prototype added a caller-owned `Frame`, which a body fills, and `IncomingBody::read_frame`, which reads the transport into it, and measured it beside the buffer reads above, with frames and buffers also of 16 KiB, the size today's chunks are read at, so that read size does not differ. `respond` gives every response its own buffer, made before timing and dropped after writing, as an application's body would be, in all three ways; the earlier `respond` reused one buffer, which stayed in the cache for the direct and pulled cases. The JSON lines are in [`results/hana-20261209-frame`](results/hana-20261209-frame); three runs, medians.

| HTTP/1 request body | By chunks, 16 KiB | Into 16 KiB | Frame, 16 KiB | Into 64 KiB | Frame, 64 KiB |
| --- | --- | --- | --- | --- | --- |
| `Content-Length` | 12.1 GiB/s | 16.6 GiB/s | 16.4 GiB/s | 17.4 GiB/s | 17.2 GiB/s |
| Chunked | 12.3 GiB/s | 15.4 GiB/s | 15.4 GiB/s | 15.6 GiB/s | 15.6 GiB/s |

| Forwarding a 64 MiB request body | By chunks | Into a 64 KiB buffer | Through a 64 KiB frame |
| --- | --- | --- | --- |
|  | 9.11 GiB/s | 11.89 GiB/s | 11.84 GiB/s |

| Response body the application built | Written from where it is | Given to the writer's frame | Read into the writer's buffer |
| --- | --- | --- | --- |
| 1 KiB | 118 ns | 130 ns, +10% | 122 ns, +3% |
| 64 KiB | 3.85 µs | 3.82 µs, −1% | 4.92 µs, +28% |
| 1 MiB | 63.8 µs | 64.2 µs, +1% | 74.3 µs, +16% |
| 16 MiB | 1,035 µs | 1,091 µs, +5% | 1,295 µs, +25% |

- **Reading into a frame costs what reading into a buffer does.** At equal read sizes, 16 KiB, both read HTTP/1 bodies 25–38% faster than chunks, which is the copy and allocation per read alone.
- **Forwarding** through a frame is 30% faster than by chunks.
- **A body giving its data to the writer's frame** is written as cheaply as data written from where it is, from 64 KiB up, where reading it into the writer's buffer costs 16–28% more. At 1 KiB, giving costs 10% more; every case drops its buffer, so replacing the frame's storage is not the difference, and the prototype did not isolate what is.

## Results: frame storage, hana, 2026-12-09

A third prototype gave the frame the storage the design decided: its own buffer, with a read size, 16 KiB by default, and room in front of its data, followed by at most one segment a body gave it, owned, shared or static, taken without a copy from 16 KiB up and copied below; and a frame borrowing its caller's slice. `respond` now writes a response head and then the body, as HTTP/1's writer does today, batching under 16 KiB and writing larger data from where it is, and through a writer's frame that is also its batch buffer, for a body the application built and gives up, a cached `BufferedBody<Arc<[u8]>>`, a static `BufferedBody<&'static [u8]>`, and a rewindable `BufferedBody<Vec<u8>>`, which copies small data into the frame and gives large data as a clone, as its reads clone it today. The JSON lines are in [`results/hana-20261209-storage`](results/hana-20261209-storage); three runs, medians.

| Response, head and body | Size | Today | Through the writer's frame |
| --- | --- | --- | --- |
| Built and given up | 1 KiB | 148 ns | 157 ns, +6% |
|  | 64 KiB | 3.70 µs | 3.76 µs, +1% |
|  | 1 MiB | 63.5 µs | 63.4 µs, 0% |
|  | 16 MiB | 1,400 µs | 1,419 µs, +1% |
| Cached, shared | 1 KiB | 52.5 ns | 64.3 ns, +22% |
|  | 64 KiB | 1.48 µs | 1.50 µs, +2% |
|  | 1 MiB | 32.9 µs | 33.1 µs, +1% |
|  | 16 MiB | 915 µs | 906 µs, −1% |
| Static | 1 KiB | 38.7 ns | 48.0 ns, +24% |
|  | 64 KiB | 1.49 µs | 1.51 µs, +2% |
|  | 1 MiB | 32.7 µs | 32.8 µs, 0% |
|  | 16 MiB | 912 µs | 919 µs, +1% |
| Rewindable, owned | 1 KiB | 194 ns | 168 ns, −13% |
|  | 64 KiB | 5.72 µs | 5.60 µs, −2% |
|  | 1 MiB | 103 µs | 104 µs, +1% |
|  | 16 MiB | 4,502 µs | 4,478 µs, −1% |

| Reading | By chunks | Through a frame | Other |
| --- | --- | --- | --- |
| 1,024 requests of 1 KiB on a connection, per request | 368 ns | 396 ns reused, +8%; 666 ns created for each, +81% |  |
| A 64 MiB body as a `ReadableStream`, into a 16 KiB slice | 9.66 GiB/s | 15.5 GiB/s borrowing the slice | 16.1 GiB/s with `read_into` |
| A cached body of 64 KiB shared chunks, as a stream | 12.1 GiB/s | 17.7 GiB/s borrowing the slice |  |
| A 64 MiB body, consumer keeping some of each 16 KiB read |  | 16.1 GiB/s keeping none; 14.8 keeping 4 KiB, −8%; 12.8 keeping 12 KiB, −21% |  |
| A 64 MiB body, after a 16 MiB body was given to the frame |  | 16.1 GiB/s, as a fresh frame's 16.2 |  |

The reads and forwarding repeated with this frame: `Content-Length` bodies 16.2 GiB/s at 16 and 64 KiB read sizes, against 11.9 by chunks; chunked 15.2 and 15.6, against 12.3; forwarding 11.7 GiB/s, against 9.1.

- **Shared, static and rewindable bodies** are written as cheaply as today from 64 KiB up, within 2%: the frame takes them by their handle and the writer sends them from where they are. Rewindable owned bodies are 13% cheaper at 1 KiB, copied once into the frame where today's reads clone them first.
- **Small cached and static responses** cost 9–12 ns more each through the frame, 22–24% of this model, which copies into memory in place of a system call that costs a microsecond or more, so well under 1% of a real response. The frame's bookkeeping, not a copy, is the difference: both copy the body into the batch once.
- **A frame created for each request** costs 300 ns more than reading by chunks, zero-filling its 16 KiB own buffer for a 1 KiB body, so owners keep frames, a connection's writer or a consumer's loop, rather than creating them per body.
- **Small requests into a reused frame** take 8% longer than by chunks, about 28 ns per request, although they allocate nothing: profiles put the difference in the prototype's `read_into` path, not in the frame, which the implementation is to find and the hello benchmark to check.
- **A body read as a stream** through a frame borrowing the caller's slice reads the transport straight into the slice, 61% faster than copying chunks into it and within 4% of a dedicated `read_into`; cached shared chunks are copied once into the slice, 47% faster than through owned chunks.
- **A consumer keeping data** pays for moving it to the front before each read, 8% when keeping a quarter of the read size and 21% when keeping three quarters, so a parser expecting long tokens chooses a larger read size.
- **A frame given a large body** returns to its own buffer, so a later transport read keeps the read size.

## Results: segment representations and the review's fixes, hana, 2026-12-10

Superseded by the [results at `b8595f5`](#results-one-build-b8595f5-hana-2026-12-10), which repeat every group on one committed build.

A fourth prototype made the changes decided after the fourth review: writers send a given segment before adding to it; the own buffer returns to its read size once it empties after growing past twice that; slots for a chunk's size line after the head; `is_full`; `spare_up_to`, which HTTP/1 bodies call with their remaining length; thresholds per owner; a rewindable `BufferedBody` sharing its vectors through an `Arc`; and `IncomingBody::try_read_frame`, a synchronous read of buffered input. It holds the given segment in two ways, built separately: as kinds of an enum, matched at each access, and, with the `frame-cached` feature, as `Bytes` holds one, its bytes' address and length kept beside the owner, which takes `unsafe` code in `base-http`. The stream baseline for shared chunks now copies from where each chunk is. `pieces` writes responses of 64 pieces each, batched, and `chunked` a chunked response of one static body, today with its size line from `format!`. The JSON lines are in [`results/hana-20261210-representations`](results/hana-20261210-representations), prefixed `enum-` and `cached-`; three runs, medians. `respond`, `small`, `stream`, `pieces` and `chunked` are from a second set of runs after the batching path was inlined, the other groups from the first; `perf-` files hold instruction counts.

| 1,024 requests of 1 KiB on a connection, per request | Enum | Cached | Instructions, enum and cached |
| --- | --- | --- | --- |
| By chunks | 377 ns | 386 ns | 3,499 and 3,511 |
| Reused frame, `read` | 402 ns, +7% | 410 ns, +6% | 3,684 and 3,648 |
| Reused frame, `try_read` first | 372 ns, −1% | 375 ns, −3% | 3,495 and 3,459 |
| Frame per request, `read` | 427 ns, +13% | 434 ns, +13% | 3,926 and 3,862 |
| Frame per request, `try_read` first | 403 ns, +7% | 411 ns, +6% | 3,816 and 3,743 |

| Response, head and body, per response | Today | Enum | Cached |
| --- | --- | --- | --- |
| 64 pieces of 64 B | 660 ns | 813 ns, +23% | 651 ns, +3% |
| 64 pieces of 256 B | 1,269 ns | 1,305 ns, +3% | 1,184 ns, −7% |
| 64 pieces of 1 KiB | 2,901 ns | 3,020 ns, +4% | 2,955 ns, +1% |
| Built and given up, 1 KiB | 141 ns | 167 ns, +18% | 164 ns, +12% |
| Cached, shared, 1 KiB | 53.0 ns | 67.2 ns, +27% | 65.2 ns, +24% |
| Static, 1 KiB | 37.6 ns | 51.9 ns, +38% | 49.5 ns, +31% |
| Rewindable, owned, 1 KiB | 182 ns | 196 ns, +7% | 192 ns, +4% |
| Rewindable, owned, 64 KiB | 5.34 µs | 3.97 µs, −26% | 3.96 µs, −26% |
| Rewindable, owned, 1 MiB | 108 µs | 64.5 µs, −40% | 63.5 µs, −40% |
| Rewindable, owned, 16 MiB | 4,229 µs | 1,338 µs, −68% | 1,263 µs, −70% |
| Chunked, static, 1 KiB | 86.9 ns | 80.5 ns, −7% | 75.7 ns, −13% |
| Chunked, static, 64 KiB | 1.28 µs | 1.29 µs, +1% | 1.31 µs, 0% |

Percentages compare with today's case in the same build. Built, shared and static bodies from 64 KiB to 16 MiB cost what they cost today, within 3%, in both representations.

| Reading, 64 MiB | By chunks | Through a frame | Other |
| --- | --- | --- | --- |
| As a `ReadableStream` into a 16 KiB slice | 6.33 ms | 3.95 ms, −38%, borrowing the slice | 3.79 ms with `read_into` |
| A cached body of shared 64 KiB chunks, as a stream | 3.33 ms | 3.46 ms, +4% |  |
| `Content-Length`, 16 KiB reads | 5.09 ms | 3.81 ms, −25% | 3.75 ms into a buffer |
| Chunked, 16 KiB reads | 5.23 ms | 4.13 ms, −21% | 4.09 ms into a buffer |
| Forwarding | 6.91 ms | 5.19 ms, −25% | 5.10 ms through a buffer |
| Keeping 4 KiB and 12 KiB of each 16 KiB read |  | 4.38 and 5.00 ms, +11% and +26%, against 3.96 |  |
| After a 16 MiB body was given to the frame |  | 3.96 ms, against 3.81 for a fresh frame |  |
| Into a frame still holding a 1 MiB given segment |  | 4.59 ms for 65 MiB, the gather about 0.6 ms |  |

- **Small requests meet the gate with `try_read`.** Read into a reused frame through `try_read`, 1 KiB requests take as long as by chunks, 1–3% less, with no more instructions; through `read` alone they take 6–7% longer, with 4–5% more instructions, the cost of the nested asynchronous reads. A frame created for each request costs 6–7% more than chunks with `try_read`, where it cost 81% more before `spare_up_to`.
- **The cached representation keeps small pieces at today's cost:** a response of 64 pieces of 64 B costs 3% more than today, where the enum costs 23% more; from 256 B, the cached representation is 1–7% cheaper than today. Elsewhere the two are within noise of each other.
- **Small single-piece responses** cost 12–17 ns more than today in the cached representation, 14–26 ns in the enum: a fixed cost for each message, of resetting the frame, adding the head and checking it twice, which per-piece costs above show is not in the giving. That is 3–5% of a small request's reading cost here, and smaller still beside a system call.
- **Rewindable owned bodies** are now written from where they are, sharing their vector: 26–70% cheaper than today from 64 KiB up, where today's reads clone each one.
- **A chunked response's first chunk through a slot** costs the same as today, or 7–13% less for a small body, as it formats its size line without allocating.
- **Shared chunks read as a stream** cost 4% more through a borrowed frame than copied from where each chunk is, a fair baseline now, since both copy once; the adapter's handling of what does not fit is the difference.
- **Gathering a given segment** into the own buffer costs more than its copy, about 0.6 ms for 1 MiB, allocating and faulting in the larger buffer and returning it, which is why writers send given segments first.

## Results: one build, `b8595f5`, hana, 2026-12-10

Every group was run again on the committed prototype `b8595f5`, in both representations of given segments, after the fifth review: with read limits apart from the read size, room retained by the owner, slots tracked by the frame, `try_read` on `LentBody`, which is how the server reads request bodies, and two new groups. `lent` reads 1,024 requests of 1 KiB through `LentBody`, by chunks and into a frame, with and without `try_read`, directly and through a wrapper forwarding both reads, as `&mut R` forwards `read`. `message` writes only a response head, today into the batch and through the frame after resetting it, isolating what a frame costs for each message. The JSON lines are in [`results/hana-20261210-b8595f5`](results/hana-20261210-b8595f5), prefixed `enum-` and `cached-`, with instruction counts in `perf-` files; the count for `lent-try`, whose filter also ran other cases, is separated using the cases measured alone, and the count for `lent-chunk`, whose filter also ran `lent-chunk-wrapped`, is the two cases' average. Three runs, medians; percentages compare with today's case in the same build. The cached representation is the one decided.

| 1,024 requests of 1 KiB, per request, cached | Time | Instructions |
| --- | --- | --- |
| `IncomingBody` by chunks | 388 ns | 3,535 |
| `IncomingBody`, reused frame, `try_read` first | 375 ns, −3% | 3,510 |
| `IncomingBody`, reused frame, `read` | 405 ns, +4% | 3,716 |
| `IncomingBody`, frame per request, `try_read` first | 403 ns, +4% | 3,819 |
| `LentBody` by chunks | 512 ns | about 3,970 |
| `LentBody` by chunks, wrapped | 515 ns | about 3,970 |
| `LentBody`, reused frame, `try_read` first | 493 ns, −4% | 3,759 |
| `LentBody`, reused frame, `try_read` first, wrapped | 486 ns, −5% | 3,804 |
| `LentBody`, reused frame, `read` | 536 ns, +5% | 4,129 |
| `LentBody`, frame per request, `try_read` first | 528 ns, +3% | 4,199 |

| Response, per response | Today | Enum | Cached |
| --- | --- | --- | --- |
| Head alone | 8.4 ns | 21.7 ns, +13 ns | 17.1 ns, +9 ns |
| 64 pieces of 64 B | 613 and 638 ns | 918 ns, +50% | 685 ns, +7% |
| 64 pieces of 256 B | 1,269 and 1,309 ns | 1,348 ns, +6% | 1,213 ns, −7% |
| 64 pieces of 1 KiB | 3,005 and 2,999 ns | 3,027 ns, +1% | 2,958 ns, −1% |
| Built and given up, 1 KiB | 140 ns | 160 ns, +14% | 157 ns, +12% |
| Cached, shared, 1 KiB | 54.0 ns | 70.1 ns, +30% | 67.4 ns, +25% |
| Static, 1 KiB | 37.6 and 39.0 ns | 55.0 ns, +46% | 51.4 ns, +32% |
| Rewindable, owned, 1 KiB | 182 ns | 191 ns, +5% | 187 ns, +2% |
| Rewindable, owned, 64 KiB | 5.04 and 5.07 µs | 3.83 µs, −24% | 3.78 µs, −26% |
| Rewindable, owned, 1 MiB | 108 and 107 µs | 64.2 µs, −40% | 64.5 µs, −40% |
| Rewindable, owned, 16 MiB | 2,640 and 2,635 µs | 1,056 µs, −60% | 1,057 µs, −60% |
| Chunked, static, 1 KiB | 84.9 ns | 83.8 ns, −1% | 82.2 ns, −3% |
| Chunked, static, 64 KiB | 1.35 and 1.38 µs | 1.34 µs, 0% | 1.36 µs, −1% |

Built, shared and static bodies from 64 KiB to 16 MiB cost what they cost today, within 4%, in both representations. Where today's cost differs between the builds, both are given, enum first.

| Reading 64 MiB, cached | By chunks | Through a frame | Other |
| --- | --- | --- | --- |
| `Content-Length`, 16 KiB reads | 4.91 ms | 3.45 ms, −30% | 3.50 ms into a buffer |
| Chunked, 16 KiB reads | 4.95 ms | 3.96 ms, −20% | 3.93 ms into a buffer |
| Forwarding | 6.45 ms | 4.93 ms, −24% | 4.67 ms through a buffer |
| As a `ReadableStream` into a 16 KiB slice | 6.17 ms | 3.70 ms, −40%, borrowing the slice | 3.42 ms with `read_into` |
| A cached body of shared 64 KiB chunks, as a stream | 3.39 ms | 3.50 ms, +3% |  |
| Keeping 4 KiB and 12 KiB of each 16 KiB read |  | 3.93 and 4.59 ms, +10% and +28%, against 3.58 |  |
| After a 16 MiB body was given to the frame |  | 3.44 ms, as a fresh frame's 3.45 |  |
| Into a frame still holding a 1 MiB given segment |  | 4.01 ms for 65 MiB, the gather about 0.6 ms |  |

- **The small-request condition holds for the server's body.** Through `LentBody` with `try_read`, 1 KiB requests take 4–5% less time than by chunks, also through a forwarding wrapper, with 4–5% fewer instructions; through `read` alone they take 5% longer. Through `IncomingBody`, `try_read` takes 3% less, with as many instructions. A frame created for each request costs 3–4% more than chunks with `try_read`.
- **A frame costs about 9 ns for each message,** cached, resetting it, adding the head and writing it, against today's batch. That is most of the 12–17 ns more that a small response of one piece costs, cached; the rest is in reading the body into the frame. A small rewindable owned response costs 2% more.
- **The cached representation** keeps responses of small pieces within 7% of today, or cheaper from 256 B, where the enum costs up to 50% more at 64 B.
- **Rewindable owned bodies** cost 24–60% less from 64 KiB up, sharing their vectors where today's reads clone them; the frame's gain there, and in small responses, includes reading `BufferedBody` synchronously, which `try_read` provides.
- **Chunked responses** cost what they cost today, 1–3% less, formatting the size line into the slot without allocating; today's encoder could avoid the allocation as well.
