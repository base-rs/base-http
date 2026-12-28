# WebSocket benchmarks

## Codec

`codec` measures `base-http-websocket`'s `wire` module without I/O, as the [WebSocket design](../../design/websocket.md#conformance-interoperability-and-performance-evidence) requires of its codec microbenchmark:

- **Decoding**, per frame size from 2 bytes to 1 MiB, masked as a server receives frames and unmasked as a client does, read as pieces with `next_event` and as messages with `next_message`. The input, 32 MiB of single-frame binary messages, is cut into 64 KiB chunks, as transport reads would arrive, and copied before each round outside the timed region. Each owned chunk is given to the decoder's input with `adopt`, which takes it without a copy when nothing is unread and copies it after unread input otherwise; `main.patch` keeps `main`'s `push`, which took each chunk. Frames larger than a chunk span chunks, so `next_message` assembles them, while `next_event` streams them.
- **Comparing** decoding with tungstenite 0.30 and fastwebsockets 0.10, as servers receiving the same 32 MiB of masked single-frame binary messages. They read from an in-memory stream, so each read copies, as a socket's would; to match, `compare-base` reads the stream into the decoder's input, 64 KiB at a time or as much as a large frame's room allows, as a session reads its body, and `compare-base-extend`, on this branch only, copies each 64 KiB chunk after the unread input with `extend`; `main`'s `compare-base` copies each chunk into a vector it pushes. Each implementation unmasks, and each round checks that it read every message.
- **Encoding** a masked data frame's header.
- **Unmasking** 64 bytes, 4 KiB and 64 KiB in place with `apply_mask`, with fastwebsockets' `unmask`, and with a byte-at-a-time loop.

Each case runs for the given number of seconds and prints one JSON line with nanoseconds per frame and GiB per second of input:

```sh
cargo build --release --locked
taskset -c 3 target/release/codec 1
# The comparison only:
taskset -c 3 target/release/codec 1 compare-
# One case, for comparing builds:
taskset -c 3 target/release/codec 1 "decode-message 64 masked"
```

Decoding frees each chunk as the next is given, inside the timed region. On glibc, the benchmark stops the allocator returning freed memory to the system, which otherwise made a case run alone far slower than the same case within a full run, 38 times for unmasked 64 KiB frames on a development machine, so that both measure decoding.

## Session

`session` measures a WebSocket session's reading, as the decoder's [fourth step](../../design/body-frames.md#the-websocket-decoder) changes it: a server answers an upgrade request on an HTTP/1 connection with 101 and reads the client's masked frames, 32 MiB of them per round, from the connection's raw input body into the decoder, as [`src/via.rs`](src/via.rs) does. On this branch the body reads into the decoder's own input with `session::read`, which lends the input's storage to the body buffer for each read, and a message kept is kept with `Message::into_owned`, after `decode_message` or, with `SESSION_BATCH=1`, inside `decode_messages`' closure; [`main.patch`](main.patch) adds the same benchmark to `main`, whose `via.rs` copies each read's data into a vector pushed to the decoder and copies a kept message into a vector.

- **binary**: binary messages of one frame, read borrowed; **binary-kept**: each kept beyond the next read, as an application queueing messages for another task keeps them, replacing the oldest of the last four kept, which is dropped then.
- **text** and **text-unchecked**: JSON-like ASCII text, checked by the decoder and not; **text-mixed** and **text-mixed-unchecked**: text of which about half the characters take two or three bytes. `main` always checks text, so it has no unchecked cases.
- **fragmented**: binary messages in four frames each.

Input comes at most 256 KiB per transport read, and the body is read 16 KiB and 16 bytes at a time, the session's default, or more where the decoder offers a large frame room. Each case runs in a process of its own and prints nanoseconds and allocations per message. The allocator keeps glibc's defaults, as an application's would; the first round, below, set glibc's trim threshold and with it, to keep large blocks on the heap, its mmap threshold.

```sh
cargo build --release --locked
taskset -c 3 target/release/session 1
taskset -c 3 target/release/session 1 text/1024
```

Copies of each received byte, beyond the transport's into the connection:

| Path | `main` | `websocket-decoder` |
| --- | --- | --- |
| Read into the decoder | 2: the read into the body buffer, then into a pushed vector | 1: the read into the decoder's input |
| A message spanning reads, assembled | +1: into the assembly buffer | 0: it arrives contiguous, the input growing for it |
| A fragmented message | +1: into the assembly buffer | +1 for each fragment after the first, moved back over the headers before it, and 0 for one within 64 bytes of the front |
| A message kept | +1: into a vector | 0 when at least 512 bytes and half the input's storage, shared; +1 otherwise, into a block of its own |

## Fan-out

`fanout` measures sending one message to many connections, as a server broadcasting what one client sent does: one binary message of 16 bytes to 1 MiB, with 2049, 2050 and 16 KiB among them, to 1, 16 and 256 connections, each with its encoder and body buffer, whose frame is gathered for one vectored write and the buffer cleared, as a body writer sends it, or, with `FANOUT_VIA=http1` or `http1-chunked`, sent through base-http1's body writer with fixed or chunked framing, counting the slices of each write. **shared** sends the message as a server received it, decoded from a masked frame and kept with `into_owned`, with `session::write_message`, which writes its header into each connection's buffer, kept there in front of the payload, and gives the payload after it without a copy; **assembled** sends one the server received in four fragments with nothing before them in its input, which the decoder gathers at its front; **built** sends one the server built itself from its own bytes, kept with `into_owned`, which copied it once; **adopted** sends one made from a vector the server owns with `OwnedMessage::binary`, adopted without a copy; each of these of 1 KiB or less is copied after its header, as every message that small is; **direct** encodes a header and copies the payload of the same owned message, read from it, as an application would without `write_message`; **copy** encodes a header and copies the payload into each connection's buffer, as an application does with `main`'s encoder, which writes headers only, and [`main.patch`](main.patch) builds this case alone for `main` before #130, from [`src/fanout_via.rs`](src/fanout_via.rs) of its own and a [`src/fanout_http1.rs`](src/fanout_http1.rs) that sends gathered only. On `fdc805af`, `main` just before #130, the patch builds `fanout` and `codec`; its `session.rs` and `via.rs` predate #129's move to base-endpoint 0.5 and do not build there, so session comparisons with `main` use the builds of `main` with the patch that earlier rounds made. With `FANOUT_WRITE=1`, each frame is written to `/dev/null` with `writev`. Each case runs in a process of its own and prints nanoseconds and allocations per message sent to one connection, and the slices of each write.

Each case is measured at 8 places in the heap, each in a process of its own with the case's full time, and so a run of every case at 1 second takes about 20 minutes rather than 2½. Its line gives the median time a send over the placements, `ns_per_send`, with the fastest and the slowest, `ns_min` and `ns_max`, and each placement's time, pre-allocation, the page offset at which its first connection's buffer puts a frame's first byte, `frame_page_offset`, and that of the kept message's payload, `payload_page_offset`, null for `copy`; for messages of 1 KiB or less and for `direct`, whose frames hold a copy after the header, that is where the payload is copied from. Where a connection's storage lies moves a small send's time by more than most changes to the code do: a 125-byte frame that crosses a page takes 26% longer on hana's Xeon E3-1240 v6 and 74% longer on a Zen 5, with the same instructions, as its stores split across pages. Where the heap puts it by default moves with whatever is allocated first, the program's path and environment among them, as well as with the libraries: in the runs of 2026-12-27 and 28, base-buffer 0.5's storage behind one owner put `copy/125/1`'s frame at offset 0xfd0, across a page, where 0.4.1's lay at 0xea0, and a local build of the same code, run from a shorter path, put it at 0xf70, within one. So a single run of a small case can move by a quarter to three quarters with no change to the send.

`FANOUT_PREALLOC=n` allocates and keeps 64 KiB and n bytes before the connections are built, which puts the blocks then taken from the heap's end, as a connection's buffer and a kept message's payload are, n bytes further on than at 0; the placements are n = 0, 512, … 3584, a page in eighths, run from one that turns with the case. A small block taken from those freed before, as a shared message's header-only buffer or an assembled or built message's 16-byte payload is, stays where it is, and storage the allocator maps on its own, as it does a 1 MiB buffer's, stays at a page's start, so nothing that the line reports moves for the 1 MiB cases. A buffer that shrinks and grows again on every send, as a 64 KiB copy's does, may start elsewhere between sends than where `frame_page_offset`, taken after the run, says. A placement's page offsets move with the build and the host, so only the median compares across them. `FANOUT_PLACEMENTS=1` measures each case once, where the heap puts it, with a `prealloc` of null, and `FANOUT_PREALLOC=n` measures it once at n. Every process is started with the program name it was given, which is allocated before the connections, so a case run by hand at n, with the same seconds, lands where its placement at n did, the case loop passing its children the seconds alone:

```sh
FANOUT_PLACEMENTS=1 FANOUT_CASE=copy/125/1 taskset -c 3 target/release/fanout 1
FANOUT_PREALLOC=3584 FANOUT_CASE=copy/125/1 taskset -c 3 target/release/fanout 1
```

```sh
taskset -c 3 target/release/fanout 1
FANOUT_CASE=shared/65536/256 taskset -c 3 target/release/fanout 1
FANOUT_VIA=http1 taskset -c 3 target/release/fanout 1
```

## Send

`send` measures a client session's sending of borrowed binary messages of 125 bytes, 16 KiB and 1 MiB, each copied into the output's buffer and the copy masked in place, as RFC 6455 §5.3 requires of a client, to an output that takes whatever it is given at once: with the session's `send` (**unsplit**) and with a duplex run's sender (**duplex**). Each case runs in a process of its own and prints nanoseconds per message; with `SEND_MESSAGES=n` it sends exactly `n` messages, so that two counts of `perf stat -e instructions:u`, at `n` and `2n`, give the instructions per message:

```sh
cargo build --release --locked --bin send
taskset -c 3 target/release/send 0.5
SEND_CASE=unsplit/125 SEND_MESSAGES=200000 taskset -c 3 perf stat -e instructions:u target/release/send
```

## Results: send, local, 2026-12-28

Ryzen 9 9950X3D, CPU 3, the median of 5 rounds alternating the two builds: user instructions and nanoseconds per message. [`results/send-20261228/masked-copy.patch`](results/send-20261228/masked-copy.patch) masks each payload straight into the buffer's spare room, a piece at a time as `spare_up_to` offers it, in one pass, in place of copying it with `extend` and masking the copy in place. It is not slower by the clock, but it costs 40 to 88 more instructions at 125 bytes, for `spare_up_to` and `filled` around each piece, and gains nothing at 16 KiB or 1 MiB, where copying and then masking in place, from the cache, costs as much as the single pass. So it is not applied. The rounds are in [`results/send-20261228`](results/send-20261228).

| Case | Instructions, copy then mask | Instructions, masked copy | ns, copy then mask | ns, masked copy |
| --- | --- | --- | --- | --- |
| unsplit/125 | 537 | 577 | 29.5 | 27.4 |
| unsplit/16384 | 5,722 | 5,722 | 305.8 | 306.8 |
| unsplit/1048576 | 300,128 | 300,127 | 30,959 | 31,101 |
| duplex/125 | 1,634 | 1,722 | 143.9 | 143.6 |
| duplex/16384 | 6,818 | 6,866 | 423.0 | 423.7 |
| duplex/1048576 | 301,171 | 301,219 | 31,084 | 31,010 |

## Echo

`echo-server` and `echo-load` measure a WebSocket server end to end over loopback TCP: [`src/echo_server.rs`](src/echo_server.rs) runs one of three servers on one thread, each sending every message back as it arrived, and [`src/echo_load.rs`](src/echo_load.rs) is the same client for all of them, a closed loop per connection sending one masked binary message and waiting for its echo, its frames made by hand so that it costs every server the same. **base** is `base-http-websocket`'s session as the switching response's body of base-http-server on base-scheduler-native with one worker, the server spawned onto the worker, keeping each message with `into_owned` and sending it with `send`; **tungstenite** is tokio-tungstenite 0.30 and **fastwebsockets** fastwebsockets 0.10, each on tokio's current-thread runtime. [`echo.py`](echo.py) pins the server to one CPU and the client to two others, interleaves the subjects round by round, and with `--perf` counts the server's CPU time, cycles, instructions, context switches and page faults per message with `perf stat`.

```sh
cargo build --release --bin echo-server --bin echo-load
python3 echo.py --rounds 3 --seconds 3 --perf --output results/echo.jsonl
```

## Results: echo, local, 2026-12-27

Ryzen 9 9950X3D, server on CPU 6, client on CPUs 8 and 9, 3 rounds of 3 seconds, the median of each: the server's cycles per message, and messages per second. The machine was shared, at a load average of 4 to 22, so cycles per message is the measure to compare; messages per second is noisy, fastwebsockets' at 16 bytes and 64 connections most of all. Raw lines are in [`results/echo-20261227/first.jsonl`](results/echo-20261227/first.jsonl).

| Connections | Size | base | tungstenite | fastwebsockets |
| --- | --- | --- | --- | --- |
| 1 | 16 | 27.0k, 90k/s | 28.9k, 83k/s | 25.0k, 87k/s |
| 1 | 125 | 27.6k, 95k/s | 29.1k, 92k/s | 24.9k, 89k/s |
| 1 | 1024 | 28.5k, 86k/s | 29.9k, 90k/s | 25.5k, 91k/s |
| 1 | 16384 | 43.2k, 60k/s | 45.1k, 48k/s | 38.6k, 56k/s |
| 1 | 70000 | 89.9k, 32k/s | 100.1k, 33k/s | 83.7k, 32k/s |
| 16 | 16 | 18.0k, 297k/s | 22.4k, 239k/s | 17.2k, 312k/s |
| 16 | 125 | 18.5k, 294k/s | 23.3k, 219k/s | 17.3k, 300k/s |
| 16 | 1024 | 19.8k, 274k/s | 23.8k, 228k/s | 18.2k, 299k/s |
| 16 | 16384 | 28.8k, 188k/s | 33.3k, 163k/s | 25.7k, 210k/s |
| 16 | 70000 | 81.9k, 64k/s | 94.2k, 57k/s | 86.7k, 38k/s |
| 64 | 16 | 17.7k, 294k/s | 22.7k, 239k/s | 16.5k, 319k/s |
| 64 | 125 | 18.2k, 301k/s | 23.1k, 227k/s | 16.4k, 319k/s |
| 64 | 1024 | 18.5k, 284k/s | 22.8k, 231k/s | 17.9k, 305k/s |
| 64 | 16384 | 28.5k, 189k/s | 32.7k, 162k/s | 25.6k, 203k/s |
| 64 | 70000 | 81.0k, 65k/s | 87.9k, 59k/s | 79.2k, 65k/s |

Base costs 3 to 12% more cycles per message than fastwebsockets below 70 KB, and within 7% of it either way at 70 KB, and 4 to 22% fewer than tungstenite at every size. Profiles with `perf record` at 16 bytes and 16 connections put 81% of base's cycles in the kernel, against 85% for fastwebsockets, and 12.6% in user space, against 6 to 7%: the difference, about a thousand cycles, is spread over the futures between the session and the socket, the session's read, base-http1's lent lane, the reader, and the server's set of connections, none above 2%; the buffer's operations, `lend_up_to`, `restore_from` and `fill_io_slices`, take 0.45% together. At 70 KB both spend 88% in the kernel, a quarter of it zeroing the pages TCP sends from; base unmasks in 3.5% of its cycles, against fastwebsockets' 5.1%, and pays 1.3% for the fresh storage its input takes for a message when the last one's is still shared out, zeroed by `lend_up_to`, with 0.13 to 0.29 page faults per message, where fastwebsockets has none.

## Results: `BufferList`, own data anywhere, hana, 2026-12-24

The buffer model's step 1 against `main` 0.5, `main` with only the held branch's WebSocket crate (`mainws`) and the held branch, in [`results/buffer-list-20261224`](results/buffer-list-20261224/readme.md), with four diagnostic runs: of the gathered 125-byte cases, built 16 bytes and the session's misses.

- **Fan-out over 2 KiB**, shared, built, adopted and assembled, to 1, 16 and 256 connections: no allocation a send; gathered 22–34% less than `main`'s one-piece shared path, through base-http1's writer 10–16% less, chunked 7–16%. `direct`, copying for each connection, 0.4–2.1% more than `main`'s in three cases.
- **Fan-out of 1 KiB or less, gathered**: with the storage at eight places, in the aligned build, at most 6% slower than `main`, slower and apart at 43 of 144 placement cases, built 16 bytes slower at every place and 5.5–8.1% faster in the default build; at the harness's own placement, shared, adopted and direct of 125 bytes 5–25% more, where precise samples locate the cost on the payload copy's first store, crossing a 4 KiB page at the place the harness's allocations put it. Corrected on 2026-12-28: `FANOUT_SHIFT` moved nothing, so the eight places were one, measured eight times; see [the correction](results/buffer-list-20261224/readme.md#correction-2026-12-28).
- **Session**: aligned, one case 1.3% more than `main`, and eight more of 0.4–2.5% in the last three runs; default, six cases of 16 and 125 bytes 3.5–11.3% more, with `mainws` over `main` in each, and four by `decode_messages` 1.5–4.3% more, two of them over `mainwsb` too; counted, consistent with code placement under the JCC erratum's microcode.
- **Bodies**: 120 cases, five 1.4–6.4% more, apart, and one 1.0% less.

## Results: keeping after decode_message, profiled, hana, 2026-12-21

The final build of the round below (`r15`, and `r15b` inside `decode_messages`), in [`results/keep-profile-20261221/r15`](results/keep-profile-20261221/r15), and two builds not taken beside it in [`r16`](results/keep-profile-20261221/r16): small payloads held in the owned message (`r16`, `r16b`) and a fenced token (`tok`).

- **Kept after `decode_message`** as `r12`: 16 bytes 31.4 ns against 31.9, 125 bytes 44.9 against 44.9, 1 KiB 125.1 against 125.2, overlapping; by `decode_messages` 17% and 12% less.
- **Borrowed reading** as `r12` or faster, text of 1 KiB 1.1% slower; fragmented as `r12`, text of 125 bytes and 1 KiB 2.5% and 1.7% slower.
- **Fan-out**: `write_message` costs no more than encoding and copying the owned message's payload directly (`direct`), and as much as `main`'s copy up to 1 KiB.
- **Not taken**: payloads held in the message cost 2.1% more to keep 16 bytes; the fenced token 46% more to read 16 bytes borrowed.

## Results: a Copy message kept as an OwnedMessage, hana, 2026-12-21

After the user's decision that day, `Message` `Copy` again and kept as an `OwnedMessage` (`r14`, and `r14b` inside `decode_messages`), against `r13` and `r13b` below, `r12`, `r5`, the floor and `main`, eight ways; the tables are in [`results/copy-owned-20261221`](results/copy-owned-20261221). The host ran about 8% slower than in earlier rounds throughout.

- **Borrowed reading**: 16 bytes 13.2 ns against `r12`'s 14.0, 7.4 by `decode_messages`; every borrowed data case as fast as `r12` or faster.
- **Kept**: by `decode_messages` less than `r12` and `main`, 16 bytes 31.5 ns against 33.6 and 37.2; after `decode_message` 5–8.5% more than `r12` for 16 and 125 bytes, less than `main`, which the final build, above, closes.
- **Fragmented** up to 1 KiB: 1.5–7.5% more than `r12`, 6–18% by `decode_messages`.
- **Fan-out**: 64 KiB and 1 MiB at 45–50 ns a connection, no allocation; 125 bytes and 1 KiB as much as encoding and copying or less, 16 bytes 4–10% more.

## Results: one message kept with into_owned, hana, 2026-12-21

After the user's decision that day, one `Message`, kept with `into_owned` (`r13` after `decode_message`, `r13b` inside `decode_messages`), against the previous round, keeping with `take_payload` (`r12`), the floor and `main`, and the fan-out benchmark; the tables are in [`results/owned-20261221`](results/owned-20261221).

- **Fan-out**: 64 KiB and 1 MiB to 1, 16 or 256 connections, 46–51 ns a connection, no allocation, against 1.5–3.2 µs and 420 µs to encode and copy, 97–100% less. Small messages cost 12–30% more than copying them directly.
- **Large messages**, kept or not, from 16 KiB: as before, within 2.5%.
- **Small messages** cost more read after `decode_message`, up to 46% for 16 and 125 bytes, mixed text 1–9%, and kept, 25–37%; through `decode_messages` reading costs less than before and keeping 10–15% more, 16 bytes 36.2 ns against 31.3 and `main`'s 34.2. Fragmented messages up to 1 KiB cost 6–25% more.

## Results: one body buffer for every read, hana, 2026-12-20

After the user's decision that day to cut what a read spent lending: the decoder keeps the session's body buffer and points it at each read's loan in place (`r12`, and `r12b` with `decode_messages`), against the previous round (`r11`), the branch before the input was append-only (`r5`), the floor and `main` at #128. The tables are in [`results/reads-20261220`](results/reads-20261220).

- **Over limited reads**, every case of 64 KiB and 1 MiB read 4 or 16 KiB at a time costs 1.9–7.4% less than `r11`, apart, and as much as `r5` or less: 2.2–4.9% less, apart, for binary, and within noise for text.
- **At the default read size**, messages of 16 and 64 KiB are within noise of `r5`, or faster, and cost 0.8–4.0% less than `r11`.
- **Mixed text** costs 7–10% more in the aligned build, and the floor in the same binary as much, with the same instructions as `r11`: code placement. In the default build it is 13–15% faster than `r5`.

## Results: decode_messages, hana, 2026-12-20

After the user's decisions that day: `decode_messages` offers every whole message of a read to a closure in one pass, and a read's loan keeps its counted share, lending without it, measured first, having cost the same. Measured as before, floor, this round reading with `decode_message` (`r11`) and with `decode_messages` (`r11b`, `SESSION_BATCH=1`), the branch before freezing (`r5`) and `main` at #128. The tables are in [`results/batches-20261220`](results/batches-20261220), and the comparison of lending pinned against counted over limited reads in its `pinned-reads`.

- **`decode_messages`**: messages of 16 bytes cost 0.62 times the floor for binary and 0.67 for text, against 1.21 and 1.14 with `decode_message`; 125 bytes 0.95–1.08 times, and 1 KiB 1.15–1.21. Kept messages, which it stops at to take, cost more than with `decode_message`, 36.2 against 31.5 ns for 16 bytes, and 5.6% more than `main`.
- **Against `main`**, every case read with `decode_message` costs less, apart.
- **Against the previous round**, every case up to 1 KiB costs less or the same; a few of 16 KiB and 64 KiB, which span reads, cost 1.6–4.9% more, apart, from lending the input's room for each read.
- **Lending pinned**, without the loan's counted share, cost the same as counted over reads of 4 and 16 KiB, within 2.4% either way, and was not taken.

## Results: the input append-only, hana, 2026-12-18

After the user's decision that day: the decoder's input is handed out append-only, a session's read is lent only its spare room, as a base-buffer `StreamBuffer` over a loan, and text is checked as it arrives again, each message still offered whole where it lies. Measured as before, floor, this round (`r9`), the previous round's branch before freezing (`r5`) and `main` at #128, with large messages over limited reads and their cache misses. The tables are in [`results/append-only-20261218`](results/append-only-20261218): `table-aligned.md`, `table-default.md` and `extra.md`.

- **Against `main`**, every case costs less, apart, kept 16-byte binary 8.2% less.
- **Against the previous round**, every case costs less or the same, but kept binary and text of 64 KiB, 2.3% and 1.5% more, and fragmented text of 1 MiB, 1.4% more, apart. The cache gap is closed: over reads of 16 KiB, 1 MiB of text takes 38.6 k L1 and 45.9 k L2 misses a message against the previous round's 37.5 k and 45.4 k, where checking once whole took 53.3 k and 65.9 k. Mixed text costs the same as the previous round again, and so does the floor, from the same binary, 859 ns for 1 KiB against 948 ns in the last round's build: the placement effect of that build.
- **Over limited reads**, messages arriving over many reads cost more than the previous round: 4.2–5.9% over reads of 4 KiB, apart, and 1.7–4.1% over reads of 16 KiB, apart for binary and 1 MiB of text. Each read lends the input's room and takes it back, about 180 instructions more than the previous round's swap of the whole input, two of them atomic, for the loan's counted share of the storage.
- **Against the floor**, binary up to 1 KiB costs 1.22–1.24 times as much, text 1.18–1.32, fragmented messages up to 1 KiB 1.12–1.36, kept messages 1.30–1.43, and large messages about what the floor does, or less.

## Results: no freezing, hana, 2026-12-18

After the user's decision that day: text is checked in the decode that offers it, a text message read with `decode_message` unmasked and checked in one fused pass once whole, its fragments kept masked until then, binary unmasked as it arrives, freezing removed, whole fragments gathered by a loop of their own, and whole frames unmasked from the key's start. Measured as the floor round was, floor, this round (`r8`), the previous round's branch before freezing (`r5`) and `main` at #128, with the same harness; also large messages arriving in reads of at most 4 and 16 KiB (`SESSION_READ_LIMIT`), with L1, L2 and last-level cache misses, and four ways to keep a message (`SESSION_KEEP`). The tables are in [`results/nofreeze-20261218`](results/nofreeze-20261218): `table-aligned.md`, `table-default.md` and `extra.md`.

- **Against `main`**, every case costs less, apart, kept 16-byte binary included, now 7.1% less.
- **Against the previous round**, every case up to 16 KiB costs less or the same but mixed text, and binary of every size, unchecked text and fragmented binary cost the same or less. Text of 64 KiB and 1 MiB costs 4.5% and 1.6% more, kept text of 64 KiB 3.7%, and fragmented text of 64 KiB and 1 MiB 4.2% and 11.7%, apart: checked text is unmasked and checked once its message is whole, after it has left the cache, where the previous round checked it as it arrived. Over reads of 16 KiB, 1 MiB of text takes 53.3 k L1 and 65.9 k L2 misses a message against the previous round's 38.1 k and 45.5 k, and costs 8.4% more; fragmented, 101.2 k and 126.5 k against 70.2 k and 84.3 k, and 16.4% more. Mixed text of 125 bytes or more costs 4.5–10.7% more, apart, with the same instructions as the previous round and the floor: the floor, run from this round's binary, moved by as much as this round did between two builds of it, from 3.9 k to 4.6 k cycles for 1 KiB, which places the cost in `str::from_utf8`'s code placement in this build rather than in the decoder.
- **Against the floor**, binary up to 1 KiB costs 1.17–1.25 times as much, text 1.19–1.31, fragmented messages up to 1 KiB 1.16–1.54, kept messages 1.27–1.49, and large messages about what the floor does, or less.
- **Kept forms**: copying into the application's own vector, reused, costs 17.4 ns for 16 bytes against 32.5 ns for `take_payload`'s shared bytes and 23.9 ns for a box, and less than either up to 16 KiB; at 1 MiB, `take_payload`'s sharing costs least, 120.9 µs against 127.2 µs.

## Results: the floor, hana, 2026-12-18

After the refinement of freezing: text decoded within one call is offered where it lies, and only text that outlives a call is taken out of the input, when the input is handed out; the check for input consumed outside the decoder runs once per call; the fast path reads headers in place; the fused unmask's block loop is kept out of line; and a text frame alone keeps no room for a read after it. Every case is measured against the floor, [`floor.rs`](src/floor.rs), the least work a decoder must do on the same input over a plain buffer, run from this round's build with `SESSION_DECODER=floor`, and against the previous round's branch (`r5`) and `main` at #128, all with the same harness: aligned builds, five runs alternating, each case in a process of its own, falcon stopped, and `perf stat` counts. The tables, with ranges, instructions and cycles per message, are in [`results/floor-20261218`](results/floor-20261218), `table-aligned.md` and `table-default.md`.

- **Against `main`**, every case costs less, apart, but kept 16-byte binary messages, 2.1% more, apart: a kept message is a `SharedBytes`, a 32-byte handle to a counted block, where `main` copies into a `Vec`.
- **Against the previous round**, every case costs less or the same but text that spans reads: text of 16 KiB 7.9% more, 64 KiB 2.5% and 1 MiB 3.6%, kept text of 1 KiB 4.0%, and fragmented text of 1 KiB 1.6%, 16 KiB 6.0% and 1 MiB 3.7%, apart. Text arriving across reads is taken out of the input at each read, frozen or copied, and the frozen text keeps the storage from being reused in place.
- **Against the floor**, large messages cost about what the floor does, or less, since its plain buffer moves data to compact and grows by reallocating. Messages of up to 1 KiB cost 1.23–1.52 times as much: about 60 instructions a message, the decoder keeping what it found between `decode_message` and `message`, and the input's cursor and fence checks in `data_mut` and `advance`. Kept messages up to 1 KiB cost 1.32–1.65 times: the `SharedBytes` handle and its counted block, against a `Box<[u8]>`. Fragmented messages up to 1 KiB cost 1.45–2.16 times: the general path's per-frame bookkeeping, which resumes pieces across reads, for fragments that are whole. Text spanning reads costs 1.07–1.19 times: taking it out of the input at each read.

## Results: checked text frozen, hana, 2026-12-17

After the second review, checked text is taken out of the decoder's input as it is checked: up to 2 KiB copied into the decoder's own vector, larger frames frozen where they lie as base-buffer `SharedBytes`, with room made for a frame when its header arrives, and the input a `StreamBuffer` again. The cases now include `text-kept` and `fragmented-text`, and `main`, the previous round's branch (`r5`, commit `2196ad73`) and this one (`r6`, commit `fb3918a9` with base-buffer `6519605`, the same decoder as the branch's head) were all built with the same harness, by default and with branches within 32-byte boundaries, five runs alternating, each case in a process of its own, falcon stopped. The JSON lines, `perf stat` counts and the script are in [`results/freezing-20261217`](results/freezing-20261217), and the tables in its `sums.txt`; aligned builds below.

- **Against `main`**, messages still cost less, apart, except kept ones of 16 bytes, 20.5% more for binary and 6.5% for text, apart, and of 125 bytes, 13.3% more for binary, apart, and 1.6% for text, overlapping: binary 11–36% less, text 26–40% less, mixed text 2–14% less, fragmented binary 5–22% less, fragmented text 26–35% less, and kept text from 1 KiB 4–38% less.
- **Against the previous round**, freezing costs text: ASCII text 4–18% more, apart, kept text 20–32% more up to 1 KiB and 6–10% at 16 and 64 KiB, apart, and fragmented text 3–9% more, apart, except 12.5% less at 64 KiB, where the room made for the next message keeps its fragments together. Binary messages of 16 and 125 bytes cost 16% and 10% more, apart, from the checks that input was not consumed outside the decoder and the found text's bookkeeping, about 28 instructions a message; fragmented binary and larger binary are unchanged, overlapping. Mixed text shows 10–20% more aligned but 13–22% less by default, with the same instruction count, so that difference is layout. `perf stat` counts: a 16-byte text message takes 72 more instructions, 23%, and 18 more cycles; at 1 KiB, 177 more instructions; at 64 KiB, 3.5% more instructions but 17% more cycles, with twice the store-forwarding blocks, as frozen text keeps the storage from starting again at its front while it is held, so the input walks further through its storage.

## Results: after review, hana, 2026-12-17

After review: the decoder's input lent as base-buffer's append-only `StreamBufferAppender`, the consumed bytes between a held message's fragments released once longer than the held bytes and the read size, the session reading through `session::read`, which lends the input's storage to the body buffer for each read and takes it back in a drop guard, `take_payload` marked `#[inline]` rather than `#[inline(always)]`, and base-buffer's `clear` returning grown storage at once. The build measured is commit `2196ad73` with base-buffer `c3b9558`; the later `d1de3573`, which moves the storage rather than swapping it, saves about 12 instructions a read locally. The same host and protocol as below, falcon stopped, five runs alternating, each case in a process of its own; `main` is the earlier rounds' build, `r4` the previous round's branch. The JSON lines, `perf stat` counts and the script are in [`results/review-20261217`](results/review-20261217), and the tables in its `sums.txt`.

- **Against `main`**, as before: built with branches within 32-byte boundaries, messages cost 20–37% less, apart, kept ones of 1 KiB and more 12–29% less, apart, text 33–47% less and mixed text 11–29% less, apart, and fragmented messages 5–20% less, apart from 125 bytes, 1.0% less, overlapping, at 16 bytes; kept 16- and 125-byte messages still cost 9.7% and 4.9% more, apart, as in the rounds below.
- **Against the previous round**, aligned: most cases overlap within ±3%. Text of 16 KiB costs 2.9% more, apart, and fragmented messages up to 64 KiB 2.4–7.2% more, apart only at 125 bytes, 5.3%. `perf stat` counts show where: each read through `session::read` costs about 200 instructions and 7 store-forwarding blocks more than the hand-written swap it replaces, which keeps one body buffer for the session, about 3% of a 16 KiB message, and checking whether to release the gap costs fragmented messages 3.0–3.6% more instructions. The default builds' 4–9% gain for mixed text, apart, is layout: aligned, mixed text is unchanged.
- **Bodies**, base-buffer 0.1.0 against this 0.1.1, with `clear` returning grown storage: every case overlaps, within −2.3% to +4.7%.

## Results: fed only through the input, hana, 2026-12-16

After the decoder's `push` was removed, so that it is fed only through its input, and base-buffer 0.1.1 began moving a block's data to the front only when the data is no longer than the room before it: the same host, protocol and builds of `main` as the round below, five runs alternating, the affected cases only. The JSON lines and the script are in [`results/input-only-20261216`](results/input-only-20261216).

The `codec` benchmark, as built: `decode-*` gives owned chunks with `input().adopt`, `compare-base` reads into the input, and `compare-base-extend`, on this branch only, copies borrowed chunks with `input().extend`:

| Case | Frame | `main` | `websocket-decoder` | Change |
| --- | --- | --- | --- | --- |
| decode-event masked | 2 B | 19.3 ns \[19.2 ns–20.7 ns] | 17.9 ns \[17.9 ns–18.1 ns] | -7.1% |
| decode-message masked | 2 B | 20.4 ns \[20.2 ns–21.5 ns] | 17.4 ns \[17.3 ns–17.5 ns] | -14.9% |
| decode-event unmasked | 2 B | 15.9 ns \[15.5 ns–16.3 ns] | 14.0 ns \[13.9 ns–14.1 ns] | -11.9% |
| decode-message unmasked | 2 B | 16.3 ns \[16.2 ns–17.0 ns] | 13.3 ns \[13.2 ns–13.4 ns] | -18.6% |
| decode-event masked | 16 B | 20.5 ns \[20.5 ns–21.4 ns] | 19.5 ns \[19.5 ns–19.9 ns] | -5.0% |
| decode-message masked | 16 B | 21.4 ns \[21.1 ns–22.1 ns] | 19.6 ns \[19.6 ns–19.7 ns] | -8.1% |
| decode-event unmasked | 16 B | 16.1 ns \[15.9 ns–17.3 ns] | 14.3 ns \[14.3 ns–14.6 ns] | -11.0% |
| decode-message unmasked | 16 B | 16.6 ns \[16.6 ns–17.5 ns] | 14.2 ns \[14.1 ns–14.2 ns] | -14.8% |
| decode-event masked | 64 B | 22.5 ns \[22.3 ns–23.8 ns] | 21.0 ns \[20.9 ns–21.2 ns] | -6.7% |
| decode-message masked | 64 B | 23.1 ns \[23.0 ns–24.3 ns] | 22.6 ns \[22.4 ns–23.1 ns] | -2.5%, overlapping |
| decode-event unmasked | 64 B | 17.7 ns \[17.4 ns–18.0 ns] | 15.8 ns \[15.6 ns–16.0 ns] | -10.9% |
| decode-message unmasked | 64 B | 18.0 ns \[17.9 ns–18.7 ns] | 16.9 ns \[16.7 ns–17.1 ns] | -5.9% |
| decode-event masked | 125 B | 26.8 ns \[26.8 ns–27.6 ns] | 26.4 ns \[26.1 ns–26.7 ns] | -1.7% |
| decode-message masked | 125 B | 28.4 ns \[28.1 ns–30.1 ns] | 29.9 ns \[29.6 ns–30.9 ns] | +5.4%, overlapping |
| decode-event unmasked | 125 B | 19.6 ns \[19.4 ns–20.7 ns] | 18.4 ns \[18.2 ns–18.7 ns] | -6.4% |
| decode-message unmasked | 125 B | 20.1 ns \[19.9 ns–21.0 ns] | 20.5 ns \[20.3 ns–21.2 ns] | +2.1%, overlapping |
| decode-event masked | 1 KiB | 85.8 ns \[85.5 ns–88.6 ns] | 83.5 ns \[83.2 ns–88.1 ns] | -2.6%, overlapping |
| decode-message masked | 1 KiB | 87.6 ns \[87.2 ns–89.8 ns] | 94.6 ns \[94.3 ns–97.6 ns] | +8.0% |
| decode-event unmasked | 1 KiB | 40.2 ns \[39.7 ns–42.5 ns] | 42.6 ns \[42.1 ns–44.0 ns] | +6.1%, overlapping |
| decode-message unmasked | 1 KiB | 42.8 ns \[42.1 ns–44.9 ns] | 71.5 ns \[71.3 ns–72.9 ns] | +67.3% |
| decode-event masked | 4 KiB | 298.9 ns \[297.5 ns–313.3 ns] | 302.8 ns \[300.1 ns–312.9 ns] | +1.3%, overlapping |
| decode-message masked | 4 KiB | 308.9 ns \[304.8 ns–316.9 ns] | 344.6 ns \[343.0 ns–347.2 ns] | +11.6% |
| decode-event unmasked | 4 KiB | 73.3 ns \[73.3 ns–80.0 ns] | 80.5 ns \[79.9 ns–83.3 ns] | +9.7%, overlapping |
| decode-message unmasked | 4 KiB | 93.2 ns \[92.2 ns–100.1 ns] | 247.9 ns \[244.4 ns–253.6 ns] | +165.9% |
| decode-event masked | 64 KiB | 4.63 µs \[4.59 µs–4.67 µs] | 4.66 µs \[4.61 µs–4.83 µs] | +0.5%, overlapping |
| decode-message masked | 64 KiB | 6.17 µs \[6.07 µs–6.43 µs] | 6.69 µs \[6.57 µs–6.85 µs] | +8.5% |
| decode-event unmasked | 64 KiB | 129.9 ns \[127.2 ns–132.8 ns] | 240.9 ns \[236.9 ns–247.8 ns] | +85.5% |
| decode-message unmasked | 64 KiB | 3.59 µs \[3.54 µs–3.66 µs] | 4.95 µs \[4.85 µs–5.03 µs] | +37.7% |
| decode-event masked | 1 MiB | 72.0 µs \[71.6 µs–72.7 µs] | 73.5 µs \[72.8 µs–75.9 µs] | +2.1% |
| decode-message masked | 1 MiB | 115.6 µs \[115.4 µs–116.3 µs] | 109.6 µs \[108.6 µs–112.1 µs] | -5.2% |
| decode-event unmasked | 1 MiB | 1.67 µs \[1.63 µs–1.71 µs] | 2.47 µs \[2.43 µs–2.52 µs] | +47.8% |
| decode-message unmasked | 1 MiB | 77.2 µs \[76.5 µs–78.0 µs] | 78.9 µs \[78.6 µs–81.1 µs] | +2.2% |
| compare-base | 2 B | 23.7 ns \[23.4 ns–23.7 ns] | 18.3 ns \[18.2 ns–19.5 ns] | -22.5% |
| compare-base-extend | 2 B | — | 17.8 ns \[17.6 ns–18.9 ns] |  |
| compare-base | 64 B | 28.9 ns \[28.7 ns–29.1 ns] | 22.5 ns \[22.4 ns–23.5 ns] | -22.1% |
| compare-base-extend | 64 B | — | 21.9 ns \[21.8 ns–22.6 ns] |  |
| compare-base | 125 B | 35.3 ns \[35.1 ns–35.4 ns] | 29.2 ns \[29.1 ns–30.5 ns] | -17.2% |
| compare-base-extend | 125 B | — | 29.1 ns \[28.8 ns–30.6 ns] |  |
| compare-base | 1 KiB | 102.3 ns \[100.4 ns–104.8 ns] | 88.5 ns \[88.1 ns–92.2 ns] | -13.5% |
| compare-base-extend | 1 KiB | — | 88.7 ns \[88.5 ns–94.1 ns] |  |
| compare-base | 4 KiB | 349.4 ns \[343.2 ns–355.8 ns] | 323.4 ns \[317.3 ns–333.9 ns] | -7.5% |
| compare-base-extend | 4 KiB | — | 316.7 ns \[315.9 ns–343.5 ns] |  |
| compare-base | 64 KiB | 6.89 µs \[6.87 µs–7.32 µs] | 6.30 µs \[6.21 µs–6.66 µs] | -8.5% |
| compare-base-extend | 64 KiB | — | 6.28 µs \[6.24 µs–6.56 µs] |  |
| compare-base | 1 MiB | 110.9 µs \[108.6 µs–112.6 µs] | 89.1 µs \[87.9 µs–91.0 µs] | -19.7% |
| compare-base-extend | 1 MiB | — | 93.4 µs \[92.4 µs–97.2 µs] |  |

- **Reading into the input**, the comparison with tungstenite and fastwebsockets, costs 8–23% less than `main` at every size, apart, 20% less at 1 MiB, where copying borrowed chunks cost 16% more before the compaction rule; copying them with `extend` now costs 16% less there.
- **Owned chunks** cost 3–19% less for frames of up to 64 bytes, all but one apart. A stream cut every 64 KiB leaves part of a frame unread at almost every chunk, so `adopt` copies almost every chunk: unmasked messages of 1 KiB to 64 KiB cost up to 2.7 times as much as `main`'s, which took each chunk and copied only a frame spanning two, and pieces of large unmasked frames, which `main` read from the chunk without touching them, 48–86% more. With the compaction rule, 1 MiB messages cost 5.2% less masked and 2.2% more unmasked, where they had cost 30–57% more. Completing a frame from an owned chunk and adopting the rest would close the gap; the user left it for later.

A spot-check of session cases, as built:

| Case | Message | `main` | `websocket-decoder` | Change |
| --- | --- | --- | --- | --- |
| binary | 16 B | 22.6 ns \[22.5 ns–23.1 ns] | 20.0 ns \[19.9 ns–21.5 ns] | -11.3% |
| binary | 1 MiB | 119.7 µs \[116.5 µs–122.9 µs] | 89.6 µs \[87.7 µs–91.8 µs] | -25.1% |
| binary-kept | 16 B | 34.5 ns \[34.0 ns–35.6 ns] | 38.3 ns \[37.5 ns–41.4 ns] | +11.1% |
| binary-kept | 1 MiB | 167.0 µs \[164.7 µs–170.6 µs] | 121.8 µs \[119.9 µs–124.3 µs] | -27.1% |
| fragmented | 16 B | 101.8 ns \[101.2 ns–109.4 ns] | 98.1 ns \[97.2 ns–101.4 ns] | -3.6%, overlapping |
| fragmented | 1 MiB | 119.7 µs \[118.9 µs–127.2 µs] | 102.4 µs \[101.9 µs–105.8 µs] | -14.5% |
| text | 1 KiB | 163.3 ns \[158.4 ns–173.9 ns] | 101.9 ns \[99.7 ns–106.3 ns] | -37.6% |

The bodies benchmark, this tree on base-buffer 0.1.0 against 0.1.1 with the compaction rule, five runs alternating: 29 of its 30 cases changed by -3.9% to +2.2%, all overlapping. `respond-owned` at 16 MiB measured +37.4%, overlapping, with both builds' runs spread from 4.8 ms to 8.8 ms where the round below measured 3.1 ms; run again on its own, five times alternating, it measured +0.9%, overlapping, both builds spread alike, so the spread is the host's, not base-buffer's.

## Results: the decoder's fourth step after the fixes, hana, 2026-12-16

`main` at `6745e2e0` with `main.patch`, against `websocket-decoder` on base-buffer 0.1.1, through a local path patch until it is published, built with Rust 1.99.1 on hana's Intel Xeon E3-1240 v6, pinned to CPU 3, holding the host's benchmark lock with Falcon stopped; five runs alternating between the builds, each case of `session` in a process of its own, 1 second per case; medians, with the range in brackets, and the change marked overlapping where some run of one build does not beat every run of the other. The JSON lines, `perf stat` counts for every session case, the bodies benchmark's runs and the scripts are in [`results/decoder-fixes-20261216`](results/decoder-fixes-20261216).

hana's Kaby Lake penalises a jump that crosses a 32-byte boundary, under the microcode fix for its jump erratum, so where a hot loop lands moves it by up to 20% between builds with the same work: `from_utf8`'s loop, for text with characters beyond ASCII, took 19% more cycles in this build than in `main`'s with 1% fewer instructions, while builds differing only in code nothing in that case runs moved it either way. Each build was therefore measured twice, as built and with LLVM's `-x86-branches-within-32B-boundaries`, which keeps branches within those boundaries; the last column is the change between the aligned builds.

Reading a session's messages, per message, as built:



- **Every case but small kept messages** costs less than on `main` with branches aligned: 13–31% for messages of one frame, read borrowed or kept from 1 KiB, 6–22% for fragmented ones, 33–42% for ASCII text and 12–27% for mixed text, all apart. As built, mixed text from 125 bytes measures 6–20% more, the jump erratum's layout effect above.
- **Small messages kept** cost 7–10% more at 16 bytes, apart, and 1–4% more at 125 bytes, overlapping. `perf stat` counts 35 more instructions and 5 more loads blocked from store forwarding per message at 16 bytes: `take_payload`'s 64-byte `SharedBytes` is built and then moved, where `main`'s 24-byte vector is.
- **Large messages kept** cost 21–27% less from 16 KiB: shared without a copy, and the next message moves to storage as large rather than growing it again.

| Case | Instructions, `main` → `websocket-decoder` | Cycles | Loads blocked from store forwarding | Page faults |
| --- | --- | --- | --- | --- |


Checking text, on this branch, against the same text unchecked, branches aligned:



Masked ASCII text is unmasked and checked in one pass, so checking is 16–21% of the time for ASCII messages of up to 125 bytes and 1–6% from 1 KiB; text beyond ASCII is checked by std's `str::from_utf8`, at about 1.2 GB/s, which is 79–90% of its time from 125 bytes.

The `codec` benchmark, which pushes owned 64 KiB chunks, as built:



The codec's chunks are a stream cut every 64 KiB, so a chunk almost never ends with a frame and the decoder adopts almost none: it copies each chunk after the part of a frame the last one left, where `main` took each chunk and copied only a frame spanning two into its assembly buffer. Frames of up to 125 bytes cost 1–31% less, and messages of 1 KiB to 1 MiB up to 2.6 times as much, unmasked ones most, which `main` read without touching. `compare-base`, which pushes borrowed slices copied on both builds, costs 5–34% less up to 64 KiB and 16% more at 1 MiB, where a frame assembled across sixteen chunks is moved to the front of the input whenever it needs room. A session reading its body into the input, as above, copies neither way.

The bodies benchmark, five runs alternating between this tree on base-buffer 0.1.0 and on 0.1.1, measured no difference: .

## Results: the decoder's fourth step, hana, 2026-12-15

`main` at `6745e2e0` with `main.patch`, against `websocket-decoder`, built with Rust 1.99.1 on hana's Intel Xeon E3-1240 v6, pinned to CPU 3, holding the host's benchmark lock with Falcon stopped; five runs alternating between the builds, each case of `session` in a process of its own, 1 second per case; medians, with the range in brackets, and the change marked overlapping where some run of one build does not beat every run of the other. The JSON lines, `perf stat` counts for every session case and the script are in [`results/session-20261215`](results/session-20261215).

Reading a session's messages, per message:



- **Messages of 16 KiB and 64 KiB** cost 16–42% less, apart, 1 KiB messages 15–29% less, apart, but kept ones, 2.4% less, overlapping, and 1 MiB binary messages 10–15% less, apart, mixed text 21% less, and fragmented messages and ASCII text about the same, overlapping: each byte is copied once rather than two or three times, which `perf stat` corroborates, with 8–19% fewer instructions and 20–42% fewer cycles from 16 KiB, and allocations falling from one per 16 KiB read to none.
- **Text** costs 6–29% less at every size, since the copies saved come before the same check of each byte; at 1 MiB the change overlaps.
- **Small binary messages** cost about the same: 5.1% more at 16 bytes, apart, from 9% more instructions, and 2.3% less at 125 bytes, overlapping.
- **Small messages kept** cost 36% more at 16 bytes and 17% more at 125 bytes, apart: `take_payload` copies them into a `SharedBytes` block, whose `take_front` call and atomic reference count cost more than `main`'s `to_vec`. An application keeping small messages as vectors can copy the borrowed message, as on `main`.
- **Small fragmented messages** cost 12.7% more at 16 bytes and 4.2% more at 125 bytes, apart, from the bookkeeping of assembling in place; from 1 KiB they cost 1–25% less.

Checking text, on this branch, against the same text unchecked:



Checking is 22–32% of the time to read an ASCII message and 77–91% for mixed text from 125 bytes, for which std's `str::from_utf8` runs at about 1.2 GB/s. Unchecked text costs what binary does. Checking it a second time, to make a `&str` in safe code, cost 26–37% more for ASCII messages and 38–74% for mixed text in a local measurement, medians of three, which is why the decoder makes it without checking again, as [proposed](../../design/body-frames.md#one-unsafe-function-for-text-checked-once).

The `codec` benchmark pushes 64 KiB chunks, which `main`'s decoder took without a copy and this branch's copies into its input. Frames of up to 4 KiB cost 0.3–8.6 ns more each, 1–33%, apart for most, mostly that copy; pieces of unmasked frames, which `main` borrowed from the pushed chunk without reading them, now cost the copy, 3.7 µs rather than 0.13 µs for 64 KiB; and 1 MiB masked messages cost 3.0% less, overlapping. Comparing with tungstenite and fastwebsockets, Base, which copies each chunk once on both builds, costs 3.6–13.3% less, apart at 2 and 64 bytes and 1 MiB. In a session the copy `push` now makes replaces the one `main`'s session made into the pushed vector, so the session cases above are the comparison.

## Results: hana, 2026-12-08

On hana's Intel Xeon E3-1240 v6, pinned to CPU 3, holding the host's benchmark lock, three full runs; medians, with the range in brackets. The JSON lines are in [`results/codec-20261208`](results/codec-20261208), with two cases run alone, which match the full runs within 2%.

Decoding, as pieces and as messages:

| Frame | Masked, pieces | Masked, messages | Unmasked, pieces | Unmasked, messages |
| --- | --- | --- | --- | --- |
| 2 B | 20.0 ns \[19.9–20.3] | 21.9 ns \[21.3–22.0] | 16.2 ns \[16.1–16.9] | 17.6 ns \[17.5–18.9] |
| 64 B | 23.3 ns \[22.6–25.6] | 24.0 ns \[24.0–25.7] | 18.4 ns \[17.7–18.6] | 19.0 ns \[18.2–19.2] |
| 125 B | 27.9 ns \[27.1–28.3] | 29.4 ns \[29.4–31.5] | 20.5 ns \[20.2–20.6] | 20.7 ns \[20.3–21.7] |
| 1 KiB | 91 ns, 10.5 GiB/s | 92 ns, 10.5 GiB/s | 42 ns | 45 ns |
| 4 KiB | 313 ns, 12.2 GiB/s | 320 ns, 12.0 GiB/s | 76 ns | 96 ns |
| 64 KiB | 4.9 µs, 12.4 GiB/s | 6.5 µs, 9.5 GiB/s | 135 ns | 3.7 µs, 16.5 GiB/s |
| 1 MiB | 77 µs, 12.8 GiB/s | 121 µs, 8.1 GiB/s | 1.7 µs | 79 µs, 12.3 GiB/s |

Decoding masked messages as a server, with one copy of the input each:

| Message | Base | tungstenite | fastwebsockets |
| --- | --- | --- | --- |
| 2 B | 24.5 ns | 61.1 ns | 60.4 ns |
| 64 B | 30.3 ns | 70.2 ns | 70.1 ns |
| 125 B | 36.8 ns | 78.3 ns | 73.4 ns |
| 1 KiB | 108 ns | 180 ns | 147 ns |
| 4 KiB | 363 ns | 541 ns | 399 ns |
| 64 KiB | 7.11 µs | 8.20 µs | 5.07 µs |
| 1 MiB | 115 µs | 119 µs | 92 µs |

Unmasking:

| Payload | `apply_mask` | fastwebsockets | Byte loop |
| --- | --- | --- | --- |
| 64 B | 3.8 ns | 4.2 ns | 18.9 ns |
| 4 KiB | 68 ns, 56 GiB/s | 75 ns, 51 GiB/s | 1,046 ns |
| 64 KiB | 1.43 µs, 43 GiB/s | 1.44 µs, 43 GiB/s | 17.0 µs |

Encoding a masked header takes 11.9 ns.

- **Small frames** cost about 16–29 ns, most of it per frame rather than per byte. Masked frames cost 3.8–8.7 ns more than unmasked ones, for unmasking and four more header bytes.
- **Messages** cost 1–9% more than pieces for frames within one chunk, which `next_message` returns borrowed. At 4 KiB, about one frame in sixteen straddles a 64 KiB chunk and is copied to be assembled, so unmasked messages cost 27% more there. Larger frames always span chunks and are assembled, at 8–17 GiB/s, while pieces of unmasked frames copy nothing at all.
- **Against tungstenite and fastwebsockets**, Base decodes messages of up to 125 bytes 2.0–2.5 times as fast, 1 KiB messages 1.4–1.7 times and 4 KiB messages 1.1–1.5 times. Neither of the others copies or allocates per message either: both split each payload off a shared, reference-counted buffer and return it owned, and that split, and the drop of the message, update reference counts atomically, which profiling showed is most of their time on small messages. Base returns messages borrowed from the decoder, so an application that keeps or forwards one pays for a copy that the others do not. From 64 KiB, fastwebsockets is faster, by 24–40%: it reserves a frame's whole length and reads into it, so each byte is copied once, while a message spanning Base's 64 KiB chunks is copied a second time to be assembled. Reading large messages as pieces avoids that copy; avoiding it for whole messages would need a body that lets the decoder choose the buffer a read fills.
- **Unmasking** in safe 32-byte blocks is faster than fastwebsockets' at 4 KiB and equal at 64 KiB. At 64 bytes it took 3.8 ns in this build and 4.9 ns in an earlier one of the same `apply_mask`, against fastwebsockets' 4.2 ns, so it is within about 1 ns there, depending on how the binary is laid out. Masked decoding of large frames runs at about 12 GiB/s, below unmasking's 43–56 GiB/s, because the 32 MiB input comes from memory rather than cache.
