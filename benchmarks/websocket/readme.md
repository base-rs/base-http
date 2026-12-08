# WebSocket benchmarks

## Codec

`codec` measures `base-http-websocket`'s `wire` module without I/O, as the [WebSocket design](../../design/websocket.md#conformance-interoperability-and-performance-evidence) requires of its codec microbenchmark:

- **Decoding**, per frame size from 2 bytes to 1 MiB, masked as a server receives frames and unmasked as a client does, read as pieces with `next_event` and as messages with `next_message`. The input, 32 MiB of single-frame binary messages, is cut into 64 KiB chunks, as transport reads would arrive, and copied before each round outside the timed region. Frames larger than a chunk span chunks, so `next_message` assembles them, while `next_event` streams them.
- **Comparing** decoding with tungstenite 0.30 and fastwebsockets 0.10, as servers receiving the same 32 MiB of masked single-frame binary messages. They read from an in-memory stream, so each read copies, as a socket's would; to match, this case times copying each 64 KiB chunk for `next_message`, as a body's read would produce it. Each implementation unmasks, and each round checks that it read every message.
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

A case run alone can differ from the same case within a full run, by up to 40% for sizes whose input does not fit in the cache, so compare builds within one kind of run.

## Results: hana, 2026-12-08

On hana's Intel Xeon E3-1240 v6, pinned to CPU 3, holding the host's benchmark lock, three full runs; medians, with the range in brackets. The JSON lines are in [`results/codec-20261208`](results/codec-20261208).

| Frame | Masked, pieces | Masked, messages | Unmasked, pieces | Unmasked, messages |
| --- | --- | --- | --- | --- |
| 2 B | 21.3 ns \[21.2–21.6] | 20.3 ns \[20.1–21.0] | 16.3 ns \[16.2–16.9] | 16.7 ns \[16.6–17.2] |
| 64 B | 24.3 ns \[23.8–24.6] | 23.7 ns \[23.3–24.0] | 18.4 ns \[18.2–18.4] | 18.8 ns \[18.7–18.8] |
| 125 B | 29.2 ns \[28.9–29.4] | 28.2 ns \[28.1–28.3] | 20.1 ns \[20.1–20.1] | 20.7 ns \[20.4–21.0] |
| 1 KiB | 89 ns, 10.8 GiB/s | 90 ns, 10.7 GiB/s | 41 ns | 44 ns |
| 4 KiB | 305 ns, 12.5 GiB/s | 314 ns, 12.2 GiB/s | 75 ns | 96 ns |
| 64 KiB | 4.7 µs, 13.0 GiB/s | 6.3 µs, 9.7 GiB/s | 133 ns | 3.7 µs, 16.5 GiB/s |
| 1 MiB | 74 µs, 13.3 GiB/s | 105 µs, 9.3 GiB/s | 1.7 µs | 66 µs, 14.7 GiB/s |

| Unmasking | `apply_mask` | fastwebsockets | Byte loop |
| --- | --- | --- | --- |
| 64 B | 4.9 ns | 4.2 ns | 18.6 ns |
| 4 KiB | 68 ns, 56 GiB/s | 74 ns, 51 GiB/s | 1,049 ns |
| 64 KiB | 1.42 µs, 43 GiB/s | 1.42 µs, 43 GiB/s | 16.9 µs |

Decoding masked messages as a server, with one copy of the input each (`compare*.jsonl`):

| Message | Base | tungstenite | fastwebsockets |
| --- | --- | --- | --- |
| 2 B | 24.1 ns | 59.7 ns | 58.5 ns |
| 64 B | 29.2 ns | 68.7 ns | 68.8 ns |
| 125 B | 35.4 ns | 75.9 ns | 71.5 ns |
| 1 KiB | 98.5 ns | 179.8 ns | 147.9 ns |
| 4 KiB | 332 ns | 508 ns | 377 ns |
| 64 KiB | 6.67 µs | 7.85 µs | 4.67 µs |
| 1 MiB | 104 µs | 111 µs | 85 µs |

Encoding a masked header takes 11.9 ns.

- **Small frames** cost about 16–21 ns, most of it per frame rather than per byte: a 64-byte masked frame costs 3 ns more than a 2-byte one. Masking adds 4–9 ns.
- **Messages** cost the same as pieces for frames within one chunk, since `next_message` returns them borrowed. Before `next_message` returned such frames directly, without its assembly loop, they cost 20–25% more than pieces at small sizes; an A/B comparison on hana measured the direct path saving 12–16% of a small message's time. Frames that span chunks are copied to be assembled, at about 15 GiB/s, so messages of 64 KiB and more take 1.3–1.4 times as long as pieces when masked, and far longer when unmasked, since then pieces copy nothing at all.
- **Against tungstenite and fastwebsockets**, Base decodes messages up to 125 bytes 2.0–2.4 times as fast, and 1 KiB messages 1.5–1.8 times. Both others copy each payload out of their read buffer, or allocate per message, and their per-frame cost dominates small messages. From 64 KiB, fastwebsockets is 20–40% faster: it reserves a frame's whole length and reads into it, so each byte is copied once, while a message spanning Base's 64 KiB chunks is copied a second time to be assembled. Reading large messages as pieces avoids that copy; avoiding it for whole messages would need a body that lets the decoder choose the buffer a read fills.
- **Unmasking** in safe 32-byte blocks is within 0.7 ns of fastwebsockets' at 64 bytes and faster at 4 KiB. It replaced 8-byte words, which took 6.1 ns for 64 bytes. Masked decoding of large frames runs at 12–13 GiB/s, below unmasking's 43–56 GiB/s, because the 32 MiB input comes from memory rather than cache.
