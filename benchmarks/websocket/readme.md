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

Decoding frees each chunk as the next is pushed, inside the timed region. On glibc, the benchmark stops the allocator returning freed memory to the system, which otherwise made a case run alone far slower than the same case within a full run, 38 times for unmasked 64 KiB frames on a development machine, so that both measure decoding.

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
