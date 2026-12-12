# Uploads read into frames and sent with vectored writes

The third step of [body frames](../../design/body-frames.md) changes how the client uploads request bodies.

- **`base-open`** writes each 16 KiB frame from its own buffer with `WritableRequest::write`.
- **`base-call`** uploads a buffered body that gives its data, shared, as a proxied body does.

Each request uploads a body of 64 KiB or 1 MiB, with `Content-Length` or chunked, and receives the 11-byte `Hello World`. The server, Hyper, reads every byte and checks it.

## Method

- **Host:** hana, an Intel Xeon E3-1240 v6, with Falcon stopped and the host's benchmark lock held. The client was pinned to CPU 1 and the server to CPUs 2 and 3.
- **Toolchain:** release builds with Rust 1.99.1.
- **Runs:** five repetitions of 5 s each, after 1 s of warmup, with implementation order rotated and alternated.
- **Reported values:** client CPU per request, as the median of the five runs. "Apart" means every run of one build used less CPU than every run of the other.
- **Sources:** each result directory holds both trees' sources.

Three comparisons:

1. [`upload-*`](results): the branch at `2dc6077c`, as it stood before vectored writes, against `main` at `adccc523`.
   - Uploads read into the request sink's frame.
   - Imperative writes copied the caller's frame into the sink's frame.
   - A chunk's closing line was deferred to the next write.
2. [`vectored-upload-*`](results): `6559d562` against `2dc6077c`.
   - Vectored writes from `base-endpoint`'s `write-vectored` branch send a chunk's size line, data and closing line in one transfer.
   - Imperative writes send from the caller's frame through a boxed write.
3. [`single-upload-*`](results): `e1febcf2` against `2dc6077c`.
   - As the second comparison, but a write with only one slice of data uses a plain `write`.
   - The commits after it change documentation, a failure path and an assertion, so they were not measured.

## The branch before vectored writes, against `main`

| Upload | Client | Transport | Concurrency | Before, µs | After, µs | Change | Runs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 64 KiB, chunked | `base-open` | TCP | 1 | 55.6 | 38.1 | -31.4% | apart |
| 64 KiB, chunked | `base-open` | TCP | 32 | 48.7 | 31.6 | -35.1% | apart |
| 64 KiB, chunked | `base-open` | TLS | 1 | 95.7 | 83.5 | -12.7% | apart |
| 64 KiB, chunked | `base-open` | TLS | 32 | 87.7 | 76.6 | -12.6% | apart |
| 1 MiB, chunked | `base-open` | TCP | 1 | 619.1 | 334.7 | -45.9% | apart |
| 1 MiB, chunked | `base-open` | TCP | 32 | 594.3 | 318.8 | -46.4% | apart |
| 1 MiB, chunked | `base-open` | TLS | 1 | 1164.0 | 967.4 | -16.9% | apart |
| 1 MiB, chunked | `base-open` | TLS | 32 | 1160.1 | 966.7 | -16.7% | apart |
| 64 KiB | `base-open` | TCP | 1 | 36.7 | 36.5 | -0.7% | overlap |
| 64 KiB | `base-open` | TCP | 32 | 32.8 | 32.5 | -1.1% | overlap |
| 64 KiB | `base-open` | TLS | 1 | 72.2 | 71.1 | -1.5% | apart |
| 64 KiB | `base-open` | TLS | 32 | 65.9 | 64.3 | -2.5% | overlap |
| 64 KiB | `base-call` | TCP | 1 | 33.5 | 32.8 | -2.4% | overlap |
| 64 KiB | `base-call` | TCP | 32 | 28.6 | 26.6 | -7.0% | overlap |
| 64 KiB | `base-call` | TLS | 1 | 68.1 | 67.1 | -1.5% | overlap |
| 64 KiB | `base-call` | TLS | 32 | 61.8 | 61.6 | -0.4% | overlap |
| 1 MiB | `base-open` | TCP | 1 | 349.2 | 333.1 | -4.6% | overlap |
| 1 MiB | `base-open` | TCP | 32 | 335.8 | 321.2 | -4.3% | apart |
| 1 MiB | `base-open` | TLS | 1 | 842.7 | 829.4 | -1.6% | overlap |
| 1 MiB | `base-open` | TLS | 32 | 826.7 | 815.4 | -1.4% | overlap |
| 1 MiB | `base-call` | TCP | 1 | 292.5 | 283.6 | -3.0% | overlap |
| 1 MiB | `base-call` | TCP | 32 | 279.6 | 275.9 | -1.3% | overlap |
| 1 MiB | `base-call` | TLS | 1 | 772.3 | 777.1 | +0.6% | overlap |
| 1 MiB | `base-call` | TLS | 32 | 757.8 | 756.1 | -0.2% | overlap |

Chunked uploads through `base-open` cost 31–46% less over cleartext and 13–17% less over TLS. Fixed-length uploads cost about the same, mostly within the runs' noise.

## Vectored writes

The second comparison cut `base-open`'s CPU by a further 3–7%. But it made `base-call` cost 1–5% more over TCP, with three of the four TCP cases apart: the 64 KiB case at concurrency 32, and both 1 MiB cases. Only one thing changed on that path: a single given 16 KiB slice was sent by `write_vectored`, which the socket backends make with `sendmsg`, rather than by `write`. A vectored send costs a socket more than a plain write, which `base-open` hid by also saving a copy; the cause was not isolated further. So a write with only one slice of data uses `write`, which the third comparison measures:

| Upload | Client | Transport | Concurrency | Before, µs | After, µs | Change | Runs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 64 KiB, chunked | `base-open` | TCP | 1 | 38.2 | 36.3 | -5.0% | apart |
| 64 KiB, chunked | `base-open` | TCP | 32 | 31.4 | 30.6 | -2.6% | apart |
| 64 KiB, chunked | `base-open` | TLS | 1 | 82.9 | 80.7 | -2.6% | overlap |
| 64 KiB, chunked | `base-open` | TLS | 32 | 75.8 | 74.6 | -1.5% | overlap |
| 1 MiB, chunked | `base-open` | TCP | 1 | 339.0 | 321.4 | -5.2% | apart |
| 1 MiB, chunked | `base-open` | TCP | 32 | 320.9 | 308.8 | -3.8% | overlap |
| 1 MiB, chunked | `base-open` | TLS | 1 | 986.0 | 968.9 | -1.7% | overlap |
| 1 MiB, chunked | `base-open` | TLS | 32 | 972.0 | 956.9 | -1.6% | overlap |
| 64 KiB | `base-open` | TCP | 1 | 35.5 | 33.3 | -6.3% | apart |
| 64 KiB | `base-open` | TCP | 32 | 29.2 | 27.1 | -7.1% | apart |
| 64 KiB | `base-open` | TLS | 1 | 70.4 | 68.3 | -3.0% | apart |
| 64 KiB | `base-open` | TLS | 32 | 63.0 | 61.2 | -2.9% | apart |
| 64 KiB | `base-call` | TCP | 1 | 31.6 | 32.0 | +1.2% | overlap |
| 64 KiB | `base-call` | TCP | 32 | 25.3 | 25.4 | +0.6% | overlap |
| 64 KiB | `base-call` | TLS | 1 | 66.3 | 67.2 | +1.3% | overlap |
| 64 KiB | `base-call` | TLS | 32 | 59.3 | 60.3 | +1.7% | overlap |
| 1 MiB | `base-open` | TCP | 1 | 336.8 | 304.6 | -9.6% | apart |
| 1 MiB | `base-open` | TCP | 32 | 321.6 | 296.2 | -7.9% | apart |
| 1 MiB | `base-open` | TLS | 1 | 816.1 | 801.1 | -1.8% | overlap |
| 1 MiB | `base-open` | TLS | 32 | 821.3 | 780.0 | -5.0% | apart |
| 1 MiB | `base-call` | TCP | 1 | 284.1 | 282.9 | -0.4% | overlap |
| 1 MiB | `base-call` | TCP | 32 | 274.6 | 273.8 | -0.3% | overlap |
| 1 MiB | `base-call` | TLS | 1 | 757.5 | 780.7 | +3.1% | overlap |
| 1 MiB | `base-call` | TLS | 32 | 755.2 | 757.5 | +0.3% | overlap |

`base-open` costs 2–10% less than before vectored writes, in ten of sixteen cases apart. Its chunked uploads now cost 4–13% more than fixed-length ones over cleartext and 18–23% more over TLS, where on `main` they cost 48–77% and 32–40% more; chunked and fixed-length cases ran separately. `base-call` costs the same within noise, with every case overlapping.

The server's batch also sends its two segments, such as a head and a large given body, in one vectored write. The [bodies benchmark](../bodies/readme.md), in memory, compared `6559d562` with `2dc6077c`, three runs each, in [`results/hana-vectored-20261213`](../bodies/results/hana-vectored-20261213). Every case's runs overlapped, including cases that write nothing, which moved by 1–3%. Its sink copies as a system call would, but costs nothing per call, so it cannot show a call saved: 64 KiB responses took one write rather than two.
