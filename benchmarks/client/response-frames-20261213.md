# Responses read into the caller's frame

The third step of [body frames](../../design/body-frames.md) reads the direct client's responses from the transport into the caller's frame. Before it, a boxed generator yielded owned frames that the body copied into the caller's frame. A response body's type is erased, so a read that waits is boxed; input already buffered is taken without a box. This compares the two with `base-open` against `before-open`.

## Method

- **Host:** aiko, an AMD Ryzen 9 9950X3D desktop, with its desktop session idle and Slack closed. The client was pinned to CPU 1 and the server to CPUs 2 and 3.
- **Builds:**
  - The candidate is `client-frames` at `b7c62b8a`.
  - The baseline is `main` at `adccc523`, built with the same harness sources, including `--payload`.
  - Both are release builds with Rust 1.100.1.
  - The sources are in each result's `sources.tar.gz` and `baseline/`.
- **Cases:** responses of 11 bytes (the default `Hello World`), 64 KiB and 1 MiB, over TCP and TLS 1.3, at concurrency 1 and 32.
- **Runs:** five repetitions of 5 s each, after 1 s of warmup, with implementation order rotated and alternated.
- **Requests:** declare `Content-Length: 0`, so these runs measure responses only, not uploads.
- **Reported values:** the medians of the five runs; client CPU is per response.
- **Not covered:** the review fixes committed after `b7c62b8a` were not measured.
  - They make the response body try buffered input before boxing a read. The harness already calls `try_read` first, so this should not change these runs.
  - They also defer a chunk's closing CRLF on uploads, which these runs do not exercise.

Results:

- [`results/response-frames-11-20261213`](results/response-frames-11-20261213)
- [`results/response-frames-65536-20261213`](results/response-frames-65536-20261213)
- [`results/response-frames-1048576-20261213`](results/response-frames-1048576-20261213)

## Results

| Response | Transport | Concurrency | Requests/s, `main` | Frames | Change | Client CPU, `main` | Frames | Change |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 11 B | TCP | 1 | 159,672 | 164,195 | +2.8% | 3.86 µs | 3.68 µs | −4.8% |
| 11 B | TCP | 32 | 293,532 | 310,591 | +5.8% | 2.79 µs | 2.58 µs | −7.6% |
| 11 B | TLS | 1 | 137,031 | 140,232 | +2.3% | 4.61 µs | 4.43 µs | −4.0% |
| 11 B | TLS | 32 | 236,543 | 249,558 | +5.5% | 3.59 µs | 3.40 µs | −5.3% |
| 64 KiB | TCP | 1 | 77,873 | 81,126 | +4.2% | 7.39 µs | 6.89 µs | −6.8% |
| 64 KiB | TCP | 32 | 138,571 | 151,736 | +9.5% | 6.24 µs | 5.60 µs | −10.3% |
| 64 KiB | TLS | 1 | 37,156 | 37,599 | +1.2% | 15.38 µs | 14.87 µs | −3.3% |
| 64 KiB | TLS | 32 | 66,539 | 69,241 | +4.1% | 13.97 µs | 13.41 µs | −4.0% |
| 1 MiB | TCP | 1 | 15,212 | 18,429 | +21.2% | 56.85 µs | 46.90 µs | −17.5% |
| 1 MiB | TCP | 32 | 14,183 | 16,813 | +18.5% | 57.33 µs | 45.79 µs | −20.1% |
| 1 MiB | TLS | 1 | 5,250 | 5,582 | +6.3% | 170.85 µs | 160.86 µs | −5.8% |
| 1 MiB | TLS | 32 | 5,508 | 5,738 | +4.2% | 168.33 µs | 161.18 µs | −4.2% |

In every case, all five runs of the frames build used less client CPU per response than all five of `main`'s; the ranges do not overlap.

- **Large cleartext responses** cost 17–20% less client CPU at 1 MiB and 7–10% less at 64 KiB. This is consistent with removing the copy from the generator's owned frame into the caller's, and the allocation behind it. Boxing the reads that wait costs less than that copy did.
- **TLS responses** cost 3–6% less, since decryption copies the data regardless, as the design expected.
- **11-byte responses** cost 4–8% less. Their data arrives with the head and is taken without a box; the remaining saving is consistent with removing the generator and its owned frame for each response. The cause is not isolated.
