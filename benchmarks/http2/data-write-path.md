# HTTP/2's DATA write path

How base-http2 writes DATA frames, measured on 2026-12-27. The user's decisions of that day are in the [HTTP/2 design](../../design/http2.md#protocol-core-and-connection-driver) and in [available data, promised](../../design/body-frames.md#available-data-promised).

## What is written

Every frame's header is written before its payload, once the payload's size is known. The connection chooses a DATA frame's size under its lock: the least of what the body has, the peer's frame size, and both windows. The payload then reaches the output in one of two ways.

1. **Path 1, in place.** The body has said what its next `try_read` adds, through `ReadableBody::available`. The connection writes the header, and the body appends exactly that many bytes after it, in the output (`Connection::send_data_exact`). A read that breaks its promise has its frame removed and its stream reset with `INTERNAL_ERROR`.
2. **Path 2, staged.** For any other body, the body reads into a list of the stream's own outside the lock. The payload then moves after the header with `BufferList::append_from` (`Connection::send_data_from`): shared data as handles, and own data copied when it is small, when sharing it would pin a large storage, or when its storage cannot be shared.

A frame looks its stream up once, and again only when the frame ends the stream. Before this, held headers were filled in after the payload and the stream was looked up four times.

## Upstream

| | Header | Payload copies |
| --- | --- | --- |
| nghttp2 v1.72.0 | Headroom in one framebuf, packed after the payload is read. With `NO_COPY`, the read callback returns a length, then `send_data_callback` gets the header and the length. | 1 into the framebuf, or 0 with `NO_COPY` (nghttpd `pread`s after the header into its write buffer). |
| h2o master `52a3476` | 9 bytes reserved in the write buffer, filled after the payload. | Always 1. |
| Envoy v1.40.2 / oghttp2 | `OnReadyToSendDataForStream(id, max)` returns `{length, end}`, then `SendDataFrame(id, header, length)`; the header is a slice of its own. | 0 in cleartext; at least 1 allocation a frame. |
| Rust `h2` 0.4.21 | Written into the write buffer once the size is known, the payload chained after it. | 0 from 256 B, but one chained frame in flight per flush. |
| Go x/net v0.62.0 | A placeholder in the framer's buffer, filled at the end. | 2–3. |

The implementations that move payloads without copying all know a frame's size before its header, and never fill one in afterwards. The implementations that hold a header copy the payload into one flat buffer, so nothing can move the header. A `BufferList` keeps a shared payload as a segment of its own, so a read that lends the list's room would move a held header. The versions above are those the evaluation read, on 2026-12-27.

## Whole frames

`crates/http2/examples/frames.rs` sends DATA frames through a `Connection` and writes them as the driver does: up to 64 I/O slices, then advance. It reports instructions per frame with `perf stat -e instructions:u`, (N frames − 0 frames) / N with N = 96,000. Counts repeat exactly between runs. They were taken on aiko under `flock /tmp/base-benchmark-host.lock`.

The bodies:

- **append** gives one shared chunk a read, as `BufferedBody` does;
- **lend** gives a chunk 4 bytes short, then writes 4 bytes through `own_mut`, as a read lending the list's room does;
- **spare** reads into the list's own room with `spare_up_to` and `filled`, as HTTP/1 bodies and relays do.

Instructions per frame at 16 frames a write, with allocations per frame where there are any. "Before" is base-http2 `6df9f5a7` (staged, with a held header), as counted by the evaluation's harness on simplify-held:

| Body | Size | Before | Path 1 | Path 2 |
| --- | --- | ---: | ---: | ---: |
| append | 256 B | 863 | 321 | 458 |
| append | 4 KiB, 16 KiB | 971 | 436 | 501 |
| lend | 256 B | 919 | 365 | 502 |
| lend | 4 KiB, 16 KiB | 1,123 | 938, 1 alloc | 652 |
| spare | 256 B | 854 | 307 | 440 |
| spare | 4 KiB | 1,918, 1 alloc | 510 | 853 |
| spare | 16 KiB | 2,895, 0.94 alloc | 1,086 | 2,448, 0.94 alloc |

At one frame a write, path 1 costs 605, 631 and 631 for appending bodies, and path 2 742, 697 and 697.

- **Lending bodies belong on path 2.** Read in place, their `own_mut` moves the output's own data, the header among it, into a segment of its own: one allocation a frame.
- **A 16 KiB read into a staged list's own room is shared out.** The stream buffer's sharing rule sends it as a handle, and the staged list then needs new storage. Path 1 avoids this; a relay that can't say what it has still pays it.
- **The evaluation's prototype counted more.** It had 382 and 500 for appending bodies on path 1, and 822 and 863 on path 2. Path 2 now has the single lookup too. `append_from` also copies own data into the destination's own storage where taking it would copy, rather than into a block of its own, which is why the 4 KiB spare body costs 853 and no allocation on path 2, against the prototype's 1,828 and one.

## End to end

`crates/server/examples/http2_bench.rs` serves HTTP/2 by prior knowledge from one worker, pinned to CPU 2. `/small` answers "Hello, world!" and `/large` 64 KiB, each one shared chunk of a `BufferedBody`, so both take path 1. h2load 1.71 runs pinned to CPUs 4–7 with `-c 16 -t 4`: `-m 32` and 2,000,000 requests for `/small`, `-m 4` and 400,000 for `/large`, after a warm-up of a fifth as many. `perf stat` counts the server's `instructions:u` and task clock during the measured run. These are medians of three interleaved rounds, on aiko under `flock /tmp/base-benchmark-host.lock`, on 2026-12-27.

Other agents' tests were running on the host throughout (load 7.8–12.8, one of them on CPU 7), so requests per second vary by up to 15% between rounds. Instructions per request repeat within 0.5%. "Before" is `6df9f5a7`'s pump, from the evaluation's build.

| Server | 13 B: req/s | 13 B: instructions/req | 64 KiB: req/s | 64 KiB: instructions/req |
| --- | ---: | ---: | ---: | ---: |
| Base before | 771k | 15,741 | 115.1k | 27,757 |
| Base now | 779k | 15,154 | 117.5k | 26,039 |
| nghttpd 1.71 (nghttp2) | 1,391k | 11,075 | 159.1k | 14,585 |
| hyper 1.12 / `h2` 0.4.21 | 522k | 24,858 | 96.1k | 33,215 |

- **Instructions.** The write path takes 3.7% of the instructions off a small response and 6.2% off a 64 KiB response, as the evaluation's prototype with one lookup did (15,136 and 26,098).
- **Requests per second.** They rise 1–2%, within this host's noise.
- **The gap to nghttpd.** It remains 1.4× in instructions on small responses and 1.8× on large ones, and it isn't in DATA framing.
