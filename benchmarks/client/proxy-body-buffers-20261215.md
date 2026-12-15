# A proxy forwarding through body buffers, after the small-message fixes

The measurement of [the first body buffers round](proxy-body-buffers-20261214.md) repeated after the fixes the [bodies profiles](../bodies/profiles-body-buffers-20261215.md) describe: the client benchmark's `proxy` role between the `base-open` client and the Hyper origin, against `main` and the reviewed `buffer-frames` branch, with heap storage and with each request's buffer taking its storage from a pool, `PROXY_POOL`.

## Method

As in the first round, on hana with Falcon stopped and the host's benchmark lock held, on 2026-12-14 and 15: the client on CPU 1, the proxy on CPU 2, the origin on CPU 3 and its sibling 7; cleartext, concurrency 1 and 32; five repetitions of 5 s after 1 s of warmup, alternating the two implementations. Release builds with Rust 1.99.1, each tree's sources checked against the local branches by checksum:

- `main` at `0d1ec075`, run again in every measurement as `before-proxy`.
- `buffer-frames` at `acabdb66`, on base-scheduler's `buffers` branch at `f889cb5`.
- `body-buffers` at `3eb0b56b`, on base-buffer at `b4bfb01` and base-scheduler 0.6.8.

The proxy's CPU per forwarded request, the median and range of the five runs, each candidate against the `main` run of its own measurement; the `main` column shows the `body-buffers` measurement's. "Apart" means every run of one build used less CPU than every run of the other. Results: [`results/proxy-body-buffers-20261215`](results/proxy-body-buffers-20261215), without the source archives; the scripts are in the bodies benchmark's [record](../bodies/results/hana-body-buffers-20261215/scripts).

## Results

With heap storage:

| Case (heap) | Concurrency | main µs | buffer-frames µs | vs its main run | body-buffers µs | vs its main run |
|---|---|---|---|---|---|---|
| No bodies, an 11-byte response | 1 | 26.8 (26.2–33.5) | 26.4 (26.0–27.9) | -1.9% | 26.3 (26.2–27.4) | -1.8% |
| No bodies, an 11-byte response | 32 | 14.6 (14.2–14.7) | 14.3 (13.9–14.7) | -0.2% | 13.9 (13.7–14.2) | -4.5% apart |
| A 1 MiB response | 1 | 382.7 (376.3–405.7) | 379.4 (374.9–401.0) | -1.1% | 391.6 (387.1–419.2) | +2.3% |
| A 1 MiB response | 32 | 415.7 (414.9–423.6) | 426.7 (423.0–438.1) | -0.8% | 427.8 (418.6–440.1) | +2.9% |
| A 1 MiB upload | 1 | 440.3 (434.6–446.5) | 458.2 (453.7–465.3) | +0.5% | 445.3 (440.7–451.5) | +1.1% |
| A 1 MiB upload | 32 | 479.1 (467.7–488.2) | 490.7 (484.6–503.8) | +0.5% | 477.5 (470.6–482.6) | -0.3% |
| A 1 MiB chunked upload | 1 | 654.1 (650.6–659.1) | 690.8 (687.3–709.2) | +2.9% | 665.1 (661.6–673.9) | +1.7% apart |
| A 1 MiB chunked upload | 32 | 692.8 (685.2–694.8) | 716.4 (707.8–721.0) | +0.5% | 700.1 (695.0–714.0) | +1.0% apart |
| 64 KiB each way | 1 | 81.9 (79.7–85.1) | 82.7 (81.6–84.5) | +2.0% | 83.8 (83.0–84.4) | +2.4% |
| 64 KiB each way | 32 | 73.0 (71.2–74.2) | 74.4 (71.5–75.2) | +0.8% | 73.7 (73.1–75.1) | +1.0% |

With pooled storage:

| Case (pooled) | Concurrency | main µs | buffer-frames µs | vs its main run | body-buffers µs | vs its main run |
|---|---|---|---|---|---|---|
| No bodies, an 11-byte response | 1 | 26.9 (26.0–27.1) | 27.4 (27.0–28.4) | +0.1% | 26.8 (25.8–27.1) | -0.4% |
| No bodies, an 11-byte response | 32 | 14.5 (14.0–14.7) | 14.6 (14.4–14.9) | +0.2% | 14.0 (13.7–14.1) | -3.4% |
| A 1 MiB response | 1 | 381.2 (369.5–408.4) | 386.0 (380.3–387.7) | +1.0% | 386.4 (384.8–408.6) | +1.4% |
| A 1 MiB response | 32 | 419.3 (413.8–423.7) | 422.0 (415.6–425.0) | +0.6% | 425.6 (421.6–427.2) | +1.5% |
| A 1 MiB upload | 1 | 439.5 (433.5–447.8) | 447.5 (445.9–458.5) | +0.9% | 440.8 (437.3–444.4) | +0.3% |
| A 1 MiB upload | 32 | 471.5 (469.5–477.6) | 482.3 (477.1–488.9) | -0.4% | 474.9 (470.7–478.4) | +0.7% |
| A 1 MiB chunked upload | 1 | 660.2 (655.1–670.3) | 683.3 (663.9–697.2) | +3.8% | 672.5 (660.7–681.0) | +1.9% |
| A 1 MiB chunked upload | 32 | 696.1 (687.4–700.3) | 703.0 (685.0–710.5) | -0.6% | 699.6 (696.8–705.9) | +0.5% |
| 64 KiB each way | 1 | 79.3 (79.1–81.4) | 80.2 (79.2–80.5) | +0.4% | 82.5 (81.2–83.2) | +4.1% |
| 64 KiB each way | 32 | 71.5 (71.1–72.5) | 72.7 (71.9–73.7) | +1.3% | 73.3 (73.0–74.3) | +2.6% apart |

- **Pooled messages,** open after the first round at +1.0% to +5.1% with four cases apart, now cost −3.4% to +4.1%, apart only for 64 KiB each way at concurrency 32, +2.6%. With no bodies, pooled, the cost went from +5.1% apart to −0.4%.
- **Heap storage:** −4.5% to +2.9%; apart, no bodies at concurrency 32 cost 4.5% less, and 1 MiB chunked uploads 1.7% and 1.0% more.
- `buffer-frames`, measured again, costs −1.9% to +3.8%, with overlapping runs.
