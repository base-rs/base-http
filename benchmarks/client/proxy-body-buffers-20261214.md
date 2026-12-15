# A proxy forwarding through body buffers

The proxy of [the earlier proxy measurement](proxy-20261213.md), the client benchmark's `proxy` role between the `base-open` client and the Hyper origin, with bodies read into base-http's `BodyBuffer` with a limit for each read, as [body frames](../../design/body-frames.md) now describe, against `main` and against the reviewed `buffer-frames` branch on base-scheduler's `buffers` branch. The proxy reads each request body into a buffer and writes it upstream with the end each read returned, while it writes the response downstream; with `PROXY_POOL` set, each request's buffer takes its own storage from a pool the connection keeps.

## Method

- **Host:** hana, an Intel Xeon E3-1240 v6, with Falcon stopped and the host's benchmark lock held, on 2026-12-14.
- **Pinning:** the client on CPU 1, the proxy on CPU 2, and the origin on CPU 3 and its sibling 7.
- **Builds:** release builds with Rust 1.99.1, built in one session, each tree's sources checked against the local branches by checksum:
  - `main` at `0d1ec075`, the baseline, run again in every measurement as `before-proxy`.
  - `buffer-frames` at `acabdb66`, on base-scheduler's `buffers` branch at `f889cb5`.
  - `body-buffers` at `5b674f62`, on base-buffer at `1e31961` and base-scheduler 0.6.8.
- **Connections:** cleartext only, at concurrency 1 and 32.
- **Runs:** five repetitions of 5 s each, after 1 s of warmup, the two implementations alternated, for each candidate and storage.
- **Reported values:** the proxy's CPU per forwarded request, the median and range of the five runs. Each candidate is compared with the `main` run of its own measurement; the `main` column shows the `body-buffers` measurement's. "Apart" means every run of one build used less CPU than every run of the other.

Results: [`results/proxy-body-buffers-20261214`](results/proxy-body-buffers-20261214), with the scripts in the bodies benchmark's [record](../bodies/results/hana-body-buffers-20261214/scripts).

## Results

With heap storage:

| Case (heap) | Concurrency | main µs | buffer-frames µs | vs its main run | body-buffers µs | vs its main run |
|---|---|---|---|---|---|---|
| No bodies, an 11-byte response | 1 | 26.6 (26.3–28.1) | 27.2 (26.4–27.8) | +1.8% | 27.2 (26.9–27.9) | +2.1% |
| No bodies, an 11-byte response | 32 | 14.5 (14.0–14.7) | 14.5 (14.3–15.2) | +1.7% | 14.9 (14.8–15.1) | +2.9% apart |
| A 1 MiB response | 1 | 379.2 (376.1–395.4) | 393.8 (384.2–409.9) | +1.2% | 390.6 (386.3–420.3) | +3.0% |
| A 1 MiB response | 32 | 423.8 (417.7–437.8) | 429.9 (421.6–441.5) | +0.1% | 423.3 (417.2–433.3) | -0.1% |
| A 1 MiB upload | 1 | 434.6 (433.9–445.1) | 457.7 (447.9–458.4) | +1.9% | 447.0 (441.9–473.5) | +2.9% |
| A 1 MiB upload | 32 | 475.6 (469.2–480.6) | 490.0 (476.3–507.2) | -0.2% | 480.4 (475.2–483.9) | +1.0% |
| A 1 MiB chunked upload | 1 | 659.5 (654.2–664.4) | 676.0 (662.2–690.3) | +2.5% | 668.5 (658.1–685.6) | +1.4% |
| A 1 MiB chunked upload | 32 | 696.4 (692.0–702.5) | 697.6 (691.9–706.5) | +1.4% | 702.9 (696.1–728.1) | +0.9% |
| 64 KiB each way | 1 | 82.7 (78.4–88.0) | 81.2 (80.0–82.9) | +1.2% | 84.9 (82.7–88.4) | +2.7% |
| 64 KiB each way | 32 | 75.3 (70.8–83.2) | 72.6 (71.3–72.9) | +1.7% | 75.3 (72.5–79.6) | -0.0% |

With pooled storage:

| Case (pooled) | Concurrency | main µs | buffer-frames µs | vs its main run | body-buffers µs | vs its main run |
|---|---|---|---|---|---|---|
| No bodies, an 11-byte response | 1 | 26.5 (26.0–27.1) | 27.7 (27.0–27.8) | +2.0% | 27.9 (27.2–28.1) | +5.1% apart |
| No bodies, an 11-byte response | 32 | 14.5 (14.0–15.0) | 15.0 (14.8–15.2) | +2.4% | 15.1 (14.8–15.6) | +4.2% |
| A 1 MiB response | 1 | 378.8 (374.6–381.0) | 397.5 (384.6–412.3) | +1.2% | 394.9 (392.0–408.0) | +4.2% apart |
| A 1 MiB response | 32 | 416.7 (415.1–418.1) | 431.0 (426.9–439.2) | +0.7% | 424.3 (418.5–432.9) | +1.8% apart |
| A 1 MiB upload | 1 | 438.4 (437.8–451.5) | 458.8 (454.5–467.6) | +0.5% | 446.7 (442.3–449.3) | +1.9% |
| A 1 MiB upload | 32 | 469.8 (468.5–476.9) | 482.8 (478.3–485.6) | -0.4% | 477.4 (469.7–480.0) | +1.6% |
| A 1 MiB chunked upload | 1 | 664.9 (647.3–681.7) | 685.4 (671.3–695.7) | +2.3% | 675.4 (665.3–694.6) | +1.6% |
| A 1 MiB chunked upload | 32 | 689.4 (684.4–707.6) | 709.6 (698.9–720.3) | +1.5% | 700.9 (694.8–706.7) | +1.7% |
| 64 KiB each way | 1 | 80.8 (78.9–81.4) | 83.5 (81.0–83.9) | +1.1% | 81.6 (81.0–82.3) | +1.0% |
| 64 KiB each way | 32 | 71.3 (71.1–71.9) | 75.2 (73.9–75.7) | +1.9% | 73.0 (72.4–74.1) | +2.4% apart |

- **Heap storage:** both candidates cost the same as `main`, within −0.2% to +3.0%, with overlapping runs, except `body-buffers` with no bodies at concurrency 32, +2.9%, apart.
- **Pooled storage:** `body-buffers` costs +1.0% to +5.1%; with runs apart, no bodies at concurrency 1, +5.1%, 1 MiB responses, +4.2% and +1.8%, and 64 KiB each way at concurrency 32, +2.4%. `buffer-frames` costs −0.4% to +2.4%, with overlapping runs. These are open: the per-message cost the bodies benchmark shows for small responses is the likely share, not isolated.
- **Chunked uploads of 1 MiB,** open after the previous round, cost the same as `main` with both candidates, +0.9% to +2.5%, with overlapping runs.
