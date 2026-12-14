# A proxy forwarding through body buffers, after the pool lease fix

[The previous measurement](proxy-body-buffers-64k-20261215.md) repeated with `body-buffers` at `4d6dccac` on base-buffer at `882bc7d`, whose pool lease no longer reclaims its slot each time a buffer that shared nothing empties, by the same method on hana on 2026-12-15. Results: [`results/proxy-body-buffers-pool-20261215`](results/proxy-body-buffers-pool-20261215), without the source archives; the scripts, and `perf stat` of the proxy for heap and pooled storage, are in the bodies benchmark's [record](../bodies/results/hana-body-buffers-pool-20261215).

With heap storage:

| Case (heap) | Concurrency | main µs | buffer-frames µs | vs its main run | body-buffers µs | vs its main run |
|---|---|---|---|---|---|---|
| No bodies, an 11-byte response | 1 | 26.3 (26.2–27.5) | 26.5 (26.2–27.3) | +0.1% | 27.4 (26.1–28.2) | +4.1% |
| No bodies, an 11-byte response | 32 | 14.4 (13.9–14.6) | 14.4 (14.0–14.4) | +1.2% | 14.1 (13.9–14.5) | -2.3% |
| A 1 MiB response | 1 | 385.1 (374.1–402.8) | 384.5 (368.1–408.1) | +1.5% | 396.5 (386.6–402.7) | +3.0% |
| A 1 MiB response | 32 | 418.1 (412.3–424.5) | 420.8 (413.2–423.4) | +0.9% | 426.7 (415.8–427.7) | +2.1% |
| A 1 MiB upload | 1 | 439.3 (435.4–441.2) | 449.5 (443.0–458.5) | +2.2% | 439.6 (434.4–442.8) | +0.1% |
| A 1 MiB upload | 32 | 474.4 (466.5–484.7) | 478.8 (468.1–485.2) | +1.2% | 479.4 (476.2–489.4) | +1.0% |
| A 1 MiB chunked upload | 1 | 677.5 (664.8–687.3) | 676.2 (663.9–686.4) | +2.4% | 670.8 (664.9–680.8) | -1.0% |
| A 1 MiB chunked upload | 32 | 690.1 (687.3–699.5) | 704.4 (694.8–708.9) | +0.2% | 697.3 (685.6–705.5) | +1.1% |
| 64 KiB each way | 1 | 80.8 (79.9–82.8) | 81.8 (80.3–82.9) | +0.5% | 83.0 (82.0–84.1) | +2.8% |
| 64 KiB each way | 32 | 71.4 (71.2–72.0) | 72.2 (71.4–74.7) | -0.0% | 71.6 (71.0–72.4) | +0.3% |

With pooled storage:

| Case (pooled) | Concurrency | main µs | buffer-frames µs | vs its main run | body-buffers µs | vs its main run |
|---|---|---|---|---|---|---|
| No bodies, an 11-byte response | 1 | 26.5 (26.0–26.9) | 26.3 (26.0–27.5) | -0.9% | 26.7 (26.5–27.4) | +0.7% |
| No bodies, an 11-byte response | 32 | 14.5 (14.2–14.8) | 14.7 (14.3–15.4) | +1.9% | 14.2 (14.0–14.6) | -2.2% |
| A 1 MiB response | 1 | 378.2 (373.1–381.5) | 377.9 (374.7–402.6) | -1.2% | 390.4 (378.0–395.5) | +3.2% |
| A 1 MiB response | 32 | 418.1 (414.4–419.8) | 424.3 (414.6–426.8) | +0.4% | 419.8 (418.9–426.3) | +0.4% |
| A 1 MiB upload | 1 | 439.9 (432.9–457.6) | 448.9 (437.9–454.6) | +1.8% | 444.3 (432.1–451.4) | +1.0% |
| A 1 MiB upload | 32 | 476.6 (472.3–479.5) | 481.5 (471.6–494.9) | +0.8% | 467.4 (465.6–471.9) | -1.9% apart |
| A 1 MiB chunked upload | 1 | 658.7 (654.5–671.8) | 671.4 (660.5–684.0) | +1.2% | 669.8 (658.0–690.5) | +1.7% |
| A 1 MiB chunked upload | 32 | 687.6 (683.7–695.8) | 707.7 (689.0–710.2) | +1.8% | 699.0 (689.2–708.0) | +1.7% |
| 64 KiB each way | 1 | 81.1 (79.0–84.6) | 79.3 (78.9–80.2) | -1.3% | 81.7 (81.4–89.4) | +0.7% |
| 64 KiB each way | 32 | 71.5 (70.5–76.7) | 72.5 (72.4–72.7) | +1.8% apart | 73.8 (72.0–76.0) | +3.3% |

- **Heap storage:** −2.3% to +4.1%, all overlapping.
- **Pooled storage:** −2.2% to +3.3%; the cases apart in the previous measurement, 1 MiB uploads at concurrency 1 and 64 KiB each way at concurrency 32, overlap at +1.0% and +3.3%; apart only 1 MiB uploads at concurrency 32, 1.9% less.
- **What pooling costs:** counted by `perf stat` around the proxy, pooled storage runs the same user and kernel instructions per request as heap storage. Its cycles differ by run: for 1 MiB uploads, +4.1% in one set of three runs and −5.0% in another; for 64 KiB each way at concurrency 32, +3–4% in both, with 8% more LLC misses, as the benchmark gives each of 32 connections a pool of its own, where the heap hands the most recently freed block to whichever connection runs next.
