# A proxy forwarding through body buffers, after the 64 KiB fixes

[The previous measurement](proxy-body-buffers-20261215.md) repeated after the 64 KiB round's changes, with `body-buffers` at `4d6dccac` on base-buffer at `923e15b`, by the same method on hana on 2026-12-15. Results: [`results/proxy-body-buffers-64k-20261215`](results/proxy-body-buffers-64k-20261215), without the source archives; the scripts are in the bodies benchmark's [record](../bodies/results/hana-body-buffers-64k-20261215/scripts).

With heap storage:

| Case (heap) | Concurrency | main µs | buffer-frames µs | vs its main run | body-buffers µs | vs its main run |
|---|---|---|---|---|---|---|
| No bodies, an 11-byte response | 1 | 26.6 (26.4–27.4) | 26.3 (26.1–27.3) | -1.6% | 26.4 (26.0–27.1) | -1.0% |
| No bodies, an 11-byte response | 32 | 14.3 (14.1–15.1) | 14.5 (14.2–15.2) | +1.8% | 14.4 (14.1–14.6) | +0.6% |
| A 1 MiB response | 1 | 387.6 (379.0–395.2) | 375.1 (372.9–379.6) | -1.5% | 393.3 (390.3–415.8) | +1.5% |
| A 1 MiB response | 32 | 419.5 (418.4–424.6) | 415.9 (413.3–417.3) | -1.1% | 425.4 (422.2–431.3) | +1.4% |
| A 1 MiB upload | 1 | 436.7 (435.5–446.7) | 446.4 (443.2–458.1) | +1.5% | 436.8 (436.0–442.4) | +0.0% |
| A 1 MiB upload | 32 | 475.8 (466.7–482.8) | 480.6 (466.5–485.5) | +1.1% | 474.2 (466.8–475.6) | -0.3% |
| A 1 MiB chunked upload | 1 | 677.4 (656.5–696.7) | 697.2 (686.1–711.3) | +2.1% | 657.9 (654.1–672.7) | -2.9% |
| A 1 MiB chunked upload | 32 | 691.2 (682.7–722.6) | 722.2 (709.5–749.2) | +2.3% | 700.6 (681.7–714.7) | +1.4% |
| 64 KiB each way | 1 | 80.7 (79.5–82.7) | 82.7 (82.1–83.1) | +1.4% | 82.2 (81.9–84.9) | +1.8% |
| 64 KiB each way | 32 | 71.4 (71.0–72.7) | 74.2 (73.6–75.5) | +0.8% | 72.3 (70.8–72.9) | +1.3% |

With pooled storage:

| Case (pooled) | Concurrency | main µs | buffer-frames µs | vs its main run | body-buffers µs | vs its main run |
|---|---|---|---|---|---|---|
| No bodies, an 11-byte response | 1 | 26.4 (26.0–26.7) | 27.1 (26.0–28.0) | +2.4% | 26.8 (25.9–27.2) | +1.5% |
| No bodies, an 11-byte response | 32 | 14.2 (14.2–14.8) | 14.5 (14.3–15.0) | +1.5% | 14.3 (13.8–14.6) | +0.0% |
| A 1 MiB response | 1 | 400.0 (372.1–404.4) | 390.3 (389.3–392.4) | +1.1% | 386.3 (382.2–405.5) | -3.4% |
| A 1 MiB response | 32 | 415.6 (414.3–424.6) | 422.2 (415.0–426.7) | +0.7% | 420.2 (414.4–429.2) | +1.1% |
| A 1 MiB upload | 1 | 434.8 (432.0–440.7) | 446.0 (444.0–453.4) | +1.9% apart | 444.1 (442.6–450.0) | +2.1% apart |
| A 1 MiB upload | 32 | 475.9 (469.9–484.7) | 475.8 (471.3–485.6) | +1.1% | 470.5 (463.1–475.4) | -1.1% |
| A 1 MiB chunked upload | 1 | 660.4 (649.1–679.9) | 665.3 (659.4–685.8) | -0.9% | 660.7 (653.5–669.8) | +0.0% |
| A 1 MiB chunked upload | 32 | 704.3 (698.0–718.1) | 695.0 (686.8–699.3) | -0.0% | 689.9 (687.3–698.6) | -2.0% |
| 64 KiB each way | 1 | 80.2 (79.1–81.2) | 81.2 (80.2–81.7) | +0.7% | 81.5 (80.8–83.8) | +1.7% |
| 64 KiB each way | 32 | 71.2 (70.4–72.2) | 73.2 (71.8–74.1) | +2.3% | 73.4 (72.4–73.7) | +3.0% apart |

- **Heap storage:** −2.9% to +1.8%, all overlapping.
- **Pooled storage:** −3.4% to +3.0%; apart, 1 MiB uploads at concurrency 1, +2.1%, as `buffer-frames`' +1.9%, and 64 KiB each way at concurrency 32, +3.0%.
