# A second segment on base-buffer 0.2.0, hana, 2026-12-22 (claim 1c)

Run by `claim1c.sh` from 18:10 to 19:21 under the host's lock, falcon stopped and `falcon: active` afterwards (`claim1c.log`). Five runs alternating, each case in a process of its own, pinned to CPU 3, aligned and default builds; fan-out tables in `tables1c.md` (from `table1c.py r20,at,at0`), bodies and session in `tables1c-regression.md`, `perf stat` counts at 64 KiB to 16 connections in `perf/`.

Builds: `r20`, #130 at `d9dea7c8`; `at`, a body buffer whose own data may precede its given data, on the model's list, whose segments may be owned; `at0`, the same body buffer on the published base-buffer 0.2.0, whose list holds shared bytes only (branch `buffer-model-at0`, which passes base-http's 82 test binaries). Both send a header written for each connection as the body buffer's own data in front of the shared payload: two slices, no handle, no split.

## Fan-out, every case from 2049 bytes, to 1, 16 and 256 connections

| Path | `at0` against one piece | `at` against one piece | `at0` against block and rest |
| --- | --- | --- | --- |
| gathered, aligned | −12% to 0%, none apart slower, 9 apart faster | −7% to +5%, none apart | −43% to −40%, all apart |
| gathered, default | −9% to +3%, none apart slower, 7 apart faster | −6% to +9%, none apart slower | −45% to −39%, all apart |
| base-http1, fixed | −6% to +6%, none apart slower | −4% to +12%, 12 apart slower | −23% to −16%, all apart |
| base-http1, chunked | −5% to +11%, 2 of 60 apart slower | −4% to +9%, 9 apart slower | −24% to −17%, all apart |

At 64 KiB to 16 connections, aligned, gathered: one piece 48.3 [45.9–51.0] ns, `at` 49.2 [46.1–50.0], `at0` 45.9 [45.0–47.9]; adopted, `r20`'s block and rest 78.9 [76.0–81.5], `at0` 45.6 [43.6–48.4]. `perf stat`, a send, one run each: decoded, `r20` 423 instructions and 188 cycles, `at` 459 and 187, `at0` 439 and 179; adopted, `r20` 663 and 309, `at0` 409 and 176.

## Regression checks for `at0`'s body buffer

- **Bodies**, against `main`: all 120 cases overlap, −20% to +6%, the extremes being `respond-owned` at 16 MiB, bimodal in both builds.
- **Session**, against `r20`: of 108 cases none apart slower, 12 apart faster, −11% to +4%.

## Reading

- A header written for each connection, sent as a second slice, costs what one piece does or less, on today's base-buffer, with a body buffer change alone and no interface change.
- The list's `Segment` enum costs about 20 instructions a send (`at` against `at0`), and in the bodies-free fan-out it shows as `at` running slightly above `at0` throughout.
- #130's header machinery is not needed for fan-out's cost: the one-piece path, block and rest, and the framed copy are all matched or beaten by `at0`.
