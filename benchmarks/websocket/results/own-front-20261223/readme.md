# Own data in front of given data, hana, 2026-12-22 to 23

Run by [`run23.sh`](run23.sh) from 22:36 to 00:39 under the host's lock, falcon stopped while measuring and `falcon: active` afterwards ([`run23.log`](run23.log)); five runs alternating, each case in a process of its own, pinned to CPU 3. A ZFS scrub's kernel threads (`dsl_scan_iss`, `z_rd_int`) ran throughout, off CPU 3; every comparison is within the same run, which controls for them. Tables in [`tables.md`](tables.md), from [`table23.py`](table23.py).

Builds: `new`, `984dd629`, own data in front of given data with #130's header machinery removed, and `newb` by `decode_messages`; `head`, #130's merged head `9ec338b3` with the same benchmark harness, and `headb`; `main` and `r12`, the builds of earlier rounds, for the session table, and `main`'s copy for fan-out.

- **Fan-out over 1 KiB**, every mode, to 1, 16 and 256 connections: no allocation for any connection; gathered 10–51% less than `head`, 12–19% less than `head`'s one-piece `shared`; through base-http1's writer, fixed, 1–28% less, and chunked 1–26% less, none slower.
- **Fan-out of 1 KiB or less, gathered**, copied after the header in every build: 2–13% more than `head`, apart in 56 of 72 cases, aligned and default, with no allocation; through base-http1's writer, −5% to +3%, one case apart, +2.3%.
- **Bodies**, with and without a pool, aligned and default: all 120 cases overlap `head`.
- **Session**: aligned, −5.3% to +1.9% against `head`, none apart slower; default, `decode_messages` on fragmented text of 16 bytes to 1 KiB 0.8–3.9% more than `headb`, apart, and text kept of 125 bytes 2.3%, the rest overlapping or faster; nothing slower than `main`.
