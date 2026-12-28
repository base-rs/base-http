# Built 16 bytes and the remaining session misses, hana, 2026-12-24 21:51–22:07

> Corrected on 2026-12-28: `FANOUT_SHIFT` moved nothing, so the shifts below did not move the data; see [the correction](../readme.md#correction-2026-12-28).

base-buffer f0896c7 with base-http 71b05d41 (new), base-http main 0.5 (main) and main with only the held branch's WebSocket crate (mainws). Run by [`diag4.sh`](diag4.sh) under the host's lock, pinned to CPU 3, falcon and jellyfin stopped while measuring and both active afterwards ([`run.log`](run.log)); three alternating runs, each case and each group of three events, with cycles and instructions, in a process of its own; every event counted 100% of the time. Tables in [`tables.md`](tables.md), made by [`tables.py`](tables.py); counts in [results](results); precise samples' symbol profiles and the copies' operands in [regs](regs).

## Built 16 bytes, gathered, per send, main → new

| Build | Connections | Placements | ns | Cycles | Instructions | Uops from the legacy decoders |
| --- | --- | --- | --- | --- | --- | --- |
| aligned | 1 | the harness's own and shifts 0, 1040, 1552, 2576 | 21.5–21.6 → 22.2–22.3 | +1.8 to +3.1 | 311 → 304 | 11 → 34 |
| aligned | 16 | shifts 0, 1040, 1552, 2576 | 18.1–18.3 → 18.8–19.0 | +2.4 to +4.3 | 253 → 247 | 11–12 → 32–33 |
| aligned | 16 | the harness's own | 18.9 → 18.2 | −1.8 | 253 → 247 | 11 → 33 |
| default | 1 | every one | 23.6–23.8 → 22.0–22.3 | −5.5 to −6.6 | 306 → 294 | 111–114 → 67–69 |
| default | 16 | every one | 19.6–20.0 → 18.2–18.6 | −5.5 to −6.7 | 250 → 239 | 86 → 58–63 |

At every placement new makes 2 more stores and 4 fewer loads a send to one connection, and about one more store to 16, with split loads and stores, store-forwarding blocks and memory stalls barely moving. new is slower than main in the aligned build at every swept placement and faster in the default build at every one, with fewer instructions in both; the extra cycles in the aligned build come with about 22 more uops a send from the legacy decoders, as main's extra cycles in the default build come with 23–47 more. That is consistent with code placement, which each build's alignment changes, rather than with the data's, which the shifts change, or with more work; it is not isolated. Precise cycles at shift 2576, to 16 connections, aligned, put the most samples in both builds on the same instruction of `Encoder::data`, identical in both, a load of the frame header it has just built on the stack, with more of them in new; register samples show one connection's 18-byte frame there starting at page offset 0xff0, crossing a page, which main's samples do not show; a slowdown at every placement, reversed in the default build, is not explained by one crossing at one. The sampled binaries are not kept, so the instruction named is as read from them at the time.

## Session, per message, main / mainws / new

Instruction counts are within 0.3% of main's in every case, and fewer but for fragmented text of 16 KiB, 0.15% more; binary of 64 KiB by `decode_messages` is 0.25% fewer, fragmented text of 125 bytes by `decode_messages` 0.18% fewer and fragmented 16 bytes by `decode_messages` 0.13% fewer.

- Default, fragmented 16 bytes by `decode_messages`: 55.3 / 55.9 / 57.4 ns; new 7.5 cycles over main, with 31 more uops from the legacy decoders than main and mainws, and 31 fewer from the uop cache.
- Default, fragmented 125 bytes by `decode_messages`: 72.8 / 74.6 / 75.7 ns; new 13 cycles over main and 6 over mainws, with 34 more uops from the legacy decoders than main and 64 fewer than mainws, and 3 more cycles switching to them.
- Aligned, the misses of the round's last three runs: fragmented text of 125 bytes by `decode_messages`, 73.6 / 73.2 / 74.5 ns, with 63 more uops from the legacy decoders and 5 more cycles switching to them; fragmented text of 1 KiB by `decode_messages`, 149.9 / 149.0 / 152.7 ns, 10 cycles more, with no more uops from the legacy decoders; binary of 64 KiB, binary kept of 1 MiB, fragmented of 1 KiB, fragmented text of 1 MiB and of 16 KiB within 0.3% of main; mixed text of 64 KiB 8.8% less, with fewer uops from the legacy decoders.
