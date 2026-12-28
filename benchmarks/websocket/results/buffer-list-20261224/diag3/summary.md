# The 125-byte gathered fan-out stall, hana, 2026-12-24 16:16–16:24

> Corrected on 2026-12-28: `FANOUT_SHIFT` moved nothing, so the shifts below did not move the data; see [the correction](../readme.md#correction-2026-12-28).

base-buffer f0896c7 with base-http 71b05d41 (new), base-http main 0.5 (main),
and two scratch copies of new: `#[repr(align(64))]` on `BufferList`, 256
bytes (al), and base-buffer's block `Header` aligned to 64, so every block's
storage starts on 64 bytes (blk). Pinned to CPU 3, falcon and jellyfin
stopped. Tables in [tables.md](tables.md); counts in [results](results), symbol
profiles in [samples](samples), the copy's operands in [regs](regs), and the
scratch changes in [scratch.patch](scratch.patch).

## What stalls

Precise cycles (`cycles:pp`) on shared 125 bytes to one connection,
unshifted, aligned build with line tables: new spends 53% of its samples on
one instruction of glibc's memmove for 64 to 128 bytes, its first 32-byte
store, `vmovdqu %ymm0,(%rdi)` at libc+0x17641d, waiting on the copy; main
spends about 4% in libc. With rsi, rdi and rdx sampled (`--user-regs`), the
copy is the 125-byte payload: in new from page offset 0xf60 (the shared
payload) to 0xff2 (the connection's own block, just after it in the heap,
after the 2-byte frame header), so the frame, 0xff0 to 0x106e, and that first
store, 0xff2 to 0x1011, cross a 4 KiB page. In main the copy goes to page
offset 0x112; with new shifted 528 bytes, to 0x012; neither crosses a page,
and both are level. Sampled: main 24.6 ns, new 32.8, new shifted 24.9.

## 64-byte alignment

Both remove the stall at the unshifted placement in the aligned build, by
moving the block rather than by keeping frames off page boundaries, and both
cost elsewhere:

- al: aligned build within +1.7% to +2.4% of main to one connection, level to
  16; default build +4.3% to +6.7% to one connection, and +11% to +12%
  against new at the 528-byte shift, where new was level.
- blk: aligned build +2% to +3% to one connection and 12% to 14% faster than
  main to 16; default build level but direct, +4.2% to one connection and
  +7.5% to 16, and +3% to +9% against new at the 528-byte shift.
