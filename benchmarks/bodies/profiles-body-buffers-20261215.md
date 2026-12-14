# Profiles: body buffers' small-message costs, hana, 2026-12-14 and 15

The first body buffers round, in the [readme](readme.md#results-body-buffers-hana-2026-12-14), left small messages and small pieces 5–21% slower than `main`. This is what profiling found, and what changed. The raw `perf.data` files stay on hana; the scripts are in [`results/hana-body-buffers-20261215/scripts`](results/hana-body-buffers-20261215/scripts).

## Method

- **Builds.** `main`, `buffer-frames` and `body-buffers`, each built with `RUSTFLAGS="-C force-frame-pointers=yes"` and the benchmark's `debug = 1`, the same flags for all, into a target directory of their own, after checking each tree's sources against the local branches by checksum.
- **Runs.** On hana, under the host's benchmark lock, pinned to CPU 3, with falcon stopped by a script that restarts it however it exits.
- **Samples.**
  - `perf record -g` of cycles at 2,999 Hz.
  - `perf record -e instructions:u -c 1500007` for user instructions. The kernel had lowered `perf_event_max_sample_rate` to 3,000, which throttled shorter periods: at 20,011 and 100,003 instructions most samples were lost.
  - `perf record -e cycles:u` at the same period.
- **Counts.** `perf stat` of user instructions and cycles, instruction-cache misses and branch misses, per unit of each case.
- **Comparison.** Samples per symbol scaled to a unit of work (`insn.py`), compared across the three builds. Hot functions annotated with `perf annotate`. Each fix checked by its exact instruction count, which repeats from run to run, rather than by single timed runs, which vary by 3–5% on hana.

## Causes and fixes

Instruction counts below are user instructions per unit from `perf stat`. Sample figures are scaled samples per unit; read them only relative to each other.

1. **A small given chunk was handled as a segment of its own, then copied anyway.** For a 1 KiB response, `BufferedBody` cloned its 64-byte `SharedBytes` into the writer's list. The writer then copied it after the head, and advanced, truncated and dropped the list entry. Against `main`'s single copy into its fused frame, samples showed:
   - `BodyBuffer::give` +40;
   - `StreamBuffer::extend` 51 against `Frame::extend`'s 26;
   - libc's copy +43;
   - `VecDeque` iteration, truncation and the drop +16.

   For 64-byte channel writes, each piece became a list entry and a slice of the batch's vectored write. The slices spilled the `SmallVec` (`reserve_one_unchecked`, `realloc`), and each piece was dropped after the write.

   **Fixes:**
   - `BodyBuffer::give` copies data of at most 1 KiB, or of the read size if smaller, into its own storage. A body holding its chunks gives a small part by reference, without cloning a handle.
   - The HTTP/1 writer reads a ready body of a known length of at most 1 KiB straight after the head, which the buffer then copies once.
   - 1 KiB static responses: 4,512 → 4,279 instructions.
2. **The head-only send went through a separate future.** `send_pending` called `send_all`, then `discard_batch` reset state already clear. With `flush`, this took 128 samples against `main`'s 89. **Fix:** the head is written in a loop within `send_pending`, advancing past what each write takes, and the batch is discarded only after a failure. 4,279 → 4,168 instructions.
3. **Hot base-buffer methods were not inlinable across crates.** These were `SharedBytesList::advance`, `clear` and `take_front`, and `StreamBuffer::extend`, `clear`, `reserve` and `take_front`; base-http's `BodyBuffer::take_front` and the writer's read check had the same problem. **Fix:** marked `#[inline]`. Results:
   - 1 KiB static responses: 4,097 instructions, against `main`'s 4,126.
   - Instruction-cache misses per response: 66.8 → 10.8, against `main`'s 18.4.
4. **Store-forwarding stalls on 64-byte `SharedBytes` passed through layers.** Annotated cycle samples put 45–78% of a function's samples on the first 16-byte load of a `SharedBytes` its caller had just stored. These functions were `BodyBuffer::give` and `BodyBuffer::take_front`, which takes from `StreamBuffer::take_front` and `SharedBytesList::take_front`. For 64-byte channel writes, the `take_front` layers took 63M cycles per unit against `main`'s 6M for `Frame::take_piece`. **Fix:** inlining the layers (item 3), so the value is built where it ends up.
5. **A block its handle held alone still paid an atomic decrement.** The producer copies each 64-byte piece into a block of its own, and `Block::drop` was 26.8M cycles per unit. **Fix:** a handle that the count shows alone frees after an acquire load. A shared one decrements with acquire-release ordering.

   With items 1, 3, 4 and 5, 64-byte channel writes ran 1,526M instructions, against 1,690M before and `main`'s 1,550M; cycles went from +21% to +1–2%.
6. **A buffer created for each request allocated its whole read size.** A fresh `StreamBuffer` asked for room for a 1 KiB body allocated 16 KiB, past malloc's per-thread cache, while `main`'s vector allocated what was asked. It also took the general path through `make_room`, `reclaim` and `relocate`: 176 samples against `main`'s 86, and libc +106. **Fix:** a buffer's first storage holds what its first use asks for, and a buffer without storage allocates directly. Later growth is unchanged, at least the read size. Requests with a new buffer each: 4,647 → 4,429 instructions, against `main`'s 4,364.
7. **One-segment batches.** Dropping a whole list went through `VecDeque::truncate`, out of line; it now pops. `batch_slices` pushes a single-segment body without walking the segments. 64 KiB static responses: 4,447 → 4,288 instructions, against `main`'s 4,121.

## Left

- **64 KiB responses** still run 3.4–3.9% more instructions than `main`. That comes from the given segment's handle (a clone, a list push and pop) and from `Read`, 88 bytes because `End` holds its `Fields` inline, moved through the read and its check. Owned 64 KiB responses cost 5.3% more than both `main` and `buffer-frames`, apart; profiling has not explained why.
- **Forwarding a `Content-Length` body** runs 17.7% more instructions than `main` but no more cycles, since copying 64 MiB dominates.
- **1 MiB responses** lost the first round's 2.7–4.4% margin over the new build. The first storage's size moves them: with the read size as first storage again, they recover and 64 KiB responses cost 5.4–7.5% more, all apart. `perf stat` counts the same instructions, cycles, and cache and TLB misses for 1 MiB responses in all three builds, so where the storage lies affects the timed process's 1 MiB copy, not work per message. It is not isolated.
