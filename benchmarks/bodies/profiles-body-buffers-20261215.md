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

## The 64 KiB round

The user asked on 2026-12-15 for one more round on 64 KiB responses, which ran 3.4–3.9% more instructions than `main` and owned ones 5.1% more time than `buffer-frames`. The same method, instructions per response for static, shared and owned 64 KiB responses:

| Change | Static | Owned | `main` static / owned |
|---|---|---|---|
| Before the round | 4,288 | 4,836 | 4,121 / 4,650 |
| An end's trailers behind a box, so `Read` is 24 bytes, not 88 | 4,301 | 4,836 | |
| `SharedBytesList` keeps its first segment inline | 4,208 | 4,766 | |
| A buffered body of one chunk built directly, not through `new`'s iterator | 4,186 | 4,705 | 4,125 / 4,648 |

- **Boxing the trailers** left 64 KiB responses unchanged, so `Read`'s size was not their cost; it did cut every read: 64-byte channel writes from 1,526M to 1,471M instructions per unit, below `main`'s 1,550M, and chunked 8 KiB reads from 15.10M to 14.89M.
- **The inline first segment.** Samples put a third of `BufferedBody::try_read` on the queue's `push_back` of the 64-byte handle and a tenth of `discard_batch` on its pop. A list of one segment, a response's single chunk, now never touches its queue. 4 KiB channel writes also drop from 47.0M to 44.9M instructions.
- **Building a one-chunk body.** `BufferedBody::from(Vec)` ran 92 sampled instructions against `main`'s 41, through the iterator in `new`, moving the 64-byte handle; `buffer-frames` ran 98, so this was the owned gap to it in instructions.
- **Not kept:** emptying without reading the block's header for its capacity changed nothing measurable, the header being in cache, and was reverted.
- **Left:** about 1.5% more instructions than `main`, spread over the read, its check, the send and the discard, none above 2% of a response. The owned case's remaining time is placement: run alone, its case takes 2,768–2,826 ns against `main`'s 2,697–2,806 and `buffer-frames`' 3,081–3,110, with the same cache, LLC and TLB misses, while in the full benchmark, after the cases before it, it is 7.1% slower than `main`, apart.

## The placement and pool round

The user asked on 2026-12-15 to isolate the owned 64 KiB responses' placement effect rather than assume it, and to profile the pooled cases left apart: 64-byte channel writes and two proxy cases. The diagnostics ran in copies of the trees whose benchmark filter accepts alternatives separated by commas, and whose client benchmark can run the proxy under `perf` ([`diagnostic.patch`](results/hana-body-buffers-pool-20261215/scripts/diagnostic.patch)); the measured trees are unchanged.

### Owned 64 KiB responses

- **Which case before them.** Run after each earlier case alone, three runs each ([results](results/hana-body-buffers-pool-20261215/placement/after-each-case)):
  - after `read-chunked-64k`, `body-buffers` costs 13.5% more than `main`;
  - after `small-length-kept`, `body-buffers` costs 11.0% less than `main`;
  - after the 1 KiB responses, the two are level;
  - with nothing before, `body-buffers` is 2.9% more, overlapping;
  - after every earlier case, it is 4.3% more.
  
  Neither build is consistently slower: the case before decides.
- **Not the dynamic mmap threshold, nor trimming.** A 64 KiB body is below glibc's 128 KiB threshold, and the benchmark disables trimming. With `MALLOC_MMAP_THRESHOLD_` fixed, which stops the threshold adapting, the effect stays: +15.8% after `read-chunked-64k`. Both builds make the same `mmap`, `munmap`, `mremap` and `brk` calls, none per response, and the same page faults. `MALLOC_TOP_PAD_` of 64 MiB reshuffles which build wins. Under jemalloc, preloaded as a diagnostic, the two are within ±5% after every case before, and `body-buffers` 3.0% faster after all of them ([results](results/hana-body-buffers-pool-20261215/placement/allocators)).
- **The mechanism: 4K aliasing in the sink's copy of the application's body.** Counted with `ld_blocks_partial.address_alias`, net of the case before, per response:

  | Case before | `main` | `body-buffers` |
  |---|---|---|
  | None | 89 | 74 |
  | `read-chunked-64k` | 2,221 | 4,116 |
  | `small-length-kept` | 38 | 70 |

  `body-buffers` is 13.5% slower in the second, with L1, LLC and TLB misses alike. The body is a `Vec` the benchmark allocates for each response. glibc places it where the cases before left free space, and when its address and the sink's destination agree modulo 4 KiB, the copy's loads wait on its stores. `main`'s 12.4% loss after `small-length-kept`, with little aliasing, is not explained, and shows the layout matters both ways.
- **No principled fix in the library.** The aliased allocation is the application's body, not storage the library sizes or keeps; each build's own allocations only shift where it lands. Steering it, by padding or by global malloc settings, would tune the benchmark's layout, not the library. `main` is not immune but placed luckily after the full sequence. Measured each in a process of its own, owned, shared and static 64 KiB responses cost 1.9%, 2.6% and 0.5% more than `main`, overlapping.

### Pooled 64-byte channel writes

Pooled against heap, `body-buffers` ran 24M more cycles per unit. Of them, 23M were `StreamBuffer::emptied_slowly` → `reclaim` → `BufferLease::reclaim`: the producer's buffer empties after every 64-byte piece, and a pool lease always took the slow way, reclaiming its slot with an atomic check of its views. A lease covers its slot from `split`, so with nothing split from it, `split` being 0, and not lent, `end` being the slot's size, it still holds the whole slot: emptying can start again at the front without asking the lease, as the heap block's fast path does. After the fix, pooled 64-byte writes run 802M cycles per unit against heap's 801M and `main`'s 805M.

### The pooled proxy cases

The proxy run under `perf`, before and after the lease fix, heap and pooled:
- **Instructions.** Pooled storage runs no more user instructions per request than heap: −0.4% to −6.3%. The lease's `reclaim` was the one pool path among them, at most 275 sampled instructions of 53,000, and the fix removes it.
- **Cycles.** `perf stat` around the proxy counts the same user and kernel instructions both ways. Cycles move from run to run: for 1 MiB uploads at concurrency 1, +4.1% in one set and −5.0% in another. For 64 KiB each way at concurrency 32, pooled is +3–4% in both sets, with 8% more LLC misses, since the benchmark gives each of 32 connections a pool of its own, where the heap hands the most recently freed block to whichever connection runs next.

That is the benchmark's arrangement of pools, not a library path. Re-measured, both cases overlap `main`.
