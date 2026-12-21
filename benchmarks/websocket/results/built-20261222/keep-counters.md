# Keeping a message: hana's counters for each arrangement of the framed copy

`perf stat -e instructions:u,cycles:u,ld_blocks.store_forward:u` over the
session benchmark's process, per message, on hana, 2026-12-22, unaligned
builds. `e2fca534` copies every message the input does not share plainly;
`1dd35a14` adds the empty cell; the next three copy a data message of more
than 1 KiB the input does not share with its header (`copy_framed`), nested in
the test for 512 bytes (`fc92da78`), as a separate test after the shared path,
and, as this branch does, in one out-of-line call returning what it kept or
nothing (`f7d57475`).

| build | case | instructions | cycles | store-forward blocks |
| --- | --- | --- | --- | --- |
| e2fca534 | binary-kept/16 | 380.5 | 134.4 | 2.93 |
| 1dd35a14 | binary-kept/16 | 380.4 | 129.9 | 3.06 |
| nested (fc92da78) | binary-kept/16 | 378.5 | 146.3 | 4.68 |
| separate test | binary-kept/16 | 382.5 | 142.4 | 4.23 |
| one call (f7d57475) | binary-kept/16 | 374.5 | 131.9 | 3.11 |
| e2fca534 | text-kept/16 | 408.6 | 140.3 | 2.87 |
| nested (fc92da78) | text-kept/16 | 406.6 | 152.0 | 3.45 |
| one call (f7d57475) | text-kept/16 | 402.6 | 137.5 | 2.93 |
| e2fca534 | binary-kept/125 | 483.5 | 198.0 | 2.87 |
| nested (fc92da78) | binary-kept/125 | 481.5 | 204.8 | 3.08 |
| one call (f7d57475) | binary-kept/125 | 477.5 | 197.3 | 2.79 |
| e2fca534 | binary-kept/1024 | 851.7 | 520.9 | 3.23 |
| 1dd35a14 | binary-kept/1024 | 851.7 | 518.3 | 3.24 |
| one call (f7d57475) | binary-kept/1024 | 875.8 | 531.4 | 3.23 |
| 1dd35a14 | binary-kept/16384 | 5,674.9 | 7,504.9 | 7.91 |
| one call (f7d57475) | binary-kept/16384 | 5,894.9 | 7,823.7 | 5.79 |
| 1dd35a14 | text-kept/65536 | 25,006.7 | 29,104.9 | 12.81 |
| one call (f7d57475) | text-kept/65536 | 25,029.3 | 29,330.8 | 13.26 |

The one call costs a keep of 512 bytes to 1 KiB about 24 instructions over
`1dd35a14`, as the binary-kept/1024 rows show. Over 1 KiB, a message the input
does not share, as the 16 KiB ones here are not, takes the framed copy, a
vector and the `Arc` that keeps it, two allocations where `1dd35a14` made one,
which accounts for the 220 more instructions at 16 KiB.
