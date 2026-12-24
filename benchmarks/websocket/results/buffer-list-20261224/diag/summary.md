# Diagnostic counts, hana, 2026-12-24 15:07–15:22, base-buffer f0896c7 with base-http 71b05d41

Per send (fan-out) or per message (session), medians of three rounds, each case's seven groups of events in processes of their own, pinned to CPU 3, falcon and jellyfin stopped; every event counted 100% of the time. Full tables in [tables.md](tables.md); raw counts in [results](results).

Cycles against main, and the counters that move with them:

```
fanout aligned adopted-125-1           new    ns +5.3  cycles +21.53  instr -6.93  split ld -1.00  split st +0.00  st-fwd blk +0.00  4K alias -2.99  MITE uops +15.00  DSB→MITE cyc +2.20  stall cyc +17.66  resource stall cyc +19.72
fanout aligned adopted-125-16          new    ns +2.2  cycles +10.39  instr -6.02  split ld +0.00  split st +0.00  st-fwd blk -0.01  4K alias +0.17  MITE uops +11.60  DSB→MITE cyc +0.69  stall cyc +4.92  resource stall cyc +10.01
fanout aligned assembled-125-1         new    ns +0.5  cycles +1.79  instr -6.99  split ld -1.00  split st +0.00  st-fwd blk +0.00  4K alias -1.80  MITE uops +17.14  DSB→MITE cyc +1.42  stall cyc +2.61  resource stall cyc +3.94
fanout aligned assembled-125-16        new    ns +1.2  cycles +5.53  instr -6.05  split ld +0.00  split st -0.00  st-fwd blk +0.02  4K alias +0.79  MITE uops +14.82  DSB→MITE cyc -0.41  stall cyc +1.75  resource stall cyc +3.67
fanout aligned built-125-1             new    ns +0.4  cycles +1.91  instr -7.00  split ld +1.00  split st +0.00  st-fwd blk +0.00  4K alias -8.98  MITE uops +17.61  DSB→MITE cyc +1.54  stall cyc +1.32  resource stall cyc +3.79
fanout aligned built-125-16            new    ns +1.8  cycles +7.61  instr -6.04  split ld +0.00  split st +0.00  st-fwd blk +0.01  4K alias -0.59  MITE uops +13.31  DSB→MITE cyc +1.05  stall cyc +5.77  resource stall cyc +9.11
fanout aligned direct-125-1            new    ns +5.3  cycles +20.64  instr -5.93  split ld -1.00  split st +0.00  st-fwd blk -0.00  4K alias -0.00  MITE uops -0.10  DSB→MITE cyc -0.47  stall cyc +10.42  resource stall cyc +20.69
fanout aligned direct-125-16           new    ns +1.9  cycles +7.66  instr -5.04  split ld +0.00  split st +0.00  st-fwd blk +0.00  4K alias +1.11  MITE uops -17.18  DSB→MITE cyc +0.31  stall cyc +5.41  resource stall cyc +9.94
fanout aligned shared-125-1            new    ns +5.1  cycles +20.83  instr -6.94  split ld -1.00  split st +0.00  st-fwd blk +0.00  4K alias +2.94  MITE uops +17.63  DSB→MITE cyc +2.11  stall cyc +16.33  resource stall cyc +18.79
fanout aligned shared-125-16           new    ns +2.4  cycles +10.63  instr -6.02  split ld +0.00  split st +0.00  st-fwd blk -0.00  4K alias +4.46  MITE uops +13.29  DSB→MITE cyc +0.16  stall cyc +7.10  resource stall cyc +10.03
fanout default adopted-125-1           new    ns +2.9  cycles +10.16  instr -11.97  split ld -1.00  split st +0.00  st-fwd blk +0.99  4K alias +4.90  MITE uops +16.78  DSB→MITE cyc +3.43  stall cyc +10.99  resource stall cyc +16.07
fanout default adopted-125-16          new    ns +3.3  cycles +12.76  instr -11.02  split ld +0.00  split st +0.00  st-fwd blk +0.09  4K alias +1.59  MITE uops +20.37  DSB→MITE cyc +2.68  stall cyc +7.45  resource stall cyc +13.19
fanout default assembled-125-1         new    ns +0.6  cycles +4.69  instr -11.99  split ld -1.00  split st -0.00  st-fwd blk +0.02  4K alias +0.00  MITE uops +19.92  DSB→MITE cyc -0.36  stall cyc +0.74  resource stall cyc -0.00
fanout default assembled-125-16        new    ns +1.7  cycles +8.15  instr -11.04  split ld +0.00  split st -0.00  st-fwd blk +0.04  4K alias -0.55  MITE uops +22.72  DSB→MITE cyc +1.10  stall cyc +2.57  resource stall cyc +4.03
fanout default built-125-1             new    ns +0.6  cycles +3.52  instr -11.99  split ld +1.00  split st +0.00  st-fwd blk -0.10  4K alias -2.24  MITE uops +18.57  DSB→MITE cyc -0.48  stall cyc +0.90  resource stall cyc +0.01
fanout default built-125-16            new    ns +2.3  cycles +8.52  instr -11.03  split ld +0.00  split st +0.00  st-fwd blk +0.08  4K alias -1.94  MITE uops +21.67  DSB→MITE cyc +1.19  stall cyc +6.08  resource stall cyc +7.35
fanout default direct-125-1            new    ns +2.1  cycles +6.99  instr -4.98  split ld -1.00  split st +0.00  st-fwd blk +0.72  4K alias +3.34  MITE uops +18.37  DSB→MITE cyc -1.01  stall cyc +5.05  resource stall cyc +7.29
fanout default direct-125-16           new    ns +3.6  cycles +13.37  instr -4.02  split ld +0.00  split st +0.00  st-fwd blk +0.10  4K alias +1.07  MITE uops +54.47  DSB→MITE cyc -0.42  stall cyc +3.82  resource stall cyc +6.65
fanout default shared-125-1            new    ns +2.0  cycles +9.87  instr -11.97  split ld -1.00  split st +0.00  st-fwd blk +0.98  4K alias +2.99  MITE uops -10.69  DSB→MITE cyc +2.98  stall cyc +11.40  resource stall cyc +16.68
fanout default shared-125-16           new    ns +3.0  cycles +13.08  instr -11.01  split ld +0.00  split st +0.00  st-fwd blk +0.08  4K alias -0.15  MITE uops +18.86  DSB→MITE cyc +2.45  stall cyc +7.53  resource stall cyc +11.17
session default binary-16              mainws ns +0.5  cycles +1.85  instr +0.01  split ld -1.00  split st -1.00  st-fwd blk +0.00  4K alias +0.01  MITE uops +11.40  DSB→MITE cyc -0.09  stall cyc +0.04  resource stall cyc -0.26
session default binary-16              new    ns +0.7  cycles +2.75  instr +0.03  split ld -1.00  split st -1.00  st-fwd blk +0.00  4K alias -0.01  MITE uops +6.09  DSB→MITE cyc -0.01  stall cyc +0.23  resource stall cyc -0.51
session default fragmented-125         mainws ns +4.7  cycles +23.00  instr +0.13  split ld +0.00  split st -0.01  st-fwd blk +0.01  4K alias -0.39  MITE uops +159.00  DSB→MITE cyc -2.25  stall cyc +4.09  resource stall cyc -0.19
session default fragmented-125         new    ns +5.4  cycles +25.84  instr +0.27  split ld +0.01  split st +0.01  st-fwd blk +0.03  4K alias -0.40  MITE uops +75.69  DSB→MITE cyc +0.96  stall cyc +2.73  resource stall cyc -0.48
session default fragmented-text-125    mainws ns +3.3  cycles +14.95  instr +0.10  split ld -1.00  split st -1.01  st-fwd blk -0.09  4K alias +1.79  MITE uops +68.63  DSB→MITE cyc +0.10  stall cyc -5.22  resource stall cyc -0.63
session default fragmented-text-125    new    ns +0.6  cycles +1.75  instr +0.12  split ld +0.01  split st +0.01  st-fwd blk +0.02  4K alias -0.16  MITE uops -90.12  DSB→MITE cyc -2.43  stall cyc -4.49  resource stall cyc -1.17
session default fragmented-text-16     mainws ns -0.2  cycles -1.89  instr -0.03  split ld -0.00  split st -0.00  st-fwd blk +0.00  4K alias +0.05  MITE uops -0.54  DSB→MITE cyc -3.42  stall cyc -2.55  resource stall cyc +0.16
session default fragmented-text-16     new    ns +0.2  cycles +0.94  instr +0.03  split ld +0.00  split st +0.00  st-fwd blk +0.00  4K alias +0.02  MITE uops -4.04  DSB→MITE cyc -2.64  stall cyc -1.83  resource stall cyc +0.16
session default text-mixed-unchecked-16 mainws ns +0.6  cycles +2.53  instr +0.01  split ld +0.00  split st +0.00  st-fwd blk +0.00  4K alias +0.01  MITE uops +15.11  DSB→MITE cyc -0.76  stall cyc +1.99  resource stall cyc -1.95
session default text-mixed-unchecked-16 new    ns +0.5  cycles +1.82  instr +0.03  split ld +0.00  split st +0.00  st-fwd blk +0.00  4K alias -0.00  MITE uops +9.37  DSB→MITE cyc -1.62  stall cyc +1.47  resource stall cyc -2.01
session default text-unchecked-16      mainws ns +1.0  cycles +3.90  instr +0.02  split ld +0.00  split st +0.00  st-fwd blk +0.00  4K alias +0.00  MITE uops +16.59  DSB→MITE cyc -0.84  stall cyc +1.92  resource stall cyc -2.12
session default text-unchecked-16      new    ns +0.8  cycles +3.26  instr +0.04  split ld +0.00  split st +0.00  st-fwd blk +0.00  4K alias +0.01  MITE uops +11.18  DSB→MITE cyc -1.67  stall cyc +1.59  resource stall cyc -2.16
shift aligned adopted-125-1            new    ns +0.3  cycles +0.99  instr -7.00  split ld -1.00  split st -0.00  st-fwd blk +0.00  4K alias -4.61  MITE uops +18.47  DSB→MITE cyc +1.56  stall cyc +1.35  resource stall cyc +3.99
shift aligned direct-125-1             new    ns +0.2  cycles +1.28  instr -5.99  split ld -1.00  split st +0.00  st-fwd blk -0.00  4K alias -2.00  MITE uops -9.54  DSB→MITE cyc +0.98  stall cyc +0.94  resource stall cyc +3.40
shift aligned shared-125-1             new    ns +0.2  cycles +1.03  instr -7.00  split ld -1.00  split st +0.00  st-fwd blk +0.00  4K alias -10.85  MITE uops +16.20  DSB→MITE cyc +1.43  stall cyc +0.33  resource stall cyc +2.34
```
