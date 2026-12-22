# Adopting constructors, `d9dea7c8`

hana, run by `run20.sh`: `d9dea7c8` (`r19`, `r19b` by `decode_messages`) against lazy gathering alone (`r18`), `r12`, `r5`, the floor and `main`, five alternating runs by default and aligned, perf stat counts per case, and fan-out with the `adopted` mode, five runs aligned. Falcon was stopped while it ran. A ZFS scrub's kernel threads (`dsl_scan_iss`, `z_rd_int`) were running throughout, off core 3, where the benchmark runs; the baselines in the same run control for it. Tables: `table-aligned.md`, `table-default.md`, `fanout.md`.
