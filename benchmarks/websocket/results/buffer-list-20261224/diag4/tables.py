#!/usr/bin/env python3
# The diagnostic run's counts, per send or per message, medians over its
# rounds [min–max], each build against main. Usage: diag-tables.py RESULTS
import collections, glob, json, os, re, statistics, sys

d = sys.argv[1]
SHORT = {
    "cycles": "cycles", "instructions": "instr",
    "mem_inst_retired.split_loads": "split ld", "mem_inst_retired.split_stores": "split st",
    "ld_blocks.store_forward": "st-fwd blk", "ld_blocks_partial.address_alias": "4K alias",
    "idq.dsb_uops": "DSB uops", "idq.mite_uops": "MITE uops", "idq.ms_uops": "MS uops", "lsd.uops": "LSD uops",
    "frontend_retired.dsb_miss": "DSB miss", "icache_64b.iftag_miss": "iTLB tag miss",
    "icache_64b.iftag_stall": "iftag stall cyc", "baclears.any": "baclears",
    "dsb2mite_switches.count": "DSB→MITE", "dsb2mite_switches.penalty_cycles": "DSB→MITE cyc",
    "cycle_activity.stalls_total": "stall cyc", "resource_stalls.any": "resource stall cyc",
    "machine_clears.count": "clears", "int_misc.recovery_cycles": "recovery cyc",
    "uops_issued.any": "uops issued", "ld_blocks.no_sr": "no-SR blk",
    "resource_stalls.sb": "SB-full cyc", "exe_activity.bound_on_stores": "bound on stores cyc",
    "cycle_activity.stalls_mem_any": "mem stall cyc", "cycle_activity.stalls_l1d_miss": "L1D-miss stall cyc",
    "l1d_pend_miss.fb_full": "FB full", "mem_inst_retired.all_stores": "stores",
    "mem_load_retired.l1_miss": "L1 load miss", "offcore_requests_buffer.sq_full": "SQ full",
    "rs_events.empty_cycles": "RS empty cyc", "uops_dispatched_port.port_4": "port 4 uops",
    "mem_inst_retired.stlb_miss_stores": "STLB miss st", "mem_inst_retired.all_loads": "loads",
}
ORDER = list(SHORT)

# name -> tree -> event -> [per-unit value per round]; name -> tree -> [ns]
counts = collections.defaultdict(lambda: collections.defaultdict(lambda: collections.defaultdict(list)))
times = collections.defaultdict(lambda: collections.defaultdict(list))
bad = []
pattern = re.compile(r"^(fanout|shift|session)-(aligned|default)-(main|mainws|new)(b?)-(.+)-(g\d)-(\d)\.txt$")
for path in sorted(glob.glob(os.path.join(d, "*.txt"))):
    m = pattern.match(os.path.basename(path))
    if not m:
        continue
    kind, build, tree, batch, case, group, n = m.groups()
    name = f"{kind} {build} {case}{' by decode_messages' if batch else ''}"
    rows = [json.loads(l) for l in open(path[:-4] + ".jsonl") if l.startswith("{")]
    units = rows[0].get("sent") or rows[0].get("messages")
    ns = rows[0].get("ns_per_send") or rows[0].get("ns_per_message")
    times[name][tree].append(ns)
    for line in open(path):
        p = line.strip().split(",")
        if len(p) < 3 or not p[2]:
            continue
        event = p[2].split(":")[0]
        if not p[0] or not p[0][0].isdigit():
            bad.append(f"{os.path.basename(path)}: {event} {p[0]}")
            continue
        # Running time against enabled time: anything below 100% was multiplexed.
        if len(p) > 4 and p[4] and float(p[4]) < 99.9:
            bad.append(f"{os.path.basename(path)}: {event} counted {p[4]}%")
        if event in ("cycles", "instructions") and group != min(g for g in ("g1", "g3") if os.path.exists(path.replace(f"-{group}-", f"-{g}-"))):
            continue
        counts[name][tree][event].append(float(p[0]) / units)

med = statistics.median
fmt = lambda v: f"{v:,.2f}" if abs(v) < 100 else f"{v:,.1f}"
if bad:
    print("Counting problems:", *bad[:20], sep="\n  ")
for name in sorted(counts, key=lambda s: (s.split()[0] != "fanout", s)):
    trees = [t for t in ("main", "mainws", "new") if t in counts[name]]
    print(f"\n### {name}\n")
    print("| event | " + " | ".join(trees) + " | " + " | ".join(f"{t} − main" for t in trees if t != "main") + " |")
    print("|" + " --- |" * (1 + 2 * len(trees) - 1))
    t = times[name]
    print("| ns, each process | " + " | ".join(f"{med(t[x]):.1f} [{min(t[x]):.1f}–{max(t[x]):.1f}]" for x in trees) + " | "
          + " | ".join(f"{med(t[x]) - med(t['main']):+.1f}" for x in trees if x != "main") + " |")
    for event in ORDER:
        if event not in counts[name]["main"]:
            continue
        v = {x: counts[name][x][event] for x in trees}
        cell = lambda a: f"{fmt(med(a))} [{fmt(min(a))}–{fmt(max(a))}]"
        print(f"| {SHORT[event]} | " + " | ".join(cell(v[x]) for x in trees) + " | "
              + " | ".join(f"{med(v[x]) - med(v['main']):+.2f}" for x in trees if x != "main") + " |")
