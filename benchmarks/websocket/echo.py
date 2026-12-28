#!/usr/bin/env python3
# Released under the MIT License.
# Copyright, 2026, by Samuel Williams.

"""Run the end-to-end echo benchmark locally: each subject's server pinned to
one CPU, the shared client to others, interleaved rounds, and the server's
CPU time, cycles and instructions per message from `perf stat` when
`--perf` is given.

    python3 echo.py --subjects base,tungstenite,fastwebsockets \\
        --sizes 16,125,1024,16384,70000 --connections 1,16,64 --rounds 3
"""

import argparse
import json
import re
import subprocess
import sys
import time

parser = argparse.ArgumentParser()
parser.add_argument("--subjects", default="base,tungstenite,fastwebsockets")
parser.add_argument("--sizes", default="16,125,1024,16384,70000")
parser.add_argument("--connections", default="1,16,64")
parser.add_argument("--rounds", type=int, default=3)
parser.add_argument("--seconds", type=float, default=3)
parser.add_argument("--warmup", type=float, default=1)
parser.add_argument("--server-cpu", default="6")
parser.add_argument("--client-cpus", default="8,9")
parser.add_argument("--perf", action="store_true")
parser.add_argument("--binary", default="target/release")
parser.add_argument("--output")
arguments = parser.parse_args()

threads = len(arguments.client_cpus.split(","))
output = open(arguments.output, "a") if arguments.output else None


def perf_counts(text):
    counts = {}
    for line in text.splitlines():
        match = re.match(r"\s*([\d,.]+)\s+(?:msec\s+)?([\w-]+)", line)
        if match:
            counts[match.group(2)] = float(match.group(1).replace(",", ""))
    return counts


def run(subject, size, connections):
    server = subprocess.Popen(
        ["taskset", "-c", arguments.server_cpu, f"{arguments.binary}/echo-server", subject, "127.0.0.1:0"],
        stdout=subprocess.PIPE,
        text=True,
    )
    address = server.stdout.readline().strip()
    perf = None
    try:
        load = subprocess.Popen(
            ["taskset", "-c", arguments.client_cpus, f"{arguments.binary}/echo-load", address, str(size),
             str(connections), str(arguments.seconds), str(threads), str(arguments.warmup)],
            stdout=subprocess.PIPE,
            text=True,
        )
        if arguments.perf:
            time.sleep(arguments.warmup)
            perf = subprocess.run(
                ["perf", "stat", "-x", ",", "-e", "task-clock,cycles,instructions,context-switches,page-faults",
                 "-p", str(server.pid), "--", "sleep", str(arguments.seconds)],
                capture_output=True,
                text=True,
            )
        result = json.loads(load.communicate()[0])
    finally:
        server.terminate()
        server.wait()
    result["subject"] = subject
    if perf is not None:
        counts = {}
        for line in perf.stderr.splitlines():
            fields = line.split(",")
            if len(fields) > 2 and fields[0] not in ("", "<not counted>", "<not supported>"):
                counts[fields[2]] = float(fields[0])
        messages = result["messages_per_second"] * arguments.seconds
        if messages:
            if "task-clock" in counts:
                result["cpu_ns_per_message"] = round(counts["task-clock"] * 1e6 / messages, 1)
            for name in ("cycles", "instructions"):
                if name in counts:
                    result[f"{name}_per_message"] = round(counts[name] / messages)
            if "page-faults" in counts:
                result["faults_per_message"] = round(counts["page-faults"] / messages, 3)
            if "context-switches" in counts:
                result["switches_per_message"] = round(counts["context-switches"] / messages, 3)
    return result


for round_ in range(arguments.rounds):
    for connections in map(int, arguments.connections.split(",")):
        for size in map(int, arguments.sizes.split(",")):
            for subject in arguments.subjects.split(","):
                result = run(subject, size, connections)
                result["round"] = round_
                line = json.dumps(result)
                print(line, flush=True)
                if output:
                    output.write(line + "\n")
                    output.flush()
