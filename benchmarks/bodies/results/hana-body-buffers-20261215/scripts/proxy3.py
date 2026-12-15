"""Markdown rows for the proxy role: main's proxy CPU per request
("before-proxy") against each candidate's ("proxy"), with heap or pooled
storage, from each measurement's summary.json; main's figures come from the
body-buffers measurement, and buffer-frames' main figures are shown too, since
each measurement runs main again."""

import json
import sys
from pathlib import Path

NAMES = {
    "hello": "No bodies, an 11-byte response",
    "response-1048576": "A 1 MiB response",
    "upload-1048576": "A 1 MiB upload",
    "upload-chunked-1048576": "A 1 MiB chunked upload",
    "both-65536": "64 KiB each way",
}


def rows(directory, candidate, storage, name, concurrency):
    summary = json.loads((directory / f"{candidate}-{storage}-{name}" / "summary.json").read_text())
    found = {row["implementation"]: row for row in summary if row["concurrency"] == concurrency}
    return found["before-proxy"]["proxy_cpu_us_per_request"], found["proxy"]["proxy_cpu_us_per_request"]


def show(value):
    return f"{value['median']:.1f} ({value['min']:.1f}–{value['max']:.1f})"


def change(base, other):
    value = (other["median"] / base["median"] - 1) * 100
    apart = other["max"] < base["min"] or other["min"] > base["max"]
    return f"{value:+.1f}%{' apart' if apart else ''}"


directory, storage = Path(sys.argv[1]), sys.argv[2]
print(f"| Case ({storage}) | Concurrency | main µs | buffer-frames µs | vs its main run | body-buffers µs | vs its main run |")
print("|---|---|---|---|---|---|---|")
for name, label in NAMES.items():
    for concurrency in (1, 32):
        frames_main, frames = rows(directory, "frames", storage, name, concurrency)
        buffers_main, buffers = rows(directory, "buffers", storage, name, concurrency)
        print(f"| {label} | {concurrency} | {show(buffers_main)} | {show(frames)} | {change(frames_main, frames)} | "
              f"{show(buffers)} | {change(buffers_main, buffers)} |")
