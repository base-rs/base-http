#!/usr/bin/env python3
"""Compare pooled HTTP/1 clients against one controlled server implementation."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import resource
import selectors
import shutil
import signal
import statistics
import subprocess
import tempfile
import tarfile
import time

BASELINE_IMPLEMENTATIONS = {"before-open": "base-open", "before-call": "base-call", "before-connection": "base-connection",
                            "before-proxy": "proxy"}
# A proxy sits between the candidate's base-open client and the origin; the implementation names the proxy's build.
PROXY_IMPLEMENTATIONS = {"proxy", "before-proxy"}


def pinned(cpus):
    """Confine a child process to `cpus`, a set of CPU numbers, or leave it unpinned when empty."""
    if not cpus:
        return None
    return lambda: os.sched_setaffinity(0, cpus)


def cpu_set(text):
    """Parse a CPU list such as `1,2` or `2-3`."""
    cpus = set()
    for part in filter(None, text.split(",")):
        first, _, last = part.partition("-")
        cpus.update(range(int(first), int(last or first) + 1))
    return cpus


def cpu_usage():
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


def execute(binary, identity, out, implementation, tls, fresh, concurrency, seconds, warmup, baseline_binary=None,
            client_cpus=None, server_cpus=None, payload=None, upload=None, chunked=False, proxy_cpus=None,
            optional_tls=False):
    suffix = ["--tls"] if tls else []
    if payload is not None:
        suffix += ["--payload", str(payload)]
    if upload is not None:
        suffix += ["--upload", str(upload)]
    if chunked:
        suffix.append("--chunked")
    server_cmd = [str(binary), "server", "--identity", str(identity), *suffix]
    server = subprocess.Popen(server_cmd, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              preexec_fn=pinned(server_cpus))
    measured = None
    failure = None
    proxy = None
    proxy_cmd = None
    try:
        selector = selectors.DefaultSelector()
        selector.register(server.stdout, selectors.EVENT_READ)
        if not selector.select(timeout=10):
            raise RuntimeError("server did not become ready")
        selector.close()
        ready = server.stdout.readline().strip()
        if not ready.startswith("READY "):
            raise RuntimeError(f"invalid server startup: {ready!r}")
        address = ready.removeprefix("READY ")
        client_binary = baseline_binary if implementation in BASELINE_IMPLEMENTATIONS else binary
        wire_implementation = BASELINE_IMPLEMENTATIONS.get(implementation, implementation)
        if implementation in PROXY_IMPLEMENTATIONS:
            if tls:
                raise RuntimeError("the proxy forwards cleartext only")
            proxy_cmd = [str(client_binary), "proxy", "--origin", address, "--concurrency", str(concurrency)]
            proxy = subprocess.Popen(proxy_cmd, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.PIPE, preexec_fn=pinned(proxy_cpus))
            selector = selectors.DefaultSelector()
            selector.register(proxy.stdout, selectors.EVENT_READ)
            if not selector.select(timeout=10):
                raise RuntimeError("proxy did not become ready")
            selector.close()
            ready = proxy.stdout.readline().strip()
            if not ready.startswith("READY "):
                raise RuntimeError(f"invalid proxy startup: {ready!r}")
            address = ready.removeprefix("READY ")
            client_binary, wire_implementation = binary, "base-open"
        client_cmd = [str(client_binary), "client", "--implementation", wire_implementation,
                      "--address", address, "--identity", str(identity), "--concurrency", str(concurrency),
                      "--seconds", str(seconds), "--warmup", str(warmup), *suffix]
        if fresh:
            client_cmd.append("--fresh")
        if tls and optional_tls:
            client_cmd.append("--optional-tls")
        client = subprocess.run(client_cmd, capture_output=True, text=True, timeout=seconds + warmup + 25,
                                preexec_fn=pinned(client_cpus))
        out.with_suffix(".client.stderr").write_text(client.stderr)
        if client.returncode:
            raise RuntimeError(f"client failed ({client.returncode}): {client.stderr}")
        measured = json.loads(client.stdout)
        measured["implementation"] = implementation
        measured["client_command"] = client_cmd
        measured["server_command"] = server_cmd
        if proxy is not None:
            # A closed standard input stops the proxy, which reports what it forwarded.
            proxy.stdin.close()
            stdout, stderr = proxy.communicate(timeout=20)
            out.with_suffix(".proxy.stderr").write_text(stderr)
            if proxy.returncode:
                raise RuntimeError(f"proxy failed ({proxy.returncode}): {stderr}")
            stats = [json.loads(line.removeprefix("STATS ")) for line in stdout.splitlines() if line.startswith("STATS ")]
            if len(stats) != 1 or stats[0]["failures"]:
                raise RuntimeError(f"invalid proxy statistics: {stats}, {stderr}")
            stats = stats[0]
            if stats["requests"] != measured["requests"] + measured["warmup_requests"]:
                raise RuntimeError(f"proxy accounting mismatch: {stats}, {measured}")
            measured["proxy"] = stats
            measured["proxy_command"] = proxy_cmd
            # Including warmup, every request alike.
            measured["proxy_cpu_us_per_request"] = (stats["user_seconds"] + stats["system_seconds"]) * 1e6 / stats["requests"]
    except Exception as error:
        failure = error
    finally:
        if proxy is not None and proxy.poll() is None:
            proxy.kill()
            proxy.communicate()
        before_join = cpu_usage()
        server.send_signal(signal.SIGTERM)
        try:
            stdout, stderr = server.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            stdout, stderr = server.communicate()
        server_cpu = cpu_usage() - before_join
        out.with_suffix(".server.stderr").write_text(stderr)
        out.with_suffix(".server.stdout").write_text(stdout)
    if failure:
        raise failure
    if server.returncode:
        raise RuntimeError(f"server failed ({server.returncode}): {stderr}")
    stats = [json.loads(line.removeprefix("STATS ")) for line in stdout.splitlines() if line.startswith("STATS ")]
    if len(stats) != 1 or stats[0]["failures"]:
        raise RuntimeError(f"invalid server statistics: {stats}, {stderr}")
    stats = stats[0]
    if stats["requests"] != measured["requests"] + measured["warmup_requests"]:
        raise RuntimeError(f"request accounting mismatch: {stats}, {measured}")
    if fresh and stats["connections"] != stats["requests"]:
        raise RuntimeError(f"fresh-connection mode unexpectedly reused a connection: {stats}")
    measured["server"] = stats
    measured["server_cpu_seconds_including_warmup"] = server_cpu
    out.with_suffix(".json").write_text(json.dumps(measured, indent=2) + "\n")
    return measured


def summarize(rows):
    groups = {}
    for row in rows:
        key = (row["tls"], row["fresh"], row["concurrency"], row["implementation"])
        groups.setdefault(key, []).append(row)
    summary = []
    for (tls, fresh, concurrency, implementation), samples in sorted(groups.items()):
        entry = dict(tls=tls, fresh=fresh, concurrency=concurrency, implementation=implementation, runs=len(samples))
        for metric in ["requests_per_second", "client_cpu_us_per_request", "proxy_cpu_us_per_request"]:
            if not all(metric in row for row in samples):
                continue
            values = [row[metric] for row in samples]
            entry[metric] = dict(median=statistics.median(values), minimum=min(values), maximum=max(values))
        entry["p50_us_median"] = statistics.median(row["latency_us"]["p50"] for row in samples)
        entry["p99_us_median"] = statistics.median(row["latency_us"]["p99"] for row in samples)
        entry["accepted_connections"] = [row["server"]["connections"] for row in samples]
        summary.append(entry)
    for row in summary:
        candidates = [other for other in summary if other["implementation"] == "hyper" and
                      all(row[key] == other[key] for key in ["tls", "fresh", "concurrency"])]
        reference = candidates[0] if candidates else None
        if reference is not None:
            row["throughput_vs_hyper"] = row["requests_per_second"]["median"] / reference["requests_per_second"]["median"]
    return summary



def toolchain(tool, version):
    """Run `tool` from the rustup toolchain `version`, or from PATH when `version` is empty."""
    if not version:
        return [tool]
    if shutil.which("rustup") is None:
        raise SystemExit(f"run.py: rustup is required for --toolchain {version}; "
                         "pass --toolchain '' to use cargo and rustc from PATH")
    return ["rustup", "run", version, tool]


def cpu_model():
    """Describe the processor, using the platform's own source where one exists."""
    system = platform.system()
    if system == "Darwin":
        return subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
    if system == "Linux":
        fields = {}
        with open("/proc/cpuinfo") as cpuinfo:
            for line in cpuinfo:
                key, _, value = line.partition(":")
                fields.setdefault(key.strip(), value.strip())
        # x86 reports "model name"; some ARM kernels report only "Hardware" or "CPU part".
        for key in ["model name", "Hardware", "Processor", "CPU part"]:
            if fields.get(key):
                return fields[key]
    return platform.processor() or "unknown"


def snapshot_sources(output, rust_toolchain, cargo_config=None):
    """Retain the local packages and exact harness alongside the registry lockfile."""
    manifest = Path(__file__).resolve().with_name("Cargo.toml")
    metadata = json.loads(subprocess.check_output([
        *toolchain("cargo", rust_toolchain), "metadata", "--manifest-path", str(manifest),
        "--locked", "--offline", "--format-version", "1",
        *(["--config", cargo_config] if cargo_config else []),
    ], text=True))
    hashes = {}
    with tarfile.open(output / "sources.tar.gz", "w:gz") as archive:
        for package in metadata["packages"]:
            if package["source"] is not None:
                continue
            root = Path(package["manifest_path"]).parent
            files = [root / "Cargo.toml", *sorted((root / "src").rglob("*.rs"))]
            if root == manifest.parent:
                files += [root / "Cargo.lock", root / "run.py", root / "readme.md"]
            for file in files:
                relative = f'{package["name"]}/{file.relative_to(root)}'
                archive.add(file, arcname=relative)
                hashes[relative] = hashlib.sha256(file.read_bytes()).hexdigest()
    (output / "source-hashes.json").write_text(json.dumps(hashes, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("/tmp/base-http-validation-target/release/base-http-client-benchmark"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--baseline-binary", type=Path)
    parser.add_argument("--baseline-sources", type=Path, help="Source archive belonging to the baseline executable")
    parser.add_argument("--cargo-config", help="Cargo --config used for the measured build and source snapshot")
    parser.add_argument("--toolchain", default="1.87.0",
                        help="rustup toolchain recorded and used for the source snapshot; '' uses cargo and rustc from PATH")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--seconds", type=float, default=5)
    parser.add_argument("--warmup", type=float, default=1)
    parser.add_argument("--payload", type=int, help="Response body size in bytes; the default is the 11-byte Hello World")
    parser.add_argument("--upload", type=int, help="Request body size in bytes, for base-open and base-call; the default is none")
    parser.add_argument("--chunked", action="store_true", help="Upload without a declared length, for base-open")
    parser.add_argument("--optional-tls", action="store_true",
                        help="Choose TLS at runtime through with_optional_tls, for base-open and base-call")
    parser.add_argument("--concurrency", default="1,32")
    parser.add_argument("--modes", default="reuse")
    parser.add_argument("--transports", default="tcp,tls")
    parser.add_argument("--fresh-seconds", type=float, default=2)
    parser.add_argument("--fresh-cooldown", type=float, default=10,
                        help="Pause before fresh-connection samples to limit macOS TIME_WAIT pressure")
    parser.add_argument("--implementations", default="base-open,base-call,hyper",
                        help="A `-spawned` suffix on base-open or base-call runs the client's connections as tasks of a scope; proxy and before-proxy put a proxy of that build between base-open and the origin")
    parser.add_argument("--client-cpus", type=cpu_set, default=set(), help="Pin every client to these CPUs, such as 1 (Linux)")
    parser.add_argument("--server-cpus", type=cpu_set, default=set(), help="Pin every server to these CPUs, such as 2,3 (Linux)")
    parser.add_argument("--proxy-cpus", type=cpu_set, default=set(), help="Pin every proxy to these CPUs, such as 2 (Linux)")
    options = parser.parse_args()
    rustc = subprocess.check_output([*toolchain("rustc", options.toolchain), "-Vv"], text=True)
    options.output.mkdir(parents=True, exist_ok=False)
    binary = options.binary.resolve()
    metadata = dict(platform=platform.platform(), machine=platform.machine(), logical_cpus=os.cpu_count(),
                    started=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(), arguments=vars(options).copy())
    metadata["arguments"] = {key: str(value) if isinstance(value, Path) else sorted(value) if isinstance(value, set) else value
                             for key, value in metadata["arguments"].items()}
    metadata["cpu"] = cpu_model()
    metadata["rustc"] = rustc
    (options.output / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    snapshot_sources(options.output, options.toolchain, options.cargo_config)
    if BASELINE_IMPLEMENTATIONS.keys() & set(options.implementations.split(",")):
        if options.baseline_binary is None or options.baseline_sources is None:
            parser.error("baseline implementations require --baseline-binary and --baseline-sources")
        baseline = options.output / "baseline"
        baseline.mkdir()
        shutil.copyfile(options.baseline_sources, baseline / "sources.tar.gz")
        shutil.copyfile(options.baseline_sources.with_name("source-hashes.json"), baseline / "source-hashes.json")
        (baseline / "metadata.json").write_text(json.dumps(dict(
            binary_sha256=hashlib.sha256(options.baseline_binary.read_bytes()).hexdigest(),
            source_archive=str(options.baseline_sources.resolve()),
        ), indent=2) + "\n")
    rows = []
    transports = [transport == "tls" for transport in options.transports.split(",")]
    cases = [(tls, False, concurrency) for tls in transports for concurrency in map(int, options.concurrency.split(","))] if "reuse" in options.modes.split(",") else []
    if "fresh" in options.modes.split(","):
        cases += [(tls, True, 1) for tls in transports]
    implementations = options.implementations.split(",")
    # The candidate's base-open and base-call, spawned or not, are the only clients that can choose TLS at runtime.
    if options.optional_tls and any(implementation.removesuffix("-spawned") not in ("base-open", "base-call")
                                    for implementation in implementations):
        parser.error("--optional-tls applies to base-open and base-call only")
    with tempfile.TemporaryDirectory(prefix="base-http-client-identity-") as identity:
        subprocess.run([str(binary), "identity", "--identity", identity], check=True)
        (options.output / "certificate.der").write_bytes((Path(identity) / "certificate.der").read_bytes())
        all_cases = cases
        for fresh_stage in [False, True]:
            stage_cases = [case for case in all_cases if case[1] == fresh_stage]
            for repetition in range(options.repeats):
                cases = list(stage_cases)
                random.Random(20261028 + repetition).shuffle(cases)
                for tls, fresh, concurrency in cases:
                    order = implementations[repetition % len(implementations):] + implementations[:repetition % len(implementations)]
                    if (tls + fresh + concurrency) % 2:
                        order = list(reversed(order))
                    for implementation in order:
                        if fresh and options.fresh_cooldown > 0:
                            time.sleep(options.fresh_cooldown)
                        label = f'{"tls" if tls else "tcp"}-{"fresh" if fresh else "reuse"}-c{concurrency}-{implementation}-r{repetition + 1}'
                        row = execute(binary, Path(identity), options.output / label, implementation, tls, fresh, concurrency,
                                      options.fresh_seconds if fresh else options.seconds, options.warmup, options.baseline_binary,
                                      options.client_cpus, options.server_cpus, options.payload, options.upload,
                                      options.chunked, options.proxy_cpus, options.optional_tls)
                        row["repetition"] = repetition + 1
                        rows.append(row)
                        proxy = f', proxy {row["proxy_cpu_us_per_request"]:.2f} CPU us/req' if "proxy" in row else ""
                        print(f'{label}: {row["requests_per_second"]:.0f} req/s, {row["client_cpu_us_per_request"]:.2f} CPU us/req{proxy}, {row["server"]["connections"]} connections', flush=True)
                        (options.output / "summary.json").write_text(json.dumps(summarize(rows), indent=2) + "\n")
        (options.output / "summary.json").write_text(json.dumps(summarize(rows), indent=2) + "\n")


if __name__ == "__main__":
    main()
