#!/usr/bin/env python3
# Released under the MIT License.
# Copyright, 2026, by Samuel Williams.

"""Interoperability with Python's `websockets`, over HTTP/1, both ways.

As a client, of `examples/echo.rs`, unsplit at `/` and full duplex at
`/duplex`:

    python3 websockets_peer.py client ws://127.0.0.1:9101

As a server for `examples/autobahn_client.rs`, which speaks Autobahn's
fuzzingserver URLs (`/getCaseCount`, `/runCase?case=N`, `/updateReports`)
and echoes every case's data messages through Base's client:

    python3 websockets_peer.py server 127.0.0.1:9102

Each case prints one line; the exit status is the number of failures.
websockets offers permessage-deflate, which Base declines until WS step 3,
so every case also checks that the connection runs uncompressed.
"""

import asyncio
import sys
import urllib.parse

import websockets
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

LIMIT = 16 * 1024 * 1024  # Base's default message size limit.


def payload(size, seed=0):
    block = bytes((index + seed) & 0xFF for index in range(256))
    return (block * (size // 256 + 1))[:size]


async def echoes(ws, message):
    await ws.send(message)
    received = await asyncio.wait_for(ws.recv(), 30)
    assert received == message, f"echo of {len(message)} differs"


# Each case runs the same way in both modes: this side sends, Base echoes.


async def text(ws):
    await echoes(ws, "hello")
    await echoes(ws, "")
    await echoes(ws, "κόσμε, 🌍, ü, \U0010ffff " * 1000)


async def binary(ws):
    for size in [0, 1, 125, 126, 127, 1024, 1025, 65535, 65536, 65537, 1 << 20, 8 << 20]:
        await echoes(ws, payload(size, size))


async def at_the_limit(ws):
    await echoes(ws, payload(LIMIT, 3))


async def fragmented(ws):
    await ws.send(["fra", "gm", "ented ", "κό", "σμε"])
    assert await ws.recv() == "fragmented κόσμε"
    parts = [payload(1000, index) for index in range(100)]
    await ws.send(parts)
    assert await ws.recv() == b"".join(parts)
    # A ping between fragments, as websockets sends one while sending.
    async def slowly():
        for index in range(10):
            yield payload(70_000, index)
            await asyncio.sleep(0)
    sending = asyncio.ensure_future(ws.send(slowly()))
    pong = await ws.ping(b"between")
    await sending
    await asyncio.wait_for(pong, 10)
    assert await ws.recv() == b"".join(payload(70_000, index) for index in range(10))


async def ping(ws):
    for data in [b"", b"x", payload(125)]:
        pong = await ws.ping(data)
        latency = await asyncio.wait_for(pong, 10)
        assert latency >= 0
    await echoes(ws, "after pings")


async def pipelined(ws):
    messages = [payload(index * 37 % 5000, index) for index in range(1000)]
    for message in messages:
        await ws.send(message)
    for message in messages:
        assert await asyncio.wait_for(ws.recv(), 30) == message


async def both_ways(ws):
    # 64 MiB each way while reading: Base must keep reading while its writes
    # wait for this side to read.
    total, size = 64 << 20, 64 << 10
    message = payload(size, 9)
    async def send():
        for _ in range(total // size):
            await ws.send(message)
    async def receive():
        received = 0
        while received < total:
            echoed = await asyncio.wait_for(ws.recv(), 30)
            assert echoed == message
            received += len(echoed)
    await asyncio.gather(send(), receive())


# Closing, and failures Base must report with their codes.


async def closes_normally(ws):
    await echoes(ws, "bye")
    await ws.close(1000, "done")
    assert ws.protocol.close_rcvd is not None, "no close received"
    assert ws.protocol.close_rcvd.code == 1000, ws.protocol.close_rcvd


async def closes_with_an_application_code(ws):
    await ws.close(4000, "application")
    assert ws.protocol.close_rcvd is not None, "no close received"
    assert ws.protocol.close_rcvd.code in (1000, 4000), ws.protocol.close_rcvd


async def over_the_limit_is_1009(ws):
    try:
        await ws.send(payload(LIMIT + 1))
        await asyncio.wait_for(ws.recv(), 30)
        raise AssertionError("echoed")
    except ConnectionClosed:
        pass
    assert ws.protocol.close_rcvd is not None and ws.protocol.close_rcvd.code == 1009, ws.protocol.close_rcvd


async def invalid_text_is_1007(ws):
    try:
        await ws.send(b"valid, then \xff", text=True)
        await asyncio.wait_for(ws.recv(), 30)
        raise AssertionError("echoed")
    except ConnectionClosed:
        pass
    assert ws.protocol.close_rcvd is not None and ws.protocol.close_rcvd.code == 1007, ws.protocol.close_rcvd


CASES = [
    text,
    binary,
    at_the_limit,
    fragmented,
    ping,
    pipelined,
    both_ways,
    closes_normally,
    closes_with_an_application_code,
    over_the_limit_is_1009,
    invalid_text_is_1007,
]


def uncompressed(headers):
    extensions = headers.get("Sec-WebSocket-Extensions")
    assert extensions is None, f"negotiated {extensions}"


async def finish(ws):
    if ws.state is websockets.protocol.State.OPEN:
        await ws.close(1000)
    assert ws.protocol.close_rcvd is not None, "Base sent no close"


def report(name, error):
    if error is None:
        print(f"ok    {name}")
    else:
        print(f"FAIL  {name}: {type(error).__name__}: {error}")
    sys.stdout.flush()


async def run_client(url):
    failures = 0
    options = dict(max_size=None, ping_interval=None, close_timeout=5)
    for path in ["/", "/duplex"]:
        for case in CASES:
            name = f"{path} {case.__name__}"
            error = None
            try:
                async with connect(url + path, **options) as ws:
                    uncompressed(ws.response.headers)
                    await case(ws)
                    await finish(ws)
            except Exception as caught:  # noqa: BLE001
                error = caught
            failures += error is not None
            report(name, error)
        # The subprotocol Base's example selects, from those offered.
        error = None
        try:
            async with connect(url + path, subprotocols=["chat", "echo"], **options) as ws:
                assert ws.subprotocol == "echo", ws.subprotocol
                await echoes(ws, "with a subprotocol")
        except Exception as caught:  # noqa: BLE001
            error = caught
        failures += error is not None
        report(f"{path} subprotocol", error)
        # Many connections at once.
        error = None
        try:
            async def one(index):
                async with connect(url + path, **options) as ws:
                    for round in range(100):
                        await echoes(ws, payload(index * 13 + round, index))
            await asyncio.gather(*(one(index) for index in range(64)))
        except Exception as caught:  # noqa: BLE001
            error = caught
        failures += error is not None
        report(f"{path} sixty-four connections", error)
    return failures


async def run_server(address):
    host, port = address.rsplit(":", 1)
    failures = 0
    done = asyncio.get_running_loop().create_future()

    async def handler(ws):
        nonlocal failures
        url = urllib.parse.urlsplit(ws.request.path)
        query = urllib.parse.parse_qs(url.query)
        if url.path == "/getCaseCount":
            await ws.send(str(len(CASES)))
            await ws.close()
        elif url.path == "/runCase":
            case = CASES[int(query["case"][0]) - 1]
            error = None
            try:
                uncompressed(ws.request.headers)
                uncompressed(ws.response.headers)
                await case(ws)
                await finish(ws)
            except Exception as caught:  # noqa: BLE001
                error = caught
            failures += error is not None
            report(case.__name__, error)
        elif url.path == "/updateReports":
            await ws.close()
            if not done.done():
                done.set_result(None)

    async with serve(handler, host, int(port), max_size=None, ping_interval=None, close_timeout=5):
        print(f"listening on {address}", file=sys.stderr)
        await done
    return failures


def main():
    mode, where = sys.argv[1], sys.argv[2]
    print(f"websockets {websockets.__version__}, Python {sys.version.split()[0]}")
    if mode == "client":
        failures = asyncio.run(run_client(where.rstrip("/")))
    else:
        failures = asyncio.run(run_server(where))
    print(f"{failures} failed")
    sys.exit(min(failures, 100))


if __name__ == "__main__":
    main()
