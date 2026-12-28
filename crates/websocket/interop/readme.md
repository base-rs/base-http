# Interoperability

Two independent peers exercise Base's WebSocket server and client over HTTP/1, as the [design](../../../design/websocket.md#conformance-interoperability-and-performance-evidence) requires: Python's [`websockets`](https://websockets.readthedocs.io/) and the Ruby [async-websocket](https://github.com/socketry/async-websocket) over Async::HTTP. Each script runs the same cases in both directions:

- as a **client** of [`examples/echo.rs`](../examples/echo.rs), unsplit at `/` and full duplex at `/duplex`;
- as a **server** for [`examples/autobahn_client.rs`](../examples/autobahn_client.rs), which speaks Autobahn's fuzzingserver URLs (`/getCaseCount`, `/runCase?case=N`, `/updateReports`) and echoes each case's data messages through `connect`, full duplex with `BASE_HTTP_DUPLEX=1`.

The cases: text, including multi-byte characters; binary of 0 bytes to 8 MiB across the length encodings' edges; a message of exactly the 16 MiB limit; fragmented text and binary with a ping between fragments; pings with payloads; 1,000 messages pipelined; 64 MiB each way while reading; closing with 1000 and with an application's 4000; a message over the limit, closed with 1009; invalid UTF-8 text, closed with 1007. As a client, each script also checks subprotocol selection and 64 connections at once. Both peers offer permessage-deflate, which Base declines until WS step 3, so every case also checks that the connection runs uncompressed.

```sh
cargo build --release --features client --example echo --example autobahn_client
BASE_HTTP_ADDRESS=127.0.0.1:9101 ../../../target/release/examples/echo &

python3 -m venv /tmp/websockets && /tmp/websockets/bin/pip install websockets
/tmp/websockets/bin/python websockets_peer.py client ws://127.0.0.1:9101
ruby async_websocket_peer.rb client http://127.0.0.1:9101

/tmp/websockets/bin/python websockets_peer.py server 127.0.0.1:9102 &
BASE_HTTP_ADDRESS=127.0.0.1:9102 ../../../target/release/examples/autobahn_client
ruby async_websocket_peer.rb server http://127.0.0.1:9103 &
BASE_HTTP_ADDRESS=127.0.0.1:9103 ../../../target/release/examples/autobahn_client
```

Each case prints one line, and each script exits with the number of failures.

## Results, 2026-12-27

websockets 17.4 on Python 3.14.10, and async-websocket 0.30.1 with protocol-websocket 0.21.2 and io-stream 0.14.0 on Ruby 4.0.5: every case passed in every direction, 26 cases as each client and 11 as each server, against Base's client both unsplit and full duplex.

What the runs found, each fixed and covered by a Rust test:

- **A failed session's close was lost to a reset.** Failing at the header of a frame over the limit, the session sent 1009 and closed while most of the frame was still unread, so TCP reset the connection and the peer read `ECONNRESET` instead of the close. A failed session now lingers, discarding input until the peer ends it, within the close timeout, and ending a switched HTTP/1 output sends the FIN at once, so that a client waiting for the server to close first closes too; without the FIN, both sides waited 10 seconds.
- **The full-duplex run answered only the latest of several pings,** and **dropped a message queued just before a violation** read in the same chunk. RFC 6455 permits the first, but Autobahn checks both (cases 2.10, and 3.2 to 5.15), and the unsplit session did neither. A ping read while the last pong waits for the writer now waits with it, and a failure's close goes after what is queued.

The Ruby peer bounds its 64 MiB both-ways case to 1 MiB in flight. io-stream flushes the output before every read (`IO::Stream::Readable#fill_read_buffer`), under the lock that a blocked write holds. While its writes wait for Base to read, it can't read either, and Base stops reading once its echoes go unread. So an unbounded transfer deadlocks with any peer that buffers a bounded amount, which is a limit of io-stream, not of the protocol. Python's peer has no such limit.

## Autobahn

The [Autobahn test suite](https://github.com/crossbario/autobahn-testsuite)'s own image runs before each release, as the [design](../../../design/websocket.md#conformance-interoperability-and-performance-evidence) requires; CI runs its cases in process through `base-http-websocket-conformance`. Its fuzzingclient tests `examples/echo.rs` at `/` and `/duplex`, and its fuzzingserver tests `examples/autobahn_client.rs`, unsplit and full duplex, with the configurations in [`autobahn/`](autobahn):

```sh
cargo build --release --features client --example echo --example autobahn_client
IMAGE=crossbario/autobahn-testsuite@sha256:519915fb568b04c9383f70a1c405ae3ff44ab9e35835b085239c258b6fac3074
listening() { until (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; do sleep 1; done; }
mkdir -p reports
BASE_HTTP_ADDRESS=127.0.0.1:9101 ../../../target/release/examples/echo & ECHO=$!
listening 9101
docker run --rm --network host --user "$(id -u):$(id -g)" -v "$PWD/autobahn:/config:ro" -v "$PWD/reports:/reports" $IMAGE wstest -m fuzzingclient -s /config/fuzzingclient.json
kill $ECHO
docker run -d --rm --name fuzzingserver --network host --user "$(id -u):$(id -g)" -v "$PWD/autobahn:/config:ro" -v "$PWD/reports:/reports" $IMAGE wstest -m fuzzingserver -s /config/fuzzingserver.json
listening 9102
BASE_HTTP_ADDRESS=127.0.0.1:9102 ../../../target/release/examples/autobahn_client
BASE_HTTP_ADDRESS=127.0.0.1:9102 BASE_HTTP_AGENT=base-http-websocket-duplex BASE_HTTP_DUPLEX=1 ../../../target/release/examples/autobahn_client
docker stop fuzzingserver
```

The reports are `reports/servers/index.html` and `reports/clients/index.html`. The commands run from this directory, with the workspace's own target directory, so without `CARGO_TARGET_DIR` set.

### Results, 2026-12-28

Autobahn|Testsuite 25.10.1, the image above, against `main` at `06f6499e`. For each of the four agents, the server at `/` and `/duplex` and the client unsplit and full duplex, 517 cases:

| Behaviour | Cases |
| --- | --- |
| OK | 298 |
| INFORMATIONAL | 3: 7.1.6, 7.13.1 and 7.13.2 |
| UNIMPLEMENTED | 216: sections 12 and 13, permessage-deflate, which Base does not support yet |
| NON-STRICT or FAILED | none |

The closing behaviour was OK in 514 cases and INFORMATIONAL in the same 3. The informational cases are informational by Autobahn's own definition, not failures: 7.1.6 sends a 256 KiB message, then a close, then a ping, and records the order of what follows, and 7.13.1 and 7.13.2 close with codes 5000 and 65535, whose handling RFC 6455 leaves undefined. The in-process port agrees: every case it runs passes, with nothing listed as expected to fail.

