# HTTP/2

Accepted 2026-11-20, from a review of Async::HTTP and `protocol-http2`; not yet implemented. The open questions of the first draft were decided on 2026-11-20, and each decision is recorded in its section. The [roadmap](roadmap.md) orders the work, the [proposal](proposal.md#http2) and [duplex design](duplex.md#protocol-specific-progress-owners) describe the progress architecture, and the [client/connection taxonomy](client-connection.md) defines admission and negotiation.

## Reference implementation and its defects

This section is background for the requirements that follow and states no requirement of its own.

Async::HTTP is the model for the connection contract and its HTTP/2 integration, and `protocol-http2` for the frame, connection, stream and flow-control separation. References are to upstream main as of 2026-11-20: [async-http `b7029c7`](https://github.com/socketry/async-http/tree/b7029c722791711588354016891297df21264272) (0.105.0), [protocol-http2 `7d5a7db`](https://github.com/socketry/protocol-http2/tree/7d5a7db509e1b91783a0f57922cf16b6b8911886) (0.29.2) and [protocol-hpack `e572ccf`](https://github.com/socketry/protocol-hpack/tree/e572ccf0d291821915bc9d2d57425c7435b7483b) (1.5.1). The first draft reviewed older local checkouts, async-http `0a3cfd6`, protocol-http2 `3914bc5` and protocol-hpack `7677643`, which were 46, 28 and 1 commits behind these; every reference was then checked again at the revisions above. The review inspected source and ran no Ruby test suite, apart from a one-off timing of HPACK integer decoding and a check of truncated HPACK input, both at protocol-hpack `7677643`, whose decoder is unchanged at `e572ccf`.

The following carry over: one write path, so HPACK encoder state follows wire order; idle and closed streams derived from identifier ranges, so retained state is proportional to active streams; receive credit returned when the application reads, in Async::HTTP's [`Input#read`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/http2/input.rb#L26-L30); RFC 7540 priorities dropped and `SETTINGS_NO_RFC7540_PRIORITIES` advertised; extended CONNECT mapped onto the same semantic `protocol` used by HTTP/1 upgrades; and the regression scenarios listed in the [source review](source-review.md#regression-scenarios-worth-porting).

The following must not carry over. Each is addressed by a requirement below, whether or not upstream has since fixed it.

| Reviewed behavior | Source | Upstream status |
| --- | --- | --- |
| Exceeding the local stream limit sends GOAWAY for the whole connection instead of refusing the stream. | [`connection.rb#L528-L536`](https://github.com/socketry/protocol-http2/blob/7d5a7db509e1b91783a0f57922cf16b6b8911886/lib/protocol/http2/connection.rb#L528-L536) | Present. |
| Received DATA is never checked against the local window, and the connection window is replenished on arrival. | [`flow_controlled.rb#L49-L60`](https://github.com/socketry/protocol-http2/blob/7d5a7db509e1b91783a0f57922cf16b6b8911886/lib/protocol/http2/flow_controlled.rb#L49-L60), [`connection.rb#L431-L432`](https://github.com/socketry/protocol-http2/blob/7d5a7db509e1b91783a0f57922cf16b6b8911886/lib/protocol/http2/connection.rb#L431-L432) | Present. |
| A HEADERS frame received on a known stream in a state that resets or ignores it is not decoded, desynchronizing the HPACK dynamic table. | [`stream.rb#L295-L325`](https://github.com/socketry/protocol-http2/blob/7d5a7db509e1b91783a0f57922cf16b6b8911886/lib/protocol/http2/stream.rb#L295-L325) | Present. |
| A late HEADERS frame on a stream this endpoint already closed is a connection error. | [`connection.rb#L512-L526`](https://github.com/socketry/protocol-http2/blob/7d5a7db509e1b91783a0f57922cf16b6b8911886/lib/protocol/http2/connection.rb#L512-L526) | Fixed for locally initiated streams, which are now decoded and discarded; still a connection error for a peer-initiated stream this endpoint closed. |
| A received GOAWAY closes the connection at once, even with `NO_ERROR`. | [`connection.rb#L269-L297`](https://github.com/socketry/protocol-http2/blob/7d5a7db509e1b91783a0f57922cf16b6b8911886/lib/protocol/http2/connection.rb#L269-L297) | Fixed: streams at or below the last identifier drain, and streams above it fail as refused. |
| Neither library sends a graceful GOAWAY; `protocol-http2` sends GOAWAY only for connection errors. | [`connection.rb#L223-L230`](https://github.com/socketry/protocol-http2/blob/7d5a7db509e1b91783a0f57922cf16b6b8911886/lib/protocol/http2/connection.rb#L223-L230) | Present. |
| CONTINUATION is limited to eight frames, not by bytes: up to nine maximum-size frames per header block, 9 MiB with Async::HTTP's 1 MiB frames. `SETTINGS_MAX_HEADER_LIST_SIZE` defaults to unlimited and is neither advertised nor enforced. | [`continuation_frame.rb#L12-L66`](https://github.com/socketry/protocol-http2/blob/7d5a7db509e1b91783a0f57922cf16b6b8911886/lib/protocol/http2/continuation_frame.rb#L12-L66), [`settings_frame.rb#L43`](https://github.com/socketry/protocol-http2/blob/7d5a7db509e1b91783a0f57922cf16b6b8911886/lib/protocol/http2/settings_frame.rb#L43) | Present. |
| HPACK integer decoding has no length or value bound; decoding time grew quadratically with input length when measured. | [`decompressor.rb#L62-L76`](https://github.com/socketry/protocol-hpack/blob/e572ccf0d291821915bc9d2d57425c7435b7483b/lib/protocol/hpack/decompressor.rb#L62-L76) | Present. |
| A stream reset by the client does not cancel its server handler, which runs in its own task with stop deferred, so the stream limit does not bound handler work (CVE-2023-44487, rapid reset). | [`server.rb#L53-L83`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/http2/server.rb#L53-L83), [`request.rb#L116-L120`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/http2/request.rb#L116-L120) | Present. |
| Cancelling an output task for a reason other than a stream reset closes the stream with END_STREAM, so a truncated body appears complete. | [`output.rb#L129-L149`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/http2/output.rb#L129-L149) | Fixed: `passthrough` now rescues `Async::Cancel`, so cancellation resets the stream with `INTERNAL_ERROR`. |
| Local limits apply only after the peer acknowledges SETTINGS, so a peer that never acknowledges is unlimited. | [`settings_frame.rb#L157-L229`](https://github.com/socketry/protocol-http2/blob/7d5a7db509e1b91783a0f57922cf16b6b8911886/lib/protocol/http2/settings_frame.rb#L157-L229) | Present. |
| Parsing failures that are not protocol errors end the reader without GOAWAY: an invalid `content-length` raises `ArgumentError` from [`Integer`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/http2/request.rb#L78-L81), which [`process_headers`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/http2/stream.rb#L71-L89) does not rescue, and the reader's [generic rescue](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/http2/connection.rb#L123-L137) closes the connection. | [`connection.rb#L223-L230`](https://github.com/socketry/protocol-http2/blob/7d5a7db509e1b91783a0f57922cf16b6b8911886/lib/protocol/http2/connection.rb#L223-L230) | Present. |
| An HPACK integer truncated within its continuation bytes is accepted as the smaller value read so far, because [`read_integer`](https://github.com/socketry/protocol-hpack/blob/e572ccf0d291821915bc9d2d57425c7435b7483b/lib/protocol/hpack/decompressor.rb#L62-L76) stops at the end of input without an error; for example `0xFF 0x80` is read as index 126 rather than rejected as truncated. Other truncations raise `CompressionError`, which sends GOAWAY. | [`decompressor.rb#L62-L76`](https://github.com/socketry/protocol-hpack/blob/e572ccf0d291821915bc9d2d57425c7435b7483b/lib/protocol/hpack/decompressor.rb#L62-L76) | Present. |
| Received field validation rejects `connection`, uppercase names and unknown pseudo-fields, but passes CR, LF and NUL in values and `keep-alive`, `proxy-connection`, `transfer-encoding`, `upgrade` and `te`. | [`request.rb#L56-L89`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/http2/request.rb#L56-L89), [`stream.rb#L47-L57`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/http2/stream.rb#L47-L57) | Present. |

## Connection contract and protocol selection

### Requirement

`base-http-protocol` selects the engine, and each side constructs a selected *connection* of that engine, not a pair of HTTP/1 codec directions: a closed enum over the engines compiled in, `ServerConnection` in `base-http-server` and `ClientConnection` in `base-http-client`, each with `Http1` and `Http2` variants. As Async::HTTP's `Protocol::HTTP1::Server` and `Protocol::HTTP1::Client` are, a `ServerConnection` serves its requests, and a `ClientConnection`, the connection an endpoint client's pool entries hold, opens each exchange and checks an idle connection before reuse. A pool entry, which the client reserves before dialing, holds the `ClientConnection` once the engine is selected and is private to the client. HTTP/1's fixed admission of one exchange is published by its session on the pool registration; an `Http2` variant publishes its changing admission, from the peer's stream limits, through `ClientConnection`, in M7. The client and server dispatch on that enum; adding an engine adds a variant and a feature, not a trait object or a second selection path. The connections live with the client and server because their behaviour depends on each side's supervision, pool and error types, decided on 2026-11-21 in place of factories in `base-http-protocol`.

`HttpProtocols` must describe the enabled engines in preference order and the plaintext policy, in addition to the existing `require_alpn`:

- ALPN offers come from the enabled engines in preference order: `h2` before `http/1.1` when both are enabled. Negotiation keeps the existing rules: an unknown or disabled identifier is rejected, and a missing identifier selects HTTP/1 only under compatibility policy and only when HTTP/1 is enabled; otherwise it is rejected.
- A plain TCP client uses HTTP/1, or HTTP/2 with explicit prior knowledge. It never sends a preface to a peer that was not configured for it.
- A plain TCP server uses a configured engine, or detects the HTTP/2 connection preface. Detection inspects at most the 24 preface bytes, decides as soon as the bytes read cannot begin the preface, and gives every inspected byte to the selected engine. Detection is bounded by the preface timeout in [default limits](#default-limits) and by the connection's cancellation.
- The HTTP/1 `Upgrade: h2c` mechanism, which RFC 9113 deprecates, is not implemented.

Errors in `base-http-server` and `base-http-client` must not name a single engine's error type. A protocol error carries the engine that produced it. Per-engine options are separate fields, as `Options::http1` is now.

M6 delivers the enum, the engine list, the plaintext policy types and the version-neutral errors and options, with HTTP/1 as the only engine. Client prior knowledge and server preface detection take effect when the `http2` engine is added in M7.

Implemented on 2026-11-21: `base-http-server`'s `ServerConnection` and `base-http-client`'s `ClientConnection` have an `Http1` variant, which the server's request loop and the client's exchange opening and idle probe dispatch through. The HTTP/1 client variant erases its transport's types, which depend on the scheduler and on encryption, behind one trait object; engine dispatch has none. `HttpProtocol` names an engine and its ALPN identifier, and constructs nothing; `HttpProtocols` has `enabled`, in preference order, a `Plaintext` policy with an `Http1` variant, and `require_alpn`, and a disabled engine is reported as `NegotiationError::Disabled`; the server's `Protocol` and `Response` errors and the client's `Protocol` error carry a `ProtocolError`, whose `Http1` variant names the engine. `serve_connection` takes the server's `Options`, as `serve_tls_connection` does, and so uses its configured plaintext engine instead of the default; plain TCP selects its engine before streams are constructed or, on the client, before connecting.

### Rationale

Fixing the connection contract first, as its own milestone before HTTP/2, with a closed enum, an engine list in preference order, a bounded plaintext policy, no h2c Upgrade and version-neutral errors, was decided on 2026-11-20. Async::HTTP defines [one connection contract](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol.rb#L13-L28) for every engine: a client connection answers `concurrency`, `viable?`, `reusable?` and `call`; a server connection runs `each`. Its plaintext [`Protocol::HTTP`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/http.rb#L39-L56) peeks for the preface without consuming it. The current `HttpProtocol::client` and `server` return HTTP/1 reader/writer pairs (`crates/protocol/src/lib.rs`), which HTTP/2's single connection driver cannot satisfy. Async::HTTP's [`Protocol::HTTPS`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/https.rb#L49-L60) dispatches through the global `HANDLERS` table rather than the instance's, so configured and advertised protocols can disagree; one enabled set for both offers and selection prevents that. A closed enum keeps dispatch static, as the [taxonomy](client-connection.md#one-http-client-pool-contract) records.

### Scope

`HttpProtocols`, `HttpProtocol` and the factories in `base-http-protocol`; the error and option types and connection dispatch in `base-http-server` and `base-http-client`; plaintext and TLS establishment on both paths.

### Validation

Inspect the factory signatures for codec-pair returns and the client and server error types for engine-specific variants. Tests must cover the ALPN offer order for each enabled set, rejection of disabled identifiers, a missing identifier with and without HTTP/1 enabled, server detection given the preface or an HTTP/1 request one byte at a time, a request beginning with `P`, and early end of input during detection, with the selected engine receiving every inspected byte, and a detection stalled by the peer ending at the preface timeout. An HTTP/1-only build must still compile and pass its existing suites without the `http2` feature.

## Packages and dependencies

### Requirement

- `base-http-hpack` depends on neither `base-scheduler` nor `base-http`. Its public API owns its encoder, decoder, options, field references and errors; no upstream type appears in it as an alias or re-export. Its integer and Huffman primitives may be public for `base-http-qpack`, as a narrow module documented for that use.
- `base-http-hpack` is a native Rust port of `protocol-hpack`'s behavior, written to the Base interface rather than translated literally, with no production dependency on another HPACK implementation. Ported code and imported fixtures keep their MIT attribution and source revision. An independent Rust codec may be a development dependency, as a differential oracle in tests and fuzzing.
- `base-http2` depends on `base-http`, `base-http-hpack`, `base-message`, for interpreting sections by static-table index as [static table indices](#static-table-indices) requires, `base-endpoint` stream capabilities and `base-scheduler`. It must not depend on `h2`, Hyper, `http`, `http-body`, Tokio, or a concrete scheduler; those may be development dependencies for interoperability tests.
- `base-http-hpack-conformance`, the HPACK conformance suite, is published, so that any HPACK codec can be checked against it in process. It depends on `base-conformance` and on no implementation of a Base protocol nor any other HPACK codec, so that its own reference decoder, written from RFC 7541's text, judges every codec alike; `base-http-hpack` runs it as a development dependency. Its `.crate` file, which carries the whole of hpack-test-case, stays within 9.5 MiB, inside crates.io's limit of 10 MiB.
- `base-http-protocol`, `base-http-server` and `base-http-client` enable HTTP/2 through an `http2` feature. Without it, none of them depends on `base-http2` or `base-http-hpack`.

### Rationale

This applies the [component evaluation](components.md#recommended-direction) and [crate structure](proposal.md#3-crate-structure) to HTTP/2, and the runtime-dependency rule in the repository's agent instructions. `base-message` depends on no HTTP, scheduler or runtime crate ([its scope](https://github.com/base-rs/base-message/blob/main/design/scope.md)), so depending on it keeps that rule. The native port, with an independent codec only as a test oracle, was decided on 2026-11-20, because the decoder must deliver fields to a callback while bounding integers, strings and section size as it decodes, and reuse output storage. Of the evaluated candidates, `h2`'s codec is private and coupled to `http` types, `httlib-hpack` returns owned name and value vectors, and `fluke-hpack`'s encoder lacks Huffman output.

### Scope

The manifests and public APIs of these packages.

### Validation

Run `cargo bake conformance:check`, which rejects any of the suite's forbidden dependencies, and `cargo bake package:size base-http-hpack-conformance`. Inspect `cargo tree -e normal` for each package with and without `http2`, the public API of `base-http-hpack` for upstream types, and its source for attribution of ported code and fixtures. The [HPACK](hpack.md) note records `base-http-hpack`'s interface and the `protocol-hpack` behaviour it does not reproduce.

## Protocol core and connection driver

### Requirement

Frame decoding and encoding, connection state, stream state, flow control and HPACK state must be usable without a scheduler: given input bytes and the current time they produce events and output bytes, so fragmented, coalesced and adversarial input can be tested deterministically. A separate driver owns the transport directions.

Each connection has one driver, which:

- serializes all outgoing frames, never interleaving another frame inside a HEADERS/CONTINUATION sequence;
- keeps reading and processing control frames while any stream waits for application input, application consumption, flow-control credit or transport capacity; a full stream queue never parks the receive loop;
- awaits retirement of its transport directions before the socket is closed, as HTTP/1 does.

The client and server run connection drivers in one of two modes, chosen by the application per server and per client:

- Scoped, the default: drivers are polled within the server's or client's running operation, as HTTP/1 connections are now, without `Spawn`, so handlers and bodies may borrow from the caller. Connections interleave on whichever worker polls that operation.
- Spawned, opt-in: given a scope of the scheduler's scoped spawn, each connection's driver is its own task of that scope, so connections are scheduled independently across workers; handlers and options are created before the scope, and bodies need only outlive it. Server-wide and client-wide supervision keep admission, cancellation and joined retirement, and retain every task handle.

M6 provides both modes for HTTP/1; HTTP/2 uses them unchanged.

Every frame's header is written before its payload, once the payload's size is known; no header is held and filled in afterwards. A DATA frame's size is the least of what the body has, the frame size and both windows, taken under the connection's lock, and its payload reaches the output in one of two ways:

- A body that says what its next `try_read` adds, through `ReadableBody::available`, is read in place: the connection writes the header, then the body appends exactly that many bytes into the output, with no copy of a shared payload, under the lock. A read that breaks the promise, failing or appending another size, has its frame removed and its stream reset with `INTERNAL_ERROR`, so the framing stays whole.
- Any other body, one that must wait or one that does not say, is read into a list of the stream's own outside the lock, and the payload moved after the header with `BufferList::append_from`: shared data as handles, and own data copied when it is small, when sharing it would pin a larger storage, or when its storage cannot be shared, as a loan's cannot. When a frame takes only part of a list that is all own data, as with a client's large writes, or with a body's read when credit shrinks after the read, the list's data is first made one shared segment of its storage, where base-buffer allows it, so that this frame and the ones after it are ranges of it rather than copies, and the output holds no copy of them, but for frames of at most 1 KiB, while the writer is behind (#183).

Accounting a DATA frame looks its stream up once, and again only when the frame ends the stream.

Ready streams share connection output round-robin; one stream cannot monopolize output while others have data and credit. [RFC 9218](https://www.rfc-editor.org/rfc/rfc9218.html) urgency and incremental scheduling is not implemented: received PRIORITY_UPDATE frames are validated and otherwise ignored, counted in the shared frame budget, and the `priority` field reaches applications as an ordinary field. Whether to schedule by urgency is decided later from a page-load benchmark resembling a browser's requests, and applies to HTTP/3 as well.

On the server, in either mode, the connection's driver owns and polls the handler futures of its concurrent streams, bounded by the local stream limit; it does not spawn a task per stream. Handlers of one connection run concurrently, each awaiting independently and woken individually, and each has its own cancellation. In the scoped mode HTTP/2 adds no bound to the handler contract, the shared request interface of [middleware](middleware.md#shared-request-interface): no `'static` bound on handlers or bodies, and returned bodies may wrap the request body. The server offers no task per stream, not even as an option: a handler with CPU-heavy work spawns that work as a task of its own and awaits it, as the [server's documentation](../crates/server/readme.md#cpu-heavy-handlers) shows.

The connection's driver polls the handlers woken in the order they were woken (`crates/server/src/exchanges.rs`). Senders waiting for output room are woken in the order they came (#199), so polling them in that order hands the room on in that order. A replacement for the woken queue must keep wake order.

### Rationale

HTTP/2 multiplexes independent exchanges onto one transport, so the receive loop, ordered output and stream progress have different owners. These are the progress roles in the [duplex design](duplex.md#protocol-specific-progress-owners) and [proposal](proposal.md#http2). A deterministic core follows the [HTTP/1 framing requirement](proposal.md#stream-seam) and the planned QUIC core.

Writing each header first, with a body's size asked first, was decided on 2026-12-27, after an evaluation of the DATA write path ([nghttp2, h2o, Envoy and oghttp2, `h2` and Go](../benchmarks/http2/data-write-path.md)): the implementations that move payloads without a copy, nghttp2's `NO_COPY` read, oghttp2's `OnReadyToSendDataForStream` then `SendDataFrame`, and `h2`, all know a frame's size before its header, and a header held and filled in afterwards breaks when a read that lends the list's room moves it. It supersedes the held headers of 2026-12-26, and base-buffer removes `hold`, `held_mut` and `Held` before 0.5.0. Counted through the connection, 16 frames to a write, a 4 KiB DATA frame read in place costs 436 instructions and one moved from the stream's list 501, against 971 with a held header; a body reading into the list's own room costs 510 in place against 1,918 and an allocation before.

A sans-I/O core with one driver per connection, server handler futures polled by the connection's driver rather than spawned per stream, round-robin output with RFC 9218 priorities ignored until a page-load benchmark, and the two driver modes were decided on 2026-11-20. Polling handlers within the connection's driver gives the same concurrency as Falcon's task per request, whose fibers share one reactor thread, while keeping connection state on one core and avoiding a task allocation and cross-thread wake-ups per request. The current server and client poll every connection within one `FuturesUnordered` (`crates/server/src/lib.rs`, `crates/client/src/driver.rs`); the scoped mode keeps that shape so borrowed handlers and bodies remain usable, and the spawned mode provides parallelism across connections for applications that can meet its bounds. Either way one connection is capped at one core at a time, which matters for a few heavily multiplexed connections, such as a proxy's upstream; a handler can still spawn its own CPU-bound work.

Offering no task per stream, and documenting that a handler spawns its CPU-heavy work and awaits it, was decided on 2026-12-31 from measurements on hana, a 4-core Xeon E3-1240 v6, with h2load over loopback against base-http and against hyper 1.13 with h2 0.4 on Tokio, which runs each stream as a task:

- **A connection's state lock is uncontended.** It is taken by one thread at a time, and from another thread only when a timer fires: the server made no futex calls per small request, where hyper on 4 threads made 4.4–5.5, its streams on any worker sharing one connection lock. A request body moved into another task takes its stream's queue lock and the connection's signal lock instead, and a handler woken from another thread, as when spawned work finishes, takes the connection's wake list.
- **Spawned work scales with workers, as a task per stream does.** On one connection with 128 streams, each request hashing for about 52 µs, work in the handler stayed at 17.5k requests a second on 1 worker and 16.6k on 4, and the same work spawned by the handler reached 17.4k, 32.7k, 51.7k and 61.7k on 1, 2, 4 and 8 workers, against hyper's 15.9k, 30.1k, 43.1k and 47.6k; the in-handler figure on 4 workers is from an earlier hold with the same work. The 4 and 8 workers ran on 3 physical cores, so about 3.5 times one worker was the most to expect; on 8 workers spawning reached 3.5 times and hyper 3.0 times, and on 4 spawning used 74 µs of CPU per request against hyper's 81. With 16 streams, hyper was ahead on 2 workers, 29.8k against 27.5k, and behind on 4 and 8, 40.0k and 36.2k against 49.0k and 53.8k. Only the hashing moves, with one wake between threads per request, while every frame operation stays on the connection's core.
- **Polling streams in the driver costs neighbouring connections little.** On one worker, 64 light connections' p99 latency was 159 µs alone, 383 µs beside a connection of 128 streams of small requests and 116 µs beside a bulk download, against hyper's 194, 1,112 and 1,760 µs on one thread. The driver yields after each frame, and the scheduler polls for I/O at each yield, which is the likely cause.

A task per stream would be the handler's spawn made for every request, and would pay a task allocation, a wake between threads for each output chunk and each return of credit, and `Send` handlers and bodies that outlive the tasks' scope, or `'static` ones under `Spawn`, which the scoped mode does not require, even for the many handlers that only wait on I/O; only the application knows where its CPU work is. In the scoped mode, a handler served within the scheduler's scope, and given it, can spawn work that borrows what outlives the scope. Revisit this if a real workload's handlers cannot hand their work off, or if spawned work that streams many small chunks back to a response body proves costly per chunk; that cost, a wake of the connection's task for each chunk, is not yet measured.

Keeping wake order was decided on 2026-12-31, when #205, an atomic bitmap of the woken slots that polled them in slot order, was closed. On one connection of 128 streams of 64 KiB responses, the bitmap raised the scheduler's readiness turns per request by about 30–48% under callgrind on aiko, 0.307–0.346 against main's 0.233–0.237, while the connection's wakes stayed level. On hana it cost 4% more cycles, though it ran 1% fewer instructions; on 1 KiB responses it was 1% faster. Main's own queue sorted into slot order did the same, and the bitmap with its wakes stamped and polled in wake order did not.

### Scope

`base-http2` and its integration into the client and server, including the driver modes of `base-http-server` and `base-http-client`.

### Validation

Core tests run without a scheduler and deliver each test input byte by byte and fully coalesced. A test stalls one stream's consumer with a full queue while PING, SETTINGS and other streams continue. A test with two streams and limited credit shows both make progress. A test runs handlers that await concurrently on one connection and shows their total time is that of the slowest, not the sum, and that a reset cancels only its own handler. Inspect the server for a task spawned per stream. Inspect `Exchanges::poll` for polling the woken handlers in wake order; a replacement for its woken queue is measured on one connection of 128 streams of 64 KiB responses under callgrind, and must keep the scheduler's readiness turns per request at those of the wake-order queue, about 0.23 (Rationale). The server's documentation compiles, as doctests, a handler that spawns its work and one that spawns work borrowing from outside the scope, and a test serves a request through such a handler, its work borrowing from outside the scope and running on a worker. In the scoped mode, a server and a client run with a handler and a body borrowing from the caller's scope and no `Spawn` capability. In the spawned mode, connections of one server and of one client make progress on more than one worker, and shutdown joins every connection task.

## Flow control and retained memory

### Requirement

- Received DATA beyond the stream or connection receive window in effect is a `FLOW_CONTROL_ERROR`, of stream or connection scope respectively. Padding counts against the windows.
- Receive credit is returned when the application's read consumes the data, that is, by the read that hands the data over, and never on arrival. Data discarded by the endpoint, for a reset or closed stream or abandoned input, returns its connection credit immediately.
- Unread buffered data per stream never exceeds the stream window in effect, and per connection never exceeds the connection window in effect. Data the application keeps after reading it is the application's memory and is not charged to the connection. Stream admission and flow-control credit are accounted separately.
- A change to the peer's `SETTINGS_INITIAL_WINDOW_SIZE` adjusts every open stream's send window by the difference. A value above 2³¹−1, or a change that makes any window exceed 2³¹−1, is a connection `FLOW_CONTROL_ERROR`. A WINDOW_UPDATE that makes a window exceed 2³¹−1 is a `FLOW_CONTROL_ERROR`, and one with a zero increment a `PROTOCOL_ERROR`, each of the scope of the window it names.
- When this endpoint lowers its initial window, the peer may send against the previous window until it has processed the change; the receive window in effect follows the rule for pending settings under [abuse limits](#abuse-limits).
- Data on a stream whose input has completed or been abandoned is discarded within the window, and a reset is issued when policy stops the input.

### Rationale

Returning credit on the consuming read, never on arrival, with unread data bounded by the advertised windows and data kept after reading left as the application's memory, was decided on 2026-11-20: what matters is backpressure. Async::HTTP returns credit in the same place, in [`Input#read`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/http2/input.rb#L26-L30), but `protocol-http2` neither enforces receive windows nor ties the connection window to consumption, so a peer, even a compliant one, can make the server buffer up to every stream window at once. The [proposal](proposal.md#http2) requires admission and credit to be separate limits. Window arithmetic follows [RFC 9113 §6.9](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.9), including §6.9.3 on reducing the window.

### Scope

`base-http2` input bodies, receive windows and WINDOW_UPDATE emission and receipt.

### Validation

Tests send DATA that overruns each window, retain received chunks without reading, read and keep chunks, and drop an incoming body with data buffered. Assert the error scope and code, that no WINDOW_UPDATE is sent before reads, that a read returns credit for what it handed over, and that unread buffered bytes stay within the windows in effect. Tests cover WINDOW_UPDATE overflow and zero increments on a stream and on the connection, an initial window change that overflows an open stream's window, and DATA sent against the previous window after this endpoint lowers it.

## Receive storage

### Requirement

- After a read of 8 KiB or more, a connection's input takes its storage from a pool of its own once its storage must move, of eighteen 20 KiB slots, 360 KiB: one for each 16 KiB frame within the unread limit below, since a slot holds one such frame and the next one's header, which moves on; one for the frame being read; and one the pool keeps free. A DATA frame's payload reaches the application in the slot it was read into, without an allocation or a copy, and with base-buffer 0.5.2 without zeroing a slot more than once, while the pool has a slot free; when it has none, the payload is copied, as it is when it is less than half a slot.
- While more than 256 KiB of DATA, sixteen frames of the default maximum size, wait unread on the connection, the reader yields after each read, so that the handlers that read them run and release their slots before it reads again. It yields rather than stops, so that other streams' frames, PING and SETTINGS are still read while one handler has stopped reading; flow control bounds what that handler holds. The count is the connection's received DATA whose credit has not been released, which includes data read whose release the writer has yet to make.
- While the input reads into its pool, a frame of at least half a slot, with a payload of at most 64 KiB (`RESERVED_FRAME_SIZE_LIMIT`), is read to its end and the next frame's 9-byte header, with that room reserved first, so that a slot ends where a frame does and only the header moves to the next slot, rather than the start of a frame of up to 16 KiB, copied while the payload before it holds the slot. A slot holds such a frame of the default maximum size, the next header and about 4 KiB of smaller frames before it, such as a request's HEADERS; a larger one, under a raised `frame_size_limit`, is read so while the input's storage is no larger than twice its payload: into a slot of a second pool when its payload is at least half of one, as below, and into one heap block when it is smaller, since base-buffer moves held heap storage to storage as large, up to 4 MiB; otherwise it is read as frames over a slot were before. The second pool's slots each hold a frame of a 64 KiB payload and two headers, six of them, about 384 KiB: one for each such frame within the unread limit, one for the frame being read, and one the pool keeps free. It is built when the first such frame comes, so never for frames of at most 32 KiB, and its payloads, at least half a slot, are shared from it while it has a slot free. With fewer than two slots free, as while the application keeps payloads in the others, the input takes no new slot of it, since a payload read into the last free one would be copied when taken: a frame is read into the storage the input has if nothing else holds it and it fits the frame, and into a heap block otherwise, as on main. From a slot or a held block, base-buffer sizes the block for the frame, or at twice the storage it outgrows, so that its payload is about half of the block or more and shared rather than copied, and a frame header commits a block of at most about 128 KiB ahead of the frame's bytes. In rarer cases, such as from a block just short of the frame and the next header, which base-buffer doubles, an unheld one that cannot be compacted, which grows from where its data sits, or a larger free block base-buffer reuses, the payload may be copied, as on main. Most frames reserved in heap storage take a block of their own, which the allocator zeroes: 24 KiB frames under a 64 KiB limit cost 20% more user cycles than main for 93% fewer bytes copied, as measured below. A frame with a payload over 64 KiB grows its storage as its bytes come, as on main: base-buffer at least doubles storage it outgrows, or moves held storage to storage as large, up to 4 MiB. Otherwise, while the frame whose start the input holds fits a slot, a read fills at most the room left in a slot after it, so that a partial frame and the read after it share one slot rather than moving to larger storage; a frame larger than a slot is read without that limit.
- 250 ms after the input's last read of 8 KiB or more, its storage returns to the heap, a partial frame moving with it; smaller reads do not put it off: PING and small messages are copied out of the pool, and a peer sending large frames in small reads goes back to the heap's storage, as before the pool. Each pool is kept while the application holds any of its slots, the reader looking again after 250 ms, and after twice as long each time it finds one of either's held, up to 8 s, and the next read into it uses it again, so that a connection holds one slab of each at most; at the first look that finds none of a pool's slots held, that pool is dropped and its slab freed, so that, once the input has returned to the heap, a slab outlives the last payload dropped from it by 8 s at most, and a payload kept in one pool does not keep the other; while bulk reads come, the second pool is kept, used or not, until 250 ms after the last. The period is a documented constant of the driver, not an option.
- The connection's one timer meets this deadline with its others, set once for each period however many reads come, and is polled only when it has fired or been set, so that a connection receiving data does not read the clock on every wake.
- Frames larger than a slot, under a raised `frame_size_limit`, are read into the second pool's slots or storage from the heap, as above. Slots stay 20 KiB, and the second pool's 64 KiB and two headers, whatever `frame_size_limit` is advertised: base-buffer shares a piece of a slot only when it is at least about half of it, so slots of more than 32 KiB would copy the 16 KiB payloads that peers keep sending under a raised limit, and a slab sized for 16 MiB frames would reserve 32 MiB a connection.

### Rationale

Asked on 2026-12-28 "Should HTTP/2 use a per-connection pool sized to the receive window, dropped after about 250 ms idle (option 1), or copy every payload (option 2)?", the user answered: "Option 1 makes sense as a starting point but we should probably consider this a starting point in terms of achiving zero copy. Pools make total sense." Until then, each 16 KiB frame cost a 32 KiB allocation and about 32 KB of zeroing, since a payload handed to the application pinned the storage it was read into; and a partial frame with a read after it could exceed 32 KiB, moving the input to 64 KiB storage, whose 16 KiB payloads are copied, a mode in which 64 KiB uploads took 74–81 µs rather than 55–59 µs under glibc's dynamic thresholds. Copying every payload removed that mode but kept the allocation and added a copy of every byte. One pool shared by a server's connections cost 1.8–2.5 µs to acquire and release a slot at 32 threads, more than the heap.

Asked on 2026-12-29 "Should the HTTP/2 receive pool be sized to the reader's bound, 18 slots or 576 KiB per connection, instead of the receive window, with the 1 KiB cost removed before it merges?", the user answered: "Yes". This replaces the pool's size in their decision of 2026-12-28; the pool stays a connection's own, released when idle. Sized to the window, a pool held about a window of slots on each busy connection: the reader read up to a window between waits, and a slot holding unread payloads stays in its connection's pool, whereas heap blocks one connection frees serve the next. Uploading 16 MiB bodies on 16 connections at once, peak memory was 25 MiB (15–35) against main's 5 MiB, and on 64 connections 87 MiB (66–127) against 10 MiB. Yielding after every 64 KiB or 256 KiB read instead bounded memory less on a quiet host and cost up to 6% more instructions on 64 KiB uploads; the bound on unread data costs nothing while handlers keep up. Transparent huge pages, where enabled, may back a 2.1 MiB slab with a 2 MiB page once one slot is touched, which a 576 KiB slab never is. Measured on 2026-12-29 against main, with huge pages as the host enabled them:

| 16 MiB uploads | Instructions | CPU | Peak memory, 16 connections | Peak memory, 64 connections |
|---|---|---|---|---|
| Main | | | 5.2 MiB | 10.4 MiB |
| Window of slots, no bound | −1.6% | −3.5% | 24.8 MiB (15.5–34.5) | 87.0 MiB (65.9–127.3) |
| Window of slots, bound | 0.0% | −3.4% | 12.3 MiB (8.7–25.6) | 35.1 MiB (23.2–68.2) |
| 18 slots, bound | 0.0% | −2.6% | 10.3 MiB (8.5–12.0) | 35.4 MiB (23.6–36.2) |

The bound gives up the pool's instruction saving on large uploads, but keeps its CPU saving, 2.6–3.9% less than main, as page faults halve; on 64 KiB uploads both pools cost 0.9–1.3% fewer instructions than main. Memory still grows with busy connections, about 0.5 MiB each against main's 0.1 MiB; one pool shared by the connections would remove that, at the cost of acquiring from it above. Neither pool copied a payload for want of a free slot at 16 or 64 connections; with one handler in each burst of 32 waiting 300 ms before it reads, 18 slots copied 0.13% of payloads, 21 KiB for each 16 MiB request, where a window of slots copied none. Counting unread data exactly, by taking the releases bodies had signalled before comparing, made no measurable difference.

A review on 2026-12-29 found that, while the reader dropped its pool each time the input returned to the heap, a handler that had not yet read its body, with the peer sending a bulk read in each idle period, made the connection build a slab for each period, the payloads waiting holding the earlier ones: 16 slabs, 9 MiB, for 512 KiB unread, and 18–24 MiB under a 1 MiB window. base-buffer's `SlotPool::available_count`, which the coordinator decided on 2026-12-29 to add for 0.5.2, lets the reader keep the pool until the application holds none of its slots, so that a connection holds one slab at most. A weak handle to the pool, which the next bulk read would upgrade, would need no timer, but dropping a pool's last handle closes it, and reopening it would mint claims anew for the slots returned since, unsafe bookkeeping for what a count of free slots does in safe code. The same review found that any read put off the return to the heap, so that a PING every 200 ms kept a pool for good; only reads of 8 KiB or more now do. Its second round found that looking again every 250 ms would wake a connection whose application keeps a payload, such as a cache keeping uploaded bodies, four times a second for as long as it lives; the wait doubles at each look, up to 8 s. Such an application pins a 576 KiB slab with each payload it keeps, where a heap block pinned 32 KiB, which is why the body's documentation asks it to copy what it keeps.

Measured on 2026-12-28 against the previous storage, posting 16 MiB bodies over 32 streams, a frame costs 0.06 allocations rather than 1.04, and no 32 KiB block or zeroing; `recv` calls are unchanged, and the 64 KiB mode is gone. An idle connection holds 61–63 KiB rather than 97–106 KiB, and one whose handler never reads 1,769–1,803 KiB rather than 1,834–1,857 KiB, bounded by the window either way; a pool of the window's size that was never released would hold 1.5 MiB idle. Without a bound on unread data, fewer slots copied more payloads under load: posting to 64 connections at once, 66 slots copied 7.7% of payloads, 34 slots 46% and 4 slots 97%. Building a pool at the start of a burst that follows an idle period costs 4–6 µs. Meeting the idle deadline through the timer, polled on every wake, cost 5–9% more instructions on 16 MiB uploads, since each poll of a sleep reads the clock; polled only once its waker has fired, it costs 0.5–1.0% more than a pool never released, with the same wall time.

Asked on 2026-12-29 "Should 4a go ahead with this residual of about 0.35% in instructions, and no cost in cycles?", the user answered: "agree". Measured that day over five lld links of each build with sections shuffled, against main with the HPACK static-strings change, a 1 KiB request costs 37 more user instructions on one connection, 11,352 against 11,315 (+0.33%), and 42.5 more on 16 connections, 12,127 against 12,084 (+0.35%), both outside main's spread across links; cycles differ by +0.09% and −0.43%, within it. Of the 31 more instructions the server's own code runs, counted exactly, about 10 are work the pool brings: the reader's idle deadline, read limit and bound, and the count of unread data. The rest is inlining, drops reached through one more out-of-line call, and glibc's heap state: both builds make the same five allocations a request, of the same sizes, each freed on the thread that made it, but more of 4a's miss glibc's per-thread cache. Keeping the input's heap storage while the pool serves it, or fixing glibc's mmap threshold, changes neither.

Measured again on 2026-12-29 in the same way, with the pool kept while its slots are held, three rounds of each of the five links against main: 16 MiB uploads on 16 connections cost 0.85% fewer user instructions than main, 9.47 M against 9.55 M a request, 15% fewer user cycles, and 3.5% less CPU, 521 against 540 ms for each burst of 32; on 64 connections, 0.81%, 16% and 3.1% less; 64 KiB uploads, 1.2% fewer instructions and 13% fewer cycles. Each of these means lies outside the range of main's link medians, except 64 KiB CPU, 1.0% less, which lies within it, as wall time does. Where the earlier runs found that the bound gave up the instruction saving on 16 MiB uploads, these find 0.85% fewer; the runs differ in the links' shuffled sections, main's HPACK change and the kept pool, and which of them accounts for it was not measured. A 1 KiB request costs 37 more instructions on one connection and 29 more on 16, and CPU within main's spread. No burst of either build took more than 1.3 times its case's median, so neither was bimodal in these runs. Page faults stayed as in the earlier runs: 902 a burst of 16 MiB uploads against main's 172, where the bound had halved the 2,003 of a pool sized to the window. Each burst's new connections build their slabs, and the kernel zeroes the pages they touch, where main's connections reuse heap blocks the earlier ones freed. The CPU saving is in user time, from the allocation and zeroing of a 32 KiB block for each frame the pool removes. Peak memory was 10.4 MiB against 5.2 on 16 connections, and 30.6 against 9.5 on 64.

On 2026-12-30 the coordinator decided on slots of 20 KiB whatever `frame_size_limit` is advertised, eighteen of them, and on reading frames with payloads of up to 64 KiB to their end in reserved room. base-buffer 0.5.3 shares a piece of a slot only when it is at least about half of it, so the 68 KiB slots a 64 KiB limit would need copy 16 KiB payloads; 20 KiB slots make the slab 360 KiB rather than main's 576 KiB, 216 KiB less a connection, 864 MiB at 4,096 connections, while an idle connection holds about 31 KiB either way. Reserving frames over 64 KiB whole would commit up to the advertised maximum, zeroed, ahead of a frame's bytes; a bound on what a connection commits ahead of arrival would allow it. Reserving a frame larger than a slot only from a slot, a rule that needs nothing of base-buffer's growth, copied 566 KB a MiB of 24 KiB frames, more than main's 331 KB, since after the first such frame the input is in a heap block. The rule kept follows base-buffer's doubling and its moving held storage to storage as large, which is what saves 24 KiB frames their copies; the coordinator decided that day to document the rarer cases where it falls back to main's behaviour rather than add a clause for each. Measured on 2026-12-30 against main on base-buffer 0.5.3, bytes copied by counting on one host, and the rest over five lld links of each build with sections shuffled, three rounds on another:

| Case | Bytes copied a MiB, main → o2m | User cycles | CPU | Peak memory |
|---|---|---|---|---|
| 64 KiB uploads | 864–878 KB → 541–543 B | −7.9% | +0.2% | −26% |
| 16 MiB uploads | 690–796 KB → 446–465 B | +3.0% | +0.7% | −27% |
| 16 KiB frames, 64 KiB limit | 852–874 KB → 559 B | −38% | −14% | −26% |
| 24 KiB frames, 64 KiB limit | 330–331 KB → 24–25 KB | +20% | −6.1% | −20% |
| 1 MiB frames, 1 MiB limit | 2.8–3.3 KB → 8–24 KB | −0.7% | +0.4% | −14% |
| Keeping 16 KiB payloads | 1,756–1,759 KB → 871 KB | −12% | −3.2% | −14% |
| Keeping 4 KiB payloads | 1,122–1,130 KB → 1,266 KB | +0.4% | −4.8% | −13% |
| 1 KiB requests | 10–13 KB → 11 KB | +0.3% | −1.7% | −21% |

These cells lie within the range of main's means across links: the cycles of 16 MiB uploads, 1 MiB frames, keeping 4 KiB payloads and 1 KiB requests, and the CPU of 64 KiB uploads, 1 MiB frames, keeping 16 KiB and 4 KiB payloads and 1 KiB requests. Bytes copied leave out what `realloc` copies when it moves a block it grows, which mainly 1 MiB frames do. 24 KiB frames cost more cycles because about four in five take a fresh 40 KiB heap block, which `calloc` zeroes, where main reads them into its 32 KiB slots, moving about a third of their bytes; o2m runs 21% fewer user instructions on them, and 6.1% less CPU with half the page faults. On 64 KiB uploads o2m runs 7.6% more user instructions, about 2,200 a request, of which callgrind places about 1,000 in the scheduler's idle loop, against 52 more in the HTTP/2 and buffer code, as the server waits longer for its client. Keeping 4 KiB payloads copies 136–144 KB a MiB more, 129–139 KB of it in moves, the cost of smaller slots: payloads under half a slot are copied either way, and 20 KiB slots compact the partial frame at their end twice as often as 32 KiB ones, 768 times against 384–390 in 3,200 requests, about 3.9 KB each.

On 2026-12-30 the coordinator chose a second pool of frame-sized slots for frames larger than a slot with payloads of more than 32 KiB, over reserving frames only within a slot, or sizing the one pool's slots from the advertised `frame_size_limit`. Before it, a 64 KiB frame took a heap block of its own, allocated and zeroed for each frame. Measured on 2026-12-30 against main on another host, nine runs of each case, with both ends at 64 KiB frames: 64 KiB downloads took 0.51 of main's user cycles, 16 MiB downloads 0.57 on 32 streams and 0.29 on one, and the 16 MiB downloads no page faults where main took about 1,650 a request. #191's 24 KiB frames and 16 KiB frames under a 64 KiB limit took 0.99 and 1.00 of main's cycles, since neither builds the second pool; slots sized from the advertised limit took 1.69 on the latter, copying its 16 KiB payloads, and reserving only within a slot 1.17 on the former. At 4,096 connections streaming 64 KiB frames, it held 421 KB resident a connection against main's 420 KB, since only the slots used are touched. The slab of each pool is a connection's own, and a payload the application keeps pins its pool's slab, the first's 360 KiB or the second's 384 KiB. Measured the same way with the application keeping its latest 8 payloads of each request, over 16 connections, the second pool took 0.72 of main's user cycles and 1.29 of its peak memory, about 170 KiB a connection more: the kept payloads hold the second slab's slots, and the frames past them take heap blocks, as on main. The coordinator accepted that on 2026-12-30, runtime efficiency first: the extra is at most the second slab, 393,324 bytes a connection, 1.5 GiB at 4,096 connections. The coordinator also chose then to drop each pool once none of its own slots is held, rather than keep both while either has one held, so that a single payload kept in the second pool after the exchange does not keep the first's slab too, 761,964 bytes a connection where main holds the payload's heap block; the first pool is then built again by the next bulk read, one slab allocation an idle period.

### Copies remaining

Between the socket and the application these copies remain, as steps towards receiving and sending without a copy; none is built yet.

Receiving:

- The kernel copies each read into the input's slot. A completion-based reader, such as io_uring's, could take slots as the kernel's provided buffers, removing the choice of buffer for each read but not the copy, which only the kernel's zero-copy receive removes.
- Over TLS, base-endpoint copies ciphertext into rustls's buffer (`read_tls`), and rustls copies the plaintext it decrypts into the input (`reader().read`). rustls's unbuffered interface decrypts in place, so records read into a slot would be decrypted there, removing both copies.
- A payload in a slot under half of it, under 10 KiB, is copied into storage of its own size: base-buffer shares a piece of a slot when it is at least half of it, and a smaller piece of 512 bytes or more only while the input shares freely and the slot's whole slab is at most 64 KiB or four reads, whichever is more, which the input's 360 KiB slab never is; either only while the pool has a slot free. From base-buffer 0.5.3, a payload of 512 bytes or more in a heap block, as the input reads before its pool and after returning to the heap, is shared whatever part of the block it is while the input's storage is the whole block, at most 64 KiB, four 16 KiB reads, and the heap storage the input moved off that pieces still hold stays under four reads; otherwise it is shared only when it is at least half of the block. A piece of a slot pins more: while it is held, it keeps its pool's whole slab, 360 KiB, allocated, after the connection ends too, where a piece of a heap block keeps at most 64 KiB, or about twice its length when larger; an application keeping payloads beyond the exchange, such as a cache of uploaded bodies, copies them, as `IncomingBody`'s documentation says. base-buffer could share smaller pieces of a slot, or a pool of smaller slots could take them, removing the copy of small frames and of a body's last frame; slabs of fewer slots, or slots allocated one by one, would bound what a kept payload pins.
- When the pool has no slot free, as when the application keeps payloads after reading them, payloads are copied. A pool that grows within a bound while the application holds its slots would remove that copy.
- A partial frame moves to fresh storage when its slot fills, as after a short read or among frames under half a slot; a frame of at least half a slot is read to its end, so that only the next header moves. Before that rule, reads of 16 KiB never ended on a frame boundary, and the start of each next frame moved: 82–84% of each 64 KiB upload's bytes and 66–76% of each 16 MiB upload's were copied once, measured on 2026-12-30 with base-buffer 0.5.3, against under 600 bytes a MiB with it.
- A stream's queue copies pieces of at most 1 KiB into the application's list rather than handing over their segments, since a segment of its own costs more than copying it.
- Each slot is zeroed once, the first time its pool hands it out, since reads take `&mut [u8]`, which must be initialized. Asked on 2026-12-28 "Should base-buffer's `SlotPool` allocate its slab uninitialized and zero each slot the first time it's used, released as a base-buffer patch?", the user answered: "If it's safe to do so, I have no problem not zeroing them." Never zeroing would need reads into uninitialized memory, as `BorrowedBuf` or `ReadBuf` allow, across base-buffer, base-endpoint and base-scheduler: a later step, whose worth the measurements below bound.

Sending:

- The driver's output queue holds DATA payloads as handles on the stream's storage: shared data as it is, and own data longer than the frame takes made one shared segment the first time a frame cuts it (#183). While the writer is behind, the blocks of the writes whose frames the writer and the output still hold stay alive, those frames up to about twice the output's limit, plus the block the sender fills next, besides up to two it keeps to reuse: for writes longer than about twice that limit, two blocks of about the write's size, where before it held one and the output held copies. It copies, through `append_from` to `extend`, own data a frame takes whole that base-buffer would not share, own data in storage that cannot be shared, as a loan's, and a frame of at most 1 KiB. A payload allocated from a provider leaving room for the 9-byte frame header before it, base-buffer's `Layer`, would be framed in place.
- Over TLS, rustls copies plaintext into its records (`writer().write_vectored`), and base-endpoint copies the records out (`write_tls`). A payload from a provider layered over TLS, with its 5 bytes of headroom and 17 of tailroom, could be encrypted in place through rustls's unbuffered interface.
- The kernel copies each write. Payloads in a pool registered with io_uring could be sent without that copy (`SEND_ZC`), above the size at which it pays.

### Scope

The `base-http2` driver's input, for the server and the client.

### Validation

Tests read bulk input into the pool, keep reading within the idle period so that the release is put off, release it with a partial frame buffered and complete the frame afterwards, read frames larger than a slot, into the second pool's slots when their payloads are at least half of one, and into heap blocks rather than its last free slot while the application keeps payloads in the others, keep each pool while the application holds a slot of it, and drop either at the next look while the application holds only slots of the other, and hold more data unread than the limit and the pool's slots, asserting that the reader yields only beyond the limit, still answers PING, and that every body arrives whole; a test counting the server thread's allocations asserts that 64 KiB frames, once the input is warm, take no large allocation each. Benchmarks count allocations, copies, zeroing and `recv` calls per frame, payloads copied for want of a free slot, and measure idle, stalled and peak memory per connection.

## Header blocks and field validation

### Requirement

The HPACK decoder bounds integer length and value and string length, and reports the decoded field section size and field count incrementally as it decodes, rather than after decoding a block. Truncated input, invalid Huffman padding, EOS in a string, an out-of-range index, an integer or string over its bound, and a table size update above the local limit or after the first field representation of a block are decoding errors with typed causes. HTTP/2 maps every decoding error to a `COMPRESSION_ERROR` connection error.

The HTTP/2 core:

- limits a header block, including all CONTINUATION frames, to a configured byte size, exceeding which is a connection error, and limits the CONTINUATION frames per block as [abuse limits](#abuse-limits) require; any other frame interleaved within a block is a connection `PROTOCOL_ERROR`;
- decodes every received header block, including blocks for streams it is about to reset, refuse or ignore, so the decoder's dynamic table stays synchronized;
- advertises `SETTINGS_MAX_HEADER_LIST_SIZE` and enforces it, and the fields-per-section limit, on received sections. Past either limit the decoder keeps processing the block, updating its dynamic table, without delivering further fields, so its work stays proportional to the block's bytes. The server answers such a request with 431, the client fails such a response with a stream reset, and the connection continues;
- uses the smaller of the peer's `SETTINGS_HEADER_TABLE_SIZE` and a local cap for the encoder table;
- validates received sections before exposing a request or response: pseudo-fields precede regular fields, appear at most once, and are known and permitted for the message type; names contain no bytes 0x00–0x20, 0x41–0x5A (uppercase) or 0x7F–0xFF, and no colon except the leading colon of a pseudo-field; values contain no NUL, CR or LF and do not begin or end with SP or HTAB; the connection-specific fields `connection`, `keep-alive`, `proxy-connection`, `transfer-encoding` and `upgrade`, and `te` other than `trailers`, are rejected; `content-length` is ASCII decimal digits only, repeated values agree, and the received data length must match it; ordinary requests carry `:method`, `:scheme` and a non-empty `:path`; CONNECT carries `:method` and `:authority`, with `:scheme` and `:path` omitted; extended CONNECT carries `:protocol`, `:scheme`, `:path` and `:authority` and is accepted only after this endpoint advertised `SETTINGS_ENABLE_CONNECT_PROTOCOL`; responses carry `:status` and no other pseudo-field;
- maps pseudo-fields to `RequestMetadata::{method, scheme, authority, path, protocol}` and `:status` to `ResponseMetadata::status`, sends `content-length` as resolved by `declared_length`, and resets the stream when a body contradicts a declared length, as the [implementation notes](implementation.md#semantic-core) require of HTTP/2. Base fields keep the case they were constructed with, so the encoder lowercases names on send. Outgoing messages are checked against the other rules before any frame is written, and an invalid response gets the same bodiless 500 and handler-error report as HTTP/1, without closing the connection.

Malformed messages are stream errors of type `PROTOCOL_ERROR`, as [RFC 9113 §8.1.1](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.1.1) requires.

### Rationale

The reviewed HPACK decoder and CONTINUATION handling allow unbounded CPU and memory per header block, and the reviewed field validation passes CR, LF and most connection-specific fields, which a proxy forwarding to HTTP/1 would turn into smuggling. Undecoded blocks corrupt the shared compression state ([RFC 9113 §4.3](https://www.rfc-editor.org/rfc/rfc9113.html#section-4.3)), so a section over the list size cannot simply stop decoding; discarding fields while still processing the block keeps the table synchronized and lets the oversized section fail alone, as [RFC 9113 §10.5.1](https://www.rfc-editor.org/rfc/rfc9113.html#section-10.5.1) permits. An indexed reference costs constant work when the field is discarded, so the block's byte limit bounds the work. Field rules follow [RFC 9113 §8.2-§8.3](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.2) and §8.5, and extended CONNECT follows [RFC 8441 §4](https://www.rfc-editor.org/rfc/rfc8441.html#section-4).

### Scope

`base-http-hpack`, and header decoding, validation and encoding in `base-http2`.

### Validation

Fuzz the HPACK decoder and the frame decoder. Import the `protocol-hpack` test cases and the [hpack-test-case](https://github.com/http2jp/hpack-test-case) corpus as conformance fixtures; record their provenance and licenses. Tests cover integers longer than the bound, oversized strings, a section over the list size and one over the field count, each followed by a request on the same connection that uses the dynamic table, a block split across CONTINUATION frames past the byte limit, an interleaved frame, a block received for a stream being refused, each field validation rule, outgoing uppercase names, and a body shorter or longer than its declared length. Record decoding time for a maximum-size block.

## Static table indices

### Requirement

Fields named by HPACK's static table are handled by index, without hashing or comparing names, in both directions:

- The HPACK decoder reports, for each decoded field, whether its name came from the static table and at which index, in addition to the name and value bytes. Names from the dynamic table or sent literally are reported as text.
- Pseudo-fields named by static-table index are mapped into `RequestMetadata` and `ResponseMetadata` by a `match` on the index; literal pseudo-field names are matched as text.
- Where `base-http2` interprets a received section into a typed [`base-message`](https://github.com/base-rs/base-message) `FieldSection`, it uses the indexed path: statically indexed fields are passed as `FieldName::Indexed` entries of a `const` table built with `static_table_entries` over HPACK's 61 entries, so they are dispatched by declaration id, and other fields as `FieldName::Text`. Which sections `base-http2` interprets this way is chosen when that part is implemented, and benchmarked then.
- The HPACK encoder finds a name's static-table index with dispatch generated at compile time, branching on the name's length and first byte before comparing the few candidates, not with a hash table.

`Field` does not retain the static index: raw `Fields` delivered to applications keep their current representation.

### Rationale

The aim is to extract common fields without comparing strings. `base-message` provides compile-time classification of a protocol's static table for this purpose and leaves each protocol crate to define its own table. Its [performance requirements](https://github.com/base-rs/base-message/blob/main/design/performance.md) record two measurements: interpreting a whole section cost 2.6 to 2.9 ns per field with static-table ids and 4.7 to 5.0 ns by name; separately, dispatching one name cost 12.2 ns through a hash table of lowercased names and 5.7 ns with a jump on length and first byte. Pseudo-fields are protocol control data outside `base-message`'s scope, so the core maps them itself.

The user decided on 2026-11-20 that the decoders keep reporting static indices, that where a protocol crate interprets a section it uses the indexed path, and that which sections `base-http2` and `base-http3` interpret by index is deferred until that part is implemented and benchmarked. The user also decided on 2026-11-20 that `Field` does not keep the index for now.

Two future opportunities, not planned, were recorded on 2026-11-20:

- `Field` could retain a well-known name's identity after decoding, independent of protocol and mapped to each protocol's static table, so that interpretation of delivered raw fields and re-encoding, such as when proxying between HTTP/2 and HTTP/3, also avoid comparing names. HPACK's and QPACK's indices differ, so the identity could not be either table's index.
- A dynamic-table entry could remember the static name index it was inserted with, so that later references to it are also dispatched by index. Encoders commonly insert repeated fields, such as `user-agent` or `cookie`, with a statically indexed name and then refer to them through the dynamic table, so on a long-lived connection most repeated fields would otherwise arrive as text.

A benchmark of forwarding and interpretation would decide whether to explore either.

### Scope

The HPACK decoder's output and the encoder's static lookup in `base-http-hpack`, and pseudo-field mapping and any section interpretation in `base-http2`.

### Validation

Tests decode each static-table name as an indexed field and as a literal, and check that both produce the same metadata and, in each section `base-http2` interprets, the same declaration. Inspect the encoder's and core's static-table lookups for hashing, and each section interpretation in `base-http2` for names passed as text when the decoder reported a static index. When a section is first interpreted by index, measure it by index against by name with `base-message`'s interpretation benchmark workload and record the result.

## Stream lifecycle, errors and cancellation

### Requirement

- Stream and connection errors stay distinct. A stream error resets one stream; only connection errors send GOAWAY and close.
- A HEADERS frame that would exceed the local stream limit is decoded and refused with `REFUSED_STREAM`, which the peer may retry.
- Closed streams are not retained, apart from the record of resets below; they are derived from identifier ranges. DATA received for a closed stream always counts against the connection window and returns its credit.
- A server keeps a bounded record of the peer's streams it reset: twice the concurrent stream limit, at least 50 and at most 8192, oldest forgotten first, so that it needs no timer. Frames on a stream in the record, or above the last stream this endpoint's GOAWAY processes, are minimally processed and discarded: header blocks are decoded, and DATA is dropped. A client that opens far more streams than allowed before it sees the server's SETTINGS has them refused, and once its refusals outnumber the record, its late frames on the oldest are errors.
- On the peer's other closed streams, DATA is a stream error, `STREAM_CLOSED`, whose reset enters the record and is charged to the reset budget, and HEADERS is a connection error, `PROTOCOL_ERROR`. That covers streams closed both ways, streams the peer reset and skipped identifiers, which cannot be told apart. A client's frames on its own closed streams are still discarded.
- Cancellation, exchange abandonment and body failure always reset the stream (`CANCEL` or `INTERNAL_ERROR`); they never send END_STREAM. Only a body that ends normally ends the stream normally.
- A stream reset by the peer fails the stream's incoming body read, and on the server cancels the handler and its response body. The server's per-stream cancellation is linked to the connection's.
- A client dropping or abandoning a response body resets the stream, unless the response has already ended. Pool admission is released exactly once, after the driver has processed the reset or normal completion.
- Interim responses are HEADERS without END_STREAM; 101 is never sent or accepted. Responses and requests carrying a protocol map to extended CONNECT as [protocol switching](protocol-switching.md) requires, including dropping HTTP/1 Upgrade offers that have no extended CONNECT mapping, such as `h2c`, so the request is sent as an ordinary request. Trailers are a final HEADERS frame with END_STREAM, carrying the trailers of the body's ended [frame](body-frames.md).
- Server push is disabled: the client advertises `SETTINGS_ENABLE_PUSH` 0 and treats PUSH_PROMISE as a connection `PROTOCOL_ERROR`; the server never sends PUSH_PROMISE.
- Stream identifier exhaustion stops new admission and starts graceful shutdown.

### Rationale

These follow [RFC 9113 §5](https://www.rfc-editor.org/rfc/rfc9113.html#section-5) and the [proposal's](proposal.md#http2) separation of input completion from stream abortion. [§5.1](https://www.rfc-editor.org/rfc/rfc9113.html#section-5.1) requires minimal processing of frames received after this endpoint sends RST_STREAM, lets an endpoint limit how long it does so, and makes other frames on a closed stream errors; [§5.1.1](https://www.rfc-editor.org/rfc/rfc9113.html#section-5.1.1) makes a skipped identifier's HEADERS a connection error. The `h2` crate likewise keeps the streams it reset, for 5 seconds and at most `max(2 × concurrent limit, 50)` of them, and treats HEADERS on any other closed stream as a connection error. protocol-http2 judges closed streams by identifier only: it ignores their DATA and ends the connection on any late HEADERS, even trailers for a stream it reset. Recording resets, decided on 2026-12-28, makes h2spec pass `5.1/8`, `/9`, `/11`, `/12` and `5.1.1/2`, and a late DATA in `5.1/5` gets its `STREAM_CLOSED` whichever side of the response's end it arrives on. Dropping Upgrade offers without an extended CONNECT mapping when a request crosses to HTTP/2 was decided on 2026-11-20. The reviewed implementation sends GOAWAY for excess streams and for late HEADERS on peer-initiated streams, and leaves handlers running after a reset; until a recent fix it also reported truncated output as complete on cancellation.

### Scope

Stream state, error mapping, body adapters and handler supervision in `base-http2`, `base-http-server` and `base-http-client`.

### Validation

Tests: a request over the stream limit receives `REFUSED_STREAM` and the connection stays usable; trailers and DATA arrive after a local reset and after normal completion and are discarded, with the dynamic table and connection window intact; cancelling or failing a response body mid-transfer produces RST_STREAM and never END_STREAM; a peer reset cancels a running handler; dropping a client response body releases admission exactly once; interim and trailer forwarding; a request with an `h2c` Upgrade offer sent as an ordinary request; PUSH_PROMISE to a client. Port the Async::HTTP [`rst_stream_mid_write`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/test/async/http/protocol/http2/rst_stream_mid_write.rb), [`response_close_on_stream_error`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/test/async/http/protocol/http2/response_close_on_stream_error.rb), [`connection_close_with_active_streams`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/test/async/http/protocol/http2/connection_close_with_active_streams.rb) and [`input_close`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/test/async/http/protocol/http2/input_close.rb) scenarios.

## Abuse limits

### Requirement

Each of the following is bounded by an option with a finite default, listed under [default limits](#default-limits); exceeding a limit sends GOAWAY with `ENHANCE_YOUR_CALM` and closes the connection:

- streams reset by the peer, or reset locally because of peer behavior, that do not complete normally, including streams refused before admission (rapid reset), in a token bucket;
- PING, SETTINGS, PRIORITY and PRIORITY_UPDATE frames, empty DATA frames without END_STREAM, and unknown frame types, in one shared token bucket;
- CONTINUATION frames per header block, and settings per SETTINGS frame;
- queued control output; acknowledgments waiting for transport capacity are a bounded queue, not unbounded memory.

Until the peer acknowledges a change to a local setting, the endpoint applies the more restrictive of the acknowledged and pending values where exceeding the limit has a non-fatal response: `SETTINGS_MAX_CONCURRENT_STREAMS`, refused with `REFUSED_STREAM`, and `SETTINGS_MAX_HEADER_LIST_SIZE`, answered as header blocks require. For `SETTINGS_INITIAL_WINDOW_SIZE`, `SETTINGS_MAX_FRAME_SIZE` and `SETTINGS_HEADER_TABLE_SIZE` it applies the acknowledged value, and switches to the new value on acknowledgment. The connection preface, the peer's first SETTINGS, and each SETTINGS acknowledgment must arrive within a configured time measured with the scheduler `Clock`.

### Rationale

[CVE-2023-44487](https://nvd.nist.gov/vuln/detail/CVE-2023-44487) and the HTTP/2 CONTINUATION flood showed that ordinary limits on concurrent streams do not bound work. The reviewed implementation has none of these limits, and enforces its own limits only after acknowledgment. A peer may legitimately use the previous window, frame size or table size until it processes a change ([RFC 9113 §6.9.3](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.9.3)), so treating that use as an error would fail compliant peers; the acknowledgment deadline bounds how long the previous value lasts. WINDOW_UPDATE frames are not counted, because a fast download legitimately produces many of them. Budgets derived from nghttp2's defaults were decided on 2026-11-20. [RFC 9113 §10.5](https://www.rfc-editor.org/rfc/rfc9113.html#section-10.5).

### Scope

`base-http2` options and connection state.

### Validation

A test for each limit shows GOAWAY with `ENHANCE_YOUR_CALM` at the threshold and normal operation below it. A peer that never acknowledges SETTINGS meets the stricter stream and header list limits, and a peer sending against the previous window or frame size before acknowledging a reduction is not treated as an error. A peer that never sends the preface or SETTINGS, or never acknowledges, is closed at the deadline.

## Graceful shutdown and GOAWAY

### Requirement

- Graceful server shutdown sends GOAWAY with stream identifier 2³¹−1 and `NO_ERROR`, followed by a PING, and waits for the PING acknowledgment or the configured maximum wait, whichever comes first. It then sends GOAWAY with the last stream it processed, completes streams at or below it, and closes.
- Graceful client shutdown sends one GOAWAY with last stream identifier 0, because it accepts no peer-initiated streams, completes its open streams, and closes.
- Forced shutdown resets remaining streams and closes.
- A received GOAWAY immediately removes the connection from new admission. Streams at or below the peer's last identifier continue to completion. Locally initiated streams above it fail as unprocessed, which the client may retry on another connection under its retry policy.
- A received GOAWAY with an error code ends the connection, failing open streams with that error rather than ending their bodies normally.
- `begin_close`, graceful driver completion, forced shutdown and drop keep their meanings from the [driver lifetime design](proposal.md#driver-lifetime-and-application-handles).

### Rationale

[RFC 9113 §6.8](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.8) asks a server to allow at least one round trip for in-flight stream creation before its second GOAWAY. The PING measures that round trip; the maximum wait bounds shutdown when the peer does not answer, at the cost that a stream a slow peer opens later is refused as unprocessed and can be retried. Neither reviewed library sends a graceful GOAWAY, so shutdown truncates accepted streams without signalling which were processed. Until recently `protocol-http2` also closed everything on any received GOAWAY; upstream now drains, which matches the receiving rules here.

### Scope

`base-http2`, and server shutdown and client retirement.

### Validation

Port the Async::HTTP [`graceful_goaway`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/test/async/http/protocol/http2/graceful_goaway.rb) and [`request_failed_on_refused_stream`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/test/async/http/protocol/http2/request_failed_on_refused_stream.rb) scenarios. Test server shutdown with in-flight streams and new streams racing the first GOAWAY, a peer that never acknowledges the PING, client shutdown with open streams, and a client receiving GOAWAY while opening a stream.

## Client admission

### Requirement

An HTTP/2 connection publishes `Admission { concurrency_limit, opening_credit }` with `concurrency_limit` the smaller of the peer's `SETTINGS_MAX_CONCURRENT_STREAMS` and a local cap, and `opening_credit` the remaining client stream identifiers. It updates admission when SETTINGS change and sets it to zero on GOAWAY, error or identifier exhaustion. The connection owner revalidates each use when opening the stream. A connection is viable while its driver runs and it is not draining; no idle read probe is required, because the driver reads continuously. One client pool holds HTTP/1 and HTTP/2 connections under the same contract.

Until the peer's SETTINGS arrive, the connection admits up to a small configured number of streams, by default 1, no more than the local cap, so a new connection's first request need not wait for the peer's SETTINGS. Requests that depend on the peer's settings, such as an extended CONNECT, which needs `SETTINGS_ENABLE_CONNECT_PROTOCOL`, wait for them. A stream the peer then refuses because its limit is lower is unprocessed, so the client's [retry policy](proposal.md#client) recovers it when the request's body can be reproduced and retries are enabled.

### Rationale

This is the [unified pool contract](client-connection.md#one-http-client-pool-contract), corresponding to Async::HTTP's `concurrency` and `viable?`. Stream identifiers are consumed and never restored, which is what `base-pool`'s `opening_credit` represents; completing a stream restores concurrent capacity but not an identifier. Admitting a small number of streams before the peer's SETTINGS, decided on 2026-11-20, lets a new connection's first request leave without waiting for the peer's SETTINGS, while bounding how many the peer can refuse. [RFC 9113 §3.4](https://www.rfc-editor.org/rfc/rfc9113.html#section-3.4) permits a client to send frames before receiving the server's preface, and until the peer's SETTINGS arrive its `SETTINGS_MAX_CONCURRENT_STREAMS` has the unlimited initial value of [§6.5.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.5.2).

### Scope

`base-http-client` and its use of `base-pool`.

### Validation

Tests: a peer lowering its stream limit below the number of active streams; GOAWAY racing acquisition; an endpoint selecting HTTP/1 and HTTP/2 on successive connections in one pool; opening credit reaching zero near identifier exhaustion; a new connection sending its first requests before the peer's SETTINGS, as many as the assumed limit, holding the next until they arrive, and holding an extended CONNECT until it knows the peer supports it; a peer whose limit is lower than the early admission refusing a stream, which is retried; each charge released exactly once on completion, reset and abandonment.

## Default limits

### Requirement

Every limit has the default below unless an application configures another. The client uses the same values for the settings it advertises. These are starting values; M7 benchmarks may revise them, recording the change and its evidence here. Rows added or changed after the table was decided record their own decision dates.

| Limit | Default | Reason |
| --- | --- | --- |
| `SETTINGS_MAX_CONCURRENT_STREAMS` advertised, and the client's local cap on streams per connection | 100 | RFC 9113 §6.5.2 recommends no fewer than 100. With handlers polled by the connection's driver, more streams add concurrency, not cores. |
| Initial stream receive window | 8 MiB | Avoids window-limited uploads on high bandwidth-delay paths. Async::HTTP's default, and about Linux's default ceiling on a TCP receive buffer (`tcp_rmem`, at most 6 MiB), above which TCP limits first on hosts that are not tuned. Hyper's and Go's servers advertise 1 MiB, this table's value until 2026-12-30; their clients 2 MiB and 4 MiB. |
| Connection receive window | 8 MiB | Bounds unread data per connection to 8 MiB, 32 GiB at the server's default limit of 4,096 connections, which connections reach only while their applications read more slowly than their peers send; while applications keep up, memory is unchanged, since the server holds only what the application has not read. A client shares the default, and so holds up to 8 MiB of unread response data a connection. Async::HTTP's default; Hyper's and Go's servers use 1 MiB, this table's value until 2026-12-30, and their clients 5 MiB and 1 GiB. One stream left unread can hold the whole window, stalling other streams' uploads until it is read or discarded. |
| `SETTINGS_MAX_FRAME_SIZE` advertised | 16 KiB | Protocol default, matching a TLS record; larger frames delay other streams' frames. Hyper's default; Go advertises 1 MiB. |
| `SETTINGS_HEADER_TABLE_SIZE` advertised, and the encoder's cap on the peer's value | 4 KiB | Protocol default. Capping the encoder bounds memory per connection however large a table the peer offers. |
| `SETTINGS_MAX_HEADER_LIST_SIZE` advertised and enforced | 32 KiB | Matches HTTP/1's `head_size_limit`. The two are measured differently: HTTP/2 charges each field 32 bytes beyond its name and value, and HTTP/1 counts wire bytes, so a head near the limit can be accepted over one version and refused over the other. |
| Fields per section | 1,024 | The 32 KiB header list limit charges each field at least 32 bytes, so it already caps a section at 1,024 fields and is reached first by default; 100 could refuse ordinary requests whose cookie is split into one field per crumb (RFC 9113 §8.2.3), and proxied responses with many fields. Every field counts, cookie crumbs included. Matches HPACK's default and HTTP/1's `field_count_limit`, also raised to 1,024. Changed from 100 on 2026-12-13. |
| Header block bytes, across HEADERS and CONTINUATION | 64 KiB | Twice the header list limit. A field's plain literal encoding never exceeds its RFC 9113 §6.5.2 size of name plus value plus 32 bytes, but an encoder may legally Huffman-code a string into more bytes than its plain form; the margin admits that for ordinary text, while still bounding work per block. |
| CONTINUATION frames per header block | 8 | nghttp2's default; the byte cap alone admits many one-byte frames. |
| Streams reset by the peer, or locally because of peer errors (rapid reset) | Bucket of 1,000, refilled at 33 per second | nghttp2's default stream reset rate limit, which counts every RST_STREAM a server receives. Resets also cancel their handlers, so each one costs little. |
| PING, SETTINGS, PRIORITY and PRIORITY_UPDATE frames, empty DATA without END_STREAM, and unknown frame types | One shared bucket of 10,000, refilled at 330 per second | nghttp2's default "glitch" rate limit, which counts empty DATA, PRIORITY, unknown frames and other suspicious frames in one bucket. |
| Settings per SETTINGS frame | 32 | nghttp2's default. |
| Queued control frames awaiting transport capacity | 1,000 | nghttp2's default outbound queue flood limit (Go uses 10,000). |
| Connection preface and first SETTINGS from the peer, including server preface detection | 10 seconds | Bounds connections that open but never speak HTTP/2; Go's preface timeout. |
| Acknowledgment of each SETTINGS this endpoint sends | 10 seconds | Ends with `SETTINGS_TIMEOUT`, per RFC 9113 §6.5.3. |
| Maximum wait between the two GOAWAY frames of graceful shutdown | 1 second, ending earlier when the PING is acknowledged | Lets streams opened before the first GOAWAY arrive, without letting an unresponsive peer delay shutdown. |
| `SETTINGS_ENABLE_PUSH` advertised by the client | 0 | Server push is disabled. |
| `SETTINGS_NO_RFC7540_PRIORITIES` advertised | 1 | RFC 7540 priorities are dropped, as Async::HTTP does. |
| `SETTINGS_ENABLE_CONNECT_PROTOCOL` advertised by the server | 0 | Extended CONNECT, and so [protocol switching](protocol-switching.md) and WebSockets over HTTP/2, is accepted only after it is advertised; handlers that accept no protocol refuse such requests. Async::HTTP's server advertises 1, and so did this one, as decided on 2026-11-20, until 2026-12-28: WebSockets over HTTP/2 do not work yet, so a browser that saw the setting would open its WebSockets with extended CONNECT and fail, whereas without it a browser opens them over HTTP/1. Asked on 2026-12-28 whether the server should stop advertising extended CONNECT by default until WebSockets over HTTP/2 work, the user answered "Yes that's okay", which replaces their 2026-11-20 value; it goes back to 1 as the last step of WebSockets over HTTP/2, which are to be worked on next. |

Reference values were checked on 2026-11-20 at [Hyper `21da6a5`](https://github.com/hyperium/hyper/blob/21da6a59db9a/src/proto/h2/server.rs) (and its [client](https://github.com/hyperium/hyper/blob/21da6a59db9a/src/proto/h2/client.rs)), [Go `x/net` `fd4c9ad`](https://github.com/golang/net/blob/fd4c9ad54137/http2/server.go) (and its [configuration defaults](https://github.com/golang/net/blob/fd4c9ad54137/http2/config.go)), [nghttp2 `7262774`](https://github.com/nghttp2/nghttp2/blob/7262774042b8/lib/nghttp2_session.h) (and its [public header](https://github.com/nghttp2/nghttp2/blob/7262774042b8/lib/includes/nghttp2/nghttp2.h), which defines the settings-per-frame limit) and [Async::HTTP `b7029c7`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/http2.rb). For comparison: Hyper advertises 200 streams and a 16 KiB header list; Go 250 streams and about 1 MiB of headers; Async::HTTP 128 streams, an 8 MiB stream window and 1 MiB frames.

### Rationale

The table was decided on 2026-11-20 as drafted: 100 streams, 1 MiB windows, 16 KiB frames, a 32 KiB header list, 64 KiB header blocks, nghttp2-derived abuse budgets and 10 second timeouts. Finite, documented defaults make the abuse limits effective without configuration, and tie memory per connection to a stated bound. Aligning header limits with HTTP/1 keeps behavior close across versions.

On 2026-12-30 the user decided that both receive windows default to 8 MiB in 0.9.0, frames staying at 16 KiB. Measured on loopback, 4 MiB windows were faster than 1 MiB, and 8 MiB no slower than 4 MiB. An adaptive window, grown from PING-based estimates of bandwidth and delay as Hyper and Go do, would let long, fat paths exceed 8 MiB without raising every connection's worst case; it is left for later, measured then under emulated latency.

### Scope

`base-http2` options and the client and server options that expose them.

### Validation

Inspect the option defaults against this table. Tests assert the advertised SETTINGS of a default server and client, and the abuse-limit tests run at these thresholds.

## Interoperability evidence

### Requirement

Before HTTP/2 is published, the client and server must interoperate with independent implementations, at least `curl` with nghttp2 and the `h2` crate, and the server must be run against [h2spec](https://github.com/summerwind/h2spec), with every failing case listed and justified or fixed. The shared behavior suites in [`base-http-fixtures`](fixtures.md) run against HTTP/2 as well as HTTP/1.

### Rationale

Tests written from this document share its authors' reading of RFC 9113; independent peers and a conformance suite expose misreadings. Running the shared suites on both versions makes version-specific gaps visible. The [roadmap](roadmap.md) lists h2spec in M7's exit evidence.

### Scope

`base-http2`, `base-http-client` and `base-http-server` with the `http2` feature, before HTTP/2 is published.

### Validation

Record the peer versions and h2spec results with the release, and inspect the fixture suites for HTTP/2 coverage. Run h2spec against base-http-server's `h2spec` example, which reads each request's body to its end before answering, so that no case passes or fails by whether an early answer comes before the frames it sends next. Interoperability peers remain development dependencies only, as [packages and dependencies](#packages-and-dependencies) requires.

For 0.9.0, the first release with HTTP/2, these were run on 2026-12-31 at `754e30a6`, over loopback, and none failed:

| Peer | Version | Result |
| --- | --- | --- |
| h2spec | 2.0.0 | Against the `h2spec` example, 145 cases, all passed and none skipped. |
| `h2` crate | 0.4.21 | The six tests of `crates/http2/interop` pass: an `h2` client against a base-http server, in plaintext and with h2 chosen by ALPN over TLS; a base-http client against an `h2` server, multiplexing echoes with trailers, sending and receiving bodies larger than the windows, following the server's limit on concurrent streams, and choosing h2 by ALPN over TLS. |
| curl | 8.24.0, with nghttp2 1.72.0 | Against base-http-server's `http2` example, which detects the preface: a GET with prior knowledge, and a 1 MiB POST echoed byte for byte. `--http1.1` on the same port is served HTTP/1.1, and `--http2`'s h2c upgrade, which [RFC 9113 §3.1](https://www.rfc-editor.org/rfc/rfc9113.html#section-3.1) deprecates, is answered over HTTP/1.1. |
| nghttp and h2load | nghttp2 1.71.0 | Against the same example: a GET, 100 concurrent GETs and a 1 MiB POST, all answered 200; and h2load's 100,000 requests on 4 connections of 32 streams each, all answered with a 2xx. |
| nghttpd | nghttp2 1.71.0 | A base-http client makes 100 GETs of a 1 KiB file, 32 at a time, and 4 of a 16 MiB file on one stream, each read to its end without error; the client checked neither status nor length. |

TLS was run against the `h2` crate only, since the server example serves plain TCP.
