# Clients, connections and protocol negotiation

Updated 2026-10-28. This records the taxonomy and orchestration boundary for the [proposal](proposal.md). The scoped high-level HTTP/1 client uses the multiplex pool with capacity one per connection. Plain HTTP and HTTPS client/server paths are implemented, over base-endpoint's provider-neutral TLS traits, with shared HTTP protocol factories above the TLS/endpoint layer. Additional HTTP engines remain planned. See [transport layering](transport.md) and [implementation evidence](implementation.md).

## Taxonomy

| Term | Meaning | Lifetime and responsibility |
| --- | --- | --- |
| Client | A capability an application uses to interact with a remote server. | Outlives individual connections; owns establishment policy, pooling, request execution and, as planned in the [proposal](proposal.md#client), bounded retries of transparently recoverable requests, reporting structured failure facts to callers. The current client does not retry. The first concrete client is endpoint-scoped. |
| Endpoint | Configuration for reaching a remote server. | Authority, route, transport, security and enabled protocol policy; it does not promise which protocol a connection will select. |
| Transport | The established communication substrate. | A plain/TLS byte stream for HTTP/1 or HTTP/2, or a QUIC connection for HTTP/3. |
| Protocol selection | The establishment step that chooses an enabled HTTP implementation. | Uses negotiated evidence or explicit configuration on both client and server paths. |
| Connection | One established transport with its selected HTTP protocol session. | Owns wire state, admission capacity, reuse/draining decisions and retirement. It can serve one or many exchanges over its lifetime. |
| Driver | The supervised progress owner for a connection. | Owns independently schedulable connection work, transport progress and cleanup. Direct HTTP/1 handles can temporarily own directional codecs; a client supervisor retains lifecycle accounting. |
| Exchange | One request and its informational/final response sequence, with both body directions. | Remains active until both directions and associated work finish or are terminated. In HTTP/2 and HTTP/3 it normally occupies one request stream. |
| Server | The application-facing accept/serve capability. | Establishes accepted transports, selects the protocol, owns connection drivers and dispatches requests to handlers. |

`Client` names the durable remote-server interface. A connection names the actual selected session, whether selected by negotiation or explicit configuration: `ClientConnection` on the client, which the client's pool holds, and `ServerConnection` on the server, as Async::HTTP's `Protocol::HTTP1::Client` and `Server`. An HTTP/2 connection is not one request stream; an HTTP/3 connection contains QUIC streams and is not a TCP-shaped byte stream.

These terms define responsibilities, not a new public trait hierarchy. `base-http` retains shared message/body semantics; `base-http-client` and `base-http-server` compose protocol-specific connection APIs. The existing semantic `Protocol` type expresses upgrade/tunnel intent, not the set of enabled HTTP engines or an ALPN selector.

## Establishment and selection on both sides

The client path is:

```text
Client + endpoint policy
  -> pool acquisition
       existing connection use -> revalidate and execute the request
       construction reservation -> establish transport and security
                                -> select HTTP protocol and construct Connection
                                -> register driver and publish admission
                                -> return to pool acquisition
```

The server path is:

```text
Server + listener policy
  -> accept transport under connection/handshake limits
  -> establish security and select HTTP protocol
  -> construct and supervise its Connection
  -> dispatch ordinary semantic requests to Handler
```

Client and server use the same selection rules with their respective handshake roles. Negotiation belongs before protocol-specific HTTP parsing and exchange admission, rather than inside an application handler or field interpreter. Client construction capacity is reserved before negotiation starts.

| Establishment path | Selection policy |
| --- | --- |
| TLS over TCP | Configure ALPN for enabled protocols and construct the selected HTTP/1 or HTTP/2 connection. Allow absent ALPN to select HTTP/1 only under an explicit compatibility policy. |
| Plain TCP client | Use configured HTTP/1 or explicit HTTP/2 prior knowledge. Do not send an HTTP/2 preface to an arbitrary HTTP/1 server and retry blindly. |
| Plain TCP server | Use a configured protocol, or optional bounded HTTP/2 preface detection. Preserve all inspected bytes for the selected parser. |
| QUIC | Establish QUIC with the appropriate HTTP/3 ALPN and construct an HTTP/3 connection. HTTP/3 is a separate transport path, not another selection over a TCP stream. |

Unknown, disabled or incompatible selections fail establishment. Any fallback to another transport is explicit client policy with its own attempt and cleanup accounting. Deadlines, cancellation and byte limits apply during establishment as well as during requests. HTTP/1 Upgrade and CONNECT remain exchange-level transitions with managed body I/O; this selection boundary does not detach their transports.

## One HTTP client pool contract

Use `base-pool::MultiplexPool<ConnectionHandle>` conceptually for an endpoint's compatible connections. The selected connection supplies admission after establishment:

| Selected connection | Published admission |
| --- | --- |
| HTTP/1 | `Admission::concurrent(1)` while reusable; no new use while draining or switched to a tunnel. |
| HTTP/2 | Concurrent-stream capacity constrained by peer settings and local policy; updates as settings or draining state change. |
| HTTP/3 | Concurrent-use bounds plus actual QUIC request-stream opening credit. Finishing one stream does not itself replenish peer-granted opening credit. |

A client can receive HTTP/1 on one connection and HTTP/2 on another. Both belong to the same pool contract when compatible with that client's policy. The client does not need to choose a pool type before connecting or move an unclassified connection between typed pools. The [HTTP/2 connection contract](http2.md#connection-contract-and-protocol-selection) makes this a closed enum over the engines compiled in, dispatched statically, with no trait object or second selection path. Since 2026-11-21 the pool's entries hold a `ClientConnection`, with an `Http1` variant, as Async::HTTP's pool holds `Protocol::HTTP1::Client` connections.

Reserve construction capacity before dialing or handshaking. Retain that reservation through selection and driver setup, then commit the selected connection with its admission. Register the progress owner before making the handle usable. A connection that still awaits protocol readiness can initially publish zero admission. Failed/cancelled construction retains its charge until pending I/O and transport cleanup finish. Building, live and retiring connections count against the stated resource bound.

Revalidate a use at the connection owner's admission boundary. Capacity, GOAWAY or closure can change between pool selection and opening an exchange. Connection handles expose admission changes to the pool; the generic pool neither performs ALPN nor parses HTTP settings.

Revalidation includes the connection's input. Before an exchange writes any request bytes to a reused idle HTTP/1 connection, check it without waiting. Input that arrived while idle, EOF or a read error, including a TLS close notification or truncation, retires the connection, and acquisition continues with another or a new one. TLS records without application data, such as key updates or session tickets, do not end reuse. A connection that has not yet completed an exchange is used without this check, so a peer that writes or closes on accept cannot cause unbounded replacement. The check never waits, adds no supervised task or timer, and keeps established plaintext requests free of driver polls. It narrows, but cannot remove, the window in which the server closes a connection the client is about to use: a close the transport has not yet observed, or one during the exchange, still fails that exchange, and the current client does not replay requests. The planned retries in the [proposal](proposal.md#client) recover such a failure for idempotent requests with reproducible bodies. A dead idle connection holds its capacity until the next acquisition, explicit pruning or shutdown. The generic pool performs no such check; it belongs to the connection owner. This follows the [Async::HTTP viability probe](https://github.com/socketry/async-http/commit/3c8bec5246063c6a833c99af992827cac8959737).

The probe's system call is the cost of this guarantee: on hana, 0.67 µs of client CPU per request over HTTP and 1.21 µs over HTTPS at 32 connections, about 7% and 10% of peak loopback throughput ([client gap](../benchmarks/client/client-gap-20261124.md)). Over a real network it is a small part of a request's time, but it remains CPU per request, which a proxy forwarding to HTTP/1 upstreams pays for each one. The user decided on 2026-11-28 to keep it for HTTP/1, open to revisiting. Hyper on Tokio makes no check at reuse. Each idle connection's task keeps a read pending, which consults Tokio's cached readiness, so a close is noticed once the I/O driver publishes it; a request handed to a connection found closed before it was written is returned unsent and retried on another, whatever its method, while one already written fails. That approach clears a dead connection from the pool as soon as its FIN is seen, which this probe does not: here a dead idle connection holds its capacity until the next acquisition, and the request that finds it waits for another. But it misses a close the kernel has queued while the worker is busy, which base-endpoint's [immediate reads](https://github.com/base-rs/base-endpoint/blob/main/design/stream-immediate-read.md) exist to catch, and the direct path writes from the caller's task, with no queue from which an unsent request could be returned. Two changes may be revisited:

- An idle watcher in the connection's supervised future, which retires a connection when its reader becomes readable while idle, so a dead connection's capacity is freed at once. It would complement the probe rather than replace it, and must be measured against the registration it adds for each exchange, which may cost as much as the system call unless one persistent registration per connection can serve it.
- A probe that consults cached readiness instead of reaching the transport, declined on 2026-11-28 because a busy worker is when that readiness is stalest, and a request written onto a closed connection can be retried only if it is idempotent.

HTTP/2 and HTTP/3 need no probe: their receive loops read continuously, so a close or GOAWAY retires the connection when it arrives, and GOAWAY's stream identifier tells the client which requests were not processed, so those can be retried whatever their method.

`SingleplexPool` remains useful for general exclusively leased resources, including resources that need not be `Sync`. Its separate contract does not require the HTTP client to use it for HTTP/1. Capacity one in the multiplex contract prevents overlapping HTTP/1 exchanges while retaining full-duplex upload/download within the admitted exchange.

## Exchange completion and reuse

`client.call(request, cancellation).await` returns when final response metadata is available, including a final HTTP/1 switch response. It does not wait for upload completion or response-body consumption. Interim responses use the exchange's existing hooks.

Transfer the pool's active use into exchange ownership. Keep it charged through request production, response consumption, trailers, half closure and any required cleanup. Response EOF alone cannot release an unfinished upload. An HTTP/1 connection becomes reusable only after both directions complete and framing is synchronized. A tunnel stops ordinary HTTP/1 admission and retains its use until duplex termination and connection retirement. HTTP/2 and HTTP/3 can retire/reset one exchange while other streams continue; driver acknowledgment determines when abandoned use accounting can be released.

The server mirrors protocol selection and exchange progress, but its accepted-connection and handler limits remain separate from outbound connection pooling. Handlers continue to receive `Request<B>` with raw `Fields` and return `Response<B>`. The accepted requirements, not yet implemented, define a [shared request interface](middleware.md#shared-request-interface) in `base-http` that server handlers and the client both implement, `Handler<C>`, whose server context carries the connection information as a [`Peer`](load-balancer.md#connection-information-and-the-proxy-protocol), outside the request. Optional field interpretation stays application-owned; negotiation adds no parsed-request wrapper or mandatory middleware stage.

## Closing

Decided by the user on 2026-12-13, with the server's [close time](lingering-close.md#decisions) (decisions 5 to 7). Whenever the client closes a connection, it ends its output with `finish`, so the server reads the end of the stream, over TLS after `close_notify`, for at most `Options::close_time`, 2 seconds by default, then closes. When the time passes, output the socket has not accepted is discarded: `close_notify` is a courtesy, not a requirement, and a server that has stopped reading cannot hold a retiring connection, its place in the pool, or the driver's join. Zero is a hard close: `finish` gets one attempt, polled once without a timer, then the rest is discarded. Over TLS that sends no `close_notify` in practice: the attempt queues it, and teardown discards it before the transport can send it. Over plain TCP the FIN still goes out. A time too large for the scheduler's clock has no bound but the driver's deferred I/O signal. The client does not linger, reading and discarding input, as the server does ([lingering close](lingering-close.md#decisions), decision 3).

Every close of an established connection reaches this one step, `Http1Connection::close`: a connection the pool retires, after a response that does not keep it, a failed idle probe, or `Client::begin_close`; and one whose session ends at a graceful stop. A connection established after a stop, which the pool never admits, closes the same way. A request cut short, as by a failed or abandoned exchange, and a forced stop close abruptly instead: the output is left as it is, and over TLS the session reports this to the duplex as a failure, so that its teardown aborts, sending no `close_notify` and waiting for nothing, which it would otherwise do, bounded only by the I/O signal; the driver does not report it as an error. HTTP/1 requests are never close-delimited, so their framing already shows the server a truncated body; the gain of closing abruptly over TLS is that no `close_notify` is sent and nothing is waited for. Cancelled construction also closes without ending the output.

## Implementation sequence and evidence

1. Build the supervised high-level HTTP/1 client and connection handle, with the selection boundary initially choosing configured HTTP/1. Integrate the existing multiplex pool with capacity one.
2. Add TLS/ALPN establishment to both application client and server. Exercise supported selection, absent ALPN policy, disabled selections and cancelled handshakes.
3. Add HTTP/2 connections to the same client pool contract and server dispatch. Test an endpoint yielding different protocol selections across successive connections, capacity changes and GOAWAY/open races.
4. Extend establishment to QUIC/HTTP/3 with stream-opening credit and the same semantic exchange lifecycle.

The HTTP/1 milestone must exercise construction bounds, connection reuse, cancelled waiters, upload progress after `call` returns, delayed response consumption and joined shutdown/retirement. Later protocol milestones extend those same scenarios rather than replace the application contract. See the [roadmap](roadmap.md).

## Source correspondence

At the [reviewed Async::HTTP revision](source-review.md), [`Client#make_pool`](https://github.com/socketry/async-http/blob/f8261403c5b44cf74df1308787efb5dc7263539d/lib/async/http/client.rb) constructs connections through the selected protocol factory, and [`Protocol::HTTPS`](https://github.com/socketry/async-http/blob/f8261403c5b44cf74df1308787efb5dc7263539d/lib/async/http/protocol/https.rb) selects an ALPN handler in both `client(peer)` and `server(peer)`. [`Async::Pool::Controller`](https://github.com/socketry/async-pool/blob/4539ee837207b80d7985827bde85d58887b871bc/lib/async/pool/controller.rb) admits uses according to resource concurrency. Base adopts that unified HTTP admission model while retaining its explicit construction reservations, drivers and retirement accounting. The [HTTP/2 requirements](http2.md#connection-contract-and-protocol-selection) recheck this contract at the later async-http revision [`b7029c7`](https://github.com/socketry/async-http/tree/b7029c722791711588354016891297df21264272), where the same correspondence holds: [`Client#make_pool`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/client.rb#L168-L179) still constructs connections through the protocol, and [`Protocol::HTTPS`](https://github.com/socketry/async-http/blob/b7029c722791711588354016891297df21264272/lib/async/http/protocol/https.rb#L49-L60) still selects in `client(peer)` and `server(peer)`, though through its global handler table rather than the instance's, which Base does not reproduce.

## Initial Rust client boundary

The implemented `base-http-client` selects HTTP/1 over a resolved TCP endpoint, optionally encrypted using `Endpoint::with_tls` by a connector that implements base-endpoint's `TlsConnect` and `TlsAlpn`, or, choosing at runtime, `with_optional_tls`. `HttpProtocols` supplies ALPN and selects the factory before publication. `Client::new(&scheduler, endpoint, options)` returns `(client, driver)`. Poll `driver.run(&scheduler, &lifetime)`, or `driver.run(scope, &lifetime)` to run each connection as a task of a scope, concurrently with application calls and body production/consumption. `client.call(request, &request_cancellation)` returns a response whose body receives bounded owned frames; the driver keeps uploading independently. Call `begin_close` or drop all client handles to stop new admission and finish accepted work. Cancel the driver lifetime to terminate active work and await cleanup.

`call` refuses CONNECT and upgrades; `open_request` opens them as tunnels over HTTP/1 and refuses them over HTTP/2. Bodies must live for the driver scope; transient borrowed server input requires an additional ownership design. The general tunnel, negotiation and multi-protocol contracts above remain targets, not claims that those paths are implemented. See the [working example](../crates/client/examples/client_server.rs) and [implementation evidence](implementation.md#pooled-client-implementation).

## Writable HTTP/1 experiment and task placement

The HTTP/1 client now also provides `open` / `open_request` returning an active `WritableRequest`, alongside the semantic pull-body `call`, which since 2026-11-21 runs on the same direct path, writing its body from the calling future until the response head. `open` acquires pool admission in the caller and hands connection-bound encoder/decoder directions to the application. `write` directly drives output; `finish` completes output and reads response metadata. `split` separates the request writer from the pending response so applications can poll upload and download independently. Response bodies decode on read, without an HTTP frame queue. The connection retains its transport directions and reusable codec buffers. Short locks transfer those directions to/from direct request handles; normal completion returns them synchronously and releases admission without waiting on the supervisor. Pool and client-accounting notifications can still wake lifecycle work. Established plaintext requests require no driver polls or worker handoff; construction, queued calls, deferred synchronous closure and retirement remain supervised. Encrypted reads, writes and flushes directly poll retained I/O futures below those codecs, with stable wake routing for application and supervised pollers. The input future returns available authenticated plaintext before reading more ciphertext; control output and directional retirement remain supervised. No per-write producer queue is required; each imperative write boxes one future, which sends from the caller's frame, as [erased bodies](body-frames.md#erased-bodies) describe.

The [client example](../crates/client/examples/client_server.rs) demonstrates buffered, sequential writable and split duplex requests. [Writable integration tests](../crates/client/tests/client/writable.rs) exercise independent peers, interim responses, trailers, fixed-length failures, cancellation, abandonment, pool waiters, and large HTTP/TLS 1.2/1.3 duplex echo. [Three-party proxy tests](../crates/client/tests/client/proxy.rs) also forward transient borrowed downstream input through direct upstream handles under response backpressure and early response completion. Proxy forwarding must drive both directions by default. Existing `call` still uses its queued implementation; this experiment does not claim a performance result or implement HTTP/2.

Do not make a single client driver the scheduling unit for all connections. A `FuturesUnordered` inside one task permits interleaving but all child polls execute on whichever worker is polling that task. A thousand HTTP/2 connections need independently schedulable connection drivers, each owning its framer/demultiplexer and any TLS progress. Stream queues are a protocol-specific boundary; the connection receive loop must not wait for a slow application writer. The client supervisor owns connection task handles, pool admission and lifecycle cancellation, then joins connection cleanup. This permits distribution across workers without creating one OS thread per connection or one mandatory task per body.

The present borrowed-scope prototype still collects its supervised connection work within one driver; ordinary direct HTTP/1 operations run in their calling tasks. The user decided on 2026-11-20 that this scoped mode stays, with borrowed handlers and bodies and no `Spawn`, and that M6 of the [roadmap](roadmap.md) adds an opt-in spawned mode, chosen per client or server, in which each connection is its own task. The guidance above therefore applies to the spawned mode, which provides the multiworker contract; the scoped mode interleaves its connections within one task by design. The spawned mode is not implemented yet. The scheduler's `Spawn` requires `Send + 'static` captures, and borrowed bodies cannot be silently extended to static lifetimes. The user decided on 2026-11-21 that the spawned mode uses a scoped spawn instead, proposed for `base-scheduler` 0.6 in its scoped spawning requirement: the application runs its program inside a blocking scope, whose tasks run on the scheduler's workers and may borrow anything that outlives the scope, and which returns only after every task has been destroyed. A spawned connection task therefore has the scoped mode's lifetimes: handlers are `Handler<'scope, …>`, request bodies outlive the scope, and a spawned server can forward a body through a spawned client in the same scope. This was chosen over requiring a scheduler borrowed for `'static`, which an application would have to leak, and over reader and writer handles that own their scheduler, which every backend's I/O factories, `base-endpoint`'s TLS streams and the protocols above them would have to adopt. Direct imperative writes can keep borrowed producers in application scope because only owned frame data crosses into the active handle. Resolve this scheduling/ownership boundary before implementing the high-scale HTTP/2 client.

## Storage reuse within a connection

The direct HTTP/1 implementation keeps one empty pinned allocation for each of its opening future, request sink and response stream. These are implementation caches, separate from protocol admission and exchange identity. A connection-local factory retains their concrete types behind the existing erased handles; transport dispatch remains static and I/O continues in application futures.

A live operation exclusively owns its allocation. Dropping its handle first drops all operation state in place, then publishes only empty storage to a single-slot cache. A weak cache reference prevents idle storage from owning its connection. Overlapping returns can discard surplus empty allocations; there is no shared mutable live future. Completed empty response input releases its stream immediately, even if the application retains the response. Cancellation, deferred finalization and per-exchange completion records retain their existing ownership rules.

Within an exchange, an imperative write of the request body boxes nothing, so in steady state it allocates nothing of its own; the transport may still allocate, as a socket writer does when it first registers for readiness. `RequestBodyWriter::write` exchanges the caller's buffer for the request sink's empty one, sends it through the sink's write in place, and hands it back emptied, as `call`'s upload does with the sink's own buffer. A write that fails or is dropped once started leaves the caller's buffer empty, since the output has ended or the exchange is abandoned. A response body's read that waits for the transport is still boxed through `DynReadableBody`, once per wait.

This trades bounded idle storage per connection and small cache bookkeeping for lower steady-state allocation traffic. It does not cache response payloads or make fresh connections allocation-free. See the [storage reuse investigation](../benchmarks/client/exchange-reuse-20261029.md) for measurements, rejected variants and limits.
