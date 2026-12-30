# Duplex progress and proxy experiment

Updated 2026-10-28. The experiment uses native HTTP/1 lanes. It was first run on the released Direct scheduler, which scheduler 0.5 removed; its tests now run on the Native scheduler. It validates the current pull-body contract and connection lifecycle; it does not establish performance or complete a high-level client/proxy API.

## Progress and reuse contract

Request output and response input are independent work within one HTTP/1 exchange. A final response head, or even a complete final response body, can arrive before upload production finishes. Successful response completion must not automatically cancel the upload. Expose the response promptly and continue polling both directions. If the peer refuses further upload, cancellation/error policy must preserve response readability and retire the unsynchronized connection.

Reuse requires completed local output, completed remote input, persistent framing and joined exchange work. In a proxy this applies to both connections. Output writers return persistence eligibility; they cannot establish input completion by themselves. RFC 9112 requires the server to consume the request body or close the connection, and the client to consume the response body for reuse. [RFC 9112 §9.3](https://www.rfc-editor.org/rfc/rfc9112.html#section-9.3).

The server `Exchange` now distinguishes active input from abandoned input. Sending an early response while input remains active can preserve persistence. Closing/dropping unfinished input disables reuse. After output completion, the owner checks input completion before admitting another request. No automatic draining or detached upload task is introduced.

## Implemented experiment

`base-http1::RequestWriter` and `ResponseReader` supply the upstream client directions. They share native body framing with the server codec and retain generic bodies. The test proxy concurrently drives:

```text
upload:   downstream request body -> upstream request writer
download: upstream response reader -> downstream response writer
```

The directions are separate futures, polled together. Either error cancels the sibling signal; both futures are awaited before cleanup. Successful completion leaves the sibling running. All four I/O lanes are closed and dropped before either socket is exclusively closed.

The [three-party TCP tests](../crates/server/tests/server/proxy.rs) verify:

- A native upstream server sends 100/103 and streams response data before the downstream upload completes. Trailers survive both hops; Connection-nominated fields are removed and Host is rewritten.
- A raw upstream sends a complete fixed response before any upload data is produced. The subsequent 2 MiB upload still finishes. Both connections serve a second exchange.
- Independent 8 MiB upload/response transfers complete when downstream response consumption is delayed until upload production finishes, exercising socket backpressure.
- Upstream truncation cancels a pending upload and joins all four lane retirements, retaining the causal error.
- External cancellation while both directions wait joins all four lanes and closes both sockets.

The [deterministic codec tests](../crates/http1/tests/codec/main.rs) cover request framing and short writes, response fragmentation, interim sequencing, trailer delivery, bodyless responses, close-delimited input, malformed/truncated input, cancellation, abandonment and switch classification. Existing server upgrade/CONNECT tests remain in place.

These are focused protocol and lifecycle tests. The test forwarding helper handles ordinary HTTP/1 messages; it is not a production proxy policy layer. The client opens CONNECT and upgrade tunnels over HTTP/1 with `open_request`, writing and reading raw once the response has switched. It refuses writes with data until then, and after a declined switch; holding them until the switch instead is future work.

## Symmetric application interface

The target follows Async::HTTP: applications produce outgoing bodies and consume incoming bodies; client and server drivers transmit those bodies and retain exchange ownership.

| Role | Application supplies | Application receives | Driver responsibility |
| --- | --- | --- | --- |
| Client | Request head and readable request body | Response head and readable response body | Transmit the request while independently receiving the response. |
| Server | Response head and readable response body | Request head and readable request body | Receive the request while independently transmitting the response. |

`client.call(request, cancellation).await` completes when the final response head is available, including a final 101 switch response. The returned response body remains readable while request transmission continues. Receiving the complete response does not itself finish an active upload. The server handler receives a request head with a streaming body and can return a response before request consumption finishes.

An application can supply `BufferedBody` directly. For imperative production on either side, it supplies a `BodyReader` as the outgoing body and writes through the paired `BodyWriter` in separately supervised application work. The protocol's outgoing-body consumer and the application's producer are distinct operations. Only applications that need concurrent production have to arrange that producer work.

An ordinary proxy already has an incoming request body to supply to the upstream client. Its application-level operation should be:

```rust,ignore
// Target proxy ownership: the scoped client exists, but forwarding a transient
// borrowed request body through a longer-lived client remains follow-up work.
// Inside an ordinary proxy handler:
let response = client.call(request, cancellation).await?;
Ok(response)
```

The client retains request transmission while the server transmits the returned response. The handler continues to return a semantic response; no mandatory response-plus-work return type is added. Upstream upload progress must continue when downstream response consumption pauses or reaches EOF. The server must also coordinate retained active request input before reuse or retirement; response serialization alone does not establish its completion.

## Streamable switched exchanges

Accepted 2026-11-24. Implemented for HTTP/1 and HTTP/2: `Streamable` in [`streamable.rs`](../src/body/streamable.rs); the server's HTTP/1 switch path in [`connection.rs`](../crates/server/src/connection.rs) and its HTTP/2 one in [`http2.rs`](../crates/server/src/http2.rs), over base-http2's `Driver::send_head` and `StreamOutput` ([`switch.rs`](../crates/http2/src/driver/switch.rs)); tested in [`streamable.rs`](../crates/server/tests/server/streamable.rs) and [`switched.rs`](../crates/server/tests/server/http2/switched.rs). HTTP/3's follows.

### Requirement

After a protocol switch, a 101 to an accepted upgrade or a 2xx to CONNECT, the exchange carries no HTTP messages, only the switched protocol's bytes in both directions. A response body can then take over the connection's output, as protocol-http's [`Body::Streamable`](https://github.com/socketry/protocol-http/blob/dcbc0fe7ad6b9a55986f003d25c0c0023228db0b/lib/protocol/http/body/streamable.rb#L14) is called with the stream:

```rust,ignore
pub trait ReadableBody: Send {
    // ...existing methods...

    /// If this body streams itself, take it, so that the server streams it with the
    /// connection's output once the switching head is written, instead of reading it.
    fn take_streamable(&mut self) -> Option<impl Streamable + Send> {
        None::<NotStreamable>
    }
}

/// A switched exchange's body that writes to the connection itself: a WebSocket's
/// frames, or a tunnel's bytes.
pub trait Streamable: Send {
    fn stream<'a, 'p, I, O, P>(
        self,
        input: Option<I>,
        output: O,
        parent: P,
        cancellation: &'a Cancellation,
    ) -> impl Future<Output = Result<(), BodyError>> + Send + 'a
    where
        Self: 'a,
        I: ReadableBody + 'a,
        O: WritableBody + 'a,
        P: Parent<'p> + 'p,
        P::Scheduler: Clock + Sync,
        'p: 'a;
}
```

- The handler returns its switching response as any other, so middleware sees and may change its head. A body that streams itself is built with what it needs, such as the request body, which is the switched input over HTTP/2 and HTTP/3, as below.
- Over HTTP/1 the server consults `take_streamable` only when it writes a switching head, and over HTTP/2 on every final response, before its head, which for an ordinary body is one call that returns `None`. A streamable body on any other response is an error, which over HTTP/2 is answered with a 500 in place of the response. Otherwise the server reads the body, and the switched bytes, as now.
- Having written the head, the server calls `stream` with the connection's output, raw over HTTP/1 and the stream's data over HTTP/2 and HTTP/3, and polls it in the connection's task until it finishes, then retires the exchange. The output is lent only for the call, so it cannot outlive it.
- Over HTTP/1 the server also gives `stream` the connection's input, taken back from the request body before the switch, with the bytes it read past the head, as hyper's [`upgrade::on`](https://docs.rs/hyper/1/hyper/upgrade/fn.on.html) and async-http's hijack hand over the connection; it is lent for the call too. The streamable then reads the input straight from the connection, rather than lending it to the request body for each read, and the request body's reads, and those of any body wrapping it, fail, even once read to its end, or end, if it was closed, as hyper and async-http bypass the request body. Over HTTP/2 and HTTP/3, whose streams share their connection, the input is `None` and the request body is the switched input. Decided by the user on 2026-12-27, after base-http-websocket's echo benchmark measured 200–400 fewer instructions per message over HTTP/1.
- Over HTTP/2 a switching response is a 2xx to a CONNECT, classic or extended, a 101 accepting an extended CONNECT's protocol going as a 200 ([RFC 8441 §5](https://www.rfc-editor.org/rfc/rfc8441.html#section-5)), and its head declares no length ([RFC 9110 §9.3.6](https://www.rfc-editor.org/rfc/rfc9110.html#section-9.3.6)). The streamable runs in its stream's own future, as a handler does, so the connection's other streams go on, and its output, the stream's DATA, takes no trailers, which fail and reset the stream with `CANCEL` ([RFC 9113 §8.5](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.5)), as aborting the output does. A streamable that returns has its output ended for it if it did not end it; the stream then waits within the server's close time for the peer's END_STREAM, the switched connection's orderly close, while what the peer still sends to a request body that has been dropped is discarded and its credit returned, and a peer that has not ended it by then is reset with `CANCEL`. A streamable that fails resets its stream with `INTERNAL_ERROR`, where over HTTP/1 its connection fails.
- `stream` receives the connection's [parent](connection-placement.md): work it places runs in its own future when the server was given the scheduler, and as tasks of the scope when given a scope, which the server's shutdown also covers. A streamable that needs only concurrency joins futures, as async-websocket's sessions run fibers; one that needs parallel work places it.
- `stream` receives the exchange's cancellation from the connection, as `ReadableBody::read` does, rather than one the handler captured: the user decided this on 2026-12-05, while designing [graceful shutdown](graceful-shutdown.md). The connection passes its [watched](https://github.com/base-rs/base-scheduler/blob/main/design/cancellation-watch.md) I/O signal, so the streamable's waits cost what `never` does without watching again, and over HTTP/2 and HTTP/3 each stream's own signal. A graceful stop reaches the streamable through that signal's `stop_requested()`, and forcing the stop cancels it.

The default method is resolved at compile time for each body type: an ordinary body's `take_streamable` is an inlined `None`, so bodies that do not stream themselves cost nothing, and no body implementation changes.

### Rationale

Message bodies are pulled: the server reads a response body when it can write, as the [body interfaces](implementation.md#body-interfaces) have one pull abstraction. A switched exchange read that way stalls in both directions when the peer stops reading, because the body that produces its output is also what reads its input, and the server stops polling it while output waits. Async avoids this by handing the switched stream to code that runs in its own fibers, as `Live`'s page runs a writer draining a queue, a keepalive enqueueing pings and a reader dispatching to the application. A streamable runs those as futures in the connection's task: reads continue while writes wait, and its writer owns the output with no hand-off queue between it and the transport.

The user chose this shape on 2026-11-24 over sending the switching head through `ServerContext`, which would have given handlers two ways to respond, hidden the head from middleware and needed a placeholder response; over handlers spawning sessions with their own spawner, which crosses tasks for every frame and leaves sessions outside the server's supervision; and over a response-body hand-off, which stalls as above. Returning `impl Streamable` from a provided method needs neither an associated type, which would need a default that stable Rust lacks and so a declaration in every body, nor a boxed `dyn` session; it is checked on Rust 1.92. Passing the parent makes child work follow the server's placement, as connections do.

### Scope

`ReadableBody::take_streamable`, `Streamable` and `NotStreamable` in `base-http`; the switch paths of `base-http-server` for HTTP/1 and HTTP/2 now, and HTTP/3's as it arrives; the client's tunnels, which may stream the same way once [protocol switching](protocol-switching.md) gives the client its switched output.

### Validation

- A streamable echo over HTTP/1, scoped and spawned: a client sending 8 MiB without reading while the server's streamable writes 8 MiB, both completing, which a pulled body cannot.
- A streamable placing child work, run in place by a server given the scheduler and as scope tasks by one given a scope, joined before the exchange retires.
- Server shutdown cancelling a streaming exchange and retiring its connection; a failed or panicking streamable counted as a failed connection.
- A streamable body on a non-switching response failing the exchange; an ordinary body on a switching response read as now.
- Over HTTP/2: an echo over a classic and an extended CONNECT, and 8 MiB written and read at once, more than the test's 1 MiB windows, each closed in order without a reset; the peer's END_STREAM arriving with its last data, later, or never, when the stream is reset with `CANCEL` at the close time, with its credit returned meanwhile; a failing streamable resetting only its stream; a streamable placing child work; a streamable on a non-switching response, and a head HTTP/2 cannot carry, answered with a 500.
- Inspect an ordinary response's path for any change in generated code or allocations.

## Protocol-specific progress owners

HTTP/1 has one active exchange per connection. Its driver supervises independent request and response directions. The existing proxy test polls those futures together; the scoped high-level client now retains upload work across `call` completion. These directions can run in owned tasks or as separately polled futures within an owned driver.

HTTP/2 has a shared connection receive loop which demultiplexes frames into stream state and per-stream input queues. Applications consume those queues through incoming readable bodies. Final headers resolve the corresponding client's `call`; DATA feeds its incoming body, and stream termination completes input. Stream output work pulls each outgoing readable body, observes flow-control credit and serializes frame writes. Receive progress must continue while output waits for data, credit or transport capacity.

This structure applies to both HTTP/2 clients and servers. A slow stream must not park the connection reader on that stream's application queue; advertised credit and reserved buffering must agree. Stream completion, body abandonment and connection closure retain distinct ownership and accounting. HTTP/2 remains planned; its queues and flow-control body adapter are not implemented by the HTTP/1 experiment.

## Next implementation work

The supervised client driver now implements `call`, following the [driver lifetime design](proposal.md#driver-lifetime-and-application-handles). Its tests prove that upload work survives `call` return and response EOF and is joined before retirement. Static transport dispatch and a boxed heterogeneous body boundary support owned bodies and data borrowed for the driver scope. The remaining ownership experiment is forwarding shorter-lived borrowed incoming request bodies through a longer-lived client.

Move the low-level proxy scenarios through the ordinary handler/client path, including paused response consumption and retained active request input. The client already integrates [base-pool `MultiplexPool`](../../base-pool/readme.md) with HTTP/1 capacity one, keeping its active use charged until both directions and associated work complete or retire. The [client/connection taxonomy](client-connection.md) defines establishment and negotiated admission; capacity one still permits duplex progress within one exchange. Client TCP tests establish the initial integration. Negotiated endpoint establishment, Expect/Continue waiting, early-final upload cancellation policy, deadlines and retry policy remain orchestration work.

## Direct writable client experiment

`base-http-client` also exposes a direct HTTP/1 path. `client.open(method, path, cancellation)` returns a connection-bound `WritableRequest`; `write` drives output and `finish` terminates upload before returning the response. Use the sequential form when the peer consumes the upload without requiring concurrent response consumption. It can otherwise deadlock under backpressure, as with any sequential duplex protocol use.

`request.split()` yields independently movable `RequestBodyWriter` and `PendingResponse` handles. A proxy can keep its incoming borrowed body in its application future and forward each read's data and end through the direct writer while another future consumes the response. This avoids the longer-lived `call` producer's borrowed-body requirement. The [three-party direct-client tests](../crates/client/tests/client/proxy.rs) exercise this forwarding pattern with a borrowed downstream HTTP/1 body, an upstream pooled client and independent peers. They verify upload under downstream response backpressure and continued upload after an early complete response, then connection reuse. This does not yet establish a complete high-level proxy policy or a drop-in `client.call(request)` forwarding API. A proxy forwarding API must always drive both directions by default; the sequential convenience is not an acceptable forwarding fallback.

The direct path has no HTTP body-data queue in either direction. One boxed sink owns output state and the buffer it sends; one reused allocation holds the response's head read and then its body's input, which reads into the caller's buffer, boxing each read that waits. Lifecycle-only channels return both codecs to the owner. The connection's pool use stays charged until both directions return and cleanup completes. The existing pull-body `call` remains queued. There is no benchmark claim for the new path.

[Tests](../crates/client/tests/client/writable.rs) cover 8 MiB split echo through a native server over HTTP and TLS 1.2/1.3, upload while response reads pause, early complete input with ongoing output, interims/trailers, fixed-length errors, partial drops and cancellation. The [example](../crates/client/examples/client_server.rs) includes sequential and split use. Continue polling the supervisor and return/drop outstanding handles when shutting down; cancellation alone cannot reclaim application-owned codecs.

HTTP/2 will still need a shared connection framer and per-stream input routing. In the opt-in spawned mode planned for M6 of the [roadmap](roadmap.md), schedule different connection drivers independently so one client's connections can use multiple workers; keep client-wide supervision separate. The scoped mode, which the user decided on 2026-11-20 to keep, polls its connections within one task by design, as the current `FuturesUnordered` driver does. See [connection task placement](client-connection.md#writable-http1-experiment-and-task-placement).
