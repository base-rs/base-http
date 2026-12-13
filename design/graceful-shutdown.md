# Graceful shutdown

Accepted 2026-12-05; the server was implemented on 2026-12-06 and the client on 2026-12-07. It builds on base-scheduler's [graceful cancellation](https://github.com/base-rs/base-scheduler/blob/main/design/graceful-cancellation.md), planned for `base-scheduler` 0.6.5. Designing it found four points of friction, which the user resolved: deferred work can observe a stop request through `stop_requested()`, each owner enforces the deadline on the signals it owns, the client driver creates its lifetime as a child of its caller's cancellation, and `Streamable::stream` receives the connection's cancellation, as `ReadableBody::read` does. The user then decided its [two questions](#decisions) as recommended.

## Requirement

A server or client asked to stop gracefully stops taking new work at once, closes what is idle, lets the exchanges in progress finish, and forces whatever remains when the stop's deadline passes. The caller asks once, with `cancel_by(Some(deadline))` on the cancellation it gave `Server::run` or `Driver::run`, and awaits the same future as today. `cancel()` keeps today's meaning, stop now, so existing callers see no change.

### Signals

Each connection, on either side, works with two signals:

- **Stop**, an ordinary signal that follows the stop request. Waits that only look for new work take it: accepting, waiting idle for the next request on a server connection, waiting for the next call on a client connection. A stop request ends them at once.
- **I/O**, a deferred child of the stop signal. `Server::run` makes one for all its connections, since they are only ever forced together; a connection served alone makes its own. Everything that finishes the exchange in progress takes it: the TLS duplex's lanes, request and response reads and writes, the handler, and the wait for the last request body. It stays active until the stop is forced.

Each connection watches both signals, so that its waits share one registration with each, as connections watch their single signal today.

### Server

- `Server::run` keeps its signature. Its accept loop and backoff take the caller's cancellation, so a stop request ends acceptance, and the listener is closed first, as today.
- The connections' signal, which `Server::run` already makes as a child of the caller's cancellation, is the connections' stop signal. On a stop request, `Server::run` no longer cancels it at once. Instead it waits for its connections to finish, while enforcing the deadline on that child with `enforce_deadline`, as revised rule 6 asks of each owner. A caller that calls `cancel()`, or a fatal accept error, still forces every connection at once.
- `Statistics::forced_connections` counts the connections whose exchange in progress, from a complete request head until its response was written and its request body returned, was cut off when the stop was forced, at the deadline or by `cancel()`, so that operators can tell whether their grace period is long enough. Each connection reports this itself; idle connections are not counted, and a forced connection is not counted as failed. Adding the field breaks code that builds `Statistics` with a struct literal, so it joins 0.5.0's unreleased breaking changes.
- The connections share one deferred I/O signal, a deferred child of their stop signal, since they are only ever forced together. `serve_connection` and `serve_tls_connection`, which serve one connection with the caller's signal, make their own, and their caller forces the stop at its deadline.

### HTTP/1 server connections

- An idle connection waits for the first byte of the next request with the stop signal, and ends at once on a stop request and closes, lingering as for any [server-initiated close](lingering-close.md). Once any byte of a request has arrived, the connection reads the rest of its head and serves it under the I/O signal, with `Connection: close` if the stop has been requested, so a stop never interrupts a request the client has started sending. A request already waiting in the transport when the stop arrives counts as arrived: on the stop, the connection takes what the transport holds without waiting, as the client's reuse probe does, before it closes.
- An exchange in progress finishes under the I/O signal. If its response head has not been written when the stop is requested, the response carries `Connection: close` and the connection closes after the exchange. If it has, the connection treats what follows as a stop while idle: it serves a request that has already arrived, with `Connection: close`, and otherwise closes.
- The handler receives the I/O signal as its cancellation, so ordinary handlers finish their response unaffected. A handler that never finishes by itself, such as a streamed response or a long poll, waits on `cancellation.stop_requested()` to wind down, or wraps its work in `defer_cancel`, whose callback now runs at the stop request; forcing at the deadline bounds whatever winding down remains.
- After the last exchange, the connection waits for its request body to be returned under the I/O signal, as after a normal end today, then closes its directions. Over TLS that includes `close_notify`.
- When the deadline passes, the owner forces the stop, the I/O signal is cancelled, and the exchange's operations end with `Cancelled`, as cancellation ends them today.
- Requests pipelined behind the last exchange go unanswered when the connection closes, and clients retry them. Closing with client input still unread makes Linux reset the connection, which can discard the end of the last response still in the send buffer. This already happens on any server-initiated close, such as `Connection: close`, and a stop makes it routine for clients that pipeline or send early. The user decided on 2026-12-07 to fix it for every server-initiated HTTP/1 close with a [lingering close](lingering-close.md), as RFC 9112 §9.6 describes: end output, then read and discard input until the client closes or the close time passes. A stopping server therefore takes up to the close time to close a connection whose client does not close, and forcing the stop ends lingering at once.

### HTTP/2 and HTTP/3

On a stop request, a connection sends GOAWAY with the last stream it accepted, refuses new streams, and closes when its streams have finished under the I/O signal or the stop is forced. This arrives with HTTP/2 in M7 and HTTP/3 after it.

### WebSocket sessions

A server session runs as a streamable response body. `Streamable::stream` receives the exchange's watched I/O signal from the connection, as body reads receive theirs, rather than one the handler captured, so the session's waits take the watched path and a stop reaches it without the handler's involvement. Over HTTP/2 and HTTP/3, the connection passes each stream's own signal. The session's writer waits on `stop_requested()` as one more arm of its select, beside its queue and keepalive. When the stop is requested, it queues a close frame with status 1001, Going Away, and waits for the peer's close frame, bounded by its close timeout and by forcing at the stop's deadline. A client session does the same under its connection's I/O signal.

### Client

- `Driver::run` keeps its signature. A stop that races a connection's establishment abandons the connection, since the stop closes the pool it would join; one established after the pool closed retires as a late commit does. It creates the driver's lifetime as a child of the caller's cancellation, and stores it in the client's shared context, from which each connection reads it when it starts. Connections are placed and polled only by the running driver, so the lifetime always exists by then. This replaces the lifetime that `make` created when the client was built, which `drive` cancelled by hand when the caller's cancellation fired. A call made before the driver runs waits for the lifetime, as it already waited for the driver to establish its connection, and reports the client closed if the driver is dropped first; `begin_close` before the driver runs still finishes the calls it accepted. The lifetime is a stop signal, which acquiring a connection and each connection's session follow, and a deferred I/O child of it, under which each exchange's signal and the TLS duplex run.
- On a stop request, the driver ends its queue, so new calls report that the client is closed, and begins closing its pool, so no new connection is reserved. A call that a stop ends while it waits for a connection also reports the client closed; one that forcing ends reports `Cancelled`.
- Each connection's session waits on the stop signal, so on a stop it retires its registration and closes once no exchange holds it: an idle connection closes at once, without lingering, as the client never does. A call in progress finishes under its connection's I/O signal, a deferred child of the lifetime, including a response body the application is still reading.
- The driver enforces the deadline on its lifetime. When the deadline passes, the lifetime is cancelled, and the calls still in progress end with `Cancelled`.
- `Client::new` now requires its scheduler to implement `Clock`, for the deadline. Every scheduler implements it. This is a breaking change for the unreleased 0.5.0, stated in its pull request, from which the release notes are generated.

### Efficiency

A connection makes one more watch when it starts. Per request, the idle wait for the next request uses the stop signal's watch and the exchange's waits use the I/O signal's watch, so each still takes the watched path.

On hana, the hello benchmark at 64 connections, 12 interleaved rounds of `instructions.sh` against `main` moved to `base-scheduler` 0.6.5, measured the server implementation, at `7c8fc63`, before the review's changes, which add nothing per request when no stop is in progress, at about 35 more user instructions per request (+0.57%), higher in every round, from checking the stop before each response and the head reader's idle signal, with cycles, CPU and throughput within noise. A first version gave each connection its own deferred I/O signal: its node and second watch added about two cache lines per connection per request, and put cycles 4% higher, higher in 9 of 12 rounds, when `Server::run` polls every connection itself. Sharing one deferred signal between a server's connections removed that. Moving to `base-scheduler` 0.6.5 alone changed instructions by under 0.1%.

For the client, on hana's client benchmark against `main` at `018ee5b`, `base-open` and `base-call` over HTTP, 10 interleaved `perf stat` rounds at 32 and 1 connections: a first version kept the driver's signals behind their own `Arc` and every call awaited an asynchronous lookup of them, which cost 0.4% more user instructions per request at 32 connections and 0.8% at one. Keeping them inline in the client's shared context, read synchronously, and handing them to the connection factory, brought instructions to within 0.1% at 32 connections and +0.4% at one, higher in every round there. L1 data misses per request stayed 1% higher at 32 connections and 4.5–5% higher at one, in every round, while cycles, CPU and throughput stayed within noise. Sampling the misses by function found totals within about 1% per request and a different inlining of the HTTP/1 response parser, whose code this change does not touch, so the difference was not attributed to any state the change adds. Each call's exchange signal is now a child of the driver's I/O signal, so it takes the lock of the caller's whole signal family rather than one private to the client; a proxy sharing one root between its server and client would have both contend on it, which these benchmarks, with an isolated root, did not measure.

## Rationale

### Two signals per connection, from one family

The stop and I/O signals divide a connection's waits by what a stop should do to them, and the scheduler propagates both steps to each. A connection needs no shutdown state of its own, and the handler and the layers below it receive one signal whose meaning is "finish what you started".

### Owners enforce, callers only ask

The server and the client driver each own the child signal for their connections, so each enforces the deadline on it. An application stops a server with one call and awaits the server's future, which returns when the server has drained or the deadline has forced it.

### Semantics compared with Async

`Async::HTTP` stops a server by stopping its task, which interrupts connections unless their work is deferred. Here the stop request reaches idle waits and acceptance, while exchanges finish as if in a deferred block, until the owner forces them at the deadline. The comparison is of semantics only.

## Decisions

The user decided both questions as recommended on 2026-12-05.

1. **A request that has begun arriving is served.** Reading a whole request head with the stop signal would close a connection on a client that had already started sending, which it can retry only if the request is idempotent. Waiting for the first byte with the stop signal and reading the rest under the I/O signal costs a buffer check and one wait, and nothing per request when no stop is requested. Serving every buffered pipelined request instead would let a client keep a stopping connection open.
2. **Forced connections are counted,** in `Statistics::forced_connections`, one counter incremented at shutdown. Reporting drained connections or the drain's duration as well was not chosen: the caller can time `Server::run` itself.

## Scope

- `base-http-server`: `Server::run`'s graceful stop and its enforcement of the deadline, and HTTP/1 server connections.
- `base-http-client`: the driver's lifetime, its graceful stop and its enforcement of the deadline, and HTTP/1 client connections.
- The WebSocket and HTTP/2 behaviour above, delivered with those features.
- Not here: process signals, which remain the application's, and deciding the deadline, which the caller chooses.

## Validation

- Server: a stop request closes the listener and idle connections at once; a request whose first bytes arrived before the stop is served with `Connection: close`, and one pipelined behind it is not; `forced_connections` counts the connections the deadline forced; an exchange in progress completes, with `Connection: close` if its head was not yet written; the connection then closes, over TLS with `close_notify` when the client reads it within the close time; a handler waiting on `stop_requested()` is woken; the deadline forces an exchange that does not finish; `cancel()` still stops at once; a deadline brought forward is enforced at the earlier time.
- Client: after a stop request, new calls report the client closed; calls in progress, including their response bodies, complete; idle connections close, ending their output within the client's close time; the deadline forces a call that does not finish.
- Both with a paused clock, so that deadlines are deterministic.
- The hello benchmark, and the client benchmark's reused and fresh connections, against the release before the change, to confirm that requests cost the same and that the extra signal per connection is within noise.
