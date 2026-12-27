# Servers, endpoints and connection placement

Accepted 2026-11-21; implemented 2026-11-22. The benchmark reruns its validation requires are recorded for the [hello](../benchmarks/hello/connection-placement.md) and [client](../benchmarks/client/connection-placement-20261123.md) benchmarks, 2026-11-23.

## Requirement

### Server and endpoint

`base-http-server` provides a `Server` value, constructed from a handler, a server endpoint and options, the handler and options borrowed, and run until cancelled, as Async::HTTP's `Server.new(app, endpoint)` and `server.run` are:

```rust
let endpoint = Endpoint::bind(&scheduler, address).await?.with_tls(acceptor);
let server = Server::new(&handler, endpoint, &options);
let statistics = server.run(&scheduler, &cancellation).await?;
```

- The endpoint decides whether connections are encrypted. `Endpoint::bind` opens, binds and listens on a TCP socket, as Async::HTTP's endpoints bind from an address, and `Endpoint::new` takes a socket already bound and listening; `with_tls` takes an acceptor that implements base-endpoint's `TlsAccept` and `TlsAlpn`, such as its `tls::Acceptor`, and replaces its ALPN protocols with HTTP's, so that the endpoint's type records whether it encrypts. No other entry point selects TLS; the endpoint's `Plaintext` or `Tls` security type records the choice.
- `Server::run` replaces `serve` and `serve_tls`, keeping their behaviour: accept-failure handling, `Options::connection_count_limit`, the shutdown sequence and its error precedence, and the `Statistics` it returns.
- `serve_connection` and `serve_tls_connection` remain for code that accepts its own connections.

### Connection placement

The first argument of `Server::run` and of the client's `Driver::run` decides where connections run, on both sides alike:

- The scheduler, `&scheduler`: the scoped mode, as now. Connections are supervised within the calling future, interleaving on whichever worker polls it.
- A scope of `base-scheduler`'s scoped spawn, `scope`: the spawned mode. Each connection runs as its own task of that scope, so connections progress on more than one worker. On the server a connection is one accepted socket, served until it closes; on the client it is one connection's driver, from construction to retirement.

```rust
let (client, driver) = Client::new(&scheduler, endpoint, client_options)?;
let handler = Proxy::new(client);
scheduler.scope(async |scope| {
    let server = Server::new(&handler, server_endpoint, &server_options);
    join(server.run(scope, &cancellation), driver.run(scope, &cancellation)).await
});
```

In both modes, the server's or client's supervision keeps owning admission, cancellation and joined retirement: a spawned connection counts against `connection_count_limit` or the pool as an interleaved one does, cancellation reaches it the same way, and `run` returns only after every connection it started has retired. The direct HTTP/1 client path keeps running in its calling tasks, and the client's queued calls and deferred closing stay in its driver. A spawned connection that panics is counted as a failed connection, as a connection that fails is.

Both kinds of argument implement `base-scheduler`'s `Parent`, which supplies the scheduler, through `Scope::scheduler` for a scope, and places a connection's future: returning it to be polled in place for the scheduler, spawning it into the scope otherwise. It lives in `base-scheduler` because telling a scheduler from a scope relies on `Scope` implementing no scheduler capability, which only that crate can guarantee; the user agreed on 2026-11-22. The trait is named after Async's `parent:`, which names what owns the tasks a library starts; it was `Placement` until `base-scheduler` 0.6.3, renamed as the user agreed on 2026-11-23.

### Lifetimes

A spawned connection may borrow only what outlives the scope: the scheduler, and a handler, options or other state created before `scheduler.scope` is entered. A handler created inside the scope's root cannot be borrowed by spawned connections, because the root may return while they still run. Choosing the client's placement when its driver runs, rather than when the client is created, lets a client be created before the scope with only the scheduler, so a handler created before the scope can hold it and forward through it, while its connections still run as tasks of the scope; the user decided this on 2026-11-22. Its connection drivers borrow only the scheduler and own the rest of their state. The documentation shows this with the program shape above, the handler created before the scope.

### Efficiency

- The scoped mode costs what `serve` and `serve_tls` cost now: choosing the mode is static, with no allocation, dynamic dispatch or per-request work added.
- The endpoint's choice between plain and encrypted connections is made once per accepted connection, entering fully typed connection code; reads and writes do not branch on it.
- The spawned mode adds only its per-connection task: one task allocation, the scope's per-task accounting and the task's output storage. It adds nothing per request.

## Rationale

The user asked on 2026-11-21 for an interface as simple as Async::HTTP's, in which a caller does not need to know whether a server is encrypted to run it, nor learn a separate entry point for each combination of encryption and connection placement. The client already takes its encryption from its `Endpoint`. Choosing placement by argument keeps one rule for both sides: pass the scheduler to keep connections in the calling task, or the scope to give each its own task. The [clients and connections](client-connection.md#writable-http1-experiment-and-task-placement) record and the [roadmap](roadmap.md#m6-version-neutral-connections-and-schedulable-drivers) decide that the spawned mode is opt-in per client or server and built on the scoped spawn; this document decides how it is chosen. The user accepted on 2026-11-21 that a scope exposes its scheduler, and that the server's public entry points change in this breaking release.

## Scope

- `base-http-server`: `Server`, its `Endpoint`, and the replacement of `serve` and `serve_tls`.
- `base-http-client`: its `Driver::run`'s placement of connection drivers.
- `Parent` and `Scope::scheduler` in `base-scheduler`.
- The fixtures, examples, tests and benchmarks that call these entry points.

## Validation

- Inspect the public server API for any entry point naming TLS or placement other than the endpoint's `with_tls`, its `Plaintext` and `Tls` security types with their `SecurityFor` trait, and the single-connection functions.
- Run the existing server and client suites in both modes, through a placement parameter in the fixtures, with unchanged behaviour.
- Check, in a test, that the connections of one spawned server and one spawned client progress on more than one worker, and that `run` returns only after every spawned connection has retired, including after cancellation and a panicking handler.
- Inspect `Server::run` for the scheduler argument to confirm that the scoped mode allocates nothing and dispatches statically, and rerun the hello and client benchmarks in both modes against the M5 baseline, `main` at `9fdc82e`, on matched hardware, as the roadmap's M6 exit evidence requires; record and justify any regression.
