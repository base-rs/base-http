# Base HTTP Server

An application server using native `base-http1`, `base-http` semantics and published Base scheduler capabilities. The server owns and joins its connections, whether they run within its own future or as tasks of a scope its caller passes; it requires no hidden tasks, boxed bodies or concrete runtime.

Applications implement `base-http`'s shared request interface, `Handler`, for `ServerContext`, which the server passes with each request. The context carries the connection's `Peer`, its addresses and, over TLS, the negotiated application protocol, and the hook for sending interim responses, which the server writes while it continues to poll the handler. The same interface is implemented by clients, so middleware generic over the context wraps either. Handlers are generic over the incoming body; the associated `Body<B>` selects the outgoing representation. For a streaming echo, it is simply `B`:

```rust
use base_http::{Request, Response, Status, body::ReadableBody};
use base_http_server::{Handler, ServerContext};
use base_scheduler::Cancellation;
use std::convert::Infallible;

struct Echo;
impl<'h> Handler<'h, ServerContext> for Echo {
    type Error = Infallible;
    type Body<B: ReadableBody + 'h> = B;

    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<B>, Infallible> {
        Ok(Response::new(Status::OK, request.body))
    }
}
```

A request body is an independent value: a handler can pass it to work that outlives the call, such as a client forwarding it upstream. The connection reads the next request once that body has ended or been dropped, and takes its input back when it is cancelled or fails.

Static handlers can use `BufferedBody`; imperative producers can return `BodyReader` and supervise their `BodyWriter` producer explicitly. There is one pull-body model. A handler may send interim heads while processing input. Returning a readable body that owns input also supports managed CONNECT and upgrade exchanges.

`Server::new(&handler, endpoint, &options)` serves an `Endpoint`: `Endpoint::bind(&scheduler, address)` opens, binds and listens on a TCP socket, `Endpoint::new(listener)` takes an already-bound, listening socket, and `with_tls(acceptor)` encrypts every connection with an acceptor that implements base-endpoint's `TlsAccept` and `TlsAlpn`, such as its `tls::Acceptor`, setting ALPN from `Options::protocols`; when the acceptor refuses those protocols, `run` closes the listener and fails with `Error::Alpn`. `tls::Acceptor` needs a direct dependency on base-endpoint with its `tls` feature, `cargo add base-endpoint --features tls`; build it from a `tls::Configuration` with `tls::Acceptor::new(&configuration)?`, or through the other constructors base-endpoint documents. `server.run(placement, &cancellation)` enforces `Options::connection_count_limit`, 4,096 connections by default, beyond which new connections wait in the kernel's listen backlog, and its first argument decides where connections run: the scheduler, `&scheduler`, polls them within the returned future, and a scope of the scheduler's scoped spawn runs each as its own task, so connections progress on more than one worker. Spawned connections borrow the handler and options, so create them before entering the scope; a spawned connection that panics is counted as a failed connection. `serve_connection` and `serve_tls_connection` consume one accepted connection and serve it with `Options::protocols`'s plaintext or negotiated engine. `run` disables Nagle's algorithm on each accepted socket unless `Options::tcp_nodelay` is false, so small streamed frames are not delayed waiting for acknowledgements. This is a best-effort hint: a socket that rejects it is still served. `Options::close_time`, 2 seconds by default, bounds every close the server makes: it ends its output, over TLS with `close_notify`, then lingers within the same time, reading and discarding input until the client closes, so unread input cannot reset the connection and cut off the last response (RFC 9112 §9.6), and a client that has stopped reading cannot hold the connection. Zero is a hard close. `serve_connection` leaves the options of a socket the caller accepted unchanged. Each retains the scheduler until reader/writer retirement and exclusive socket closure complete. For shutdown, cancel the supplied signal and await the serving future. Cancelling the server closes the listener, then terminates active work and joins cleanup, including spawned connections. A graceful stop, requested with `cancel_by`, also closes the listener and idle connections, lets each exchange in progress finish with `Connection: close`, and forces the rest at its deadline. Transient accept failures do not stop a listener: per-peer failures such as `ECONNABORTED` are retried, backing off after repeated failures, and resource exhaustion such as `EMFILE` pauses acceptance for 100 ms on the scheduler's `Clock`. They are counted in `Statistics::accept_errors`. Other accept failures, including scheduler closure, end serving with an error.

Run `cargo run --example hello`, then `curl -v http://127.0.0.1:8080/`. Use `-- --once` to serve one connection and exit, or `-- --spawned` to run each connection as its own task; `BASE_HTTP_ADDRESS` overrides the bind address. The example uses the released Native scheduler as a development dependency. Real TCP tests use an independent raw HTTP peer and cover streaming, persistence, interim responses, trailers, managed duplex bodies, cancellation, errors and listener limits.

For both peers in one file, run `cargo run --locked --example client_server`. The [complete example](https://github.com/base-rs/base-http/blob/main/crates/server/examples/client_server.rs) binds an ephemeral loopback port, starts a streaming echo handler, sends a POST using `RequestWriter` and reads its response using `ResponseReader`. Request writing and response reading run concurrently. It makes one exchange, retires both I/O lanes, closes the sockets and shuts down the Native scheduler. It uses the low-level HTTP/1 lanes; `base-http-client` provides the pooled, high-level client.

The [proxy tests](https://github.com/base-rs/base-http/blob/main/crates/server/tests/server/proxy.rs) drive low-level HTTP/1 request output and response input concurrently against native and independent raw upstreams. They check streaming before upload completion, interim/trailer forwarding, complete early responses, large transfers, cancellation/error retirement and reuse of both connections. `base-http-client`'s `call` returns on the final response head and finishes the upload in its driver, so an ordinary proxy handler can pass the incoming request to the client and return its response; see the [symmetric application design](https://github.com/base-rs/base-http/blob/main/design/duplex.md#symmetric-application-interface).

Run `cargo test --locked` and `cargo clippy --locked --all-targets -- -D warnings`. Rust 1.92 is the declared minimum. The `tracing` feature, on by default, reports through `tracing` when acceptance stalls, at the connection count limit or when accepting fails for lack of descriptors, buffers or memory, with one warning however long the stall lasts, and when it resumes, with a debug event, once connections fall to seven eighths of the limit or an accept succeeds after exhaustion; `Statistics` counts the stalls either way. The server speaks HTTP/1 and, with the `http2` feature, HTTP/2, negotiated by ALPN over TLS, or on plain TCP by prior knowledge or preface detection, as `Options::protocols` selects. Per-request deadlines and HTTP/3 remain future work; the sibling `base-http-client` implements pooled calls. A response can start while its request body is still active. Reuse requires completed input and output; abandoning unread input closes the connection. The server does not silently drain uploads. Parse failures receive best-effort 400/431. A handler error receives a best-effort bodiless 400 when reading the request failed, or 500 otherwise, with `Connection: close`, and serving that connection reports it as `Error::Handler`; a final response which HTTP/1 cannot send, such as an informational status, conflicting framing, a `Content-Length` field its body contradicts or an unsolicited upgrade, receives a bodiless 500 with `Connection: close` and is reported as `Error::Response`; a body failure after the response has started closes the connection. No Linux io_uring throughput result is claimed.

Requests and responses expose `.metadata` (`RequestMetadata` / `ResponseMetadata`) and raw ordered `.fields`. HTTP/1 has already extracted framing and connection controls before the handler runs. Body trailers arrive with the end of a read, in the `End` the read returns; an application can forward them with the body's data or explicitly accumulate them in `HttpHeaders`.

`Endpoint::with_tls` encrypts every connection the endpoint accepts with its acceptor, which carries the server's identity. TLS handshakes share the bounded connection supervisor, allowing acceptance to continue while a peer stalls. `Options::protocols` supplies ALPN offers; `base-http-protocol` selects the HTTP engine before codec construction. `serve_tls_connection` serves an already accepted connection: any implementation of base-endpoint's `TlsDuplex`, such as the `tls::Connection` that `tls::Acceptor` returns. HTTP/1 framing remains independent of encryption. Absent ALPN is allowed by default; `require_alpn` makes selection strict.

## CPU-heavy handlers

A connection's driver polls all its handlers itself, so one connection's handlers, including its concurrent HTTP/2 streams, share one core at a time. A handler with heavy CPU work, such as hashing, compression or rendering, can run that work as a task of its own and await it. The work then runs on any of the scheduler's workers while the connection keeps reading, writing and polling its other handlers. Spawning needs the scheduler's `Spawn` capability, and the spawned future and its output must be `Send + 'static`, so the work owns what it uses, moved or copied from the request:

```rust
use base_http::{
    Request, Response, Status,
    body::{BufferedBody, ReadableBody},
};
use base_http_server::{Handler, ServerContext};
use base_scheduler::{Cancellation, Spawn};
use std::convert::Infallible;

// Stands for work that keeps a core busy.
fn render(path: &str) -> String {
    format!("rendered {path}")
}

struct Pages<'s, S>(&'s S);
impl<'h, S: Spawn + Sync> Handler<'h, ServerContext> for Pages<'_, S> {
    type Error = Infallible;
    type Body<B: ReadableBody + 'h> = BufferedBody;

    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, Infallible> {
        let path = request.metadata.path.map(|path| path.as_str().to_owned());
        let page = match self.0.spawn(async move { render(path.as_deref().unwrap_or("/")) }) {
            Ok(task) => task.await.ok(),
            Err(_) => None,
        };
        Ok(match page {
            Some(page) => Response::new(Status::OK, page.into()),
            None => Response::new(Status::INTERNAL_SERVER_ERROR, BufferedBody::default()),
        })
    }
}
```

Awaiting the handle returns the work's output, or a `TaskError` if the work panicked or was destroyed. Dropping the handle, as cancelling the exchange does, requests the work's destruction, which happens once any poll in progress returns; work that does all its computing in one poll therefore runs to its end.

In the scoped mode, the work can borrow instead of owning. Run the server within the scheduler's scoped spawn, `scheduler.scope`, give the handler the scope, and spawn with `Scope::spawn`, which takes futures and outputs that are `Send` and outlive the scope, so they may borrow anything created before it, as `std::thread::scope`'s threads may. They still cannot borrow the request, the handler's locals or the handler itself, so copy its `&'env` fields out before spawning, as `templates` is here. The handler holds the scope, so it is created inside it, and the server polls its connections within the scope's root, on the thread that entered the scope, with `run(scope.scheduler(), …)`. In the spawned mode this is not possible, since the handler must outlive the scope:

```rust
use base_http::{
    Request, Response, Status,
    body::{BufferedBody, ReadableBody},
};
use base_http_server::{Endpoint, Handler, Options, Server, ServerContext};
use base_scheduler::{Cancellation, Scope, SpawnScoped, TaskError};
use base_scheduler_native::NativeScheduler;
use std::{collections::HashMap, convert::Infallible};

struct Pages<'scope, 'env, S: SpawnScoped> {
    scope: &'scope Scope<'scope, 'env, S>,
    // Borrowed by the spawned work, with no `Arc`.
    templates: &'env HashMap<String, String>,
}
impl<'h, S: SpawnScoped + Sync> Handler<'h, ServerContext> for Pages<'_, '_, S> {
    type Error = Infallible;
    type Body<B: ReadableBody + 'h> = BufferedBody;

    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, Infallible> {
        let path = request.metadata.path.map(|path| path.as_str().to_owned());
        let templates = self.templates;
        let page = match self.scope.spawn(async move {
            let path = path.as_deref().unwrap_or("/");
            templates.get(path).map(|template| template.repeat(2))
        }) {
            Ok(task) => task.await,
            Err(_) => Err(TaskError::Cancelled),
        };
        Ok(match page {
            Ok(Some(page)) => Response::new(Status::OK, page.into()),
            Ok(None) => Response::new(Status::NOT_FOUND, BufferedBody::default()),
            Err(_) => Response::new(Status::INTERNAL_SERVER_ERROR, BufferedBody::default()),
        })
    }
}

fn serve(
    scheduler: &NativeScheduler,
    templates: &HashMap<String, String>,
    cancellation: &Cancellation,
) -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::default();
    scheduler.scope(async |scope| {
        let endpoint = Endpoint::bind(scope.scheduler(), ([127, 0, 0, 1], 8080).into()).await?;
        let pages = Pages { scope, templates };
        Server::new(&pages, endpoint, &options)
            .run(scope.scheduler(), cancellation)
            .await?;
        Ok(())
    })
}
```

Measured with the first pattern, on a 4-core Xeon over loopback, on one HTTP/2 connection with 128 streams, each request hashing for about 52 µs: work in the handler stayed near 17,000 requests a second on 1 worker and on 4, while the same work spawned reached 33,000 on 2 workers and 52,000 on 4 (3 physical cores). The [HTTP/2 design](https://github.com/base-rs/base-http/blob/main/design/http2.md#protocol-core-and-connection-driver) records why base-http does not spawn a task per stream itself.
