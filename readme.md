# `base-http`

A runtime-independent HTTP semantic layer for Base, porting Socketry's `protocol-http` model to Rust. It defines requests, responses, fields and bodies without performing I/O, while sibling packages implement HTTP/1, pooled clients and servers over Base scheduler sockets.

## Usage

Add `base-http` for the semantic types:

```sh
cargo add base-http
```

Add `base-http-client` or `base-http-server` for the client and server, which speak HTTP/1 and, with their `http2` feature, HTTP/2. Either encrypts through base-endpoint's TLS traits, so it takes base-endpoint's default `tls::Connector` or `tls::Acceptor`, or any other implementation. Those two need a direct dependency on base-endpoint with its `tls` feature, `cargo add base-endpoint --features tls`; build them from a `tls::Configuration` with `tls::Connector::new(&configuration)?` or `tls::Acceptor::new(&configuration)?`, or through the other constructors base-endpoint documents. Add `base-http-content` to read request bodies into forms declared with [`base-web-content`](https://github.com/base-rs/base-web-content), streaming uploads to storage.

Add `base-http-websocket` for WebSockets ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html)) over HTTP/1: a server accepts one in its handler with `server::accept`, and a client opens one with `client::connect`, behind the crate's `client` feature.

Messages carry public metadata and an arbitrary body owner, and body mapping preserves the metadata:

```rust
use base_http::{Method, Request, Response, Status, body::BufferedBody};

let request = Request::new(Method::POST, "/submit", b"hello".to_vec())
    .map_body(BufferedBody::from);
let (metadata, body) = request.into_parts();
let mut response = Response::new(Status::OK, body);
response.fields.add("Content-Type", "text/plain")?;
assert_eq!(metadata.method, Method::POST);
# Ok::<(), base_http::FieldError>(())
```

The [pooled client/server example](https://github.com/base-rs/base-http/blob/main/crates/client/examples/client_server.rs) sends POST requests through one endpoint pool to a local echo server. Run it with `cargo run --locked --manifest-path crates/client/Cargo.toml --example client_server`, adding `-- --https` for TLS. The [low-level example](https://github.com/base-rs/base-http/blob/main/crates/server/examples/client_server.rs) demonstrates direct ownership of the HTTP/1 lanes.

## Releasing

Prepare a release with `cargo bake cargo:release:patch` (or `minor`, `major`, or `bump --version X.Y.Z`) from a clean checkout of `main`; it bumps the version, commits, validates the candidate, and opens the pull request. Merging the pull request releases it: GitHub Actions publishes the packages, tags the commit, and creates the matching GitHub Release from `releases.md`. Follow the shared [Releasing skill](https://github.com/base-rs/base-project/blob/main/context/releasing.md) for the standard process.

## Releases

<!-- bake-readme:releases:start -->

See [releases.md](releases.md) for the full release history.

### v0.9.0

**Breaking changes**

- base-http, base-http1, base-http-server, base-http-client and base-http-content require base-scheduler 0.10; base-http1, base-http-server and base-http-client also require base-endpoint 0.9, and base-http-client base-pool 0.10. Types from these crates appear in their public interfaces, such as `Cancellation`, the scheduler capabilities that `Server::run` and `Client::new` require, base-endpoint's stream and TLS traits, and base-pool's `Options` in base-http-client's `Options::pool`, so callers must use the same versions, and a scheduler backend for base-scheduler 0.10, such as base-scheduler-native 0.10; their release notes describe their changes. ([#197](https://github.com/base-rs/base-http/pull/197))
- base-http's I/O now spends the scheduler's budget of 128 operations a task poll: base-scheduler 0.10's own backends, such as base-scheduler-native's, charge base-scheduler's budget, which base-scheduler-native's workers and its `block_on` set, and base-scheduler-tokio 0.10 charges Tokio's, so an operation that would complete at once may instead wake its task and return `Pending` once the poll has spent the budget. With base-scheduler's own backends, the response head's read, the client driver's jobs, including the rest of an upload that `call` hands to the driver, and connections polled in place, on the server and the client, each also run under a budget of their own, so they give way after 128 such completions in one poll even under an executor that sets no budget; under base-scheduler-tokio they share the Tokio task's budget instead. ([#197](https://github.com/base-rs/base-http/pull/197))
- base-endpoint 0.9's `tls` and `rustls` features no longer choose a crypto library, so a server or client that encrypts with its `tls::Acceptor` or `tls::Connector` turns on base-endpoint's `aws-lc-rs` feature, the previous default, or `ring`, or installs a rustls `CryptoProvider` as the process default before building one; otherwise `Acceptor::new` and `Connector::new` return `io::ErrorKind::Unsupported`. ([#197](https://github.com/base-rs/base-http/pull/197))
- `Server::run` no longer stops when the timer for its accept backoff is refused, as when base-scheduler-native's timer queue is full: it retries the accept once other work has run, so while no timer frees and the accept keeps failing, acceptance spins, yielding to the connections, where it returned the error after shutting down. Any other failed backoff wait is still returned. ([#193](https://github.com/base-rs/base-http/pull/193))
- `Options::connection_count_limit` defaults to 4,096, where it was 256, so a server that relies on the default may hold up to 4,096 connections, with their descriptors and memory; set it to 256 to keep the old bound. ([#170](https://github.com/base-rs/base-http/pull/170))
- `Statistics` has two new public fields, `connection_limit_stalls` and `resource_exhaustion_stalls`, so a struct literal or pattern that names every field without `..` no longer compiles. ([#170](https://github.com/base-rs/base-http/pull/170))
- once a request-body write has started, a write that fails, is cancelled or is dropped leaves the caller's buffer empty, where it used to leave the part not yet sent; the output has then ended or the exchange been abandoned, so that part could not be sent anyway. A write whose cancellation has already fired still returns `Error::Cancelled` without touching the buffer. ([#168](https://github.com/base-rs/base-http/pull/168))
- a call whose upload fails at its transport returns the server's response when one arrives, where it failed before. A `RequestBodyWriter::write` from `open` or `open_request` whose transport fails no longer cancels the exchange: later writes report that failure rather than `Error::Cancelled`, and the response stays readable. ([#159](https://github.com/base-rs/base-http/pull/159))
- an HTTP/1 server that answers early with `Connection: close` and goes on reading no longer receives the rest of the request body, and sees the client end its output. A `RequestBodyWriter::write` that finds the output so ended, or is waiting when it ends, discards its data and succeeds, and later writes report `Error::Closed`. ([#159](https://github.com/base-rs/base-http/pull/159))
- `call`, and the client's `Handler` implementation, refuse a CONNECT, a request with a `protocol`, or one with an `Upgrade` field with `Error::Unsupported("tunnels and upgrades through call; open them with open_request")`, where the refusal read "managed client tunnels and upgrades". ([#156](https://github.com/base-rs/base-http/pull/156))
- `open_request` opens a CONNECT, or a request with a `protocol`, as a tunnel over HTTP/1, where it refused them with `Error::Unsupported("managed client tunnels and upgrades")`. Its writer refuses a write with data before the switch with `Error::Unsupported("writing a tunnel before its response has switched")`, and after a declined one with `Error::Unsupported("writing a tunnel whose switch was declined")`. One with an `Upgrade` field and no `protocol` it refuses with `Error::Unsupported("upgrades without a protocol")`, and, with the `http2` feature, a tunnel over an HTTP/2 connection with `Error::Unsupported("tunnels over HTTP/2")`. A tunnel request with a body fails with `Error::Protocol`, wrapping base-http1's `Error::Invalid("a tunnel request has no body")`. ([#156](https://github.com/base-rs/base-http/pull/156))
- base-http1's `RequestWriter` treats a CONNECT, or a request with a `protocol`, as a tunnel. `write_request` reports one as not persistent, where it reported it persistent over HTTP/1.1, and what follows its head is framed raw, where a body of unknown length was chunked. One with a body, chunked or of a non-zero length, fails with `Error::Invalid("a tunnel request has no body")`. ([#156](https://github.com/base-rs/base-http/pull/156))
- `Server::run` and `SecurityFor::serve` require `P: Parent<'p, Scheduler = S> + 'p`, since a streamable is polled with the connection's parent; a parent that doesn't outlive `'p` no longer compiles. Add `+ 'p` where a function passes its own parent on. ([#155](https://github.com/base-rs/base-http/pull/155))
- base-http1's `ResponseWriter::finish` does nothing once it has succeeded, where each call finished the stream again; a switched exchange's body may already have ended the output itself, with a write with an end to its `SwitchedOutput`, which ends the stream at once. ([#155](https://github.com/base-rs/base-http/pull/155))
- `HttpProtocols::plaintext` returns `Plaintext` rather than `HttpProtocol`. It, `alpn_protocols` and `negotiated` now take the engines the caller is built with, and a client or server fails with `NegotiationError::Disabled` when the selected engine isn't built in. `Plaintext` gains `Http2` and `Detect` with the `http2` feature. ([#153](https://github.com/base-rs/base-http/pull/153))
- with the `http2` feature, the server's and the client's `Options` gain a public field, `http2: base_http2::Options`, so a struct literal of either must name it or use `..Default::default()`. ([#153](https://github.com/base-rs/base-http/pull/153))
- `HttpProtocol`, `Plaintext` and `ProtocolError` are `#[non_exhaustive]`, since their variants follow the engines a build has, so a `match` on any of them needs a wildcard arm. ([#153](https://github.com/base-rs/base-http/pull/153))

**Changes**

- List the WebSocket crates in the workspace readme's See Also, give the crates 0.9.0 publishes for the first time See Also lists of their own, link the readmes' repository files by their GitHub URLs, so that the links work on docs.rs, and have docs.rs document HTTP/2 and the WebSocket client. ([#204](https://github.com/base-rs/base-http/pull/204))
- Wake HTTP/2 senders waiting for output room in the order they came, only as many as the room admits. ([#199](https://github.com/base-rs/base-http/pull/199))
- Describe how the HTTP/2 server takes a response body that streams itself, and record 0.9.0's HTTP/2 interoperability results. ([#201](https://github.com/base-rs/base-http/pull/201))
- Correct 0.9.0's breaking changes: add the move to base-scheduler 0.10 and the accept backoff, and leave out HTTP/2 and WebSocket changes, which 0.8.0 did not publish. ([#200](https://github.com/base-rs/base-http/pull/200))
- Record that the server spawns no task per HTTP/2 stream, and document how a handler spawns its CPU-heavy work. ([#198](https://github.com/base-rs/base-http/pull/198))
- Move to base-scheduler 0.10, base-pool 0.10 and base-endpoint 0.9, and keep base-http's I/O from starving itself under the scheduler's budget. ([#197](https://github.com/base-rs/base-http/pull/197))
- Default HTTP/2's stream and connection receive windows to 8 MiB, rather than 1 MiB. ([#196](https://github.com/base-rs/base-http/pull/196))
- Read large HTTP/2 frames into slots of a second pool, rather than a heap block for each. ([#195](https://github.com/base-rs/base-http/pull/195))
- Stream a switched HTTP/2 response's body through its Streamable, over the stream's DATA, so that a 2xx to a CONNECT carries a body that streams itself. ([#194](https://github.com/base-rs/base-http/pull/194))
- Fail an HTTP/2 connection whose deadline cannot get a timer, rather than spinning, and release its timer once it has rung. ([#193](https://github.com/base-rs/base-http/pull/193))
- Send an HTTP/2 extended CONNECT only once the peer has enabled it, waiting for its first SETTINGS to know. ([#192](https://github.com/base-rs/base-http/pull/192))
- Read each HTTP/2 frame of at least half an input slot to its end and the next header, in 20 KiB slots, so that the start of the next frame no longer moves to a fresh slot. ([#191](https://github.com/base-rs/base-http/pull/191))
- Add an h2spec example server that reads each request's body before answering, so that h2spec's cases no longer race an early answer. ([#190](https://github.com/base-rs/base-http/pull/190))
- Share own data an HTTP/2 DATA frame would cut whole, so that its frames are ranges of the sender's storage rather than copies in the output. ([#189](https://github.com/base-rs/base-http/pull/189))
- Take base-scheduler 0.9.2, whose timeouts hold their operation once, and pass a close's future straight to the close-time wrappers, which now hold it once as well. ([#188](https://github.com/base-rs/base-http/pull/188))
- Register a sender waiting for room in the HTTP/2 output once, rather than again each time it is polled while it waits. ([#187](https://github.com/base-rs/base-http/pull/187))
- Read HTTP/2 input into each connection's own pool of eighteen 32 KiB slots, so that a DATA frame no longer costs a 32 KiB allocation and its zeroing. ([#186](https://github.com/base-rs/base-http/pull/186))
- Box a WebSocket's close, failure and linger, and make each close where its timeout runs it rather than move it through a wrapper that held it as well, so that a connection's future holds the close path once and only while it runs. ([#184](https://github.com/base-rs/base-http/pull/184))
- Make request output give way after 128 writes in a row that did not wait, so that writes in a loop polled in the same task as their response see a response that stops them. ([#185](https://github.com/base-rs/base-http/pull/185))
- Give back a switched connection's HTTP/1 input buffer when nothing is buffered at the switch. ([#181](https://github.com/base-rs/base-http/pull/181))
- Find control frames without building the message, and flush without hand_over's future. ([#182](https://github.com/base-rs/base-http/pull/182))
- Make an upload yield after 128 writes in a row that did not wait, so that a call sees a response that stops it even from a server that reads as fast as the client writes. ([#179](https://github.com/base-rs/base-http/pull/179))
- Unmask data of 2 KiB or more in blocks from a 32-byte boundary, so that no block crosses a cache line. ([#177](https://github.com/base-rs/base-http/pull/177))
- Offer each WebSocket read 16 KiB and 16 bytes by default, so that the frame of a 16 KiB message, with its header, arrives in one read rather than two. ([#173](https://github.com/base-rs/base-http/pull/173))
- Compare HPACK's static table strings and the common pseudo-header values with constants, rather than validating and comparing them at run time. ([#175](https://github.com/base-rs/base-http/pull/175))
- Read and write a switched connection's body directly when nothing is buffered and the data is in one piece, and load the WebSocket server's stop flag before swapping it. ([#174](https://github.com/base-rs/base-http/pull/174))
- Raise the server's default connection count limit to 4,096, and report each time acceptance stalls. ([#170](https://github.com/base-rs/base-http/pull/170))
- Update base-project to 0.2.0, bake-cargo to 0.16.0, bake-test to 0.4.3 and bake to 0.30.1. ([#169](https://github.com/base-rs/base-http/pull/169))
- Send a client's request-body writes through its sink's write in place, so that in steady state each allocates nothing of its own. ([#168](https://github.com/base-rs/base-http/pull/168))
- Fix two races in base-http-websocket's tests: a client test's refused address that another test's server could take, and the test servers' unwrapped reads of an empty body the test's cancellation stops. ([#167](https://github.com/base-rs/base-http/pull/167))
- Publish the WebSocket conformance suite, `base-http-websocket-conformance`, with base-http 0.9.0, alongside base-http-websocket. ([#166](https://github.com/base-rs/base-http/pull/166))
- Prepare `base-http-websocket` for publishing with base-http 0.9.0: publishable, packaging only its sources, with `client::Connected` and `wire::Data` non-exhaustive. ([#165](https://github.com/base-rs/base-http/pull/165))
- Record the user's decision to publish `base-http-websocket` with base-http 0.9.0, and give it the workspace's version, 0.8.0, ahead of that. ([#164](https://github.com/base-rs/base-http/pull/164))
- Add the WebSocket conformance suite, `base-http-websocket-conformance`: Autobahn|Testsuite's cases and RFC 6455's opening handshake, with a reference model of its own, run against base-http-websocket's server and client. ([#163](https://github.com/base-rs/base-http/pull/163))
- Treat frames on the peer's closed HTTP/2 streams as its errors, except on streams the connection reset, which it now records. ([#160](https://github.com/base-rs/base-http/pull/160))
- Keep a response that arrives when its upload's transport fails, as from a server that answers and closes the connection. ([#159](https://github.com/base-rs/base-http/pull/159))
- Run WebSocket sessions over a pair of bodies, accept them in a server's handler and open them with the client, in base-http-websocket. ([#158](https://github.com/base-rs/base-http/pull/158))
- Reuse one server context across the exchanges a connection or HTTP/2 worker runs in turn. ([#157](https://github.com/base-rs/base-http/pull/157))
- Open CONNECT and upgrade tunnels through the client's direct path over HTTP/1, with `open_request`. ([#156](https://github.com/base-rs/base-http/pull/156))
- Stream a switched exchange's body with the connection's input and output, rather than reading it. ([#155](https://github.com/base-rs/base-http/pull/155))
- Stop a server advertising extended CONNECT by default, until WebSockets over HTTP/2 work. ([#154](https://github.com/base-rs/base-http/pull/154))
- Add HTTP/2 to the server and client, negotiated by ALPN, by prior knowledge or by preface detection, on a new base-http2 crate with RFC 9113 framing, a sans-I/O connection and a driver. ([#153](https://github.com/base-rs/base-http/pull/153))
- Regenerate the HTTP/1 fuzz lockfile for base-endpoint 0.8.0, and require in CI that every lockfile is current. ([#152](https://github.com/base-rs/base-http/pull/152))
- Publish each release when its pull request merges, using Bake Cargo 0.15.0. ([#151](https://github.com/base-rs/base-http/pull/151))

### v0.8.0

**Breaking changes**

- the server's `Endpoint` and `Server` gain a security type parameter, `Endpoint<Socket, Security = Plaintext>` and `Server<'h, H, Socket, Security = Plaintext>`, and `Endpoint::with_tls` now takes a provider-neutral acceptor and returns `Endpoint<Socket, Tls<A>>`, instead of taking an `Arc<rustls::ServerConfig>` and returning `Self`. Pass `base_endpoint::tls::Acceptor::new(&configuration)?`, or `Acceptor::from_rustls(config)` with base-endpoint's `rustls` feature. Plaintext code that names `Endpoint<Socket>` or `Server<'h, H, Socket>` is unchanged; code that assigned `endpoint = endpoint.with_tls(..)` in one branch now runs the server in each branch, and code generic over the security names the sealed `SecurityFor<S>`. ([#145](https://github.com/base-rs/base-http/pull/145))
- `serve_tls_connection` is generic over the connection, `C: TlsDuplex<S, Transport = S::Socket>`, instead of taking a `base_endpoint::tls::rustls::RustlsConnection<S::Socket>`; pass base-endpoint 0.8's `tls::Connection`, which `Acceptor` yields. Callers that name its type parameters add `C`. ([#145](https://github.com/base-rs/base-http/pull/145))
- the client's `Endpoint` gains a security type parameter, `Endpoint<Security = Plaintext>`, and `Endpoint::with_tls(connector, server_name)` now takes a provider-neutral connector and returns `Endpoint<Tls<C>>`, instead of taking an `Arc<rustls::ClientConfig>` and returning `Self`. Pass `base_endpoint::tls::Connector::new(&configuration)?`, or `Connector::from_rustls(config)` with base-endpoint's `rustls` feature. To choose http or https at runtime, use `with_optional_tls(Option<Tls<C>>)` with `Tls::new(connector, server_name)`. `Client::new` gains the endpoint's security as a type parameter, `Sec: SecurityFor<S>`, for callers that name its type parameters. ([#145](https://github.com/base-rs/base-http/pull/145))
- the client's `Endpoint` has a private security field, so the struct literal `Endpoint { address, authority }`, which compiled without the `rustls` feature, no longer compiles; use `Endpoint::new(address)` and then set `authority`. ([#145](https://github.com/base-rs/base-http/pull/145))
- `Client::endpoint()` is replaced by `Client::address()`, `Client::authority()` and `Client::scheme()`, since `Client` keeps no endpoint type. ([#145](https://github.com/base-rs/base-http/pull/145))
- the `rustls` features of base-http-server and base-http-client are removed, along with their rustls dependencies; enable base-endpoint's `tls` feature (or `rustls`, for rustls's own types) in your own manifest instead. Those dependencies also enabled rustls's `ring` feature, so a crate that relied on it through feature unification must enable it itself. ([#145](https://github.com/base-rs/base-http/pull/145))
- base-http1, base-http-server and base-http-client now require base-endpoint 0.8, whose stream traits, TLS types and traits appear in their signatures; see base-endpoint 0.8's release notes for its own renames. Its `tls` feature encrypts with aws-lc-rs, built from C sources by aws-lc-sys, rather than the ring provider that base-http's old features enabled, unless the application installs a process-default provider or passes its own through `from_rustls`. ([#145](https://github.com/base-rs/base-http/pull/145))
- the server's and the client's `Error` each gain an `Alpn` variant, for a TLS acceptor or connector that refuses the enabled protocols' ALPN identifiers, with the acceptor's or connector's reason as its source: the server closes its listener and `Server::run` returns it, and `Client::new` returns it. base-http's own protocols' identifiers are always accepted, so only a custom acceptor or connector, or an enabled list too long for ALPN, reaches it. ([#145](https://github.com/base-rs/base-http/pull/145))

**Changes**

- Add the HPACK conformance suite, `base-http-hpack-conformance`: the whole of hpack-test-case and RFC 7541's cases, run against `base-http-hpack`, with a check that its crate stays within crates.io's size limit. ([#146](https://github.com/base-rs/base-http/pull/146))
- Reach TLS through base-endpoint 0.8's provider-neutral traits. ([#145](https://github.com/base-rs/base-http/pull/145))

### v0.7.0

**Breaking changes**

- base-http, base-http1, base-http-server, base-http-client and base-http-content require base-scheduler 0.9; all but base-http-content also require base-buffer 0.5; base-http1, base-http-server and base-http-client require base-endpoint 0.7, and base-http-client base-pool 0.9. Types from these crates appear in their public interfaces, such as `Cancellation`, `ReadableStream`, base-pool's `Options` in base-http-client's `Options::pool`, and base-buffer's `SharedBuffer`, `BufferList` and `StreamBuffer`, which `body` re-exports, so callers must use the same versions, and a scheduler backend for base-scheduler 0.9, such as base-scheduler-native 0.9; base-buffer's, base-scheduler's, base-endpoint's and base-pool's release notes describe their changes. ([#143](https://github.com/base-rs/base-http/pull/143))
- base-http-server's `Server::run`, `serve_connection` and `serve_tls_connection`, and base-http-client's `Client::new`, require base-scheduler 0.9's `SocketStreamReading` and `SocketStreamWriting`, whose readers are `impl SocketStreamReader` with no `Buffer` and return `OwnedBuffer`s, and whose writers' `Buffer` is `OwnedBuffer` rather than the pool's buffer type, and whose `BufferPooling::Pool` is a `BufferPool` without `type Buffer`, whose `try_acquire` and `acquire` return `OwnedBuffer` and whose `capacity` is `buffer_count`; every Base backend implements them, so only a scheduler implemented outside Base, or code naming a reader's, writer's or pool's `Buffer` or a pool's `capacity`, changes, as base-scheduler 0.9.0's release notes describe. ([#143](https://github.com/base-rs/base-http/pull/143))
- `body::BufferList` is base-buffer 0.5's: `iter`, `count` and `data` are removed, and `data_mut` is renamed `make_contiguous`; use `segments()` for `iter()`, `segments().len()` for `count()`, and `front()`, which returns `None` for an empty list, for `data()`, which gave the front segment or an empty slice. `push` takes `impl Into<SharedBuffer>`, so drop a `.into()` it no longer infers, and `with_provider` takes a provider that is `Send + Sync + 'static`, which base-scheduler 0.9's `HeapBufferPool` is. ([#143](https://github.com/base-rs/base-http/pull/143))
- `body::SharedBuffer` is base-buffer 0.5's: it converts from an `OwnedBuffer`, which base-scheduler 0.9's pools and owned reads return, in place of a `SharedLease` or a `BufferSlice` of one, and `as_mut_slice` is removed; use `try_unique`, which gives the last holder an `OwnedBuffer`, and its `data_mut`. ([#143](https://github.com/base-rs/base-http/pull/143))
- `body::StreamBuffer` is base-buffer 0.5's: `lend(limit)` replaces `lend()` and `lend_up_to(limit)` and lends an `OwnedBuffer`, which `restore` takes back, in place of `StreamBufferLoan`, so replace `lend()` with `lend(usize::MAX)` and `lend_up_to(n)` with `lend(n)`; `take_loan` and `From<StreamBufferLoan> for StreamBuffer` are removed, so lend one stream buffer's room to another with `lend_to` and take it back with `restore_from`; `share(bytes, before)` becomes `share(bytes)`, which shares as `before` 0 did; and `with_provider` takes a provider that is `Send + Sync + 'static`. ([#143](https://github.com/base-rs/base-http/pull/143))
- the provider that `BufferList::with_provider` and `StreamBuffer::with_provider` take is base-buffer 0.5's `Provider`, which requires `allocate(payload) -> Option<OwnedBuffer>` in place of `slot_pool(&self) -> &SlotPool` and gains `reservation()`, returning `Reservation::NONE` by default; base-scheduler 0.9's `HeapBufferPool`, a `SlotPool`, `Heap` and a `Layer` over any of them implement it, so only a provider implemented by hand changes, delegating to its pool with `self.pool.allocate(payload)`. ([#143](https://github.com/base-rs/base-http/pull/143))

**Changes**

- Require base-buffer 0.5, base-scheduler 0.9, base-endpoint 0.7 and base-pool 0.9, reading lists by their front segment and taking pool storage as `OwnedBuffer`. ([#143](https://github.com/base-rs/base-http/pull/143))
- Consolidate the integration tests into one suite per crate, with separate targets only for counting allocators and wall-clock close-time tests. ([#142](https://github.com/base-rs/base-http/pull/142))
- Check that the accept-error tests' scheduler closed the listener directly, rather than by connecting to its freed port, which a parallel test may have bound. ([#140](https://github.com/base-rs/base-http/pull/140))

<!-- bake-readme:releases:end -->

## See Also

- [`base-http1`](https://docs.rs/base-http1) implements native HTTP/1 framing, [`base-http2`](https://docs.rs/base-http2) implements native HTTP/2 framing, connection state and flow control, [`base-http-protocol`](https://docs.rs/base-http-protocol) selects the protocol for a connection, [`base-http-client`](https://docs.rs/base-http-client) provides pooled client calls, [`base-http-server`](https://docs.rs/base-http-server) serves applications, [`base-http-content`](https://docs.rs/base-http-content) reads request content into declared forms and [`base-http-hpack`](https://docs.rs/base-http-hpack) implements HPACK field compression for HTTP/2, checked by the HPACK conformance suite, [`base-http-hpack-conformance`](https://docs.rs/base-http-hpack-conformance).
- [`base-http-websocket`](https://docs.rs/base-http-websocket) implements WebSocket over Base HTTP bodies: a server accepts one in its handler and a client opens one, over a sans-IO frame codec.
- [`base-http-websocket-conformance`](https://docs.rs/base-http-websocket-conformance) runs Autobahn|Testsuite's cases and cases of RFC 6455's opening handshake, judged by a reference model of its own; base-http-websocket's tests run it against its server and client.
- The [design documents](https://github.com/base-rs/base-http/tree/main/design) record package boundaries, the roadmap and implementation evidence, and the [performance notes](https://github.com/base-rs/base-http/blob/main/performance.md) collect benchmark results and reproduction commands.
- [`base-scheduler`](https://docs.rs/base-scheduler) defines the runtime-independent scheduler and socket capabilities these crates use.
- [`base-pool`](https://docs.rs/base-pool) provides the connection pool behind the client.
- [`base-endpoint`](https://docs.rs/base-endpoint) binds and connects endpoints through scheduler capabilities, including TLS.

## Contributing

Please open an issue or pull request on [GitHub](https://github.com/base-rs/base-http).
