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

### v0.6.0

**Breaking changes**

- base-http, base-http1, base-http-server, base-http-client and base-http-content require base-scheduler 0.8; all but base-http-content also require base-buffer 0.4; base-http1, base-http-server and base-http-client require base-endpoint 0.6, and base-http-client base-pool 0.8. Types from these crates appear in their public interfaces, such as `Cancellation`, `ReadableStream`, base-pool's `Options` in base-http-client's `Options::pool`, and base-buffer's `SharedBuffer`, `BufferList` and `StreamBuffer`, which `body` re-exports, so callers must use the same versions, and a scheduler backend for base-scheduler 0.8, such as base-scheduler-native 0.8; base-buffer's, base-scheduler's, base-endpoint's and base-pool's release notes describe their changes. ([#135](https://github.com/base-rs/base-http/pull/135), [#137](https://github.com/base-rs/base-http/pull/137))
- `body::BodyBuffer` is removed: `ReadableBody::read` and `try_read`, `WritableBody::write`, and every interface in base-http1 and base-http-client that took `&mut BodyBuffer` take base-buffer's `BufferList`, re-exported as `body::BufferList`, with the same constructors and methods except `with_pool(pool)`, which is `with_provider(pool)`; `segments` returns `BufferListIter`, and `own_mut` moves own data written before or between given data into the list before handing out the storage. Rename `BodyBuffer` to `BufferList`, and `.with_pool(pool)` to `.with_provider(pool)`, which takes base-scheduler 0.8's `HeapBufferPool` or any other `Provider`. ([#135](https://github.com/base-rs/base-http/pull/135), [#137](https://github.com/base-rs/base-http/pull/137))
- `body` re-exports base-buffer 0.4's names: `SharedBytes` is now `SharedBuffer`, with the same methods, converting from base-scheduler 0.8's `SharedLease`, or a `BufferSlice` of one, in place of 0.7's `FrozenBuffer`, and `SharedBytesList` is replaced by `BufferList`, with `BufferListIter`; `BufferedBody::new`, `chunks` and `read_chunk`, and `BodyWriter::write` take or return `SharedBuffer`. Rename `SharedBytes` to `SharedBuffer`. `SharedBytesList` is not a plain rename: `BufferList` is not `Clone`, its inherent `extend` copies bytes, so add shared buffers with `push` or `Extend::extend(&mut list, segments)`, and `iter` and `front` yield `&[u8]` rather than handles, so keep `SharedBuffer` handles that must outlive the list elsewhere; base-buffer 0.3's release notes describe the list in full. ([#135](https://github.com/base-rs/base-http/pull/135), [#137](https://github.com/base-rs/base-http/pull/137))
- `body::StreamBuffer` is base-buffer 0.4's: `with_pool(pool)` is `with_provider(pool)`, taking base-scheduler 0.8's `HeapBufferPool` or any other `Provider`; `take_front` returns `SharedBuffer` and `share` `Option<SharedBuffer>`; and `fence(piece, prefix)` is `fence(piece)`, which writes no prefix and returns whether it fenced the piece rather than an `Option<usize>`, so drop the prefix argument and write any header as own data before the piece. ([#135](https://github.com/base-rs/base-http/pull/135), [#137](https://github.com/base-rs/base-http/pull/137))

**Changes**

- Curate 0.6's breaking changes in one list that describes the release as it ships against 0.5. ([#138](https://github.com/base-rs/base-http/pull/138))
- Take a body's pooled storage through with_provider on base-buffer 0.4 and base-scheduler 0.8, and require base-endpoint 0.6 and base-pool 0.8, which move to base-scheduler 0.8 with them. ([#137](https://github.com/base-rs/base-http/pull/137))
- Pin the WebSocket oracle's reads on the stack, as Rust 1.101's Clippy asks. ([#136](https://github.com/base-rs/base-http/pull/136))
- Read and write bodies through base-buffer's BufferList, which keeps a writer's own data anywhere among shared buffers, in place of BodyBuffer, and send WebSocket messages without the header machinery it made necessary. ([#135](https://github.com/base-rs/base-http/pull/135))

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
