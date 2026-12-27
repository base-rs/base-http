# `base-http`

A runtime-independent HTTP semantic layer for Base, porting Socketry's `protocol-http` model to Rust. It defines requests, responses, fields and bodies without performing I/O, while sibling packages implement HTTP/1, pooled clients and servers over Base scheduler sockets.

## Usage

Add `base-http` for the semantic types:

```sh
cargo add base-http
```

Add `base-http-client` or `base-http-server` for the HTTP/1 client and server. Either encrypts through base-endpoint's TLS traits, so it takes base-endpoint's default `tls::Connector` or `tls::Acceptor`, or any other implementation. Those two need a direct dependency on base-endpoint with its `tls` feature, `cargo add base-endpoint --features tls`; build them from a `tls::Configuration` with `tls::Connector::new(&configuration)?` or `tls::Acceptor::new(&configuration)?`, or through the other constructors base-endpoint documents. Add `base-http-content` to read request bodies into forms declared with [`base-web-content`](https://github.com/base-rs/base-web-content), streaming uploads to storage.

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

The [pooled client/server example](crates/client/examples/client_server.rs) sends POST requests through one endpoint pool to a local echo server. Run it with `cargo run --locked --manifest-path crates/client/Cargo.toml --example client_server`, adding `-- --https` for TLS. The [low-level example](crates/server/examples/client_server.rs) demonstrates direct ownership of the HTTP/1 lanes.

## Releasing

Prepare a release with `cargo bake cargo:release:patch` (or `minor`, `major`, or `bump --version X.Y.Z`), which bumps the version, commits it with a `Release: vVERSION` trailer, validates it and opens the release pull request. After review and merge, GitHub Actions publishes the release when the configured `crates-io` environment approves it, then creates or updates the matching GitHub Release from `releases.md`. Follow the shared [Releasing skill](https://github.com/base-rs/base-project/blob/main/context/releasing.md) for the standard process.

## Releases

<!-- bake-readme:releases:start -->

See [releases.md](releases.md) for the full release history.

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

### v0.5.0

**Breaking changes**

- The minimum Rust version is now 1.92, the first whose compiler proves the servers' futures `Send`.
- base-http, base-http1, base-http-server, base-http-client and base-http-content require base-scheduler 0.7; all but base-http-content also require base-buffer 0.2; base-http1, base-http-server and base-http-client require base-endpoint 0.5; and base-http-client requires base-pool 0.7. Types from these crates appear in their public interfaces, such as `Cancellation`, `ReadableStream`, base-pool's `Options` in base-http-client's `Options::pool`, and base-buffer's `SharedBytes`, `SharedBytesList` and `StreamBuffer`, which `body` re-exports, so callers must use the same versions, and a scheduler backend for base-scheduler 0.7, such as base-scheduler-native 0.7. base-buffer is a new public dependency; base-buffer 0.2 requires base-scheduler 0.7 and implements its buffer traits, so the two must match. The renames callers are most likely to hit are these: base-scheduler-native's `NativeOptions::workers` and `NativeExecutorOptions::workers` are now `worker_count`; its `NativeOptions::threads`, for the blocking pool, is now `blocking_operation_thread_count`, and `NativeOptions::capacity` is replaced by `blocking_operation_queue_length_limit`, which is the old capacity less the thread count, to admit the same number of operations; `SocketRecvFlags` and `SocketRecvResult` are now `SocketReceiveFlags` and `SocketReceiveResult`; and base-pool's `Options` fields `max_resources`, `max_constructing` and `max_waiters` are now `resource_count_limit`, `construction_count_limit` and `waiter_count_limit`.
- Bodies are read into a caller's `body::BodyBuffer`, which replaces `BodyFrame`: `ReadableBody::read(&mut self, &mut BodyBuffer, limit, &Cancellation)` returns a `body::Read { size, end: Option<End> }`, whose `body::End` carries any trailers, and the new provided `try_read(&mut BodyBuffer, limit)` returns `Result<Option<Read>, Self::Error>`, reporting only what the body already holds in memory, without I/O. The `Data` associated type, `is_ready`, `BodyFrame` and `BodyError::InvalidFrame` are removed, and callers that asked `is_ready` whether a read would wait call `try_read` instead, and `Request::read` and `Response::read` take the same buffer and limit. A read only appends to the buffer, adds at least one byte unless the limit is 0 or the body has ended, and reports the end with its last data when it knows it, or else with a later read that adds nothing; implementations add data with `give`, `extend` or `spare_up_to` and `filled`, consumers take it with `data`, `segments`, `advance` or `take_front` and `clear` the buffer between bodies, and an `End` is built with `End::new()`, `with_trailers` or `from_trailers`.
- `WritableBody::write_frame` is replaced by `write(&mut BodyBuffer, Option<End>, &Cancellation)`, which accepts all of the buffer's data and finishes the body when given an end, so the last data and the end travel in one write; the `Data` associated type is removed, and the provided `write(data)` becomes `write_all(&[u8])`, which writes a copy. `BodyWriter` changes the same way. A dropped write drops its end, so a caller that may retry keeps a clone of an `End` that carries trailers.
- `BufferedBody`, `BodyReader` and `BodyWriter` are no longer generic over their data: they hold `body::SharedBytes`, which is built without a copy from a `Vec<u8>`, `Box<[u8]>`, `String`, static slice or string, or `Arc` of bytes. `BufferedBody::new` takes chunks that convert into `SharedBytes`, `chunks` and `read_chunk` return them, `From` is implemented only for `SharedBytes`, `Vec<u8>`, `String` and static slices and strings rather than for any chunk type, so wrap other chunks with `BufferedBody::new([chunk])` or `SharedBytes::from` and copy borrowed data, and `write` returns `Result<(), BodyError>`, refusing with `Closed` once a read has reported the end or the body was closed, until `rewind` or `clear`. The channel queues data larger than its size limit in views of the same bytes rather than failing, so `ChunkTooLarge` now applies only to trailers.
- `Handler` moves to `base-http` as `Handler<'scope, C: HandlerContext>`, called as `call(request, &mut context, &cancellation)` in place of v0.4.0's `interim: &mut InterimResponses<I>` argument, which is now `context.interim()`, with the new `call_send` beside it; `base-http-server` re-exports both. Servers pass a `ServerContext`, which carries the connection's `Peer` and an `InterimSender`, and clients a `ClientContext`. Write implementations as `impl<'h> Handler<'h, ServerContext>`, or generic over the context, with `type Body<B: ReadableBody + 'h>`, and bounds as `for<'h> Handler<'h, ServerContext>`. Request bodies can outlive the handler. The server's entry points require a `Sync` scheduler implementing `SocketPeerAddress` and `SocketLocalAddress`, which every Base backend provides, with `Send` sockets, which `Server::run` also requires to be `Sync`.
- `serve` and `serve_tls` are replaced by `Server`. Write `Server::new(&handler, Endpoint::new(listener), &options).run(&scheduler, &cancellation)`, or bind with `Endpoint::bind(&scheduler, address).await?`, and for TLS add `.with_tls(config)` to the endpoint in place of `serve_tls`'s configuration argument. `base_http_server::Error` gains `Spawn` and `Panicked`, so exhaustive matches on it need the two arms, and `Statistics` gains `forced_connections`, so struct literals must set it or use `..Default::default()`.
- `Client::new`, `serve_connection` and `serve_tls_connection` require their scheduler to implement `base_scheduler::Clock`, which enforces a stop's deadline and the close time. Every scheduler in the workspace implements it, so only code generic over the scheduler needs the extra bound.
- base-http-server's and base-http-client's `Options` gain `close_time`, 2 seconds by default, so struct literals must set it or use `..Default::default()`. It bounds every clean close: the server ends its output, with `close_notify` over TLS, then lingers within the same time, reading and discarding input until the client closes, so a closing connection keeps its place in `connection_count_limit` and a graceful stop without a deadline can take up to that long; the client ends its output within it. When it passes, output the socket has not accepted is discarded, and zero is a hard close, which over TLS in practice sends no `close_notify`.
- The client's `Driver::run` now takes a base-scheduler `Parent`, where connections run, as its first argument: write `driver.run(&scheduler, &lifetime)` for the existing behaviour, or pass a scope to run each connection as its own task.
- `Client::call` streams on the direct path and returns a `StreamingResponseBody`, which cannot outlive the client's scope, and progresses only while it is polled. `call_with_interim`, `ResponseBody` and `Options::response_buffer_bytes` and `response_buffer_frames` are removed; to observe interim responses, call the client through `Handler`, as `Handler::call(&client, request, &mut ClientContext::new(observer), &cancellation)`, since the inherent `call` takes no context.
- In base-http-client, `WritableRequest::write` and `RequestBodyWriter::write` take `(&mut BodyBuffer, Option<End>, &Cancellation)` instead of data that converts into `Vec<u8>`, `write_frame` is removed from both, and `write_all(&[u8])` writes a copy; to send a `Vec<u8>` without copying, write `BodyBuffer::from(vec)`. A request body that misreports what a read added, or stalls, fails the call with a body error.
- `base-http-protocol` only selects engines: `HttpProtocol` no longer constructs codecs, `HttpProtocols` gains the public fields `enabled` and `plaintext`, a `Plaintext` policy, so struct literals must set them or use `..Default::default()`, and is no longer `Copy`, `HttpProtocols::plaintext` returns a `Result`, and `NegotiationError` gains `Disabled` for an engine that is not enabled. The server's `Error::Protocol` and `Error::Response` and the client's `Error::Protocol` carry the new `ProtocolError` instead of `base_http1::Error`, and `serve_connection` takes the server's `Options` instead of base-http1's. The client's pool entry `Connection` is no longer public.
- In base-http1, `RequestWriter::write_frame` is replaced by `write(&mut BodyBuffer, Option<End>, &Cancellation)`, and after a `flush` that failed, or a write that failed or was dropped, the request output stays incomplete, so later flushes fail with `Error::Invalid` and the new `finish` refuses it. HTTP/1's writers fail with `Error::Invalid` a body that misreports what a read added, adds nothing without ending, or adds data while reporting nothing ready. `Error` gains `Closed`, which a lent request body's reads return once its connection has taken the input back, so exhaustive matches need the arm.
- HTTP/1's request and response writers call `WritableStream::write_vectored`. A transport implementing `WritableStream` directly gets the provided default, which writes one slice at a time, but a `SocketStreamWriter` whose `write_vectored` reports `Unsupported` now fails HTTP/1 writes, so such a transport must implement it.
- base-http1's `Options` fields are renamed: `max_head_bytes` is now `head_size_limit`, `max_fields` is now `field_count_limit`, and `max_chunk_line_bytes` is now `chunk_line_length_limit`. `field_count_limit` defaults to 1,024 fields per section instead of 100, counting every field, so a request head, response head or trailer section of 101 to 1,024 fields, which was refused with `Limit("field count")` or `Limit("trailer count")`, is now accepted, including through base-http-server and base-http-client; set it to 100 to keep the old limit. The other defaults are unchanged.
- base-http-server's `Options::max_connections` is renamed to `connection_count_limit`, and base-http-client's `Options::max_requests` to `request_count_limit`, with the same meanings and defaults of 256 and 1,024.

**Changes**

- Curate 0.5's breaking changes in one list that describes the release as it ships against 0.4. ([#133](https://github.com/base-rs/base-http/pull/133))
- Drop base-http-content's base-buffer dependency, which nothing in the crate uses. ([#132](https://github.com/base-rs/base-http/pull/132))
- Correct the published crates' descriptions and readmes for 0.5, and add keywords and categories to the crates that lacked them. ([#131](https://github.com/base-rs/base-http/pull/131))
- Build the WebSocket decoder on an append-only base-buffer input that sessions read into, checking text as it arrives, decoding every whole message of a read in one call, and keeping messages with into_owned, shared where they arrived. ([#130](https://github.com/base-rs/base-http/pull/130))
- Move to base-scheduler 0.7, base-pool 0.7, base-endpoint 0.5 and base-buffer 0.2, and check numeric bound names in CI. ([#129](https://github.com/base-rs/base-http/pull/129))
- Update the task tooling to base-project 0.1.17 and bake-releases 0.3.13. ([#128](https://github.com/base-rs/base-http/pull/128))
- Rename numeric limits to the Base naming convention, the measured quantity followed by `_limit`. ([#127](https://github.com/base-rs/base-http/pull/127))
- Read and write bodies through a body buffer of given and own data, with a limit for each read and the end beside the data. ([#126](https://github.com/base-rs/base-http/pull/126))
- Make three flaky tests wait for the events they check, rather than for thread order or a fixed pause, so that they pass on a loaded host. ([#125](https://github.com/base-rs/base-http/pull/125))
- Update bake to 0.30 and bake-cargo to 0.14. ([#124](https://github.com/base-rs/base-http/pull/124))
- Update the lockfiles away from the yanked serde 1.0.229 and pin-project-lite 0.2.17 releases, and refresh the stale benchmark and fuzz lockfiles so that they build with --locked. ([#123](https://github.com/base-rs/base-http/pull/123))
- Bound the client tests' scheduler runs with base-scheduler's Clock::timeout_local rather than watchdog threads, so that a stalled test fails with a clear message. ([#122](https://github.com/base-rs/base-http/pull/122))
- Raise base-http1's default field limit from 100 to 1,024 fields per section, so that ordinary messages with many fields are no longer refused. ([#121](https://github.com/base-rs/base-http/pull/121))
- Add `base-http-hpack`, a native HPACK encoder and decoder for HTTP/2 ported from `protocol-hpack`, with independent encoder and decoder state, raw byte fields, never-indexed fields that survive forwarding, reusable output buffers, and bounded, streaming decoding with typed errors. ([#95](https://github.com/base-rs/base-http/pull/95))
- End every server and client close within a close time, so that a peer that stops reading cannot hold a TLS connection, and make a zero close time a hard close. ([#120](https://github.com/base-rs/base-http/pull/120))
- Read and write the client's bodies through frames, sending HTTP/1 framing and data in one vectored write. ([#118](https://github.com/base-rs/base-http/pull/118))
- Count the shutdown test's listener probes among the connections it may serve. ([#117](https://github.com/base-rs/base-http/pull/117))
- Remove ReadableBody::is_ready, which writers no longer consult. ([#116](https://github.com/base-rs/base-http/pull/116))
- Make HTTP/1's writer read bodies into its batch frame. ([#115](https://github.com/base-rs/base-http/pull/115))
- Update the task tooling to bake 0.25, bake-cargo 0.13.1, and base-project 0.1.16. ([#114](https://github.com/base-rs/base-http/pull/114))
- Read and write bodies through frames the caller owns. ([#113](https://github.com/base-rs/base-http/pull/113))
- Run tasks with bake::main(), which reports errors through base-console. ([#112](https://github.com/base-rs/base-http/pull/112))
- Fuzz and benchmark the WebSocket codec, and speed up its message reads and unmasking. ([#108](https://github.com/base-rs/base-http/pull/108))
- Update to bake-benchmark 0.3.1. ([#110](https://github.com/base-rs/base-http/pull/110))
- Add a sans-IO WebSocket frame codec as the first part of base-http-websocket. ([#107](https://github.com/base-rs/base-http/pull/107))
- Clients can now stop gracefully, letting calls in progress finish until a deadline. ([#106](https://github.com/base-rs/base-http/pull/106))
- Linger before closing a connection, so that input the server never read cannot reset it and cut off the last response. ([#105](https://github.com/base-rs/base-http/pull/105))
- Stop servers gracefully, finishing exchanges in progress and closing idle connections until a stop's deadline forces the rest. ([#103](https://github.com/base-rs/base-http/pull/103))
- Parse HTTP/1 response heads in one pass, capturing their controls while the fields are read, which saves about 1,000 instructions per response. ([#98](https://github.com/base-rs/base-http/pull/98))
- Encode HTTP/1 request heads by appending bytes rather than formatting them, so each client request executes about 950 fewer instructions. ([#96](https://github.com/base-rs/base-http/pull/96))
- Watch each connection's cancellation, on `base-scheduler` 0.6.4, so that serving through `Server::run` costs about what passing `never` does. ([#94](https://github.com/base-rs/base-http/pull/94))
- Report a call waiting when the client driver's lifetime ends as cancelled, not closed, even when the driver's run returns first. ([#93](https://github.com/base-rs/base-http/pull/93))
- Depend on `base-scheduler` 0.6.3 and name where connections run by its `Parent`, the new name of `Placement`. ([#92](https://github.com/base-rs/base-http/pull/92))
- Restore M5's per-request server cost by not moving the interim writer for every request, lending input only to bodies that can be read, and handing out interim senders without locking. ([#90](https://github.com/base-rs/base-http/pull/90))
- Add `Server`, whose endpoint decides encryption, and run each connection as its own task when a server or client driver is given a scope. ([#89](https://github.com/base-rs/base-http/pull/89))
- Fix a race in the client test for shutting the driver down during connection establishment. ([#87](https://github.com/base-rs/base-http/pull/87))
- Generate release notes from pull request titles and `Breaking:` paragraphs. ([#85](https://github.com/base-rs/base-http/pull/85))
- Depend on `base-scheduler` 0.6, `base-pool` 0.6 and `base-endpoint` 0.4. ([#84](https://github.com/base-rs/base-http/pull/84))
- Select engines from an ordered list and dispatch selected client and server connections, as Async::HTTP's protocol connections. ([38c4f79](https://github.com/base-rs/base-http/commit/38c4f79160ea8ef4496f03fc9fe53b0ed60079c4))
- Run `Client::call` on the direct path and let the client implement the shared request interface. ([44aa080](https://github.com/base-rs/base-http/commit/44aa0801be06d3e1c52080491f8bfdeee765326e))
- Move `Handler` into `base-http` as the shared request interface, called with a server or client context. ([cb58054](https://github.com/base-rs/base-http/commit/cb5805479120431808727291a124695d95fb2584))
- Make server request bodies independent values that can outlive their handler, as `design/middleware.md` decides. ([9a48b13](https://github.com/base-rs/base-http/commit/9a48b135478256dfbbad4f85cfd4ddfbf08cf1e6))
- Require body data to implement `Chunk`, so any consumer can take a chunk as an owned buffer without copying vectors. ([4735ad5](https://github.com/base-rs/base-http/commit/4735ad5162ceb53fee1956f587936683154763f0))
- Update to bake-license 0.2.10. ([#68](https://github.com/base-rs/base-http/pull/68))

<!-- bake-readme:releases:end -->

## See Also

- [`base-http1`](https://docs.rs/base-http1) implements native HTTP/1 framing, [`base-http-protocol`](https://docs.rs/base-http-protocol) selects the protocol for a connection, [`base-http-client`](https://docs.rs/base-http-client) provides pooled client calls, [`base-http-server`](https://docs.rs/base-http-server) serves applications, [`base-http-content`](https://docs.rs/base-http-content) reads request content into declared forms and [`base-http-hpack`](https://docs.rs/base-http-hpack) implements HPACK field compression for the forthcoming HTTP/2 engine, checked by the HPACK conformance suite, [`base-http-hpack-conformance`](https://docs.rs/base-http-hpack-conformance).
- The [design documents](design/) record package boundaries, the roadmap and implementation evidence, and the [performance notes](performance.md) collect benchmark results and reproduction commands.
- [`base-scheduler`](https://docs.rs/base-scheduler) defines the runtime-independent scheduler and socket capabilities these crates use.
- [`base-pool`](https://docs.rs/base-pool) provides the connection pool behind the client.
- [`base-endpoint`](https://docs.rs/base-endpoint) binds and connects endpoints through scheduler capabilities, including TLS.

## Contributing

Please open an issue or pull request on [GitHub](https://github.com/base-rs/base-http).
