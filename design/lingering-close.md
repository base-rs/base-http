# Lingering close

Accepted 2026-12-07, implemented in `base-scheduler` 0.6.6, `base-endpoint` 0.4.2 and base-http's unreleased 0.5.0. The user decided on 2026-12-07 to fix the reset that can truncate a response when a server closes with client input unread, for every server-initiated HTTP/1 close, as a following change to [graceful shutdown](graceful-shutdown.md), and to give streams a half-close for it, rather than handle each transport separately, then [decided its four questions](#decisions). On 2026-12-13 the user decided that the close time bounds every close, the server's and the client's, renaming the option `close_time`, [decisions 5 to 7](#decisions), which need `base-endpoint` 0.4.4.

## Requirement

When a server closes a connection whose client has sent input the server has not read, Linux resets the connection, and the reset discards whatever of the last response is still in the server's send buffer. Every server-initiated close can do this: a response with `Connection: close`, a rejected request, an error after a response, and since [graceful shutdown](graceful-shutdown.md) every stop, for clients that pipeline or send their next request early. RFC 9112 §9.6 describes the problem and the remedy, a lingering close: first end the output, so the peer receives the whole response and learns that nothing more follows, then read and discard input until the peer closes too, or a limit is reached, and only then close. Apache and nginx both do this.

A lingering close needs a half-close, ending one direction while the other keeps working. Base's streams cannot do that today:

- Over plain TCP, `WritableStream::close` retires the writer, but the peer sees the end of output only when the socket is closed, after which nothing can be read.
- Over TLS, `with_duplex` sends `close_notify` only after the application has returned, then cancels its receive lane at once and closes the socket.

Delaying the close without ending output would not do: a close-delimited response ends only when the server's output ends, so its client would wait until the timer.

### Interface

Each layer gains the half-close of the one below it:

- `base-scheduler`: `SocketStreamWriter::shutdown_write(&mut self, cancellation: &Cancellation) -> impl Future<Output = OperationResult<()>>`, which waits for accepted output, as `flush` does, and then shuts down the socket's write direction, so the peer reads the end of the stream, while a reader of the same socket keeps working. Cancellation governs only the wait, since output still draining to a peer that does not read can wait indefinitely. Its default returns `Unsupported`, so backends outside this repository keep compiling; the readiness selector, io_uring and Tokio backends implement it.
- `base-endpoint`: `WritableStream::finish(&mut self, cancellation: &Cancellation) -> impl Future<Output = OperationResult<()>>`, which delivers accepted output and tells the peer that no more follows, leaving the readable stream working. The plain stream forwards to `shutdown_write`. The TLS duplex's writer sends `close_notify` through its transmit lane, then shuts down the TCP write direction, while its receive lane keeps receiving. Its default returns `Unsupported`.
- `base-http-server`: every HTTP/1 connection the server closes lingers, as [below](#behaviour).

### Behaviour

When an HTTP/1 server connection ends and the server, not the client, is closing it:

1. It writes what remains and calls `finish`, so the client reads the whole response and then the end of the stream; over TLS, `close_notify` then the end of the stream.
2. It reads and discards input until the client ends its input or the close time passes. The close time bounds the first step too, on every transport, since a client that stops reading can hold delivery of the response and, over TLS, of `close_notify`. When it passes, the connection closes and output the socket has not accepted is discarded: over TLS, the duplex's teardown no longer waits for a `close_notify` that `finish` queued, as [base-endpoint's TLS close bound](https://github.com/base-rs/base-endpoint/blob/main/design/tls-close-bound.md) describes.
3. It closes both directions and the socket, as now.

A close is clean unless its last message was cut short or its I/O signal is cancelled. A connection whose close is not clean neither ends its output nor lingers:

- when its last message was cut short, as when a response body failed or a handler failed after the head was written: over TLS, ending the output with `close_notify` would let the client take a close-delimited body as complete, so such a connection closes without it. Over plain TCP, closing still sends a FIN when no input is unread, as it did before lingering, so a close-delimited body cut short looks complete there; an abortive close would fix that and is not part of this change;

- when its I/O signal is cancelled, as when a stop is forced, which closes at once as today.

A clean close does not linger, but still ends its output with `finish` within the close time, as the first step does, then closes without reading input:

- when the client has already ended its input, which the reader has seen;

- after a protocol switch, a 101 or a CONNECT tunnel, whose protocol owns the connection's input;

- when the close time is zero, which makes the close a hard close: `finish` gets one attempt, then the rest of the output is discarded. Over TLS that sends no `close_notify` in practice: the attempt queues it, and the duplex's teardown cancels its lanes before the transmit lane runs. Over plain TCP the FIN still goes out.

When `finish` is unsupported or fails, the connection closes at once as today.

`Server::run` keeps a lingering connection among its connections until it closes, so it still counts against `connection_count_limit`, bounded by the close time. A stop lets connections linger too, so a stop without a deadline can take up to the close time for a client that does not close. A lingering connection whose stop is forced is counted neither as forced nor as failed, since its exchanges finished.

`serve_connection` and `serve_tls_connection` now require their scheduler to implement `Clock`, for the close time, as `Server::run` already did. Every scheduler implements it; the bound is a breaking change for 0.5.0, which is unreleased.

### Efficiency

Requests that keep the connection open are unaffected but for bookkeeping. Each server-initiated close adds a `finish`, a system call over plain TCP, a timer for the close time, and, when the client closes promptly as clients that read `Connection: close` do, one more read that returns the end of the stream.

On hana, the hello benchmark's `base-native` server at 64 connections, with `instructions.sh` against `main` at `0eb07eb`, measured at `6ad323e`, before review replaced the byte limit and the sleep with a timeout around the whole linger, which adds a clock read per close:

- With every request sending `Connection: close`, 8 interleaved rounds: about 5,560 more user instructions per request (+29%), higher in every round, while CPU per request fell 2.1% and throughput rose 47%, both in every round. wrk reported no socket errors from either build, and the cause of the throughput change was not established, so it is not claimed.
- With persistent connections, 12 interleaved rounds with Hyper's server, unchanged, as a control: about 33 more user instructions per request (+0.53%), higher in every round, while cycles, CPU and throughput moved within noise and the control's instructions did not move. A build of `main` with only the dependency updates accounts for about 2 of them; the rest, about 0.4%, comes from the per-response bookkeeping and the code generation around it.

## Rationale

### A half-close on streams rather than per transport

The policy belongs to HTTP, and the mechanism to the transport. With `finish` on the stream, the HTTP server lingers the same way over plain TCP and TLS, and over any stream a user provides, while each transport ends its output in its own way. Handling each transport separately would write the same policy twice, in base-http for plain sockets and in base-endpoint's TLS teardown, and give other streams nothing.

## Decisions

The user decided the first four questions as recommended on 2026-12-07, and the rest on 2026-12-13.

1. **Names: `shutdown_write` in base-scheduler and `finish` in base-endpoint.** `shutdown_write` follows the operating system's operation and base-scheduler's `Shutdown::Write`; `finish` follows base-http's request writers, which end their output with `finish`, and covers TLS, where it sends `close_notify` as well. `close_write` at both layers, Ruby's name, was considered: Base's readers and writers are separate objects, so a writer would have both `close` and `close_write`, which sound alike but differ in whether the peer is told and the socket's reader keeps working. Redefining writers' `close` to end output was also considered, and not chosen, since it would change an existing operation every transport and caller relies on.
2. **Limit: 2 seconds, by time only,** as `Options::linger_time`, since renamed `close_time` (decision 6), with zero disabling lingering and a time too large for the scheduler's clock lingering until the client closes. A client that reads `Connection: close` or the end of the stream closes within a round trip, so the limit bounds only clients that do not, without holding a connection slot as long as nginx's 30 seconds would. Forcing a stop ends lingering at once. First decided as 2 seconds and 64 KiB, with `Options::linger_limit`; review found that a client still uploading a body the handler did not read, the main case RFC 9112 §9.6 describes, fills 64 KiB at once, so the server closed with input unread and the reset returned: a client received 6.98 of 8.39 MiB. The user then chose time as the only bound on 2026-12-07, as Apache and nginx bound lingering; discarding costs CPU but no memory, since input is discarded as it is read.
3. **No lingering on the client side.** A client closing a connection has normally sent its request and read its response, so a reset loses nothing it needs, and immediate closes keep its pool from holding connections that are ending.
4. **Releases in order:** `base-scheduler` 0.6.6, then `base-endpoint` 0.4.2, each additive, then the server change in base-http's unreleased 0.5.0, where the new `Options` field is breaking for code that builds `Options` with a struct literal.
5. **The close time is how much grace a close gets,** decided by the user on 2026-12-13 with [base-endpoint's TLS close bound](https://github.com/base-rs/base-endpoint/blob/main/design/tls-close-bound.md). `close_notify` is a courtesy, not a requirement: closing the TCP connection ends it anyway. Every close the server makes, on any transport, ends its output within the close time, including the closes that do not linger, and zero means a hard close: `finish` gets one attempt, then the rest of the output is discarded, so over TLS, in practice, no `close_notify` is sent, while over plain TCP the FIN still goes out. The sockets still close with a normal FIN, so the kernel delivers what it has accepted. base-http's client follows the same rule when it closes connections. It needs `base-endpoint` 0.4.4, whose duplex teardown no longer waits for a `close_notify` that `finish` queued and the application abandoned; before it, a TLS client that stopped reading held its connection, and its place in `connection_count_limit`, until the stop was forced.
6. **Name: `close_time`,** for the server's option, formerly `linger_time`, and the client's, decided by the user on 2026-12-13. It is a `Duration` budget for the whole close, as nginx's `lingering_time` and `keepalive_time` are total budgets; `_timeout` was not chosen, since it suggests an error on expiry or an idle wait between operations. The server lingers, reading and discarding input, within its close time; "lingering" remains the name of that behaviour. The option is unreleased since 0.4.0, so the rename is not a breaking change.
7. **The client's `close_time` defaults to 2 seconds,** as the server's does, decided by the user on 2026-12-13. Zero is a hard close there too. The client still does not linger (decision 3): it ends its output within its close time, then closes, as [client connection](client-connection.md#closing) describes.

## Scope

- `base-scheduler`: `SocketStreamWriter::shutdown_write` and its readiness selector, io_uring and Tokio implementations.
- `base-endpoint`: `WritableStream::finish`, forwarded for plain streams and implemented by the TLS duplex.
- `base-http-server`: lingering on every server-initiated HTTP/1 close, and its options.

## Validation

- Each backend: after `shutdown_write`, the peer reads the end of the stream, and the socket's reader still reads what the peer sends.
- TLS: after `finish`, the peer reads `close_notify` and the end of the stream, and the duplex still delivers what the peer sends.
- The server: the reviewer's reproduction, an 8 MiB response with the client's next request already sent and a stop, delivers the whole response and then the end of the stream, without a reset; the same with `Connection: close` and without a stop; a close-delimited response ends at once; lingering ends at the client's close, at the close time, and at once when forced; an upload the handler did not read is discarded so its response arrives whole; a rejected request, and a refused response to a request with a body, linger; a response cut short and a switched connection do not; a lingering connection whose stop is forced is not counted as forced.
- The close's bound, over TLS with a client that reads an 8 MiB response and then stops reading, as a socket that stops accepting output simulates, since a client that never reads holds the response's own write, which nothing bounds: the connection closes within about the close time with `Connection: close`, at once with a zero close time, and within about the close time when the client has shut down its write direction; a client that reads still receives the whole response and `close_notify` when the connection does not linger; over plain TCP, the bounded `finish` of a close that does not linger changes nothing for a client that reads.
- The hello benchmark, persistent connections unchanged, and the client benchmark's fresh connections, against the release before the change.
