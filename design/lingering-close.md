# Lingering close

Proposed 2026-12-07. The user decided on 2026-12-07 to fix the reset that can truncate a response when a server closes with client input unread, for every server-initiated HTTP/1 close, as a following change to [graceful shutdown](graceful-shutdown.md), and to give streams a half-close for it, rather than handle each transport separately. The [open questions](#open-questions) are not yet decided.

## Requirement

When a server closes a connection whose client has sent input the server has not read, Linux resets the connection, and the reset discards whatever of the last response is still in the server's send buffer. Every server-initiated close can do this: a response with `Connection: close`, a rejected request, an error after a response, and since [graceful shutdown](graceful-shutdown.md) every stop, for clients that pipeline or send their next request early. RFC 9112 §9.6 describes the problem and the remedy, a lingering close: first end the output, so the peer receives the whole response and learns that nothing more follows, then read and discard input until the peer closes too, or a limit is reached, and only then close. Apache and nginx both do this.

A lingering close needs a half-close, ending one direction while the other keeps working. Base's streams cannot do that today:

- Over plain TCP, `WritableStream::close` retires the writer, but the peer sees the end of output only when the socket is closed, after which nothing can be read.
- Over TLS, `with_duplex` sends `close_notify` only after the application has returned, then cancels its receive lane at once and closes the socket.

Delaying the close without ending output would not do: a close-delimited response ends only when the server's output ends, so its client would wait until the timer.

### Interface

Each layer gains the half-close of the one below it:

- `base-scheduler`: `SocketStreamWriter::shutdown_write(&mut self) -> impl Future<Output = io::Result<()>>`, which waits for accepted output and then shuts down the socket's write direction, so the peer reads the end of the stream, while a reader of the same socket keeps working. Its default returns `Unsupported`, so backends outside this repository keep compiling; the readiness selector, io_uring and Tokio backends implement it.
- `base-endpoint`: `WritableStream::finish(&mut self, cancellation: &Cancellation) -> impl Future<Output = io::Result<()>>`, which delivers accepted output and tells the peer that no more follows, leaving the readable stream working. The plain stream forwards to `shutdown_write`. The TLS duplex's writer sends `close_notify` through its transmit lane, then shuts down the TCP write direction, while its receive lane keeps receiving. Its default returns `Unsupported`.
- `base-http-server`: every HTTP/1 connection the server closes lingers, as [below](#behaviour).

### Behaviour

When an HTTP/1 server connection ends and the server, not the client, is closing it:

1. It writes what remains and calls `finish`, so the client reads the whole response and then the end of the stream; over TLS, `close_notify` then the end of the stream.
2. It reads and discards input until the client ends its input, the linger time passes, or the linger byte limit is reached.
3. It closes both directions and the socket, as now.

A connection does not linger:

- when the client has already ended its input, which the reader has seen;
- after a protocol switch, a 101 or a CONNECT tunnel, whose protocol owns the connection's end;
- when its I/O signal is cancelled, as when a stop is forced, which closes at once as today;
- when `finish` is unsupported or fails, which closes at once as today.

`Server::run` keeps a lingering connection among its connections until it closes, so it still counts against `max_connections`, bounded by the linger time.

### Efficiency

Requests that keep the connection open are unaffected. Each server-initiated close adds a `finish`, a system call over plain TCP, and, when the client closes promptly as clients that read `Connection: close` do, one more read that returns the end of the stream.

## Rationale

### A half-close on streams rather than per transport

The policy belongs to HTTP, and the mechanism to the transport. With `finish` on the stream, the HTTP server lingers the same way over plain TCP and TLS, and over any stream a user provides, while each transport ends its output in its own way. Handling each transport separately would write the same policy twice, in base-http for plain sockets and in base-endpoint's TLS teardown, and give other streams nothing.

## Open questions

1. **Names.** Recommendation: `shutdown_write` in base-scheduler, after the operating system's operation and its existing `Shutdown::Write`, and `finish` in base-endpoint, as base-http's request writers already end their output with `finish`.
2. **Limits and their defaults.** nginx lingers up to 30 seconds in all and 5 seconds between reads; Apache up to 2 seconds per read and 30 in all. Recommendation: a linger time of 2 seconds and a byte limit of 64 KiB, as `Options::linger_time` and `Options::linger_limit`, with zero time disabling lingering.
3. **The client.** A client closing an HTTP/1 connection has normally read the whole response, so it has nothing to lose. Recommendation: no lingering on the client side.
4. **Releases.** Recommendation: `base-scheduler` 0.6.6 and `base-endpoint` 0.4.2, both additive, then the server change in base-http's unreleased 0.5.0.

## Scope

- `base-scheduler`: `SocketStreamWriter::shutdown_write` and its readiness selector, io_uring and Tokio implementations.
- `base-endpoint`: `WritableStream::finish`, forwarded for plain streams and implemented by the TLS duplex.
- `base-http-server`: lingering on every server-initiated HTTP/1 close, and its options.

## Validation

- Each backend: after `shutdown_write`, the peer reads the end of the stream, and the socket's reader still reads what the peer sends.
- TLS: after `finish`, the peer reads `close_notify` and the end of the stream, and the duplex still delivers what the peer sends.
- The server: the reviewer's reproduction, an 8 MiB response with the client's next request already sent and a stop, delivers the whole response and then the end of the stream, without a reset; the same with `Connection: close` and without a stop; a close-delimited response ends at once; lingering ends at the client's close, at the linger time, at the byte limit, and at once when forced.
- The hello benchmark, persistent connections unchanged, and the client benchmark's fresh connections, against the release before the change.
