// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Application handlers and supervised HTTP/1 and, with the `http2` feature,
//! HTTP/2 connections over Base scheduler capabilities. All connection
//! futures are owned and joined by the server.
#![doc = include_str!("../readme.md")]
#![forbid(unsafe_code)]

use base_endpoint::{
    stream::ReadableStream,
    tls::{TlsAccept, TlsAlpn, TlsDuplex},
};
use base_http::Scheme;
use base_http_protocol::ProtocolError;

mod connection;
#[cfg(feature = "http2")]
mod exchanges;
#[cfg(feature = "http2")]
mod http2;
use base_scheduler::{
    Cancellation, Clock, OperationError, Parent, SocketAccept, SocketBind, SocketClose,
    SocketListen, SocketLocalAddress, SocketOpen, SocketOperation, SocketPeerAddress,
    SocketSetOption, SocketStreamReading, SocketStreamWriting, SocketType, SpawnError, TaskError,
    TcpNoDelay,
};
use connection::{Progress, ServerConnection, Signals};
use futures_util::{
    future::{Either, select},
    stream::{FuturesUnordered, StreamExt},
};
use pin_project_lite::pin_project;
use std::{
    fmt,
    future::{Future, poll_fn},
    io,
    net::SocketAddr,
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

/// The shared request interface, implemented by server applications for
/// [`ServerContext`], which carries the connection's [`Peer`].
pub use base_http::{Handler, HandlerContext, Peer, ServerContext, call_send};

/// The HTTP engines this server is built with, which its [`Options::protocols`]
/// select among: HTTP/1 always, and HTTP/2 with the `http2` feature.
pub const ENGINES: &[base_http_protocol::HttpProtocol] = &[
    base_http_protocol::HttpProtocol::Http1,
    #[cfg(feature = "http2")]
    base_http_protocol::HttpProtocol::Http2,
];

#[derive(Clone, Debug)]
pub struct Options {
    pub http1: base_http1::Options,
    /// HTTP/2's limits and settings, for connections that select it.
    #[cfg(feature = "http2")]
    pub http2: base_http2::Options,
    /// HTTP engine selection, shared by plain and encrypted establishment.
    pub protocols: base_http_protocol::HttpProtocols,
    /// How many connections the server holds at once, 4,096 by default; zero
    /// is refused when serving starts. A connection counts from its acceptance until it has
    /// closed, including its close time.
    ///
    /// At the limit the server stops accepting, and new connections wait in
    /// the kernel's listen backlog, whose length [`Endpoint::bind`] requests as
    /// [`BACKLOG`] and the system may cap, as Linux's `net.core.somaxconn`
    /// does. To a client in the backlog, its TCP connection is established and
    /// it may have sent its request, but nothing answers until a connection
    /// closes, so the wait shows as response latency and may reach the client's timeout.
    /// Once the backlog is full, Linux by default drops further connection
    /// attempts, which clients retry at growing intervals, and other systems
    /// may refuse them. Linux also drops the last handshake packet of a client
    /// the backlog has no room for, so such a client may consider itself
    /// connected, and send its request, before the server can accept it.
    ///
    /// Reaching the limit begins a stall, counted once in
    /// [`Statistics::connection_limit_stalls`] and reported, with the `tracing`
    /// feature, by one warning. The stall lasts until the server's connections
    /// fall to seven eighths of the limit, rounded down, and then ends with a
    /// debug event, so a server hovering at its limit warns once rather than
    /// for each connection. Below a limit of nine, that is one under the limit.
    /// A server that stays above seven eighths stays in the one stall, however
    /// often it returns to the limit, and reports nothing more until it falls.
    ///
    /// Each connection also holds a file descriptor, and a process's
    /// descriptor limit, often 1,024 by default on Linux, can stop acceptance
    /// first: accepting fails with `EMFILE`, and the server backs off as
    /// [`Server::run`] describes, leaving new connections in the backlog in
    /// the same way. Raise the process's limit to serve more connections.
    ///
    /// A connection may also hold a timer of the scheduler's while it has a
    /// deadline, such as an HTTP/2 connection's preface and SETTINGS
    /// timeouts, so the timer capacity of the worker it registers on should
    /// cover the connections there: base-scheduler-native's is 1,024 timers a
    /// worker by default, set by `NativeOptions::timer_capacity`, and
    /// connections polled within [`Server::run`]'s future register on the
    /// worker polling it when that is a worker, and round-robin across the
    /// workers when it is another thread, as under `block_on`. A connection
    /// that cannot arm a timer is closed rather than going on without its
    /// deadline, once it is HTTP/2 with `INTERNAL_ERROR`, and while the
    /// server waits for its first bytes with the clock's error; an accept
    /// failure that backs off meanwhile retries without its wait, as
    /// [`Server::run`] describes.
    pub connection_count_limit: usize,
    /// Disable Nagle's algorithm on each accepted connection, so small writes
    /// such as streamed frames are not held back waiting for acknowledgement.
    /// This is a best-effort latency hint: a socket that rejects it is still
    /// served.
    pub tcp_nodelay: bool,
    /// How long closing a connection may take, on any transport. The server
    /// ends its output, including the rest of the last response and, over
    /// TLS, `close_notify`, so the client reads the end of the stream, then
    /// lingers within the same time: it reads and discards input until the
    /// client closes too, so that unread input, such as a request body the
    /// handler did not read, cannot make the transport reset the connection
    /// and discard the end of the last response, as RFC 9112 §9.6 describes.
    /// Time is the only bound, so an upload of any size is discarded until it
    /// ends or the time passes. A close that does not linger, because the
    /// client has already ended its input or a switched protocol owns it,
    /// still ends its output within this time.
    ///
    /// When it passes, the connection closes and output the socket has not
    /// accepted is discarded, so a client that has stopped reading cannot hold
    /// the connection; `close_notify` is a courtesy, not a requirement.
    ///
    /// A closing connection still holds its place in `connection_count_limit`,
    /// and a graceful stop lets connections linger too, so a stop without a
    /// deadline can take up to this long for a client that does not close.
    /// Forcing a stop ends a close at once. Zero is a hard close: ending the
    /// output gets one attempt, then the rest is discarded and the connection
    /// closes without lingering. Over TLS that sends no `close_notify` in
    /// practice, since the attempt queues it and the close discards it before
    /// the transport can send it; over plain TCP the FIN still goes out. A
    /// time too large for the scheduler's clock lingers until the client
    /// closes.
    pub close_time: Duration,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            http1: base_http1::Options::default(),
            #[cfg(feature = "http2")]
            http2: base_http2::Options::default(),
            protocols: base_http_protocol::HttpProtocols::default(),
            connection_count_limit: 4096,
            tcp_nodelay: true,
            close_time: Duration::from_secs(2),
        }
    }
}

/// A server failure. Protocol and negotiation errors are transparent; other wrapping variants describe this layer and report their cause as the source, so a cause chain never repeats a message.
#[derive(Debug)]
pub enum Error {
    /// The connection's engine failed, such as on a malformed request.
    Protocol(ProtocolError),
    Handler(Box<dyn std::error::Error + Send + Sync>),
    /// A handler returned a final response which the protocol writer refused before writing any of it, such as an informational status or conflicting framing.
    Response(ProtocolError),
    Io(std::io::Error),
    Cancelled,
    Negotiation(base_http_protocol::NegotiationError),
    /// A connection could not be spawned into its scope, as when the scheduler is closed.
    Spawn(SpawnError),
    /// A spawned connection panicked; it is counted as a failed connection.
    Panicked,
    /// The TLS acceptor refused the ALPN identifiers of [`Options::protocols`]' enabled protocols, so the server did not start; the source is the acceptor's reason.
    Alpn(std::io::Error),
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(e) => e.fmt(f),
            Self::Handler(_) => f.write_str("request handler failed"),
            Self::Response(_) => f.write_str("request handler returned an invalid response"),
            Self::Io(_) => f.write_str("HTTP server I/O failed"),
            Self::Cancelled => f.write_str("HTTP server cancelled"),
            Self::Negotiation(error) => error.fmt(f),
            Self::Spawn(_) => f.write_str("HTTP connection could not be spawned"),
            Self::Panicked => f.write_str("HTTP connection panicked"),
            Self::Alpn(_) => {
                f.write_str("the TLS acceptor refused the enabled protocols' ALPN identifiers")
            }
        }
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Protocol(e) => e.source(),
            Self::Handler(e) => Some(e.as_ref()),
            Self::Response(e) => Some(e),
            Self::Io(e) => Some(e),
            Self::Cancelled => None,
            Self::Negotiation(error) => error.source(),
            Self::Spawn(error) => Some(error),
            Self::Panicked => None,
            Self::Alpn(error) => Some(error),
        }
    }
}
impl From<base_http1::Error> for Error {
    fn from(e: base_http1::Error) -> Self {
        ProtocolError::from(e).into()
    }
}
impl From<ProtocolError> for Error {
    fn from(error: ProtocolError) -> Self {
        match error {
            ProtocolError::Http1(base_http1::Error::Cancelled) => Self::Cancelled,
            error => Self::Protocol(error),
        }
    }
}
impl From<SpawnError> for Error {
    fn from(error: SpawnError) -> Self {
        Self::Spawn(error)
    }
}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<base_scheduler::OperationError> for Error {
    fn from(error: base_scheduler::OperationError) -> Self {
        base_http1::Error::from(error).into()
    }
}

// A connection's I/O signal: `never` for a connection that can never be
// stopped, which keeps its waits on the path for `never`.
fn deferred(cancellation: &Cancellation) -> Cancellation {
    if cancellation.is_never() {
        Cancellation::never()
    } else {
        cancellation.deferred_child()
    }
}

pub(crate) async fn cancellable<F: Future>(
    future: F,
    cancellation: &Cancellation,
) -> Result<F::Output, Error> {
    cancellation.check().map_err(|_| Error::Cancelled)?;
    if cancellation.is_never() {
        return Ok(future.await);
    }
    let mut future = pin!(future);
    let mut cancelled = pin!(cancellation.cancelled());
    poll_fn(|cx| {
        if cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(Error::Cancelled));
        }
        future.as_mut().poll(cx).map(Ok)
    })
    .await
}

/// Own one accepted socket through request admission, handler execution, output,
/// uncancellable lane retirement, and finally exclusive socket closure. The
/// engine is `options.protocols`'s plaintext selection. Await completion after
/// cooperative cancellation; dropping this future is not a join.
///
/// A graceful stop of `cancellation`, requested with
/// [`Cancellation::cancel_by`], ends the wait for another request at once,
/// while an exchange in progress, including a request already sent, finishes
/// with `Connection: close` until the stop is forced. The caller owns the
/// signal, so it forces the stop at its deadline, with
/// [`Cancellation::enforce_deadline`] or [`Cancellation::cancel`]. Each call
/// makes its own deferred signal for the exchange; [`Server::run`] shares one
/// between its connections.
pub fn serve_connection<'scope, S, H>(
    scheduler: &'scope S,
    socket: S::Socket,
    handler: &H,
    options: &Options,
    cancellation: &Cancellation,
) -> impl Future<Output = Result<u64, Error>> + Send
where
    S: SocketStreamReading
        + SocketStreamWriting
        + SocketClose
        + SocketPeerAddress
        + SocketLocalAddress
        + Clock,
    S::Socket: 'static,
    H: Handler<'scope, ServerContext>,
    S: Sync,
    S::Socket: Send,
{
    // Stating `Send` on the returned type proves it here, for every request
    // body lifetime, rather than in each caller's future.
    serve_connection_inner(scheduler, socket, handler, options, cancellation)
}

async fn serve_connection_inner<'scope, S, H>(
    scheduler: &'scope S,
    socket: S::Socket,
    handler: &H,
    options: &Options,
    cancellation: &Cancellation,
) -> Result<u64, Error>
where
    S: SocketStreamReading
        + SocketStreamWriting
        + SocketClose
        + SocketPeerAddress
        + SocketLocalAddress
        + Clock,
    S::Socket: 'static,
    H: Handler<'scope, ServerContext>,
{
    let outcome = connection_outcome(
        scheduler,
        scheduler,
        socket,
        handler,
        options,
        cancellation,
        &deferred(cancellation),
    )
    .await;
    outcome.result.map(|()| outcome.requests)
}

struct Outcome {
    requests: u64,
    // Whether forcing a stop cut off an exchange in progress.
    forced: bool,
    result: Result<(), Error>,
}

impl Outcome {
    fn new(progress: Progress, io: &Cancellation, result: Result<(), Error>) -> Self {
        Self {
            requests: progress.requests,
            forced: progress.exchanging
                && io.is_cancelled()
                && matches!(result, Err(Error::Cancelled)),
            result,
        }
    }

    fn failed(result: Result<(), Error>) -> Self {
        Self {
            requests: 0,
            forced: false,
            result,
        }
    }
}

async fn connection_outcome<'scope, S, H, P>(
    scheduler: &'scope S,
    parent: P,
    socket: S::Socket,
    handler: &H,
    options: &Options,
    stop: &Cancellation,
    io: &Cancellation,
) -> Outcome
where
    S: SocketStreamReading
        + SocketStreamWriting
        + SocketClose
        + SocketPeerAddress
        + SocketLocalAddress
        + Clock,
    S::Socket: 'static,
    H: Handler<'scope, ServerContext>,
    P: Parent<'scope> + 'scope,
    P::Scheduler: Clock + Sync,
{
    // A stop ends the connection's wait for another request, while its I/O, a
    // deferred child of the stop, finishes the exchange in progress until the
    // stop is forced. Each is watched, so that its waits share one registration.
    let stop = &stop.watch();
    let io = &io.watch();
    let mut progress = Progress::default();
    // The outer owner closes the socket even when capability construction fails.
    let result = async {
        options.http1.validate()?;
        let protocol = options.protocols.plaintext(ENGINES)?;
        let mut reader = scheduler.socket_stream_reader(&socket)?;
        let writer = match scheduler.socket_stream_writer(&socket) {
            Ok(writer) => writer,
            Err(error) => {
                // Report the construction failure in preference to a retirement failure.
                let _ = ReadableStream::close(&mut reader).await;
                return Err(Error::Io(error));
            }
        };
        // Addresses a transport cannot report, such as a Unix socket's, are absent.
        let peer = Arc::new(Peer::new(
            scheduler.socket_peer_address(&socket).ok(),
            scheduler.socket_local_address(&socket).ok(),
        ));
        #[cfg(feature = "http2")]
        let connection =
            ServerConnection::plaintext(protocol, reader, writer, options, scheduler, io).await?;
        #[cfg(not(feature = "http2"))]
        let connection = ServerConnection::plaintext(protocol, reader, writer, options);
        connection
            .serve(
                handler,
                &peer,
                Signals { stop, io },
                &mut progress,
                &Scheme::HTTP,
                scheduler,
                parent,
            )
            .await
    }
    .await;
    let closed = scheduler.socket_close(socket).await;
    Outcome::new(progress, io, result.and_then(|()| Ok(closed?)))
}

#[derive(Default, Debug)]
pub struct Statistics {
    pub connections: u64,
    pub requests: u64,
    pub failed_connections: u64,
    /// Transient accept failures which the listener survived, such as a peer
    /// aborting before acceptance or descriptor exhaustion.
    pub accept_errors: u64,
    /// Times acceptance stalled because the server held
    /// [`Options::connection_count_limit`] connections. A stall is counted when
    /// the server reaches the limit and lasts, however often it returns there,
    /// until its connections fall to seven eighths of the limit or fewer,
    /// rounded down.
    pub connection_limit_stalls: u64,
    /// Times acceptance stalled because accepting failed for lack of
    /// descriptors, buffers or memory, such as `EMFILE`. A stall is counted at
    /// the first such failure and lasts, however many accepts fail, until one
    /// succeeds, so a server whose descriptors run out again after each
    /// acceptance counts a stall each time. Each failed attempt is also among
    /// [`accept_errors`](Self::accept_errors).
    pub resource_exhaustion_stalls: u64,
    /// Connections whose exchange in progress, from a complete request head
    /// until its response was written and its request body returned, was cut off when a
    /// stop was forced, at its deadline or by [`Cancellation::cancel`]. Idle
    /// connections are not counted, and these are not counted as failed. A count
    /// above zero suggests a grace period too short for the work in progress.
    pub forced_connections: u64,
}

/// How long acceptance pauses after a resource-exhaustion failure. The pending
/// peer stays queued in the backlog, while existing connections progress and
/// may release descriptors or memory meanwhile.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// Consecutive immediate retries before acceptance backs off anyway. A
/// failure which completes without suspending would otherwise spin within one
/// poll, starving connections and cancellation, if it persists rather than
/// belonging to one peer.
const ACCEPT_RETRY_COUNT_LIMIT: u32 = 16;

/// How a listener responds to a failed accept.
#[derive(Debug, PartialEq, Eq)]
enum AcceptFailure {
    /// The failure belongs to one pending peer or interrupted the call; the
    /// next accept can succeed immediately.
    Retry,
    /// The process or system lacks descriptors, buffers or memory; wait before
    /// accepting again so the loop does not spin.
    Backoff,
    /// The listener itself or the scheduler failed; stop serving.
    Fatal,
}

fn accept_failure(error: &io::Error) -> AcceptFailure {
    use io::ErrorKind::*;
    match error.kind() {
        ConnectionAborted | ConnectionReset | ConnectionRefused | Interrupted | WouldBlock
        | NetworkDown | NetworkUnreachable | HostUnreachable => return AcceptFailure::Retry,
        OutOfMemory => return AcceptFailure::Backoff,
        _ => {}
    }
    match error.raw_os_error() {
        Some(code) if os::RETRY.contains(&code) => AcceptFailure::Retry,
        Some(code) if os::BACKOFF.contains(&code) => AcceptFailure::Backoff,
        _ => AcceptFailure::Fatal,
    }
}

/// Error codes which `io::ErrorKind` leaves uncategorized.
#[cfg(unix)]
mod os {
    /// Linux reports pending network errors of the new connection from
    /// `accept`, and documents that they should be retried, and reports a
    /// firewall rejection of the pending peer as `EPERM`. `EACCES`, which
    /// shares its `io::ErrorKind`, is left fatal: a security module denying
    /// every accept would otherwise loop silently.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub const RETRY: &[i32] = &[
        libc::EPERM,
        libc::EPROTO,
        libc::ENOPROTOOPT,
        libc::EHOSTDOWN,
        libc::ENONET,
    ];
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    pub const RETRY: &[i32] = &[libc::EPROTO];

    pub const BACKOFF: &[i32] = &[libc::EMFILE, libc::ENFILE, libc::ENOBUFS];
}

/// Winsock codes which `io::ErrorKind` leaves uncategorized.
#[cfg(windows)]
mod os {
    /// `WSAEINTR`.
    pub const RETRY: &[i32] = &[10004];
    /// `WSAEMFILE` and `WSAENOBUFS`.
    pub const BACKOFF: &[i32] = &[10024, 10055];
}

#[cfg(not(any(unix, windows)))]
mod os {
    pub const RETRY: &[i32] = &[];
    pub const BACKOFF: &[i32] = &[];
}

// Let the scheduler run other work before this future goes on.
async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|context| {
        if std::mem::replace(&mut yielded, true) {
            std::task::Poll::Ready(())
        } else {
            context.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await;
}

/// What acceptance counts apart from [`Statistics`], which connection completions update while an accept is pending.
#[derive(Default)]
struct AcceptCounts {
    errors: u64,
    resource_exhaustion_stalls: u64,
}

/// Accept one peer, surviving transient failures. Cancellation and scheduler
/// closure arrive as errors from the accept or the backoff wait; a backoff
/// wait that fails otherwise also ends acceptance, since retrying without one
/// could spin. A backoff wait whose clock has no timer free (`WouldBlock`) is
/// the exception: the accept is retried once the scheduler has run its other
/// work, rather than the listener stopping, so that while no timer frees and
/// the failure lasts, acceptance spins, yielding to connections, which free
/// their timers as they end.
///
/// Backing off for resource exhaustion begins a stall, which ends when this
/// accept succeeds. The stall is tracked by this future alone, so the accept
/// in the common case is as it would be without stalls.
async fn accept<S: SocketAccept + Clock>(
    scheduler: &S,
    listener: &S::Socket,
    counts: &mut AcceptCounts,
    cancellation: &Cancellation,
) -> Result<S::Socket, OperationError> {
    let mut retries = 0;
    let mut exhausted = false;
    loop {
        let error = match scheduler.socket_accept(listener, cancellation).await {
            Ok((socket, _)) => {
                if exhausted {
                    stall::resource_exhaustion_ended();
                }
                return Ok(socket);
            }
            Err(OperationError::Io(error)) => error,
            Err(error) => return Err(error),
        };
        let backoff = match accept_failure(&error) {
            AcceptFailure::Retry => {
                retries += 1;
                retries > ACCEPT_RETRY_COUNT_LIMIT
            }
            AcceptFailure::Backoff => {
                if !exhausted {
                    exhausted = true;
                    counts.resource_exhaustion_stalls += 1;
                    stall::resource_exhaustion_began(&error);
                }
                true
            }
            AcceptFailure::Fatal => return Err(error.into()),
        };
        counts.errors += 1;
        if backoff {
            retries = 0;
            match scheduler.sleep(ACCEPT_BACKOFF, cancellation).await {
                Err(OperationError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                    yield_now().await;
                }
                slept => slept?,
            }
        }
    }
}

/// Whether the server is in a stall at its connection count limit, which
/// begins when it reaches the limit and ends once its connections fall to
/// seven eighths of it, so that a server hovering at its limit reports one
/// stall. Outside a stall, a completion costs one test of `stalled`, in
/// [`record_completion`].
struct LimitStall {
    limit: usize,
    stalled: bool,
}

impl LimitStall {
    /// The server holds its limit of connections: begin a stall, unless one is in progress.
    #[cold]
    #[inline(never)]
    fn reached(&mut self, statistics: &mut Statistics) {
        if !self.stalled {
            self.stalled = true;
            statistics.connection_limit_stalls += 1;
            stall::connection_limit_reached(self.limit);
        }
    }

    /// A connection completed during a stall, leaving `count`.
    #[cold]
    #[inline(never)]
    fn completed_in_stall(&mut self, count: usize) {
        if count <= stall_end_count(self.limit) {
            self.stalled = false;
            stall::connection_limit_left(self.limit);
        }
    }
}

/// The connection count at or below which a stall at `limit` ends: seven eighths of it, rounded down.
fn stall_end_count(limit: usize) -> usize {
    limit - limit.div_ceil(8)
}

/// Reports, with the `tracing` feature, when acceptance stalls and when it resumes: a warning on each entry into a stall and a debug event on leaving it. The two causes have their own messages and fields. A stall still open when serving ends has no debug event.
mod stall {
    use std::io;

    /// The server holds `limit` connections, so it stops accepting until one closes.
    #[cold]
    #[inline(never)]
    pub(super) fn connection_limit_reached(limit: usize) {
        #[cfg(feature = "tracing")]
        tracing::warn!(
            connection_count_limit = limit,
            "acceptance stopped at the connection count limit; new connections wait in the listen backlog until a connection closes"
        );
        #[cfg(not(feature = "tracing"))]
        let _ = limit;
    }

    /// Connections fell to seven eighths of `limit`, ending the stall.
    #[cold]
    #[inline(never)]
    pub(super) fn connection_limit_left(limit: usize) {
        #[cfg(feature = "tracing")]
        tracing::debug!(
            connection_count_limit = limit,
            "connection count limit stall ended: connections fell to seven eighths of the limit"
        );
        #[cfg(not(feature = "tracing"))]
        let _ = limit;
    }

    /// Accepting failed with `error` for lack of descriptors, buffers or memory, so acceptance backs off.
    #[cold]
    #[inline(never)]
    pub(super) fn resource_exhaustion_began(error: &io::Error) {
        #[cfg(feature = "tracing")]
        tracing::warn!(
            %error,
            "acceptance backing off: accepting failed for lack of descriptors, buffers or memory; pending connections wait in the listen backlog"
        );
        #[cfg(not(feature = "tracing"))]
        let _ = error;
    }

    /// An accept succeeded after backing off for resource exhaustion, ending the stall.
    #[cold]
    #[inline(never)]
    pub(super) fn resource_exhaustion_ended() {
        #[cfg(feature = "tracing")]
        tracing::debug!("resource exhaustion stall ended: an accept succeeded");
    }
}

/// Where a [`Server`] accepts connections, and whether it encrypts them: [`Plaintext`] until [`with_tls`](Endpoint::with_tls) makes it [`Tls`].
pub struct Endpoint<Socket, Security = Plaintext> {
    listener: Socket,
    security: Security,
}

/// An [`Endpoint`]'s security when it serves connections unencrypted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Plaintext;

/// An [`Endpoint`]'s security when it encrypts every connection with its acceptor, such as base-endpoint's `tls::Acceptor`.
#[derive(Clone, Debug)]
pub struct Tls<A> {
    acceptor: A,
}

/// The listen backlog [`Endpoint::bind`] requests.
pub const BACKLOG: i32 = 128;

impl<Socket> Endpoint<Socket> {
    /// Accept plaintext connections on an already bound, listening socket.
    pub fn new(listener: Socket) -> Self {
        Self {
            listener,
            security: Plaintext,
        }
    }

    /// Open a TCP socket, bind it to `address` and listen on it with a backlog
    /// of [`BACKLOG`], for plaintext connections. Bind port 0 for an OS-selected
    /// port, which [`listener`](Self::listener) reports. A socket that fails to
    /// bind or listen is closed before the error is returned.
    pub async fn bind<S>(scheduler: &S, address: SocketAddr) -> Result<Self, Error>
    where
        S: SocketOpen + SocketBind + SocketListen + SocketClose + SocketOperation<Socket = Socket>,
    {
        let never = Cancellation::never();
        let socket = scheduler
            .socket_open(address.into(), SocketType::Stream, None, &never)
            .await?;
        let listening = async {
            scheduler.socket_bind(&socket, address, &never).await?;
            scheduler.socket_listen(&socket, BACKLOG, &never).await
        }
        .await;
        if let Err(error) = listening {
            // The bind or listen failure explains a consequent close failure.
            let _ = scheduler.socket_close(socket).await;
            return Err(error.into());
        }
        Ok(Self::new(socket))
    }

    /// Encrypt every accepted connection with `acceptor`, any implementation of base-endpoint's `TlsAccept` and `TlsAlpn`, such as its `tls::Acceptor`. The server replaces the acceptor's ALPN protocols with those of [`Options::protocols`], so the handshake selects an enabled engine, and [`Server::run`] fails with [`Error::Alpn`] if the acceptor refuses them; handshakes occupy connection slots and progress concurrently with acceptance.
    pub fn with_tls<A>(self, acceptor: A) -> Endpoint<Socket, Tls<A>> {
        Endpoint {
            listener: self.listener,
            security: Tls { acceptor },
        }
    }
}

impl<Socket, Sec> Endpoint<Socket, Sec> {
    /// The listening socket, for example to read the address it is bound to.
    pub fn listener(&self) -> &Socket {
        &self.listener
    }
}

// Generic over the scheduler and bounded as the implementations are, so that no other crate can implement `SecurityFor` for a `Tls` without overlapping this crate's implementation.
mod sealed {
    pub trait Sealed<S> {}
}
impl<S> sealed::Sealed<S> for Plaintext {}
impl<S, A> sealed::Sealed<S> for Tls<A>
where
    S: SocketOperation,
    A: TlsAccept<S, S::Socket> + TlsAlpn,
    A::Connection: TlsDuplex<S, Transport = S::Socket> + 'static,
{
}

/// How a [`Server`] serves the connections it accepts on scheduler `S`: [`Plaintext`], or [`Tls`] with an acceptor whose connections run their plaintext through base-endpoint's `TlsDuplex`. [`Server::run`] chooses between them once, before accepting.
///
/// Sealed: only [`Plaintext`] and [`Tls`] implement it; other crates can use it in bounds but not implement it.
pub trait SecurityFor<S: SocketOperation>: sealed::Sealed<S> + Send {
    #[doc(hidden)]
    fn serve<'p, P, H>(
        self,
        parent: P,
        listener: S::Socket,
        handler: &'p H,
        options: &'p Options,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<Statistics, Error>> + Send
    where
        Self: 'p,
        P: Parent<'p, Scheduler = S> + 'p,
        S: SocketAccept
            + Clock
            + SocketSetOption<TcpNoDelay>
            + SocketStreamReading
            + SocketStreamWriting
            + SocketClose
            + SocketPeerAddress
            + SocketLocalAddress
            + Sync
            + 'p,
        S::Socket: Send + Sync + 'static,
        H: Handler<'p, ServerContext> + Sync;
}

impl<S: SocketOperation> SecurityFor<S> for Plaintext {
    async fn serve<'p, P, H>(
        self,
        parent: P,
        listener: S::Socket,
        handler: &'p H,
        options: &'p Options,
        cancellation: &Cancellation,
    ) -> Result<Statistics, Error>
    where
        P: Parent<'p, Scheduler = S> + 'p,
        S: SocketAccept
            + Clock
            + SocketSetOption<TcpNoDelay>
            + SocketStreamReading
            + SocketStreamWriting
            + SocketClose
            + SocketPeerAddress
            + SocketLocalAddress
            + Sync
            + 'p,
        S::Socket: Send + Sync + 'static,
        H: Handler<'p, ServerContext> + Sync,
    {
        let scheduler = parent.scheduler();
        serve_with(
            parent,
            listener,
            options,
            cancellation,
            move |socket, stop, io| async move {
                nodelay(scheduler, &socket, options, &stop).await;
                connection_outcome(scheduler, parent, socket, handler, options, &stop, &io).await
            },
        )
        .await
    }
}

impl<S, A> SecurityFor<S> for Tls<A>
where
    S: SocketOperation,
    A: TlsAccept<S, S::Socket> + TlsAlpn,
    A::Connection: TlsDuplex<S, Transport = S::Socket> + 'static,
{
    async fn serve<'p, P, H>(
        self,
        parent: P,
        listener: S::Socket,
        handler: &'p H,
        options: &'p Options,
        cancellation: &Cancellation,
    ) -> Result<Statistics, Error>
    where
        Self: 'p,
        P: Parent<'p, Scheduler = S> + 'p,
        S: SocketAccept
            + Clock
            + SocketSetOption<TcpNoDelay>
            + SocketStreamReading
            + SocketStreamWriting
            + SocketClose
            + SocketPeerAddress
            + SocketLocalAddress
            + Sync
            + 'p,
        S::Socket: Send + Sync + 'static,
        H: Handler<'p, ServerContext> + Sync,
    {
        let scheduler = parent.scheduler();
        // Only the engines this server is built with are offered.
        let protocols = options.protocols.alpn_protocols(ENGINES);
        let protocols: Vec<&[u8]> = protocols.iter().map(Vec::as_slice).collect();
        // Shared by every connection, which a spawned connection cannot borrow from this future.
        let acceptor = match self.acceptor.with_alpn_protocols(&protocols) {
            Ok(acceptor) => Arc::new(acceptor),
            Err(error) => {
                // The refusal explains a consequent close failure.
                let _ = scheduler.socket_close(listener).await;
                return Err(Error::Alpn(error));
            }
        };
        serve_with(
            parent,
            listener,
            options,
            cancellation,
            move |socket, stop, io| {
                let acceptor = Arc::clone(&acceptor);
                async move {
                    nodelay(scheduler, &socket, options, &stop).await;
                    match acceptor.accept(scheduler, socket, &stop).await {
                        Ok(connection) => {
                            tls_connection_outcome(
                                scheduler, parent, connection, handler, options, &stop, &io,
                            )
                            .await
                        }
                        Err(error) => Outcome::failed(Err(error.into())),
                    }
                }
            },
        )
        .await
    }
}

/// An HTTP server: a handler, the endpoint it serves and its options, run until
/// cancelled.
///
/// [`run`](Self::run) takes where connections run: the scheduler, `&scheduler`,
/// supervises them within the returned future, interleaving on whichever worker
/// polls it; a scope of the scheduler's scoped spawn gives each connection its
/// own task, so connections progress on more than one worker. Spawned
/// connections borrow the handler and options, so create them before entering
/// the scope:
///
/// ```rust,ignore
/// let handler = Application::new();
/// let options = Options::default();
/// scheduler.scope(async |scope| {
///     let server = Server::new(&handler, Endpoint::new(listener), &options);
///     server.run(scope, &cancellation).await
/// });
/// ```
pub struct Server<'h, H, Socket, Security = Plaintext> {
    handler: &'h H,
    endpoint: Endpoint<Socket, Security>,
    options: &'h Options,
}

impl<'h, H, Socket, Sec> Server<'h, H, Socket, Sec> {
    pub fn new(handler: &'h H, endpoint: Endpoint<Socket, Sec>, options: &'h Options) -> Self {
        Self {
            handler,
            endpoint,
            options,
        }
    }

    /// Serve the endpoint until cancelled, with bounded concurrent connections.
    /// Cancellation stops acceptance, closes the owned listener, then cancels
    /// active exchanges and joins every connection's retirement, including
    /// spawned ones.
    ///
    /// A graceful stop, requested with [`Cancellation::cancel_by`], also stops
    /// acceptance and closes the listener, and closes idle connections, each
    /// lingering for its client as any connection the server closes does. It
    /// lets each exchange in progress finish, with `Connection: close`,
    /// including a request already sent. A handler that never
    /// finishes by itself, such as a streamed response, learns of the stop
    /// through its cancellation's [`stop_requested`](Cancellation::stop_requested).
    /// TLS handshakes still in progress are abandoned. This future forces the
    /// remaining connections at the stop's deadline, and a caller's
    /// [`Cancellation::cancel`] forces them at once; either way, connections cut
    /// off mid-exchange are counted in [`Statistics::forced_connections`]. A
    /// stop without a deadline waits for every exchange in progress to finish,
    /// however long it takes, and for each closing connection's linger, so give
    /// it a deadline unless every handler is
    /// known to finish. Individual peer and handler failures are counted without
    /// stopping other peers; a spawned connection that panics is counted as a
    /// failed connection.
    ///
    /// Transient accept failures do not stop the listener: those belonging to one
    /// pending peer, such as `ECONNABORTED`, are retried immediately, and resource
    /// exhaustion, such as `EMFILE`, pauses acceptance briefly on the scheduler's
    /// clock while existing connections continue. Repeated per-peer failures also
    /// pause after a few immediate retries, so a persistent one cannot spin. A
    /// pause whose clock has no timer free, as when connections hold all of a
    /// worker's, is skipped instead, the accept retried once other work has
    /// run, so that acceptance then spins, yielding to the connections, until
    /// a timer frees or the failure ends. Both kinds of failure are counted in
    /// [`Statistics::accept_errors`]. Resource exhaustion
    /// outside a stall begins one, which lasts until an accept succeeds; each
    /// stall is counted once in
    /// [`Statistics::resource_exhaustion_stalls`] and, with the `tracing`
    /// feature, reported by a warning when it begins and a debug event when it
    /// ends, as the stall at [`Options::connection_count_limit`] is. Any other accept failure,
    /// including scheduler closure or a failed backoff wait other than one
    /// whose clock has no timer free, is returned after the
    /// same shutdown sequence, in preference to a listener close failure, as is a
    /// failure to spawn a connection.
    ///
    /// With [`Tls`], `run` first gives the acceptor the ALPN identifiers of the enabled protocols; if it refuses them, `run` closes the listener and returns [`Error::Alpn`] without accepting.
    pub fn run<'p, P, S>(
        self,
        parent: P,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<Statistics, Error>> + Send
    where
        'h: 'p,
        P: Parent<'p, Scheduler = S> + 'p,
        S: SocketAccept<Socket = Socket>
            + Clock
            + SocketSetOption<TcpNoDelay>
            + SocketStreamReading
            + SocketStreamWriting
            + SocketClose
            + SocketPeerAddress
            + SocketLocalAddress
            + Sync
            + 'p,
        Socket: Send + Sync + 'static,
        H: Handler<'p, ServerContext> + Sync,
        Sec: SecurityFor<S> + 'p,
    {
        // Stating `Send` on the returned type proves it here, for every request
        // body lifetime, rather than in each caller's future.
        run(self, parent, cancellation)
    }
}

async fn run<'h, 'p, P, S, H, Socket, Sec>(
    server: Server<'h, H, Socket, Sec>,
    parent: P,
    cancellation: &Cancellation,
) -> Result<Statistics, Error>
where
    'h: 'p,
    P: Parent<'p, Scheduler = S> + 'p,
    S: SocketAccept<Socket = Socket>
        + Clock
        + SocketSetOption<TcpNoDelay>
        + SocketStreamReading
        + SocketStreamWriting
        + SocketClose
        + SocketPeerAddress
        + SocketLocalAddress
        + Sync
        + 'p,
    Socket: Send + Sync + 'static,
    H: Handler<'p, ServerContext> + Sync,
    Sec: SecurityFor<S> + 'p,
{
    let Server {
        handler,
        endpoint,
        options,
    } = server;
    // The endpoint's choice is made once, entering fully typed connection code.
    endpoint
        .security
        .serve(parent, endpoint.listener, handler, options, cancellation)
        .await
}

// A latency hint only: the connection is served without it.
async fn nodelay<S: SocketSetOption<TcpNoDelay>>(
    scheduler: &S,
    socket: &S::Socket,
    options: &Options,
    cancellation: &Cancellation,
) {
    if options.tcp_nodelay {
        let _ = scheduler
            .socket_set_option(socket, TcpNoDelay, true, cancellation)
            .await;
    }
}

async fn serve_with<'p, P, S, F, Fut>(
    parent: P,
    listener: S::Socket,
    options: &Options,
    cancellation: &Cancellation,
    connection: F,
) -> Result<Statistics, Error>
where
    P: Parent<'p, Scheduler = S> + 'p,
    S: SocketAccept + Clock + SocketClose + 'p,
    F: Fn(S::Socket, Cancellation, Cancellation) -> Fut,
    Fut: Future<Output = Outcome> + Send + 'p,
{
    let scheduler = parent.scheduler();
    let connections_cancel = cancellation.child();
    // Connections are only ever forced together, so they share one deferred
    // I/O signal rather than each allocating its own.
    let connections_io = deferred(&connections_cancel);
    let mut connections = FuturesUnordered::new();
    let mut statistics = Statistics::default();
    let mut accept_counts = AcceptCounts::default();
    let mut limit_stall = LimitStall {
        limit: options.connection_count_limit,
        stalled: false,
    };
    let result = async {
        options.http1.validate()?;
        if options.connection_count_limit == 0 {
            return Err(base_http1::Error::Invalid("zero connection limit").into());
        }
        loop {
            if connections.len() == options.connection_count_limit {
                limit_stall.reached(&mut statistics);
                let placed = cancellable(connections.next(), cancellation)
                    .await?
                    .unwrap();
                record_completion(&mut statistics, &mut limit_stall, connections.len(), placed);
                continue;
            }
            // Keep this accept alive while existing connections complete. A
            // backend may already own an accepted socket between polls; dropping
            // and recreating acceptance can silently discard that new peer.
            let accepted = {
                let mut accept = pin!(accept(
                    scheduler,
                    &listener,
                    &mut accept_counts,
                    cancellation
                ));
                loop {
                    let completed = pin!(async {
                        if connections.is_empty() {
                            std::future::pending().await
                        } else {
                            connections.next().await.unwrap()
                        }
                    });
                    match select(accept.as_mut(), completed).await {
                        Either::Left((result, _)) => break result,
                        Either::Right((result, _)) => {
                            record_completion(
                                &mut statistics,
                                &mut limit_stall,
                                connections.len(),
                                result,
                            );
                        }
                    }
                }
            };
            let socket = accepted.map_err(base_http1::Error::from)?;
            statistics.connections += 1;
            // A connection owns everything it uses but what outlives the parent, so a scope can run it as a task.
            connections.push(parent.place(budgeted(connection(
                socket,
                connections_cancel.clone(),
                connections_io.clone(),
            )))?);
        }
    }
    .await;
    statistics.accept_errors = accept_counts.errors;
    statistics.resource_exhaustion_stalls = accept_counts.resource_exhaustion_stalls;
    // Close the listener first, so new peers are refused rather than left
    // queued in a backlog which nothing accepts while connections retire.
    let closed = scheduler.socket_close(listener).await;
    // A stop lets connections finish their exchanges until it is forced at its
    // deadline; any other end of serving forces them at once.
    let stopped = matches!(result, Err(Error::Cancelled));
    if !stopped {
        connections_cancel.cancel();
    }
    // This owner forces the connections' signal at the stop's deadline, while
    // they finish. Each connection reports whether forcing cut it off.
    let mut enforcing = pin!(connections_cancel.enforce_deadline(scheduler));
    let mut enforced = !stopped;
    loop {
        let next = if enforced {
            connections.next().await
        } else {
            let finished = match select(enforcing.as_mut(), connections.next()).await {
                Either::Left(_) => None,
                Either::Right((next, _)) => Some(next),
            };
            let Some(next) = finished else {
                enforced = true;
                continue;
            };
            next
        };
        let Some(result) = next else {
            break;
        };
        record(&mut statistics, result);
    }
    // The failure which ended serving explains a consequent close failure.
    match result {
        Ok(()) | Err(Error::Cancelled) => {
            closed?;
            Ok(statistics)
        }
        Err(error) => Err(error),
    }
}

/// Poll `work` with a budget of the scheduler's of its own, as a task of its
/// own would be. Connections placed in the server's own task are polled one
/// after another in the order they woke, and one whose operations never wait
/// spends its whole budget and wakes itself first, so without this it would
/// spend the task's budget in every poll, and the connections polled after it
/// would never complete an operation. Each still gives way once its own budget
/// is spent, waking itself. Each of its polls also spends a unit of the server
/// task's budget, and once those are spent it gives way without being polled,
/// so that a poll of the server polls at most the budget's count of
/// connections, each completing at most the budget's count of operations,
/// rather than that count for every connection ready. The budget is
/// base-scheduler's ([`base_scheduler::budget`]), which base-scheduler's own
/// backends charge; the Tokio adapter's operations charge Tokio's instead,
/// which this neither renews nor sees.
fn budgeted<F: Future>(work: F) -> Budgeted<F> {
    Budgeted { work }
}

pin_project! {
    // A future polled as [`budgeted`] describes.
    struct Budgeted<F> {
        #[pin]
        work: F,
    }
}

impl<F: Future> Future for Budgeted<F> {
    type Output = F::Output;

    // A struct rather than an `async fn` around a `poll_fn`, which cost
    // about 2% more of an HTTP/1 request's server instructions, and of a
    // 16 MiB HTTP/2 download's.
    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let Poll::Ready(unit) = base_scheduler::budget::poll_proceed(cx) else {
            return Poll::Pending;
        };
        unit.made_progress();
        let work = self.project().work;
        base_scheduler::budget::budget(|| work.poll(cx))
    }
}

/// Record a connection's completion while serving, leaving `count`
/// connections. It is out of line, with the stall check, so that a stall
/// adds nothing to the serving loop but this call's arguments.
#[inline(never)]
fn record_completion(
    statistics: &mut Statistics,
    limit_stall: &mut LimitStall,
    count: usize,
    placed: Result<Outcome, TaskError>,
) {
    record(statistics, placed);
    if limit_stall.stalled {
        limit_stall.completed_in_stall(count);
    }
}

// A placed connection's outcome, or the panic or destruction of its task.
fn record(statistics: &mut Statistics, placed: Result<Outcome, TaskError>) {
    let outcome = placed.unwrap_or_else(|error| {
        Outcome::failed(Err(match error {
            TaskError::Cancelled => Error::Cancelled,
            TaskError::Panicked(_) => Error::Panicked,
        }))
    });
    statistics.requests += outcome.requests;
    statistics.forced_connections += u64::from(outcome.forced);
    match outcome.result {
        Ok(()) => {}
        Err(Error::Cancelled) => {}
        Err(_) => statistics.failed_connections += 1,
    }
}

/// Serve HTTP/1 over an already authenticated TLS connection. ALPN is interpreted by HTTP before any request is admitted, so the acceptor's ALPN protocols should be those of [`Options::protocols`]. A graceful stop behaves as for [`serve_connection`]. A connection the server closes cleanly sends `close_notify` within [`Options::close_time`], when the client reads it, and otherwise closes without it once that time passes. `connection` is any connection whose plaintext runs through base-endpoint's `TlsDuplex`, such as one its `tls::Acceptor` accepted.
pub fn serve_tls_connection<'scope, S, H, C>(
    scheduler: &'scope S,
    connection: C,
    handler: &H,
    options: &Options,
    cancellation: &Cancellation,
) -> impl Future<Output = Result<u64, Error>> + Send
where
    S: SocketStreamReading
        + SocketStreamWriting
        + SocketClose
        + SocketPeerAddress
        + SocketLocalAddress
        + Clock,
    S::Socket: 'static,
    H: Handler<'scope, ServerContext>,
    S: Sync,
    S::Socket: Send,
    C: TlsDuplex<S, Transport = S::Socket> + 'scope,
{
    // Stating `Send` on the returned type proves it here, for every request
    // body lifetime, rather than in each caller's future.
    serve_tls_connection_inner(scheduler, connection, handler, options, cancellation)
}

async fn serve_tls_connection_inner<'scope, S, H, C>(
    scheduler: &'scope S,
    connection: C,
    handler: &H,
    options: &Options,
    cancellation: &Cancellation,
) -> Result<u64, Error>
where
    S: SocketStreamReading
        + SocketStreamWriting
        + SocketClose
        + SocketPeerAddress
        + SocketLocalAddress
        + Clock,
    S::Socket: 'static,
    H: Handler<'scope, ServerContext>,
    C: TlsDuplex<S, Transport = S::Socket> + 'scope,
{
    let outcome = tls_connection_outcome(
        scheduler,
        scheduler,
        connection,
        handler,
        options,
        cancellation,
        &deferred(cancellation),
    )
    .await;
    outcome.result.map(|()| outcome.requests)
}

async fn tls_connection_outcome<'scope, S, H, C, P>(
    scheduler: &'scope S,
    parent: P,
    connection: C,
    handler: &H,
    options: &Options,
    stop: &Cancellation,
    io: &Cancellation,
) -> Outcome
where
    S: SocketStreamReading
        + SocketStreamWriting
        + SocketClose
        + SocketPeerAddress
        + SocketLocalAddress
        + Clock,
    S::Socket: 'static,
    H: Handler<'scope, ServerContext>,
    C: TlsDuplex<S, Transport = S::Socket> + 'scope,
    P: Parent<'scope> + 'scope,
    P::Scheduler: Clock + Sync,
{
    // A stop ends the connection's wait for another request, while its I/O, a
    // deferred child of the stop, finishes the exchange in progress until the
    // stop is forced. Each is watched, so that its waits share one registration.
    let stop = &stop.watch();
    let io = &io.watch();
    let selected = connection.negotiated_protocol().map(<[u8]>::to_vec);
    let socket = connection.transport();
    let peer = Arc::new(
        Peer::new(
            scheduler.socket_peer_address(socket).ok(),
            scheduler.socket_local_address(socket).ok(),
        )
        .encrypted(selected.as_deref()),
    );
    let mut progress = Progress::default();
    let result = connection
        .with_duplex(scheduler, io, |reader, writer| async {
            options.http1.validate()?;
            let protocol = options.protocols.negotiated(selected.as_deref(), ENGINES)?;
            ServerConnection::new(protocol, reader, writer, options)
                .serve(
                    handler,
                    &peer,
                    Signals { stop, io },
                    &mut progress,
                    &Scheme::HTTPS,
                    scheduler,
                    parent,
                )
                .await
        })
        .await;
    Outcome::new(progress, io, result)
}

impl From<base_http_protocol::NegotiationError> for Error {
    fn from(error: base_http_protocol::NegotiationError) -> Self {
        Self::Negotiation(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{error::Error as _, io};

    #[derive(Default)]
    struct Wakes(std::sync::atomic::AtomicUsize);

    impl std::task::Wake for Wakes {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    // Work that spends every unit of the budget it is polled with, and
    // records how many it spent.
    struct Spender<'a>(&'a std::sync::atomic::AtomicU32);

    impl Future for Spender<'_> {
        type Output = ();

        fn poll(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<()> {
            let mut spent = 0;
            while let Poll::Ready(unit) = base_scheduler::budget::poll_proceed(cx) {
                unit.made_progress();
                spent += 1;
            }
            self.0.store(spent, std::sync::atomic::Ordering::Relaxed);
            Poll::Ready(())
        }
    }

    #[test]
    fn budgeted_work_has_a_budget_of_its_own_but_spends_a_unit_of_the_task_s() {
        use base_scheduler::budget::{self, BUDGET_COUNT, Progress};
        use std::{
            sync::{
                Arc,
                atomic::{AtomicU32, Ordering},
            },
            task::{Context, Waker},
        };
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        budget::budget(|| {
            // Leave the task one unit.
            for _ in 1..BUDGET_COUNT {
                assert!(
                    budget::poll_proceed(&mut cx)
                        .map(Progress::made_progress)
                        .is_ready()
                );
            }
            // The work spends a whole budget of its own, and the task's last unit.
            let spent = AtomicU32::new(u32::MAX);
            assert!(pin!(budgeted(Spender(&spent))).poll(&mut cx).is_ready());
            assert_eq!(spent.load(Ordering::Relaxed), BUDGET_COUNT);
            // With the task's budget spent, work gives way unpolled, waking itself.
            let woken = wakes.0.load(Ordering::Relaxed);
            let unpolled = AtomicU32::new(u32::MAX);
            assert!(
                pin!(budgeted(Spender(&unpolled)))
                    .poll(&mut cx)
                    .is_pending()
            );
            assert_eq!(unpolled.load(Ordering::Relaxed), u32::MAX);
            assert_eq!(wakes.0.load(Ordering::Relaxed), woken + 1);
        });
    }

    #[test]
    fn a_stall_at_the_limit_ends_at_seven_eighths_of_it_rounded_down() {
        let ends: Vec<_> = [1, 2, 7, 8, 9, 16, 17, 4096]
            .into_iter()
            .map(stall_end_count)
            .collect();
        assert_eq!(ends, [0, 1, 6, 7, 7, 14, 14, 3584]);
    }

    #[test]
    fn protocol_errors_are_transparent_and_io_errors_have_context() {
        let error = Error::from(base_http1::Error::Io(io::Error::from(
            io::ErrorKind::ConnectionReset,
        )));
        assert_eq!(error.to_string(), "HTTP/1 connection I/O failed");
        assert_eq!(error.source().unwrap().to_string(), "connection reset");

        let error = Error::from(io::Error::from(io::ErrorKind::ConnectionReset));
        assert_eq!(error.to_string(), "HTTP server I/O failed");
        assert_eq!(error.source().unwrap().to_string(), "connection reset");
        // A panicked connection has no source error to report; a failed spawn reports the scheduler's.
        assert_eq!(Error::Panicked.to_string(), "HTTP connection panicked");
        assert!(Error::Panicked.source().is_none());
    }

    #[test]
    fn handler_errors_are_reported_as_the_source() {
        let error = Error::Handler(Box::new(io::Error::other("database unavailable")));
        assert_eq!(error.to_string(), "request handler failed");
        assert_eq!(error.source().unwrap().to_string(), "database unavailable");
    }

    #[test]
    fn invalid_responses_report_the_refusal_as_the_source() {
        let error = Error::Response(base_http1::Error::Invalid("final response required").into());
        assert_eq!(
            error.to_string(),
            "request handler returned an invalid response"
        );
        assert_eq!(
            error.source().unwrap().to_string(),
            "invalid HTTP/1 message: final response required"
        );
    }

    #[test]
    fn scheduler_operation_errors_keep_cancellation_distinct() {
        let error = Error::from(base_scheduler::OperationError::from(
            base_scheduler::Cancelled,
        ));
        assert_eq!(format!("{error:?}"), "Cancelled");
        assert_eq!(error.to_string(), "HTTP server cancelled");
        assert!(error.source().is_none());

        let error = Error::from(base_scheduler::OperationError::from(io::Error::from(
            io::ErrorKind::ConnectionReset,
        )));
        let expected = Error::Protocol(
            base_http1::Error::Io(io::Error::from(io::ErrorKind::ConnectionReset)).into(),
        );
        assert_eq!(format!("{error:?}"), format!("{expected:?}"));
        assert_eq!(error.source().unwrap().to_string(), "connection reset");
    }

    #[test]
    fn accept_failures_are_classified_by_their_effect_on_the_listener() {
        for kind in [
            io::ErrorKind::ConnectionAborted,
            io::ErrorKind::ConnectionReset,
            io::ErrorKind::ConnectionRefused,
            io::ErrorKind::Interrupted,
            io::ErrorKind::WouldBlock,
            io::ErrorKind::NetworkDown,
            io::ErrorKind::NetworkUnreachable,
            io::ErrorKind::HostUnreachable,
        ] {
            assert_eq!(
                accept_failure(&kind.into()),
                AcceptFailure::Retry,
                "{kind:?}"
            );
        }
        assert_eq!(
            accept_failure(&io::ErrorKind::OutOfMemory.into()),
            AcceptFailure::Backoff
        );
        for kind in [
            io::ErrorKind::InvalidInput,
            io::ErrorKind::BrokenPipe,
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::Other,
        ] {
            assert_eq!(
                accept_failure(&kind.into()),
                AcceptFailure::Fatal,
                "{kind:?}"
            );
        }
        for &code in os::RETRY {
            let error = io::Error::from_raw_os_error(code);
            assert_eq!(accept_failure(&error), AcceptFailure::Retry, "{error}");
        }
        for &code in os::BACKOFF {
            let error = io::Error::from_raw_os_error(code);
            assert_eq!(accept_failure(&error), AcceptFailure::Backoff, "{error}");
        }
        #[cfg(unix)]
        for code in [
            libc::EBADF,
            libc::EINVAL,
            libc::ENOTSOCK,
            libc::EOPNOTSUPP,
            libc::EACCES,
        ] {
            let error = io::Error::from_raw_os_error(code);
            assert_eq!(accept_failure(&error), AcceptFailure::Fatal, "{error}");
        }
    }

    #[test]
    fn negotiation_errors_are_transparent() {
        let error = Error::from(base_http_protocol::NegotiationError::Missing);
        assert_eq!(format!("{error:?}"), "Negotiation(Missing)");
        assert_eq!(
            error.to_string(),
            "HTTP application protocol was not negotiated"
        );
        assert!(error.source().is_none());
    }
}
