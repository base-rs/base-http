// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::{
    Endpoint, Error, Options, Plaintext, Security, Tls,
    driver::{Lifetime, Queue, checked, lock},
    writable::{
        CEASED, COMPLETE, ExchangeCompletion, FINALIZE, Open, OpenFactory, Opening, Return,
        ReturnTo,
    },
};
use base_endpoint::{
    AddressEndpoint, ConnectEndpoint,
    stream::{ReadableStream, WritableStream},
    tls::{TlsAlpn, TlsClientEndpoint, TlsConnect, TlsDuplex, TlsSession},
};
use base_http_protocol::HttpProtocol;
use base_http1::{RequestWriter, ResponseReader};
use base_pool::{Admission, MultiplexBuildPermit, MultiplexResource};
use base_scheduler::{
    Cancellation, Clock, OperationError, OperationResult, SocketClose, SocketConnect, SocketOpen,
    SocketOperation, SocketSetOption, SocketStreamReading, SocketStreamWriting, TcpNoDelay,
};
use event_listener::Event;
use futures_channel::oneshot;
use futures_util::{
    FutureExt,
    future::{Either, poll_immediate, select},
};
use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::pin,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

struct Inner<'scope> {
    selected: Mutex<Option<ClientConnection<'scope>>>,
    changed: Event,
    stop: Cancellation,
    result: Mutex<Option<Result<(), Error>>>,
}

/// An endpoint pool's entry for one established connection, holding the
/// connection the selected protocol constructed. Requests use it in the
/// calling task; supervised work handles construction and retirement.
#[derive(Clone)]
pub(crate) struct Connection<'scope> {
    inner: Arc<Inner<'scope>>,
}
impl<'scope> Connection<'scope> {
    fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                selected: Mutex::new(None),
                changed: Event::new(),
                stop: Cancellation::new(),
                result: Mutex::new(None),
            }),
        }
    }
    pub(crate) fn clone_handle(&self) -> Self {
        self.clone()
    }
    /// The selected connection. Admission is published only after the session
    /// installs it, which it never removes.
    fn selected(&self) -> ClientConnection<'scope> {
        lock(&self.inner.selected)
            .clone()
            .expect("an admitted connection has a selected protocol connection")
    }
    pub(crate) fn open(&self, opening: Open<'scope>) -> Opening<'scope> {
        self.selected().open(opening)
    }
    /// Check an admitted idle connection before its exchange begins. A failed
    /// probe retires the registration; the caller completes its use and
    /// acquires again, since no request bytes have been sent.
    pub(crate) fn probe(&self) -> bool {
        self.selected().probe()
    }
    /// Wait until the connection is stopped or its lifetime ends.
    async fn stopped(&self, lifetime: &Cancellation) {
        let _ = checked(
            checked(
                std::future::pending::<Result<(), Error>>(),
                &self.inner.stop,
            ),
            lifetime,
        )
        .await;
    }
    pub(crate) fn stop(&self) {
        self.inner.stop.cancel();
    }
    pub(crate) async fn wait_closed(&self) -> Result<(), Error> {
        loop {
            event_listener::listener!(self.inner.changed => listener);
            if let Some(result) = lock(&self.inner.result).clone() {
                return result;
            }
            listener.await;
        }
    }
    fn finish(&self, result: Result<(), Error>) {
        let mut current = lock(&self.inner.result);
        if current.is_none() {
            *current = Some(result);
        }
        drop(current);
        self.inner.changed.notify(usize::MAX);
    }
}

struct Owner<'scope> {
    connection: Connection<'scope>,
    registration: Option<MultiplexResource<Connection<'scope>>>,
}
impl Drop for Owner<'_> {
    fn drop(&mut self) {
        if let Some(registration) = &self.registration {
            registration.retire();
        }
        self.connection.finish(Err(Error::Closed));
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run<'scope, S, Sec>(
    scheduler: &'scope S,
    endpoint: Endpoint<Sec>,
    options: Options,
    build: MultiplexBuildPermit<Connection<'scope>>,
    cancellation: Cancellation,
    lifetime: Lifetime,
    ready: oneshot::Sender<Result<(), Error>>,
    queue: Weak<Queue<'scope>>,
) where
    S: SocketOpen
        + SocketConnect
        + SocketClose
        + SocketSetOption<TcpNoDelay>
        + SocketStreamReading
        + SocketStreamWriting
        + Clock,
    S::Socket: 'static,
    Sec: SecurityFor<S>,
{
    // The connection's waits share one registration with each of its signals.
    // A stop ends its session once no exchange holds it.
    let (cancellation, stop) = (cancellation.watch(), lifetime.stop.watch());
    // The deferred `io` governs closing as well as the exchange in progress,
    // so forcing a stop ends a close at once.
    let io = lifetime.io.watch();
    let closing = Closing {
        clock: scheduler,
        time: options.close_time,
        io: &io,
    };
    let connection = Connection::new();
    let mut owner = Owner {
        connection: connection.clone(),
        registration: None,
    };
    let mut build = Some(build);
    let mut ready = Some(ready);
    let result = async {
        let address = endpoint.address;
        let transport = TcpEndpoint {
            address: AddressEndpoint::new(address),
            nodelay: options.tcp_nodelay,
        };
        // The endpoint's choice is made once, entering fully typed connection code.
        endpoint
            .security
            .establish(Establishment {
                scheduler,
                transport,
                address,
                options: &options,
                owner: &mut owner,
                build: &mut build,
                ready: &mut ready,
                cancellation: &cancellation,
                stop: &stop,
                io: &io,
                closing: &closing,
                queue: &queue,
            })
            .await
    }
    .await;
    // Failed construction remains charged through socket/lane cleanup.
    drop(build);
    if let Some(ready) = ready {
        let _ = ready.send(Err(result.as_ref().err().cloned().unwrap_or(Error::Closed)));
    }
    connection.finish(result);
}

/// What establishing one connection needs, besides its security, which chooses how [`run`] establishes it: [`plaintext`](Self::plaintext) or [`encrypted`](Self::encrypted). Only this crate can construct it, so the sealed [`SecurityFor`] is all that names it.
pub struct Establishment<'a, 'scope, S> {
    scheduler: &'scope S,
    transport: TcpEndpoint,
    address: SocketAddr,
    options: &'a Options,
    owner: &'a mut Owner<'scope>,
    build: &'a mut Option<MultiplexBuildPermit<Connection<'scope>>>,
    ready: &'a mut Option<oneshot::Sender<Result<(), Error>>>,
    cancellation: &'a Cancellation,
    stop: &'a Cancellation,
    io: &'a Cancellation,
    closing: &'a Closing<'a, S>,
    queue: &'a Weak<Queue<'scope>>,
}
impl<'scope, S> Establishment<'_, 'scope, S>
where
    S: SocketOpen
        + SocketConnect
        + SocketClose
        + SocketSetOption<TcpNoDelay>
        + SocketStreamReading
        + SocketStreamWriting
        + Clock,
    S::Socket: 'static,
{
    /// Connect through `connector`, verifying the server as `server_name`, and run the session over the connection's duplex.
    async fn encrypted<C>(self, connector: C, server_name: String) -> Result<(), Error>
    where
        C: TlsConnect<S, S::Socket>,
        C::Connection: TlsDuplex<S> + 'scope,
    {
        let Self {
            scheduler,
            transport,
            address,
            options,
            owner,
            build,
            ready,
            cancellation,
            stop,
            io,
            closing,
            queue,
        } = self;
        let endpoint = TlsClientEndpoint::new(transport, connector, server_name);
        let transport = endpoint
            .connect(scheduler, cancellation)
            .await
            .map_err(|error| Error::connect(address, error))?;
        let selected = transport.negotiated_protocol().map(<[u8]>::to_vec);
        // The TLS lanes finish the exchange in progress under the deferred
        // `io`; plain exchanges use their own signals, children of it.
        let mut abrupt = false;
        let result = transport
            .with_duplex(scheduler, io, |reader, writer| async {
                let protocol = options
                    .protocols
                    .negotiated(selected.as_deref(), crate::ENGINES)?;
                let closed = match protocol {
                    HttpProtocol::Http1 => {
                        let input = ResponseReader::new(reader, options.http1.clone())
                            .expect("Client::new validated the HTTP/1 options");
                        session(
                            input,
                            RequestWriter::new(writer),
                            owner,
                            build,
                            ready,
                            cancellation,
                            stop,
                            closing,
                            queue.clone(),
                        )
                        .await
                    }
                    #[cfg(feature = "http2")]
                    HttpProtocol::Http2 => {
                        http2_session(
                            reader,
                            writer,
                            owner,
                            build,
                            ready,
                            cancellation,
                            stop,
                            closing,
                            options,
                        )
                        .await
                    }
                    protocol => {
                        unreachable!("{protocol:?} is not among the engines selected from")
                    }
                };
                // A close that did not end the output fails the session,
                // so that teardown aborts, sending no `close_notify` of its
                // own and waiting for nothing, as it would after a success.
                // The error is only a signal, replaced below.
                closed.and_then(|closed| match closed {
                    Closed::Ended => Ok(()),
                    Closed::Abrupt => {
                        abrupt = true;
                        Err(Error::Closed)
                    }
                })
            })
            .await;
        // Closing without ending the output is not a failure of the
        // connection. This also hides any error of teardown and of closing
        // the socket, which plain TCP reports below; that is harmless,
        // since the exchange that cut its request short has already
        // reported its own error to its caller.
        if abrupt { Ok(()) } else { result }
    }

    /// Connect over plain TCP, and run the session over the socket's directions.
    async fn plaintext(self) -> Result<(), Error> {
        let Self {
            scheduler,
            transport,
            address,
            options,
            owner,
            build,
            ready,
            cancellation,
            stop,
            closing,
            queue,
            ..
        } = self;
        // A plain TCP connection negotiates nothing, so select its engine before connecting.
        let protocol = options.protocols.plaintext(crate::ENGINES)?.client_engine();
        let socket = transport
            .connect(scheduler, cancellation)
            .await
            .map_err(|error| Error::connect(address, error))?;
        let initialized = async {
            let mut reader = scheduler.socket_stream_reader(&socket)?;
            let writer = match scheduler.socket_stream_writer(&socket) {
                Ok(writer) => writer,
                Err(error) => {
                    let _ = ReadableStream::close(&mut reader).await;
                    return Err(Error::from(error));
                }
            };
            Ok::<_, Error>((reader, writer))
        }
        .await;
        let result = match (initialized, protocol) {
            (Ok((reader, writer)), HttpProtocol::Http1) => {
                session(
                    ResponseReader::new(reader, options.http1.clone())
                        .expect("Client::new validated the HTTP/1 options"),
                    RequestWriter::new(writer),
                    owner,
                    build,
                    ready,
                    cancellation,
                    stop,
                    closing,
                    queue.clone(),
                )
                .await
            }
            #[cfg(feature = "http2")]
            (Ok((reader, writer)), HttpProtocol::Http2) => {
                http2_session(
                    reader,
                    writer,
                    owner,
                    build,
                    ready,
                    cancellation,
                    stop,
                    closing,
                    options,
                )
                .await
            }
            (Ok(_), protocol) => {
                unreachable!("{protocol:?} is not among the engines selected from")
            }
            (Err(error), _) => Err(error),
        };
        let closed = scheduler.socket_close(socket).await;
        // A plain close needs no abort: closing the socket ends the connection.
        result?;
        closed?;
        Ok(())
    }
}

/// How an [`Endpoint`]'s security connects on scheduler `S`: plainly, through a TLS connector whose connections run their plaintext through base-endpoint's `TlsDuplex`, or either, chosen at runtime. [`Client::new`](crate::Client::new) sets the connector's ALPN protocols once, and each connection then clones the endpoint's security.
///
/// Sealed: only [`Plaintext`], [`Tls`] and `Option<Tls<C>>` implement it; other crates can use it in bounds but not implement it.
pub trait SecurityFor<S: SocketOperation>: Security {
    #[doc(hidden)]
    fn with_alpn_protocols(&self, protocols: &[&[u8]]) -> io::Result<Self>;
    #[doc(hidden)]
    fn establish<'a, 'scope>(
        self,
        establishment: Establishment<'a, 'scope, S>,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'a
    where
        Self: 'a,
        S: SocketOpen
            + SocketConnect
            + SocketClose
            + SocketSetOption<TcpNoDelay>
            + SocketStreamReading
            + SocketStreamWriting
            + Clock,
        S::Socket: 'static;
}
impl<S: SocketOperation> SecurityFor<S> for Plaintext {
    fn with_alpn_protocols(&self, _: &[&[u8]]) -> io::Result<Self> {
        Ok(Self)
    }
    fn establish<'a, 'scope>(
        self,
        establishment: Establishment<'a, 'scope, S>,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'a
    where
        Self: 'a,
        S: SocketOpen
            + SocketConnect
            + SocketClose
            + SocketSetOption<TcpNoDelay>
            + SocketStreamReading
            + SocketStreamWriting
            + Clock,
        S::Socket: 'static,
    {
        establishment.plaintext()
    }
}
impl<S, C> SecurityFor<S> for Tls<C>
where
    S: SocketOperation,
    C: TlsConnect<S, S::Socket> + TlsAlpn + Clone,
    C::Connection: TlsDuplex<S> + 'static,
{
    fn with_alpn_protocols(&self, protocols: &[&[u8]]) -> io::Result<Self> {
        Ok(Self {
            connector: self.connector.with_alpn_protocols(protocols)?,
            server_name: self.server_name.clone(),
        })
    }
    fn establish<'a, 'scope>(
        self,
        establishment: Establishment<'a, 'scope, S>,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'a
    where
        Self: 'a,
        S: SocketOpen
            + SocketConnect
            + SocketClose
            + SocketSetOption<TcpNoDelay>
            + SocketStreamReading
            + SocketStreamWriting
            + Clock,
        S::Socket: 'static,
    {
        establishment.encrypted(self.connector, self.server_name)
    }
}
impl<S, C> SecurityFor<S> for Option<Tls<C>>
where
    S: SocketOperation,
    C: TlsConnect<S, S::Socket> + TlsAlpn + Clone,
    C::Connection: TlsDuplex<S> + 'static,
{
    fn with_alpn_protocols(&self, protocols: &[&[u8]]) -> io::Result<Self> {
        self.as_ref()
            .map(|tls| tls.with_alpn_protocols(protocols))
            .transpose()
    }
    async fn establish<'a, 'scope>(
        self,
        establishment: Establishment<'a, 'scope, S>,
    ) -> Result<(), Error>
    where
        Self: 'a,
        S: SocketOpen
            + SocketConnect
            + SocketClose
            + SocketSetOption<TcpNoDelay>
            + SocketStreamReading
            + SocketStreamWriting
            + Clock,
        S::Socket: 'static,
    {
        match self {
            Some(tls) => tls.establish(establishment).await,
            None => establishment.plaintext().await,
        }
    }
}

/// A TCP connection, configured before any plaintext or TLS bytes are sent.
struct TcpEndpoint {
    address: AddressEndpoint,
    nodelay: bool,
}
impl<S> ConnectEndpoint<S> for TcpEndpoint
where
    S: SocketOpen + SocketConnect + SocketClose + SocketSetOption<TcpNoDelay>,
{
    type Connection = S::Socket;

    async fn connect(
        &self,
        scheduler: &S,
        cancellation: &Cancellation,
    ) -> OperationResult<S::Socket> {
        let socket = self.address.connect(scheduler, cancellation).await?;
        if self.nodelay {
            // A latency hint only: the connection remains usable without it.
            // Cancellation still ends establishment without further work.
            let result = scheduler
                .socket_set_option(&socket, TcpNoDelay, true, cancellation)
                .await;
            if let Err(error @ OperationError::Cancelled(_)) = result {
                let _ = scheduler.socket_close(socket).await;
                return Err(error);
            }
        }
        Ok(socket)
    }
}

/// One outbound connection speaking the selected protocol, as Async::HTTP's
/// `Protocol::HTTP1::Client` is: it opens each exchange on the connection and
/// checks an idle connection before reuse. HTTP/1's session publishes its fixed
/// admission of one exchange on the pool registration; an engine whose
/// admission changes, such as HTTP/2's stream limits, will publish it here. There is one variant for each engine compiled in, on which
/// the client dispatches. Each variant erases its transport's types, which
/// depend on the scheduler and on whether the connection is encrypted.
#[derive(Clone)]
enum ClientConnection<'scope> {
    Http1(Arc<dyn Http1Exchanges<'scope> + 'scope>),
    /// HTTP/2's exchanges share the connection's driver, which no transport
    /// type reaches: only its session reads and writes the transport.
    #[cfg(feature = "http2")]
    Http2(Arc<crate::writable::http2::Http2Exchanges<'scope>>),
}
impl<'scope> ClientConnection<'scope> {
    fn open(self, opening: Open<'scope>) -> Opening<'scope> {
        match self {
            Self::Http1(connection) => connection.open(opening),
            #[cfg(feature = "http2")]
            Self::Http2(connection) => connection.open(opening),
        }
    }
    fn probe(&self) -> bool {
        match self {
            Self::Http1(connection) => connection.probe(),
            #[cfg(feature = "http2")]
            Self::Http2(connection) => connection.probe(),
        }
    }
}

// An HTTP/1 connection retains its typed buffers and transport directions.
// Only an admitted exchange may take them; short locks protect transfer, never
// I/O.
trait Http1Exchanges<'scope>: Send + Sync {
    fn open(self: Arc<Self>, opening: Open<'scope>) -> Opening<'scope>;
    fn probe(&self) -> bool;
}
struct Codecs<R, W> {
    input: Option<ResponseReader<R>>,
    output: Option<RequestWriter<W>>,
    /// Whether the output, which the server declined, is still to end.
    ceasing: bool,
}
struct Http1Connection<'scope, R, W> {
    codecs: Mutex<Codecs<R, W>>,
    changed: Event,
    closing: AtomicBool,
    registration: MultiplexResource<Connection<'scope>>,
    queue: Weak<Queue<'scope>>,
    open: OpenFactory<'scope, R, W>,
}
impl<R: ReadableStream, W: WritableStream> Http1Connection<'_, R, W> {
    fn take(&self) -> Result<(ResponseReader<R>, RequestWriter<W>), Error> {
        let mut codecs = lock(&self.codecs);
        if self.closing.load(Ordering::Acquire) || codecs.input.is_none() || codecs.output.is_none()
        {
            return Err(Error::Closed);
        }
        Ok((codecs.input.take().unwrap(), codecs.output.take().unwrap()))
    }
    fn returned(&self) {
        if self.closing.load(Ordering::Acquire) {
            self.changed.notify(usize::MAX);
        }
    }
    /// End the output of a request whose server declined the rest of it and
    /// closes the connection, if it has been returned so, so that this side
    /// of the connection closes at once (RFC 9112 §9.5), while the response is
    /// still read. It ends within the close time, unless a forced stop ends
    /// it sooner; a close then finds the output incomplete, and neither ends
    /// it again nor, over TLS, sends `close_notify` again. Returns whether
    /// there was one.
    async fn cease_declined<C: Clock>(&self, closing: &Closing<'_, C>) -> bool {
        let declined = {
            let mut codecs = lock(&self.codecs);
            if codecs.ceasing {
                codecs.ceasing = false;
                codecs.output.take()
            } else {
                None
            }
        };
        let Some(mut output) = declined else {
            return false;
        };
        // A cancelled close stops this at once, having marked the output
        // incomplete.
        closing.within(output.cease(closing.io)).await;
        lock(&self.codecs).output = Some(output);
        self.returned();
        true
    }
    /// Wait until `stopped`, meanwhile ending a declined request's output.
    /// The output may be returned just as the connection retires, which
    /// stops the session, so the session looks once more before it returns;
    /// one returned later, as during a graceful stop, which lets the exchange
    /// finish, is ended by the close.
    async fn serve<C: Clock>(&self, stopped: impl Future<Output = ()>, closing: &Closing<'_, C>) {
        let mut stopped = pin!(stopped);
        let mut stopping = false;
        loop {
            event_listener::listener!(self.changed => listener);
            if self.cease_declined(closing).await {
                continue;
            }
            if stopping {
                return;
            }
            stopping = matches!(select(stopped.as_mut(), listener).await, Either::Left(_));
        }
    }
    async fn close<C: Clock>(&self, closing: &Closing<'_, C>) -> Result<Closed, Error> {
        self.closing.store(true, Ordering::Release);
        let (mut input, mut output) = loop {
            event_listener::listener!(self.changed => listener);
            // An exchange still reading its response may have its output
            // declined meanwhile. Ending it returns it, which wakes the
            // listener, registered first, if the input is still out.
            self.cease_declined(closing).await;
            let returned = {
                let mut codecs = lock(&self.codecs);
                if codecs.input.is_some() && codecs.output.is_some() {
                    Some((codecs.input.take().unwrap(), codecs.output.take().unwrap()))
                } else {
                    None
                }
            };
            if let Some(codecs) = returned {
                break codecs;
            }
            listener.await;
        };
        closing.close(&mut input, &mut output).await
    }
}

/// Whether a close ended the output, so that the server could read the end of
/// the stream.
enum Closed {
    /// `finish` was attempted within the close time. Over TLS it queued
    /// `close_notify`, which teardown then neither sends again nor waits for.
    Ended,
    /// The output was left as it was, because a request was cut short or a
    /// stop was forced. Over TLS, teardown must then abort, rather than send
    /// `close_notify` and wait for it.
    Abrupt,
}

/// How a connection closes: within `time` on `clock`, unless `io` is cancelled,
/// as when a stop is forced.
struct Closing<'a, C> {
    clock: &'a C,
    time: Duration,
    io: &'a Cancellation,
}
impl<C: Clock> Closing<'_, C> {
    /// End the output within the close time, so the server reads the end of
    /// the stream, over TLS `close_notify` too, then close both directions.
    /// A server that has stopped reading cannot hold the close longer: when the
    /// time passes, the transport discards what the socket has not accepted.
    /// A zero close time polls `finish` once: over plain TCP the socket's
    /// close still sends a FIN, but over TLS teardown discards the queued
    /// `close_notify` before the transmit lane can send it, so in practice
    /// none is sent.
    ///
    /// Output with a request cut short, as by an abandoned or failed exchange,
    /// and a forced stop close abruptly, leaving the output as it is: no
    /// `close_notify` is sent, and a close-delimited request cannot look
    /// complete.
    async fn close<R: ReadableStream, W: WritableStream>(
        &self,
        input: &mut ResponseReader<R>,
        output: &mut RequestWriter<W>,
    ) -> Result<Closed, Error> {
        let ends = !self.io.is_cancelled() && output.is_complete();
        if ends {
            self.within(output.finish(self.io)).await;
        }
        // Both directions close regardless of the other's result.
        let input_closed = input.close().await;
        let output_closed = output.close().await;
        input_closed?;
        output_closed?;
        Ok(if ends { Closed::Ended } else { Closed::Abrupt })
    }
}
impl<C: Clock> Closing<'_, C> {
    /// Wait for `finishing` within the close time. Zero polls it once,
    /// without a timer. A time the clock cannot represent means no bound but
    /// `io`; `timeout` would instead fail at once and end the close. A timer
    /// the clock cannot arm, as when its queue is full, likewise ends the
    /// close at once, as the time passing does: a shortage of timers closes
    /// abruptly rather than without a bound. The returned future is whichever
    /// of the three applies, built from combinators rather than an `async`
    /// body, which would hold `finishing` both as its argument and as what it
    /// awaits.
    fn within<F: Future + Send>(&self, finishing: F) -> impl Future<Output = ()> + Send {
        if self.time.is_zero() {
            Either::Left(poll_immediate(finishing).map(drop))
        } else if self.clock.now().checked_add(self.time).is_some() {
            Either::Right(Either::Left(
                self.clock.timeout(self.time, finishing).map(drop),
            ))
        } else {
            Either::Right(Either::Right(finishing.map(drop)))
        }
    }
}
impl<'scope, R: ReadableStream + 'scope, W: WritableStream + 'scope> Http1Exchanges<'scope>
    for Http1Connection<'scope, R, W>
{
    fn open(self: Arc<Self>, opening: Open<'scope>) -> Opening<'scope> {
        let (input, output) = match self.take() {
            Ok(codecs) => codecs,
            Err(error) => {
                self.registration.retire();
                opening.active.complete();
                return crate::writable::failed_open(error);
            }
        };
        let completion = ExchangeCompletion::new(
            opening.active,
            opening.pending,
            opening.cancellation.clone(),
            self.registration.clone(),
        );
        // Construct guards before the future: even dropping an unpolled open
        // returns both directions and acknowledges their retirement obligation.
        let input = Return::new(input, completion.clone(), self.clone(), false);
        let output = Return::new(output, completion, self.clone(), true);
        (self.open)(
            input,
            output,
            opening.metadata,
            opening.interim,
            opening.lifetime,
        )
    }
    fn probe(&self) -> bool {
        // Probe outside the lock: transfer is short, and the probe performs I/O.
        let viable = match self.take() {
            Ok((mut input, output)) => {
                let viable = input.probe_viable();
                {
                    let mut codecs = lock(&self.codecs);
                    codecs.input = Some(input);
                    codecs.output = Some(output);
                }
                self.returned();
                viable
            }
            Err(_) => false,
        };
        if !viable {
            self.registration.retire();
        }
        viable
    }
}
impl<'scope, R: ReadableStream + 'scope, W: WritableStream + 'scope>
    ReturnTo<'scope, ResponseReader<R>> for Http1Connection<'scope, R, W>
{
    fn give_back(
        self: Arc<Self>,
        input: ResponseReader<R>,
        mode: u8,
        completion: Arc<ExchangeCompletion<'scope>>,
    ) {
        let reusable = mode == COMPLETE && input.is_reusable();
        lock(&self.codecs).input = Some(input);
        self.returned();
        completion.returned(1, reusable, None);
    }
}
impl<'scope, R: ReadableStream + 'scope, W: WritableStream + 'scope>
    ReturnTo<'scope, RequestWriter<W>> for Http1Connection<'scope, R, W>
{
    fn give_back(
        self: Arc<Self>,
        output: RequestWriter<W>,
        mode: u8,
        completion: Arc<ExchangeCompletion<'scope>>,
    ) {
        if mode == FINALIZE {
            // The exchange's pending admission retains the queue until both directions return.
            let queue = self
                .queue
                .upgrade()
                .expect("an unfinished exchange retains its queue");
            let cancellation = completion.cancellation().clone();
            let mut owner = Return::new(output, completion, self, true);
            // The end's write is not stopped when the server declines the
            // rest: it waits only on a server that has stopped reading, which,
            // having answered that it closes the connection, closes it
            // (RFC 9112 §9.6), failing the write, or drains it, letting the
            // write finish.
            let work = Box::pin(async move {
                let result = owner
                    .value
                    .as_mut()
                    .unwrap()
                    .write(
                        &mut base_http::body::BufferList::new(),
                        Some(base_http::body::End::default()),
                        &cancellation,
                    )
                    .await;
                match result {
                    Ok(()) => owner.complete(),
                    // A transport failure leaves the response to be read.
                    Err(error) if crate::writable::is_transport(&error) => owner.fail(error.into()),
                    Err(error) => owner.report_error(error.into()),
                }
                // Failure/drop returns the poisoned writer through the guard.
            });
            // An abandoned driver drops the work, whose guard abandons the output.
            let _ = queue.push_work(work);
            return;
        }
        if mode == CEASED {
            // The server declined the rest of the request and closes the
            // connection: the output returns complete, for the session to end
            // at once (RFC 9112 §9.5), and the connection is not reused.
            {
                let mut codecs = lock(&self.codecs);
                codecs.output = Some(output);
                codecs.ceasing = true;
            }
            self.changed.notify(usize::MAX);
            completion.returned(2, false, Some(Ok(())));
            return;
        }
        let reusable = mode == COMPLETE && output.is_reusable();
        lock(&self.codecs).output = Some(output);
        self.returned();
        completion.returned(
            2,
            reusable,
            Some(if mode == COMPLETE {
                Ok(())
            } else {
                Err(Error::Abandoned)
            }),
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn session<'scope, R, W, C>(
    mut input: ResponseReader<R>,
    mut output: RequestWriter<W>,
    owner: &mut Owner<'scope>,
    build: &mut Option<MultiplexBuildPermit<Connection<'scope>>>,
    ready: &mut Option<oneshot::Sender<Result<(), Error>>>,
    cancellation: &Cancellation,
    stop: &Cancellation,
    closing: &Closing<'_, C>,
    queue: Weak<Queue<'scope>>,
) -> Result<Closed, Error>
where
    R: ReadableStream + 'scope,
    W: WritableStream + 'scope,
    C: Clock,
{
    if cancellation.is_cancelled() {
        let _ = input.close().await;
        let _ = output.close().await;
        return Err(Error::Cancelled);
    }
    // Install the selected connection before publication; no admitted caller
    // can see a connection without its codec storage. A stop closes the pool,
    // so a connection established after it can never be used: abandon it,
    // rather than wait for the call that opened it to notice the stop and
    // cancel its construction. The pool can also close between that check and
    // the commit, in which case the connection enters retirement, as a late
    // commit does. Either way the stop is not a failure of the connection, so
    // the session ends normally, and `run` reports the client closed to the
    // waiting call. Construction stays charged until `run` drops the permit.
    let registration = if stop.is_cancelled() {
        None
    } else {
        build
            .take()
            .unwrap()
            .commit(owner.connection.clone(), Admission::concurrent(0))
            .ok()
    };
    let Some(registration) = registration else {
        let closed = closing.close(&mut input, &mut output).await;
        return Ok(closed.unwrap_or(Closed::Abrupt));
    };
    owner.registration = Some(registration.clone());
    let state = Arc::new(Http1Connection {
        codecs: Mutex::new(Codecs {
            input: Some(input),
            output: Some(output),
            ceasing: false,
        }),
        changed: Event::new(),
        closing: AtomicBool::new(false),
        registration,
        queue,
        open: crate::writable::factory(),
    });
    *lock(&owner.connection.inner.selected) = Some(ClientConnection::Http1(state.clone()));
    // A registration that is already draining publishes no admission; its retirement stops the session below.
    state.registration.update(Admission::concurrent(1));
    // Construction runs one session, and reports readiness itself only if the session never does.
    let ready = ready.take().expect("a session reports readiness once");
    let _ = ready.send(Ok(()));
    // Requests acquire the retained state directly on their calling tasks;
    // the session keeps the connection until it is stopped, ending a
    // declined request's output meanwhile.
    state.serve(owner.connection.stopped(stop), closing).await;
    state.registration.retire();
    state.close(closing).await
}

/// An HTTP/2 connection's session: it reads and writes the transport,
/// publishes the peer's limit on concurrent streams as the registration's
/// admission, and drains the connection once stopped, while exchanges open
/// streams from their own tasks. A forced stop resets the streams.
#[cfg(feature = "http2")]
#[allow(clippy::too_many_arguments)]
async fn http2_session<'scope, R, W, C>(
    mut reader: R,
    mut writer: W,
    owner: &mut Owner<'scope>,
    build: &mut Option<MultiplexBuildPermit<Connection<'scope>>>,
    ready: &mut Option<oneshot::Sender<Result<(), Error>>>,
    cancellation: &Cancellation,
    stop: &Cancellation,
    closing: &Closing<'_, C>,
    options: &Options,
) -> Result<Closed, Error>
where
    R: ReadableStream + 'scope,
    W: WritableStream + 'scope,
    C: Clock,
{
    use base_http2::{Driver, Role};
    use std::task::Poll;
    if cancellation.is_cancelled() {
        let _ = reader.close().await;
        let _ = writer.close().await;
        return Err(Error::Cancelled);
    }
    // As HTTP/1's session: a stop before the commit abandons the connection.
    let registration = if stop.is_cancelled() {
        None
    } else {
        build
            .take()
            .unwrap()
            .commit(owner.connection.clone(), Admission::concurrent(0))
            .ok()
    };
    let Some(registration) = registration else {
        let _ = reader.close().await;
        let _ = writer.close().await;
        return Ok(Closed::Abrupt);
    };
    owner.registration = Some(registration.clone());
    let clock = closing.clock;
    let io = closing.io;
    let driver = Driver::new(Role::Client, options.http2.clone(), clock.now(), io);
    let exchanges =
        crate::writable::http2::Http2Exchanges::new(driver.clone(), registration.clone());
    *lock(&owner.connection.inner.selected) = Some(ClientConnection::Http2(exchanges));
    // The session publishes the driver's limit, which it assumes until the
    // peer's SETTINGS says, when it first polls.
    let mut limit = Some(0);
    let ready = ready.take().expect("a session reports readiness once");
    let _ = ready.send(Ok(()));
    let mut input = base_buffer::StreamBuffer::new();
    let (read, write) = {
        let mut reading = pin!(driver.read(&mut reader, &mut input, clock, io));
        let mut writing = pin!(driver.write(&mut writer, io));
        let mut stopping = pin!(owner.connection.stopped(stop));
        let (mut read, mut write, mut stopped) = (None, None, false);
        std::future::poll_fn(|context| {
            if !stopped && stopping.as_mut().poll(context).is_ready() {
                // Exchanges in progress complete; no more are admitted.
                stopped = true;
                registration.retire();
                driver.drain(clock.now());
            }
            if read.is_none()
                && let Poll::Ready(result) = reading.as_mut().poll(context)
            {
                read = Some(result);
            }
            while limit.is_some()
                && let Poll::Ready(current) = driver.poll_concurrency_limit(context, limit)
            {
                limit = current;
                match current {
                    Some(limit) => {
                        registration.update(Admission::concurrent(limit as usize));
                    }
                    // GOAWAY, or the connection ended.
                    None => {
                        registration.retire();
                    }
                }
            }
            if write.is_none()
                && let Poll::Ready(result) = writing.as_mut().poll(context)
            {
                write = Some(result);
            }
            match write {
                Some(_) => Poll::Ready(()),
                None => Poll::Pending,
            }
        })
        .await;
        (read, write.expect("the writer ended"))
    };
    registration.retire();
    // The exchanges have learned how the connection ended; its own end is
    // not a failure. Its output ends unless it failed or the stop was forced.
    let ends = write.is_ok() && !io.is_cancelled();
    let _ = read;
    if ends {
        closing.within(writer.finish(io)).await;
    }
    let input_closed = reader.close().await;
    let output_closed = writer.close().await;
    input_closed?;
    output_closed?;
    Ok(if ends { Closed::Ended } else { Closed::Abrupt })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Client, driver::Pending, observer::tests::ignore};
    use base_http::{Method, RequestMetadata};
    use base_scheduler_native::NativeScheduler;
    use futures_lite::future::{block_on, yield_now, zip};
    use std::{
        hint::black_box,
        io::Read,
        mem::{align_of_val, size_of_val},
        net::TcpListener,
        thread,
    };

    #[test]
    fn bounding_a_finish_by_the_close_time_holds_it_once() {
        // A finish that holds 4 KiB while it waits.
        fn finishing() -> impl Future<Output = ()> + Send {
            let held = [0_u8; 4096];
            async move {
                yield_now().await;
                black_box(&held);
            }
        }
        let scheduler = NativeScheduler::new().unwrap();
        let io = Cancellation::never();
        let closing = Closing {
            clock: &scheduler,
            time: Duration::from_secs(1),
            io: &io,
        };
        let timeout = size_of_val(&scheduler.timeout(closing.time, finishing()));
        let bounded = closing.within(finishing());
        let size = size_of_val(&bounded);
        // At most a discriminant, padded to the future's alignment, more
        // than the timeout, which holds it once.
        assert!(
            size <= timeout + align_of_val(&bounded),
            "{size} bytes for a {timeout}-byte timeout"
        );
        // Run it too, so that the finish it bounds runs.
        block_on(bounded);
        block_on(scheduler.shutdown());
    }

    #[test]
    fn opening_an_admitted_use_after_the_session_closes_fails_and_releases_it() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let peer = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut bytes = Vec::new();
            stream.read_to_end(&mut bytes).unwrap();
            assert!(bytes.is_empty());
        });
        let scheduler = NativeScheduler::new().unwrap();
        let (client, driver) =
            Client::new(&scheduler, Endpoint::new(address), Options::default()).unwrap();
        let lifetime = Cancellation::new();
        let application = async {
            let active = client
                .context
                .acquire(&Cancellation::never())
                .await
                .unwrap();
            let connection = active.clone_handle();
            let pending = Pending::new(client.queue.clone()).unwrap();
            // Another thread can close the session between admission and opening its codecs.
            lifetime.cancel();
            while lock(&connection.inner.result).is_none() {
                yield_now().await;
            }
            assert!(!connection.probe());
            let opening = Open {
                metadata: RequestMetadata::new(Method::GET),
                interim: Box::new(ignore),
                active,
                pending,
                cancellation: Cancellation::new(),
                lifetime: Cancellation::never(),
            };
            let error = connection.open(opening).await.err().unwrap();
            assert_eq!(error.to_string(), Error::Closed.to_string());
        };
        let (result, ()) = block_on(zip(driver.run(&scheduler, &lifetime), application));
        result.unwrap();
        assert_eq!(client.pool_stats().total(), 0);
        peer.join().unwrap();
        block_on(scheduler.shutdown());
    }

    #[cfg(feature = "http2")]
    #[test]
    fn probing_and_opening_an_admitted_use_after_the_http2_session_closes_fail_and_release_it() {
        use base_http_protocol::{HttpProtocols, Plaintext};
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let peer = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            // A client that never closes fails the test rather than hanging it.
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut bytes = Vec::new();
            stream.read_to_end(&mut bytes).unwrap();
            // The client sent its preface, and no request.
            assert!(bytes.starts_with(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"));
        });
        let scheduler = NativeScheduler::new().unwrap();
        let options = Options {
            protocols: HttpProtocols {
                enabled: vec![HttpProtocol::Http2],
                plaintext: Plaintext::Http2,
                require_alpn: false,
            },
            ..Default::default()
        };
        let (client, driver) = Client::new(&scheduler, Endpoint::new(address), options).unwrap();
        let lifetime = Cancellation::new();
        let application = async {
            // Until the server's SETTINGS, the client assumes the server
            // admits 100 streams, the assumed limit, so the use is admitted
            // at once.
            let active = client
                .context
                .acquire(&Cancellation::never())
                .await
                .unwrap();
            let connection = active.clone_handle();
            let pending = Pending::new(client.queue.clone()).unwrap();
            // Another thread can close the session between admission and
            // opening its stream.
            lifetime.cancel();
            while lock(&connection.inner.result).is_none() {
                yield_now().await;
            }
            // The ended connection can open no more streams.
            assert!(!connection.probe());
            let opening = Open {
                metadata: RequestMetadata::new(Method::GET),
                interim: Box::new(ignore),
                active,
                pending,
                cancellation: Cancellation::new(),
                lifetime: Cancellation::never(),
            };
            let error = connection.open(opening).await.err().unwrap();
            assert!(
                matches!(
                    &error,
                    Error::Protocol(protocol)
                        if matches!(
                            &**protocol,
                            base_http_protocol::ProtocolError::Http2(base_http2::Error::Closed)
                        )
                ),
                "{error:?}"
            );
        };
        // The timeout only bounds a broken test.
        let (result, ()) = block_on(scheduler.timeout_local(
            Duration::from_secs(15),
            zip(driver.run(&scheduler, &lifetime), application),
        ))
        .expect("the client and its driver did not finish within 15 s");
        result.unwrap();
        // The failed open released its use, so the connection retired.
        assert_eq!(client.pool_stats().total(), 0);
        peer.join().unwrap();
        block_on(scheduler.shutdown());
    }

    #[cfg(feature = "http2")]
    #[test]
    fn probing_an_http2_connection_whose_driver_ended_retires_its_registration() {
        use base_pool::{Acquisition, MultiplexPool};
        let pool = MultiplexPool::new(base_pool::Options::default()).unwrap();
        let Ok(Acquisition::Build(build)) =
            block_on(pool.acquire_or_reserve(&Cancellation::never()))
        else {
            unreachable!("an empty pool builds");
        };
        let registration = build
            .commit(Connection::new(), Admission::concurrent(1))
            .ok()
            .unwrap();
        let driver = base_http2::Driver::new(
            base_http2::Role::Client,
            base_http2::Options::default(),
            std::time::Instant::now(),
            &Cancellation::never(),
        );
        let exchanges = crate::writable::http2::Http2Exchanges::new(driver.clone(), registration);
        assert!(exchanges.probe());
        assert_eq!(pool.stats().live, 1);
        // The connection ends before its session has seen it, so only the
        // probe can retire its registration.
        driver.stop();
        assert!(!exchanges.probe());
        let stats = pool.stats();
        assert_eq!((stats.live, stats.retiring), (0, 1), "{stats:?}");
    }
}
