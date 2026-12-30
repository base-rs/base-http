// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

#![cfg(any(unix, windows))]

// Real TCP connections served through a scheduler that injects scripted accept failures and records the order in which sockets close.
use base_http_server::{Endpoint, Error, Options, SecurityFor, Statistics};
use base_scheduler::{
    BufferPoolOptions, BufferPooling, Cancellation, Clock, IoBuf, OperationError, OperationResult,
    OwnedBuffer, SocketAccept, SocketAddress, SocketClose, SocketLocalAddress, SocketOperation,
    SocketPeerAddress, SocketSetOption, SocketStreamReader, SocketStreamReading,
    SocketStreamWriter, SocketStreamWriting, TcpNoDelay,
};
use base_scheduler_native::{NativeScheduler, NativeSocket};
use futures_lite::future::block_on;
use std::{
    collections::VecDeque,
    future::Future,
    io::{self, ErrorKind, Read, Write},
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use super::support::*;

#[derive(Debug, PartialEq)]
enum Closed {
    Listener,
    Connection,
}

struct Scripted<'a> {
    inner: &'a NativeScheduler,
    // Each accept takes the next entry: an error to report, or `None` to accept a real peer. An empty script accepts real peers.
    script: Mutex<VecDeque<Option<io::Error>>>,
    closed: Mutex<Vec<Closed>>,
    // The listener's native handle, which tells it from connections.
    listener: Mutex<Option<u64>>,
    // Set when a backoff wait starts, so a peer can act during it.
    sleeping: Arc<AtomicBool>,
    // Whether each finished backoff wait was cancelled.
    sleeps: Mutex<Vec<bool>>,
    // How many more backoff waits to refuse at once, as a clock with no
    // timer free does; they are not recorded in `sleeps`.
    refused_sleep_count: AtomicUsize,
    // Report a failure after closing the listener.
    fail_listener_close: bool,
    // Set once the scheduler has closed the listener.
    listener_closed: AtomicBool,
}
// The socket's native handle, which identifies it while it is open.
#[cfg(unix)]
fn handle(socket: &NativeSocket) -> u64 {
    std::os::fd::AsRawFd::as_raw_fd(socket) as u64
}
#[cfg(windows)]
fn handle(socket: &NativeSocket) -> u64 {
    std::os::windows::io::AsRawSocket::as_raw_socket(socket)
}

impl SocketOperation for Scripted<'_> {
    type Socket = NativeSocket;
}
impl BufferPooling for Scripted<'_> {
    type Pool = <NativeScheduler as BufferPooling>::Pool;
    fn buffer_pool(&self, options: BufferPoolOptions) -> io::Result<Self::Pool> {
        self.inner.buffer_pool(options)
    }
}
impl SocketAccept for Scripted<'_> {
    async fn socket_accept(
        &self,
        socket: &NativeSocket,
        cancellation: &Cancellation,
    ) -> OperationResult<(NativeSocket, SocketAddress)> {
        cancellation.check()?;
        let next = self.script.lock().unwrap().pop_front();
        match next {
            Some(Some(error)) => Err(error.into()),
            Some(None) | None => self.inner.socket_accept(socket, cancellation).await,
        }
    }
}
impl Clock for Scripted<'_> {
    fn now(&self) -> Instant {
        self.inner.now()
    }
    async fn sleep_until(
        &self,
        deadline: Instant,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        // Backoff waits run one at a time, on the accepting task.
        let refused = self.refused_sleep_count.load(Ordering::SeqCst);
        if refused > 0 {
            self.refused_sleep_count
                .store(refused - 1, Ordering::SeqCst);
            return Err(io::Error::new(ErrorKind::WouldBlock, "worker timer queue is full").into());
        }
        self.sleeping.store(true, Ordering::SeqCst);
        let slept = self.inner.sleep_until(deadline, cancellation).await;
        let cancelled = matches!(slept, Err(OperationError::Cancelled(_)));
        self.sleeps.lock().unwrap().push(cancelled);
        slept
    }
}
impl SocketSetOption<TcpNoDelay> for Scripted<'_> {
    fn socket_set_option(
        &self,
        socket: &NativeSocket,
        option: TcpNoDelay,
        value: bool,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<()>> + Send {
        self.inner
            .socket_set_option(socket, option, value, cancellation)
    }
}
impl SocketPeerAddress for Scripted<'_> {
    fn socket_peer_address(&self, socket: &NativeSocket) -> io::Result<SocketAddress> {
        self.inner.socket_peer_address(socket)
    }
}
impl SocketLocalAddress for Scripted<'_> {
    fn socket_local_address(&self, socket: &NativeSocket) -> io::Result<SocketAddress> {
        self.inner.socket_local_address(socket)
    }
}
impl SocketClose for Scripted<'_> {
    async fn socket_close(&self, socket: NativeSocket) -> io::Result<()> {
        // A connection's peer can close first, so its peer address cannot
        // tell it from the listener.
        let closed = if *self.listener.lock().unwrap() == Some(handle(&socket)) {
            Closed::Listener
        } else {
            Closed::Connection
        };
        let listener = closed == Closed::Listener;
        self.closed.lock().unwrap().push(closed);
        self.inner.socket_close(socket).await?;
        if listener {
            self.listener_closed.store(true, Ordering::SeqCst);
        }
        if listener && self.fail_listener_close {
            return Err(io::Error::other("listener close failed"));
        }
        Ok(())
    }
    fn socket_close_submit(
        &self,
        socket: NativeSocket,
    ) -> impl Future<Output = io::Result<()>> + Send {
        self.inner.socket_close_submit(socket)
    }
}
impl<'a> SocketStreamReading for Scripted<'a> {
    fn socket_stream_reader<'scheduler>(
        &'scheduler self,
        socket: &NativeSocket,
    ) -> io::Result<impl SocketStreamReader + 'scheduler + use<'scheduler, 'a>> {
        self.inner.socket_stream_reader(socket)
    }
    fn socket_stream_reader_with_pool<'scheduler>(
        &'scheduler self,
        socket: &NativeSocket,
        pool: Self::Pool,
    ) -> io::Result<impl SocketStreamReader + 'scheduler + use<'scheduler, 'a>> {
        self.inner.socket_stream_reader_with_pool(socket, pool)
    }
}
impl<'a> SocketStreamWriting for Scripted<'a> {
    fn socket_stream_writer<'scheduler>(
        &'scheduler self,
        socket: &NativeSocket,
    ) -> io::Result<impl SocketStreamWriter<Buffer = OwnedBuffer> + 'scheduler + use<'scheduler, 'a>>
    {
        self.inner.socket_stream_writer(socket)
    }
    fn socket_stream_writer_with_buffer<'scheduler, B: IoBuf>(
        &'scheduler self,
        socket: &NativeSocket,
    ) -> io::Result<impl SocketStreamWriter<Buffer = B> + 'scheduler + use<'scheduler, 'a, B>> {
        self.inner.socket_stream_writer_with_buffer::<B>(socket)
    }
}

#[cfg(unix)]
fn os_error(unix: i32, _windows: i32) -> io::Error {
    io::Error::from_raw_os_error(unix)
}

#[cfg(windows)]
fn os_error(_unix: i32, windows: i32) -> io::Error {
    io::Error::from_raw_os_error(windows)
}

// The process has no free descriptor for the accepted peer.
fn too_many_open_files() -> io::Error {
    #[cfg(unix)]
    let unix = libc::EMFILE;
    #[cfg(not(unix))]
    let unix = 0;
    os_error(unix, 10024)
}

fn exchange_then_cancel(address: SocketAddr, cancellation: Cancellation) -> Vec<u8> {
    let mut peer = connect(address);
    peer.get_mut()
        .write_all(b"GET / HTTP/1.1\r\nHost: example\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut response = Vec::new();
    let read = peer.read_to_end(&mut response);
    cancellation.cancel();
    read.unwrap();
    response
}

struct Served<T> {
    result: Result<Statistics, Error>,
    peer: T,
    closed: Vec<Closed>,
    sleeps: Vec<bool>,
    // Whether the scheduler closed the listener, which the tests check here
    // rather than by connecting to its freed port, which another test may
    // have bound since.
    listener_closed: bool,
}

// Serve the listener through the script while `peer` runs on another thread with the server's address, its cancellation and a flag set once a backoff wait starts.
fn serve_scripted<T: Send + 'static>(
    script: impl IntoIterator<Item = Option<io::Error>>,
    fail_listener_close: bool,
    peer: impl FnOnce(SocketAddr, Cancellation, Arc<AtomicBool>) -> T + Send + 'static,
) -> Served<T> {
    // These tests order closes against cancellation, so connections close at once rather than linger for their client.
    let options = Options {
        close_time: Duration::ZERO,
        ..Options::default()
    };
    serve_scripted_with(script, fail_listener_close, 0, peer, &options, |endpoint| {
        endpoint
    })
}

// As `serve_scripted`, refusing the first `refused_sleep_count` backoff waits, with the given options and the endpoint's security chosen by `secure`.
fn serve_scripted_with<T: Send + 'static, Sec: for<'a> SecurityFor<Scripted<'a>>>(
    script: impl IntoIterator<Item = Option<io::Error>>,
    fail_listener_close: bool,
    refused_sleep_count: usize,
    peer: impl FnOnce(SocketAddr, Cancellation, Arc<AtomicBool>) -> T + Send + 'static,
    options: &Options,
    secure: impl FnOnce(Endpoint<NativeSocket>) -> Endpoint<NativeSocket, Sec>,
) -> Served<T> {
    let scheduler = scheduler();
    let sleeping = Arc::new(AtomicBool::new(false));
    let scripted = Scripted {
        inner: &scheduler,
        script: Mutex::new(script.into_iter().collect()),
        closed: Mutex::default(),
        listener: Mutex::default(),
        sleeping: sleeping.clone(),
        sleeps: Mutex::default(),
        refused_sleep_count: AtomicUsize::new(refused_sleep_count),
        fail_listener_close,
        listener_closed: AtomicBool::new(false),
    };
    let (result, peer) = block_on(async {
        let (listener, address) = listener(&scheduler).await;
        *scripted.listener.lock().unwrap() = Some(handle(&listener));
        let cancellation = Cancellation::new();
        let peer = {
            let cancellation = cancellation.clone();
            std::thread::spawn(move || peer(address, cancellation, sleeping))
        };
        let result =
            base_http_server::Server::new(&Hello, secure(Endpoint::new(listener)), options)
                .run(&scripted, &cancellation)
                .await;
        let peer = peer.join().unwrap();
        (result, peer)
    });
    block_on(scheduler.shutdown());
    Served {
        result,
        peer,
        closed: scripted.closed.into_inner().unwrap(),
        sleeps: scripted.sleeps.into_inner().unwrap(),
        listener_closed: scripted.listener_closed.into_inner(),
    }
}

// Exchange one request over a new connection, then cancel the server.
fn exchange(address: SocketAddr, cancellation: Cancellation, _: Arc<AtomicBool>) -> Vec<u8> {
    exchange_then_cancel(address, cancellation)
}

#[test]
fn transient_accept_errors_are_survived_and_counted() {
    #[cfg(unix)]
    let protocol = io::Error::from_raw_os_error(libc::EPROTO);
    #[cfg(not(unix))]
    let protocol = io::Error::from(ErrorKind::Interrupted);
    let started = Instant::now();
    let served = serve_scripted(
        [
            Some(io::Error::from(ErrorKind::ConnectionAborted)),
            Some(too_many_open_files()),
            Some(io::Error::from(ErrorKind::ConnectionReset)),
            Some(protocol),
        ],
        false,
        exchange,
    );
    let statistics = served.result.unwrap();
    assert!(served.peer.ends_with(b"\r\n\r\nhello"));
    assert_eq!(statistics.connections, 1);
    assert_eq!(statistics.requests, 1);
    assert_eq!(statistics.failed_connections, 0);
    assert_eq!(statistics.accept_errors, 4);
    assert_eq!(statistics.resource_exhaustion_stalls, 1);
    assert_eq!(statistics.connection_limit_stalls, 0);
    // Only descriptor exhaustion paused acceptance, for the whole backoff.
    assert_eq!(served.sleeps, [false]);
    assert!(started.elapsed() >= Duration::from_millis(100));
    assert_eq!(served.closed, [Closed::Connection, Closed::Listener]);
    assert!(served.listener_closed);
}

#[test]
fn persistent_per_peer_accept_errors_back_off_instead_of_spinning() {
    let script = (0..40).map(|_| Some(io::Error::from(ErrorKind::ConnectionAborted)));
    let served = serve_scripted(script, false, exchange);
    let statistics = served.result.unwrap();
    assert!(served.peer.ends_with(b"\r\n\r\nhello"));
    assert_eq!((statistics.connections, statistics.requests), (1, 1));
    assert_eq!(statistics.accept_errors, 40);
    // Per-peer failures back off without counting as resource exhaustion.
    assert_eq!(statistics.resource_exhaustion_stalls, 0);
    // Each run of 17 consecutive failures ends in one backoff.
    assert_eq!(served.sleeps, [false, false]);
}

#[test]
fn connections_progress_during_an_accept_backoff() {
    // After the first peer, every accept reports exhaustion for far longer than the test runs.
    let script = std::iter::once(None).chain((0..1000).map(|_| Some(too_many_open_files())));
    let served = serve_scripted(script, false, exchange);
    let statistics = served.result.unwrap();
    assert!(served.peer.ends_with(b"\r\n\r\nhello"));
    assert_eq!((statistics.connections, statistics.requests), (1, 1));
    assert!(statistics.accept_errors >= 1);
    // However many attempts fail, one exhaustion is one stall.
    assert_eq!(statistics.resource_exhaustion_stalls, 1);
    // The connection completed before cancellation, so it closed first here.
    assert_eq!(served.closed, [Closed::Connection, Closed::Listener]);
    assert!(served.listener_closed);
}

// A backoff wait whose clock has no timer free, as when every connection
// holds one, is not a reason to stop accepting: the accept is retried once
// the scheduler has run its other work.
#[test]
fn a_backoff_without_a_timer_retries_rather_than_stopping_the_listener() {
    let script = [Some(too_many_open_files()), Some(too_many_open_files())];
    let options = Options {
        close_time: Duration::ZERO,
        ..Options::default()
    };
    let served = serve_scripted_with(script, false, 1, exchange, &options, |endpoint| endpoint);
    let statistics = served.result.unwrap();
    assert!(served.peer.ends_with(b"\r\n\r\nhello"));
    assert_eq!((statistics.connections, statistics.requests), (1, 1));
    assert_eq!(statistics.accept_errors, 2);
    assert_eq!(statistics.resource_exhaustion_stalls, 1);
    // The second exhaustion waited, its clock having a timer again.
    assert_eq!(served.sleeps, [false]);
}

#[test]
fn cancellation_interrupts_an_accept_backoff() {
    let script = (0..1000).map(|_| Some(too_many_open_files()));
    let served = serve_scripted(script, false, |_, cancellation, sleeping| {
        let started = Instant::now();
        while !sleeping.load(Ordering::SeqCst) {
            assert!(started.elapsed() < Duration::from_secs(5));
            std::thread::sleep(Duration::from_millis(1));
        }
        cancellation.cancel();
    });
    let statistics = served.result.unwrap();
    assert_eq!(statistics.connections, 0);
    assert_eq!(statistics.accept_errors, served.sleeps.len() as u64);
    assert_eq!(statistics.resource_exhaustion_stalls, 1);
    // The wait in progress at cancellation ended early rather than expiring.
    assert_eq!(served.sleeps.last(), Some(&true));
    assert_eq!(served.closed, [Closed::Listener]);
    assert!(served.listener_closed);
}

// What a scripted peer does before it cancels the server.
#[derive(Clone, Copy)]
enum Step {
    // Open this many connections, then send one request on each and read every response, so that every one is queued before the server can finish any.
    Exchange(usize),
    // Pause, so that the server records its last completions before it is cancelled.
    Quiet,
}

fn steps(
    steps: &'static [Step],
) -> impl FnOnce(SocketAddr, Cancellation, Arc<AtomicBool>) -> Vec<Vec<u8>> {
    move |address, cancellation, _| {
        let mut responses = Vec::new();
        for step in steps {
            match *step {
                Step::Exchange(count) => {
                    let mut peers: Vec<_> = (0..count).map(|_| connect(address)).collect();
                    for peer in &mut peers {
                        peer.get_mut()
                            .write_all(
                                b"GET / HTTP/1.1\r\nHost: example\r\nConnection: close\r\n\r\n",
                            )
                            .unwrap();
                    }
                    for peer in &mut peers {
                        let mut response = Vec::new();
                        peer.read_to_end(&mut response).unwrap();
                        responses.push(response);
                    }
                }
                Step::Quiet => std::thread::sleep(Duration::from_millis(500)),
            }
        }
        cancellation.cancel();
        responses
    }
}

// The events a closure emits on this thread, as each one's level, message and other fields.
#[cfg(feature = "tracing")]
fn events<T>(body: impl FnOnce() -> T) -> (T, Vec<capture::Event>) {
    let capture = capture::Capture::default();
    let events = capture.events.clone();
    let result = tracing::subscriber::with_default(capture, body);
    let events = std::mem::take(&mut *events.lock().unwrap());
    (result, events)
}

#[cfg(not(feature = "tracing"))]
fn events<T>(body: impl FnOnce() -> T) -> (T, ()) {
    (body(), ())
}

#[cfg(feature = "tracing")]
mod capture {
    use std::sync::{Arc, Mutex};
    use tracing::{
        Level, Metadata, Subscriber,
        field::{Field, Visit},
        span,
    };

    #[derive(Debug, PartialEq)]
    pub struct Event {
        pub level: Level,
        pub message: String,
        pub fields: Vec<(&'static str, String)>,
    }

    #[derive(Default)]
    pub struct Capture {
        pub events: Arc<Mutex<Vec<Event>>>,
    }

    struct Fields<'a>(&'a mut Event);
    impl Visit for Fields<'_> {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.0.message = format!("{value:?}");
            } else {
                self.0.fields.push((field.name(), format!("{value:?}")));
            }
        }
    }

    impl Subscriber for Capture {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.target().starts_with("base_http_server")
        }
        fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
            span::Id::from_u64(1)
        }
        fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
        fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut captured = Event {
                level: *event.metadata().level(),
                message: String::new(),
                fields: Vec::new(),
            };
            event.record(&mut Fields(&mut captured));
            self.events.lock().unwrap().push(captured);
        }
        fn enter(&self, _: &span::Id) {}
        fn exit(&self, _: &span::Id) {}
    }
}

#[test]
fn a_stall_for_resource_exhaustion_lasts_until_an_accept_succeeds() {
    use Step::*;
    // Each step queues two peers. After the first is accepted, exhaustion for two attempts is one stall, which the second peer's acceptance ends; after the third peer, exhaustion and the fourth are another.
    let script = [
        None,
        Some(too_many_open_files()),
        Some(too_many_open_files()),
        None,
        None,
        Some(too_many_open_files()),
        None,
    ];
    let peer = steps(&[Exchange(2), Exchange(2)]);
    let (served, events) = events(|| serve_scripted(script, false, peer));
    let statistics = served.result.unwrap();
    assert_eq!(served.peer.len(), 4);
    assert!(
        served
            .peer
            .iter()
            .all(|response| response.ends_with(b"\r\n\r\nhello"))
    );
    assert_eq!((statistics.connections, statistics.requests), (4, 4));
    assert_eq!(statistics.accept_errors, 3);
    assert_eq!(statistics.resource_exhaustion_stalls, 2);
    assert_eq!(statistics.connection_limit_stalls, 0);
    #[cfg(feature = "tracing")]
    {
        use tracing::Level;
        let began = capture::Event {
            level: Level::WARN,
            message: "acceptance backing off: accepting failed for lack of descriptors, buffers or memory; pending connections wait in the listen backlog".into(),
            fields: vec![("error", too_many_open_files().to_string())],
        };
        let ended = capture::Event {
            level: Level::DEBUG,
            message: "resource exhaustion stall ended: an accept succeeded".into(),
            fields: Vec::new(),
        };
        assert_eq!(
            events.iter().collect::<Vec<_>>(),
            [&began, &ended, &began, &ended]
        );
    }
    #[cfg(not(feature = "tracing"))]
    let () = events;
}

// Serve `peer` with a connection count limit of `limit`.
fn serve_limited(
    limit: usize,
    peer: impl FnOnce(SocketAddr, Cancellation, Arc<AtomicBool>) -> Vec<Vec<u8>> + Send + 'static,
) -> (Statistics, Vec<Vec<u8>>) {
    let options = Options {
        close_time: Duration::ZERO,
        connection_count_limit: limit,
        ..Options::default()
    };
    let served = serve_scripted_with([], false, 0, peer, &options, |endpoint| endpoint);
    (served.result.unwrap(), served.peer)
}

// The warning on reaching `limit` and the debug event on catching up after it.
#[cfg(feature = "tracing")]
fn limit_events(limit: usize) -> (capture::Event, capture::Event) {
    use tracing::Level;
    let fields = vec![("connection_count_limit", limit.to_string())];
    let reached = capture::Event {
        level: Level::WARN,
        message: "acceptance stopped at the connection count limit; new connections wait in the listen backlog until a connection closes".into(),
        fields: fields.clone(),
    };
    let caught_up = capture::Event {
        level: Level::DEBUG,
        message:
            "connection count limit stall ended: connections fell to seven eighths of the limit"
                .into(),
        fields,
    };
    (reached, caught_up)
}

#[test]
fn a_server_held_at_its_connection_count_limit_stalls_once() {
    use Step::*;
    // Forty queued peers against a limit of sixteen keep the server at fifteen or sixteen connections until all are accepted, then it falls to fourteen, seven eighths of its limit.
    let ((statistics, responses), events) =
        events(|| serve_limited(16, steps(&[Exchange(40), Quiet])));
    assert_eq!(responses.len(), 40);
    assert!(
        responses
            .iter()
            .all(|response| response.ends_with(b"\r\n\r\nhello"))
    );
    assert_eq!((statistics.connections, statistics.requests), (40, 40));
    assert_eq!(statistics.connection_limit_stalls, 1);
    assert_eq!(statistics.resource_exhaustion_stalls, 0);
    #[cfg(feature = "tracing")]
    {
        let (reached, caught_up) = limit_events(16);
        assert_eq!(events.iter().collect::<Vec<_>>(), [&reached, &caught_up]);
    }
    #[cfg(not(feature = "tracing"))]
    let () = events;
}

#[test]
fn a_server_whose_connections_fall_stalls_again_at_its_connection_count_limit() {
    use Step::*;
    // At a limit of one, seven eighths of it is no connection, so each connection is a stall.
    let peer = steps(&[Exchange(1), Exchange(1), Quiet]);
    let ((statistics, responses), events) = events(|| serve_limited(1, peer));
    assert_eq!(responses.len(), 2);
    assert_eq!((statistics.connections, statistics.requests), (2, 2));
    assert_eq!(statistics.connection_limit_stalls, 2);
    #[cfg(feature = "tracing")]
    {
        let (reached, caught_up) = limit_events(1);
        assert_eq!(
            events.iter().collect::<Vec<_>>(),
            [&reached, &caught_up, &reached, &caught_up]
        );
    }
    #[cfg(not(feature = "tracing"))]
    let () = events;
}

#[test]
fn a_fatal_accept_error_closes_the_listener_before_draining_connections() {
    let served = serve_scripted(
        [None, Some(io::Error::from(ErrorKind::InvalidInput))],
        false,
        |address, _, _| {
            // Hold an idle connection open until the server drains it.
            let mut peer = connect(address);
            let mut response = Vec::new();
            peer.read_to_end(&mut response).unwrap();
            response
        },
    );
    let error = served.result.unwrap_err();
    assert_eq!(error.to_string(), "HTTP/1 connection I/O failed");
    let source = std::error::Error::source(&error).unwrap();
    assert_eq!(source.to_string(), "invalid input parameter");
    assert!(served.peer.is_empty());
    assert_eq!(served.closed, [Closed::Listener, Closed::Connection]);
    assert!(served.listener_closed);
}

#[test]
fn a_fatal_accept_error_is_reported_in_preference_to_a_listener_close_failure() {
    let served = serve_scripted(
        [Some(io::Error::from(ErrorKind::InvalidInput))],
        true,
        |_, _, _| {},
    );
    let error = served.result.unwrap_err();
    let source = std::error::Error::source(&error).unwrap();
    assert_eq!(source.to_string(), "invalid input parameter");
    assert_eq!(served.closed, [Closed::Listener]);
    assert!(served.listener_closed);
}

#[test]
fn a_listener_close_failure_is_reported_after_cancellation() {
    let served = serve_scripted([], true, |_, cancellation, _| cancellation.cancel());
    let error = served.result.unwrap_err();
    assert_eq!(error.to_string(), "HTTP server I/O failed");
    let source = std::error::Error::source(&error).unwrap();
    assert_eq!(source.to_string(), "listener close failed");
    assert!(served.listener_closed);
}

#[test]
fn an_acceptor_that_refuses_the_enabled_protocols_fails_the_server_and_closes_its_listener() {
    // A resolver needs no certificate, and no handshake happens.
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_cert_resolver(Arc::new(rustls::server::ResolvesServerCertUsingSni::new()));
    let acceptor = base_endpoint::tls::Acceptor::from_rustls(Arc::new(config));
    // So many identifiers, each short, exceed the ALPN list's encoded limit.
    let options = Options {
        protocols: base_http_protocol::HttpProtocols {
            enabled: vec![base_http_protocol::HttpProtocol::Http1; 1000],
            ..Default::default()
        },
        ..Default::default()
    };
    // Should the server accept instead, cancel it later, so that the test fails rather than waits.
    let fallback = |_, cancellation: Cancellation, _| {
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(10));
            cancellation.cancel();
        });
    };
    let served = serve_scripted_with([], false, 0, fallback, &options, |endpoint| {
        endpoint.with_tls(acceptor)
    });
    let error = served.result.unwrap_err();
    assert_eq!(
        error.to_string(),
        "the TLS acceptor refused the enabled protocols' ALPN identifiers"
    );
    let source = std::error::Error::source(&error).unwrap();
    assert_eq!(source.to_string(), "the ALPN protocol list is too long");
    assert!(matches!(&error, Error::Alpn(source) if source.kind() == ErrorKind::InvalidInput));
    assert_eq!(served.closed, [Closed::Listener]);
    assert!(served.listener_closed);
}
