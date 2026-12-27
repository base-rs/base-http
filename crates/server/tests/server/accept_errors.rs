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
        atomic::{AtomicBool, Ordering},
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
    serve_scripted_with(script, fail_listener_close, peer, &options, |endpoint| {
        endpoint
    })
}

// As `serve_scripted`, with the given options and the endpoint's security chosen by `secure`.
fn serve_scripted_with<T: Send + 'static, Sec: for<'a> SecurityFor<Scripted<'a>>>(
    script: impl IntoIterator<Item = Option<io::Error>>,
    fail_listener_close: bool,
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
    // The connection completed before cancellation, so it closed first here.
    assert_eq!(served.closed, [Closed::Connection, Closed::Listener]);
    assert!(served.listener_closed);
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
    // The wait in progress at cancellation ended early rather than expiring.
    assert_eq!(served.sleeps.last(), Some(&true));
    assert_eq!(served.closed, [Closed::Listener]);
    assert!(served.listener_closed);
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
    let served = serve_scripted_with([], false, fallback, &options, |endpoint| {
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
