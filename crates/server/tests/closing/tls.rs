// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_endpoint::tls::{Acceptor, TlsAccept};
use base_http::{
    Request, Response, Status,
    body::{self, BufferList, BufferedBody, ReadableBody},
};
use base_http_protocol::{HttpProtocols, NegotiationError};
use base_http_server::{Error, Handler, Options, ServerContext};
use base_scheduler::{
    BufferPoolOptions, BufferPooling, Cancellation, Clock, IoBuf, IoBufSequence, OperationError,
    OperationResult, OwnedBuffer, SocketAccept, SocketAddress, SocketClose, SocketLocalAddress,
    SocketOperation, SocketPeerAddress, SocketSendFlags, SocketStreamReader, SocketStreamReading,
    SocketStreamWriter, SocketStreamWriting,
};
use base_scheduler_native::{NativeScheduler, NativeSocket};
use futures_lite::future::block_on;
use rustls::{
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, StreamOwned,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{
    future::Future,
    io::{self, BufReader, IoSlice, Read, Write},
    net::TcpStream,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use super::support::*;

// A fixed self-signed identity for `localhost`, valid from 2026 until 2126.
const CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----
MIIBljCCATygAwIBAgIUAO/XbmZ+owyWoSE4TWZKstkfpjowCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MDEwMTAwMDAwMFoYDzIxMjYwMTAx
MDAwMDAwWjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAQhX1uZCLbVkz07BDBiB0XAww/P8Py3NfEPtuvU9sSW8xh0hghwu/Mo
4yw4X66HHBFcbV0t82Tn9Joeg2FEY1coo2owaDAdBgNVHQ4EFgQUMnX6feDhfc11
pTKQt/9yRHM6is4wDAYDVR0TAQH/BAIwADAUBgNVHREEDTALgglsb2NhbGhvc3Qw
DgYDVR0PAQH/BAQDAgeAMBMGA1UdJQQMMAoGCCsGAQUFBwMBMAoGCCqGSM49BAMC
A0gAMEUCIQC6pOXK8IC7h5Are9PQhyVoSPXEw6v8Q2+iEhhi6QileAIgch0brvvw
U3MGwFZgYTuE5aSl7XypIT84TAiPpxEoLbU=
-----END CERTIFICATE-----
";

const PRIVATE_KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgOmzuHrKbm9iurYfL
MYXhHbI9MTwEhIB1FhDYIDdEp1qhRANCAAQhX1uZCLbVkz07BDBiB0XAww/P8Py3
NfEPtuvU9sSW8xh0hghwu/Mo4yw4X66HHBFcbV0t82Tn9Joeg2FEY1co
-----END PRIVATE KEY-----
";

type Peer = StreamOwned<ClientConnection, TcpStream>;

// Named rather than taken from the process, whose default a build with two crypto providers cannot choose.
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

fn server_config(alpn: Vec<Vec<u8>>) -> Arc<ServerConfig> {
    let certificate = CertificateDer::from_pem_slice(CERTIFICATE.as_bytes()).unwrap();
    let key = PrivateKeyDer::from_pem_slice(PRIVATE_KEY.as_bytes()).unwrap();
    let mut config = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();
    config.alpn_protocols = alpn;
    Arc::new(config)
}

// Connect and complete a handshake offering the given application protocols.
fn handshake(address: std::net::SocketAddr, alpn: Vec<Vec<u8>>) -> Peer {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(CERTIFICATE.as_bytes()).unwrap())
        .unwrap();
    let mut config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = alpn;
    let connection =
        ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap();
    let mut peer = StreamOwned::new(connection, connect(address).into_inner());
    while peer.conn.is_handshaking() {
        peer.conn.complete_io(&mut peer.sock).unwrap();
    }
    peer
}

// Wait until the server has completed the handshake as well. The client
// completes first, on sending its Finished, which the server may not yet have
// read, so a stop at that point abandons the handshake. The server sends its
// session tickets once it has read the client's Finished, after which its
// handshake no longer waits on anything that a stop could abandon.
fn accepted(peer: &mut Peer) {
    while peer.conn.tls13_tickets_received() == 0 {
        assert_ne!(peer.conn.read_tls(&mut peer.sock).unwrap(), 0);
        peer.conn.process_new_packets().unwrap();
    }
}

// Accept one TLS connection and serve it directly with `handler`, with the
// server configured by the caller, returning the connection's result, how long
// serving took, and the peer's result.
fn tls_connection<H, T: Send + 'static>(
    handler: &H,
    config: Arc<ServerConfig>,
    options: Options,
    client_alpn: Vec<Vec<u8>>,
    peer: impl FnOnce(Peer) -> T + Send + 'static,
) -> (Result<u64, Error>, Duration, T)
where
    H: for<'h> Handler<'h, ServerContext>,
{
    let scheduler = scheduler();
    let result = block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let cancellation = Cancellation::new();
        let peer = std::thread::spawn(move || peer(handshake(address, client_alpn)));
        let (socket, _) = scheduler
            .socket_accept(&listener, &cancellation)
            .await
            .unwrap();
        scheduler.socket_close(listener).await.unwrap();
        let connection = Acceptor::from_rustls(config)
            .accept(&scheduler, socket, &cancellation)
            .await
            .unwrap();
        let started = Instant::now();
        let served = base_http_server::serve_tls_connection(
            &scheduler,
            connection,
            handler,
            &options,
            &cancellation,
        )
        .await;
        let elapsed = started.elapsed();
        (served, elapsed, peer.join().unwrap())
    });
    block_on(scheduler.shutdown());
    result
}

// A rejected connection is aborted after the handshake without HTTP output.
fn rejected(mut peer: Peer) {
    let mut received = Vec::new();
    let _ = peer.read_to_end(&mut received);
    assert!(received.is_empty(), "{received:?}");
}

struct Hello;
impl<'h> Handler<'h, ServerContext> for Hello {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        context: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, io::Error> {
        let scheme = request
            .scheme
            .as_deref()
            .unwrap_or_default()
            .as_bytes()
            .to_vec();
        let mut response = Response::new(Status::OK, BufferedBody::from(scheme));
        let peer = context.peer();
        let address = peer.address().unwrap().to_string();
        response.fields.add("x-peer", address.as_str()).unwrap();
        let encrypted = peer.is_encrypted().to_string();
        response
            .fields
            .add("x-encrypted", encrypted.as_str())
            .unwrap();
        let protocol = peer.application_protocol().unwrap_or(b"none");
        response.fields.add("x-protocol", protocol).unwrap();
        Ok(response)
    }
}

#[test]
fn negotiated_http1_serves_https_requests_on_an_accepted_connection() {
    let protocols = HttpProtocols {
        require_alpn: true,
        ..Default::default()
    };
    let options = Options {
        protocols: protocols.clone(),
        ..Default::default()
    };
    let (served, _, (negotiated, response)) = tls_connection(
        &Hello,
        server_config(protocols.alpn_protocols(base_http_server::ENGINES)),
        options,
        protocols.alpn_protocols(base_http_server::ENGINES),
        |mut peer| {
            let negotiated = peer.conn.alpn_protocol().map(<[u8]>::to_vec);
            let local = peer.sock.local_addr().unwrap().to_string();
            peer.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .unwrap();
            let mut peer = BufReader::new(peer);
            let response = head(&mut peer);
            assert_eq!(response.status, 200);
            // The handler's context reports this connection.
            assert_eq!(response.get("x-peer"), Some(local.as_str()));
            assert_eq!(response.get("x-encrypted"), Some("true"));
            assert_eq!(response.get("x-protocol"), Some("http/1.1"));
            let (data, _) = body(&mut peer, &response);
            assert_eq!(peer.read(&mut [0]).unwrap(), 0);
            (negotiated, data)
        },
    );
    assert_eq!(served.unwrap(), 1);
    assert_eq!(negotiated.as_deref(), Some(b"http/1.1".as_slice()));
    assert_eq!(response, b"https");
}

#[test]
fn missing_alpn_is_rejected_when_negotiation_is_required() {
    let protocols = HttpProtocols {
        require_alpn: true,
        ..Default::default()
    };
    let options = Options {
        protocols: protocols.clone(),
        ..Default::default()
    };
    let (served, _, ()) = tls_connection(
        &Hello,
        server_config(protocols.alpn_protocols(base_http_server::ENGINES)),
        options,
        Vec::new(),
        rejected,
    );
    let error = served.unwrap_err();
    assert!(matches!(
        error,
        Error::Negotiation(NegotiationError::Missing)
    ));
    assert_eq!(
        error.to_string(),
        "HTTP application protocol was not negotiated"
    );
}

#[test]
fn unsupported_negotiated_protocol_is_never_served_as_http1() {
    let (served, _, ()) = tls_connection(
        &Hello,
        server_config(vec![b"h2".to_vec()]),
        Options::default(),
        vec![b"h2".to_vec()],
        rejected,
    );
    let error = served.unwrap_err();
    assert!(matches!(
        &error,
        Error::Negotiation(NegotiationError::Unsupported(name)) if name == b"h2"
    ));
    assert_eq!(
        error.to_string(),
        "unsupported HTTP application protocol: \"h2\""
    );
}

#[test]
fn invalid_http1_options_reject_a_negotiated_connection() {
    let options = Options {
        http1: base_http1::Options {
            read_size: 0,
            ..Default::default()
        },
        ..Default::default()
    };
    let (served, _, ()) = tls_connection(
        &Hello,
        server_config(HttpProtocols::default().alpn_protocols(base_http_server::ENGINES)),
        options,
        HttpProtocols::default().alpn_protocols(base_http_server::ENGINES),
        rejected,
    );
    assert!(matches!(
        served,
        Err(Error::Protocol(base_http_protocol::ProtocolError::Http1(
            base_http1::Error::Invalid(_)
        )))
    ));
}

#[test]
fn listener_counts_a_connection_without_required_alpn_as_failed() {
    let scheduler = scheduler();
    block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let cancellation = Cancellation::new();
        let peer_cancel = cancellation.clone();
        let peer = std::thread::spawn(move || {
            let result = std::panic::catch_unwind(|| {
                rejected(handshake(address, Vec::new()));
                let mut peer = handshake(
                    address,
                    HttpProtocols::default().alpn_protocols(base_http_server::ENGINES),
                );
                peer.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .unwrap();
                let mut peer = BufReader::new(peer);
                let response = head(&mut peer);
                assert_eq!(body(&mut peer, &response).0, b"https");
                assert_eq!(peer.read(&mut [0]).unwrap(), 0);
            });
            peer_cancel.cancel();
            result
        });
        let options = Options {
            protocols: HttpProtocols {
                require_alpn: true,
                ..Default::default()
            },
            ..Default::default()
        };
        // The listener replaces any configured ALPN list with the enabled protocols.
        let statistics = base_http_server::Server::new(
            &Hello,
            base_http_server::Endpoint::new(listener)
                .with_tls(Acceptor::from_rustls(server_config(vec![b"h2".to_vec()]))),
            &options,
        )
        .run(&scheduler, &cancellation)
        .await
        .unwrap();
        peer.join().unwrap().unwrap();
        assert_eq!(statistics.connections, 2);
        assert_eq!(statistics.requests, 1);
        assert_eq!(statistics.failed_connections, 1);
    });
    block_on(scheduler.shutdown());
}

#[test]
fn listener_counts_a_failed_handshake_as_a_failed_connection() {
    let scheduler = scheduler();
    block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let cancellation = Cancellation::new();
        let peer_cancel = cancellation.clone();
        let peer = std::thread::spawn(move || {
            let result = std::panic::catch_unwind(|| {
                // Plain HTTP is no TLS record, so the handshake fails.
                let mut socket = std::net::TcpStream::connect(address).unwrap();
                socket
                    .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    .unwrap();
                let mut rest = Vec::new();
                let _ = socket.read_to_end(&mut rest);
            });
            peer_cancel.cancel();
            result
        });
        let statistics = base_http_server::Server::new(
            &Hello,
            base_http_server::Endpoint::new(listener)
                .with_tls(Acceptor::from_rustls(server_config(Vec::new()))),
            &Options::default(),
        )
        .run(&scheduler, &cancellation)
        .await
        .unwrap();
        peer.join().unwrap().unwrap();
        assert_eq!(statistics.connections, 1);
        assert_eq!(statistics.requests, 0);
        assert_eq!(statistics.failed_connections, 1);
    });
    block_on(scheduler.shutdown());
}

// Reports that a request has started, then answers once `release` is cancelled.
struct Gated {
    started: std::sync::Mutex<std::sync::mpsc::Sender<()>>,
    release: Cancellation,
}

impl<'h> Handler<'h, ServerContext> for Gated {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        _: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, io::Error> {
        self.started.lock().unwrap().send(()).unwrap();
        self.release.cancelled().await;
        Ok(Response::new(
            Status::OK,
            BufferedBody::from(b"done".to_vec()),
        ))
    }
}

#[test]
fn a_stop_finishes_an_https_exchange_in_progress_and_closes_idle_connections_with_close_notify() {
    let scheduler = scheduler();
    let (started, started_receiver) = std::sync::mpsc::channel();
    let handler = Gated {
        started: std::sync::Mutex::new(started),
        release: Cancellation::new(),
    };
    block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let cancellation = Cancellation::new();
        let peer = {
            let (cancellation, release) = (cancellation.clone(), handler.release.clone());
            std::thread::spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let alpn = HttpProtocols::default().alpn_protocols(base_http_server::ENGINES);
                    let mut idle = handshake(address, alpn.clone());
                    // The connection is idle, rather than still in its handshake, when the stop arrives.
                    accepted(&mut idle);
                    let mut slow = handshake(address, alpn);
                    slow.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                        .unwrap();
                    started_receiver.recv().unwrap();
                    assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
                    // A clean close, with close_notify, reads as the end of the stream.
                    assert_eq!(idle.read(&mut [0]).unwrap(), 0);
                    release.cancel();
                    let mut slow = BufReader::new(slow);
                    let response = head(&mut slow);
                    assert_eq!(response.get("connection"), Some("close"));
                    assert_eq!(body(&mut slow, &response).0, b"done");
                    assert_eq!(slow.read(&mut [0]).unwrap(), 0);
                }));
                // A failing peer forces the server and releases the handler, so the test fails rather than waits.
                if result.is_err() {
                    cancellation.cancel();
                    release.cancel();
                }
                result
            })
        };
        let options = Options::default();
        let statistics = base_http_server::Server::new(
            &handler,
            base_http_server::Endpoint::new(listener)
                .with_tls(Acceptor::from_rustls(server_config(Vec::new()))),
            &options,
        )
        .run(&scheduler, &cancellation)
        .await
        .unwrap();
        peer.join()
            .unwrap()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        assert_eq!(statistics.requests, 1);
        assert_eq!(statistics.failed_connections, 0);
        assert_eq!(statistics.forced_connections, 0);
    });
    block_on(scheduler.shutdown());
}

#[test]
fn a_request_already_sent_over_tls_when_the_stop_arrives_is_served() {
    let scheduler = scheduler();
    block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let (sent, sent_receiver) = std::sync::mpsc::channel();
        let peer = std::thread::spawn(move || {
            let mut peer = handshake(
                address,
                HttpProtocols::default().alpn_protocols(base_http_server::ENGINES),
            );
            peer.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .unwrap();
            sent.send(()).unwrap();
            let mut peer = BufReader::new(peer);
            let response = head(&mut peer);
            assert_eq!(response.get("connection"), Some("close"));
            assert_eq!(body(&mut peer, &response).0, b"https");
            assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        });
        let never = Cancellation::never();
        let (socket, _) = scheduler.socket_accept(&listener, &never).await.unwrap();
        scheduler.socket_close(listener).await.unwrap();
        let connection = Acceptor::from_rustls(server_config(
            HttpProtocols::default().alpn_protocols(base_http_server::ENGINES),
        ))
        .accept(&scheduler, socket, &never)
        .await
        .unwrap();
        sent_receiver.recv().unwrap();
        // Loopback delivers a write before it returns; the pause only guards a loaded host.
        std::thread::sleep(Duration::from_millis(20));
        // The request is in the transport, unread, when the stop is requested.
        let cancellation = Cancellation::new();
        cancellation.cancel_by(None);
        let served = base_http_server::serve_tls_connection(
            &scheduler,
            connection,
            &Hello,
            &Options::default(),
            &cancellation,
        )
        .await;
        assert_eq!(served.unwrap(), 1);
        peer.join().unwrap();
    });
    block_on(scheduler.shutdown());
}

// How long a stalled write waits before it proceeds after all, so that a close
// that is not bounded fails its assertions rather than hangs the test.
const FAILSAFE: Duration = Duration::from_secs(5);

// When the server's socket stopped accepting output, as a client that has
// stopped reading makes it; `None` until then.
type Stall = Arc<Mutex<Option<Instant>>>;

// The native scheduler, but for socket writes started after `stall` is set,
// which wait as they would for a client that does not read, until cancelled or
// the failsafe passes.
struct Stalling<'a> {
    inner: &'a NativeScheduler,
    stall: Stall,
}

struct StallingWriter<'a, W> {
    inner: W,
    clock: &'a NativeScheduler,
    stall: Stall,
}

// Wait as a stalled socket does, once `stall` is set.
async fn stalled(
    stall: &Stall,
    clock: &NativeScheduler,
    cancellation: &Cancellation,
) -> OperationResult<()> {
    if stall.lock().unwrap().is_some() {
        clock.sleep(FAILSAFE, cancellation).await?;
    }
    Ok(())
}

impl<W: SocketStreamWriter> SocketStreamWriter for StallingWriter<'_, W> {
    type Buffer = W::Buffer;
    fn reservation(&self) -> base_scheduler::Reservation {
        self.inner.reservation()
    }
    async fn write(
        &mut self,
        buffer: &[u8],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        stalled(&self.stall, self.clock, cancellation).await?;
        self.inner.write(buffer, cancellation).await
    }
    async fn write_vectored(
        &mut self,
        buffers: &[IoSlice<'_>],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        stalled(&self.stall, self.clock, cancellation).await?;
        self.inner.write_vectored(buffers, cancellation).await
    }
    async fn submit(
        &mut self,
        buffer: Self::Buffer,
        cancellation: &Cancellation,
    ) -> Result<(), (OperationError, Self::Buffer)> {
        if let Err(error) = stalled(&self.stall, self.clock, cancellation).await {
            return Err((error, buffer));
        }
        self.inner.submit(buffer, cancellation).await
    }
    async fn flush(&mut self, cancellation: &Cancellation) -> OperationResult<()> {
        stalled(&self.stall, self.clock, cancellation).await?;
        self.inner.flush(cancellation).await
    }
    async fn shutdown_write(&mut self, cancellation: &Cancellation) -> OperationResult<()> {
        stalled(&self.stall, self.clock, cancellation).await?;
        self.inner.shutdown_write(cancellation).await
    }
    async fn write_vectored_with_flags(
        &mut self,
        buffers: &[IoSlice<'_>],
        flags: SocketSendFlags,
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        stalled(&self.stall, self.clock, cancellation).await?;
        self.inner
            .write_vectored_with_flags(buffers, flags, cancellation)
            .await
    }
    async fn write_owned_vectored<Buffers: IoBufSequence>(
        &mut self,
        buffers: Buffers,
        flags: SocketSendFlags,
        cancellation: &Cancellation,
    ) -> (OperationResult<usize>, Buffers) {
        if let Err(error) = stalled(&self.stall, self.clock, cancellation).await {
            return (Err(error), buffers);
        }
        self.inner
            .write_owned_vectored(buffers, flags, cancellation)
            .await
    }
    fn close(&mut self) -> impl Future<Output = io::Result<()>> + Send {
        self.inner.close()
    }
}

impl SocketOperation for Stalling<'_> {
    type Socket = NativeSocket;
}
impl BufferPooling for Stalling<'_> {
    type Pool = <NativeScheduler as BufferPooling>::Pool;
    fn buffer_pool(&self, options: BufferPoolOptions) -> io::Result<Self::Pool> {
        self.inner.buffer_pool(options)
    }
}
impl Clock for Stalling<'_> {
    fn now(&self) -> Instant {
        self.inner.now()
    }
    fn sleep_until(
        &self,
        deadline: Instant,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<()>> + Send {
        self.inner.sleep_until(deadline, cancellation)
    }
}
impl SocketPeerAddress for Stalling<'_> {
    fn socket_peer_address(&self, socket: &NativeSocket) -> io::Result<SocketAddress> {
        self.inner.socket_peer_address(socket)
    }
}
impl SocketLocalAddress for Stalling<'_> {
    fn socket_local_address(&self, socket: &NativeSocket) -> io::Result<SocketAddress> {
        self.inner.socket_local_address(socket)
    }
}
impl SocketClose for Stalling<'_> {
    fn socket_close(&self, socket: NativeSocket) -> impl Future<Output = io::Result<()>> + Send {
        self.inner.socket_close(socket)
    }
    fn socket_close_submit(
        &self,
        socket: NativeSocket,
    ) -> impl Future<Output = io::Result<()>> + Send {
        self.inner.socket_close_submit(socket)
    }
}
impl<'a> SocketStreamReading for Stalling<'a> {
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
impl<'a> SocketStreamWriting for Stalling<'a> {
    fn socket_stream_writer<'scheduler>(
        &'scheduler self,
        socket: &NativeSocket,
    ) -> io::Result<impl SocketStreamWriter<Buffer = OwnedBuffer> + 'scheduler + use<'scheduler, 'a>>
    {
        Ok(StallingWriter {
            inner: self.inner.socket_stream_writer(socket)?,
            clock: self.inner,
            stall: self.stall.clone(),
        })
    }
    fn socket_stream_writer_with_buffer<'scheduler, B: IoBuf>(
        &'scheduler self,
        socket: &NativeSocket,
    ) -> io::Result<impl SocketStreamWriter<Buffer = B> + 'scheduler + use<'scheduler, 'a, B>> {
        Ok(StallingWriter {
            inner: self.inner.socket_stream_writer_with_buffer::<B>(socket)?,
            clock: self.inner,
            stall: self.stall.clone(),
        })
    }
}

// An 8 MiB response body which, once the server has handed all of it to the
// socket, stalls the socket, as a client does that reads the response and then
// stops reading, so that only the close is left to wait.
struct ThenStall {
    sent: bool,
    stall: Stall,
}

impl ReadableBody for ThenStall {
    type Error = io::Error;
    fn length(&self) -> Option<u64> {
        Some(LARGE as u64)
    }
    fn may_have_trailers(&self) -> bool {
        false
    }
    fn close(&mut self, _: Option<io::Error>) {}
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<body::Read, io::Error> {
        if !std::mem::replace(&mut self.sent, true) {
            buffer.extend(&vec![0x5a; LARGE]);
            return Ok(body::Read::more(LARGE));
        }
        // Waiting once makes the writer flush the response to the socket
        // before the end is read.
        futures_lite::future::yield_now().await;
        *self.stall.lock().unwrap() = Some(Instant::now());
        Ok(body::Read::ended())
    }
}

// Answers with `ThenStall`, or with an unstalled 8 MiB body when `stall` is
// `None`.
struct Large {
    stall: Option<Stall>,
}

impl<'h> Handler<'h, ServerContext> for Large {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = ThenStall;
    async fn call<B: ReadableBody + 'h>(
        &self,
        _: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<ThenStall>, io::Error> {
        let stall = self.stall.clone();
        let body = ThenStall {
            sent: false,
            // An unstalled body stalls a socket nothing observes.
            stall: stall.unwrap_or_default(),
        };
        Ok(Response::new(Status::OK, body))
    }
}

// Serve one TLS connection with `Large` through a scheduler whose socket
// stalls once the response has been handed to it, when `stalls`. The peer sends
// `request`, which may end its output too, reads the whole response, and then
// `then` does what it will with the connection. Returns the connection's
// result, how long its close took after the socket stalled, and the peer's
// result.
fn serve_large<T: Send + 'static>(
    options: Options,
    stalls: bool,
    request: impl FnOnce(&mut Peer) + Send + 'static,
    then: impl FnOnce(BufReader<Peer>) -> T + Send + 'static,
) -> (Result<u64, Error>, Option<Duration>, T) {
    let native = scheduler();
    let stall = Stall::default();
    let scheduler = Stalling {
        inner: &native,
        stall: stall.clone(),
    };
    let handler = Large {
        stall: stalls.then(|| stall.clone()),
    };
    let alpn = HttpProtocols::default().alpn_protocols(base_http_server::ENGINES);
    let config = server_config(alpn.clone());
    let result = block_on(async {
        let (listener, address) = listener(&native).await;
        let never = Cancellation::never();
        let peer = std::thread::spawn(move || {
            let mut peer = handshake(address, alpn);
            request(&mut peer);
            let mut peer = BufReader::new(peer);
            let response = head(&mut peer);
            assert_eq!(response.status, 200);
            let mut body = vec![0; LARGE];
            peer.read_exact(&mut body).unwrap();
            then(peer)
        });
        let (socket, _) = native.socket_accept(&listener, &never).await.unwrap();
        native.socket_close(listener).await.unwrap();
        let connection = Acceptor::from_rustls(config)
            .accept(&native, socket, &never)
            .await
            .unwrap();
        let served = base_http_server::serve_tls_connection(
            &scheduler, connection, &handler, &options, &never,
        )
        .await;
        let closing = stall.lock().unwrap().map(|stalled| stalled.elapsed());
        (served, closing, peer.join().unwrap())
    });
    block_on(native.shutdown());
    result
}

const CLOSE: &[u8] = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";

fn close_request(peer: &mut Peer) {
    peer.write_all(CLOSE).unwrap();
    peer.flush().unwrap();
}

// A persistent request, after which the client ends its output with
// `close_notify` and a write shutdown, so the server reads the end of its input
// in place of another request and does not linger.
fn request_then_end(peer: &mut Peer) {
    peer.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    peer.conn.send_close_notify();
    peer.flush().unwrap();
    peer.sock.shutdown(std::net::Shutdown::Write).unwrap();
}

// Holds the connection without reading further, long after any bound under
// test.
fn hold(peer: BufReader<Peer>) {
    std::thread::sleep(Duration::from_secs(3));
    drop(peer);
}

#[test]
fn a_close_to_a_client_that_stopped_reading_ends_at_the_close_time() {
    let options = Options {
        close_time: Duration::from_millis(100),
        ..Default::default()
    };
    let (served, closing, ()) = serve_large(options, true, close_request, hold);
    assert_eq!(served.unwrap(), 1);
    let closing = closing.unwrap();
    // `close_notify` could not be delivered; the close waited for it only as
    // long as the close time.
    assert!(closing >= Duration::from_millis(90), "{closing:?}");
    assert!(closing < Duration::from_secs(1), "{closing:?}");
}

#[test]
fn a_zero_close_time_closes_a_client_that_stopped_reading_at_once() {
    let options = Options {
        close_time: Duration::ZERO,
        ..Default::default()
    };
    let (served, closing, ()) = serve_large(options, true, close_request, hold);
    assert_eq!(served.unwrap(), 1);
    let closing = closing.unwrap();
    assert!(closing < Duration::from_millis(500), "{closing:?}");
}

#[test]
fn a_close_that_does_not_linger_ends_at_the_close_time_for_a_client_that_stopped_reading() {
    let options = Options {
        close_time: Duration::from_millis(100),
        ..Default::default()
    };
    // The client ended its input, so the server does not linger, but the
    // close still waits for `close_notify` only as long as the close time.
    let (served, closing, ()) = serve_large(options, true, request_then_end, hold);
    assert_eq!(served.unwrap(), 1);
    let closing = closing.unwrap();
    assert!(closing >= Duration::from_millis(90), "{closing:?}");
    assert!(closing < Duration::from_secs(1), "{closing:?}");
}

#[test]
fn a_close_that_does_not_linger_still_sends_close_notify_to_a_reading_client() {
    let (served, _, end) = serve_large(Options::default(), false, request_then_end, |mut peer| {
        peer.read(&mut [0])
    });
    assert_eq!(served.unwrap(), 1);
    // The whole response arrived, and then `close_notify`, which rustls reads
    // as the end of the stream; without it the read fails.
    assert_eq!(end.unwrap(), 0);
}
