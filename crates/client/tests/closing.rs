// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// The client ends its output within its close time whenever it closes a
// connection, over plain TCP and TLS, so a server that has stopped reading
// cannot hold the close, and a server that reads still sees the end.
//
// The tests bound how long a close takes by the wall clock, so they are their
// own target, apart from the client suite's other tests, which would otherwise
// run beside them and could delay them past the bounds.
use base_http::{Method, Request, Status, body::EmptyBody};
use base_http_client::{Client, Endpoint, Options, SecurityFor};
use base_http_fixtures::body::payload;
use base_scheduler::{
    BufferPoolOptions, BufferPooling, Cancellation, Clock, IoBuf, IoBufSequence, OperationError,
    OperationResult, OwnedBuffer, SocketAddress, SocketClose, SocketConnect, SocketDomain,
    SocketOpen, SocketOperation, SocketProtocol, SocketSendFlags, SocketSetOption,
    SocketStreamReader, SocketStreamReading, SocketStreamWriter, SocketStreamWriting, SocketType,
    TcpNoDelay,
};
use base_scheduler_native::{NativeScheduler, NativeSocket};
use futures_lite::future::{block_on, zip};
use std::{
    future::Future,
    io::{self, BufRead, BufReader, IoSlice, Read, Write},
    net::{SocketAddr, TcpListener},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

// How long a stalled write waits before it proceeds after all, so that a close
// that is not bounded fails its assertions rather than hangs the test.
const FAILSAFE: Duration = Duration::from_secs(5);

// When the client's socket stopped accepting output, as a server that has
// stopped reading makes it; `None` until then.
type Stall = Arc<Mutex<Option<Instant>>>;

// The native scheduler, but for socket writes started after `stall` is set,
// which wait as they would for a server that does not read, until cancelled or
// the failsafe passes.
struct Stalling {
    inner: NativeScheduler,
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

impl SocketOperation for Stalling {
    type Socket = NativeSocket;
}
impl BufferPooling for Stalling {
    type Pool = <NativeScheduler as BufferPooling>::Pool;
    fn buffer_pool(&self, options: BufferPoolOptions) -> io::Result<Self::Pool> {
        self.inner.buffer_pool(options)
    }
}
impl Clock for Stalling {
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
impl SocketOpen for Stalling {
    fn socket_open(
        &self,
        domain: SocketDomain,
        kind: SocketType,
        protocol: Option<SocketProtocol>,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<NativeSocket>> + Send {
        self.inner.socket_open(domain, kind, protocol, cancellation)
    }
}
impl SocketConnect for Stalling {
    fn socket_connect(
        &self,
        socket: &NativeSocket,
        address: SocketAddress,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<()>> + Send {
        self.inner.socket_connect(socket, address, cancellation)
    }
}
impl SocketSetOption<TcpNoDelay> for Stalling {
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
impl SocketClose for Stalling {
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
impl SocketStreamReading for Stalling {
    fn socket_stream_reader<'scheduler>(
        &'scheduler self,
        socket: &NativeSocket,
    ) -> io::Result<impl SocketStreamReader + 'scheduler + use<'scheduler>> {
        self.inner.socket_stream_reader(socket)
    }
    fn socket_stream_reader_with_pool<'scheduler>(
        &'scheduler self,
        socket: &NativeSocket,
        pool: Self::Pool,
    ) -> io::Result<impl SocketStreamReader + 'scheduler + use<'scheduler>> {
        self.inner.socket_stream_reader_with_pool(socket, pool)
    }
}
impl SocketStreamWriting for Stalling {
    fn socket_stream_writer<'scheduler>(
        &'scheduler self,
        socket: &NativeSocket,
    ) -> io::Result<impl SocketStreamWriter<Buffer = OwnedBuffer> + 'scheduler + use<'scheduler>>
    {
        Ok(StallingWriter {
            inner: self.inner.socket_stream_writer(socket)?,
            clock: &self.inner,
            stall: self.stall.clone(),
        })
    }
    fn socket_stream_writer_with_buffer<'scheduler, B: IoBuf>(
        &'scheduler self,
        socket: &NativeSocket,
    ) -> io::Result<impl SocketStreamWriter<Buffer = B> + 'scheduler + use<'scheduler, B>> {
        Ok(StallingWriter {
            inner: self.inner.socket_stream_writer_with_buffer::<B>(socket)?,
            clock: &self.inner,
            stall: self.stall.clone(),
        })
    }
}

// How the client closes its idle connection once it has its response.
#[derive(Clone, Copy)]
enum Close {
    // `Client::begin_close`, which retires idle connections.
    Client,
    // A graceful stop of the driver, without a deadline.
    Stop,
    // The response says `Connection: close`, so the exchange retires it.
    Response,
}

// Read a request head, which has no body.
fn request(stream: &mut impl BufRead) {
    let mut line = String::new();
    loop {
        line.clear();
        assert_ne!(
            stream.read_line(&mut line).unwrap(),
            0,
            "EOF before the request"
        );
        if line == "\r\n" {
            return;
        }
    }
}

fn response(close: Close) -> &'static [u8] {
    match close {
        Close::Response => {
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello"
        }
        Close::Client | Close::Stop => b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello",
    }
}

// Make one call through a client on a `Stalling` scheduler, stalling its socket
// once the response has arrived when `stalls`, then close as `close` says.
// `server` answers the one connection it accepts. Returns how long the close
// took after the response arrived, and the server's result.
fn call_then_close<T: Send + 'static, Sec: SecurityFor<Stalling> + 'static>(
    endpoint: impl FnOnce(SocketAddr) -> Endpoint<Sec>,
    options: Options,
    stalls: bool,
    close: Close,
    server: impl FnOnce(TcpListener) -> T + Send + 'static,
) -> (Duration, T) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || server(listener));
    let scheduler = Stalling {
        inner: NativeScheduler::new().unwrap(),
        stall: Stall::default(),
    };
    let (client, driver) = Client::new(&scheduler, endpoint(address), options).unwrap();
    let lifetime = Cancellation::new();
    let mut answered = None;
    let application = async {
        let mut response = client
            .call(Request::new(Method::GET, "/", EmptyBody), &lifetime)
            .await
            .unwrap();
        assert_eq!(response.status, Status::OK);
        assert_eq!(payload(&mut response.body).await, b"hello");
        drop(response);
        answered = Some(Instant::now());
        if stalls {
            *scheduler.stall.lock().unwrap() = answered;
        }
        match close {
            Close::Client => client.begin_close(),
            Close::Stop => assert!(lifetime.cancel_by(None)),
            Close::Response => {}
        }
        if !matches!(close, Close::Client) {
            client.begin_close();
        }
    };
    let (driven, ()) = block_on(zip(driver.run(&scheduler, &lifetime), application));
    let closing = answered.unwrap().elapsed();
    driven.unwrap();
    assert_eq!(client.pool_stats().total(), 0);
    drop(client);
    block_on(scheduler.inner.shutdown());
    (closing, server.join().unwrap())
}

// A plain server that answers, then reads until the client ends its output,
// returning what followed the request.
fn plain_reading(close: Close) -> impl FnOnce(TcpListener) -> Vec<u8> {
    move |listener| {
        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut stream = BufReader::new(stream);
        request(&mut stream);
        stream.get_mut().write_all(response(close)).unwrap();
        let mut rest = Vec::new();
        stream.read_to_end(&mut rest).unwrap();
        rest
    }
}

#[test]
fn a_plain_close_ends_the_output_on_every_close_path() {
    for close_time in [Duration::ZERO, Duration::from_secs(2), Duration::MAX] {
        for close in [Close::Client, Close::Stop, Close::Response] {
            let options = Options {
                close_time,
                ..Options::default()
            };
            let (_, rest) =
                call_then_close(Endpoint::new, options, false, close, plain_reading(close));
            // The server read the end of the stream, and nothing more.
            assert!(rest.is_empty(), "{rest:?}");
        }
    }
}

#[test]
fn a_plain_close_to_a_server_that_stopped_reading_ends_at_the_close_time() {
    let options = Options {
        close_time: Duration::from_millis(100),
        ..Options::default()
    };
    let (closing, ()) = call_then_close(Endpoint::new, options, true, Close::Client, |listener| {
        let (stream, _) = listener.accept().unwrap();
        let mut stream = BufReader::new(stream);
        request(&mut stream);
        stream.get_mut().write_all(response(Close::Client)).unwrap();
        thread::sleep(Duration::from_secs(3));
    });
    assert!(closing >= Duration::from_millis(90), "{closing:?}");
    assert!(closing < Duration::from_secs(1), "{closing:?}");
}

// Open a request through a client on a `Stalling` scheduler, write part of its
// chunked body, stall the socket and abandon the request, then close the
// client. `server` answers the one connection it accepts. Returns how long the
// close took after the request was abandoned, and the server's result.
fn abandon_then_close<T: Send + 'static, Sec: SecurityFor<Stalling> + 'static>(
    endpoint: impl FnOnce(SocketAddr) -> Endpoint<Sec>,
    server: impl FnOnce(TcpListener) -> T + Send + 'static,
) -> (Duration, T) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || server(listener));
    let scheduler = Stalling {
        inner: NativeScheduler::new().unwrap(),
        stall: Stall::default(),
    };
    let options = Options {
        close_time: Duration::from_millis(100),
        ..Options::default()
    };
    let (client, driver) = Client::new(&scheduler, endpoint(address), options).unwrap();
    let lifetime = Cancellation::new();
    let mut abandoned = None;
    let application = async {
        let never = Cancellation::never();
        let mut request = client.open(Method::POST, "/upload", &never).await.unwrap();
        request.write_all(b"partial", &never).await.unwrap();
        abandoned = Some(Instant::now());
        *scheduler.stall.lock().unwrap() = abandoned;
        drop(request);
        client.begin_close();
    };
    let (driven, ()) = block_on(zip(driver.run(&scheduler, &lifetime), application));
    let closing = abandoned.unwrap().elapsed();
    // Closing without ending the output is not a failure.
    driven.unwrap();
    drop(client);
    block_on(scheduler.inner.shutdown());
    (closing, server.join().unwrap())
}

// A connection whose request was cut short closes at once, without ending its
// output, even though its socket has stopped accepting output.
#[test]
fn a_plain_close_after_a_request_cut_short_is_abrupt() {
    let (closing, rest) = abandon_then_close(Endpoint::new, |listener| {
        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut stream = BufReader::new(stream);
        request(&mut stream);
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest);
        rest
    });
    assert!(closing < Duration::from_secs(1), "{closing:?}");
    // The server read the part of the body that was sent, and then the end
    // of the stream, but no end of the chunked body.
    let rest = String::from_utf8_lossy(&rest);
    assert!(rest.contains("partial"), "{rest:?}");
    assert!(!rest.ends_with("0\r\n\r\n"), "{rest:?}");
}

mod tls {
    use super::*;
    use base_http::body::BufferedBody;
    use rustls::{
        ClientConfig, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
        pki_types::PrivatePkcs8KeyDer,
    };

    type Server = StreamOwned<ServerConnection, std::net::TcpStream>;

    // Named rather than taken from the process, whose default a build with two
    // providers' features cannot choose.
    fn provider() -> Arc<rustls::crypto::CryptoProvider> {
        Arc::new(rustls::crypto::aws_lc_rs::default_provider())
    }

    fn configs() -> (Arc<ClientConfig>, Arc<ServerConfig>) {
        let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let cert = identity.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
        let mut roots = RootCertStore::empty();
        roots.add(cert.clone()).unwrap();
        let client = ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut server = ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key.into())
            .unwrap();
        server.alpn_protocols = vec![b"http/1.1".to_vec()];
        (Arc::new(client), Arc::new(server))
    }

    // Call over TLS and close as `close` says; `then` does what it will with
    // the server's connection once it has answered.
    fn call_over_tls<T: Send + 'static>(
        options: Options,
        stalls: bool,
        close: Close,
        then: impl FnOnce(BufReader<Server>) -> T + Send + 'static,
    ) -> (Duration, T) {
        let (client_config, server_config) = configs();
        call_then_close(
            |address| {
                Endpoint::new(address).with_tls(
                    base_endpoint::tls::Connector::from_rustls(client_config),
                    "localhost",
                )
            },
            options,
            stalls,
            close,
            move |listener| {
                let (stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                let connection = ServerConnection::new(server_config).unwrap();
                let mut stream = BufReader::new(StreamOwned::new(connection, stream));
                request(&mut stream);
                stream.get_mut().write_all(response(close)).unwrap();
                stream.get_mut().flush().unwrap();
                then(stream)
            },
        )
    }

    // Holds the connection without reading further, long after any bound under
    // test.
    fn hold(server: BufReader<Server>) {
        thread::sleep(Duration::from_secs(3));
        drop(server);
    }

    #[test]
    fn a_close_to_a_server_that_stopped_reading_ends_at_the_close_time() {
        for close in [Close::Client, Close::Stop] {
            let options = Options {
                close_time: Duration::from_millis(100),
                ..Options::default()
            };
            let (closing, ()) = call_over_tls(options, true, close, hold);
            // `close_notify` could not be delivered; the close waited for it
            // only as long as the close time.
            assert!(closing >= Duration::from_millis(90), "{closing:?}");
            assert!(closing < Duration::from_secs(1), "{closing:?}");
        }
    }

    #[test]
    fn a_zero_close_time_closes_at_once_when_the_server_stopped_reading() {
        let options = Options {
            close_time: Duration::ZERO,
            ..Options::default()
        };
        let (closing, ()) = call_over_tls(options, true, Close::Client, hold);
        assert!(closing < Duration::from_millis(500), "{closing:?}");
    }

    #[test]
    fn a_reading_server_receives_close_notify_on_every_close_path() {
        for close in [Close::Client, Close::Stop, Close::Response] {
            let (_, end) = call_over_tls(Options::default(), false, close, |mut server| {
                server.read(&mut [0])
            });
            // rustls reads `close_notify` as the end of the stream; without it
            // the read fails.
            assert_eq!(end.unwrap(), 0);
        }
    }

    // A server that answers, before the request's body is whole, that it
    // closes the connection receives `close_notify` once the client has read
    // the response, even when the response is read whole at once, as an empty
    // one is, so that the connection retires as the output is returned
    // (RFC 9112 §9.5). The server reads again only once the client has the
    // response, so the upload still waits then: one that a reading server
    // let finish whole first, without waiting, would leave the head unread
    // meanwhile.
    #[test]
    fn a_response_that_closes_the_connection_ends_the_output_with_close_notify() {
        let (client_config, server_config) = configs();
        // Unread session tickets would reset the connection, as above.
        let mut server_config = (*server_config).clone();
        server_config.send_tls13_tickets = 0;
        let server_config = Arc::new(server_config);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (answered, answering) = std::sync::mpsc::channel::<()>();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let connection = ServerConnection::new(server_config).unwrap();
            let mut stream = BufReader::new(StreamOwned::new(connection, stream));
            request(&mut stream);
            stream
                .get_mut()
                .write_all(b"HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .unwrap();
            stream.get_mut().flush().unwrap();
            answering.recv().unwrap();
            let mut rest = Vec::new();
            stream.read_to_end(&mut rest).map(|_| rest.len())
        });
        let scheduler = NativeScheduler::new().unwrap();
        let endpoint = Endpoint::new(address).with_tls(
            base_endpoint::tls::Connector::from_rustls(client_config),
            "localhost",
        );
        let (client, driver) = Client::new(&scheduler, endpoint, Options::default()).unwrap();
        let lifetime = Cancellation::new();
        // More than the sockets hold, so that the upload waits for a server
        // that does not read it.
        let size = 64 << 20;
        let application = async {
            let upload = BufferedBody::from(vec![b'u'; size]);
            let mut response = client
                .call(Request::new(Method::POST, "/", upload), &lifetime)
                .await
                .unwrap();
            answered.send(()).unwrap();
            assert_eq!(response.status, Status::CONTENT_TOO_LARGE);
            assert!(payload(&mut response.body).await.is_empty());
            drop(response);
            client.begin_close();
        };
        let (driven, ()) = block_on(zip(driver.run(&scheduler, &lifetime), application));
        driven.unwrap();
        assert_eq!(client.pool_stats().total(), 0);
        drop(client);
        block_on(scheduler.shutdown());
        // rustls reads `close_notify` as the end of the stream; without it
        // the read fails.
        let received = server.join().unwrap().unwrap();
        assert!(received < size, "{received} of {size} bytes");
    }

    #[test]
    fn a_close_after_a_request_cut_short_sends_no_close_notify() {
        let (client_config, server_config) = configs();
        // Session tickets are written when the server next reads, which can be
        // after the client has closed, so that the unread tickets reset the
        // connection and hide how it ended.
        let mut server_config = (*server_config).clone();
        server_config.send_tls13_tickets = 0;
        let server_config = Arc::new(server_config);
        let (closing, end) = abandon_then_close(
            |address| {
                Endpoint::new(address).with_tls(
                    base_endpoint::tls::Connector::from_rustls(client_config),
                    "localhost",
                )
            },
            move |listener| {
                let (stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                let connection = ServerConnection::new(server_config).unwrap();
                let mut stream = BufReader::new(StreamOwned::new(connection, stream));
                request(&mut stream);
                let mut rest = Vec::new();
                stream.read_to_end(&mut rest)
            },
        );
        // The client's socket stopped accepting output, as it does for a
        // server that has stopped reading, yet teardown did not wait.
        assert!(closing < Duration::from_secs(1), "{closing:?}");
        // The server read the end of the stream without `close_notify`, which
        // rustls reports as an unexpected end; with it, the read would succeed.
        assert_eq!(end.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
    }
}
