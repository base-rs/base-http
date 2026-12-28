// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// A scripted in-memory scheduler serves one connection whose transport capabilities can fail deterministically. The input script is followed by EOF, so every exchange completes without timing assumptions.
use base_http::{
    Request, Response, Status,
    body::{BufferedBody, ReadableBody},
};
use base_http_server::{Error, Handler, HandlerContext, ServerContext};
use base_scheduler::{
    BufferPoolOptions, BufferPooling, Cancellation, Cancelled, Clock, HeapBufferPool, IoBuf,
    IoBufSequence, IoBufSequenceMut, OperationError, OperationResult, OwnedBuffer, SocketAccept,
    SocketAddress, SocketClose, SocketLocalAddress, SocketOperation, SocketPeerAddress,
    SocketReceiveFlags, SocketReceiveResult, SocketSendFlags, SocketSetOption, SocketStreamReader,
    SocketStreamReading, SocketStreamWriter, SocketStreamWriting, TcpNoDelay,
};
use futures_lite::future::block_on;

use super::streamable::{Mode, Session};
use std::{
    collections::VecDeque,
    error::Error as _,
    io::{self, IoSlice, IoSliceMut},
    marker::PhantomData,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Instant,
};

const REQUEST: &[u8] = b"GET / HTTP/1.1\r\nHost: example\r\nConnection: close\r\n\r\n";

#[derive(Default)]
struct Faults {
    reader_unavailable: bool,
    writer_unavailable: bool,
    reader_close_error: bool,
    writer_close_error: bool,
    socket_close_error: bool,
    cancel_on_read: Option<Cancellation>,
    /// Reads fail once the input is exhausted, rather than reach EOF.
    fail_reads: bool,
    /// The next write waits until it is cancelled or dropped.
    stall_next_write: bool,
}

#[derive(Default)]
struct Memory {
    input: Mutex<VecDeque<u8>>,
    output: Mutex<Vec<u8>>,
    faults: Mutex<Faults>,
    reader_closes: AtomicUsize,
    writer_closes: AtomicUsize,
    socket_closes: AtomicUsize,
    // Accept one connection, then wait for cancellation, which closing that connection requests.
    accept: Mutex<Option<Cancellation>>,
    closing: Mutex<Option<Cancellation>>,
    nodelay_attempts: AtomicUsize,
}

impl Memory {
    fn new(input: &[u8]) -> Self {
        Self {
            input: Mutex::new(input.iter().copied().collect()),
            ..Self::default()
        }
    }

    fn faults(&self) -> std::sync::MutexGuard<'_, Faults> {
        self.faults.lock().unwrap()
    }

    fn output(&self) -> String {
        String::from_utf8(self.output.lock().unwrap().clone()).unwrap()
    }

    fn closes(&self) -> (usize, usize, usize) {
        (
            self.reader_closes.load(Ordering::SeqCst),
            self.writer_closes.load(Ordering::SeqCst),
            self.socket_closes.load(Ordering::SeqCst),
        )
    }
}

struct Reader<'a>(&'a Memory);

impl SocketStreamReader for Reader<'_> {
    async fn read(&mut self, _: &Cancellation) -> OperationResult<Option<OwnedBuffer>> {
        unreachable!("HTTP/1 uses borrowed reads")
    }

    async fn read_into(
        &mut self,
        buffer: &mut [u8],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        cancellation.check()?;
        let mut input = self.0.input.lock().unwrap();
        if input.is_empty() && self.0.faults().fail_reads {
            return Err(io::Error::other("read failed").into());
        }
        let count = buffer.len().min(input.len());
        for (target, byte) in buffer.iter_mut().zip(input.drain(..count)) {
            *target = byte;
        }
        // Successful progress wins a cancellation requested meanwhile.
        if let Some(cancel) = self.0.faults().cancel_on_read.take() {
            cancel.cancel();
        }
        Ok(count)
    }

    fn try_read_into(&mut self, _: &mut [u8]) -> io::Result<usize> {
        unreachable!("servers do not probe idle input")
    }

    async fn read_vectored(
        &mut self,
        _: &mut [IoSliceMut<'_>],
        _: &Cancellation,
    ) -> OperationResult<usize> {
        unreachable!("HTTP/1 uses borrowed reads")
    }

    async fn read_vectored_with_flags(
        &mut self,
        _: &mut [IoSliceMut<'_>],
        _: SocketReceiveFlags,
        _: &Cancellation,
    ) -> OperationResult<SocketReceiveResult> {
        unreachable!("HTTP/1 uses borrowed reads")
    }

    async fn read_owned_vectored<B: IoBufSequenceMut>(
        &mut self,
        _: B,
        _: SocketReceiveFlags,
        _: &Cancellation,
    ) -> (OperationResult<SocketReceiveResult>, B) {
        unreachable!("HTTP/1 uses borrowed reads")
    }

    async fn close(&mut self) -> io::Result<()> {
        self.0.reader_closes.fetch_add(1, Ordering::SeqCst);
        if self.0.faults().reader_close_error {
            Err(io::Error::other("reader retirement failed"))
        } else {
            Ok(())
        }
    }
}

struct Writer<'a, B> {
    memory: &'a Memory,
    buffer: PhantomData<fn() -> B>,
}

impl<B: IoBuf> SocketStreamWriter for Writer<'_, B> {
    type Buffer = B;

    async fn write(
        &mut self,
        buffer: &[u8],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        cancellation.check()?;
        let stall = std::mem::take(&mut self.memory.faults().stall_next_write);
        if stall {
            cancellation.cancelled().await;
            return Err(Cancelled.into());
        }
        self.memory.output.lock().unwrap().extend_from_slice(buffer);
        Ok(buffer.len())
    }

    // One transfer of the slices' bytes, as `writev` makes.
    async fn write_vectored(
        &mut self,
        slices: &[IoSlice<'_>],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        let bytes: Vec<u8> = slices
            .iter()
            .flat_map(|slice| slice.iter().copied())
            .collect();
        self.write(&bytes, cancellation).await
    }

    async fn submit(&mut self, _: B, _: &Cancellation) -> Result<(), (OperationError, B)> {
        unreachable!("HTTP/1 uses borrowed writes")
    }

    async fn flush(&mut self, cancellation: &Cancellation) -> OperationResult<()> {
        cancellation.check()?;
        Ok(())
    }

    async fn write_vectored_with_flags(
        &mut self,
        _: &[IoSlice<'_>],
        _: SocketSendFlags,
        _: &Cancellation,
    ) -> OperationResult<usize> {
        unreachable!("HTTP/1 uses borrowed writes")
    }

    async fn write_owned_vectored<S: IoBufSequence>(
        &mut self,
        _: S,
        _: SocketSendFlags,
        _: &Cancellation,
    ) -> (OperationResult<usize>, S) {
        unreachable!("HTTP/1 uses borrowed writes")
    }

    async fn close(&mut self) -> io::Result<()> {
        self.memory.writer_closes.fetch_add(1, Ordering::SeqCst);
        if self.memory.faults().writer_close_error {
            Err(io::Error::other("writer retirement failed"))
        } else {
            Ok(())
        }
    }
}

impl SocketOperation for Memory {
    type Socket = ();
}

impl BufferPooling for Memory {
    type Pool = HeapBufferPool;

    fn buffer_pool(&self, options: BufferPoolOptions) -> io::Result<HeapBufferPool> {
        HeapBufferPool::with_options(options)
    }
}

impl SocketStreamReading for Memory {
    fn socket_stream_reader<'scheduler>(
        &'scheduler self,
        _: &(),
    ) -> io::Result<impl SocketStreamReader + 'scheduler + use<'scheduler>> {
        if self.faults().reader_unavailable {
            return Err(io::Error::other("reader unavailable"));
        }
        Ok(Reader(self))
    }

    fn socket_stream_reader_with_pool<'scheduler>(
        &'scheduler self,
        socket: &(),
        _: HeapBufferPool,
    ) -> io::Result<impl SocketStreamReader + 'scheduler + use<'scheduler>> {
        self.socket_stream_reader(socket)
    }
}

impl SocketStreamWriting for Memory {
    fn socket_stream_writer<'scheduler>(
        &'scheduler self,
        socket: &(),
    ) -> io::Result<impl SocketStreamWriter<Buffer = OwnedBuffer> + 'scheduler + use<'scheduler>>
    {
        self.socket_stream_writer_with_buffer(socket)
    }

    fn socket_stream_writer_with_buffer<'scheduler, B: IoBuf>(
        &'scheduler self,
        _: &(),
    ) -> io::Result<impl SocketStreamWriter<Buffer = B> + 'scheduler + use<'scheduler, B>> {
        if self.faults().writer_unavailable {
            return Err(io::Error::other("writer unavailable"));
        }
        Ok(Writer {
            memory: self,
            buffer: PhantomData,
        })
    }
}

impl SocketAccept for Memory {
    async fn socket_accept(
        &self,
        _: &(),
        cancellation: &Cancellation,
    ) -> OperationResult<((), SocketAddress)> {
        if let Some(closing) = self.accept.lock().unwrap().take() {
            *self.closing.lock().unwrap() = Some(closing);
            return Ok(((), "127.0.0.1:1".parse().unwrap()));
        }
        cancellation.cancelled().await;
        Err(Cancelled.into())
    }
}

// Accept never fails transiently here, and these writers cannot end their
// output, so connections never linger: serving reads the clock when it closes a
// connection, but never waits on it. HTTP/2's deadlines arm timers, which never
// fire: each script ends, at its EOF, first.
impl Clock for Memory {
    fn now(&self) -> Instant {
        Instant::now()
    }
    async fn sleep_until(&self, _: Instant, cancellation: &Cancellation) -> OperationResult<()> {
        cancellation.cancelled().await;
        Err(Cancelled.into())
    }
}

impl SocketSetOption<TcpNoDelay> for Memory {
    async fn socket_set_option(
        &self,
        _: &(),
        _: TcpNoDelay,
        _: bool,
        _: &Cancellation,
    ) -> OperationResult<()> {
        self.nodelay_attempts.fetch_add(1, Ordering::SeqCst);
        Err(io::Error::from(io::ErrorKind::Unsupported).into())
    }
}

// An in-memory transport has no addresses.
impl SocketPeerAddress for Memory {
    fn socket_peer_address(&self, _: &()) -> io::Result<SocketAddress> {
        Err(io::ErrorKind::Unsupported.into())
    }
}
impl SocketLocalAddress for Memory {
    fn socket_local_address(&self, _: &()) -> io::Result<SocketAddress> {
        Err(io::ErrorKind::Unsupported.into())
    }
}
impl SocketClose for Memory {
    async fn socket_close(&self, _: ()) -> io::Result<()> {
        self.socket_closes.fetch_add(1, Ordering::SeqCst);
        if let Some(closing) = self.closing.lock().unwrap().take() {
            closing.cancel();
        }
        if self.faults().socket_close_error {
            Err(io::Error::other("socket close failed"))
        } else {
            Ok(())
        }
    }

    async fn socket_close_submit(&self, socket: ()) -> io::Result<()> {
        self.socket_close(socket).await
    }
}

#[derive(Default)]
struct Hello {
    called: AtomicBool,
}
impl<'h> Handler<'h, ServerContext> for Hello {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        _: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, io::Error> {
        self.called.store(true, Ordering::SeqCst);
        Ok(Response::new(
            Status::OK,
            BufferedBody::from(b"hello".to_vec()),
        ))
    }
}

/// Sends 103 Early Hints, but gives up on it after yielding once, so it returns
/// while the server is still writing the hint.
struct Impatient;
impl<'h> Handler<'h, ServerContext> for Impatient {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        _: Request<B>,
        context: &mut ServerContext,
        cancellation: &Cancellation,
    ) -> Result<Response<BufferedBody>, io::Error> {
        let hint = base_http::ResponseMetadata::new(Status::EARLY_HINTS);
        let sent = context.interim().send_interim_response(hint, cancellation);
        let gave_up = futures_lite::future::yield_now();
        let _ = futures_lite::future::or(async { sent.await.map(|_| ()).ok() }, async {
            gave_up.await;
            None
        })
        .await;
        Ok(Response::new(
            Status::OK,
            BufferedBody::from(b"hello".to_vec()),
        ))
    }
}

// A session's body that records that the server took its streamable, which
// only the switch path does.
struct Recorded<B> {
    session: Session<B>,
    taken: Arc<AtomicBool>,
}

impl<B: ReadableBody> ReadableBody for Recorded<B> {
    type Error = io::Error;

    fn close(&mut self, error: Option<io::Error>) {
        self.session.close(error);
    }

    async fn read(
        &mut self,
        buffer: &mut base_http::body::BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> io::Result<base_http::body::Read> {
        self.session.read(buffer, limit, cancellation).await
    }

    fn take_streamable(&mut self) -> Option<impl base_http::body::Streamable + use<B>> {
        self.taken.store(true, Ordering::SeqCst);
        self.session.take_streamable()
    }
}

// As `Impatient`, but switching: the switch follows an interim write it gave
// up on, with a body that streams itself.
#[derive(Default)]
struct SwitchedImpatient {
    taken: Arc<AtomicBool>,
}
impl<'h> Handler<'h, ServerContext> for SwitchedImpatient {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = Recorded<B>;
    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        context: &mut ServerContext,
        cancellation: &Cancellation,
    ) -> Result<Response<Recorded<B>>, io::Error> {
        let hint = base_http::ResponseMetadata::new(Status::EARLY_HINTS);
        let sent = context.interim().send_interim_response(hint, cancellation);
        let gave_up = futures_lite::future::yield_now();
        let _ = futures_lite::future::or(async { sent.await.map(|_| ()).ok() }, async {
            gave_up.await;
            None
        })
        .await;
        let protocol = request.protocol.clone();
        let mut response = Response::new(
            Status::SWITCHING_PROTOCOLS,
            Recorded {
                session: Session {
                    input: Some(request.body),
                    mode: Mode::Echo,
                    _hold: (),
                },
                taken: Arc::clone(&self.taken),
            },
        );
        response.protocol = protocol;
        Ok(response)
    }
}

fn serve(
    memory: &Memory,
    handler: &impl for<'h> Handler<'h, ServerContext>,
    options: &base_http1::Options,
    cancellation: &Cancellation,
) -> Result<u64, Error> {
    let options = base_http_server::Options {
        http1: options.clone(),
        ..Default::default()
    };
    block_on(base_http_server::serve_connection(
        memory,
        (),
        handler,
        &options,
        cancellation,
    ))
}

#[test]
fn never_cancelled_connection_serves_and_retires_every_capability() {
    let memory = Memory::new(REQUEST);
    let served = serve(
        &memory,
        &Hello::default(),
        &Default::default(),
        &Cancellation::never(),
    );
    assert_eq!(served.unwrap(), 1);
    let output = memory.output();
    assert!(output.starts_with("HTTP/1.1 200 "), "{output:?}");
    assert!(output.ends_with("\r\n\r\nhello"), "{output:?}");
    assert_eq!(memory.closes(), (1, 1, 1));
}

#[test]
fn a_disabled_plaintext_engine_closes_the_socket_without_constructing_streams() {
    let memory = Memory::new(REQUEST);
    let handler = Hello::default();
    let options = base_http_server::Options {
        protocols: base_http_protocol::HttpProtocols {
            enabled: Vec::new(),
            ..Default::default()
        },
        ..Default::default()
    };
    let served = block_on(base_http_server::serve_connection(
        &memory,
        (),
        &handler,
        &options,
        &Cancellation::new(),
    ));
    let error = served.unwrap_err();
    assert!(matches!(error, Error::Negotiation(_)), "{error:?}");
    assert_eq!(
        error.to_string(),
        "HTTP application protocol \"http/1.1\" is not enabled"
    );
    assert!(!handler.called.load(Ordering::SeqCst));
    assert_eq!(memory.closes(), (0, 0, 1));
}

#[test]
fn invalid_options_close_the_socket_without_constructing_streams() {
    let memory = Memory::new(REQUEST);
    let handler = Hello::default();
    let options = base_http1::Options {
        read_size: 0,
        ..Default::default()
    };
    let served = serve(&memory, &handler, &options, &Cancellation::new());
    assert!(matches!(
        served,
        Err(Error::Protocol(base_http_protocol::ProtocolError::Http1(
            base_http1::Error::Invalid(_)
        )))
    ));
    assert!(!handler.called.load(Ordering::SeqCst));
    assert_eq!(memory.output(), "");
    assert_eq!(memory.closes(), (0, 0, 1));
}

#[test]
fn unavailable_reader_is_reported_and_the_socket_closed() {
    let memory = Memory::new(REQUEST);
    memory.faults().reader_unavailable = true;
    let served = serve(
        &memory,
        &Hello::default(),
        &Default::default(),
        &Cancellation::new(),
    );
    let error = served.unwrap_err();
    assert!(matches!(error, Error::Io(_)));
    assert_eq!(error.source().unwrap().to_string(), "reader unavailable");
    assert_eq!(memory.closes(), (0, 0, 1));
}

#[test]
fn unavailable_writer_retires_the_reader_and_closes_the_socket() {
    let memory = Memory::new(REQUEST);
    memory.faults().writer_unavailable = true;
    let served = serve(
        &memory,
        &Hello::default(),
        &Default::default(),
        &Cancellation::new(),
    );
    let error = served.unwrap_err();
    assert!(matches!(error, Error::Io(_)));
    assert_eq!(error.source().unwrap().to_string(), "writer unavailable");
    assert_eq!(memory.closes(), (1, 0, 1));
}

#[test]
fn unavailable_writer_is_reported_in_preference_to_reader_retirement_failure() {
    let memory = Memory::new(REQUEST);
    memory.faults().writer_unavailable = true;
    memory.faults().reader_close_error = true;
    let served = serve(
        &memory,
        &Hello::default(),
        &Default::default(),
        &Cancellation::new(),
    );
    let error = served.unwrap_err();
    assert!(matches!(error, Error::Io(_)));
    assert_eq!(error.source().unwrap().to_string(), "writer unavailable");
    assert_eq!(memory.closes(), (1, 0, 1));
}

#[test]
fn retirement_failures_are_reported_after_a_complete_exchange() {
    type Fault = fn(&mut Faults);
    let cases: [(Fault, &str); 3] = [
        (|f| f.reader_close_error = true, "reader retirement failed"),
        (|f| f.writer_close_error = true, "writer retirement failed"),
        (|f| f.socket_close_error = true, "socket close failed"),
    ];
    for (inject, message) in cases {
        let memory = Memory::new(REQUEST);
        inject(&mut memory.faults());
        let served = serve(
            &memory,
            &Hello::default(),
            &Default::default(),
            &Cancellation::new(),
        );
        let error = served.unwrap_err();
        assert!(matches!(error, Error::Io(_)), "{message}");
        assert_eq!(error.source().unwrap().to_string(), message);
        // The response was delivered and every capability was still retired.
        assert!(memory.output().ends_with("hello"), "{message}");
        assert_eq!(memory.closes(), (1, 1, 1), "{message}");
    }
}

#[test]
fn cancellation_before_a_request_head_does_not_reject_the_peer() {
    let memory = Memory::new(REQUEST);
    let handler = Hello::default();
    let cancellation = Cancellation::new();
    cancellation.cancel();
    let served = serve(&memory, &handler, &Default::default(), &cancellation);
    assert!(matches!(served, Err(Error::Cancelled)));
    assert!(!handler.called.load(Ordering::SeqCst));
    assert_eq!(memory.output(), "");
    assert_eq!(memory.closes(), (1, 1, 1));
}

#[test]
fn cancellation_while_a_head_is_read_prevents_handler_admission() {
    let memory = Memory::new(REQUEST);
    let handler = Hello::default();
    let cancellation = Cancellation::new();
    memory.faults().cancel_on_read = Some(cancellation.clone());
    let served = serve(&memory, &handler, &Default::default(), &cancellation);
    assert!(matches!(served, Err(Error::Cancelled)));
    assert!(!handler.called.load(Ordering::SeqCst));
    assert_eq!(memory.output(), "");
    assert_eq!(memory.closes(), (1, 1, 1));
}

// A handler which stops the server and reports the resulting failure, as one observing a cancelled operation would.
struct Shutdown(Cancellation);
impl<'h> Handler<'h, ServerContext> for Shutdown {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        _: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, io::Error> {
        self.0.cancel();
        Err(io::Error::other("operation cancelled"))
    }
}

#[test]
fn handler_failure_after_cancellation_is_reported_as_cancellation() {
    let memory = Memory::new(REQUEST);
    let cancellation = Cancellation::new();
    let handler = Shutdown(cancellation.clone());
    let served = serve(&memory, &handler, &Default::default(), &cancellation);
    assert!(matches!(served, Err(Error::Cancelled)));
    assert_eq!(memory.output(), "");
    assert_eq!(memory.closes(), (1, 1, 1));
}

#[test]
fn a_handler_returning_while_its_interim_response_is_written_closes_without_a_response() {
    let memory = Memory::new(REQUEST);
    memory.faults().stall_next_write = true;
    let served = serve(
        &memory,
        &Impatient,
        &Default::default(),
        &Cancellation::never(),
    );
    // The abandoned write leaves output out of sync, so no final response follows.
    assert!(served.is_err(), "{served:?}");
    assert_eq!(memory.output(), "");
    assert_eq!(memory.closes(), (1, 1, 1));
}

#[test]
fn a_switch_returned_while_its_interim_response_is_written_closes_without_a_response() {
    // As for a final response, the abandoned write leaves output out of sync:
    // the switch is refused unwritten, and no refusal follows it either.
    let memory = Memory::new(
        b"GET / HTTP/1.1\r\nHost: example\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n",
    );
    memory.faults().stall_next_write = true;
    let handler = SwitchedImpatient::default();
    let served = serve(
        &memory,
        &handler,
        &Default::default(),
        &Cancellation::never(),
    );
    // Refused on the switch path, which took the streamable, rather than as
    // an ordinary response, which `write_response` refuses alike.
    assert!(handler.taken.load(Ordering::SeqCst));
    let error = served.unwrap_err();
    assert!(error.to_string().contains("not reusable"), "{error:?}");
    assert_eq!(memory.output(), "");
    assert_eq!(memory.closes(), (1, 1, 1));
}

#[test]
fn listener_close_failure_is_reported_after_cancelled_acceptance() {
    let memory = Memory::default();
    memory.faults().socket_close_error = true;
    let cancellation = Cancellation::new();
    cancellation.cancel();
    let served = block_on(
        base_http_server::Server::new(
            &Hello::default(),
            base_http_server::Endpoint::new(()),
            &Default::default(),
        )
        .run(&memory, &cancellation),
    );
    let error = served.unwrap_err();
    assert!(matches!(error, Error::Io(_)));
    assert_eq!(error.source().unwrap().to_string(), "socket close failed");
    assert_eq!(memory.closes(), (0, 0, 1));
}

#[test]
fn a_listener_serves_connections_that_reject_nodelay() {
    for tcp_nodelay in [true, false] {
        let memory = Memory::new(REQUEST);
        let cancellation = Cancellation::new();
        *memory.accept.lock().unwrap() = Some(cancellation.clone());
        let options = base_http_server::Options {
            tcp_nodelay,
            ..Default::default()
        };
        let statistics = block_on(
            base_http_server::Server::new(
                &Hello::default(),
                base_http_server::Endpoint::new(()),
                &options,
            )
            .run(&memory, &cancellation),
        )
        .unwrap();
        assert_eq!(
            (
                statistics.connections,
                statistics.requests,
                statistics.failed_connections
            ),
            (1, 1, 0)
        );
        assert!(memory.output().ends_with("\r\n\r\nhello"));
        assert_eq!(
            memory.nodelay_attempts.load(Ordering::SeqCst),
            usize::from(tcp_nodelay)
        );
    }
}

#[cfg(feature = "http2")]
mod http2 {
    use super::*;
    use base_http_protocol::{HttpProtocol, HttpProtocols, Plaintext};

    fn options(plaintext: Plaintext) -> base_http_server::Options {
        base_http_server::Options {
            protocols: HttpProtocols {
                enabled: vec![HttpProtocol::Http1, HttpProtocol::Http2],
                plaintext,
                require_alpn: false,
            },
            ..Default::default()
        }
    }

    // A client's preface, SETTINGS and window, then a GET that ends its stream.
    fn request() -> Vec<u8> {
        let mut client = base_http2::Connection::new(
            base_http2::Role::Client,
            base_http2::Options::default(),
            Instant::now(),
        );
        let mut head = base_http::RequestMetadata::new(base_http::Method::GET);
        head.scheme = Some(base_http::Scheme::HTTP);
        head.authority = Some(base_http::Authority::from("example"));
        head.path = Some(base_http::Path::from("/"));
        client.open(&head, None, true).unwrap();
        client.output().segments().flatten().copied().collect()
    }

    fn serve(
        memory: &Memory,
        plaintext: Plaintext,
        cancellation: &Cancellation,
    ) -> Result<u64, Error> {
        block_on(base_http_server::serve_connection(
            memory,
            (),
            &Hello::default(),
            &options(plaintext),
            cancellation,
        ))
    }

    #[test]
    fn a_connection_ended_by_its_input_retires_every_capability() {
        // The end of input, with no GOAWAY, ends the connection and fails its
        // open stream before it is answered: HTTP/2 has no half-close.
        let memory = Memory::new(&request());
        assert_eq!(
            serve(&memory, Plaintext::Http2, &Cancellation::new()).unwrap(),
            0
        );
        assert_eq!(memory.closes(), (1, 1, 1));
    }

    #[test]
    fn retirement_failures_are_reported_after_a_clean_end() {
        for (reader, message) in [
            (true, "reader retirement failed"),
            (false, "writer retirement failed"),
        ] {
            let memory = Memory::new(&request());
            if reader {
                memory.faults().reader_close_error = true;
            } else {
                memory.faults().writer_close_error = true;
            }
            let error = serve(&memory, Plaintext::Http2, &Cancellation::new()).unwrap_err();
            assert!(matches!(error, Error::Io(_)), "{error:?}");
            assert_eq!(error.source().unwrap().to_string(), message);
            // Both directions close, whichever failed.
            assert_eq!(memory.closes(), (1, 1, 1));
        }
    }

    #[test]
    fn a_read_failure_ends_the_connection_with_it() {
        let memory = Memory::new(&request());
        memory.faults().fail_reads = true;
        let error = serve(&memory, Plaintext::Http2, &Cancellation::new()).unwrap_err();
        assert!(
            matches!(
                &error,
                Error::Protocol(base_http_protocol::ProtocolError::Http2(
                    base_http2::Error::Io(_)
                ))
            ),
            "{error:?}"
        );
        assert_eq!(error.source().unwrap().to_string(), "read failed");
    }

    #[test]
    fn detection_reports_a_read_failure() {
        let memory = Memory::new(b"PRI * HTTP");
        memory.faults().fail_reads = true;
        let error = serve(&memory, Plaintext::Detect, &Cancellation::new()).unwrap_err();
        assert!(matches!(error, Error::Io(_)), "{error:?}");
        assert_eq!(error.source().unwrap().to_string(), "read failed");
        assert_eq!(memory.closes(), (1, 1, 1));
    }

    #[test]
    fn detection_stops_when_cancelled() {
        let memory = Memory::new(b"PRI * HTTP");
        let cancellation = Cancellation::new();
        memory.faults().cancel_on_read = Some(cancellation.clone());
        let error = serve(&memory, Plaintext::Detect, &cancellation).unwrap_err();
        assert!(matches!(error, Error::Cancelled), "{error:?}");
        assert_eq!(memory.output(), "");
    }
}
