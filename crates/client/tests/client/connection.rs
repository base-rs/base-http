// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Connection construction, cleanup and exchange failures, using a scheduler with injected faults where the real one cannot fail on demand.
use super::{Stalled, accept, chain, drive_until, head, peer, remainder, run_endpoint};
use base_http::{
    Method, Request,
    body::{BufferList, BufferedBody, EmptyBody, Read, ReadableBody},
};
use base_http_client::{Client, Endpoint, Error, Options};
use base_scheduler::{
    BufferPoolOptions, BufferPooling, Cancellation, Cancelled, Clock, IoBuf, IoBufSequence,
    IoBufSequenceMut, OperationError, OperationResult, OwnedBuffer, SocketAddress, SocketClose,
    SocketConnect, SocketDomain, SocketGetOption, SocketOpen, SocketOperation, SocketProtocol,
    SocketReceiveFlags, SocketReceiveResult, SocketSendFlags, SocketSetOption, SocketStreamReader,
    SocketStreamReading, SocketStreamWriter, SocketStreamWriting, SocketType, SpawnScoped,
    TcpNoDelay,
};
use base_scheduler_native::{NativeScheduler, NativeSocket};
use futures_channel::oneshot;
use futures_lite::future::{block_on, or, poll_once, yield_now, zip};
use std::{
    future::Future,
    io::{self, IoSlice, IoSliceMut, Write},
    net::{SocketAddr, TcpListener},
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};

/// The client closed this connection without sending anything more. Closing
/// with unread response bytes resets the connection instead of ending it.
fn closed_unused(stream: &mut impl std::io::Read) {
    let mut rest = Vec::new();
    match stream.read_to_end(&mut rest) {
        Ok(_) => assert!(rest.is_empty(), "{rest:?}"),
        Err(error) => assert_eq!(error.kind(), io::ErrorKind::ConnectionReset),
    }
}

fn respond_no_content(listener: &TcpListener) {
    let mut stream = accept(listener);
    assert!(head(&mut stream).starts_with("GET /next HTTP/1.1\r\n"));
    stream
        .get_mut()
        .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
        .unwrap();
    assert!(remainder(&mut stream).is_empty());
}
async fn next_call(client: &Client<'_>) {
    let response = client
        .call(
            Request::new(Method::GET, "/next", EmptyBody),
            &Cancellation::never(),
        )
        .await
        .unwrap();
    assert!(response.body.is_empty());
}
fn injected(name: &str) -> io::Error {
    io::Error::other(format!("injected {name} failure"))
}
async fn wait_until(condition: impl Fn() -> bool) {
    while !condition() {
        yield_now().await;
    }
}

// Drive one client and its driver together. The timeout only bounds a broken test.
fn drive<'scope, S>(
    scheduler: &'scope S,
    address: SocketAddr,
    lifetime: &Cancellation,
    application: impl AsyncFnOnce(Client<'scope>),
) -> Result<(), Error>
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
    let options = Options {
        pool: base_pool::Options {
            resource_count_limit: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    drive_with(scheduler, address, lifetime, options, application)
}

fn drive_with<'scope, S>(
    scheduler: &'scope S,
    address: SocketAddr,
    lifetime: &Cancellation,
    options: Options,
    application: impl AsyncFnOnce(Client<'scope>),
) -> Result<(), Error>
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
    let (client, driver) = Client::new(scheduler, Endpoint::new(address), options).unwrap();
    let stats = client.clone();
    // On expiry the driver and the application are dropped, closing their connections, before the test fails.
    let (result, ()) = block_on(scheduler.timeout_local(
        Duration::from_secs(15),
        zip(driver.run(scheduler, lifetime), application(client)),
    ))
    .expect("the client and its driver did not finish within 15 s");
    assert_eq!(stats.pool_stats().total(), 0);
    result
}

struct Gate {
    after: bool,
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

// Faults injected into an otherwise real scheduler.
#[derive(Default)]
struct Plan {
    reader: AtomicBool,
    writer: AtomicBool,
    reader_close: AtomicBool,
    writer_close: AtomicBool,
    socket_close: AtomicBool,
    reader_closes: AtomicUsize,
    writer_closes: AtomicUsize,
    // Attempts to end the output before closing it.
    writer_finishes: AtomicUsize,
    // Reject the next attempt to disable Nagle's algorithm.
    nodelay: AtomicBool,
    // Report the next attempt to disable Nagle's algorithm as cancelled.
    nodelay_cancelled: AtomicBool,
    // TCP_NODELAY as read back from each socket just before it closes.
    nodelay_values: Mutex<Vec<OperationResult<bool>>>,
    // Pause the next connect until released, before or after the TCP handshake.
    connect: Mutex<Option<Gate>>,
    // Block the polling thread after the next nonempty read until another thread proceeds.
}
impl Plan {
    fn gate(&self, after: bool) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached, reached_wait) = oneshot::channel();
        let (release, release_wait) = oneshot::channel();
        *self.connect.lock().unwrap() = Some(Gate {
            after,
            reached,
            release: release_wait,
        });
        (reached_wait, release)
    }
}
struct Faults<'a> {
    inner: &'a NativeScheduler,
    plan: Arc<Plan>,
}
impl<'a> Faults<'a> {
    fn new(inner: &'a NativeScheduler) -> Self {
        Self {
            inner,
            plan: Arc::default(),
        }
    }
}
impl SocketOperation for Faults<'_> {
    type Socket = NativeSocket;
}
impl Clock for Faults<'_> {
    fn now(&self) -> std::time::Instant {
        self.inner.now()
    }
    fn sleep_until(
        &self,
        deadline: std::time::Instant,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<()>> + Send {
        self.inner.sleep_until(deadline, cancellation)
    }
}
impl BufferPooling for Faults<'_> {
    type Pool = <NativeScheduler as BufferPooling>::Pool;
    fn buffer_pool(&self, options: BufferPoolOptions) -> io::Result<Self::Pool> {
        self.inner.buffer_pool(options)
    }
}
impl SocketOpen for Faults<'_> {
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
impl SocketConnect for Faults<'_> {
    async fn socket_connect(
        &self,
        socket: &NativeSocket,
        address: SocketAddress,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        let gate = self.plan.connect.lock().unwrap().take();
        let Some(gate) = gate else {
            return self
                .inner
                .socket_connect(socket, address, cancellation)
                .await;
        };
        let pause = async {
            gate.reached.send(()).unwrap();
            gate.release.await.unwrap();
        };
        if gate.after {
            let result = self
                .inner
                .socket_connect(socket, address, cancellation)
                .await;
            pause.await;
            result
        } else {
            pause.await;
            self.inner
                .socket_connect(socket, address, cancellation)
                .await
        }
    }
}
impl SocketSetOption<TcpNoDelay> for Faults<'_> {
    async fn socket_set_option(
        &self,
        socket: &NativeSocket,
        option: TcpNoDelay,
        value: bool,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        if self.plan.nodelay.swap(false, Ordering::SeqCst) {
            return Err(injected("nodelay").into());
        }
        if self.plan.nodelay_cancelled.swap(false, Ordering::SeqCst) {
            return Err(OperationError::Cancelled(Cancelled));
        }
        self.inner
            .socket_set_option(socket, option, value, cancellation)
            .await
    }
}
impl SocketClose for Faults<'_> {
    async fn socket_close(&self, socket: NativeSocket) -> io::Result<()> {
        let nodelay = self
            .inner
            .socket_get_option(&socket, TcpNoDelay, &Cancellation::never())
            .await;
        self.plan.nodelay_values.lock().unwrap().push(nodelay);
        self.inner.socket_close(socket).await?;
        if self.plan.socket_close.load(Ordering::SeqCst) {
            return Err(injected("socket close"));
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
impl<'a> SocketStreamReading for Faults<'a> {
    fn socket_stream_reader<'scheduler>(
        &'scheduler self,
        socket: &NativeSocket,
    ) -> io::Result<impl SocketStreamReader + 'scheduler + use<'scheduler, 'a>> {
        if self.plan.reader.load(Ordering::SeqCst) {
            return Err(injected("reader"));
        }
        Ok(FaultReader {
            inner: self.inner.socket_stream_reader(socket)?,
            plan: self.plan.clone(),
        })
    }
    fn socket_stream_reader_with_pool<'scheduler>(
        &'scheduler self,
        socket: &NativeSocket,
        pool: Self::Pool,
    ) -> io::Result<impl SocketStreamReader + 'scheduler + use<'scheduler, 'a>> {
        Ok(FaultReader {
            inner: self.inner.socket_stream_reader_with_pool(socket, pool)?,
            plan: self.plan.clone(),
        })
    }
}
impl<'a> SocketStreamWriting for Faults<'a> {
    fn socket_stream_writer<'scheduler>(
        &'scheduler self,
        socket: &NativeSocket,
    ) -> io::Result<impl SocketStreamWriter<Buffer = OwnedBuffer> + 'scheduler + use<'scheduler, 'a>>
    {
        if self.plan.writer.load(Ordering::SeqCst) {
            return Err(injected("writer"));
        }
        Ok(FaultWriter {
            inner: self.inner.socket_stream_writer(socket)?,
            plan: self.plan.clone(),
        })
    }
    fn socket_stream_writer_with_buffer<'scheduler, B: IoBuf>(
        &'scheduler self,
        socket: &NativeSocket,
    ) -> io::Result<impl SocketStreamWriter<Buffer = B> + 'scheduler + use<'scheduler, 'a, B>> {
        Ok(FaultWriter {
            inner: self.inner.socket_stream_writer_with_buffer::<B>(socket)?,
            plan: self.plan.clone(),
        })
    }
}
struct FaultReader<R> {
    inner: R,
    plan: Arc<Plan>,
}
impl<R: SocketStreamReader> SocketStreamReader for FaultReader<R> {
    fn read(
        &mut self,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<Option<OwnedBuffer>>> + Send {
        self.inner.read(cancellation)
    }
    async fn read_into(
        &mut self,
        buffer: &mut [u8],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        self.inner.read_into(buffer, cancellation).await
    }
    fn try_read_into(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.inner.try_read_into(buffer)
    }
    fn try_read_vectored(&mut self, buffers: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        self.inner.try_read_vectored(buffers)
    }
    fn read_vectored(
        &mut self,
        buffers: &mut [IoSliceMut<'_>],
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<usize>> + Send {
        self.inner.read_vectored(buffers, cancellation)
    }
    fn read_vectored_with_flags(
        &mut self,
        buffers: &mut [IoSliceMut<'_>],
        flags: SocketReceiveFlags,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<SocketReceiveResult>> + Send {
        self.inner
            .read_vectored_with_flags(buffers, flags, cancellation)
    }
    fn read_owned_vectored<Buffers: IoBufSequenceMut>(
        &mut self,
        buffers: Buffers,
        flags: SocketReceiveFlags,
        cancellation: &Cancellation,
    ) -> impl Future<Output = (OperationResult<SocketReceiveResult>, Buffers)> + Send {
        self.inner.read_owned_vectored(buffers, flags, cancellation)
    }
    async fn close(&mut self) -> io::Result<()> {
        self.plan.reader_closes.fetch_add(1, Ordering::SeqCst);
        self.inner.close().await?;
        if self.plan.reader_close.load(Ordering::SeqCst) {
            return Err(injected("reader close"));
        }
        Ok(())
    }
}
struct FaultWriter<W> {
    inner: W,
    plan: Arc<Plan>,
}
impl<W: SocketStreamWriter> SocketStreamWriter for FaultWriter<W> {
    type Buffer = W::Buffer;
    fn reservation(&self) -> base_scheduler::Reservation {
        self.inner.reservation()
    }
    fn write(
        &mut self,
        buffer: &[u8],
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<usize>> + Send {
        self.inner.write(buffer, cancellation)
    }
    fn write_vectored(
        &mut self,
        buffers: &[IoSlice<'_>],
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<usize>> + Send {
        self.inner.write_vectored(buffers, cancellation)
    }
    fn submit(
        &mut self,
        buffer: Self::Buffer,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<(), (OperationError, Self::Buffer)>> + Send {
        self.inner.submit(buffer, cancellation)
    }
    fn flush(
        &mut self,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<()>> + Send {
        self.inner.flush(cancellation)
    }
    fn shutdown_write(
        &mut self,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<()>> + Send {
        self.plan.writer_finishes.fetch_add(1, Ordering::SeqCst);
        self.inner.shutdown_write(cancellation)
    }
    fn write_vectored_with_flags(
        &mut self,
        buffers: &[IoSlice<'_>],
        flags: SocketSendFlags,
        cancellation: &Cancellation,
    ) -> impl Future<Output = OperationResult<usize>> + Send {
        self.inner
            .write_vectored_with_flags(buffers, flags, cancellation)
    }
    fn write_owned_vectored<Buffers: IoBufSequence>(
        &mut self,
        buffers: Buffers,
        flags: SocketSendFlags,
        cancellation: &Cancellation,
    ) -> impl Future<Output = (OperationResult<usize>, Buffers)> + Send {
        self.inner
            .write_owned_vectored(buffers, flags, cancellation)
    }
    async fn close(&mut self) -> io::Result<()> {
        self.plan.writer_closes.fetch_add(1, Ordering::SeqCst);
        self.inner.close().await?;
        if self.plan.writer_close.load(Ordering::SeqCst) {
            return Err(injected("writer close"));
        }
        Ok(())
    }
}

#[test]
fn failed_stream_setup_closes_the_socket_and_releases_construction() {
    for writer in [false, true] {
        let (address, peer) = peer(|listener| {
            // The failed attempt connects, then closes without sending a request.
            assert!(remainder(&mut accept(&listener)).is_empty());
            respond_no_content(&listener);
        });
        let scheduler = NativeScheduler::new().unwrap();
        let faults = Faults::new(&scheduler);
        let plan = faults.plan.clone();
        let fault = if writer { &plan.writer } else { &plan.reader };
        fault.store(true, Ordering::SeqCst);
        let result = drive(&faults, address, &Cancellation::new(), async |client| {
            let error = client
                .call(
                    Request::new(Method::GET, "/", EmptyBody),
                    &Cancellation::never(),
                )
                .await
                .err()
                .unwrap();
            assert!(matches!(error, Error::Io(_)), "{error:?}");
            let expected = if writer { "writer" } else { "reader" };
            assert_eq!(chain(&error)[1], format!("injected {expected} failure"));
            // A reader created before the writer failed is closed, not leaked.
            assert_eq!(
                plan.reader_closes.load(Ordering::SeqCst),
                usize::from(writer)
            );
            assert_eq!(client.pool_stats().total(), 0);
            fault.store(false, Ordering::SeqCst);
            next_call(&client).await;
            client.begin_close();
        });
        result.unwrap();
        peer.join().unwrap();
        block_on(scheduler.shutdown());
    }
}

#[test]
fn cleanup_failures_are_reported_by_the_driver_after_closing_everything() {
    for fault in ["socket close", "reader close", "writer close"] {
        let (address, peer) = peer(|listener| respond_no_content(&listener));
        let scheduler = NativeScheduler::new().unwrap();
        let faults = Faults::new(&scheduler);
        let plan = faults.plan.clone();
        match fault {
            "socket close" => &plan.socket_close,
            "reader close" => &plan.reader_close,
            _ => &plan.writer_close,
        }
        .store(true, Ordering::SeqCst);
        let result = drive(&faults, address, &Cancellation::new(), async |client| {
            next_call(&client).await;
            client.begin_close();
        });
        let error = result.unwrap_err();
        assert!(matches!(error, Error::Io(_)), "{error:?}");
        assert_eq!(chain(&error)[1], format!("injected {fault} failure"));
        // Each direction is closed once even when the other one fails.
        assert_eq!(plan.reader_closes.load(Ordering::SeqCst), 1);
        assert_eq!(plan.writer_closes.load(Ordering::SeqCst), 1);
        peer.join().unwrap();
        block_on(scheduler.shutdown());
    }
}

#[test]
fn cancellation_during_and_after_tcp_connect_releases_construction() {
    // Cancellation after connecting ends establishment while disabling Nagle's
    // algorithm or, without it, before the session starts.
    for (after, tcp_nodelay) in [(false, true), (true, true), (true, false)] {
        let (address, peer) = peer(move |listener| {
            if after {
                // The connected but unpublished transport is closed without a request.
                assert!(remainder(&mut accept(&listener)).is_empty());
            }
            respond_no_content(&listener);
        });
        let scheduler = NativeScheduler::new().unwrap();
        let faults = Faults::new(&scheduler);
        let (reached, release) = faults.plan.gate(after);
        let options = Options {
            tcp_nodelay,
            ..Default::default()
        };
        let result = drive_with(
            &faults,
            address,
            &Cancellation::new(),
            options,
            async |client| {
                let cancel = Cancellation::new();
                let mut call =
                    pin!(client.call(Request::new(Method::GET, "/", EmptyBody), &cancel));
                assert!(poll_once(call.as_mut()).await.is_none());
                reached.await.unwrap();
                assert_eq!(client.pool_stats().building, 1);
                cancel.cancel();
                assert!(matches!(call.await, Err(Error::Cancelled)));
                release.send(()).unwrap();
                wait_until(|| client.pool_stats().total() == 0).await;
                next_call(&client).await;
                client.begin_close();
            },
        );
        result.unwrap();
        peer.join().unwrap();
        block_on(scheduler.shutdown());
    }
}

#[test]
fn driver_cancellation_during_tcp_connect_waits_for_construction_to_stop() {
    let (address, peer) = peer(drop);
    let scheduler = NativeScheduler::new().unwrap();
    let faults = Faults::new(&scheduler);
    let (reached, release) = faults.plan.gate(false);
    let lifetime = Cancellation::new();
    let result = drive(&faults, address, &lifetime, async |client| {
        let never = Cancellation::never();
        let mut call = pin!(client.call(Request::new(Method::GET, "/", EmptyBody), &never));
        assert!(poll_once(call.as_mut()).await.is_none());
        reached.await.unwrap();
        lifetime.cancel();
        // Retirement cleanup has nothing to join, but the driver still waits for the construction job.
        wait_until(|| client.pool_stats().closed).await;
        yield_now().await;
        assert_eq!(client.pool_stats().building, 1);
        release.send(()).unwrap();
        let error = call.await.err().unwrap();
        assert!(matches!(error, Error::Cancelled), "{error:?}");
    });
    result.unwrap();
    peer.join().unwrap();
    block_on(scheduler.shutdown());
}

#[test]
fn driver_shutdown_during_establishment_closes_the_late_connection() {
    // Shutdown cancels construction, which closes both directions even when
    // one fails; a close failure during cancelled construction reports the
    // cancellation, so the driver does not fail. Failures closing a connection
    // retired after establishment are reported by
    // `cleanup_failures_are_reported_by_the_driver_after_closing_everything`.
    for fault in [None, Some("reader close"), Some("writer close")] {
        let (address, peer) = peer(|listener| {
            assert!(remainder(&mut accept(&listener)).is_empty());
        });
        let scheduler = NativeScheduler::new().unwrap();
        let faults = Faults::new(&scheduler);
        let plan = faults.plan.clone();
        match fault {
            Some("reader close") => plan.reader_close.store(true, Ordering::SeqCst),
            Some(_) => plan.writer_close.store(true, Ordering::SeqCst),
            None => {}
        }
        let (reached, release) = plan.gate(true);
        let lifetime = Cancellation::new();
        // Setting TCP_NODELAY would add a wait between connecting and constructing the codecs.
        let options = Options {
            pool: base_pool::Options {
                resource_count_limit: 1,
                ..Default::default()
            },
            tcp_nodelay: false,
            ..Default::default()
        };
        let result = drive_with(&faults, address, &lifetime, options, async |client| {
            let never = Cancellation::never();
            let mut call = pin!(client.call(Request::new(Method::GET, "/", EmptyBody), &never));
            assert!(poll_once(call.as_mut()).await.is_none());
            reached.await.unwrap();
            // Cancel while construction is still held, so it cannot complete first and leave the shutdown to close an established connection. Cancellation may already have dropped the gate.
            lifetime.cancel();
            let _ = release.send(());
            // Cancelling the driver's lifetime cancels the waiting call.
            let error = call.await.err().unwrap();
            assert!(matches!(error, Error::Cancelled), "{error:?}");
        });
        result.unwrap();
        // Both directions are closed even when one fails.
        assert_eq!(plan.reader_closes.load(Ordering::SeqCst), 1);
        assert_eq!(plan.writer_closes.load(Ordering::SeqCst), 1);
        peer.join().unwrap();
        block_on(scheduler.shutdown());
    }
}

#[test]
fn driver_cancellation_waits_for_direct_handles_to_return_their_codecs() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        assert!(head(&mut stream).starts_with("POST / HTTP/1.1\r\n"));
        assert_eq!(remainder(&mut stream), b"5\r\nhello\r\n");
    });
    let scheduler = NativeScheduler::new().unwrap();
    let lifetime = Cancellation::new();
    let result = drive(&scheduler, address, &lifetime, async |client| {
        let never = Cancellation::never();
        let (mut output, response) = client
            .open(Method::POST, "/", &never)
            .await
            .unwrap()
            .split();
        output.write_all(b"hello", &never).await.unwrap();
        lifetime.cancel();
        // Retirement precedes closing; the session now waits for both directions.
        wait_until(|| client.pool_stats().draining == 1).await;
        drop(output);
        drop(response);
    });
    result.unwrap();
    peer.join().unwrap();
    block_on(scheduler.shutdown());
}

#[test]
fn dropping_the_driver_discards_deferred_finalization() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        assert!(head(&mut stream).starts_with("POST / HTTP/1.1\r\n"));
        // The final chunk is never sent once the supervisor is gone.
        assert_eq!(remainder(&mut stream), b"5\r\nhello\r\n");
    });
    let scheduler = NativeScheduler::new().unwrap();
    block_on(async {
        let (client, driver) =
            Client::new(&scheduler, Endpoint::new(address), Options::default()).unwrap();
        let never = Cancellation::never();
        let opened = or(
            async {
                driver.run(&scheduler, &never).await.unwrap();
                unreachable!("the driver runs until the request is open")
            },
            async {
                let (mut output, response) = client
                    .open(Method::POST, "/", &never)
                    .await
                    .unwrap()
                    .split();
                output.write_all(b"hello", &never).await.unwrap();
                (output, response)
            },
        );
        // Returning from `or` drops the driver.
        let (mut output, response) = opened.await;
        output.close_write(None);
        let error = output.finish(&never).await.unwrap_err();
        assert!(matches!(error, Error::Abandoned), "{error:?}");
        assert!(response.await.is_err());
        drop(client);
        scheduler.shutdown().await;
    });
    peer.join().unwrap();
}

struct Failing(bool);
impl ReadableBody for Failing {
    type Error = io::Error;
    fn close(&mut self, _: Option<Self::Error>) {}
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, Self::Error> {
        if std::mem::replace(&mut self.0, true) {
            return Err(io::Error::other("upload failed"));
        }
        buffer.extend(b"hello");
        Ok(Read::more(5))
    }
}

#[test]
fn request_body_failure_before_a_response_fails_the_call_with_that_error() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        assert!(head(&mut stream).contains("chunked"));
        // The connection is retired with the request unfinished.
        assert_eq!(remainder(&mut stream), b"5\r\nhello\r\n");
    });
    run_endpoint(Endpoint::new(address), Options::default(), async |client| {
        let error = client
            .call(
                Request::new(Method::POST, "/", Failing(false)),
                &Cancellation::never(),
            )
            .await
            .err()
            .unwrap();
        // The caller's own body failure is reported as a body error, once.
        assert!(matches!(error, Error::Body(_)), "{error:?}");
        assert_eq!(chain(&error), ["body failed", "upload failed"]);
        client.begin_close();
    });
    peer.join().unwrap();
}

// A body whose data is ready at once, and then fails without waiting.
struct FailingAtOnce(bool);
impl ReadableBody for FailingAtOnce {
    type Error = io::Error;
    fn close(&mut self, _: Option<Self::Error>) {}
    async fn read(
        &mut self,
        _: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, Self::Error> {
        unreachable!("the upload tries each read first")
    }
    fn try_read(&mut self, buffer: &mut BufferList, _: usize) -> Result<Option<Read>, Self::Error> {
        if std::mem::replace(&mut self.0, true) {
            return Err(io::Error::other("upload failed"));
        }
        buffer.extend(b"hello");
        Ok(Some(Read::more(5)))
    }
}

#[test]
fn request_body_failure_without_waiting_fails_the_call_with_that_error() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        assert!(head(&mut stream).contains("chunked"));
        // The connection is retired with the request unfinished.
        assert_eq!(remainder(&mut stream), b"5\r\nhello\r\n");
    });
    run_endpoint(Endpoint::new(address), Options::default(), async |client| {
        let error = client
            .call(
                Request::new(Method::POST, "/", FailingAtOnce(false)),
                &Cancellation::never(),
            )
            .await
            .err()
            .unwrap();
        assert!(matches!(error, Error::Body(_)), "{error:?}");
        assert_eq!(chain(&error), ["body failed", "upload failed"]);
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn a_failed_upload_write_fails_the_call_and_retires_the_connection() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        // Closing with the upload unread resets the connection, so the
        // client's later writes fail.
        drop(stream);
        respond_no_content(&listener);
    });
    run_endpoint(Endpoint::new(address), Options::default(), async |client| {
        let upload = BufferedBody::from(vec![b'u'; 64 * 1024 * 1024]);
        let error = client
            .call(
                Request::new(Method::POST, "/", upload),
                &Cancellation::never(),
            )
            .await
            .err()
            .unwrap();
        assert!(
            matches!(error, Error::Io(_) | Error::Protocol(_)),
            "{error:?}"
        );
        next_call(&client).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn cancelling_during_upload_and_response_wait_retires_the_connection() {
    let (sent, request) = oneshot::channel();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        assert!(head(&mut stream).starts_with("POST / HTTP/1.1\r\n"));
        sent.send(()).unwrap();
        assert!(remainder(&mut stream).is_empty());
        respond_no_content(&listener);
    });
    run_endpoint(Endpoint::new(address), Options::default(), async |client| {
        let cancel = Cancellation::new();
        let mut call = pin!(client.call(Request::new(Method::POST, "/", Stalled), &cancel));
        drive_until(&mut call, request).await.unwrap();
        cancel.cancel();
        assert!(matches!(call.await, Err(Error::Cancelled)));
        next_call(&client).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn malformed_response_fails_the_call_and_retires_the_connection() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        stream.get_mut().write_all(b"NOT HTTP\r\n\r\n").unwrap();
        assert!(remainder(&mut stream).is_empty());
        respond_no_content(&listener);
    });
    run_endpoint(Endpoint::new(address), Options::default(), async |client| {
        let error = client
            .call(
                Request::new(Method::GET, "/", EmptyBody),
                &Cancellation::never(),
            )
            .await
            .err()
            .unwrap();
        assert!(matches!(error, Error::Protocol(_)), "{error:?}");
        next_call(&client).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn truncated_response_body_reports_an_error_to_its_reader() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc")
            .unwrap();
        drop(stream);
        respond_no_content(&listener);
    });
    run_endpoint(Endpoint::new(address), Options::default(), async |client| {
        let mut response = client
            .call(
                Request::new(Method::GET, "/", EmptyBody),
                &Cancellation::never(),
            )
            .await
            .unwrap();
        let mut buffer = BufferList::new();
        let error = loop {
            match response
                .body
                .read(&mut buffer, usize::MAX, &Cancellation::never())
                .await
            {
                Ok(next) => assert!(!next.is_end(), "a truncated body never ends"),
                Err(error) => break error,
            }
        };
        assert_eq!(chain(&error), ["truncated HTTP/1 message"]);
        drop(response);
        next_call(&client).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn call_dropped_as_its_response_arrives_retires_the_connection() {
    let (received, request) = oneshot::channel();
    let (respond, go) = mpsc::channel::<()>();
    let (responded, arrived) = oneshot::channel();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        received.send(()).unwrap();
        go.recv().unwrap();
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello")
            .unwrap();
        responded.send(()).unwrap();
        closed_unused(&mut stream);
        respond_no_content(&listener);
    });
    run_endpoint(Endpoint::new(address), Options::default(), async |client| {
        let never = Cancellation::never();
        let mut call = Box::pin(client.call(Request::new(Method::GET, "/", EmptyBody), &never));
        drive_until(&mut call, request).await.unwrap();
        // The response arrives while the call is not polled; abandon it unread.
        respond.send(()).unwrap();
        arrived.await.unwrap();
        drop(call);
        next_call(&client).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn response_dropped_while_its_body_arrives_retires_the_connection() {
    let (send_body, body_requested) = mpsc::channel::<()>();
    let (sent_body, body_sent) = oneshot::channel();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n")
            .unwrap();
        body_requested.recv().unwrap();
        stream.get_mut().write_all(b"hello").unwrap();
        sent_body.send(()).unwrap();
        closed_unused(&mut stream);
        respond_no_content(&listener);
    });
    run_endpoint(Endpoint::new(address), Options::default(), async |client| {
        let response = client
            .call(
                Request::new(Method::GET, "/", EmptyBody),
                &Cancellation::never(),
            )
            .await
            .unwrap();
        send_body.send(()).unwrap();
        // The body is on its way; abandon the response before reading it.
        body_sent.await.unwrap();
        drop(response);
        next_call(&client).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

mod tls {
    use super::*;
    use base_endpoint::tls::Connector;
    use rustls::{ClientConfig, RootCertStore};
    use std::io::Read;

    fn client_config() -> Arc<ClientConfig> {
        let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(identity.cert.der().clone()).unwrap();
        Arc::new(
            ClientConfig::builder_with_provider(crate::support::provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        )
    }

    #[test]
    fn cancelled_tls_handshakes_close_the_transport_and_release_construction() {
        for driver_cancelled in [false, true] {
            let (hello, received) = oneshot::channel();
            let (address, peer) = peer(move |listener| {
                let mut stream = accept(&listener);
                // Receive the client hello and never answer it.
                let mut bytes = [0; 1024];
                assert_ne!(stream.get_mut().read(&mut bytes).unwrap(), 0);
                hello.send(()).unwrap();
                match stream.get_mut().read_to_end(&mut Vec::new()) {
                    Ok(_) => {}
                    Err(error) => assert_eq!(error.kind(), io::ErrorKind::ConnectionReset),
                }
            });
            let scheduler = NativeScheduler::new().unwrap();
            let lifetime = Cancellation::new();
            let endpoint = Endpoint::new(address)
                .with_tls(Connector::from_rustls(client_config()), "localhost");
            let (client, driver) = Client::new(&scheduler, endpoint, Options::default()).unwrap();
            let application = async {
                let cancel = Cancellation::new();
                let mut call =
                    pin!(client.call(Request::new(Method::GET, "/", EmptyBody), &cancel));
                assert!(poll_once(call.as_mut()).await.is_none());
                received.await.unwrap();
                if driver_cancelled {
                    lifetime.cancel();
                } else {
                    cancel.cancel();
                }
                assert!(matches!(call.await, Err(Error::Cancelled)));
                wait_until(|| client.pool_stats().total() == 0).await;
                client.begin_close();
            };
            let (result, ()) = block_on(zip(driver.run(&scheduler, &lifetime), application));
            result.unwrap();
            assert_eq!(client.pool_stats().total(), 0);
            peer.join().unwrap();
            block_on(scheduler.shutdown());
        }
    }
}

fn nodelay_values(plan: &Plan) -> Vec<bool> {
    let values = std::mem::take(&mut *plan.nodelay_values.lock().unwrap());
    values.into_iter().map(Result::unwrap).collect()
}

#[test]
fn connections_disable_nagle_unless_configured_otherwise() {
    for tcp_nodelay in [true, false] {
        let (address, peer) = peer(|listener| respond_no_content(&listener));
        let scheduler = NativeScheduler::new().unwrap();
        let faults = Faults::new(&scheduler);
        let plan = faults.plan.clone();
        let options = Options {
            tcp_nodelay,
            ..Default::default()
        };
        drive_with(
            &faults,
            address,
            &Cancellation::new(),
            options,
            async |client| {
                next_call(&client).await;
                client.begin_close();
            },
        )
        .unwrap();
        peer.join().unwrap();
        assert_eq!(nodelay_values(&plan), [tcp_nodelay]);
        block_on(scheduler.shutdown());
    }
}

#[test]
fn a_connection_that_rejects_nodelay_remains_usable() {
    let (address, peer) = peer(|listener| respond_no_content(&listener));
    let scheduler = NativeScheduler::new().unwrap();
    let faults = Faults::new(&scheduler);
    let plan = faults.plan.clone();
    plan.nodelay.store(true, Ordering::SeqCst);
    drive(&faults, address, &Cancellation::new(), async |client| {
        next_call(&client).await;
        client.begin_close();
    })
    .unwrap();
    peer.join().unwrap();
    assert_eq!(nodelay_values(&plan), [false]);
    block_on(scheduler.shutdown());
}

#[test]
fn cancellation_while_disabling_nagle_closes_the_new_socket() {
    let (address, peer) = peer(|listener| {
        assert!(remainder(&mut accept(&listener)).is_empty());
    });
    let scheduler = NativeScheduler::new().unwrap();
    let faults = Faults::new(&scheduler);
    let plan = faults.plan.clone();
    plan.nodelay_cancelled.store(true, Ordering::SeqCst);
    drive(&faults, address, &Cancellation::new(), async |client| {
        let error = client
            .call(
                Request::new(Method::GET, "/", EmptyBody),
                &Cancellation::never(),
            )
            .await
            .err()
            .unwrap();
        assert!(matches!(error, Error::Cancelled), "{error:?}");
        client.begin_close();
    })
    .unwrap();
    peer.join().unwrap();
    // The socket closes without constructing codecs.
    assert_eq!(nodelay_values(&plan), [false]);
    assert_eq!(plan.reader_closes.load(Ordering::SeqCst), 0);
    block_on(scheduler.shutdown());
}

// A request body whose ready read adds `added` bytes and reports `reported`,
// without the end.
struct Misreporting {
    added: usize,
    reported: usize,
}
impl ReadableBody for Misreporting {
    type Error = io::Error;
    fn close(&mut self, _: Option<Self::Error>) {}
    async fn read(
        &mut self,
        _: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, Self::Error> {
        unreachable!("the upload tries each read first")
    }
    fn try_read(&mut self, buffer: &mut BufferList, _: usize) -> Result<Option<Read>, Self::Error> {
        buffer.extend(&vec![b'x'; self.added]);
        Ok(Some(Read::more(self.reported)))
    }
}

#[test]
fn a_request_body_misreporting_its_reads_fails_the_call() {
    for (added, reported, reason) in [
        (5, 2, "request body read reported other than it added"),
        (0, 0, "request body read added nothing and did not end"),
    ] {
        let (address, peer) = peer(|listener| {
            let mut stream = accept(&listener);
            assert!(head(&mut stream).contains("chunked"));
            // The connection is retired with the request unfinished.
            remainder(&mut stream);
        });
        run_endpoint(Endpoint::new(address), Options::default(), async |client| {
            let error = client
                .call(
                    Request::new(Method::POST, "/", Misreporting { added, reported }),
                    &Cancellation::never(),
                )
                .await
                .err()
                .unwrap();
            assert!(matches!(error, Error::Body(_)), "{error:?}");
            assert_eq!(chain(&error), ["body failed", reason]);
            client.begin_close();
        });
        peer.join().unwrap();
    }
}

/// What a connection sends when its session sees a graceful stop that the
/// driver has not yet seen, and so before the driver closes the pool, or
/// `None` if the session committed the connection to the pool regardless.
///
/// The driver closes the pool when it is next polled after the stop. A
/// connection the driver polls in place is polled after that, so only a
/// connection that runs as a task of a scope can see the stop with the pool
/// still open. The test's thread polls the driver, so blocking it holds the
/// pool open while the connection's task finishes.
fn sent_after_a_stop_the_pool_has_not_seen(options: Options) -> Option<Vec<u8>> {
    let (sent, sending) = mpsc::channel();
    let (address, peer) = peer(move |listener| {
        sent.send(remainder(&mut accept(&listener))).unwrap();
    });
    let scheduler = NativeScheduler::with_options(base_scheduler_native::NativeOptions {
        worker_count: 2,
        ..Default::default()
    })
    .unwrap();
    let faults = Faults::new(&scheduler);
    let plan = faults.plan.clone();
    let (reached, release) = plan.gate(true);
    let lifetime = Cancellation::new();
    let (bytes, result) = scheduler.scope(async |scope| {
        let (client, driver) = Client::new(&faults, Endpoint::new(address), options).unwrap();
        let application = async {
            let never = Cancellation::never();
            let mut call = pin!(client.call(Request::new(Method::GET, "/", EmptyBody), &never));
            assert!(poll_once(call.as_mut()).await.is_none());
            reached.await.unwrap();
            assert!(lifetime.cancel_by(Some(std::time::Instant::now() + Duration::from_secs(10))));
            release.send(()).unwrap();
            // Block the driver's thread until the connection's task has
            // closed the transport and released its construction.
            let bytes = sending.recv_timeout(Duration::from_secs(10)).unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while client.pool_stats().building != 0 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "construction was not released"
                );
                std::thread::yield_now();
            }
            // A connection committed to the pool would be retiring now.
            let stats = client.pool_stats();
            assert!(!stats.closed, "the driver closed the pool first");
            let committed = stats.live + stats.retiring != 0;
            // Blocking on the channel can consume the wake the stop gave this
            // thread, so poll the driver again.
            yield_now().await;
            // The driver usually returns, forcing the stop, before the call
            // is polled again, which reports it cancelled; a call polled
            // first reports the client closed. Either reports the stop, and
            // `committed` alone shows whether the connection was committed.
            let error = call.await.err().unwrap();
            assert!(
                matches!(error, Error::Closed | Error::Cancelled),
                "{error:?}"
            );
            (!committed).then_some(bytes)
        };
        // On expiry the driver and the application are dropped, closing
        // their connections, before the test fails.
        let (result, bytes) = scheduler
            .timeout_local(
                Duration::from_secs(15),
                zip(driver.run(scope, &lifetime), application),
            )
            .await
            .expect("the client and its driver did not finish within 15 s");
        (bytes, result)
    });
    result.unwrap();
    // The transport was closed once in each direction.
    assert_eq!(plan.reader_closes.load(Ordering::SeqCst), 1);
    assert_eq!(plan.writer_closes.load(Ordering::SeqCst), 1);
    peer.join().unwrap();
    block_on(scheduler.shutdown());
    bytes
}

#[test]
fn a_stop_seen_before_the_pool_closes_abandons_the_new_connection() {
    let options = Options {
        tcp_nodelay: false,
        ..Default::default()
    };
    assert_eq!(
        sent_after_a_stop_the_pool_has_not_seen(options),
        Some(Vec::new())
    );
}

/// HTTP/2's session, which reads and writes the transport itself, at the same
/// points of construction and cleanup.
#[cfg(feature = "http2")]
mod http2 {
    use super::*;
    use crate::support::http2::{Origin, options};
    use std::time::Instant;

    // HTTP/2 with prior knowledge, adding no wait between connecting and
    // starting the session.
    fn without_nodelay() -> Options {
        Options {
            tcp_nodelay: false,
            ..options()
        }
    }

    #[test]
    fn cancellation_after_tcp_connect_closes_the_transport_before_the_session_starts() {
        let (address, peer) = peer(|listener| {
            // The transport is closed before the session sends its preface.
            assert!(remainder(&mut accept(&listener)).is_empty());
        });
        let scheduler = NativeScheduler::new().unwrap();
        let faults = Faults::new(&scheduler);
        let plan = faults.plan.clone();
        let (reached, release) = plan.gate(true);
        let result = drive_with(
            &faults,
            address,
            &Cancellation::new(),
            without_nodelay(),
            async |client| {
                let cancel = Cancellation::new();
                let mut call =
                    pin!(client.call(Request::new(Method::GET, "/", EmptyBody), &cancel));
                assert!(poll_once(call.as_mut()).await.is_none());
                reached.await.unwrap();
                // The call's cancellation cancels its connection's construction.
                cancel.cancel();
                assert!(matches!(call.await, Err(Error::Cancelled)));
                release.send(()).unwrap();
                wait_until(|| client.pool_stats().total() == 0).await;
                client.begin_close();
            },
        );
        result.unwrap();
        assert_eq!(plan.reader_closes.load(Ordering::SeqCst), 1);
        assert_eq!(plan.writer_closes.load(Ordering::SeqCst), 1);
        peer.join().unwrap();
        block_on(scheduler.shutdown());
    }

    #[test]
    fn a_stop_after_tcp_connect_abandons_the_connection_before_its_commit() {
        let (finish, finishing) = mpsc::channel();
        let (address, peer) = peer(move |listener| {
            // The first connection admits one stream, which its response holds.
            let mut first = Origin::accept(
                &listener,
                base_http2::Options {
                    concurrent_stream_count_limit: 1,
                    ..Default::default()
                },
            );
            first.until(|origin| !origin.requests().is_empty());
            let id = first.requests()[0];
            first.respond_partly(id, 4, b"do");
            finishing.recv().unwrap();
            first
                .connection
                .send_data_exact(id, 2, true, |list, _| {
                    list.extend(b"ne");
                    true
                })
                .unwrap();
            first.flush();
            first.closed();
            // The abandoned transport was closed before the session sent its preface.
            assert!(remainder(&mut accept(&listener)).is_empty());
        });
        let scheduler = NativeScheduler::new().unwrap();
        let faults = Faults::new(&scheduler);
        let plan = faults.plan.clone();
        let lifetime = Cancellation::new();
        let result = drive_with(
            &faults,
            address,
            &lifetime,
            without_nodelay(),
            async |client| {
                let never = Cancellation::never();
                let first = Request::new(Method::GET, "/first", EmptyBody);
                let mut first = client.call(first, &never).await.unwrap();
                // The first connection is full, so the next call builds another.
                let (reached, release) = plan.gate(true);
                let mut call =
                    pin!(client.call(Request::new(Method::GET, "/second", EmptyBody), &never));
                assert!(poll_once(call.as_mut()).await.is_none());
                reached.await.unwrap();
                // A graceful stop leaves construction running, but closes the
                // pool the connection would join.
                assert!(lifetime.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
                release.send(()).unwrap();
                // The call is not polled until the connection is abandoned:
                // a call that returns cancels its connection's construction.
                // The first response keeps the driver running, so the stop is
                // not forced.
                wait_until(|| client.pool_stats().building == 0).await;
                let error = call.await.err().unwrap();
                assert!(matches!(error, Error::Closed), "{error:?}");
                // The response in progress finishes under the stop.
                finish.send(()).unwrap();
                assert_eq!(super::super::payload(&mut first.body).await, b"done");
            },
        );
        // Abandoning the connection is not a failure of the driver.
        result.unwrap();
        // Both connections closed each direction once.
        assert_eq!(plan.reader_closes.load(Ordering::SeqCst), 2);
        assert_eq!(plan.writer_closes.load(Ordering::SeqCst), 2);
        peer.join().unwrap();
        block_on(scheduler.shutdown());
    }

    #[test]
    fn a_stop_seen_before_the_pool_closes_abandons_the_new_connection_before_its_preface() {
        assert_eq!(
            sent_after_a_stop_the_pool_has_not_seen(without_nodelay()),
            Some(Vec::new())
        );
    }

    // Wait for a message from the peer thread without blocking the executor.
    async fn received<T>(receiver: &mpsc::Receiver<T>) -> T {
        loop {
            if let Ok(value) = receiver.try_recv() {
                return value;
            }
            yield_now().await;
        }
    }

    #[test]
    fn a_forced_stop_closes_the_connection_without_ending_its_output() {
        let (requested, request) = mpsc::channel();
        let (drained, draining) = mpsc::channel();
        let (address, peer) = peer(move |listener| {
            let mut origin = Origin::accept(&listener, base_http2::Options::default());
            origin.until(|origin| !origin.requests().is_empty());
            requested.send(()).unwrap();
            // The graceful stop sends GOAWAY; the request is never answered.
            origin.until(Origin::went_away);
            drained.send(()).unwrap();
            origin.closed();
        });
        let scheduler = NativeScheduler::new().unwrap();
        let faults = Faults::new(&scheduler);
        let plan = faults.plan.clone();
        let lifetime = Cancellation::new();
        let result = drive_with(&faults, address, &lifetime, options(), async |client| {
            let never = Cancellation::never();
            let call = client.call(Request::new(Method::GET, "/never", EmptyBody), &never);
            let stopping = async {
                received(&request).await;
                assert!(lifetime.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
                received(&draining).await;
                // Forcing the stop ends the input at once, and the output,
                // with nothing left to write, without an error.
                lifetime.cancel();
            };
            let (result, ()) = zip(call, stopping).await;
            let error = result.err().unwrap();
            assert!(matches!(error, Error::Cancelled), "{error:?}");
        });
        result.unwrap();
        // The forced connection did not end its output before closing it.
        assert_eq!(plan.writer_finishes.load(Ordering::SeqCst), 0);
        assert_eq!(plan.writer_closes.load(Ordering::SeqCst), 1);
        peer.join().unwrap();
        block_on(scheduler.shutdown());
    }

    #[test]
    fn a_graceful_close_ends_the_output_before_closing_it() {
        let (address, peer) = peer(|listener| Origin::serve_once(&listener));
        let scheduler = NativeScheduler::new().unwrap();
        let faults = Faults::new(&scheduler);
        let plan = faults.plan.clone();
        let result = drive_with(
            &faults,
            address,
            &Cancellation::new(),
            options(),
            async |client| {
                let request = Request::new(Method::GET, "/", EmptyBody);
                let mut response = client.call(request, &Cancellation::never()).await.unwrap();
                assert_eq!(super::super::payload(&mut response.body).await, b"/");
                client.begin_close();
            },
        );
        result.unwrap();
        assert_eq!(plan.writer_finishes.load(Ordering::SeqCst), 1);
        assert_eq!(plan.writer_closes.load(Ordering::SeqCst), 1);
        peer.join().unwrap();
        block_on(scheduler.shutdown());
    }

    #[test]
    fn cleanup_failures_are_reported_by_the_driver_after_closing_everything() {
        for fault in ["reader close", "writer close"] {
            let (address, peer) = peer(|listener| Origin::serve_once(&listener));
            let scheduler = NativeScheduler::new().unwrap();
            let faults = Faults::new(&scheduler);
            let plan = faults.plan.clone();
            match fault {
                "reader close" => &plan.reader_close,
                _ => &plan.writer_close,
            }
            .store(true, Ordering::SeqCst);
            let result = drive_with(
                &faults,
                address,
                &Cancellation::new(),
                options(),
                async |client| {
                    let request = Request::new(Method::GET, "/", EmptyBody);
                    let mut response = client.call(request, &Cancellation::never()).await.unwrap();
                    assert_eq!(super::super::payload(&mut response.body).await, b"/");
                    client.begin_close();
                },
            );
            let error = result.unwrap_err();
            assert!(matches!(error, Error::Io(_)), "{error:?}");
            assert_eq!(chain(&error)[1], format!("injected {fault} failure"));
            // Each direction is closed once even when the other one fails.
            assert_eq!(plan.reader_closes.load(Ordering::SeqCst), 1);
            assert_eq!(plan.writer_closes.load(Ordering::SeqCst), 1);
            peer.join().unwrap();
            block_on(scheduler.shutdown());
        }
    }
}
