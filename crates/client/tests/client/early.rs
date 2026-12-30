// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A server that answers before the request is complete (RFC 9110 §7.5),
//! then closes the connection while the client still uploads: the response
//! is the call's result, and the upload's failure ends only the upload. A
//! response that says the server closes the connection stops the upload at
//! once, and the client closes its side (RFC 9112 §9.5).
use super::{accept, chain, head, peer, run};
use base_http::{
    Method, Request,
    body::{self, BufferList, ReadableBody},
};
use base_http_client::{Client, Endpoint, Options};
use base_scheduler::{Cancellation, Clock, SpawnScoped};
use base_scheduler_native::NativeScheduler;
use futures_lite::future::zip;
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{Shutdown, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Poll},
    time::Duration,
};

/// A body that never ends, 64 KiB a read, counting what it gives and its
/// closes.
#[derive(Clone, Default)]
struct Endless {
    given: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
}

impl Endless {
    fn closes(&self) -> usize {
        self.closes.load(Ordering::SeqCst)
    }
}

impl ReadableBody for Endless {
    type Error = std::convert::Infallible;
    fn close(&mut self, _: Option<Self::Error>) {
        self.closes.fetch_add(1, Ordering::SeqCst);
    }
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<body::Read, Self::Error> {
        let spare = buffer.spare_up_to(64 << 10);
        let size = spare.len();
        spare.fill(b'u');
        buffer.filled(size);
        self.given.fetch_add(size, Ordering::SeqCst);
        Ok(body::Read::more(size))
    }
}

// Yield until `done`, which the driver, polled alongside, brings about.
async fn until(mut done: impl FnMut() -> bool) {
    while !done() {
        futures_lite::future::yield_now().await;
    }
}

fn response(size: usize, close: bool) -> Vec<u8> {
    let mut bytes = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {size}\r\n{}\r\n",
        if close { "Connection: close\r\n" } else { "" }
    )
    .into_bytes();
    bytes.resize(bytes.len() + size, b'r');
    bytes
}

async fn body_of<B: ReadableBody<Error: std::fmt::Debug>>(
    response: &mut base_http::Response<B>,
) -> Vec<u8> {
    base_http_fixtures::body::collect(&mut response.body, &Cancellation::never())
        .await
        .unwrap()
        .data
}

fn is_transport(error: &base_http_client::Error) -> bool {
    let chain = chain(error);
    chain
        .iter()
        .any(|cause| cause.contains("Connection reset") || cause.contains("Broken pipe"))
}

// A server answers `size` bytes, keeping the connection, then half-closes
// and stops reading, so that the upload blocks; once the client has the
// head, the server drops the connection, resetting it under the unread
// upload, which fails. The response, whole in the client's socket, is read
// only after that failure.
fn half_close_then_reset(size: usize) {
    let (signal, signalled) = mpsc::channel::<()>();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        stream.get_mut().write_all(&response(size, false)).unwrap();
        stream.get_ref().shutdown(Shutdown::Write).unwrap();
        signalled.recv().unwrap();
        drop(stream);
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let upload = Endless::default();
        let request = Request::new(Method::POST, "/", upload.clone());
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        assert_eq!(upload.closes(), 0, "the upload goes on after the head");
        signal.send(()).unwrap();
        // The reset fails the upload, which closes its source without
        // cancelling the exchange.
        until(|| upload.closes() == 1).await;
        assert_eq!(body_of(&mut response).await, vec![b'r'; size]);
        drop(response);
        until(|| client.pool_stats().total() == 0).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn a_response_read_after_its_upload_fails_is_whole() {
    half_close_then_reset(64 << 10);
}

#[test]
fn a_short_response_read_after_its_upload_fails_is_whole() {
    half_close_then_reset(5);
}

#[test]
fn a_connection_whose_upload_failed_is_retired_not_reused() {
    let (signal, signalled) = mpsc::channel::<()>();
    let (address, peer) = peer(move |listener| {
        // A response that keeps the connection, then a reset under the
        // upload, which fails it.
        let mut stream = accept(&listener);
        head(&mut stream);
        stream.get_mut().write_all(&response(4, false)).unwrap();
        signalled.recv().unwrap();
        drop(stream);
        // The next request arrives on a new connection.
        let mut stream = accept(&listener);
        head(&mut stream);
        stream.get_mut().write_all(&response(4, false)).unwrap();
        let mut eof = [0];
        assert_eq!(stream.read(&mut eof).unwrap(), 0);
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let upload = Endless::default();
        let request = Request::new(Method::POST, "/", upload.clone());
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        assert_eq!(body_of(&mut response).await, b"rrrr");
        drop(response);
        // The response kept the connection, but the request writer is not
        // returned: it is still uploading.
        assert_eq!(client.pool_stats().total(), 1);
        signal.send(()).unwrap();
        // The failed writer retires its connection, which is not reused.
        until(|| upload.closes() == 1 && client.pool_stats().total() == 0).await;
        let request = Request::new(Method::GET, "/", body::EmptyBody);
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        assert_eq!(body_of(&mut response).await, b"rrrr");
        drop(response);
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn a_server_that_closes_at_once_after_answering_never_fails_the_call() {
    const ROUND_COUNT: usize = 200;
    let (address, peer) = peer(|listener| {
        for round in 0..ROUND_COUNT {
            let mut stream = accept(&listener);
            head(&mut stream);
            if round % 2 == 1 {
                // Some of the upload arrives first, so that the close
                // certainly resets the connection under unread data.
                let mut some = [0; 4096];
                stream.read_exact(&mut some).unwrap();
            }
            stream.get_mut().write_all(&response(5, true)).unwrap();
            drop(stream);
        }
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        for round in 0..ROUND_COUNT {
            // The response is whole in the client's socket before the close,
            // so neither the call nor its body may fail.
            let upload = Endless::default();
            let request = Request::new(Method::POST, "/", upload.clone());
            let mut response = match client.call(request, &Cancellation::never()).await {
                Ok(response) => response,
                Err(error) => panic!("round {round}: {:?}", chain(&error)),
            };
            assert_eq!(body_of(&mut response).await, b"rrrrr", "round {round}");
            drop(response);
            until(|| upload.closes() == 1).await;
        }
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn a_response_is_seen_on_a_worker_once_the_upload_waits() {
    // The server answers at once, keeping the connection, and reads nothing
    // more, so the upload fills the sockets' buffers and waits, which ends
    // the poll. The head's future waits on the scheduler's readiness, which
    // the worker running the call refreshes only between polls, so this is
    // where the head is seen. The server then resets the connection under the
    // unread upload, which fails.
    let (signal, signalled) = mpsc::channel::<()>();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        stream.get_mut().write_all(&response(5, false)).unwrap();
        signalled.recv().unwrap();
        drop(stream);
    });
    let scheduler = NativeScheduler::new().unwrap();
    let upload = Endless::default();
    scheduler.scope(async |scope| {
        let (client, driver) =
            Client::new(&scheduler, Endpoint::new(address), Options::default()).unwrap();
        let lifetime = Cancellation::new();
        let call = {
            let client = client.clone();
            let upload = upload.clone();
            scope
                .spawn(async move {
                    let request = Request::new(Method::POST, "/", upload.clone());
                    let mut response = client.call(request, &Cancellation::never()).await.unwrap();
                    assert_eq!(upload.closes(), 0, "the upload goes on after the head");
                    assert_eq!(body_of(&mut response).await, b"rrrrr");
                })
                .unwrap()
        };
        let application = async {
            call.await.unwrap();
            signal.send(()).unwrap();
            until(|| upload.closes() == 1).await;
            client.begin_close();
        };
        // Bound a broken test, whose upload would never stop.
        let finished = scheduler
            .timeout_local(
                Duration::from_secs(15),
                zip(driver.run(&scheduler, &lifetime), application),
            )
            .await;
        let (driven, ()) = finished.expect("the call did not see its response within 15 s");
        driven.unwrap();
    });
    futures_lite::future::block_on(scheduler.shutdown());
    peer.join().unwrap();
}

#[test]
fn a_server_that_closes_without_answering_fails_the_call_with_a_transport_error() {
    // The upload's failure and the head's look alike, and whether the head's
    // read or the upload fails first varies, so this repeats.
    const ROUND_COUNT: usize = 20;
    let (address, peer) = peer(|listener| {
        for _ in 0..ROUND_COUNT {
            let mut stream = accept(&listener);
            head(&mut stream);
            let mut some = [0; 4096];
            stream.read_exact(&mut some).unwrap();
        }
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        for round in 0..ROUND_COUNT {
            let upload = Endless::default();
            let request = Request::new(Method::POST, "/", upload.clone());
            let error = client
                .call(request, &Cancellation::never())
                .await
                .err()
                .unwrap();
            assert!(is_transport(&error), "round {round}: {:?}", chain(&error));
            assert_eq!(upload.closes(), 1);
            until(|| client.pool_stats().total() == 0).await;
        }
        client.begin_close();
    });
    peer.join().unwrap();
}

/// A body that gives more than the length it declares.
struct Overlong;

impl ReadableBody for Overlong {
    type Error = std::convert::Infallible;
    fn length(&self) -> Option<u64> {
        Some(4)
    }
    fn close(&mut self, _: Option<Self::Error>) {}
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<body::Read, Self::Error> {
        buffer.extend(b"too long");
        Ok(body::Read::last(8, None))
    }
}

#[test]
fn an_upload_that_fails_for_its_own_reason_abandons_the_exchange() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        // The client abandons the exchange, closing the connection.
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest);
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let request = Request::new(Method::POST, "/", Overlong);
        let error = client
            .call(request, &Cancellation::never())
            .await
            .err()
            .unwrap();
        assert!(
            chain(&error)
                .iter()
                .any(|cause| cause.contains("does not match its declared length")),
            "{:?}",
            chain(&error)
        );
        until(|| client.pool_stats().total() == 0).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

// Once the client has written more of its request than the server buffers,
// the server answers, then resets the connection under what it has not
// read, and tells the client, which writes or ends its output after the
// reset.
fn imperative(
    after_reset: impl for<'scope> AsyncFnOnce(
        &Client<'scope>,
        base_http_client::RequestBodyWriter<'scope>,
        base_http_client::PendingResponse<'scope>,
    ),
) {
    let (written, writing) = mpsc::channel::<()>();
    let (signal, signalled) = mpsc::channel::<()>();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        writing.recv().unwrap();
        head(&mut stream);
        stream.get_mut().write_all(&response(5, true)).unwrap();
        drop(stream);
        signal.send(()).unwrap();
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let never = Cancellation::never();
        let request = client.open(Method::POST, "/", &never).await.unwrap();
        let (mut output, response) = request.split();
        // On loopback a write that returns is in the server's socket, past
        // what its reader buffers.
        output.write_all(&[b'u'; 16 << 10], &never).await.unwrap();
        written.send(()).unwrap();
        signalled.recv().unwrap();
        after_reset(&client, output, response).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn a_write_after_a_reset_fails_without_losing_the_response() {
    imperative(async |client, mut output, response| {
        let never = Cancellation::never();
        // The first write may still be accepted; one that follows it fails.
        let error = loop {
            if let Err(error) = output.write_all(&[b'u'; 4096], &never).await {
                break error;
            }
        };
        assert!(is_transport(&error), "{:?}", chain(&error));
        // The output has ended with that failure, which later writes and the
        // flush report.
        let again = output.write_all(b"u", &never).await.unwrap_err();
        assert_eq!(chain(&again), chain(&error));
        assert_eq!(
            chain(&output.flush(&never).await.unwrap_err()),
            chain(&error)
        );
        let mut response = response.await.unwrap();
        assert_eq!(body_of(&mut response).await, b"rrrrr");
        drop(response);
        until(|| client.pool_stats().total() == 0).await;
    });
}

#[test]
fn an_end_written_after_a_reset_fails_without_losing_the_response() {
    imperative(async |client, mut output, response| {
        let never = Cancellation::never();
        // The client's driver writes the end, which the reset fails.
        output.close_write(None);
        let error = output.flush(&never).await.unwrap_err();
        assert!(is_transport(&error), "{:?}", chain(&error));
        let mut response = response.await.unwrap();
        assert_eq!(body_of(&mut response).await, b"rrrrr");
        drop(response);
        until(|| client.pool_stats().total() == 0).await;
    });
}

/// A body whose read waits until `answered`, registering no waker, then
/// fails.
struct FailsOnceAnswered(Arc<AtomicBool>);

impl ReadableBody for FailsOnceAnswered {
    type Error = std::io::Error;
    fn close(&mut self, _: Option<Self::Error>) {}
    async fn read(
        &mut self,
        _: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<body::Read, Self::Error> {
        std::future::poll_fn(|_: &mut Context<'_>| {
            if self.0.load(Ordering::SeqCst) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        Err(std::io::Error::other("the source failed"))
    }
}

#[test]
fn a_source_that_fails_as_the_head_arrives_fails_the_call() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        // An interim response and the final head, in one write, so that the
        // client reads both in one poll of the head. The head keeps the
        // connection, since one that closes it would stop the source's read
        // (RFC 9112 §9.5).
        let mut answer = b"HTTP/1.1 103 Early Hints\r\nLink: </style>\r\n\r\n".to_vec();
        answer.extend(response(5, false));
        stream.get_mut().write_all(&answer).unwrap();
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest);
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let answered = Arc::new(AtomicBool::new(false));
        // The interim response, observed in the poll that reads the final
        // head, lets the source fail in that poll, after the head arrived.
        let observer = answered.clone();
        let mut context = base_http::ClientContext::new(move |_: base_http::ResponseMetadata| {
            observer.store(true, Ordering::SeqCst);
            async { Ok::<_, std::convert::Infallible>(()) }
        });
        let request = Request::new(Method::POST, "/", FailsOnceAnswered(answered));
        // The source's failure abandons the exchange, so it is the call's
        // result although the head arrived.
        let error =
            base_http::Handler::call(&client, request, &mut context, &Cancellation::never())
                .await
                .err()
                .unwrap();
        assert!(
            chain(&error)
                .iter()
                .any(|cause| cause == "the source failed"),
            "{:?}",
            chain(&error)
        );
        until(|| client.pool_stats().total() == 0).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

// Read a chunked request body from `stream` until the client ends its
// output, returning the size of the chunks' data that arrived. A read that
// fails, as at the stream's read timeout when the client never ends its
// output, fails the test.
fn chunked_payload(stream: &mut BufReader<TcpStream>) -> usize {
    let mut size = 0;
    loop {
        let mut line = Vec::new();
        stream
            .read_until(b'\n', &mut line)
            .expect("the client ends its output");
        let Some(digits) = line.strip_suffix(b"\r\n") else {
            // The output ended within the size line.
            return size;
        };
        let chunk_size = usize::from_str_radix(std::str::from_utf8(digits).unwrap(), 16).unwrap();
        // The chunk's data and its line ending, or what arrives of them.
        let mut left = chunk_size + 2;
        let mut data = vec![0; 1 << 16];
        while left > 0 {
            let read = stream
                .read(&mut data[..left.min(1 << 16)])
                .expect("the client ends its output");
            if read == 0 {
                return size + (chunk_size + 2 - left).min(chunk_size);
            }
            left -= read;
        }
        size += chunk_size;
        if chunk_size == 0 {
            // The last chunk: the request was whole.
            return size;
        }
    }
}

// Wait until `given` stops growing: the client's writes then wait on full
// socket buffers.
fn until_waiting(given: &AtomicUsize) {
    let mut last = usize::MAX;
    loop {
        std::thread::sleep(std::time::Duration::from_millis(20));
        let now = given.load(Ordering::SeqCst);
        if now == last && now > 0 {
            return;
        }
        last = now;
    }
}

// A server answers `answer`, at once or once the client's writes wait, then
// reads the rest of the request until the client ends its output, reporting
// how much of the body's data arrived. The client sees that the response
// stopped the upload, and that the server reached the end while the response
// was still unread, so that the client ended its side of the connection at
// once.
fn declined(answer: &'static [u8], once_waiting: bool) {
    let upload = Endless::default();
    let given = upload.given.clone();
    let (ended, ending) = mpsc::channel::<usize>();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        if once_waiting {
            until_waiting(&given);
        }
        stream.get_mut().write_all(answer).unwrap();
        ended.send(chunked_payload(&mut stream)).unwrap();
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let request = Request::new(Method::POST, "/", upload.clone());
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        assert_eq!(upload.closes(), 1, "the upload stops with the head");
        let given = upload.given.load(Ordering::SeqCst);
        let mut received = None;
        until(|| {
            received = ending.try_recv().ok();
            received.is_some()
        })
        .await;
        let received = received.unwrap();
        assert!(received <= given, "{received} of {given} bytes");
        assert_eq!(body_of(&mut response).await, b"rrrrr");
        drop(response);
        until(|| client.pool_stats().total() == 0).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

const CLOSES: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nrrrrr";

#[test]
fn a_response_that_closes_the_connection_stops_the_upload() {
    declined(CLOSES, false);
}

#[test]
fn a_response_that_closes_the_connection_stops_an_upload_that_waits() {
    declined(CLOSES, true);
}

#[test]
fn an_http_1_0_response_without_keep_alive_stops_the_upload() {
    declined(b"HTTP/1.0 200 OK\r\nContent-Length: 5\r\n\r\nrrrrr", false);
}

/// A body that never ends, 1 KiB a read, each read waiting until the server
/// has read at least as many bytes as the body gave before. The server also
/// counts the chunks' framing, a few bytes each, so the client's every write
/// finds the connection's buffers all but empty and is taken at once.
struct Lockstep {
    given: usize,
    read: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
}

impl ReadableBody for Lockstep {
    type Error = std::convert::Infallible;
    fn close(&mut self, _: Option<Self::Error>) {
        self.closes.fetch_add(1, Ordering::SeqCst);
    }
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<body::Read, Self::Error> {
        while self.read.load(Ordering::SeqCst) < self.given {
            std::thread::yield_now();
        }
        let spare = buffer.spare_up_to(1 << 10);
        let size = spare.len();
        spare.fill(b'u');
        buffer.filled(size);
        self.given += size;
        Ok(body::Read::more(size))
    }
}

/// On drop, lets every [`Lockstep`] read through.
struct Release(Arc<AtomicUsize>);

impl Drop for Release {
    fn drop(&mut self) {
        self.0.store(usize::MAX, Ordering::SeqCst);
    }
}

/// The most a [`lockstep`] server reads before it closes the connection.
const LIMIT: usize = 16 << 20;

/// A [`lockstep`] server.
struct Server {
    address: std::net::SocketAddr,
    peer: std::thread::JoinHandle<()>,
    /// How much the server has read.
    read: Arc<AtomicUsize>,
    /// How much the server read in all, and whether the client ended its
    /// output first.
    ending: mpsc::Receiver<(usize, bool)>,
}

// A server that answers that it closes the connection at once, then reads
// the request as fast as the client writes it, until the client ends its
// output or `LIMIT` is read, when it closes the connection and reports.
fn lockstep() -> Server {
    let read = Arc::new(AtomicUsize::new(0));
    let counter = read.clone();
    let (ended, ending) = mpsc::channel::<(usize, bool)>();
    let (address, peer) = peer(move |listener| {
        // Release a read waiting on what is left unread, even if this
        // thread fails.
        let _release = Release(read.clone());
        let mut stream = accept(&listener);
        head(&mut stream);
        stream.get_mut().write_all(CLOSES).unwrap();
        let mut data = vec![0; 1 << 16];
        let mut total = stream.buffer().len();
        stream.consume(total);
        let end = loop {
            read.store(total, Ordering::SeqCst);
            if total >= LIMIT {
                break false;
            }
            match stream.get_mut().read(&mut data).unwrap() {
                0 => break true,
                size => total += size,
            }
        };
        ended.send((total, end)).unwrap();
    });
    Server {
        address,
        peer,
        read: counter,
        ending,
    }
}

// Wait for a `lockstep` server's report, and check that the client ended its
// output within about the scheduler's budget of 128 operations in a poll,
// writes of 1 KiB and a few bytes of framing each, after which output gives
// way: within `SEEN`, which is twice that, so that it admits only the first
// give-way, and so well before the server stops reading at `LIMIT`.
async fn stopped_early(ending: &mpsc::Receiver<(usize, bool)>) {
    let mut received = None;
    until(|| {
        // A server that failed fails the test at once.
        received = match ending.try_recv() {
            Err(mpsc::TryRecvError::Disconnected) => panic!("the server failed"),
            result => result.ok(),
        };
        received.is_some()
    })
    .await;
    let (total, end) = received.unwrap();
    const SEEN: usize = 256 << 10;
    assert!(end && total < SEEN, "the server read {total} bytes");
}

// A server that reads the request as fast as the client writes it never makes
// the client's writes wait, and the client still sees, within the scheduler's
// budget of 128 operations in a poll, after which the upload gives way, the
// response that stops the upload, rather than writing until the body ends,
// which this one never does. The server reads at most `LIMIT`, then closes the
// connection, so that a client that misses the response fails the test rather
// than hanging it.
#[test]
fn a_response_that_closes_the_connection_stops_an_upload_that_never_waits() {
    let Server {
        address,
        peer,
        read,
        ending,
    } = lockstep();
    let closes = Arc::new(AtomicUsize::new(0));
    let upload = Lockstep {
        given: 0,
        read,
        closes: closes.clone(),
    };
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let request = Request::new(Method::POST, "/", upload);
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        assert_eq!(
            closes.load(Ordering::SeqCst),
            1,
            "the upload stops with the head"
        );
        stopped_early(&ending).await;
        assert_eq!(body_of(&mut response).await, b"rrrrr");
        drop(response);
        until(|| client.pool_stats().total() == 0).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

// As above, through the imperative output: writes in a loop, polled in the
// same task as the response, against a server that never makes them wait,
// stop when the response says the server wants none of the rest.
#[test]
fn a_response_that_closes_the_connection_stops_writes_that_never_wait() {
    let Server {
        address,
        peer,
        read,
        ending,
    } = lockstep();
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let never = Cancellation::never();
        let request = client.open(Method::POST, "/", &never).await.unwrap();
        let (mut output, response) = request.split();
        let chunk = [b'u'; 1 << 10];
        let writes = async {
            let (mut sent, mut given) = (0, 0);
            loop {
                // Each write waits until the server has read all but the
                // last, so that the connection's buffers take it at once.
                // The last is not waited for: a write that finds the rest
                // declined discards its data, which never arrives.
                while read.load(Ordering::SeqCst) < sent {
                    std::thread::yield_now();
                }
                sent = given;
                given += chunk.len();
                if let Err(error) = output.write_all(&chunk, &never).await {
                    return error;
                }
            }
        };
        let (error, response) = zip(writes, response).await;
        stopped_early(&ending).await;
        // The write after the response's head discards its data and
        // succeeds; later writes report the output closed.
        assert!(
            matches!(error, base_http_client::Error::Closed),
            "{error:?}"
        );
        let mut response = response.unwrap();
        assert_eq!(body_of(&mut response).await, b"rrrrr");
        drop(response);
        drop(output);
        until(|| client.pool_stats().total() == 0).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

// A server answers `answer` at once, then closes the connection once told,
// while the client, sending `persistent`, sees whether the upload went on.
fn going(answer: &'static [u8], persistent: Option<bool>) {
    let (signal, signalled) = mpsc::channel::<()>();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        stream.get_mut().write_all(answer).unwrap();
        signalled.recv().unwrap();
        drop(stream);
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let upload = Endless::default();
        let mut request = Request::new(Method::POST, "/", upload.clone());
        request.persistent = persistent;
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        assert_eq!(body_of(&mut response).await, b"rrrrr");
        drop(response);
        assert_eq!(upload.closes(), 0, "the upload goes on after the head");
        signal.send(()).unwrap();
        // The server's close fails the upload.
        until(|| upload.closes() == 1 && client.pool_stats().total() == 0).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn a_close_that_answers_the_requests_own_leaves_the_upload_going() {
    going(CLOSES, Some(false));
}

#[test]
fn an_http_1_0_response_with_keep_alive_leaves_the_upload_going() {
    going(
        b"HTTP/1.0 200 OK\r\nContent-Length: 5\r\nConnection: keep-alive\r\n\r\nrrrrr",
        None,
    );
}

// The client writes some of its request, and the server answers that it
// closes the connection, then reads the rest of the request to its end;
// once the client has the head, it writes or ends its output.
fn imperative_declined(
    after_head: impl for<'scope> AsyncFnOnce(base_http_client::RequestBodyWriter<'scope>),
) {
    let (ended, ending) = mpsc::channel::<usize>();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        // The request, of unknown length, is chunked.
        let mut chunk = [0; 9];
        stream.read_exact(&mut chunk).unwrap();
        assert_eq!(&chunk, b"4\r\nuuuu\r\n");
        stream.get_mut().write_all(CLOSES).unwrap();
        ended.send(chunked_payload(&mut stream)).unwrap();
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let never = Cancellation::never();
        let request = client.open(Method::POST, "/", &never).await.unwrap();
        let (mut output, response) = request.split();
        output.write_all(b"uuuu", &never).await.unwrap();
        let mut response = response.await.unwrap();
        after_head(output).await;
        // The server reaches the end while the response is unread, having
        // received nothing after the head.
        let mut received = None;
        until(|| {
            received = ending.try_recv().ok();
            received.is_some()
        })
        .await;
        assert_eq!(received, Some(0));
        assert_eq!(body_of(&mut response).await, b"rrrrr");
        drop(response);
        until(|| client.pool_stats().total() == 0).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

#[test]
fn a_write_after_a_response_that_closes_the_connection_sends_nothing() {
    imperative_declined(async |mut output| {
        let never = Cancellation::never();
        // The write that finds the output declined discards its data and
        // ends the output, so that the next one finds it closed.
        let mut buffer = BufferList::new();
        buffer.extend(b"more");
        output.write(&mut buffer, None, &never).await.unwrap();
        assert!(buffer.is_empty());
        assert!(matches!(
            output.write_all(b"more", &never).await,
            Err(base_http_client::Error::Closed)
        ));
        output.flush(&never).await.unwrap();
        output.finish(&never).await.unwrap();
    });
}

#[test]
fn an_end_after_a_response_that_closes_the_connection_is_not_written() {
    imperative_declined(async |mut output| {
        let never = Cancellation::never();
        output.close_write(None);
        output.flush(&never).await.unwrap();
    });
}

/// A body that gives four bytes, then waits forever, counting its closes.
#[derive(Clone, Default)]
struct Waits {
    given: Arc<AtomicBool>,
    closes: Arc<AtomicUsize>,
}

impl ReadableBody for Waits {
    type Error = std::convert::Infallible;
    fn close(&mut self, _: Option<Self::Error>) {
        self.closes.fetch_add(1, Ordering::SeqCst);
    }
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<body::Read, Self::Error> {
        if self.given.swap(true, Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        buffer.extend(b"uuuu");
        Ok(body::Read::more(4))
    }
}

// A server that answers that it closes the connection while the request's
// source waits stops the source's read, which might otherwise wait for the
// response itself, as a proxy's might.
#[test]
fn a_response_that_closes_the_connection_stops_a_source_that_waits() {
    let (ended, ending) = mpsc::channel::<usize>();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        let mut chunk = [0; 9];
        stream.read_exact(&mut chunk).unwrap();
        assert_eq!(&chunk, b"4\r\nuuuu\r\n");
        stream.get_mut().write_all(CLOSES).unwrap();
        ended.send(chunked_payload(&mut stream)).unwrap();
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let upload = Waits::default();
        let request = Request::new(Method::POST, "/", upload.clone());
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        assert_eq!(upload.closes.load(Ordering::SeqCst), 1);
        let mut received = None;
        until(|| {
            received = ending.try_recv().ok();
            received.is_some()
        })
        .await;
        assert_eq!(received, Some(0));
        assert_eq!(body_of(&mut response).await, b"rrrrr");
        drop(response);
        until(|| client.pool_stats().total() == 0).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

// A write waiting on a server that has stopped reading stops when the
// response, read alongside it, says that the server closes the connection:
// the write succeeds, discarding what it did not send. The server reads again
// only once the client has the response, so the write still waits then: one
// that a reading server let finish whole first, without waiting, would leave
// the head unread meanwhile.
#[test]
fn a_response_that_closes_the_connection_stops_a_write_that_waits() {
    let (ended, ending) = mpsc::channel::<usize>();
    let (proceed, proceeding) = mpsc::channel::<()>();
    let (read, reading) = mpsc::channel::<()>();
    let (address, peer) = peer(move |listener| {
        let mut stream = accept(&listener);
        head(&mut stream);
        // The client's write waits on full socket buffers before the answer.
        proceeding.recv().unwrap();
        stream.get_mut().write_all(CLOSES).unwrap();
        reading.recv().unwrap();
        ended.send(chunked_payload(&mut stream)).unwrap();
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let never = Cancellation::never();
        let request = client.open(Method::POST, "/", &never).await.unwrap();
        let (mut output, response) = request.split();
        let data = vec![b'u'; 64 << 20];
        let mut buffer = BufferList::new();
        buffer.extend(&data);
        let writing = async {
            let result = output.write(&mut buffer, None, &never).await;
            (result, buffer.is_empty())
        };
        let answering = async {
            // The write cannot finish while the server does not read.
            for _ in 0..100 {
                futures_lite::future::yield_now().await;
            }
            proceed.send(()).unwrap();
            let response = response.await;
            read.send(()).unwrap();
            response
        };
        let ((written, discarded), response) = futures_lite::future::zip(writing, answering).await;
        written.unwrap();
        assert!(discarded, "the write discards what it did not send");
        let mut response = response.unwrap();
        let mut received = None;
        until(|| {
            received = ending.try_recv().ok();
            received.is_some()
        })
        .await;
        assert!(received.unwrap() < data.len());
        assert_eq!(body_of(&mut response).await, b"rrrrr");
        drop(response);
        until(|| client.pool_stats().total() == 0).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

// A server that answers at once, keeping the connection, with a head whose
// body it sends only once it has read `BODY_AFTER` of the request, which it
// reads as fast as the client writes it, until the client reports that it
// read the response's body or `LIMIT` is read. It then closes the
// connection, and reports whether the client read the body first.
const BODY_AFTER: usize = 256 << 10;

/// A server's address and thread, what it has read, and its report.
type Answering = (
    std::net::SocketAddr,
    std::thread::JoinHandle<()>,
    Arc<AtomicUsize>,
    mpsc::Receiver<(usize, bool)>,
);

fn answering_lockstep(got: Arc<AtomicBool>) -> Answering {
    let read = Arc::new(AtomicUsize::new(0));
    let counter = read.clone();
    let (ended, ending) = mpsc::channel::<(usize, bool)>();
    let (address, peer) = peer(move |listener| {
        let _release = Release(read.clone());
        let mut stream = accept(&listener);
        head(&mut stream);
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n")
            .unwrap();
        let mut data = vec![0; 1 << 16];
        let mut total = stream.buffer().len();
        stream.consume(total);
        let mut sent = false;
        let first = loop {
            read.store(total, Ordering::SeqCst);
            if got.load(Ordering::SeqCst) {
                break true;
            }
            if total >= LIMIT {
                break false;
            }
            if !sent && total >= BODY_AFTER {
                stream.get_mut().write_all(b"rrrrr").unwrap();
                sent = true;
            }
            match stream.get_mut().read(&mut data).unwrap() {
                0 => break false,
                size => total += size,
            }
        };
        ended.send((total, first)).unwrap();
        let _ = stream.get_mut().shutdown(Shutdown::Both);
    });
    (address, peer, counter, ending)
}

// Once the head arrives, the rest of the upload is the driver's. Against a
// server that reads it as fast as it is written, it spends the scheduler's
// budget in every poll of the driver, and a response body read in the same
// task, after the driver, must still be read.
#[test]
fn a_response_body_read_after_the_driver_is_not_starved_by_an_upload_it_finishes() {
    let got = Arc::new(AtomicBool::new(false));
    let (address, peer, read, ending) = answering_lockstep(got.clone());
    let closes = Arc::new(AtomicUsize::new(0));
    let upload = Lockstep {
        given: 0,
        read,
        closes: closes.clone(),
    };
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let request = Request::new(Method::POST, "/", upload);
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        assert_eq!(body_of(&mut response).await, b"rrrrr");
        got.store(true, Ordering::SeqCst);
        drop(response);
        let mut received = None;
        until(|| {
            received = match ending.try_recv() {
                Err(mpsc::TryRecvError::Disconnected) => panic!("the server failed"),
                result => result.ok(),
            };
            received.is_some()
        })
        .await;
        let (total, first) = received.unwrap();
        assert!(
            first,
            "the body was read only after the server read {total} bytes and closed"
        );
        until(|| client.pool_stats().total() == 0).await;
        client.begin_close();
    });
    peer.join().unwrap();
}

// Two requests' uploads, each the driver's once its head arrives, against a
// server that reads each as fast as it is written: when the first reaches
// `LIMIT`, the server closes both connections and reports what it read of
// the other.
#[test]
fn an_upload_the_driver_finishes_does_not_starve_another() {
    let counters = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
    let (ended, ending) = mpsc::channel::<[usize; 2]>();
    let served = counters.clone();
    let (address, peer) = peer(move |listener| {
        let _release = [Release(served[0].clone()), Release(served[1].clone())];
        let done = Arc::new(AtomicBool::new(false));
        let connections: Vec<_> = (0..2)
            .map(|_| {
                let mut stream = accept(&listener);
                let index = usize::from(head(&mut stream).starts_with("POST /b "));
                let read = served[index].clone();
                let done = done.clone();
                std::thread::spawn(move || {
                    stream
                        .get_mut()
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                        .unwrap();
                    let mut data = vec![0; 1 << 16];
                    let mut total = stream.buffer().len();
                    stream.consume(total);
                    while !done.load(Ordering::SeqCst) && total < LIMIT {
                        read.store(total, Ordering::SeqCst);
                        match stream.get_mut().read(&mut data) {
                            Ok(0) | Err(_) => break,
                            Ok(size) => total += size,
                        }
                    }
                    done.store(true, Ordering::SeqCst);
                    total
                })
            })
            .collect();
        let totals: Vec<usize> = connections.into_iter().map(|c| c.join().unwrap()).collect();
        ended.send([totals[0], totals[1]]).unwrap();
    });
    let uploads = counters.clone().map(|read| Lockstep {
        given: 0,
        read,
        closes: Arc::new(AtomicUsize::new(0)),
    });
    let scheduler = NativeScheduler::new().unwrap();
    run(&scheduler, address, Options::default(), async |client| {
        let never = Cancellation::never();
        let [a, b] = uploads;
        let (a, b) = zip(
            client.call(Request::new(Method::POST, "/a", a), &never),
            client.call(Request::new(Method::POST, "/b", b), &never),
        )
        .await;
        drop((a.unwrap(), b.unwrap()));
        let mut received = None;
        until(|| {
            received = match ending.try_recv() {
                Err(mpsc::TryRecvError::Disconnected) => panic!("the server failed"),
                result => result.ok(),
            };
            received.is_some()
        })
        .await;
        let totals = received.unwrap();
        let least = totals.iter().min().unwrap();
        assert!(*least >= LIMIT / 4, "the server read {totals:?}");
        until(|| client.pool_stats().total() == 0).await;
        client.begin_close();
    });
    peer.join().unwrap();
}
