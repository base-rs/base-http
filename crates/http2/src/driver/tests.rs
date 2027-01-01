// Released under the MIT License.
// Copyright, 2026-2027, by Samuel Williams.

//! A server's driver against a peer made of the sans-I/O client, over
//! in-memory pipes and a clock the test advances.

use super::*;
use crate::frame::{self, FrameType};
use base_http::{
    Authority, Fields, Method, Path, RequestMetadata, Response, Scheme, Status,
    body::{Available, BufferedBody, End, Read, ReadableBody},
};
use futures_lite::future::{block_on, zip};
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

// One direction of an in-memory transport.
#[derive(Clone, Default)]
struct Pipe(Arc<Mutex<PipeState>>);

#[derive(Default)]
struct PipeState {
    bytes: Vec<u8>,
    closed: bool,
    waker: Option<Waker>,
}

impl Pipe {
    fn push(&self, bytes: &[u8]) {
        let mut state = lock(&self.0);
        state.bytes.extend_from_slice(bytes);
        if let Some(waker) = state.waker.take() {
            waker.wake();
        }
    }

    fn close(&self) {
        let mut state = lock(&self.0);
        state.closed = true;
        if let Some(waker) = state.waker.take() {
            waker.wake();
        }
    }

    // Take what was written, registering to be woken by more.
    fn take(&self, context: &mut Context<'_>) -> Vec<u8> {
        let mut state = lock(&self.0);
        state.waker = Some(context.waker().clone());
        std::mem::take(&mut state.bytes)
    }
}

impl ReadableStream for Pipe {
    fn read_into(
        &mut self,
        buffer: &mut [u8],
        _: &Cancellation,
    ) -> impl Future<Output = base_scheduler::OperationResult<usize>> + Send {
        poll_fn(move |context| {
            let mut state = lock(&self.0);
            if !state.bytes.is_empty() {
                let size = buffer.len().min(state.bytes.len());
                buffer[..size].copy_from_slice(&state.bytes[..size]);
                state.bytes.drain(..size);
                Poll::Ready(Ok(size))
            } else if state.closed {
                Poll::Ready(Ok(0))
            } else {
                state.waker = Some(context.waker().clone());
                Poll::Pending
            }
        })
    }

    fn try_read_into(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Err(io::ErrorKind::WouldBlock.into())
    }

    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl WritableStream for Pipe {
    async fn write(
        &mut self,
        buffer: &[u8],
        _: &Cancellation,
    ) -> base_scheduler::OperationResult<usize> {
        self.push(buffer);
        Ok(buffer.len())
    }

    async fn flush(&mut self, _: &Cancellation) -> base_scheduler::OperationResult<()> {
        Ok(())
    }

    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// A clock that moves only when the test advances it, and that counts its
// timers, or refuses them, as a full queue does.
struct TestClock {
    now: Mutex<Instant>,
    wakers: Mutex<Vec<Waker>>,
    refusing: AtomicBool,
    refusal_count: AtomicUsize,
    // The timers made and not yet dropped, each holding its place.
    timer_count: Arc<AtomicUsize>,
}

// A timer's place in its clock's queue, held until the timer is dropped.
struct Place(Arc<AtomicUsize>);

impl Drop for Place {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl TestClock {
    fn new() -> Self {
        Self {
            now: Mutex::new(Instant::now()),
            wakers: Mutex::default(),
            refusing: AtomicBool::new(false),
            refusal_count: AtomicUsize::new(0),
            timer_count: Arc::default(),
        }
    }

    // Refuse every timer from now on.
    fn refuse(&self) {
        self.refusing.store(true, Ordering::Relaxed);
    }

    fn timer_count(&self) -> usize {
        self.timer_count.load(Ordering::Relaxed)
    }

    fn advance(&self, duration: Duration) {
        *lock(&self.now) += duration;
        lock(&self.wakers).drain(..).for_each(Waker::wake);
    }
}

impl Clock for TestClock {
    fn now(&self) -> Instant {
        *lock(&self.now)
    }

    fn sleep_until(
        &self,
        deadline: Instant,
        _: &Cancellation,
    ) -> impl Future<Output = base_scheduler::OperationResult<()>> + Send {
        let place = if self.refusing.load(Ordering::Relaxed) {
            let refused = self.refusal_count.fetch_add(1, Ordering::Relaxed) + 1;
            assert!(refused < 100, "a refused timer is armed again and again");
            None
        } else {
            self.timer_count.fetch_add(1, Ordering::Relaxed);
            Some(Place(self.timer_count.clone()))
        };
        poll_fn(move |context| {
            if place.is_none() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "worker timer queue is full",
                )
                .into()));
            }
            if self.now() >= deadline {
                Poll::Ready(Ok(()))
            } else {
                lock(&self.wakers).push(context.waker().clone());
                Poll::Pending
            }
        })
    }
}

// The client side: the sans-I/O connection, reading what the server wrote.
struct Peer {
    connection: Connection,
    input: StreamBuffer,
    to_server: Pipe,
    to_peer: Pipe,
    events: Vec<Event>,
    // Whether received data is read, returning its credit, at once.
    reading: bool,
    received: HashMap<StreamId, Vec<u8>>,
}

impl Peer {
    fn new(options: Options) -> Self {
        Self {
            connection: Connection::new(Role::Client, options, Instant::now()),
            input: StreamBuffer::new(),
            to_server: Pipe::default(),
            to_peer: Pipe::default(),
            events: Vec::new(),
            reading: true,
            received: HashMap::new(),
        }
    }

    fn flush(&mut self) {
        let output = self.connection.output();
        let bytes: Vec<u8> = output.segments().flatten().copied().collect();
        output.clear();
        if !bytes.is_empty() {
            self.to_server.push(&bytes);
        }
    }

    fn poll(&mut self, context: &mut Context<'_>) {
        self.flush();
        let bytes = self.to_peer.take(context);
        if bytes.is_empty() {
            return;
        }
        self.input.extend(&bytes);
        self.connection
            .receive(&mut self.input, Instant::now())
            .unwrap();
        while let Some(event) = self.connection.poll_event() {
            if let Event::Data { stream, data, .. } = &event {
                self.received.entry(*stream).or_default().extend(&data[..]);
                if self.reading {
                    self.connection.release(*stream, data.len());
                }
            }
            self.events.push(event);
        }
        self.flush();
    }

    // Exchange frames until `done`.
    async fn until(&mut self, mut done: impl FnMut(&mut Self) -> bool) {
        poll_fn(|context| {
            self.poll(context);
            if done(self) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }

    fn open(&mut self, path: &str, content_length: Option<u64>, end_stream: bool) -> StreamId {
        let mut head = RequestMetadata::new(if end_stream {
            Method::GET
        } else {
            Method::POST
        });
        head.scheme = Some(Scheme::HTTPS);
        head.authority = Some(Authority::from("example.com"));
        head.path = Some(Path::from(path));
        let id = self
            .connection
            .open(&head, content_length, end_stream)
            .unwrap();
        self.flush();
        id
    }

    fn send(&mut self, id: StreamId, bytes: &[u8], end_stream: bool) {
        let mut rest = bytes;
        loop {
            let sent = self
                .connection
                .send_data_exact(id, rest.len(), end_stream, |list, size| {
                    list.extend(&rest[..size]);
                    true
                })
                .unwrap();
            rest = &rest[sent..];
            if rest.is_empty() {
                break;
            }
            assert_ne!(sent, 0, "out of credit");
        }
        self.flush();
    }

    fn ended(&self, id: StreamId) -> bool {
        self.events.iter().any(|event| match event {
            Event::Data {
                stream,
                end_stream: true,
                ..
            }
            | Event::Response {
                stream,
                end_stream: true,
                ..
            }
            | Event::Trailers { stream, .. }
            | Event::Reset { stream, .. } => *stream == id,
            _ => false,
        })
    }

    fn status(&self, id: StreamId) -> Option<Status> {
        self.events.iter().find_map(|event| match event {
            Event::Response { stream, head, .. } if *stream == id => Some(head.status),
            _ => None,
        })
    }

    fn reset(&self, id: StreamId) -> Option<ErrorCode> {
        self.events.iter().find_map(|event| match event {
            Event::Reset { stream, code, .. } if *stream == id => Some(*code),
            _ => None,
        })
    }
}

struct Served {
    read: Option<Result<(), Error>>,
    write: Result<(), Error>,
}

// Serve the peer's connection, running `handle` for each request, until the
// connection ends and every exchange has.
async fn serve<F: Future<Output = ()>>(
    driver: &Driver,
    peer: (Pipe, Pipe),
    clock: &TestClock,
    handle: impl Fn(Incoming) -> F,
) -> Served {
    let (mut reader, mut writer) = peer;
    let mut input = StreamBuffer::new();
    let never = Cancellation::never();
    let mut reading = pin!(driver.read(&mut reader, &mut input, clock, &never));
    let mut writing = pin!(driver.write(&mut writer, &never));
    let mut exchanges = FuturesUnordered::new();
    let mut read = None;
    let mut write = None;
    poll_fn(|context| {
        loop {
            if read.is_none()
                && let Poll::Ready(result) = reading.as_mut().poll(context)
            {
                read = Some(result);
            }
            while let Poll::Ready(Some(incoming)) = driver.poll_accept(context) {
                exchanges.push(handle(incoming));
            }
            while let Poll::Ready(Some(())) = exchanges.poll_next_unpin(context) {}
            if write.is_none()
                && let Poll::Ready(result) = writing.as_mut().poll(context)
            {
                write = Some(result);
                // Exchanges see the end.
                continue;
            }
            break;
        }
        if write.is_some() && exchanges.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    Served {
        read,
        write: write.unwrap(),
    }
}

fn server(options: Options, clock: &TestClock) -> Driver {
    Driver::new(Role::Server, options, clock.now(), &Cancellation::never())
}

fn pipes(peer: &Peer) -> (Pipe, Pipe) {
    (peer.to_server.clone(), peer.to_peer.clone())
}

// A handler answering with `body`, then ending the exchange.
async fn respond<B: ReadableBody>(driver: &Driver, incoming: Incoming, body: B) {
    let id = incoming.stream;
    let response = Response::new(Status::OK, body);
    let _ = driver
        .send_response(id, response, &incoming.cancellation)
        .await;
    driver.finish(id);
}

#[test]
fn a_request_is_answered_with_a_body_and_trailers() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move {
            assert_eq!(
                incoming.request.metadata.path.as_ref().unwrap().as_str(),
                "/"
            );
            assert_eq!(incoming.request.body.length(), Some(0));
            assert!(incoming.request.body.is_empty());
            // A server's stream has no answer to wait for.
            let answer =
                poll_fn(|context| Poll::Ready(driver.poll_answer(incoming.stream, context)));
            assert!(matches!(answer.await, Poll::Ready(Err(Error::Closed))));
            let trailers = Fields::try_from_pairs([("x-checksum", "1")]).unwrap();
            let body = Trailing {
                data: Some(b"hello".to_vec()),
                trailers: Some(trailers),
            };
            respond(&driver, incoming, body).await;
        }
    });
    let scenario = async {
        let id = peer.open("/", None, true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.status(id), Some(Status::OK));
        assert_eq!(peer.received[&id], b"hello");
        assert!(peer.events.iter().any(|event| matches!(
            event,
            Event::Trailers { fields, .. } if fields.contains("x-checksum")
        )));
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

#[test]
fn a_body_that_lends_its_buffer_is_sent_whole() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move { respond(&driver, incoming, Lending(2)).await }
    });
    let scenario = async {
        let id = peer.open("/", None, true);
        peer.until(|peer| peer.ended(id)).await;
        let mut expected = Vec::new();
        for _ in 0..2 {
            expected.extend([b's'; SHARED_SIZE]);
            expected.extend(b"owned ");
        }
        assert_eq!(peer.received[&id], expected);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

// A body that gives a shared segment, then writes through the list's own
// storage, as a read lending its room does, `0` times. The segment is larger
// than a list copies when given, so it stays shared, and writing through the
// own storage after it moves any own data before it.
struct Lending(usize);

const SHARED_SIZE: usize = 4096;

impl ReadableBody for Lending {
    type Error = BodyError;

    fn close(&mut self, _: Option<Self::Error>) {}

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        _: &Cancellation,
    ) -> Result<Read, Self::Error> {
        Ok(self.try_read(buffer, limit)?.unwrap())
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Self::Error> {
        if self.0 == 0 {
            return Ok(Some(Read::last(0, None)));
        }
        if limit < SHARED_SIZE + 6 {
            return Ok(None);
        }
        self.0 -= 1;
        buffer.give(SharedBuffer::from(vec![b's'; SHARED_SIZE]));
        buffer.own_mut().extend(b"owned ");
        Ok(Some(Read::more(SHARED_SIZE + 6)))
    }
}

// How a `Promising` body keeps the promise its `available` makes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Keeping {
    Kept,
    Short,
    Failing,
    // It promises its end with its last data, then ends with trailers.
    Trailed,
    // It promises its end with its last data, then does not end.
    Unended,
}

// A body that promises its data, then ends with trailers it did not
// promise, keeping the promise as `keeping` says.
struct Promising {
    data: Vec<u8>,
    trailers: Option<Fields>,
    keeping: Keeping,
}

impl ReadableBody for Promising {
    type Error = BodyError;

    fn close(&mut self, _: Option<Self::Error>) {}

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        _: &Cancellation,
    ) -> Result<Read, Self::Error> {
        Ok(self.try_read(buffer, limit)?.unwrap())
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Self::Error> {
        if self.data.is_empty() {
            return Ok(Some(Read::last(0, self.trailers.take())));
        }
        if limit == 0 {
            return Ok(Some(Read::more(0)));
        }
        let size = limit.min(self.data.len());
        let size = match self.keeping {
            Keeping::Kept | Keeping::Trailed | Keeping::Unended => size,
            Keeping::Short => size - 1,
            Keeping::Failing => return Err(BodyError::Abandoned),
        };
        buffer.extend(&self.data[..size]);
        self.data.drain(..size);
        if self.data.is_empty() && self.keeping != Keeping::Unended {
            return Ok(Some(Read::last(size, self.trailers.take())));
        }
        Ok(Some(Read::more(size)))
    }

    fn available(&self) -> Available {
        match (self.data.len(), self.keeping) {
            (0, _) => Available::UNKNOWN,
            (size, Keeping::Trailed | Keeping::Unended) => Available::last(size),
            (size, _) => Available::more(size),
        }
    }
}

#[test]
fn a_promising_body_is_read_in_place_and_its_trailers_follow() {
    for keeping in [
        Keeping::Kept,
        Keeping::Short,
        Keeping::Failing,
        Keeping::Trailed,
        Keeping::Unended,
    ] {
        let clock = TestClock::new();
        let driver = server(Options::default(), &clock);
        let mut peer = Peer::new(Options::default());
        let pipes = pipes(&peer);
        let served = serve(&driver, pipes, &clock, |incoming| {
            let driver = driver.clone();
            async move {
                let id = incoming.stream;
                let body = Promising {
                    // Larger than a frame, so that it takes two.
                    data: vec![b'p'; 20_000],
                    trailers: Some(Fields::try_from_pairs([("x-checksum", "1")]).unwrap()),
                    keeping,
                };
                let response = Response::new(Status::OK, body);
                let result = driver
                    .send_response(id, response, &incoming.cancellation)
                    .await;
                match keeping {
                    Keeping::Kept => assert!(result.is_ok(), "{result:?}"),
                    Keeping::Short | Keeping::Trailed | Keeping::Unended => assert!(
                        matches!(result, Err(Error::Send(SendError::Promise))),
                        "{result:?}"
                    ),
                    Keeping::Failing => {
                        assert!(matches!(result, Err(Error::Body(_))), "{result:?}")
                    }
                }
                driver.finish(id);
            }
        });
        let scenario = async {
            let id = peer.open("/", None, true);
            peer.until(|peer| peer.ended(id)).await;
            match keeping {
                Keeping::Kept => {
                    assert_eq!(peer.received[&id], vec![b'p'; 20_000]);
                    assert!(peer.events.iter().any(|event| matches!(
                        event,
                        Event::Trailers { fields, .. } if fields.contains("x-checksum")
                    )));
                }
                // The first frame did not end the stream, and the second,
                // which was to, is removed.
                Keeping::Trailed | Keeping::Unended => {
                    assert_eq!(peer.received[&id].len(), 16_384, "{keeping:?}");
                    assert_eq!(peer.reset(id), Some(ErrorCode::INTERNAL_ERROR));
                }
                _ => {
                    assert!(!peer.received.contains_key(&id), "{keeping:?}");
                    assert_eq!(peer.reset(id), Some(ErrorCode::INTERNAL_ERROR));
                }
            }
            peer.to_server.close();
        };
        let (served, ()) = block_on(zip(served, scenario));
        assert!(served.write.is_ok());
        assert!(driver.error().is_none(), "{keeping:?}");
    }
}

// A body that promises its data without its end, then promises its end,
// with nothing more.
struct Ending {
    data: Vec<u8>,
}

impl ReadableBody for Ending {
    type Error = BodyError;

    fn close(&mut self, _: Option<Self::Error>) {}

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        _: &Cancellation,
    ) -> Result<Read, Self::Error> {
        Ok(self.try_read(buffer, limit)?.unwrap())
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Self::Error> {
        if self.data.is_empty() {
            return Ok(Some(Read::last(0, None)));
        }
        let size = limit.min(self.data.len());
        buffer.extend(&self.data[..size]);
        self.data.drain(..size);
        Ok(Some(Read::more(size)))
    }

    fn available(&self) -> Available {
        match self.data.len() {
            0 => Available::last(0),
            size => Available::more(size),
        }
    }
}

#[test]
fn a_body_with_only_its_end_left_ends_without_credit() {
    // The peer grants the body's data exactly, and never returns credit.
    let options = Options {
        stream_window_size: 10,
        ..Options::default()
    };
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(options);
    peer.reading = false;
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move {
            let body = Ending {
                data: vec![b'e'; 10],
            };
            let response = Response::new(Status::OK, body);
            let result = driver
                .send_response(incoming.stream, response, &incoming.cancellation)
                .await;
            assert!(result.is_ok(), "{result:?}");
            driver.finish(incoming.stream);
        }
    });
    let scenario = async {
        let id = peer.open("/", None, true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], vec![b'e'; 10]);
        assert_eq!(peer.reset(id), None);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
}

#[test]
fn a_promising_body_past_its_declared_size_resets_the_stream() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move {
            let body = Ending {
                data: vec![b'd'; 20],
            };
            let mut response = Response::new(Status::OK, body);
            response.metadata.content_length = Some(10);
            let result = driver
                .send_response(incoming.stream, response, &incoming.cancellation)
                .await;
            assert!(
                matches!(result, Err(Error::Send(SendError::DeclaredSize))),
                "{result:?}"
            );
            driver.finish(incoming.stream);
        }
    });
    let scenario = async {
        let id = peer.open("/", None, true);
        peer.until(|peer| peer.ended(id)).await;
        // The declared size was sent, and nothing past it.
        assert_eq!(peer.received[&id], vec![b'd'; 10]);
        assert_eq!(peer.reset(id), Some(ErrorCode::INTERNAL_ERROR));
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
}

// A body with data available, then trailers.
struct Trailing {
    data: Option<Vec<u8>>,
    trailers: Option<Fields>,
}

impl ReadableBody for Trailing {
    type Error = BodyError;

    fn close(&mut self, _: Option<Self::Error>) {}

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        _: &Cancellation,
    ) -> Result<Read, Self::Error> {
        Ok(self.try_read(buffer, limit)?.unwrap())
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Self::Error> {
        if let Some(data) = &self.data {
            if data.len() > limit {
                return Ok(None);
            }
            buffer.extend(data);
            let size = data.len();
            self.data = None;
            return Ok(Some(Read::more(size)));
        }
        Ok(Some(Read::last(0, self.trailers.take())))
    }
}

#[test]
fn an_echo_streams_the_request_body_back_with_its_credit() {
    // Small windows, so the echo needs credit returned many times.
    let options = Options {
        stream_window_size: 65_535,
        connection_window_size: 65_535,
        ..Options::default()
    };
    let clock = TestClock::new();
    let driver = server(options.clone(), &clock);
    let mut peer = Peer::new(options);
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move {
            let Incoming {
                stream,
                request,
                cancellation,
            } = incoming;
            let response = Response::new(Status::OK, request.body);
            driver
                .send_response(stream, response, &cancellation)
                .await
                .unwrap();
            driver.finish(stream);
        }
    });
    let body: Vec<u8> = (0..300_000u32).map(|i| i as u8).collect();
    let scenario = async {
        let id = peer.open("/echo", Some(body.len() as u64), false);
        let mut sent = 0;
        peer.until(|peer| {
            // Send as credit allows.
            while sent < body.len() {
                let capacity = peer.connection.send_capacity(id);
                if capacity == 0 {
                    break;
                }
                let end = (sent + capacity.min(16_384)).min(body.len());
                peer.send(id, &body[sent..end], end == body.len());
                sent = end;
            }
            peer.ended(id)
        })
        .await;
        assert_eq!(peer.received[&id], body);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
}

// A handler echoing its request's body.
async fn echo(driver: &Driver, incoming: Incoming) {
    let Incoming {
        stream,
        request,
        cancellation,
    } = incoming;
    let response = Response::new(Status::OK, request.body);
    driver
        .send_response(stream, response, &cancellation)
        .await
        .unwrap();
    driver.finish(stream);
}

// The largest storage the input holds while frames fit a slot: before its
// first slot, the heap block of its first read, grown in place to hold two.
const HEAP_STORAGE_SIZE: usize = 2 * frame::INITIAL_FRAME_SIZE_LIMIT as usize;

// Let the server run, meeting what its clock now says, and read and process
// what the peer has sent so far: the pipe empties only within the server's
// read, which processes what it read before it waits again.
async fn delivered(peer: &Peer) {
    loop {
        futures_lite::future::yield_now().await;
        if lock(&peer.to_server.0).bytes.is_empty() {
            break;
        }
    }
}

#[test]
fn the_input_keeps_its_pool_while_reads_come_and_returns_a_partial_frame_to_the_heap() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move { echo(&driver, incoming).await }
    });
    let body: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
    let scenario = async {
        let id = peer.open("/echo", Some(body.len() as u64), false);
        // A bulk read gives the input its pool, to be released 250 ms on.
        peer.send(id, &body[..40_000], false);
        peer.until(|peer| {
            peer.received
                .get(&id)
                .is_some_and(|data| data.len() == 40_000)
        })
        .await;
        let probe = |pool_count, deferral_count, release_count| Probe {
            pool_count,
            deferral_count,
            release_count,
            ..driver.probe()
        };
        assert_eq!(driver.probe(), probe(1, 0, 0));
        // Every read of the bulk fitted a slot, frames and reads alike, or
        // the heap block before it, grown in place to two reads.
        assert!(driver.probe().largest_storage_size <= HEAP_STORAGE_SIZE);
        assert_eq!(driver.probe().largest_pooled_storage_size, INPUT_SLOT_SIZE);
        // Most of a frame comes 100 ms on, in a bulk read, so that at 250 ms
        // the release is put off until 250 ms after it.
        clock.advance(Duration::from_millis(100));
        let size = peer
            .connection
            .send_data_exact(id, 12_000, false, |list, size| {
                list.extend(&body[40_000..40_000 + size]);
                true
            })
            .unwrap();
        let output = peer.connection.output();
        let frame: Vec<u8> = output.segments().flatten().copied().collect();
        output.clear();
        peer.to_server.push(&frame[..9_000]);
        delivered(&peer).await;
        clock.advance(Duration::from_millis(200));
        delivered(&peer).await;
        assert_eq!(driver.probe(), probe(1, 1, 0));
        // Then the input, idle, moves the partial frame to the heap.
        clock.advance(Duration::from_millis(100));
        delivered(&peer).await;
        assert_eq!(driver.probe(), probe(1, 1, 1));
        // Its storage is the heap's, holding the partial frame.
        let released = driver.probe().released_storage_size;
        assert!((9_000..INPUT_SLOT_SIZE).contains(&released), "{released}");
        // The rest of the frame completes it, and the bulk after it gives
        // the input a pool again.
        peer.to_server.push(&frame[9_000..]);
        peer.send(id, &body[40_000 + size..], true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.status(id), Some(Status::OK));
        assert_eq!(peer.received[&id], body);
        assert_eq!(driver.probe(), probe(2, 1, 1));
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

// A handler that has not read its body yet, while the peer sends a bulk
// read in each idle period: the input returns to the heap each time, but the
// pool, its slots held by the payloads waiting, is kept and used again, so
// the connection builds one slab rather than one for each period; it is
// dropped once the handler has read them all, the reader looking less often
// while they wait.
#[test]
fn a_pool_whose_slots_are_held_is_used_again_rather_than_built_beside() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let (release, stalled) = futures_channel::oneshot::channel::<()>();
    let stalled = Mutex::new(Some(stalled));
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        let stalled = lock(&stalled).take().unwrap();
        async move {
            let _ = stalled.await;
            echo(&driver, incoming).await;
        }
    });
    let body: Vec<u8> = (0..17 * 32_768u32).map(|i| (i % 241) as u8).collect();
    let scenario = async {
        let id = peer.open("/echo", Some(body.len() as u64), false);
        peer.until(|peer| peer.connection.send_capacity(id) >= body.len())
            .await;
        for (period, part) in body.chunks(32_768).take(16).enumerate() {
            peer.send(id, part, false);
            delivered(&peer).await;
            clock.advance(Duration::from_millis(300));
            delivered(&peer).await;
            let probe = driver.probe();
            assert_eq!(probe.pool_count, 1, "{probe:?}");
            assert_eq!(probe.release_count, period + 1, "{probe:?}");
            assert_eq!(probe.drop_count, 0, "{probe:?}");
        }
        assert!(driver.probe().hold_count >= 16);
        // With no bulk read, the first look comes 250 ms after the last
        // period's, and each look that finds the slots held doubles the wait
        // for the next: in 100 ms steps, the looks come at steps 3, 8, 18
        // and 38.
        let mut looks = Vec::new();
        for step in 1..=40 {
            let before = driver.probe().hold_count;
            clock.advance(Duration::from_millis(100));
            delivered(&peer).await;
            if driver.probe().hold_count > before {
                looks.push(step);
            }
        }
        assert_eq!(looks, [3, 8, 18, 38]);
        // A bulk read then uses the pool again, and the input returns to the
        // heap 250 ms after it, not at the look 3.8 s away.
        peer.send(id, &body[16 * 32_768..], true);
        delivered(&peer).await;
        clock.advance(Duration::from_millis(300));
        delivered(&peer).await;
        let probe = driver.probe();
        assert_eq!(
            (probe.pool_count, probe.release_count),
            (1, 17),
            "{probe:?}"
        );
        // Once the handler has read every payload, the next look, 250 ms
        // after that return, drops the pool.
        release.send(()).unwrap();
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], body);
        clock.advance(Duration::from_millis(200));
        delivered(&peer).await;
        assert_eq!(driver.probe().drop_count, 0);
        clock.advance(Duration::from_millis(100));
        delivered(&peer).await;
        let probe = driver.probe();
        assert_eq!((probe.pool_count, probe.drop_count), (1, 1), "{probe:?}");
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

// A handler that has not read its body yet, while the peer sends, in each
// idle period, a bulk read and then a frame larger than a slot, read into a
// slot of the second pool: the input returns to the heap each time, and the
// second pool is kept while the handler holds a slot of it and used again, so
// the connection builds one; the first, whose slots the handler holds none of,
// is dropped at each look and built again by the next bulk read. The second
// is dropped once the handler has read every payload.
#[test]
fn a_second_pool_whose_slots_are_held_is_used_again_rather_than_built_beside() {
    let options = Options {
        frame_size_limit: 1 << 16,
        ..Options::default()
    };
    let clock = TestClock::new();
    let driver = server(options.clone(), &clock);
    let mut peer = Peer::new(options);
    let (release, stalled) = futures_channel::oneshot::channel::<()>();
    let stalled = Mutex::new(Some(stalled));
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        // Only the first request stalls.
        let stalled = lock(&stalled).take();
        async move {
            if let Some(stalled) = stalled {
                let _ = stalled.await;
            }
            echo(&driver, incoming).await;
        }
    });
    let part_size = 16_384 + 65_536;
    let body: Vec<u8> = (0..4 * part_size as u32).map(|i| (i % 233) as u8).collect();
    let scenario = async {
        // The server's settings allow the peer frames of 64 KiB.
        peer.until(|peer| {
            peer.events
                .iter()
                .any(|event| matches!(event, Event::Settings))
        })
        .await;
        let id = peer.open("/echo", Some(body.len() as u64), false);
        peer.until(|peer| peer.connection.send_capacity(id) >= body.len())
            .await;
        for (period, part) in body.chunks(part_size).enumerate() {
            let (bulk, large) = part.split_at(16_384);
            peer.send(id, bulk, false);
            delivered(&peer).await;
            peer.send(id, large, period == 3);
            delivered(&peer).await;
            let probe = driver.probe();
            assert_eq!(
                probe.largest_pooled_storage_size, LARGE_SLOT_SIZE,
                "{probe:?}"
            );
            clock.advance(Duration::from_millis(300));
            delivered(&peer).await;
            let probe = driver.probe();
            assert_eq!(
                (probe.pool_count, probe.large_pool_count),
                (period + 1, 1),
                "{probe:?}"
            );
            assert_eq!(probe.release_count, period + 1, "{probe:?}");
            assert_eq!(
                (probe.drop_count, probe.large_drop_count),
                (period + 1, 0),
                "{probe:?}"
            );
        }
        assert!(driver.probe().hold_count >= 4);
        // Once the handler has read every payload, a look drops the second
        // pool.
        release.send(()).unwrap();
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], body);
        while driver.probe().large_drop_count == 0 {
            clock.advance(Duration::from_millis(100));
            delivered(&peer).await;
        }
        // The next large frame builds another of each.
        let part = &body[..part_size];
        let id = peer.open("/echo", Some(part.len() as u64), false);
        let (bulk, large) = part.split_at(16_384);
        peer.send(id, bulk, false);
        delivered(&peer).await;
        peer.send(id, large, true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], part);
        let probe = driver.probe();
        assert_eq!(
            (probe.pool_count, probe.large_pool_count),
            (5, 2),
            "{probe:?}"
        );
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

// A handler that keeps a payload read into the second pool, after a bulk
// read into the heap's storage took the first: at the next look, the first
// pool, whose slots the handler holds none of, is dropped, and only the
// second is kept, until the handler has read the payload.
#[test]
fn a_payload_kept_in_the_second_pool_lets_the_first_go_at_the_next_look() {
    let options = Options {
        frame_size_limit: 1 << 16,
        ..Options::default()
    };
    let clock = TestClock::new();
    let driver = server(options.clone(), &clock);
    let mut peer = Peer::new(options);
    let (release, stalled) = futures_channel::oneshot::channel::<()>();
    let stalled = Mutex::new(Some(stalled));
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        let stalled = lock(&stalled).take();
        async move {
            if let Some(stalled) = stalled {
                let _ = stalled.await;
            }
            echo(&driver, incoming).await;
        }
    });
    let body: Vec<u8> = (0..16_384 + 65_536u32).map(|i| (i % 227) as u8).collect();
    let scenario = async {
        // The server's settings allow the peer frames of 64 KiB.
        peer.until(|peer| {
            peer.events
                .iter()
                .any(|event| matches!(event, Event::Settings))
        })
        .await;
        let id = peer.open("/echo", Some(body.len() as u64), false);
        peer.until(|peer| peer.connection.send_capacity(id) >= body.len())
            .await;
        peer.send(id, &body[..16_384], false);
        delivered(&peer).await;
        peer.send(id, &body[16_384..], true);
        delivered(&peer).await;
        clock.advance(Duration::from_millis(300));
        delivered(&peer).await;
        let probe = driver.probe();
        assert_eq!(
            (
                probe.pool_count,
                probe.large_pool_count,
                probe.release_count
            ),
            (1, 1, 1),
            "{probe:?}"
        );
        assert_eq!(
            (probe.drop_count, probe.large_drop_count, probe.hold_count),
            (1, 0, 1),
            "{probe:?}"
        );
        release.send(()).unwrap();
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], body);
        while driver.probe().large_drop_count == 0 {
            clock.advance(Duration::from_millis(100));
            delivered(&peer).await;
        }
        assert_eq!(driver.probe().drop_count, 1);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

// A handler that keeps two payloads, the second read into the first pool,
// while another echoes a frame read into the second: at the next look, the
// second pool, whose slots no handler holds, is dropped, and only the first
// is kept, so that the next large frame builds another second pool.
#[test]
fn a_payload_kept_in_the_first_pool_lets_the_second_go_at_the_next_look() {
    let options = Options {
        frame_size_limit: 1 << 16,
        ..Options::default()
    };
    let clock = TestClock::new();
    let driver = server(options.clone(), &clock);
    let mut peer = Peer::new(options);
    let (release, stalled) = futures_channel::oneshot::channel::<()>();
    let stalled = Mutex::new(Some(stalled));
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        // Only the first request stalls.
        let stalled = lock(&stalled).take();
        async move {
            if let Some(stalled) = stalled {
                let _ = stalled.await;
            }
            echo(&driver, incoming).await;
        }
    });
    let kept: Vec<u8> = (0..2 * 16_384u32).map(|i| (i % 223) as u8).collect();
    let large: Vec<u8> = (0..65_536u32).map(|i| (i % 211) as u8).collect();
    let next: Vec<u8> = (0..16_384 + 65_536u32).map(|i| (i % 199) as u8).collect();
    let scenario = async {
        // The server's settings allow the peer frames of 64 KiB.
        peer.until(|peer| {
            peer.events
                .iter()
                .any(|event| matches!(event, Event::Settings))
        })
        .await;
        let stalled_id = peer.open("/echo", Some(kept.len() as u64), false);
        delivered(&peer).await;
        // The first bulk read is read into the heap's storage and takes the
        // first pool; the second is read into it, and kept unread.
        peer.send(stalled_id, &kept[..16_384], false);
        delivered(&peer).await;
        peer.send(stalled_id, &kept[16_384..], true);
        delivered(&peer).await;
        let id = peer.open("/echo", Some(large.len() as u64), false);
        peer.until(|peer| peer.connection.send_capacity(id) >= large.len())
            .await;
        peer.send(id, &large, true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], large);
        clock.advance(Duration::from_millis(300));
        delivered(&peer).await;
        let probe = driver.probe();
        assert_eq!(
            (
                probe.pool_count,
                probe.large_pool_count,
                probe.release_count
            ),
            (1, 1, 1),
            "{probe:?}"
        );
        assert_eq!(
            (probe.drop_count, probe.large_drop_count, probe.hold_count),
            (0, 1, 1),
            "{probe:?}"
        );
        let id = peer.open("/echo", Some(next.len() as u64), false);
        peer.until(|peer| peer.connection.send_capacity(id) >= next.len())
            .await;
        peer.send(id, &next[..16_384], false);
        delivered(&peer).await;
        peer.send(id, &next[16_384..], true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], next);
        let probe = driver.probe();
        assert_eq!(
            (probe.pool_count, probe.large_pool_count),
            (1, 2),
            "{probe:?}"
        );
        release.send(()).unwrap();
        peer.until(|peer| peer.ended(stalled_id)).await;
        assert_eq!(peer.received[&stalled_id], kept);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

// The input, returned to the heap partway through a large frame at the look
// that drops both pools, reads the rest on the heap, and only the next bulk
// read builds a pool again, counted.
#[test]
fn a_large_frame_returned_to_the_heap_partway_builds_no_pool_unseen() {
    let options = Options {
        frame_size_limit: 1 << 16,
        ..Options::default()
    };
    let clock = TestClock::new();
    let driver = server(options.clone(), &clock);
    let mut peer = Peer::new(options);
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move { echo(&driver, incoming).await }
    });
    let body: Vec<u8> = (0..16_384 + 65_536 + 16_384u32)
        .map(|i| (i % 229) as u8)
        .collect();
    let scenario = async {
        // The server's settings allow the peer frames of 64 KiB.
        peer.until(|peer| {
            peer.events
                .iter()
                .any(|event| matches!(event, Event::Settings))
        })
        .await;
        let id = peer.open("/echo", Some(body.len() as u64), false);
        peer.until(|peer| peer.connection.send_capacity(id) >= body.len())
            .await;
        peer.send(id, &body[..16_384], false);
        delivered(&peer).await;
        let size = peer
            .connection
            .send_data_exact(id, 65_536, false, |list, size| {
                list.extend(&body[16_384..16_384 + size]);
                true
            })
            .unwrap();
        assert_eq!(size, 65_536);
        let output = peer.connection.output();
        let frame: Vec<u8> = output.segments().flatten().copied().collect();
        output.clear();
        peer.to_server.push(&frame[..30_000]);
        delivered(&peer).await;
        clock.advance(Duration::from_millis(300));
        delivered(&peer).await;
        let probe = driver.probe();
        assert_eq!(
            (
                probe.pool_count,
                probe.large_pool_count,
                probe.release_count
            ),
            (1, 1, 1),
            "{probe:?}"
        );
        assert_eq!(
            (probe.drop_count, probe.large_drop_count),
            (1, 1),
            "{probe:?}"
        );
        peer.to_server.push(&frame[30_000..]);
        peer.send(id, &body[16_384 + 65_536..], true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], body);
        assert_eq!(driver.probe().pool_count, 2);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

// A handler that keeps every payload it reads: once it keeps them in all of
// the second pool's slots but one, the frames go to heap blocks, as before
// the pool, rather than the pool's last free slot, whose payloads would be
// copied when taken.
#[test]
fn large_frames_kept_by_the_application_are_never_read_into_the_last_free_slot() {
    let options = Options {
        frame_size_limit: 1 << 16,
        ..Options::default()
    };
    let clock = TestClock::new();
    let driver = server(options.clone(), &clock);
    let mut peer = Peer::new(options);
    let kept = Mutex::new(Vec::new());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        let kept = &kept;
        async move {
            let mut body = incoming.request.body;
            let mut buffer = BufferList::new();
            loop {
                let read = body
                    .read(&mut buffer, usize::MAX, &incoming.cancellation)
                    .await
                    .unwrap();
                if read.end.is_some() {
                    break;
                }
            }
            lock(kept).extend(buffer.segments().flatten().copied());
            let response = Response::new(Status::OK, base_http::body::EmptyBody);
            driver
                .send_response(incoming.stream, response, &incoming.cancellation)
                .await
                .unwrap();
            driver.finish(incoming.stream);
        }
    });
    let body: Vec<u8> = (0..12 * 65_536u32).map(|i| (i % 227) as u8).collect();
    let scenario = async {
        // The server's settings allow the peer frames of 64 KiB.
        peer.until(|peer| {
            peer.events
                .iter()
                .any(|event| matches!(event, Event::Settings))
        })
        .await;
        let id = peer.open("/", Some(body.len() as u64), false);
        peer.until(|peer| peer.connection.send_capacity(id) >= body.len())
            .await;
        peer.send(id, &body, true);
        peer.until(|peer| peer.ended(id)).await;
        let probe = driver.probe();
        assert_eq!(
            (probe.large_pool_count, probe.exhausted_read_count),
            (1, 0),
            "{probe:?}"
        );
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
    assert_eq!(*lock(&kept), body);
}

// Reads smaller than a bulk read, such as PING, do not put off the input's
// return to the heap.
#[test]
fn small_reads_do_not_keep_the_pool() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move { echo(&driver, incoming).await }
    });
    let body: Vec<u8> = (0..40_000u32).map(|i| (i % 239) as u8).collect();
    let scenario = async {
        let id = peer.open("/echo", Some(body.len() as u64), false);
        peer.send(id, &body, true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(driver.probe().pool_count, 1);
        // A PING every 100 ms.
        for ping in 0..3u8 {
            clock.advance(Duration::from_millis(100));
            peer.connection.ping([ping; 8]);
            peer.until(|peer| {
                peer.events
                    .iter()
                    .filter(|event| matches!(event, Event::Pong { .. }))
                    .count()
                    > usize::from(ping)
            })
            .await;
        }
        let probe = driver.probe();
        assert_eq!(
            (probe.deferral_count, probe.release_count),
            (0, 1),
            "{probe:?}"
        );
        assert_eq!(probe.drop_count, 1, "{probe:?}");
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

#[test]
fn a_frame_a_short_read_left_partial_is_finished_in_its_slot() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move { echo(&driver, incoming).await }
    });
    let body: Vec<u8> = (0..60_000u32).map(|i| (i % 249) as u8).collect();
    let scenario = async {
        let id = peer.open("/echo", Some(body.len() as u64), false);
        delivered(&peer).await;
        let mut rest = &body[..];
        while !rest.is_empty() {
            let size = peer
                .connection
                .send_data_exact(id, rest.len(), true, |list, size| {
                    list.extend(&rest[..size]);
                    true
                })
                .unwrap();
            rest = &rest[size..];
        }
        let output = peer.connection.output();
        let frames: Vec<u8> = output.segments().flatten().copied().collect();
        output.clear();
        // The second frame's header and 16,376 bytes of its payload: a read
        // short of the frame's end.
        let first = frame::HEADER_SIZE + 16_384;
        let partial = first + frame::HEADER_SIZE + 16_376;
        peer.to_server.push(&frames[..partial]);
        delivered(&peer).await;
        peer.to_server.push(&frames[partial..]);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], body);
        // The rest of the partial frame was read into its slot, rather than
        // the frame moving to larger storage: only the short read left more
        // of a frame than its header.
        assert!(driver.probe().pool_count > 0);
        assert_eq!(driver.probe().partial_count, 1, "{:?}", driver.probe());
        assert_eq!(driver.probe().largest_pooled_storage_size, INPUT_SLOT_SIZE);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

#[test]
fn a_frame_to_be_shared_is_read_to_its_end_and_the_next_header() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move { echo(&driver, incoming).await }
    });
    // Forty frames of the default maximum size, all sent at once.
    let body: Vec<u8> = (0..40 * 16_384u32).map(|i| (i % 247) as u8).collect();
    let scenario = async {
        // The server's settings and connection window allow the whole body.
        peer.until(|peer| {
            peer.events
                .iter()
                .any(|event| matches!(event, Event::Settings))
        })
        .await;
        let id = peer.open("/echo", Some(body.len() as u64), false);
        peer.send(id, &body, true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], body);
        // Once the input read into its pool, each read ended at a frame's
        // end and the next header, so that no more of a frame than its
        // header was left to move to a fresh slot.
        assert!(driver.probe().pool_count > 0);
        assert_eq!(driver.probe().partial_count, 0, "{:?}", driver.probe());
        assert!(driver.probe().largest_storage_size <= HEAP_STORAGE_SIZE);
        assert_eq!(driver.probe().largest_pooled_storage_size, INPUT_SLOT_SIZE);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

#[test]
fn frames_under_half_a_slot_are_read_within_a_slot() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move { echo(&driver, incoming).await }
    });
    let body: Vec<u8> = (0..200_000u32).map(|i| (i % 241) as u8).collect();
    let scenario = async {
        peer.until(|peer| {
            peer.events
                .iter()
                .any(|event| matches!(event, Event::Settings))
        })
        .await;
        let id = peer.open("/echo", Some(body.len() as u64), false);
        delivered(&peer).await;
        // Frames of 8,000 bytes, less than half a slot, all sent at once.
        let mut rest = &body[..];
        while !rest.is_empty() {
            let size = rest.len().min(8_000);
            let end_stream = size == rest.len();
            let sent = peer
                .connection
                .send_data_exact(id, size, end_stream, |list, size| {
                    list.extend(&rest[..size]);
                    true
                })
                .unwrap();
            assert_eq!(sent, size);
            rest = &rest[size..];
        }
        peer.flush();
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], body);
        // Reads filled at most the room left in a slot, leaving partial
        // frames to move on, and never larger storage, slot or heap block.
        assert!(driver.probe().pool_count > 0);
        assert!(driver.probe().partial_count > 0, "{:?}", driver.probe());
        assert_eq!(driver.probe().largest_pooled_storage_size, INPUT_SLOT_SIZE);
        assert!(driver.probe().largest_storage_size <= HEAP_STORAGE_SIZE);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

#[test]
fn a_frame_beyond_the_reservation_limit_grows_its_storage_as_it_comes() {
    let options = Options {
        frame_size_limit: 1 << 20,
        ..Options::default()
    };
    let clock = TestClock::new();
    let driver = server(options.clone(), &clock);
    let mut peer = Peer::new(options);
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move { echo(&driver, incoming).await }
    });
    let body: Vec<u8> = (0..300_000u32).map(|i| (i % 239) as u8).collect();
    let scenario = async {
        peer.until(|peer| {
            peer.events
                .iter()
                .any(|event| matches!(event, Event::Settings))
        })
        .await;
        let id = peer.open("/echo", Some(body.len() as u64), false);
        delivered(&peer).await;
        // A bulk read of 16 KiB frames gives the input its pool; then one
        // frame of 200,000 bytes, beyond what is reserved ahead of its bytes.
        let mut rest = &body[..];
        for size in [16_384, 16_384, 200_000] {
            let sent = peer
                .connection
                .send_data_exact(id, size, false, |list, size| {
                    list.extend(&rest[..size]);
                    true
                })
                .unwrap();
            assert_eq!(sent, size);
            rest = &rest[size..];
        }
        peer.send(id, rest, true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], body);
        // The large frame was read without a reservation, its storage
        // growing as it came, so reads ended inside it.
        assert!(driver.probe().pool_count > 0);
        assert!(driver.probe().partial_count > 0, "{:?}", driver.probe());
        assert!(driver.probe().largest_storage_size > RESERVED_FRAME_SIZE_LIMIT);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

#[test]
fn a_frame_larger_than_a_slot_is_read_whole() {
    let options = Options {
        frame_size_limit: 1 << 16,
        ..Options::default()
    };
    let clock = TestClock::new();
    let driver = server(options.clone(), &clock);
    let mut peer = Peer::new(options);
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move { echo(&driver, incoming).await }
    });
    // A frame of 60,000 bytes, two of 64 KiB and one of 26,000.
    let body: Vec<u8> = (0..217_072u32).map(|i| (i % 253) as u8).collect();
    let scenario = async {
        // The server's settings allow the peer frames of 64 KiB.
        peer.until(|peer| {
            peer.events
                .iter()
                .any(|event| matches!(event, Event::Settings))
        })
        .await;
        let id = peer.open("/echo", Some(body.len() as u64), false);
        // One frame of 60,000 bytes, more than a slot holds after a read.
        let size = peer
            .connection
            .send_data_exact(id, 60_000, false, |list, size| {
                list.extend(&body[..size]);
                true
            })
            .unwrap();
        assert_eq!(size, 60_000);
        peer.send(id, &body[size..], true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], body);
        // The frame larger than a slot, and the 64 KiB ones after it, were
        // each read to their end in a slot of the second pool reserved for
        // them, in a few reads rather than one for each byte past a slot.
        // The last, after the 64 KiB frames' slot, more than twice its
        // payload, was read without a reservation, rather than reserved in
        // that storage, whose payload would be copied: only it was left
        // partial.
        assert!(driver.probe().pool_count > 0);
        assert_eq!(driver.probe().large_pool_count, 1);
        assert_eq!(driver.probe().largest_pooled_storage_size, LARGE_SLOT_SIZE);
        assert!(driver.probe().largest_storage_size > INPUT_SLOT_SIZE);
        assert_eq!(driver.probe().partial_count, 1, "{:?}", driver.probe());
        assert!(driver.probe().read_count < 100, "{:?}", driver.probe());
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

#[test]
fn the_reader_s_timer_does_not_keep_the_connection_s_state() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let peer = Peer::new(Options::default());
    let (mut reader, _) = pipes(&peer);
    let mut input = StreamBuffer::new();
    let never = Cancellation::never();
    // The reader arms its timer, for the preface's deadline, and waits.
    {
        let mut reading = pin!(driver.read(&mut reader, &mut input, &clock, &never));
        let waker = std::task::Waker::noop();
        assert!(
            reading
                .as_mut()
                .poll(&mut Context::from_waker(waker))
                .is_pending()
        );
    }
    // The clock keeps the timer's waker, but not the state.
    let state = Arc::downgrade(&driver.shared);
    drop(driver);
    assert!(state.upgrade().is_none());
    clock.advance(Duration::from_secs(10));
}

// A timer the clock cannot arm, as when its queue is full, is not a
// deadline met: the connection fails with INTERNAL_ERROR at once, rather
// than the reader arming it again and again.
#[test]
fn a_deadline_without_a_timer_fails_the_connection() {
    let clock = TestClock::new();
    clock.refuse();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |_| async {});
    let scenario = peer.until(|peer| {
        peer.events.iter().any(|event| {
            matches!(
                event,
                Event::GoAway {
                    code: ErrorCode::INTERNAL_ERROR,
                    ..
                }
            )
        })
    });
    let (served, ()) = block_on(zip(served, scenario));
    match served.read {
        Some(Err(Error::Clock(error))) => {
            assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        }
        other => panic!("{other:?}"),
    }
    assert!(served.write.is_ok());
    assert_eq!(clock.refusal_count.load(Ordering::Relaxed), 1);
    match driver.error() {
        Some(Error::Protocol(error)) => assert_eq!(error.code(), ErrorCode::INTERNAL_ERROR),
        other => panic!("{other:?}"),
    }
}

// The reader holds a timer of its clock's only while a deadline is due:
// none once the handshake is done, and none once the input's return to the
// heap has rung, rather than keeping the last timer it armed.
#[test]
fn the_reader_holds_a_timer_only_while_a_deadline_is_due() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move { echo(&driver, incoming).await }
    });
    let body = vec![7; 32_768];
    let scenario = async {
        let id = peer.open("/echo", Some(body.len() as u64), false);
        peer.until(|peer| peer.connection.send_capacity(id) >= body.len())
            .await;
        delivered(&peer).await;
        assert!(driver.lock().connection.deadline().is_none());
        assert_eq!(clock.timer_count(), 0);
        // A bulk read arms the input's return to the heap, which, once the
        // handler holds none of its pool's slots, drops the pool too.
        peer.send(id, &body, true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], body);
        delivered(&peer).await;
        assert_eq!(clock.timer_count(), 1);
        clock.advance(Duration::from_millis(300));
        delivered(&peer).await;
        let probe = driver.probe();
        assert_eq!((probe.release_count, probe.drop_count), (1, 1), "{probe:?}");
        assert_eq!(clock.timer_count(), 0);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

#[test]
fn the_reader_lets_the_application_run_while_too_much_data_waits_unread() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let (release, stalled) = futures_channel::oneshot::channel::<()>();
    let stalled = Mutex::new(Some(stalled));
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        let stalled = lock(&stalled).take().unwrap();
        async move {
            // Read nothing until released.
            let _ = stalled.await;
            echo(&driver, incoming).await;
        }
    });
    // More than the pool's slots hold, so that some payloads are copied.
    let body: Vec<u8> = (0..800_000u32).map(|i| (i % 247) as u8).collect();
    let scenario = async {
        let id = peer.open("/echo", Some(body.len() as u64), false);
        peer.until(|peer| peer.connection.send_capacity(id) >= body.len())
            .await;
        // Within the limit, the reader reads on.
        peer.send(id, &body[..UNREAD_SIZE_LIMIT], false);
        delivered(&peer).await;
        assert_eq!(driver.probe().yield_count, 0);
        // Beyond it, it yields after each read, but still reads: a PING
        // sent after the data is answered.
        peer.send(id, &body[UNREAD_SIZE_LIMIT..], true);
        peer.connection.ping(*b"unread!!");
        peer.until(|peer| {
            peer.events
                .iter()
                .any(|event| matches!(event, Event::Pong { .. }))
        })
        .await;
        assert!(driver.probe().yield_count > 0);
        assert!(!peer.ended(id));
        // Released, the handler reads the body whole.
        release.send(()).unwrap();
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.status(id), Some(Status::OK));
        assert_eq!(peer.received[&id], body);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

#[test]
fn a_body_received_whole_before_its_request_is_accepted_is_echoed_and_retired() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move {
            // Without a content-length, the length is what was queued.
            assert_eq!(incoming.request.body.length(), Some(5));
            let body = incoming.request.body;
            let id = incoming.stream;
            let response = Response::new(Status::OK, body);
            driver
                .send_response(id, response, &incoming.cancellation)
                .await
                .unwrap();
            driver.finish(id);
        }
    });
    let scenario = async {
        // The head and the whole body arrive in one read.
        let id = peer.open("/echo", None, false);
        peer.send(id, b"hello", true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.status(id), Some(Status::OK));
        assert_eq!(peer.received[&id], b"hello");
        // The stream, its body read to the end, is complete: a drain ends
        // the connection without the peer closing its input.
        driver.drain(clock.now());
        peer.until(|peer| {
            peer.events.iter().any(
                |event| matches!(event, Event::GoAway { last_stream, .. } if *last_stream == id),
            )
        })
        .await;
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
}

#[test]
fn a_stalled_consumer_does_not_stop_pings_or_other_streams() {
    let options = Options {
        stream_window_size: 65_535,
        ..Options::default()
    };
    let clock = TestClock::new();
    let driver = server(options.clone(), &clock);
    let mut peer = Peer::new(options);
    let (release, stalled) = futures_channel::oneshot::channel::<()>();
    let stalled = Mutex::new(Some(stalled));
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        let stalled = (incoming.request.metadata.path.as_ref().unwrap().as_str() == "/stall")
            .then(|| lock(&stalled).take().unwrap());
        async move {
            if let Some(stalled) = stalled {
                // Read nothing until released.
                let _ = stalled.await;
            }
            respond(&driver, incoming, BufferedBody::from(b"done".to_vec())).await;
        }
    });
    let scenario = async {
        let stalled = peer.open("/stall", None, false);
        // Fill the stalled stream's window.
        peer.send(stalled, &[0; 65_535], false);
        assert_eq!(peer.connection.send_capacity(stalled), 0);
        peer.connection.ping(*b"12345678");
        let other = peer.open("/", None, true);
        peer.until(|peer| {
            peer.ended(other)
                && peer
                    .events
                    .iter()
                    .any(|event| matches!(event, Event::Pong { .. }))
        })
        .await;
        assert!(!peer.ended(stalled));
        release.send(()).unwrap();
        peer.until(|peer| peer.ended(stalled)).await;
        // The stalled request's body was dropped unread: once its response
        // is complete, the rest is refused with NO_ERROR.
        peer.until(|peer| peer.reset(stalled).is_some()).await;
        assert_eq!(peer.reset(stalled), Some(ErrorCode::NO_ERROR));
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
}

#[test]
fn streams_with_limited_credit_share_the_output() {
    // The peer grants little credit, and returns it only as it reads.
    let options = Options {
        stream_window_size: 32_768,
        connection_window_size: 65_535,
        ..Options::default()
    };
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(options);
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move {
            respond(&driver, incoming, BufferedBody::from(vec![7; 200_000])).await;
        }
    });
    let scenario = async {
        let first = peer.open("/a", None, true);
        let second = peer.open("/b", None, true);
        peer.until(|peer| {
            let a = peer.received.get(&first).map_or(0, Vec::len);
            let b = peer.received.get(&second).map_or(0, Vec::len);
            // Neither stream gets far ahead of the other.
            assert!(a.abs_diff(b) <= 65_535, "{a} and {b}");
            peer.ended(first) && peer.ended(second)
        })
        .await;
        assert_eq!(peer.received[&first].len(), 200_000);
        assert_eq!(peer.received[&second].len(), 200_000);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
}

#[test]
fn a_reset_cancels_only_its_own_handler() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let cancelled = Mutex::new(Vec::new());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        let cancelled = &cancelled;
        async move {
            let path = incoming.request.metadata.path.clone().unwrap();
            if path.as_str() == "/wait" {
                incoming.cancellation.cancelled().await;
                lock(cancelled).push(path.as_str().to_string());
                driver.finish(incoming.stream);
            } else {
                respond(&driver, incoming, BufferedBody::from(b"ok".to_vec())).await;
            }
        }
    });
    let scenario = async {
        let waiting = peer.open("/wait", None, true);
        peer.until(|_| true).await;
        peer.connection.cancel(waiting, ErrorCode::CANCEL);
        let other = peer.open("/", None, true);
        peer.until(|peer| peer.ended(other)).await;
        assert_eq!(peer.status(other), Some(Status::OK));
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
    assert_eq!(*lock(&cancelled), ["/wait"]);
}

// A body that fails after some data.
struct Failing(bool);

impl ReadableBody for Failing {
    type Error = BodyError;

    fn close(&mut self, _: Option<Self::Error>) {}

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, Self::Error> {
        if std::mem::replace(&mut self.0, true) {
            return Err(BodyError::Abandoned);
        }
        buffer.extend(b"partial");
        Ok(Read::more(7))
    }
}

#[test]
fn a_failed_body_resets_its_stream_without_ending_it() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move {
            let id = incoming.stream;
            let result = driver
                .send_response(
                    id,
                    Response::new(Status::OK, Failing(false)),
                    &incoming.cancellation,
                )
                .await;
            assert!(matches!(result, Err(Error::Body(_))));
            driver.finish(id);
        }
    });
    let scenario = async {
        let id = peer.open("/", None, true);
        peer.until(|peer| peer.reset(id).is_some()).await;
        assert_eq!(peer.reset(id), Some(ErrorCode::INTERNAL_ERROR));
        assert_eq!(peer.received[&id], b"partial");
        assert!(!peer.events.iter().any(|event| matches!(
            event,
            Event::Data {
                end_stream: true,
                ..
            }
        )));
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
}

#[test]
fn graceful_shutdown_completes_streams_then_ends() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let (release, waiting) = futures_channel::oneshot::channel::<()>();
    let waiting = Mutex::new(Some(waiting));
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        let waiting = lock(&waiting).take();
        async move {
            if let Some(waiting) = waiting {
                let _ = waiting.await;
            }
            respond(&driver, incoming, BufferedBody::from(b"late".to_vec())).await;
        }
    });
    let scenario = async {
        let id = peer.open("/", None, true);
        peer.until(|_| true).await;
        driver.drain(clock.now());
        assert!(driver.is_draining());
        // The PING between the GOAWAY frames is answered by the peer, so the
        // second follows, naming the stream.
        peer.until(|peer| {
            peer.events.iter().any(
                |event| matches!(event, Event::GoAway { last_stream, .. } if *last_stream == id),
            )
        })
        .await;
        release.send(()).unwrap();
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], b"late");
    };
    let (served, ()) = block_on(zip(served, scenario));
    // The server ended the connection itself.
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

#[test]
fn a_peer_that_never_speaks_is_closed_at_the_deadline() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |_| async {});
    let scenario = async {
        // Let the server start, then pass its preface deadline.
        poll_fn(|context| {
            let bytes = peer.to_peer.take(context);
            if bytes.is_empty() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        clock.advance(Duration::from_secs(10));
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Err(Error::Protocol(_)))));
    assert!(matches!(driver.error(), Some(Error::Protocol(_))));
    let bytes = lock(&peer.to_peer.0).bytes.clone();
    assert_eq!(
        frame::FrameHeader::parse(bytes[..9].try_into().unwrap()).kind,
        FrameType::GOAWAY
    );
}

#[test]
fn the_end_of_input_fails_open_exchanges() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let results = Mutex::new(Vec::new());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        let results = &results;
        async move {
            let Incoming {
                stream,
                mut request,
                cancellation,
            } = incoming;
            let mut buffer = BufferList::new();
            let read = request
                .body
                .read(&mut buffer, usize::MAX, &Cancellation::never())
                .await;
            let sent = driver
                .send_response(
                    stream,
                    Response::new(Status::OK, BufferedBody::from(vec![1])),
                    &cancellation,
                )
                .await;
            lock(results).push((read.is_err(), sent.is_err(), cancellation.is_cancelled()));
            driver.finish(stream);
        }
    });
    let scenario = async {
        peer.open("/upload", None, false);
        peer.until(|_| true).await;
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert_eq!(*lock(&results), [(true, true, true)]);
}

#[test]
fn stopping_resets_open_streams() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move {
            // Tell the peer the handler runs.
            let hints = ResponseMetadata::new(Status::EARLY_HINTS);
            driver.send_interim(incoming.stream, &hints).unwrap();
            incoming.cancellation.cancelled().await;
            let late = driver.send_interim(incoming.stream, &hints);
            assert!(matches!(late, Err(Error::Closed)));
        }
    });
    let scenario = async {
        let id = peer.open("/", None, true);
        peer.until(|peer| {
            peer.events
                .iter()
                .any(|event| matches!(event, Event::Interim { .. }))
        })
        .await;
        driver.stop();
        peer.until(|peer| peer.reset(id).is_some()).await;
        assert_eq!(peer.reset(id), Some(ErrorCode::CANCEL));
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(served.write.is_ok());
    assert!(matches!(driver.error(), Some(Error::Closed)));
}

#[test]
fn errors_describe_themselves() {
    let io = Error::Io(Arc::new(io::Error::other("broken")));
    assert_eq!(io.to_string(), "HTTP/2 connection I/O failed");
    assert_eq!(
        std::error::Error::source(&io).unwrap().to_string(),
        "broken"
    );
    for (error, text) in [
        (
            Error::GoAway(ErrorCode::INTERNAL_ERROR),
            "HTTP/2 peer went away with INTERNAL_ERROR",
        ),
        (
            Error::Reset {
                code: ErrorCode::CANCEL,
                remote: true,
            },
            "HTTP/2 stream reset by the peer with CANCEL",
        ),
        (
            Error::Reset {
                code: ErrorCode::CANCEL,
                remote: false,
            },
            "HTTP/2 stream reset with CANCEL",
        ),
        (Error::Send(SendError::Closed), "HTTP/2 stream closed"),
        (
            Error::Send(SendError::Promise),
            "HTTP/2 body broke its promise of available data",
        ),
        (Error::Closed, "HTTP/2 connection closed"),
        (Error::Cancelled, "HTTP/2 operation cancelled"),
        (
            Error::Protocol(ConnectionError::protocol("bad")),
            "HTTP/2 connection error PROTOCOL_ERROR: bad",
        ),
    ] {
        assert_eq!(error.to_string(), text);
        assert!(std::error::Error::source(&error).is_none());
    }
    let clock = Error::Clock(Arc::new(io::Error::other("full")));
    assert_eq!(
        clock.to_string(),
        "HTTP/2 connection's timer could not be armed"
    );
    assert_eq!(
        std::error::Error::source(&clock).unwrap().to_string(),
        "full"
    );
    let body = Error::Body(BodyError::Abandoned);
    assert_eq!(body.to_string(), "HTTP/2 outgoing body failed");
    assert!(std::error::Error::source(&body).is_some());
    let _ = (End::new(), Duration::ZERO);
}

// The number of frames of `kind` on `stream` in the driver's output, not
// yet written, after a client's preface.
fn frame_count(driver: &Driver, kind: FrameType, stream: StreamId) -> usize {
    let bytes: Vec<u8> = driver
        .lock()
        .connection
        .output()
        .segments()
        .flatten()
        .copied()
        .collect();
    let mut rest = bytes.strip_prefix(&frame::PREFACE[..]).unwrap_or(&bytes);
    let mut count = 0;
    while !rest.is_empty() {
        let header = frame::FrameHeader::parse(rest[..frame::HEADER_SIZE].try_into().unwrap());
        if header.kind == kind && header.stream == stream {
            count += 1;
        }
        rest = &rest[frame::HEADER_SIZE + header.payload_size as usize..];
    }
    count
}

mod edges;
mod room;
mod spares;
mod switch;

/// A client's driver against an origin made of the sans-I/O server.
mod client {
    use super::*;
    use futures_lite::future::poll_once;

    // The server side: the sans-I/O server, reading what the client wrote.
    struct Origin {
        connection: Connection,
        input: StreamBuffer,
        to_client: Pipe,
        to_origin: Pipe,
        events: Vec<Event>,
        received: HashMap<StreamId, Vec<u8>>,
    }

    impl Origin {
        fn new(options: Options) -> Self {
            let mut origin = Self {
                connection: Connection::new(Role::Server, options, Instant::now()),
                input: StreamBuffer::new(),
                to_client: Pipe::default(),
                to_origin: Pipe::default(),
                events: Vec::new(),
                received: HashMap::new(),
            };
            origin.flush();
            origin
        }

        fn flush(&mut self) {
            let output = self.connection.output();
            let bytes: Vec<u8> = output.segments().flatten().copied().collect();
            output.clear();
            if !bytes.is_empty() {
                self.to_client.push(&bytes);
            }
        }

        fn poll(&mut self, context: &mut Context<'_>) {
            self.flush();
            let bytes = self.to_origin.take(context);
            if bytes.is_empty() {
                return;
            }
            self.input.extend(&bytes);
            self.connection
                .receive(&mut self.input, Instant::now())
                .unwrap();
            while let Some(event) = self.connection.poll_event() {
                if let Event::Data { stream, data, .. } = &event {
                    self.received.entry(*stream).or_default().extend(&data[..]);
                    self.connection.release(*stream, data.len());
                }
                self.events.push(event);
            }
            self.flush();
        }

        async fn until(&mut self, mut done: impl FnMut(&Self) -> bool) {
            poll_fn(|context| {
                self.poll(context);
                if done(self) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await
        }

        // The client's reader and writer.
        fn pipes(&self) -> (Pipe, Pipe) {
            (self.to_client.clone(), self.to_origin.clone())
        }

        fn requested(&self, id: StreamId) -> bool {
            self.events
                .iter()
                .any(|event| matches!(event, Event::Request { stream, .. } if *stream == id))
        }

        fn ended(&self, id: StreamId) -> bool {
            self.events.iter().any(|event| match event {
                Event::Request {
                    stream,
                    end_stream: true,
                    ..
                }
                | Event::Data {
                    stream,
                    end_stream: true,
                    ..
                }
                | Event::Trailers { stream, .. }
                | Event::Reset { stream, .. } => *stream == id,
                _ => false,
            })
        }

        fn reset(&self, id: StreamId) -> Option<ErrorCode> {
            self.events.iter().find_map(|event| match event {
                Event::Reset { stream, code, .. } if *stream == id => Some(*code),
                _ => None,
            })
        }

        // Answer with `status` and `body`, ending the stream.
        fn respond(&mut self, id: StreamId, status: Status, body: &[u8]) {
            let head = ResponseMetadata::new(status);
            let size = body.len() as u64;
            self.connection
                .respond(id, &head, Some(size), body.is_empty())
                .unwrap();
            if !body.is_empty() {
                self.connection
                    .send_data_exact(id, body.len(), true, |list, _| {
                        list.extend(body);
                        true
                    })
                    .unwrap();
            }
            self.flush();
        }
    }

    fn driver(clock: &TestClock) -> Driver {
        Driver::new(
            Role::Client,
            Options::default(),
            clock.now(),
            &Cancellation::never(),
        )
    }

    fn request(method: Method, path: &str) -> RequestMetadata {
        let mut head = RequestMetadata::new(method);
        head.scheme = Some(Scheme::HTTPS);
        head.authority = Some(Authority::from("example.com"));
        head.path = Some(Path::from(path));
        head
    }

    // Run the client's driver over the origin's pipes alongside
    // `application`, then drain the connection until it ends.
    async fn client<T>(
        driver: &Driver,
        (mut reader, mut writer): (Pipe, Pipe),
        clock: &TestClock,
        application: impl Future<Output = T>,
    ) -> (T, Served) {
        let mut input = StreamBuffer::new();
        let never = Cancellation::never();
        let mut reading = pin!(driver.read(&mut reader, &mut input, clock, &never));
        let mut writing = pin!(driver.write(&mut writer, &never));
        let mut application = pin!(application);
        let (mut read, mut write, mut output) = (None, None, None);
        poll_fn(|context| {
            if read.is_none()
                && let Poll::Ready(result) = reading.as_mut().poll(context)
            {
                read = Some(result);
            }
            if output.is_none()
                && let Poll::Ready(value) = application.as_mut().poll(context)
            {
                output = Some(value);
                driver.drain(clock.now());
            }
            if write.is_none()
                && let Poll::Ready(result) = writing.as_mut().poll(context)
            {
                write = Some(result);
            }
            if write.is_some() && output.is_some() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        let served = Served {
            read,
            write: write.unwrap(),
        };
        (output.unwrap(), served)
    }

    async fn answer(driver: &Driver, id: StreamId) -> Result<Answer, Error> {
        poll_fn(|context| driver.poll_answer(id, context)).await
    }

    async fn response(driver: &Driver, id: StreamId) -> Response<IncomingBody> {
        match answer(driver, id).await.unwrap() {
            Answer::Response(response) => response,
            answer => panic!("{answer:?}"),
        }
    }

    // Read a body to its end, returning its data and its end.
    async fn read_all(body: &mut IncomingBody) -> (Vec<u8>, End) {
        let mut list = BufferList::new();
        loop {
            let read = body
                .read(&mut list, usize::MAX, &Cancellation::never())
                .await
                .unwrap();
            if let Some(end) = read.end {
                return (list.segments().flatten().copied().collect(), end);
            }
        }
    }

    fn is_idle(driver: &Driver) -> bool {
        driver.lock().streams.is_empty()
    }

    #[test]
    fn interim_responses_precede_the_final_one_and_its_body() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let mut origin = Origin::new(Options::default());
        let pipes = origin.pipes();
        let never = Cancellation::never();
        let application = async {
            let (id, _) = driver
                .open(&request(Method::GET, "/"), None, true, &never)
                .await
                .unwrap();
            origin.until(|origin| origin.ended(id)).await;
            let hints = ResponseMetadata::new(Status::EARLY_HINTS);
            origin.connection.respond(id, &hints, None, false).unwrap();
            origin.respond(id, Status::OK, b"hello");
            match answer(&driver, id).await.unwrap() {
                Answer::Interim(head) => assert_eq!(head.status, Status::EARLY_HINTS),
                answer => panic!("{answer:?}"),
            }
            let mut response = response(&driver, id).await;
            assert_eq!(response.status, Status::OK);
            assert_eq!(response.body.length(), Some(5));
            assert_eq!(read_all(&mut response.body).await.0, b"hello");
            // A stream whose request ended with its head finishes at once.
            driver.finish(id);
            assert!(is_idle(&driver));
        };
        let ((), served) = block_on(client(&driver, pipes, &clock, application));
        assert!(served.write.is_ok());
        assert!(driver.error().is_none());
    }

    #[test]
    fn an_extended_connect_waits_for_the_peer_s_settings() {
        let mut connect = request(Method::CONNECT, "/chat");
        connect.protocol = Some(base_http::Protocol::new("websocket").unwrap());
        for enabled in [true, false] {
            let clock = TestClock::new();
            let driver = driver(&clock);
            let options = Options {
                connect_protocol: enabled,
                ..Options::default()
            };
            let mut origin = Origin::new(options);
            let pipes = origin.pipes();
            let never = Cancellation::never();
            // Before the origin's SETTINGS is read, an extended CONNECT
            // waits, while an ordinary request opens, and so does one
            // carrying a protocol without an extended CONNECT mapping, which
            // is sent as an ordinary request; a protocol switch that cannot
            // be sent fails at once.
            let mut waiting = pin!(driver.open(&connect, None, false, &never));
            let count = Arc::new(WakeCount::default());
            let waker = Waker::from(count.clone());
            let mut context = Context::from_waker(&waker);
            assert!(waiting.as_mut().poll(&mut context).is_pending());
            let opened = block_on(async {
                let mut unmapped = request(Method::GET, "/");
                unmapped.protocol = Some(base_http::Protocol::new("h2c").unwrap());
                let mut unsendable = request(Method::POST, "/");
                unsendable.protocol = connect.protocol.clone();
                let open = driver.open(&unsendable, None, true, &never);
                let result = poll_once(open).await.expect("failed without waiting");
                assert!(matches!(result, Err(Error::Send(SendError::Invalid(_)))));
                let mut opened = Vec::new();
                for head in [request(Method::GET, "/"), unmapped] {
                    let open = driver.open(&head, None, true, &never);
                    let result = poll_once(open).await.expect("opened without waiting");
                    opened.push(result.unwrap().0);
                }
                opened
            });
            let application = async {
                // The waiting request is woken by the origin's SETTINGS.
                let settled = || driver.lock().connection.has_remote_settings();
                origin.until(|_| settled()).await;
                assert!(count.0.load(Ordering::SeqCst) > 0);
                let result = waiting.await;
                for &id in &opened {
                    origin.until(|origin| origin.ended(id)).await;
                    // Its answer is not waited for.
                    driver.discard(id);
                    driver.finish(id);
                }
                match result {
                    Ok((id, _)) => {
                        assert!(enabled);
                        origin.until(|origin| origin.requested(id)).await;
                        driver.discard(id);
                        driver.finish(id);
                    }
                    Err(error) => {
                        assert!(!enabled);
                        assert!(matches!(error, Error::Send(SendError::Invalid(_))));
                        // It took no identifier: the next request takes the
                        // one after the ordinary requests'.
                        let (id, _) = driver
                            .open(&request(Method::GET, "/"), None, true, &never)
                            .await
                            .unwrap();
                        assert_eq!(id, StreamId::new(5));
                        origin.until(|origin| origin.ended(id)).await;
                        driver.discard(id);
                        driver.finish(id);
                    }
                }
            };
            let ((), served) = block_on(client(&driver, pipes, &clock, application));
            assert!(served.write.is_ok());
            assert!(driver.error().is_none());
        }
    }

    #[test]
    fn a_stream_retires_when_its_whole_response_is_taken_last() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let mut origin = Origin::new(Options::default());
        let pipes = origin.pipes();
        let never = Cancellation::never();
        let application = async {
            let (id, _) = driver
                .open(&request(Method::GET, "/"), None, true, &never)
                .await
                .unwrap();
            driver.finish(id);
            origin.until(|origin| origin.ended(id)).await;
            origin.respond(id, Status::OK, b"whole");
            // The whole response arrives before it is taken.
            while !driver.lock().streams.get(&id).is_some_and(|entry| {
                matches!(
                    entry.heads,
                    Heads::Responses {
                        response: Some(_),
                        ..
                    }
                ) && entry.queue.is_done()
            }) {
                futures_lite::future::yield_now().await;
            }
            assert!(!is_idle(&driver));
            let mut response = response(&driver, id).await;
            // Taking it was the stream's last step; its body reads on.
            assert!(is_idle(&driver));
            assert_eq!(read_all(&mut response.body).await.0, b"whole");
            // Discarding the answer once taken changes nothing.
            driver.discard(id);
        };
        let ((), served) = block_on(client(&driver, pipes, &clock, application));
        assert!(served.write.is_ok());
        assert!(driver.error().is_none());
    }

    #[test]
    fn a_request_body_is_sent_as_credit_returns_then_its_trailers() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let mut origin = Origin::new(Options::default());
        let pipes = origin.pipes();
        let never = Cancellation::never();
        // More than the initial windows allow before credit returns.
        let data = vec![7u8; 200_000];
        let application = async {
            let (id, _) = driver
                .open(&request(Method::POST, "/upload"), None, false, &never)
                .await
                .unwrap();
            let mut buffer = BufferList::new();
            buffer.extend(&data);
            let trailers = Fields::try_from_pairs([("x-checksum", "7")]).unwrap();
            let end = Some(End::with_trailers(trailers));
            let (sent, ()) = zip(
                driver.send(id, &mut buffer, end, &never),
                origin.until(|origin| origin.ended(id)),
            )
            .await;
            sent.unwrap();
            assert!(buffer.is_empty());
            assert_eq!(origin.received[&id], data);
            assert!(origin.events.iter().any(|event| matches!(
                event,
                Event::Trailers { fields, .. } if fields.contains("x-checksum")
            )));
            origin.respond(id, Status::NO_CONTENT, b"");
            let response = response(&driver, id).await;
            assert_eq!(response.status, Status::NO_CONTENT);
            assert!(response.body.is_empty());
            driver.finish(id);
            drop(response);
            assert!(is_idle(&driver));
        };
        let ((), served) = block_on(client(&driver, pipes, &clock, application));
        assert!(served.write.is_ok());
    }

    #[test]
    fn data_ends_the_stream_with_its_last_frame_or_after_it() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let mut origin = Origin::new(Options::default());
        let pipes = origin.pipes();
        let never = Cancellation::never();
        let application = async {
            let post = request(Method::POST, "/");
            let (whole, _) = driver.open(&post, Some(5), false, &never).await.unwrap();
            let (parts, _) = driver.open(&post, None, false, &never).await.unwrap();
            let mut buffer = BufferList::new();
            buffer.extend(b"hello");
            driver
                .send(whole, &mut buffer, Some(End::new()), &never)
                .await
                .unwrap();
            for part in [&b"hel"[..], b"lo"] {
                buffer.extend(part);
                driver.send(parts, &mut buffer, None, &never).await.unwrap();
            }
            driver
                .send(parts, &mut buffer, Some(End::new()), &never)
                .await
                .unwrap();
            origin
                .until(|origin| origin.ended(whole) && origin.ended(parts))
                .await;
            // The last data frame carried the end of one; an empty one
            // followed the other's.
            let data_frames = |id| {
                origin
                    .events
                    .iter()
                    .filter(|event| matches!(event, Event::Data { stream, .. } if *stream == id))
                    .count()
            };
            assert_eq!(data_frames(whole), 1);
            assert_eq!(data_frames(parts), 3);
            for id in [whole, parts] {
                assert_eq!(origin.received[&id], b"hello");
                origin.respond(id, Status::OK, b"");
                drop(response(&driver, id).await);
                driver.finish(id);
            }
            assert!(is_idle(&driver));
        };
        block_on(client(&driver, pipes, &clock, application));
    }

    #[test]
    fn data_beyond_the_declared_size_resets_the_stream() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let mut origin = Origin::new(Options::default());
        let pipes = origin.pipes();
        let never = Cancellation::never();
        let application = async {
            let post = request(Method::POST, "/");
            let (id, _) = driver.open(&post, Some(3), false, &never).await.unwrap();
            let mut buffer = BufferList::new();
            buffer.extend(b"hello");
            let error = driver
                .send(id, &mut buffer, Some(End::new()), &never)
                .await
                .unwrap_err();
            assert!(
                matches!(error, Error::Send(SendError::DeclaredSize)),
                "{error:?}"
            );
            origin.until(|origin| origin.ended(id)).await;
            assert_eq!(origin.reset(id), Some(ErrorCode::INTERNAL_ERROR));
            // Its reader learns of the reset.
            let error = answer(&driver, id).await.unwrap_err();
            assert!(
                matches!(
                    error,
                    Error::Reset {
                        code: ErrorCode::INTERNAL_ERROR,
                        remote: false
                    }
                ),
                "{error:?}"
            );
            assert!(!error.is_refused());
            driver.finish(id);
            assert!(is_idle(&driver));
        };
        block_on(client(&driver, pipes, &clock, application));
    }

    #[test]
    fn a_cancelled_send_or_unfinished_exchange_resets_with_cancel() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let mut origin = Origin::new(Options::default());
        let pipes = origin.pipes();
        let never = Cancellation::never();
        let application = async {
            let post = request(Method::POST, "/");
            let (sending, _) = driver.open(&post, None, false, &never).await.unwrap();
            let (unfinished, stream) = driver.open(&post, None, false, &never).await.unwrap();
            let cancelled = Cancellation::new();
            cancelled.cancel();
            let mut buffer = BufferList::new();
            buffer.extend(b"data");
            let error = driver
                .send(sending, &mut buffer, None, &cancelled)
                .await
                .unwrap_err();
            assert!(matches!(error, Error::Cancelled), "{error:?}");
            // Finishing an exchange whose body is unsent resets it too,
            // failing its answer and cancelling the stream.
            driver.finish(unfinished);
            assert!(stream.is_cancelled());
            let error = answer(&driver, unfinished).await.unwrap_err();
            assert!(matches!(
                error,
                Error::Reset {
                    code: ErrorCode::CANCEL,
                    remote: false
                }
            ));
            origin
                .until(|origin| origin.ended(sending) && origin.ended(unfinished))
                .await;
            assert_eq!(origin.reset(sending), Some(ErrorCode::CANCEL));
            assert_eq!(origin.reset(unfinished), Some(ErrorCode::CANCEL));
            driver.finish(sending);
            driver.discard(sending);
            assert!(is_idle(&driver));
        };
        block_on(client(&driver, pipes, &clock, application));
    }

    #[test]
    fn a_sender_waiting_for_room_in_the_output_is_registered_once() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let never = Cancellation::never();
        block_on(async {
            let post = request(Method::POST, "/");
            let (id, _) = driver.open(&post, None, false, &never).await.unwrap();
            // All but a byte of the initial credit takes the output, which
            // nothing writes, past its limit, with credit left; with less
            // credit, the send would wait for more forever.
            assert!(driver.lock().connection.send_capacity(id) > 65_534);
            let mut buffer = BufferList::new();
            buffer.extend(&[7; 65_534]);
            driver.send(id, &mut buffer, None, &never).await.unwrap();
            assert!(driver.lock().connection.output().len() >= OUTPUT_SIZE_LIMIT);
            buffer.extend(b"x");
            let mut waiting = pin!(driver.send(id, &mut buffer, None, &never));
            for _ in 0..3 {
                assert!(poll_once(waiting.as_mut()).await.is_none());
            }
            assert_eq!(driver.lock().room.len(), 1);
        });
    }

    // A send waiting its turn for room leaves the queue when dropped, and
    // one whose stream the peer resets is woken to learn it, though its
    // cancellation, `never`, cannot wake it.
    #[test]
    fn a_sender_waiting_for_room_leaves_the_queue_when_dropped_or_reset() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let mut origin = Origin::new(Options::default());
        let (mut reader, mut writer) = origin.pipes();
        let never = Cancellation::never();
        let mut idle = Context::from_waker(Waker::noop());
        let post = request(Method::POST, "/");
        let (first, second) = block_on(async {
            let (first, _) = driver.open(&post, None, false, &never).await.unwrap();
            let (second, _) = driver.open(&post, None, false, &never).await.unwrap();
            (first, second)
        });
        // The origin reads the heads, which the writer takes.
        let mut writing = pin!(driver.write(&mut writer, &never));
        assert!(writing.as_mut().poll(&mut idle).is_pending());
        origin.poll(&mut idle);
        assert!(origin.requested(first) && origin.requested(second));
        // All but a byte of the connection's credit takes the output past
        // its limit, which the writer is not polled to take.
        let mut buffer = BufferList::new();
        buffer.extend(&[7; 65_534]);
        block_on(driver.send(first, &mut buffer, None, &never)).unwrap();
        assert!(driver.lock().connection.output().len() >= OUTPUT_SIZE_LIMIT);
        buffer.extend(b"x");
        {
            let mut sending = pin!(driver.send(first, &mut buffer, None, &never));
            assert!(sending.as_mut().poll(&mut idle).is_pending());
            assert_eq!(driver.lock().room.len(), 1);
        }
        assert_eq!(driver.lock().room.len(), 0);
        let count = Arc::new(WakeCount::default());
        let waker = Waker::from(count.clone());
        let mut context = Context::from_waker(&waker);
        let mut data = BufferList::new();
        data.extend(b"y");
        let mut sending = pin!(driver.send(second, &mut data, None, &never));
        assert!(sending.as_mut().poll(&mut context).is_pending());
        assert_eq!(driver.lock().room.len(), 1);
        origin.connection.cancel(second, ErrorCode::CANCEL);
        origin.flush();
        let mut input = StreamBuffer::new();
        let mut reading = pin!(driver.read(&mut reader, &mut input, &clock, &never));
        assert!(reading.as_mut().poll(&mut idle).is_pending());
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        assert_eq!(driver.lock().room.len(), 0);
        assert!(matches!(
            sending.as_mut().poll(&mut context),
            Poll::Ready(Err(_))
        ));
    }

    #[test]
    fn admission_follows_the_peers_settings_until_it_goes_away() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let mut origin = Origin::new(Options {
            concurrent_stream_count_limit: 2,
            ..Options::default()
        });
        let pipes = origin.pipes();
        let never = Cancellation::never();
        let limit = |known| {
            let driver = &driver;
            poll_fn(move |context| driver.poll_concurrency_limit(context, known))
        };
        // As assumed, until the peer's SETTINGS says.
        let assumed = Some(crate::connection::ASSUMED_CONCURRENT_STREAM_COUNT_LIMIT);
        assert_eq!(driver.concurrency_limit(), assumed);
        assert_eq!(block_on(limit(None)), assumed);
        let application = async {
            assert_eq!(limit(assumed).await, Some(2));
            let get = request(Method::GET, "/");
            let (first, _) = driver.open(&get, None, true, &never).await.unwrap();
            let (second, _) = driver.open(&get, None, true, &never).await.unwrap();
            let mut third = pin!(driver.open(&get, None, true, &never));
            assert!(poll_once(third.as_mut()).await.is_none());
            // A cancelled open waiting for room gives up.
            let cancelled = Cancellation::new();
            cancelled.cancel();
            let error = driver
                .open(&get, None, true, &cancelled)
                .await
                .err()
                .unwrap();
            assert!(matches!(error, Error::Cancelled), "{error:?}");
            // A completed stream makes room.
            origin.until(|origin| origin.requested(second)).await;
            origin.respond(first, Status::OK, b"");
            let (third, _) = third.await.unwrap();
            origin.until(|origin| origin.requested(third)).await;
            for id in [second, third] {
                origin.respond(id, Status::OK, b"");
            }
            for id in [first, second, third] {
                drop(response(&driver, id).await);
                driver.finish(id);
            }
            origin.connection.go_away(ErrorCode::NO_ERROR);
            origin.flush();
            assert_eq!(limit(Some(2)).await, None);
            assert_eq!(limit(None).await, None);
            let error = driver.open(&get, None, true, &never).await.err().unwrap();
            assert!(
                matches!(error, Error::Send(SendError::Unavailable)),
                "{error:?}"
            );
        };
        let ((), served) = block_on(client(&driver, pipes, &clock, application));
        assert!(served.write.is_ok());
    }

    #[test]
    fn a_stream_the_peer_did_not_process_before_going_away_is_refused() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let mut origin = Origin::new(Options::default());
        let pipes = origin.pipes();
        let never = Cancellation::never();
        let application = async {
            let (id, _) = driver
                .open(&request(Method::GET, "/"), None, true, &never)
                .await
                .unwrap();
            // The origin goes away before it reads the request.
            origin.connection.go_away(ErrorCode::NO_ERROR);
            origin.flush();
            let error = answer(&driver, id).await.unwrap_err();
            assert!(error.is_refused(), "{error:?}");
            driver.finish(id);
            assert!(is_idle(&driver));
        };
        block_on(client(&driver, pipes, &clock, application));
    }

    #[test]
    fn a_discarded_answer_abandons_the_streams_input() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let mut origin = Origin::new(Options::default());
        let pipes = origin.pipes();
        let never = Cancellation::never();
        let application = async {
            let get = request(Method::GET, "/");
            let (waiting, _) = driver.open(&get, None, true, &never).await.unwrap();
            let (answered, _) = driver.open(&get, None, true, &never).await.unwrap();
            origin.until(|origin| origin.requested(answered)).await;
            origin.respond(answered, Status::OK, b"unread");
            // Wait until the answer arrives, untaken.
            poll_fn(|context| {
                let state = driver.lock();
                if matches!(
                    state.streams.get(&answered).unwrap().heads,
                    Heads::Responses {
                        response: Some(_),
                        ..
                    }
                ) {
                    Poll::Ready(())
                } else {
                    context.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
            for id in [waiting, answered] {
                driver.discard(id);
                driver.discard(id);
                driver.finish(id);
            }
            // Only the stream still open is reset.
            origin.until(|origin| origin.reset(waiting).is_some()).await;
            assert_eq!(origin.reset(waiting), Some(ErrorCode::CANCEL));
            assert_eq!(origin.reset(answered), None);
            assert!(is_idle(&driver));
            // A forgotten stream has no answer.
            let error = answer(&driver, waiting).await.unwrap_err();
            assert!(matches!(error, Error::Closed), "{error:?}");
        };
        block_on(client(&driver, pipes, &clock, application));
    }

    // A client that drops a response body its stream still receives resets
    // the stream, and a send waiting for credit on it is woken and learns of
    // the reset, not of a stream that only sends no more.
    #[test]
    fn a_send_waiting_for_credit_learns_of_the_reset_its_abandoned_input_made() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let mut origin = Origin::new(Options {
            stream_window_size: 0,
            ..Options::default()
        });
        let pipes = origin.pipes();
        let never = Cancellation::never();
        let application = async {
            let post = request(Method::POST, "/upload");
            let (id, _) = driver.open(&post, None, false, &never).await.unwrap();
            origin.until(|origin| origin.requested(id)).await;
            // The head, without the end of the body.
            let head = ResponseMetadata::new(Status::OK);
            origin.connection.respond(id, &head, None, false).unwrap();
            origin.flush();
            let body = response(&driver, id).await.into_parts().1;
            let mut data = BufferList::new();
            data.extend(b"waits for credit");
            let mut sending = pin!(driver.send(id, &mut data, None, &never));
            let count = Arc::new(WakeCount::default());
            let waker = Waker::from(count.clone());
            let mut waiting = Context::from_waker(&waker);
            assert!(sending.as_mut().poll(&mut waiting).is_pending());
            drop(body);
            origin.until(|origin| origin.reset(id).is_some()).await;
            assert_eq!(origin.reset(id), Some(ErrorCode::CANCEL));
            assert!(
                count.0.load(Ordering::SeqCst) > 0,
                "the reset wakes the send"
            );
            let poll = sending.as_mut().poll(&mut waiting);
            assert!(
                matches!(
                    poll,
                    Poll::Ready(Err(Error::Reset {
                        code: ErrorCode::CANCEL,
                        remote: false
                    }))
                ),
                "{poll:?}"
            );
            driver.finish(id);
            assert!(is_idle(&driver));
        };
        block_on(client(&driver, pipes, &clock, application));
    }

    // Take what one side wrote, as the other side's input.
    fn carry(from: &mut BufferList) -> StreamBuffer {
        let mut input = StreamBuffer::new();
        input.extend(&from.segments().flatten().copied().collect::<Vec<u8>>());
        from.clear();
        input
    }

    // A reset that arrives while a send waits for credit or sends a frame,
    // delivered from another thread at a varying moment, is reported as the
    // reset whenever it lands, never as a stream that only sends no more: the
    // check for credit and the frame it allows are one section under the
    // lock. A reset with `NO_ERROR` after the response is that stop (RFC 9113
    // §8.1), whenever it lands.
    #[test]
    fn a_reset_that_lands_during_a_send_is_never_taken_for_a_stop() {
        let never = Cancellation::never();
        for round in 0..3000 {
            let stop = round % 2 == 1;
            let driver = Driver::new(Role::Client, Options::default(), Instant::now(), &never);
            // Three frames of credit, which the output holds, so the send
            // waits for credit, which a reset wakes, and not for room in the
            // output, which only the writer would make.
            let options = Options {
                stream_window_size: 3 << 14,
                ..Options::default()
            };
            let mut origin = Connection::new(Role::Server, options, Instant::now());
            let post = request(Method::POST, "/upload");
            let (id, _) = block_on(driver.open(&post, None, false, &never)).unwrap();
            let mut input = carry(driver.lock().connection.output());
            origin.receive(&mut input, Instant::now()).unwrap();
            while origin.poll_event().is_some() {}
            if stop {
                let head = ResponseMetadata::new(Status::OK);
                origin.respond(id, &head, Some(0), true).unwrap();
            }
            driver
                .receive(&mut carry(origin.output()), Instant::now())
                .unwrap();
            let code = if stop {
                ErrorCode::NO_ERROR
            } else {
                ErrorCode::CANCEL
            };
            let mut reset = StreamBuffer::new();
            reset.extend(&frame::rst_stream(id, code));
            // More than the stream's credit, so the send cannot end before
            // the reset.
            let mut data = BufferList::new();
            data.extend(&vec![b'x'; 100_000]);
            let barrier = std::sync::Barrier::new(2);
            let result = std::thread::scope(|scope| {
                let sending = scope.spawn(|| {
                    barrier.wait();
                    block_on(driver.send(id, &mut data, None, &never))
                });
                barrier.wait();
                for _ in 0..round % 1500 {
                    std::hint::spin_loop();
                }
                driver.receive(&mut reset, Instant::now()).unwrap();
                sending.join().unwrap()
            });
            if stop {
                assert!(
                    matches!(result, Err(Error::Send(SendError::Closed))),
                    "round {round}: {result:?}"
                );
            } else {
                assert!(
                    matches!(
                        result,
                        Err(Error::Reset {
                            code: ErrorCode::CANCEL,
                            remote: true
                        })
                    ),
                    "round {round}: {result:?}"
                );
            }
        }
    }

    #[test]
    fn the_end_of_the_connection_fails_answers_and_opens() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let mut origin = Origin::new(Options::default());
        let pipes = origin.pipes();
        let never = Cancellation::never();
        let application = async {
            let get = request(Method::GET, "/");
            let (id, _) = driver.open(&get, None, true, &never).await.unwrap();
            origin.until(|origin| origin.requested(id)).await;
            origin.to_client.close();
            let error = answer(&driver, id).await.unwrap_err();
            assert!(matches!(error, Error::Closed), "{error:?}");
            let error = driver.open(&get, None, true, &never).await.err().unwrap();
            assert!(matches!(error, Error::Closed), "{error:?}");
            assert_eq!(
                poll_fn(|context| driver.poll_concurrency_limit(context, Some(1))).await,
                None
            );
            driver.finish(id);
        };
        let ((), served) = block_on(client(&driver, pipes, &clock, application));
        assert!(matches!(served.read, Some(Ok(()))));
    }

    // An end that fails, with trailers before the declared size, still
    // wakes the writer for the reset it queued; and after a drain, the last
    // stream's retirement, as its answer is taken, finishes the writer.
    #[test]
    fn a_failed_end_and_the_last_retirement_wake_the_writer() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let origin = Origin::new(Options::default());
        let (_, mut writer) = origin.pipes();
        let never = Cancellation::never();
        let count = Arc::new(WakeCount::default());
        let mut writing = Writing {
            future: pin!(driver.write(&mut writer, &never)),
            waker: Waker::from(count.clone()),
            count,
            output: origin.to_origin.clone(),
        };
        writing.idle();
        let mut idle = Context::from_waker(Waker::noop());
        let head = request(Method::POST, "/");
        let mut opening = pin!(driver.open(&head, Some(3), false, &never));
        let mut opened = None;
        writing.woken_by("an open", || {
            let Poll::Ready(Ok((id, _))) = opening.as_mut().poll(&mut idle) else {
                panic!("the stream opens");
            };
            opened = Some(id);
        });
        let id = opened.unwrap();
        writing.woken_by("a failed end", || {
            let trailers = Fields::try_from_pairs([("x-checksum", "1")]).unwrap();
            let end = End::with_trailers(trailers);
            assert!(matches!(
                driver.send_end(id, end),
                Err(Error::Send(SendError::DeclaredSize))
            ));
        });
        writing.woken_by("a drain", || driver.drain(clock.now()));
        // The stream's sending is over; its answer is still to be taken.
        driver.finish(id);
        writing.idle();
        let before = writing.wakes();
        assert!(matches!(
            driver.poll_answer(id, &mut idle),
            Poll::Ready(Err(Error::Reset { .. }))
        ));
        assert!(
            writing.wakes() > before,
            "the retirement did not wake the writer"
        );
        let poll = writing
            .future
            .as_mut()
            .poll(&mut Context::from_waker(&writing.waker));
        assert!(matches!(poll, Poll::Ready(Ok(()))));
    }

    #[test]
    fn a_request_head_that_cannot_be_encoded_opens_no_stream() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let never = Cancellation::never();
        let head = RequestMetadata::new(Method::GET);
        let result = block_on(driver.open(&head, None, true, &never)).err();
        assert!(
            matches!(result, Some(Error::Send(SendError::Invalid(_)))),
            "{result:?}"
        );
        assert!(is_idle(&driver));
    }

    // Data sent after the request's end is refused at once, rather than
    // waiting for credit a stream that sends no more is never given, and
    // leaves the stream to receive its response.
    #[test]
    fn data_after_the_requests_end_is_refused_at_once() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let never = Cancellation::never();
        let head = request(Method::POST, "/");
        let (id, _) = block_on(driver.open(&head, None, false, &never)).unwrap();
        let mut buffer = BufferList::new();
        buffer.extend(b"ab");
        block_on(driver.send(id, &mut buffer, Some(End::new()), &never)).unwrap();
        buffer.extend(b"cd");
        let mut sending = pin!(driver.send(id, &mut buffer, None, &never));
        let mut idle = Context::from_waker(Waker::noop());
        let poll = sending.as_mut().poll(&mut idle);
        assert!(
            matches!(poll, Poll::Ready(Err(Error::Send(SendError::Closed)))),
            "{poll:?}"
        );
        assert_eq!(frame_count(&driver, FrameType::RST_STREAM, id), 0);
    }

    #[test]
    fn data_ending_short_of_the_declared_size_resets_the_stream() {
        let clock = TestClock::new();
        let driver = driver(&clock);
        let never = Cancellation::never();
        let head = request(Method::POST, "/");
        let (id, _) = block_on(driver.open(&head, Some(3), false, &never)).unwrap();
        let mut buffer = BufferList::new();
        buffer.extend(b"ab");
        let result = block_on(driver.send(id, &mut buffer, Some(End::new()), &never));
        assert!(
            matches!(result, Err(Error::Send(SendError::DeclaredSize))),
            "{result:?}"
        );
        let mut idle = Context::from_waker(Waker::noop());
        let answer = driver.poll_answer(id, &mut idle);
        assert!(
            matches!(
                answer,
                Poll::Ready(Err(Error::Reset {
                    code: ErrorCode::INTERNAL_ERROR,
                    remote: false
                }))
            ),
            "{answer:?}"
        );
    }

    // Move what the client's connection has written to the origin.
    fn deliver(driver: &Driver, origin: &mut Origin) {
        let bytes: Vec<u8> = {
            let mut state = driver.lock();
            let output = state.connection.output();
            let bytes = output.segments().flatten().copied().collect();
            output.clear();
            bytes
        };
        origin.to_origin.push(&bytes);
        origin.poll(&mut Context::from_waker(Waker::noop()));
    }

    // Frames for streams whose answers were discarded before the writer
    // noted it, whose entries are gone while the connection still has them
    // open, are ignored, and the data's credit returns to the connection:
    // on one, an interim response, the response, data, credit and trailers;
    // on the other, the response and a reset.
    #[test]
    fn frames_for_streams_discarded_before_the_writer_noted_them_are_ignored() {
        let clock = TestClock::new();
        // A connection window of the protocol's initial size, whose credit
        // returns at half of it.
        let options = Options {
            connection_window_size: 65_535,
            ..Options::default()
        };
        let driver = Driver::new(Role::Client, options, clock.now(), &Cancellation::never());
        let mut origin = Origin::new(Options::default());
        let never = Cancellation::never();
        let get = request(Method::GET, "/");
        let (answered, _) = block_on(driver.open(&get, None, true, &never)).unwrap();
        let (reset, _) = block_on(driver.open(&get, None, true, &never)).unwrap();
        deliver(&driver, &mut origin);
        assert!(origin.requested(answered) && origin.requested(reset));
        for id in [answered, reset] {
            driver.finish(id);
            driver.discard(id);
        }
        assert!(is_idle(&driver));
        let hints = ResponseMetadata::new(Status::EARLY_HINTS);
        let ok = ResponseMetadata::new(Status::OK);
        let connection = &mut origin.connection;
        connection.respond(answered, &hints, None, false).unwrap();
        connection.respond(answered, &ok, None, false).unwrap();
        let mut rest = 40_000;
        while rest != 0 {
            rest -= connection
                .send_data_exact(answered, rest, false, |list, size| {
                    list.extend(&vec![0; size]);
                    true
                })
                .unwrap();
        }
        connection.respond(reset, &ok, None, false).unwrap();
        origin.flush();
        origin.to_client.push(&frame::window_update(answered, 100));
        let trailers = Fields::try_from_pairs([("x-checksum", "1")]).unwrap();
        origin.connection.trailers(answered, &trailers).unwrap();
        origin.connection.cancel(reset, ErrorCode::CANCEL);
        origin.flush();
        let mut input = StreamBuffer::new();
        input.extend(
            &origin
                .to_client
                .take(&mut Context::from_waker(Waker::noop())),
        );
        driver.receive(&mut input, clock.now()).unwrap();
        assert!(is_idle(&driver));
        let updates = frame_count(&driver, FrameType::WINDOW_UPDATE, StreamId::ZERO);
        assert_eq!(updates, 1);
        assert!(driver.error().is_none());
    }
}

#[test]
fn drivers_and_connections_are_send_and_sync() {
    fn is_send_and_sync<T: Send + Sync>() {}
    is_send_and_sync::<Driver>();
    is_send_and_sync::<Connection>();
}

// Counts its wakes.
#[derive(Default)]
struct WakeCount(AtomicUsize);

impl std::task::Wake for WakeCount {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

// A writer polled on its own, counting its wakes.
struct Writing<'a, F> {
    future: Pin<&'a mut F>,
    count: Arc<WakeCount>,
    waker: Waker,
    output: Pipe,
}

impl<F: Future<Output = Result<(), Error>>> Writing<'_, F> {
    // Poll the writer until it waits, taking what it wrote.
    fn idle(&mut self) -> Vec<u8> {
        let poll = self
            .future
            .as_mut()
            .poll(&mut Context::from_waker(&self.waker));
        assert!(poll.is_pending(), "the writer waits");
        self.output.take(&mut Context::from_waker(Waker::noop()))
    }

    fn wakes(&self) -> usize {
        self.count.0.load(Ordering::SeqCst)
    }

    // Run `change`, which must wake the writer, which must then write.
    fn woken_by(&mut self, what: &str, change: impl FnOnce()) {
        let before = self.wakes();
        change();
        assert!(self.wakes() > before, "{what} did not wake the writer");
        assert!(!self.idle().is_empty(), "{what} wrote nothing");
    }
}

// A server with two accepted requests, from the peer, and its writer.
fn accepted(driver: &Driver, peer: &mut Peer, clock: &TestClock) -> (StreamId, StreamId) {
    let first = peer.open("/", None, true);
    let second = peer.open("/", None, true);
    let (mut reader, _) = pipes(peer);
    let mut input = StreamBuffer::new();
    let never = Cancellation::never();
    let mut reading = pin!(driver.read(&mut reader, &mut input, clock, &never));
    let mut idle = Context::from_waker(Waker::noop());
    assert!(reading.as_mut().poll(&mut idle).is_pending());
    for id in [first, second] {
        let Poll::Ready(Some(incoming)) = driver.poll_accept(&mut idle) else {
            panic!("a request is accepted");
        };
        assert_eq!(incoming.stream, id);
    }
    (first, second)
}

// A writer that found nothing to write is woken by each change to its
// output made from outside it: an interim response, a response, a finish
// that resets an unanswered stream, and a drain. Each wake finds output.
#[test]
fn an_idle_writer_is_woken_by_each_change_to_its_output() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let (answered, unanswered) = accepted(&driver, &mut peer, &clock);
    let never = Cancellation::never();
    let (_, mut writer) = pipes(&peer);
    let count = Arc::new(WakeCount::default());
    let mut writing = Writing {
        future: pin!(driver.write(&mut writer, &never)),
        waker: Waker::from(count.clone()),
        count,
        output: peer.to_peer.clone(),
    };
    writing.idle();
    writing.woken_by("an interim response", || {
        let hints = ResponseMetadata::new(Status::EARLY_HINTS);
        driver.send_interim(answered, &hints).unwrap();
    });
    writing.woken_by("a response", || {
        let response = Response::new(Status::OK, BufferedBody::new([b"ok".to_vec()]));
        block_on(driver.send_response(answered, response, &never)).unwrap();
    });
    writing.woken_by("a finish", || driver.finish(unanswered));
    writing.woken_by("a drain", || driver.drain(clock.now()));
}

// A body of `count` chunks, which the test gives, saying how much the next
// one is when `known`.
#[derive(Clone)]
struct Given {
    giving: Arc<Mutex<Giving>>,
    known: bool,
}

struct Giving {
    chunks: VecDeque<Vec<u8>>,
    // The chunks still to read.
    count: usize,
    waker: Option<Waker>,
}

impl Given {
    fn new(count: usize, known: bool) -> Self {
        let giving = Giving {
            chunks: VecDeque::new(),
            count,
            waker: None,
        };
        Self {
            giving: Arc::new(Mutex::new(giving)),
            known,
        }
    }

    fn give(&self, chunk: &[u8]) {
        let mut giving = lock(&self.giving);
        giving.chunks.push_back(chunk.to_vec());
        if let Some(waker) = giving.waker.take() {
            waker.wake();
        }
    }
}

impl ReadableBody for Given {
    type Error = BodyError;

    fn close(&mut self, _: Option<Self::Error>) {}

    fn available(&self) -> Available {
        let giving = lock(&self.giving);
        match giving.chunks.front() {
            Some(chunk) if self.known && giving.count == 1 => Available::last(chunk.len()),
            Some(chunk) if self.known => Available::more(chunk.len()),
            _ => Available::UNKNOWN,
        }
    }

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        _: &Cancellation,
    ) -> Result<Read, Self::Error> {
        poll_fn(|context| match self.try_read(buffer, limit) {
            Ok(Some(read)) => Poll::Ready(Ok(read)),
            Ok(_) => {
                lock(&self.giving).waker = Some(context.waker().clone());
                Poll::Pending
            }
            Err(error) => Poll::Ready(Err(error)),
        })
        .await
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Self::Error> {
        let mut giving = lock(&self.giving);
        // Asked only whether it has ended, it says it has not.
        if limit == 0 {
            return Ok(None);
        }
        let Some(chunk) = giving.chunks.pop_front() else {
            return Ok(None);
        };
        giving.count -= 1;
        buffer.extend(&chunk);
        Ok(Some(if giving.count == 0 {
            Read::last(chunk.len(), None)
        } else {
            Read::more(chunk.len())
        }))
    }
}

// A body's data sent after the writer went idle again wakes it: a frame
// whose size the body said, written under the lock, after the sender
// yielded; and data the body gave while the sender waited to read it.
#[test]
fn data_sent_after_the_head_wakes_an_idle_writer() {
    for known in [true, false] {
        let clock = TestClock::new();
        let driver = server(Options::default(), &clock);
        let mut peer = Peer::new(Options::default());
        let (id, _) = accepted(&driver, &mut peer, &clock);
        let never = Cancellation::never();
        let (_, mut writer) = pipes(&peer);
        let count = Arc::new(WakeCount::default());
        let mut writing = Writing {
            future: pin!(driver.write(&mut writer, &never)),
            waker: Waker::from(count.clone()),
            count,
            output: peer.to_peer.clone(),
        };
        writing.idle();
        let body = Given::new(2, known);
        if known {
            body.give(b"early");
            body.give(b"later");
        } else {
            body.give(b"early");
        }
        let response = Response::new(Status::OK, body.clone());
        let mut sending = pin!(driver.send_response(id, response, &never));
        let mut idle = Context::from_waker(Waker::noop());
        writing.woken_by("the head", || {
            assert!(sending.as_mut().poll(&mut idle).is_pending());
        });
        if !known {
            // The sender waits for the body's next chunk.
            assert!(sending.as_mut().poll(&mut idle).is_pending());
            assert!(lock(&body.giving).waker.is_some());
        }
        writing.woken_by("the data", || {
            if !known {
                body.give(b"later");
            }
            let poll = sending.as_mut().poll(&mut idle);
            assert!(matches!(poll, Poll::Ready(Ok(()))));
        });
    }
}

// A body that gives a chunk, then panics reading the next, each time after
// saying how much it gives.
struct Panicking {
    gave: bool,
}

impl ReadableBody for Panicking {
    type Error = BodyError;

    fn close(&mut self, _: Option<Self::Error>) {}

    fn available(&self) -> Available {
        Available::more(4)
    }

    // Its size is always known, so it is only read in place.
    async fn read(
        &mut self,
        _: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, Self::Error> {
        unreachable!("the body is read in place")
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Self::Error> {
        // Asked only whether it has ended, it says it has not.
        if limit == 0 {
            return Ok(None);
        }
        assert!(!self.gave, "the body's read");
        self.gave = true;
        buffer.extend(b"data");
        Ok(Some(Read::more(4)))
    }
}

// A body's read that panics resets its stream, and the reset wakes the
// writer, idle since the body's first chunk, as the panic continues.
#[test]
fn a_body_panicking_wakes_the_writer_with_its_reset() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let (id, _) = accepted(&driver, &mut peer, &clock);
    let never = Cancellation::never();
    let (_, mut writer) = pipes(&peer);
    let count = Arc::new(WakeCount::default());
    let mut writing = Writing {
        future: pin!(driver.write(&mut writer, &never)),
        waker: Waker::from(count.clone()),
        count,
        output: peer.to_peer.clone(),
    };
    writing.idle();
    let response = Response::new(Status::OK, Panicking { gave: false });
    let mut sending = pin!(driver.send_response(id, response, &never));
    let mut idle = Context::from_waker(Waker::noop());
    writing.woken_by("the head and a chunk", || {
        assert!(sending.as_mut().poll(&mut idle).is_pending());
    });
    writing.woken_by("a panicking body", || {
        let polled = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            sending.as_mut().poll(&mut idle)
        }));
        assert!(polled.is_err());
    });
}
