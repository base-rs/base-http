// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A server receiving DATA frames of 64 KiB, which it allows, reads each into
//! storage it already has once warm, rather than a heap block of its own for
//! each. The counting allocator is the whole process's, so this is its own
//! target; it counts the large allocations of the thread the server runs on,
//! the test's, while the peer runs on another.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    future::{Future, poll_fn},
    io,
    pin::pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll, Waker},
    time::Instant,
};

use base_buffer::{BufferList, StreamBuffer};
use base_endpoint::stream::{ReadableStream, WritableStream};
use base_http::{
    Authority, Method, Path, RequestMetadata, Response, Scheme, Status,
    body::{EmptyBody, ReadableBody},
};
use base_http2::{Connection, Driver, Event, Options, Role};
use base_scheduler::{Cancellation, Clock, OperationResult};
use futures_lite::future::block_on;

// An allocation at least this large: a heap block for a frame larger than
// the input's slots, rather than the small blocks of a request's bookkeeping.
const LARGE_SIZE: usize = 32 << 10;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static LARGE_COUNT: Cell<usize> = const { Cell::new(0) };
}

// Counts this thread's large allocations while it counts, so that the peer's
// and other tests' do not disturb the count.
struct Counting;

fn note(size: usize) {
    if size >= LARGE_SIZE && COUNTING.with(Cell::get) {
        LARGE_COUNT.with(|count| count.set(count.get() + 1));
    }
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        note(size);
        unsafe { System.realloc(pointer, layout, size) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap()
}

// One direction of an in-memory transport, shared by the threads at its ends.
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
    ) -> impl Future<Output = OperationResult<usize>> + Send {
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
    async fn write(&mut self, buffer: &[u8], _: &Cancellation) -> OperationResult<usize> {
        self.push(buffer);
        Ok(buffer.len())
    }

    async fn flush(&mut self, _: &Cancellation) -> OperationResult<()> {
        Ok(())
    }

    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// A clock whose deadlines never come: the test ends well within them.
struct Never;

impl Clock for Never {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep_until(
        &self,
        _: Instant,
        _: &Cancellation,
    ) -> impl Future<Output = OperationResult<()>> + Send {
        std::future::pending()
    }
}

const FRAME_SIZE: usize = 1 << 16;

// The frames read before the count begins, which build the input's storage.
// Under Miri, which checks the counting allocator, a few frames still build
// and use both of the input's pools, at a cost Miri can bear, but are too few
// to tell the pools from a heap block for each frame.
const WARM_FRAME_COUNT: usize = if cfg!(miri) { 2 } else { 16 };

const FRAME_COUNT: usize = if cfg!(miri) { 6 } else { 64 };

// A client sending one request whose body is `FRAME_COUNT` frames of 64 KiB,
// as its credit allows, until the response ends.
fn peer(to_server: Pipe, to_peer: Pipe) {
    let mut connection = Connection::new(Role::Client, Options::default(), Instant::now());
    let mut input = StreamBuffer::new();
    let payload = vec![7; FRAME_SIZE];
    let mut stream = None;
    let mut sent_count = 0;
    let mut ended = false;
    block_on(poll_fn(|context| {
        loop {
            let bytes = to_peer.take(context);
            input.extend(&bytes);
            connection.receive(&mut input, Instant::now()).unwrap();
            while let Some(event) = connection.poll_event() {
                match event {
                    // The server's settings allow frames of 64 KiB.
                    Event::Settings if stream.is_none() => {
                        let mut head = RequestMetadata::new(Method::POST);
                        head.scheme = Some(Scheme::HTTPS);
                        head.authority = Some(Authority::from("example.com"));
                        head.path = Some(Path::from("/"));
                        let size = (FRAME_COUNT * FRAME_SIZE) as u64;
                        stream = Some(connection.open(&head, Some(size), false).unwrap());
                    }
                    Event::Response {
                        end_stream: true, ..
                    } => ended = true,
                    _ => {}
                }
            }
            if let Some(id) = stream {
                while sent_count < FRAME_COUNT && connection.send_capacity(id) >= FRAME_SIZE {
                    sent_count += 1;
                    let end_stream = sent_count == FRAME_COUNT;
                    let sent = connection
                        .send_data_exact(id, FRAME_SIZE, end_stream, |list, size| {
                            list.extend(&payload[..size]);
                            true
                        })
                        .unwrap();
                    assert_eq!(sent, FRAME_SIZE);
                }
            }
            let output = connection.output();
            // The output is copied a segment at a time, which Miri copies at
            // once, rather than a byte at a time, which it interprets byte by
            // byte.
            let mut bytes = Vec::with_capacity(output.len());
            for segment in output.segments() {
                bytes.extend_from_slice(segment);
            }
            output.clear();
            if bytes.is_empty() {
                break;
            }
            to_server.push(&bytes);
        }
        if ended {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }));
    to_server.close();
}

// Read the request's body, counting large allocations once it has had
// `WARM_FRAME_COUNT` frames, and answer it once it ends.
async fn sink(driver: &Driver, incoming: base_http2::Incoming) -> usize {
    let mut body = incoming.request.body;
    let mut buffer = BufferList::new();
    let mut size = 0;
    loop {
        let read = body
            .read(&mut buffer, usize::MAX, &incoming.cancellation)
            .await
            .unwrap();
        size += buffer.len();
        buffer.clear();
        if size >= WARM_FRAME_COUNT * FRAME_SIZE {
            COUNTING.with(|counting| counting.set(true));
        }
        if read.end.is_some() {
            break;
        }
    }
    COUNTING.with(|counting| counting.set(false));
    let response = Response::new(Status::OK, EmptyBody);
    driver
        .send_response(incoming.stream, response, &incoming.cancellation)
        .await
        .unwrap();
    driver.finish(incoming.stream);
    size
}

#[test]
fn frames_of_64_kib_are_read_without_a_large_allocation_each_once_warm() {
    let (to_server, to_peer) = (Pipe::default(), Pipe::default());
    let peer = std::thread::spawn({
        let (to_server, to_peer) = (to_server.clone(), to_peer.clone());
        move || peer(to_server, to_peer)
    });
    let options = Options {
        frame_size_limit: FRAME_SIZE as u32,
        ..Options::default()
    };
    let driver = Driver::new(
        Role::Server,
        options,
        Instant::now(),
        &Cancellation::never(),
    );
    let never = Cancellation::never();
    let (mut reader, mut writer) = (to_server, to_peer.clone());
    let mut input = StreamBuffer::new();
    let mut reading = pin!(driver.read(&mut reader, &mut input, &Never, &never));
    let mut writing = pin!(driver.write(&mut writer, &never));
    let mut exchange = None;
    let mut received = None;
    let (mut read, mut written) = (None, None);
    block_on(poll_fn(|context| {
        loop {
            if read.is_none()
                && let Poll::Ready(result) = reading.as_mut().poll(context)
            {
                read = Some(result);
            }
            if exchange.is_none()
                && let Poll::Ready(Some(incoming)) = driver.poll_accept(context)
            {
                exchange = Some(Box::pin(sink(&driver, incoming)));
            }
            if received.is_none()
                && let Some(sinking) = &mut exchange
                && let Poll::Ready(size) = sinking.as_mut().poll(context)
            {
                received = Some(size);
            }
            if written.is_none()
                && let Poll::Ready(result) = writing.as_mut().poll(context)
            {
                written = Some(result);
                continue;
            }
            break;
        }
        if written.is_some() && read.is_some() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }));
    peer.join().unwrap();
    assert!(matches!(read, Some(Ok(()))), "{read:?}");
    assert!(matches!(written, Some(Ok(()))), "{written:?}");
    assert_eq!(received, Some(FRAME_COUNT * FRAME_SIZE));
    // Each frame after the warm ones was read into a slot of the input's
    // pool for large frames, rather than a heap block of its own.
    assert_eq!(LARGE_COUNT.with(Cell::get), 0);
}
