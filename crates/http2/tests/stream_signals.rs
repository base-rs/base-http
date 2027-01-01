// Released under the MIT License.
// Copyright, 2027, by Samuel Williams.

//! A server renews a retired stream's signal for a new stream, once its
//! handler has let it go, rather than allocate a new child of the
//! connection's. The counting allocator is the whole process's, so this is its
//! own target; it counts only while it runs a connection's requests one after
//! another on the test's thread, peer and server alike, so that two runs that
//! differ only in what the handler keeps differ in allocations only by the
//! signals the server makes and the lists that hold them.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    future::{Future, poll_fn},
    io,
    pin::pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Poll, Waker},
    time::Instant,
};

use base_buffer::StreamBuffer;
use base_endpoint::stream::{ReadableStream, WritableStream};
use base_http::{
    Authority, Method, Path, RequestMetadata, Response, Scheme, Status, body::EmptyBody,
};
use base_http2::{Connection, Driver, Event, Options, Role};
use base_scheduler::{Cancellation, Clock, OperationResult};
use futures_lite::future::block_on;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCATION_COUNT: Cell<usize> = const { Cell::new(0) };
}

// Counts this thread's allocations while it counts, so that other tests' do
// not disturb the count.
struct Counting;

fn note() {
    if COUNTING.with(Cell::get) {
        ALLOCATION_COUNT.with(|count| count.set(count.get() + 1));
    }
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note();
        unsafe { System.alloc(layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        note();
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

// One direction of an in-memory transport.
#[derive(Clone, Default)]
struct Pipe(Arc<Mutex<PipeState>>);

#[derive(Default)]
struct PipeState {
    bytes: Vec<u8>,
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

    fn take(&self) -> Vec<u8> {
        std::mem::take(&mut lock(&self.0).bytes)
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
            if state.bytes.is_empty() {
                state.waker = Some(context.waker().clone());
                return Poll::Pending;
            }
            let size = buffer.len().min(state.bytes.len());
            buffer[..size].copy_from_slice(&state.bytes[..size]);
            state.bytes.drain(..size);
            Poll::Ready(Ok(size))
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

// The requests run before the count begins, and those it counts.
const WARM_COUNT: usize = 8;
const COUNTED_COUNT: usize = 32;

// Run a connection's requests one after another, each answered with an empty
// response as soon as it is accepted, and return the allocations of the
// counted ones. If `keep`, each handler keeps its stream's signal for good.
fn run(keep: bool) -> usize {
    let (to_server, to_peer) = (Pipe::default(), Pipe::default());
    let mut peer = Connection::new(Role::Client, Options::default(), Instant::now());
    let mut peer_input = StreamBuffer::new();
    let connection = Cancellation::new();
    let driver = Driver::new(
        Role::Server,
        Options::default(),
        Instant::now(),
        &connection,
    );
    let never = Cancellation::never();
    let (mut reader, mut writer) = (to_server.clone(), to_peer.clone());
    let mut input = StreamBuffer::new();
    let mut reading = pin!(driver.read(&mut reader, &mut input, &Never, &never));
    let mut writing = pin!(driver.write(&mut writer, &never));
    let mut held = Vec::with_capacity(WARM_COUNT + COUNTED_COUNT);
    let (mut opened, mut ended) = (0, 0);
    ALLOCATION_COUNT.with(|count| count.set(0));
    block_on(poll_fn(|context| {
        loop {
            // The peer: each response's end lets it open the next request.
            peer_input.extend(&to_peer.take());
            peer.receive(&mut peer_input, Instant::now()).unwrap();
            while let Some(event) = peer.poll_event() {
                if let Event::Response {
                    end_stream: true, ..
                } = event
                {
                    ended += 1;
                }
            }
            COUNTING.with(|counting| {
                counting.set((WARM_COUNT..WARM_COUNT + COUNTED_COUNT).contains(&ended))
            });
            if opened == ended && opened < WARM_COUNT + COUNTED_COUNT {
                let mut head = RequestMetadata::new(Method::GET);
                head.scheme = Some(Scheme::HTTPS);
                head.authority = Some(Authority::from("example.com"));
                head.path = Some(Path::from("/"));
                peer.open(&head, None, true).unwrap();
                opened += 1;
            }
            let output = peer.output();
            let bytes: Vec<u8> = output.segments().flatten().copied().collect();
            output.clear();
            to_server.push(&bytes);
            // The server.
            let mut progress = !bytes.is_empty();
            if let Poll::Ready(result) = reading.as_mut().poll(context) {
                panic!("the reader ended: {result:?}");
            }
            if let Poll::Ready(Some(incoming)) = driver.poll_accept(context) {
                progress = true;
                if keep {
                    held.push(incoming.cancellation.clone());
                }
                let response = Response::new(Status::OK, EmptyBody);
                block_on(driver.send_response(incoming.stream, response, &never)).unwrap();
                driver.finish(incoming.stream);
            }
            if let Poll::Ready(result) = writing.as_mut().poll(context) {
                panic!("the writer ended: {result:?}");
            }
            if ended == WARM_COUNT + COUNTED_COUNT {
                return Poll::Ready(());
            }
            if !progress && to_peer.0.lock().unwrap().bytes.is_empty() {
                return Poll::Pending;
            }
        }
    }));
    COUNTING.with(|counting| counting.set(false));
    drop(held);
    ALLOCATION_COUNT.with(Cell::get)
}

#[test]
fn a_new_stream_renews_a_retired_streams_signal_rather_than_allocate() {
    let renewed = run(false);
    let new = run(true);
    // Each stream whose signal a handler kept made a new child, one
    // allocation of its node, and the lists holding the kept signals grew;
    // the others renewed a spare. So renewing saves at least one allocation
    // a request against handlers that keep every signal.
    assert!(
        new >= renewed + COUNTED_COUNT,
        "{COUNTED_COUNT} requests allocated {renewed} times renewing spares and {new} times making new children"
    );
}
