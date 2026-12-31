// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A body's read that the same task polls again while it waits keeps the
//! waker it stored, rather than cloning a new one each time. Counting clones
//! takes a waker of raw parts, which base-http2 itself, forbidding `unsafe`,
//! cannot build, so this is its own target.

use std::{
    future::{Future, poll_fn},
    io,
    pin::pin,
    sync::atomic::{AtomicUsize, Ordering},
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
    time::Instant,
};

use base_buffer::{BufferList, StreamBuffer};
use base_endpoint::stream::ReadableStream;
use base_http::{Authority, Method, Path, RequestMetadata, Scheme, body::ReadableBody};
use base_http2::{Connection, Driver, Options, Role};
use base_scheduler::{Cancellation, Clock, OperationResult};
use futures_lite::future::block_on;

// A waker whose clones add one to the counter it points to. Waking does
// nothing: the test polls by hand.
static VTABLE: RawWakerVTable = RawWakerVTable::new(
    |data| {
        // SAFETY: `data` is the `&'static AtomicUsize` `counting` made it from.
        unsafe { &*data.cast::<AtomicUsize>() }.fetch_add(1, Ordering::Relaxed);
        RawWaker::new(data, &VTABLE)
    },
    |_| {},
    |_| {},
    |_| {},
);

fn counting(clones: &'static AtomicUsize) -> Waker {
    let data = std::ptr::from_ref(clones).cast::<()>();
    // SAFETY: The vtable's functions uphold `RawWaker`'s contract: cloning
    // returns a waker of the same data and vtable, and the others do
    // nothing, for data that lives for the whole program.
    unsafe { Waker::from_raw(RawWaker::new(data, &VTABLE)) }
}

// The clones of the test's two wakers.
static CLONES: AtomicUsize = AtomicUsize::new(0);
static OTHERS: AtomicUsize = AtomicUsize::new(0);

// Bytes for the server to read, and then nothing more, without ending.
struct Bytes(Vec<u8>);

impl ReadableStream for Bytes {
    fn read_into(
        &mut self,
        buffer: &mut [u8],
        _: &Cancellation,
    ) -> impl Future<Output = OperationResult<usize>> + Send {
        poll_fn(move |_| {
            if self.0.is_empty() {
                return Poll::Pending;
            }
            let size = buffer.len().min(self.0.len());
            buffer[..size].copy_from_slice(&self.0[..size]);
            self.0.drain(..size);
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

#[test]
fn a_read_polled_again_by_the_same_task_keeps_its_waker() {
    // A client's preface and a POST whose body has not begun.
    let mut client = Connection::new(Role::Client, Options::default(), Instant::now());
    let mut head = RequestMetadata::new(Method::POST);
    head.scheme = Some(Scheme::HTTPS);
    head.authority = Some(Authority::from("example.com"));
    head.path = Some(Path::from("/"));
    client.open(&head, None, false).unwrap();
    let output = client.output();
    let mut bytes = Vec::new();
    for segment in output.segments() {
        bytes.extend_from_slice(segment);
    }
    output.clear();

    let never = Cancellation::never();
    let driver = Driver::new(Role::Server, Options::default(), Instant::now(), &never);
    let mut reader = Bytes(bytes);
    let mut input = StreamBuffer::new();
    let mut reading = pin!(driver.read(&mut reader, &mut input, &Never, &never));
    let incoming = block_on(poll_fn(|context| {
        let _ = reading.as_mut().poll(context);
        driver
            .poll_accept(context)
            .map(|incoming| incoming.unwrap())
    }));

    let waker = counting(&CLONES);
    let mut context = Context::from_waker(&waker);
    let mut body = incoming.request.body;
    let mut buffer = BufferList::new();
    // A read that cannot be cancelled, so that the body's waker is the only
    // one it stores.
    let mut read = pin!(body.read(&mut buffer, usize::MAX, &never));
    // The first poll stores a clone of the task's waker, and the polls after
    // it keep that clone.
    assert!(read.as_mut().poll(&mut context).is_pending());
    assert_eq!(CLONES.load(Ordering::Relaxed), 1);
    for _ in 0..3 {
        assert!(read.as_mut().poll(&mut context).is_pending());
    }
    assert_eq!(CLONES.load(Ordering::Relaxed), 1);

    // A poll by another task stores a clone of that task's waker instead.
    let other = counting(&OTHERS);
    assert!(
        read.as_mut()
            .poll(&mut Context::from_waker(&other))
            .is_pending()
    );
    assert_eq!(OTHERS.load(Ordering::Relaxed), 1);
}
