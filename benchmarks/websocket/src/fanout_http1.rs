// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Sending each connection's frame through base-http1's imperative body
//! writer, with `FANOUT_VIA=http1`, fixed framing, which sends the body's
//! segments alone, as an upgraded connection's raw framing does, or
//! `FANOUT_VIA=http1-chunked`, chunked framing; and the writes, slices and
//! writes of more than the writer's 6 inline slices that it made, counted.

use std::{
    future::Future,
    hint::black_box,
    io::IoSlice,
    os::fd::{AsRawFd, RawFd},
    pin::pin,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll, Waker},
};

use base_endpoint::stream::WritableStream;
use base_http::{Method, RequestMetadata, body::BufferList};
use base_http1::RequestWriter;
use base_scheduler::{Cancellation, OperationResult};

// Plain loads and stores, the benchmark being single-threaded.
pub static WRITES: AtomicU64 = AtomicU64::new(0);
pub static SLICES: AtomicU64 = AtomicU64::new(0);
pub static SPILLS: AtomicU64 = AtomicU64::new(0);
pub static MOST_SLICES: AtomicU64 = AtomicU64::new(0);

#[inline]
fn add(counter: &AtomicU64, value: u64) {
    counter.store(counter.load(Ordering::Relaxed) + value, Ordering::Relaxed);
}

/// The path frames take: `gathered`, one vectored write of the buffer's
/// segments, or through base-http1's writer.
pub fn via() -> String {
    std::env::var("FANOUT_VIA")
        .ok()
        .filter(|via| !via.is_empty())
        .unwrap_or_else(|| "gathered".into())
}

/// A writer for each of `recipients` connections, when frames go through
/// base-http1's writer, and none otherwise.
pub fn writers(recipients: usize, write: bool) -> Vec<RequestWriter<Sink>> {
    match via().as_str() {
        "gathered" => Vec::new(),
        via @ ("http1" | "http1-chunked") => (0..recipients)
            .map(|_| writer(via == "http1-chunked", write))
            .collect(),
        other => panic!("unknown FANOUT_VIA {other}"),
    }
}

/// A connection's transport for base-http1's writer: it takes every write
/// at once, written to `/dev/null` with `writev` when asked, as the gathered
/// path's are, and counts each write's slices.
pub struct Sink {
    fd: Option<RawFd>,
}

impl WritableStream for Sink {
    async fn write(&mut self, buffer: &[u8], _: &Cancellation) -> OperationResult<usize> {
        self.write_vectored(&[IoSlice::new(buffer)], &Cancellation::never())
            .await
    }

    async fn write_vectored(
        &mut self,
        buffers: &[IoSlice<'_>],
        _: &Cancellation,
    ) -> OperationResult<usize> {
        let count = buffers.len() as u64;
        add(&WRITES, 1);
        add(&SLICES, count);
        if count > 6 {
            add(&SPILLS, 1);
        }
        if count > MOST_SLICES.load(Ordering::Relaxed) {
            MOST_SLICES.store(count, Ordering::Relaxed);
        }
        let length = buffers.iter().map(|buffer| buffer.len()).sum::<usize>();
        match self.fd {
            Some(fd) => {
                // SAFETY: `IoSlice` is ABI-compatible with `iovec`, and the
                // slices are live.
                let written = unsafe {
                    libc::writev(
                        fd,
                        buffers.as_ptr().cast::<libc::iovec>(),
                        count as libc::c_int,
                    )
                };
                assert_eq!(written, length as isize);
            }
            None => {
                black_box(buffers);
            }
        }
        Ok(length)
    }

    async fn flush(&mut self, _: &Cancellation) -> OperationResult<()> {
        Ok(())
    }

    async fn close(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// A request writer with its head sent, whose body has fixed framing far
// longer than any run sends, or chunked framing.
fn writer(chunked: bool, write: bool) -> RequestWriter<Sink> {
    let fd = write.then(|| {
        let file = std::fs::File::create("/dev/null").expect("/dev/null");
        let fd = file.as_raw_fd();
        std::mem::forget(file);
        fd
    });
    let mut writer = RequestWriter::new(Sink { fd });
    let mut metadata = RequestMetadata::new(Method::POST);
    metadata.path = Some("/".into());
    metadata.authority = Some("example".into());
    metadata.content_length = (!chunked).then_some(1 << 62);
    now(writer.begin_request(&metadata, &Cancellation::never())).expect("the head");
    // The head's write is not one of the frames'.
    for counter in [&WRITES, &SLICES, &SPILLS, &MOST_SLICES] {
        counter.store(0, Ordering::Relaxed);
    }
    writer
}

/// Send the buffer's frame through base-http1's writer, which advances past
/// it, and clear the buffer, as the gathered path does, returning its
/// length.
#[inline]
pub fn send(writer: &mut RequestWriter<Sink>, buffer: &mut BufferList) -> usize {
    let length = buffer.len();
    now(writer.write(buffer, None, &Cancellation::never())).expect("a write");
    buffer.clear();
    length
}

// Run a future that never waits, as every write to a `Sink` completes at
// once, without an executor.
#[inline]
fn now<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("a sink's write never waits"),
    }
}
