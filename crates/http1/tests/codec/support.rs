// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_endpoint::stream::{ReadableStream, WritableStream};
use base_http::{
    Fields,
    body::{BufferList, End, ReadableBody},
};
use base_http1::{Error, Exchange, RequestReader, ResponseReader, ResponseWriter};
use base_scheduler::{Cancellation, OperationResult};
use futures_lite::future::block_on;
use std::{
    collections::VecDeque,
    future::poll_fn,
    io,
    sync::{Arc, Mutex},
    task::Poll,
};

pub const GET: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n";
pub const HEAD: &[u8] = b"HEAD / HTTP/1.1\r\nHost: x\r\n\r\n";

/// Delivers `bytes` in reads of at most `step` bytes, then ends cleanly or, when `fail` is set, fails.
pub struct Input {
    pub bytes: &'static [u8],
    pub step: usize,
    pub fail: bool,
}

impl ReadableStream for Input {
    async fn read_into(
        &mut self,
        buffer: &mut [u8],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        cancellation.check()?;
        Ok(self.try_read_into(buffer)?)
    }
    fn try_read_into(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.bytes.is_empty() && self.fail {
            return Err(io::ErrorKind::ConnectionReset.into());
        }
        let n = self.bytes.len().min(buffer.len()).min(self.step);
        buffer[..n].copy_from_slice(&self.bytes[..n]);
        self.bytes = &self.bytes[n..];
        Ok(n)
    }
    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Delivers each queued segment in one read and waits while none is queued, so
/// a test can leave a read pending at a chosen position. A pending read is
/// never woken; tests poll it explicitly.
#[derive(Clone, Default)]
pub struct Segments(Arc<Mutex<VecDeque<&'static [u8]>>>);

impl Segments {
    pub fn push(&self, segment: &'static [u8]) {
        self.0.lock().unwrap().push_back(segment);
    }
}

impl ReadableStream for Segments {
    async fn read_into(
        &mut self,
        buffer: &mut [u8],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        poll_fn(|_| {
            if let Err(cancelled) = cancellation.check() {
                return Poll::Ready(Err(cancelled.into()));
            }
            match self.try_read_into(buffer) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => Poll::Pending,
                result => Poll::Ready(result.map_err(Into::into)),
            }
        })
        .await
    }
    fn try_read_into(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let mut queue = self.0.lock().unwrap();
        let Some(segment) = queue.front_mut() else {
            return Err(io::ErrorKind::WouldBlock.into());
        };
        let n = segment.len().min(buffer.len());
        buffer[..n].copy_from_slice(&segment[..n]);
        *segment = &segment[n..];
        if segment.is_empty() {
            queue.pop_front();
        }
        Ok(n)
    }
    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Records written bytes, refusing every write when `fail` is set and every flush when `fail_flush` is set.
pub struct Output {
    pub bytes: Arc<Mutex<Vec<u8>>>,
    pub fail: bool,
    pub fail_flush: bool,
}

impl WritableStream for Output {
    async fn write(&mut self, bytes: &[u8], cancellation: &Cancellation) -> OperationResult<usize> {
        cancellation.check()?;
        if self.fail {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
        }
        self.bytes.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    // One transfer of the slices' bytes, as `writev` makes.
    async fn write_vectored(
        &mut self,
        slices: &[io::IoSlice<'_>],
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        let bytes: Vec<u8> = slices
            .iter()
            .flat_map(|slice| slice.iter().copied())
            .collect();
        self.write(&bytes, cancellation).await
    }
    async fn flush(&mut self, cancellation: &Cancellation) -> OperationResult<()> {
        cancellation.check()?;
        if self.fail_flush {
            return Err(io::Error::from(io::ErrorKind::TimedOut).into());
        }
        Ok(())
    }
    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn input(bytes: &'static [u8], step: usize) -> Input {
    Input {
        bytes,
        step,
        fail: false,
    }
}

pub fn failing_input(bytes: &'static [u8]) -> Input {
    Input {
        bytes,
        step: usize::MAX,
        fail: true,
    }
}

pub fn reader(bytes: &'static [u8], step: usize) -> RequestReader<Input> {
    RequestReader::new(input(bytes, step), Default::default()).unwrap()
}

pub fn response_reader(bytes: &'static [u8], step: usize) -> ResponseReader<Input> {
    ResponseReader::new(input(bytes, step), Default::default()).unwrap()
}

pub fn exchange(bytes: &'static [u8]) -> Exchange {
    block_on(reader(bytes, usize::MAX).read_request(&Cancellation::never()))
        .unwrap()
        .unwrap()
        .1
}

pub fn output() -> (ResponseWriter<Output>, Arc<Mutex<Vec<u8>>>) {
    let bytes = Arc::new(Mutex::new(Vec::new()));
    let writer = ResponseWriter::new(Output {
        bytes: bytes.clone(),
        fail: false,
        fail_flush: false,
    });
    (writer, bytes)
}

pub fn failing_output() -> ResponseWriter<Output> {
    ResponseWriter::new(Output {
        bytes: Default::default(),
        fail: true,
        fail_flush: false,
    })
}

pub fn unflushable_output() -> (ResponseWriter<Output>, Arc<Mutex<Vec<u8>>>) {
    let bytes = Arc::new(Mutex::new(Vec::new()));
    let writer = ResponseWriter::new(Output {
        bytes: bytes.clone(),
        fail: false,
        fail_flush: true,
    });
    (writer, bytes)
}

pub fn unsupported<T>() -> OperationResult<T> {
    Err(io::Error::from(io::ErrorKind::Unsupported).into())
}

pub fn is_io(result: Result<impl Sized, Error>, kind: io::ErrorKind) -> bool {
    matches!(result, Err(Error::Io(error)) if error.kind() == kind)
}

pub fn is_invalid(result: Result<impl Sized, Error>, reason: &str) -> bool {
    matches!(result, Err(Error::Invalid(r)) if r == reason)
}

/// What a body produced when read to its end.
#[derive(Debug, Default)]
pub struct Collected {
    pub data: Vec<u8>,
    pub trailers: Option<Fields>,
    /// The number of reads that added data.
    pub reads: usize,
}

/// Read `body` to its end into `buffer`, at most `limit` bytes a read,
/// taking the data after each read, and requiring that each read adds what it
/// reports, within the limit, and adds data or ends.
pub async fn collect_into<B: ReadableBody>(
    body: &mut B,
    buffer: &mut BufferList,
    limit: usize,
    cancellation: &Cancellation,
) -> Result<Collected, B::Error> {
    let mut collected = Collected::default();
    loop {
        let next = body.read(buffer, limit, cancellation).await?;
        assert_eq!(
            buffer.len(),
            next.size,
            "a read added other than it reported"
        );
        assert!(next.size <= limit, "a read added more than its limit");
        assert!(
            next.size != 0 || next.is_end(),
            "a read added nothing and did not end"
        );
        if !buffer.is_empty() {
            collected.reads += 1;
        }
        while !buffer.is_empty() {
            let data = buffer.front().unwrap_or_default();
            collected.data.extend_from_slice(data);
            let n = data.len();
            buffer.advance(n);
        }
        if let Some(trailers) = next.end.map(End::into_trailers) {
            collected.trailers = trailers;
            return Ok(collected);
        }
    }
}

/// Read `body` to its end into a new buffer.
pub async fn collect<B: ReadableBody>(
    body: &mut B,
    cancellation: &Cancellation,
) -> Result<Collected, B::Error> {
    collect_into(body, &mut BufferList::new(), usize::MAX, cancellation).await
}
