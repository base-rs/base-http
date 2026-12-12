// Released under the MIT License.
// Copyright, 2019-2026, by Samuel Williams.
// Copyright, 2023, by Bruno Sutic.

//! Native HTTP bodies, following `Protocol::HTTP::Body`.
//!
//! [`ReadableBody`] combines synchronous observations and abandonment with asynchronous frame reads using explicit cancellation. I/O-backed implementations retain explicitly constructed scheduler-bound capabilities; asynchronous retirement remains with the resource or driver owner, and [`ReadableBody::close`] signals abandonment without proving retirement. Memory bodies need no scheduler. Readiness, exhaustion, total representation length and replayability have separate meanings.
//!
//! Body length describes the whole representation. It does not decrease as chunks are consumed, and a [`HeadBody`] body may report a nonzero length while emitting no data:
//!
//! ```rust
//! use base_http::body::{BufferedBody, HeadBody, ReadableBody};
//!
//! let mut body = BufferedBody::from(b"hello".to_vec());
//! assert!(body.is_ready());
//! assert_eq!(body.length(), Some(5));
//! assert_eq!(body.read_chunk().unwrap(), b"hello");
//! assert_eq!(body.length(), Some(5));
//! assert!(body.rewind());
//!
//! let head = HeadBody::for_body(&mut body);
//! assert!(head.is_empty());
//! assert_eq!(head.length(), Some(5));
//! ```
//!
//! A body is read into a [`Frame`] its caller owns and lends to each read, as Ruby's `IO#read(length, buffer)` takes a buffer, and written from one. A body reading a transport reads straight into the frame's spare room; a body holding its data gives it to the frame, which takes it without a copy, owned or as [`Shared`] bytes. Each read adds data to the frame or marks its end, with any trailers, and the last data's read marks the end when the body knows it. The caller takes the data from the frame, a segment at a time, then advances past it, and keeps the frame for the next read and the next body. Initial fields stay in the message metadata; trailers travel in the frame, which a consumer takes with [`Frame::take_trailers`].
//!
//! [`BodyReader`] and [`BodyWriter`] are bounded consumer/producer halves implementing [`ReadableBody`] and [`WritableBody`]. [`BodyReader::bounded`] applies backpressure under both a byte and a chunk limit. The writer takes data given to its frame without a copy, and copies data from the frame's own buffer. Normal write closure drains accepted data and marks the last of it as final; failure discards queued data and preserves the cause.
//!
//! ```rust
//! use base_http::body::{BodyError, BodyReader, Frame, ReadableBody, WritableBody};
//! use base_scheduler::Cancellation;
//! use futures_lite::future::{block_on, zip};
//!
//! let (mut reader, mut writer) = BodyReader::bounded(1024, 16);
//! let producer = async {
//!     let mut frame = Frame::from(b"hello".to_vec());
//!     frame.end(None);
//!     writer.write(&mut frame, &Cancellation::never()).await?;
//!     Ok::<_, BodyError>(())
//! };
//! let consumer = async {
//!     let mut frame = Frame::new();
//!     let mut bytes = Vec::new();
//!     loop {
//!         reader.read(&mut frame, &Cancellation::never()).await?;
//!         while !frame.is_empty() {
//!             let data = frame.data();
//!             bytes.extend_from_slice(data);
//!             frame.advance(data.len());
//!         }
//!         if frame.is_end() {
//!             // Forward the trailers, inspect them, or collect them.
//!             assert!(frame.take_trailers().is_none());
//!             break;
//!         }
//!     }
//!     Ok::<_, BodyError>(bytes)
//! };
//! let (sent, received) = block_on(zip(producer, consumer));
//! sent?;
//! assert_eq!(received?, b"hello");
//! # Ok::<(), BodyError>(())
//! ```
//!
//! # Polling reads alongside other I/O
//!
//! A streaming consumer, such as a server-sent events reader, often waits for the next data and for another source, such as a command channel or a timer, at the same time. The [`ReadableBody::read`] contract requires that dropping a pending read loses nothing and leaves the frame's data as it was, so create a new read for each wait and drop it when the other source wins. The next read continues at the same position. I/O-backed bodies meet this when their underlying reader is cancel-safe, as scheduler sockets and TLS streams are.
//!
//! The read future is not `Unpin`, and macros such as `futures_util::select!` require every arm to be `FusedFuture + Unpin`. Pin each read with [`std::pin::pin!`] and fuse it with `FutureExt::fuse`, and do the same for other futures which are not already fused, such as a channel's `recv()`; no custom wrapper type or allocation is needed. Combinators such as `futures_lite::future::or`, whose futures produce one output type, need neither. When the other source only needs to stop reading, a [`Cancellation`] passed to `read` is simpler still.
//!
//! ```rust
//! use base_http::body::{BodyError, BodyReader, Frame, ReadableBody, WritableBody};
//! use base_scheduler::Cancellation;
//! use futures_lite::future::block_on;
//! use futures_util::{FutureExt, StreamExt, select_biased};
//! use std::pin::pin;
//!
//! enum Command {
//!     Stop,
//! }
//!
//! // What won the race: a finished read, or the command to stop.
//! enum Step {
//!     Read(Result<(), BodyError>),
//!     Stop,
//! }
//!
//! let (mut body, mut writer) = BodyReader::bounded(1024, 16);
//! let (sender, mut commands) = futures_channel::mpsc::unbounded();
//! let never = Cancellation::never();
//! let mut frame = Frame::new();
//! block_on(async {
//!     writer.write_all(b"event", &never).await?;
//!     let mut received = Vec::new();
//!     loop {
//!         // Each iteration races a new read, dropped while still waiting when the command wins. The read
//!         // borrows the frame, so it is scoped to this block and dropped before the frame is touched.
//!         let step = {
//!             let mut read = pin!(body.read(&mut frame, &never).fuse());
//!             select_biased! {
//!                 result = read => Step::Read(result),
//!                 command = commands.next() => match command {
//!                     Some(Command::Stop) | None => Step::Stop,
//!                 },
//!             }
//!         };
//!         match step {
//!             Step::Read(result) => {
//!                 result?;
//!                 received.extend_from_slice(frame.data());
//!                 frame.advance(frame.len());
//!                 if frame.is_end() {
//!                     break;
//!                 }
//!                 sender.unbounded_send(Command::Stop).unwrap();
//!             }
//!             Step::Stop => break,
//!         }
//!     }
//!     assert_eq!(received, b"event");
//!
//!     // The dropped read consumed nothing, so the body is still read in order.
//!     writer.write_all(b"more", &never).await?;
//!     writer.close_write(None);
//!     body.read(&mut frame, &never).await?;
//!     assert_eq!((frame.data(), frame.is_end()), (&b"more"[..], true));
//!     Ok::<_, BodyError>(())
//! })?;
//! # Ok::<(), BodyError>(())
//! ```
//!
//! There is one pull-body abstraction. A protocol driver reads bodies directly in its existing future, so bodies do not spawn tasks. Custom bodies can read incoming input while producing outgoing data. Imperative producers can use the bounded pair with explicitly supervised concurrent work.
use base_scheduler::Cancellation;
use std::future::Future;

mod buffered;
mod empty;
mod error;
#[allow(unsafe_code)]
pub(crate) mod frame;
mod head;
mod writable;

pub use buffered::BufferedBody;
pub use empty::EmptyBody;
pub use error::BodyError;
pub use frame::{Frame, Segment, Shared};
pub use head::HeadBody;
pub use writable::{BodyReader, BodyWriter};

/// Protocol-independent body observations and lifecycle.
///
/// No observation performs I/O or requires a scheduler. Readiness, exhaustion,
/// known representation length and rewindability are independent properties.
pub trait ReadableBody: Send {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Whether another read can proceed without waiting for produced data.
    ///
    /// This is a conservative hint. Terminal completion/error can also be
    /// ready. It does not promise that an I/O operation will finish in one
    /// poll. Writers batch by [`try_read`](Self::try_read), not by this.
    fn is_ready(&self) -> bool {
        false
    }

    /// Whether no unread data remains. False can mean unknown; an open queue
    /// with no data is not exhausted. This does not suppress read errors.
    fn is_empty(&self) -> bool {
        false
    }

    /// Total representation length, independent of the current read position.
    fn length(&self) -> Option<u64> {
        None
    }

    /// Whether this body can end with trailers. An HTTP/1.1 response needs
    /// this before reading to choose chunked framing, even when the data length
    /// is known. An HTTP/1 request of known length uses `Content-Length` and
    /// drops any trailers whatever this reports. Returning false promises that
    /// no trailers will be produced.
    fn may_have_trailers(&self) -> bool {
        true
    }

    fn is_rewindable(&self) -> bool {
        false
    }

    /// Restore the read position when supported, reporting success.
    fn rewind(&mut self) -> bool {
        false
    }

    /// Abandon further application reads, optionally reporting their failure.
    ///
    /// This synchronous operation does not guarantee asynchronous resource
    /// retirement. An I/O-backed implementation must leave cleanup with an
    /// explicit resource/driver owner. Cancelling or dropping a read does not
    /// prove that backend access ended, nor that a connection can be reused.
    fn close(&mut self, error: Option<Self::Error>);

    /// Add the body's next data to `frame`, or mark its end, with any
    /// trailers, returning once the frame has more data or is marked ended.
    ///
    /// The data a read adds is consumed from the body at once and belongs to
    /// the frame's owner. A read into a frame that is not full adds at least
    /// one byte or marks the end; it never goes past the body's end, never
    /// waits once it has data, and may stop at a framing unit, such as a
    /// chunked-encoding chunk, or add several that are already queued. A body
    /// that knows its data has ended marks the frame in the same read that
    /// adds the last data. After the end, a read marks the end again and adds
    /// nothing, so a caller stops once [`Frame::is_end`] is true, and resets
    /// the frame before reading another body into it.
    ///
    /// Pre-cancellation prevents consumption. Dropping or cancelling a
    /// pending read loses nothing and leaves the frame's data as it was,
    /// though the frame may have moved or grown its storage; it is not
    /// transport retirement. Callers can therefore race a read against other
    /// futures; see [polling reads alongside other I/O](self#polling-reads-alongside-other-io).
    fn read(
        &mut self,
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Add data that is ready without waiting, as [`read`](Self::read) does,
    /// returning whether any was added or the end marked; false for a full
    /// frame. Consumers try it before `read`, which saves creating a read's
    /// future for input already buffered, and wrappers forward it.
    ///
    /// A writer batches only what this adds: when it adds nothing, HTTP/1's
    /// writer sends what it has batched before reading, since a read may
    /// wait. A body that has data or its end ready reports it here, or its
    /// first data is sent apart from the head; a body that is never ready
    /// this way need not provide it.
    fn try_read(&mut self, frame: &mut Frame<'_>) -> Result<bool, Self::Error> {
        let _ = frame;
        Ok(false)
    }
}

impl<R: ReadableBody + ?Sized> ReadableBody for &mut R {
    type Error = R::Error;

    fn is_ready(&self) -> bool {
        (**self).is_ready()
    }
    fn is_empty(&self) -> bool {
        (**self).is_empty()
    }
    fn length(&self) -> Option<u64> {
        (**self).length()
    }
    fn may_have_trailers(&self) -> bool {
        (**self).may_have_trailers()
    }
    fn is_rewindable(&self) -> bool {
        (**self).is_rewindable()
    }
    fn rewind(&mut self) -> bool {
        (**self).rewind()
    }
    fn close(&mut self, error: Option<Self::Error>) {
        (**self).close(error)
    }
    async fn read(
        &mut self,
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> Result<(), Self::Error> {
        (**self).read(frame, cancellation).await
    }
    fn try_read(&mut self, frame: &mut Frame<'_>) -> Result<bool, Self::Error> {
        (**self).try_read(frame)
    }
}

/// A body producer, written from frames with backpressure.
/// Normal closure preserves accepted data; failure abandons unfinished output.
/// Flushing exposes accepted data to the consumer, without promising peer receipt.
pub trait WritableBody: Send {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Accept all of the frame's data, advancing the frame as each part is
    /// accepted, and, when the frame is ended, finish the body with its
    /// trailers once its data is accepted; later writes fail. A body that
    /// queues data takes data given to the frame without a copy and copies
    /// data from its own buffer. A cancelled or dropped write leaves what it
    /// had not accepted in the frame. Queue capacity becoming available does
    /// not mean the transport has released its buffers.
    fn write(
        &mut self,
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Write a copy of `bytes`, without ending the body. A cancelled or
    /// dropped write may have written part of them.
    fn write_all(
        &mut self,
        bytes: &[u8],
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async move {
            let mut frame = Frame::from(bytes.to_vec());
            self.write(&mut frame, cancellation).await
        }
    }

    fn flush(
        &mut self,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn close_write(&mut self, error: Option<Self::Error>);
    fn abort(&mut self);
}

impl<W: WritableBody + ?Sized> WritableBody for &mut W {
    type Error = W::Error;
    async fn write(
        &mut self,
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> Result<(), Self::Error> {
        (**self).write(frame, cancellation).await
    }
    async fn write_all(
        &mut self,
        bytes: &[u8],
        cancellation: &Cancellation,
    ) -> Result<(), Self::Error> {
        (**self).write_all(bytes, cancellation).await
    }
    async fn flush(&mut self, cancellation: &Cancellation) -> Result<(), Self::Error> {
        (**self).flush(cancellation).await
    }
    fn close_write(&mut self, error: Option<Self::Error>) {
        (**self).close_write(error)
    }
    fn abort(&mut self) {
        (**self).abort()
    }
}
