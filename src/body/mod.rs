// Released under the MIT License.
// Copyright, 2019-2026, by Samuel Williams.
// Copyright, 2023, by Bruno Sutic.

//! Native HTTP bodies, following `Protocol::HTTP::Body`.
//!
//! [`ReadableBody`] combines synchronous observations and abandonment with asynchronous reads into a caller's buffer, using explicit cancellation. I/O-backed implementations retain explicitly constructed scheduler-bound capabilities; asynchronous retirement remains with the resource or driver owner, and [`ReadableBody::close`] signals abandonment without proving retirement. Memory bodies need no scheduler. Readiness, exhaustion, total representation length and replayability have separate meanings.
//!
//! Body length describes the whole representation. It does not decrease as chunks are consumed, and a [`HeadBody`] body may report a nonzero length while emitting no data:
//!
//! ```rust
//! use base_http::body::{BufferedBody, HeadBody, ReadableBody};
//!
//! let mut body = BufferedBody::from(b"hello".to_vec());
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
//! A body is read into a [`BufferList`] its caller owns and lends to each read, with a limit, as Ruby's `IO#read(length, buffer)` takes a length and a buffer, and written from one. A body reading a transport reads straight into the buffer's own storage, a base-buffer [`StreamBuffer`]; a body holding its data gives it to the buffer without a copy, as [`SharedBuffer`]. Each read returns a [`Read`]: the bytes it added and, with the last data when the body knows it, the body's [`End`] with any trailers. The caller takes the data from the buffer, a segment at a time, then advances past it, or keeps it beyond the buffer without a copy with [`BufferList::take_front`], and keeps the buffer for the next read and, once [cleared](BufferList::clear), the next body. Initial fields stay in the message metadata; trailers travel in [`End`], so a wrapper that passes a read's result on forwards them.
//!
//! [`BodyReader`] and [`BodyWriter`] are bounded consumer/producer halves implementing [`ReadableBody`] and [`WritableBody`]. [`BodyReader::bounded`] applies backpressure under both a size limit, which counts the bytes of the data and trailers queued, and a chunk count limit. The writer queues its buffer's data without copying given segments, and takes the buffer's own data as [`StreamBuffer::take_front`] does, sharing it or copying a small piece. Normal write closure drains accepted data and marks the last of it as final; failure discards queued data and preserves the cause.
//!
//! [`relay`] makes a body one that any task may read, a [`RemoteBody`]: a body that may move, as HTTP/2's do ([`ReadableBody::take_remote`]), moves, and any other, such as HTTP/1's, which only its connection's task may read, is relayed through a [`BodyReader`] pair by a future that task polls.
//!
//! ```rust
//! use base_http::body::{BufferList, BodyError, BodyReader, End, ReadableBody, WritableBody};
//! use base_scheduler::Cancellation;
//! use futures_lite::future::{block_on, zip};
//!
//! let (mut reader, mut writer) = BodyReader::bounded(1024, 16);
//! let producer = async {
//!     let mut buffer = BufferList::from(b"hello".to_vec());
//!     writer.write(&mut buffer, Some(End::default()), &Cancellation::never()).await?;
//!     Ok::<_, BodyError>(())
//! };
//! let consumer = async {
//!     let mut buffer = BufferList::new();
//!     let mut bytes = Vec::new();
//!     loop {
//!         let read = reader.read(&mut buffer, usize::MAX, &Cancellation::never()).await?;
//!         while let Some(data) = buffer.front() {
//!             bytes.extend_from_slice(data);
//!             let n = data.len();
//!             buffer.advance(n);
//!         }
//!         if let Some(end) = read.end {
//!             // Forward the trailers, inspect them, or collect them.
//!             assert!(end.trailers().is_none());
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
//! A streaming consumer, such as a server-sent events reader, often waits for the next data and for another source, such as a command channel or a timer, at the same time. The [`ReadableBody::read`] contract requires that dropping a pending read loses nothing and leaves the buffer's data as it was, so create a new read for each wait and drop it when the other source wins. The next read continues at the same position. I/O-backed bodies meet this when their underlying reader is cancel-safe, as scheduler sockets and TLS streams are.
//!
//! The read future is not `Unpin`, and macros such as `futures_util::select!` require every arm to be `FusedFuture + Unpin`. Pin each read with [`std::pin::pin!`] and fuse it with `FutureExt::fuse`, and do the same for other futures which are not already fused, such as a channel's `recv()`; no custom wrapper type or allocation is needed. Combinators such as `futures_lite::future::or`, whose futures produce one output type, need neither. When the other source only needs to stop reading, a [`Cancellation`] passed to `read` is simpler still.
//!
//! ```rust
//! use base_http::body::{BufferList, BodyError, BodyReader, Read, ReadableBody, WritableBody};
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
//!     Read(Result<Read, BodyError>),
//!     Stop,
//! }
//!
//! let (mut body, mut writer) = BodyReader::bounded(1024, 16);
//! let (sender, mut commands) = futures_channel::mpsc::unbounded();
//! let never = Cancellation::never();
//! let mut buffer = BufferList::new();
//! block_on(async {
//!     writer.write_all(b"event", &never).await?;
//!     let mut received = Vec::new();
//!     loop {
//!         // Each iteration races a new read, dropped while still waiting when the command wins. The read
//!         // borrows the buffer, so it is scoped to this block and dropped before the buffer is touched.
//!         let step = {
//!             let mut read = pin!(body.read(&mut buffer, usize::MAX, &never).fuse());
//!             select_biased! {
//!                 result = read => Step::Read(result),
//!                 command = commands.next() => match command {
//!                     Some(Command::Stop) | None => Step::Stop,
//!                 },
//!             }
//!         };
//!         match step {
//!             Step::Read(result) => {
//!                 let read = result?;
//!                 received.extend_from_slice(buffer.make_contiguous());
//!                 buffer.advance(buffer.len());
//!                 if read.is_end() {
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
//!     let read = body.read(&mut buffer, usize::MAX, &never).await?;
//!     assert_eq!((buffer.front(), read), (Some(&b"more"[..]), Read::last(4, None)));
//!     Ok::<_, BodyError>(())
//! })?;
//! # Ok::<(), BodyError>(())
//! ```
//!
//! There is one pull-body abstraction. A protocol driver reads bodies directly in its existing future, so bodies do not spawn tasks. Custom bodies can read incoming input while producing outgoing data. Imperative producers can use the bounded pair with explicitly supervised concurrent work.
use base_scheduler::Cancellation;
use std::future::Future;

mod boxed;
mod buffered;
mod empty;
mod error;
mod head;
mod read;
mod remote;
mod streamable;
mod writable;

pub use base_buffer::{BufferList, BufferListIter, SharedBuffer, StreamBuffer};
pub use boxed::{BoxedBody, BoxedRead, DynReadableBody};
pub use buffered::BufferedBody;
pub use empty::EmptyBody;
pub use error::BodyError;
pub use head::HeadBody;
pub use read::{Available, End, Read};
pub use remote::{RemoteBody, relay};
pub use streamable::{NotStreamable, Streamable};
pub use writable::{BodyReader, BodyWriter};

/// Protocol-independent body observations and lifecycle.
///
/// No observation performs I/O or requires a scheduler. Readiness, exhaustion,
/// known representation length and rewindability are independent properties.
pub trait ReadableBody: Send {
    type Error: std::error::Error + Send + Sync + 'static;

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

    /// Add the body's next data to `buffer`, at most `limit` bytes of it,
    /// returning a [`Read`]: the bytes added and, when the body ended with
    /// them, its [`End`] with any trailers.
    ///
    /// The data a read adds is consumed from the body at once and belongs to
    /// the buffer's owner. A read adds at least one byte, or ends the body,
    /// having added its last data, possibly none: `size` is 0 only when
    /// `limit` is 0 or the body has ended. It never goes past the body's end
    /// or the limit, never waits once it has data, and may stop at a framing
    /// unit, such as a chunked-encoding chunk, or add several that are
    /// already queued. A body that knows its data has ended reports its end
    /// with the read that adds the last data, and reports a known end even at
    /// a limit of 0. After the end, a read returns
    /// [`Read::ended`], with no trailers, which a body reports once.
    ///
    /// At a limit of 0 a read returns at once, without reading a source,
    /// parsing framing or waiting: with the end when the body knows it has
    /// ended, and otherwise nothing.
    ///
    /// Pre-cancellation prevents consumption. Dropping or cancelling a
    /// pending read loses nothing and leaves the buffer's data as it was,
    /// though the buffer may have moved or grown its storage; it is not
    /// transport retirement. Callers can therefore race a read against other
    /// futures; see [polling reads alongside other I/O](self#polling-reads-alongside-other-io).
    ///
    /// The buffer is the caller's: it clears it before reading another body
    /// into it. It may already hold data that is not this body's, such as a
    /// response head that a writer reads a short body after, so a read only
    /// appends to it, with `give`, `extend` or `spare_up_to` and `filled`,
    /// and never consumes, changes or clears what it holds.
    fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> impl Future<Output = Result<Read, Self::Error>> + Send;

    /// Add data that is ready without waiting, at most `limit` bytes, as
    /// [`read`](Self::read) does, or return `None` when nothing is ready and
    /// the end is not known. It takes only what the body already holds in
    /// memory, such as a connection's buffered input, and performs no I/O,
    /// so trying it costs little even when it finds nothing. Consumers try it
    /// before `read`, which saves creating a read's future for input already
    /// buffered, and wrappers forward it.
    ///
    /// A body should report here everything it knows without waiting,
    /// including a known end, which it reports at any limit, 0 included.
    ///
    /// The default reports nothing, which stays correct: a writer batches
    /// only what this adds, so HTTP/1's writer sends what it has batched
    /// before reading, and a body's first data is then sent apart from the
    /// head; and an erased read falls back to `read`, boxed, so a body that
    /// knows its end only there still reports it.
    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Self::Error> {
        let _ = (buffer, limit);
        Ok(None)
    }

    /// What the next [`try_read`](Self::try_read) appends, promised exactly,
    /// by the rule [`Available`] states, so that a consumer can frame data
    /// before reading it. It performs no I/O and changes nothing but the
    /// promise, so asking it costs little. Once it promises something, asking
    /// again gives the same answer until the body is next used; an
    /// [`Available::UNKNOWN`] answer may become a promise as data arrives,
    /// as it does from a writer on another thread.
    ///
    /// A consumer may write framing that depends on the promise before the
    /// read, under a lock it holds while reading, as HTTP/2 writes a DATA
    /// frame's header and then reads the payload into the connection's output
    /// after it. A body that breaks the promise fails its consumer: HTTP/2
    /// discards the frame and resets the stream with `INTERNAL_ERROR`. A read
    /// that promised data must not fail, wait, or panic.
    ///
    /// The default, [`Available::UNKNOWN`], promises nothing and stays
    /// correct: a consumer then reads into a list of its own first, which
    /// costs a move of the data. Wrappers forward it. A body whose reads use
    /// the list's own storage through `own_mut`, as a read lending its room
    /// does, may implement it, but gains less: appended after other data,
    /// such a read moves that data out of the list's own storage first.
    fn available(&self) -> Available {
        Available::UNKNOWN
    }

    /// If this body streams itself, take it, so that the server streams it
    /// with the exchange's output once the switching head is written,
    /// instead of reading it; see [`Streamable`].
    ///
    /// Over HTTP/1 the server asks of a response that would switch, a 101 or
    /// a 2xx to CONNECT, and streams the body once it has written the head.
    /// It answers one whose head it refuses, such as a 101 naming a protocol
    /// the request did not offer, with a 500. A body that streams itself
    /// placed on any other response is read as any body is, so it should
    /// fail its reads. Over HTTP/2 the server asks of every response a
    /// handler returns. It streams the body over the stream's DATA once it
    /// has sent a switching head: a 2xx to a classic CONNECT, or a 2xx or a
    /// 101 accepting an extended CONNECT's protocol, the 101 going as a 200.
    /// It answers any other response whose body streams itself, such as a
    /// 2xx to another method or a 101 to a GET, or one whose head it
    /// refuses, such as one declaring a length, with a 500 instead. The
    /// default is `None`, resolved for each body type at compile time, so a
    /// body that does not stream itself costs nothing. A body behind a
    /// [`BoxedBody`] is not asked, since its streamable's type is
    /// hidden with it.
    fn take_streamable(&mut self) -> Option<impl Streamable + use<Self>> {
        None::<NotStreamable>
    }

    /// If this body may move to another task to be read there, take it,
    /// leaving an ended body in its place; see [`relay`], which relays a body
    /// that may not. HTTP/2's request and response bodies may; HTTP/1's,
    /// which only the connection's task reads, may not. The default is
    /// `None`, resolved for each body type at compile time, so a body that
    /// may not move costs nothing. A body behind a [`BoxedBody`] is not
    /// asked, since the type of the body it would move is hidden with it.
    fn take_remote(&mut self) -> Option<impl ReadableBody + 'static + use<Self>> {
        None::<EmptyBody>
    }
}

impl<'r, R: ReadableBody + ?Sized> ReadableBody for &'r mut R {
    type Error = R::Error;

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
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Self::Error> {
        (**self).read(buffer, limit, cancellation).await
    }
    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Self::Error> {
        (**self).try_read(buffer, limit)
    }
    fn available(&self) -> Available {
        (**self).available()
    }
    fn take_remote(&mut self) -> Option<impl ReadableBody + 'static + use<'r, R>> {
        (**self).take_remote()
    }
    fn take_streamable(&mut self) -> Option<impl Streamable + use<'r, R>> {
        (**self).take_streamable()
    }
}

/// A body producer, written from buffers with backpressure.
/// Normal closure preserves accepted data; failure abandons unfinished output.
/// Flushing exposes accepted data to the consumer, without promising peer receipt.
/// A write or flush that waits may share its transport with others, as an HTTP/2
/// stream shares its connection's output: one that is woken is to be polled again,
/// or dropped, since until it is it may hold back the others.
pub trait WritableBody: Send {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Accept all of the buffer's data, advancing the buffer as each part is
    /// accepted, and then, when `end` is given, finish the body with its
    /// trailers in the same call; later writes fail. A forwarding loop passes
    /// on what each read returned, so the last data and the end travel in one
    /// write. A body that queues data takes it from the buffer with
    /// [`BufferList::take_front`]. A cancelled or dropped write leaves what it
    /// had not accepted in the buffer, and does not finish the body, whose end
    /// the caller writes again. `end` is taken by value, so its trailers are
    /// dropped with a write that does not finish: a caller that may retry
    /// keeps a clone of an `End` carrying trailers, which costs nothing
    /// without them. Queue capacity becoming available does not mean the
    /// transport has released its buffers.
    fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<End>,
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
            let mut buffer = BufferList::new();
            buffer.extend(bytes);
            self.write(&mut buffer, None, cancellation).await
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
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), Self::Error> {
        (**self).write(buffer, end, cancellation).await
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
