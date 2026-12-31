// Released under the MIT License.
// Copyright, 2024-2026, by Samuel Williams.

use super::{
    Available, BodyError, BufferList, End, Read, ReadableBody, SharedBuffer, WritableBody,
};
use crate::{Fields, future::cancellable};
use base_scheduler::{Cancellation, QueueReceiver, QueueSender, QueueTrySendError, bounded_queue};
use event_listener::Event;
use std::{
    future::poll_fn,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    },
    task::Poll,
};

// The channel's flags, each set once, with Release ordering, before the side
// setting it lets go of the queue, so that the other side finds them once it
// finds the queue ended or closed.
//
// The writer ended the body; when `TRAILERS` is also set, trailers wait in
// the tail.
const FINISHED: u8 = 1;
const TRAILERS: u8 = 2;
// The body failed: the error is in the tail, and queued data is dropped.
const FAILED: u8 = 4;
// The reader closed or went: writes fail.
const READ_CLOSED: u8 = 8;

// What is touched only at the body's end or failure.
#[derive(Default)]
struct Tail {
    trailers: Option<Fields>,
    error: Option<BodyError>,
}

struct Channel {
    // What the reader has taken from the queue, in pieces and in bytes. Each
    // only grows, and only the reader stores it, so the writer, the queue's
    // only sender, can work out from what it has sent how much is queued.
    taken_count: AtomicUsize,
    taken_size: AtomicUsize,
    flags: AtomicU8,
    tail: Mutex<Tail>,
    // The writer waits on this for room.
    writable: Event,
    size_limit: usize,
    chunk_count_limit: usize,
    length: Option<u64>,
}

impl Channel {
    fn lock(&self) -> MutexGuard<'_, Tail> {
        self.tail.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Record `error` as the body's, unless it already has one, and set `FAILED`
    // with `others`.
    #[cold]
    fn fail(&self, error: BodyError, others: u8) {
        {
            let mut tail = self.lock();
            if tail.error.is_none() {
                tail.error = Some(error);
            }
            tail.trailers = None;
        }
        self.flags.fetch_or(FAILED | others, Ordering::Release);
    }

    // The body's error, once `FAILED` is set.
    #[cold]
    fn error(&self) -> BodyError {
        self.lock().error.clone().unwrap_or(BodyError::Abandoned)
    }

    // Whether the writer may still queue data, as far as the reader and any
    // failure go.
    #[inline]
    fn writable(&self) -> Result<(), BodyError> {
        let flags = self.flags.load(Ordering::Acquire);
        if flags & FAILED != 0 {
            return Err(self.error());
        }
        if flags & READ_CLOSED != 0 {
            return Err(BodyError::Abandoned);
        }
        Ok(())
    }
}

fn fields_length(fields: &Fields) -> usize {
    fields.pairs().iter().fold(0usize, |sum, field| {
        sum.saturating_add(field.name().len())
            .saturating_add(field.value().len())
    })
}

// Give `buffer` at most `room` bytes of `piece`, keeping the rest as `front`,
// and return how many it gave.
#[inline]
fn give(
    buffer: &mut BufferList,
    front: &mut Option<SharedBuffer>,
    mut piece: SharedBuffer,
    room: usize,
) -> usize {
    if piece.len() <= room {
        let size = piece.len();
        buffer.give(piece);
        size
    } else {
        buffer.give(piece.split_to(room));
        *front = Some(piece);
        room
    }
}

/// The readable half of a bounded, single-producer body, whose halves may
/// be on any tasks and threads.
///
/// Data moves through a [`bounded_queue`] of pieces, allocated with the pair
/// and holding `chunk_count_limit` of them, so that queuing and reading
/// allocate nothing and copy no data, and the reader takes what is ready in
/// one read, up to its limit. The size limit counts queued data bytes and
/// trailer name/value bytes; the chunk count limit counts each piece of data
/// queued, which trailers, kept apart from the pieces, take no place in. Data
/// is queued without a copy, in pieces that fit the size limit, however the
/// writer's buffer holds it: a segment of the buffer that fits waits for room
/// and is queued whole, and a longer one is taken in views of the same bytes.
/// Data from the buffer's own storage is taken as [`BufferList::take_front`]
/// takes it, shared when the piece is a large part of its storage and copied
/// otherwise, so that the storage queued pieces keep alive stays near the
/// data they hold. Trailers larger than the size limit are rejected rather
/// than waiting forever.
/// Owners may retain additional storage. Dropping/closing the reader abandons
/// queued data and wakes the writer. A temporarily empty open body is neither
/// ready nor exhausted.
pub struct BodyReader {
    channel: Arc<Channel>,
    // `None` once closed.
    queue: Option<QueueReceiver<SharedBuffer>>,
    // The rest of a piece a read split at its limit: taken from the queue,
    // and read before it.
    front: Option<SharedBuffer>,
    // What this has taken, as `Channel` publishes it.
    taken_count: usize,
    taken_size: usize,
    // What `available` promised the next `try_read`, until the body is next
    // used, as `Promise` packs it.
    promised: AtomicUsize,
}

// A promise of `available`, packed into one word, so that callers on any
// threads see it whole: its size, with its end in the top bit, and 0 for
// none.
struct Promise;

impl Promise {
    const END: usize = 1 << (usize::BITS - 1);

    // A size that does not fit below the end bit is promised short of it,
    // without the end, which keeps the promise exact.
    #[inline]
    fn pack(available: Available) -> usize {
        if available.size < Self::END {
            available.size | if available.end { Self::END } else { 0 }
        } else {
            Self::END - 1
        }
    }

    #[inline]
    fn unpack(word: usize) -> Available {
        Available {
            size: word & !Self::END,
            end: word & Self::END != 0,
        }
    }
}

/// The unique output half of a [`BodyReader`] body.
///
/// Finish by writing with an [`End`] or with `close_write(None)` to preserve
/// queued data. An error closes immediately and discards queued data. Dropping
/// unfinished output reports abandonment. A cancelled or pending write leaves
/// what it had not queued in its buffer; a write that fails because the
/// reader went may drop a piece it was queuing, as the reader drops what it
/// had not read.
pub struct BodyWriter {
    channel: Arc<Channel>,
    // `None` once output is closed: dropping the queue's only sender ends it.
    queue: Option<QueueSender<SharedBuffer>>,
    sent: Sent,
}

// What a writer has queued, and what it last saw the reader had taken, in
// pieces and in bytes.
#[derive(Default)]
struct Sent {
    count: usize,
    size: usize,
    taken_count: usize,
    taken_size: usize,
}

impl Sent {
    // The bytes that may be queued now, when a piece more, if `piece`, and
    // `size` bytes fit; it looks at what the reader has taken only when what
    // it saw last leaves too little room.
    #[inline]
    fn room(&mut self, channel: &Channel, size: usize, piece: bool) -> Option<usize> {
        let fits = |sent: &Self| {
            let free = channel.size_limit - sent.size.wrapping_sub(sent.taken_size);
            let count = sent.count.wrapping_sub(sent.taken_count);
            (free >= size && (!piece || count < channel.chunk_count_limit)).then_some(free)
        };
        fits(self).or_else(|| {
            // Acquire: the queue's slots the reader freed are free to this.
            self.taken_count = channel.taken_count.load(Ordering::Acquire);
            self.taken_size = channel.taken_size.load(Ordering::Acquire);
            fits(self)
        })
    }
}

impl BodyReader {
    /// Create independently movable input/output halves, allocating the
    /// queue's ring of `chunk_count_limit` slots here, so that writes and
    /// reads allocate nothing.
    ///
    /// # Panics
    ///
    /// When `size_limit` or `chunk_count_limit` is 0, or when
    /// `chunk_count_limit` is too large for a queue, as for
    /// [`bounded_queue`].
    pub fn bounded(size_limit: usize, chunk_count_limit: usize) -> (Self, BodyWriter) {
        Self::pair(size_limit, chunk_count_limit, None)
    }

    /// Declare total representation length; protocol framing checks actual
    /// size. The halves are made as [`bounded`](Self::bounded) makes them.
    ///
    /// # Panics
    ///
    /// As [`bounded`](Self::bounded) does.
    pub fn with_length(
        size_limit: usize,
        chunk_count_limit: usize,
        length: u64,
    ) -> (Self, BodyWriter) {
        Self::pair(size_limit, chunk_count_limit, Some(length))
    }

    fn pair(
        size_limit: usize,
        chunk_count_limit: usize,
        length: Option<u64>,
    ) -> (Self, BodyWriter) {
        assert!(size_limit > 0, "body size limit must be positive");
        assert!(
            chunk_count_limit > 0,
            "body chunk count limit must be positive"
        );
        let (sender, receiver) = bounded_queue(chunk_count_limit);
        let channel = Arc::new(Channel {
            taken_count: AtomicUsize::new(0),
            taken_size: AtomicUsize::new(0),
            flags: AtomicU8::new(0),
            tail: Mutex::default(),
            writable: Event::new(),
            size_limit,
            chunk_count_limit,
            length,
        });
        (
            Self {
                channel: Arc::clone(&channel),
                queue: Some(receiver),
                front: None,
                taken_count: 0,
                taken_size: 0,
                promised: AtomicUsize::new(0),
            },
            BodyWriter {
                channel,
                queue: Some(sender),
                sent: Sent::default(),
            },
        )
    }

    // Read what is ready, at most `limit` bytes, or report the end; `None`
    // when nothing is ready. A promise from `available` is kept even if the
    // body failed since.
    fn take(&mut self, buffer: &mut BufferList, limit: usize) -> Result<Option<Read>, BodyError> {
        let promised = Promise::unpack(std::mem::take(self.promised.get_mut()));
        let limit = if promised.is_known() {
            limit.min(promised.size)
        } else {
            if self.channel.flags.load(Ordering::Acquire) & FAILED != 0 {
                return Err(self.fail());
            }
            limit
        };
        let size = self.fill(buffer, limit, 0);
        let read = self.end(size)?;
        // A promise is a read, even of nothing, as at a limit of 0.
        if read.is_none() && promised.is_known() {
            return Ok(Some(Read::more(0)));
        }
        Ok(read)
    }

    // Move ready data to `buffer` until `size` reaches `limit`: the front,
    // the pieces that fit whole, and part of the next; return the new size.
    #[inline]
    fn fill(&mut self, buffer: &mut BufferList, limit: usize, mut size: usize) -> usize {
        let Self {
            queue,
            front,
            taken_count,
            ..
        } = self;
        if size < limit
            && let Some(piece) = front.take()
        {
            size += give(buffer, front, piece, limit - size);
        }
        // Short of the limit, the front was read whole.
        if size < limit
            && let Some(queue) = queue
        {
            // How many pieces the limit reaches into, found before taking
            // them, since a piece taken is read.
            let mut count = 0;
            let mut reach = size;
            for piece in queue.ready_values() {
                count += 1;
                reach += piece.len();
                if reach >= limit {
                    break;
                }
            }
            if count != 0 {
                let taken = queue.try_receive(count, |piece| {
                    size += give(buffer, front, piece, limit - size);
                });
                *taken_count = taken_count.wrapping_add(taken);
            }
        }
        size
    }

    // Tell the writer what this has taken, `size` more bytes, waking it if it
    // waits for room.
    #[inline]
    fn publish(&mut self, size: usize) {
        self.taken_size = self.taken_size.wrapping_add(size);
        let channel = &*self.channel;
        channel.taken_size.store(self.taken_size, Ordering::Release);
        // Release: the queue's slots freed before are free to the writer.
        channel
            .taken_count
            .store(self.taken_count, Ordering::Release);
        channel.writable.notify(1);
    }

    // The read that added `size` bytes, ending the body when its data ended
    // with them; `None` when it added nothing and the end is not known.
    #[inline]
    fn end(&mut self, size: usize) -> Result<Option<Read>, BodyError> {
        if size != 0 {
            self.publish(size);
        }
        let Some(queue) = &self.queue else {
            return Ok(Some(Read::ended()));
        };
        // Once every sender is gone, what is ready is all there is.
        if self.front.is_some() || !queue.is_closed() || queue.ready_values().next().is_some() {
            return Ok((size != 0).then(|| Read::more(size)));
        }
        let flags = self.channel.flags.load(Ordering::Acquire);
        if flags & FINISHED == 0 {
            // Failed: what was read is kept, and the next read fails.
            if size != 0 {
                return Ok(Some(Read::more(size)));
            }
            return Err(self.fail());
        }
        let trailers = if flags & TRAILERS != 0 {
            self.channel.lock().trailers.take()
        } else {
            None
        };
        Ok(Some(Read::last(size, trailers)))
    }

    // The body failed: drop what is queued, and return its error.
    #[cold]
    fn fail(&mut self) -> BodyError {
        self.front = None;
        drop(self.queue.take());
        self.channel.error()
    }
}

impl ReadableBody for BodyReader {
    type Error = BodyError;

    fn is_empty(&self) -> bool {
        let Some(queue) = &self.queue else {
            return true;
        };
        self.channel.flags.load(Ordering::Acquire) & FAILED != 0
            || (self.front.is_none() && queue.is_closed() && queue.ready_values().next().is_none())
    }
    fn length(&self) -> Option<u64> {
        self.channel.length
    }
    fn close(&mut self, error: Option<BodyError>) {
        *self.promised.get_mut() = 0;
        match error {
            Some(error) => self.channel.fail(error, READ_CLOSED),
            None => {
                self.channel.flags.fetch_or(READ_CLOSED, Ordering::Release);
            }
        }
        self.front = None;
        drop(self.queue.take());
        self.channel.writable.notify(usize::MAX);
    }

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, BodyError> {
        cancellation.check()?;
        loop {
            if let Some(read) = self.take(buffer, limit)? {
                return Ok(read);
            }
            // At a limit of 0 a read returns at once.
            if limit == 0 {
                return Ok(Read::more(0));
            }
            // `take` found the queue open, and nothing ready.
            let Self {
                channel,
                queue,
                front,
                ..
            } = self;
            let queue = queue.as_mut().expect("an open queue");
            let mut size = 0;
            let received = cancellable(
                poll_fn(|context| {
                    // As `take` does: a failure before the wake discards
                    // what is queued.
                    if channel.flags.load(Ordering::Acquire) & FAILED != 0 {
                        return Poll::Ready(None);
                    }
                    queue
                        .poll_receive(context, 1, |piece| {
                            size = give(buffer, front, piece, limit);
                        })
                        .map(Some)
                }),
                cancellation,
            )
            .await?;
            let Some(count) = received else {
                return Err(self.fail());
            };
            self.taken_count = self.taken_count.wrapping_add(count);
            let size = self.fill(buffer, limit, size);
            if let Some(read) = self.end(size)? {
                return Ok(read);
            }
        }
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, BodyError> {
        self.take(buffer, limit)
    }

    // A promise stands until the next read, which keeps it even when the
    // body fails meanwhile, though `is_empty` then reports the body empty.
    fn available(&self) -> Available {
        let promised = self.promised.load(Ordering::Relaxed);
        if promised != 0 {
            return Promise::unpack(promised);
        }
        let Some(queue) = &self.queue else {
            return Available::UNKNOWN;
        };
        // Closed first: once every sender is gone, what is ready is all
        // there is, and the flags say how the body ended.
        let closed = queue.is_closed();
        let flags = self.channel.flags.load(Ordering::Acquire);
        if flags & FAILED != 0 {
            return Available::UNKNOWN;
        }
        let size = self.front.as_ref().map_or(0, |piece| piece.len())
            + queue.ready_values().map(|piece| piece.len()).sum::<usize>();
        let word = Promise::pack(Available {
            size,
            end: closed && flags & (FINISHED | TRAILERS) == FINISHED,
        });
        if word == 0 {
            return Available::UNKNOWN;
        }
        #[cfg(test)]
        tests::before_promise(self);
        // The first promise made stands: a caller on another thread that
        // promised meanwhile, perhaps more as more arrived, has its promise
        // returned here too, so that every caller holds the one the next
        // read keeps. Only the reader's `&mut` uses change it otherwise.
        match self
            .promised
            .compare_exchange(0, word, Ordering::Relaxed, Ordering::Relaxed)
        {
            Ok(_) => Promise::unpack(word),
            Err(standing) => Promise::unpack(standing),
        }
    }
}

impl BodyWriter {
    // Whether output may still queue data.
    #[inline]
    fn writable(&self) -> Result<(), BodyError> {
        self.channel.writable()?;
        match self.queue {
            Some(_) => Ok(()),
            None => Err(BodyError::Closed),
        }
    }

    // Wait until a piece more, if `piece`, and `size` bytes fit, and return
    // the bytes that may be queued.
    async fn room(
        &mut self,
        size: usize,
        piece: bool,
        cancellation: &Cancellation,
    ) -> Result<usize, BodyError> {
        loop {
            self.writable()?;
            if let Some(free) = self.sent.room(&self.channel, size, piece) {
                return Ok(free);
            }
            // Listen before looking again, so that a read after the look
            // wakes this.
            event_listener::listener!(self.channel.writable => listener);
            self.channel.writable()?;
            if let Some(free) = self.sent.room(&self.channel, size, piece) {
                return Ok(free);
            }
            cancellable(listener, cancellation).await?;
        }
    }

    // Queue `piece`, for which `room` found room.
    #[inline]
    fn send(&mut self, piece: SharedBuffer) -> Result<(), BodyError> {
        let size = piece.len();
        let queue = self.queue.as_ref().expect("open output");
        match queue.try_send(piece) {
            Ok(()) => {
                self.sent.count = self.sent.count.wrapping_add(1);
                self.sent.size = self.sent.size.wrapping_add(size);
                Ok(())
            }
            // The reader went after the look for room.
            Err(QueueTrySendError::Closed(_)) => Err(self
                .channel
                .writable()
                .err()
                .unwrap_or(BodyError::Abandoned)),
            Err(QueueTrySendError::Full(_)) => {
                unreachable!("the reader took the pieces whose room this found")
            }
        }
    }

    // Close output, once: with an error, which drops what is queued, or with
    // the end and any trailers.
    fn finish(&mut self, trailers: Option<Fields>, error: Option<BodyError>) {
        let Some(queue) = self.queue.take() else {
            return;
        };
        match (error, trailers) {
            (Some(error), _) => self.channel.fail(error, 0),
            (None, Some(trailers)) => {
                self.channel.lock().trailers = Some(trailers);
                self.channel
                    .flags
                    .fetch_or(FINISHED | TRAILERS, Ordering::Release);
            }
            (None, None) => {
                self.channel.flags.fetch_or(FINISHED, Ordering::Release);
            }
        }
        // The queue's only sender: its end wakes the reader if it waits.
        drop(queue);
    }

    /// Queue all of the buffer's data, a segment at a time, in pieces that
    /// fit the size limit, waiting for room as the reader takes them; when
    /// `end` is given, close output with its trailers once the data is
    /// queued. Capacity counts data bytes and trailer name/value bytes, plus
    /// every queued piece against the chunk count limit; trailers larger than
    /// the size limit are refused. A cancelled or dropped write leaves what
    /// it had not queued in the buffer, and output open, and drops `end`: a
    /// caller that may retry keeps a clone of an end carrying trailers.
    pub async fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), BodyError> {
        cancellation.check()?;
        let (end, trailers) = match end {
            Some(end) => (true, end.into_trailers()),
            None => (false, None),
        };
        // An empty buffer queues nothing, but fails as any write would once
        // output is closed.
        if buffer.is_empty() && !end {
            return self.writable();
        }
        let size_limit = self.channel.size_limit;
        // Trailers larger than the size limit can never be queued, so they
        // are refused before any data is, and the write queues nothing.
        let trailer_length = trailers.as_ref().map_or(0, fields_length);
        if trailer_length > size_limit {
            return Err(BodyError::ChunkTooLarge {
                length: trailer_length,
                limit: size_limit,
            });
        }
        while let Some(front) = buffer.front() {
            // The room the front of the buffer needs: its first segment whole
            // when it fits the limit, and otherwise as much as fits.
            let needed = Some(front.len())
                .filter(|&length| length <= size_limit)
                .unwrap_or(1);
            let free = self.room(needed, true, cancellation).await?;
            let piece = buffer
                .take_front(free)
                .expect("a buffer with data has a front segment");
            self.send(piece)?;
        }
        if end {
            // The end, whose trailers wait for room under the size limit.
            self.room(trailer_length, false, cancellation).await?;
            self.finish(trailers, None);
        }
        Ok(())
    }

    /// Queue a copy of `bytes`, without ending the body, in pieces that fit
    /// the size limit, waiting for room as the reader takes them. A cancelled
    /// write may have queued part of them.
    pub async fn write_all(
        &mut self,
        mut bytes: &[u8],
        cancellation: &Cancellation,
    ) -> Result<(), BodyError> {
        cancellation.check()?;
        self.writable()?;
        while !bytes.is_empty() {
            let free = self.room(1, true, cancellation).await?;
            let (piece, rest) = bytes.split_at(bytes.len().min(free));
            self.send(SharedBuffer::from(Arc::<[u8]>::from(piece)))?;
            bytes = rest;
        }
        Ok(())
    }

    pub async fn flush(&mut self, cancellation: &Cancellation) -> Result<(), BodyError> {
        cancellation.check()?;
        // Queued data is already visible to the consumer. The protocol
        // writer, rather than this queue, owns transport flushing.
        self.channel.writable()
    }

    pub fn close_write(&mut self, error: Option<BodyError>) {
        self.finish(None, error);
    }

    pub fn abort(&mut self) {
        self.close_write(Some(BodyError::Abandoned));
    }
}

impl Drop for BodyReader {
    fn drop(&mut self) {
        if self.queue.is_some() {
            self.close(None);
        }
    }
}

impl Drop for BodyWriter {
    fn drop(&mut self) {
        self.finish(None, Some(BodyError::Abandoned));
    }
}

impl WritableBody for BodyWriter {
    type Error = BodyError;
    async fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), BodyError> {
        BodyWriter::write(self, buffer, end, cancellation).await
    }
    async fn write_all(
        &mut self,
        bytes: &[u8],
        cancellation: &Cancellation,
    ) -> Result<(), BodyError> {
        BodyWriter::write_all(self, bytes, cancellation).await
    }
    async fn flush(&mut self, cancellation: &Cancellation) -> Result<(), BodyError> {
        BodyWriter::flush(self, cancellation).await
    }
    fn close_write(&mut self, error: Option<BodyError>) {
        BodyWriter::close_write(self, error)
    }
    fn abort(&mut self) {
        BodyWriter::abort(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_lite::future::block_on;
    use std::{cell::RefCell, rc::Rc};

    type Hook = Box<dyn FnOnce(&BodyReader)>;

    std::thread_local! {
        // Run once by the next `available` on this thread, between working
        // out its promise and storing it.
        static BEFORE_PROMISE: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    pub(super) fn before_promise(body: &BodyReader) {
        if let Some(hook) = BEFORE_PROMISE.with(|hook| hook.borrow_mut().take()) {
            hook(body);
        }
    }

    #[test]
    fn a_promise_made_meanwhile_stands_for_every_caller() {
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        let never = Cancellation::never();
        block_on(writer.write_all(b"abc", &never)).unwrap();
        // Another caller asks while this one has worked out its promise and
        // not yet stored it, after more data arrived, as a caller on
        // another thread may.
        let nested = Rc::new(std::cell::Cell::new(Available::UNKNOWN));
        let seen = Rc::clone(&nested);
        BEFORE_PROMISE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |body: &BodyReader| {
                block_on(writer.write_all(b"de", &Cancellation::never())).unwrap();
                seen.set(body.available());
            }));
        });
        let outer = body.available();
        assert_eq!(nested.get(), Available::more(5));
        // The promise stored first stands, for both callers, and the read
        // keeps it.
        assert_eq!(outer, nested.get());
        let mut buffer = BufferList::new();
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::more(5))
        );
    }

    #[test]
    fn a_promise_packs_into_one_word_and_back() {
        for available in [
            Available::more(1),
            Available::last(0),
            Available::last(7),
            Available::more(Promise::END - 1),
        ] {
            assert_eq!(Promise::unpack(Promise::pack(available)), available);
        }
        assert_eq!(Promise::pack(Available::UNKNOWN), 0);
        // A size too large for the word is promised short, without the end.
        assert_eq!(
            Promise::unpack(Promise::pack(Available::last(Promise::END))),
            Available::more(Promise::END - 1)
        );
    }
}
