// Released under the MIT License.
// Copyright, 2024-2026, by Samuel Williams.

use super::{
    Available, BodyError, BufferList, End, Read, ReadableBody, SharedBuffer, WritableBody,
};
use crate::{Fields, future::cancellable};
use base_scheduler::{
    Cancellation, QUEUE_LENGTH_LIMIT, QueueReceiver, QueueSender, QueueTrySendError, bounded_queue,
};
use event_listener::Event;
use std::{
    future::poll_fn,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    },
    task::Poll,
};

// The channel's flags, each set with a read-modify-write and never cleared.
// `FINISHED`, `TRAILERS`, `FAILED` and `READ_CLOSED` are set once, releasing,
// before the side setting them lets go of the queue, so that the other side
// finds them once it finds the queue ended or closed; those the reader waits
// on before the queue is made also acquire, as `READ_WAITING` says. `QUEUED`
// and the two waiting flags say what their comments say.
//
// The writer ended the body; when `TRAILERS` is also set, trailers wait in
// the tail.
const FINISHED: u8 = 1;
const TRAILERS: u8 = 2;
// The body failed: the error is in the tail, and queued data is dropped.
const FAILED: u8 = 4;
// The reader closed or went: writes fail.
const READ_CLOSED: u8 = 8;
// The writer made the queue, on its first piece, and left its receiver in
// the tail for the reader.
const QUEUED: u8 = 16;
// The reader listens on `readable` for `QUEUED`, `FINISHED` or `FAILED`. The
// writer notifies it only when setting one of them finds this set: both
// set their bits with a read-modify-write of the one word, so one of the two
// finds the other's. Notifying an `Event` nobody listened on allocates its
// list, which a body whose reader never waited for the first piece so
// does without.
const READ_WAITING: u8 = 32;
// The writer listened on `writable` for room, at least once: the reader's
// close notifies it only when its read-modify-write finds this set, as for
// `READ_WAITING`, so that a body whose writer never waited allocates no list
// for `writable` when its reader closes. It stays set, so only the writer's
// first wait writes it.
const WRITE_WAITING: u8 = 64;

// What is touched only at the body's start, end or failure.
#[derive(Default)]
struct Tail {
    trailers: Option<Fields>,
    error: Option<BodyError>,
    // The queue's receiver, from the writer's first piece until the reader
    // takes it.
    receiver: Option<QueueReceiver<Piece>>,
}

struct Channel {
    // What the reader has taken from the queue, in pieces and in bytes. Each
    // only grows, and only the reader stores it, so the writer, the queue's
    // only sender, can work out from what it has sent how much is queued.
    taken_count: AtomicUsize,
    taken_size: AtomicUsize,
    flags: AtomicU8,
    tail: Mutex<Tail>,
    // The writer waits on this for room, and the reader, before the writer
    // makes the queue, for it or the body's end.
    writable: Event,
    readable: Event,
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
    // Return the flags as they were.
    #[cold]
    fn fail(&self, error: BodyError, others: u8) -> u8 {
        {
            let mut tail = self.lock();
            if tail.error.is_none() {
                tail.error = Some(error);
            }
            tail.trailers = None;
        }
        self.flags.fetch_or(FAILED | others, Ordering::AcqRel)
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
        self.writable_as(self.flags.load(Ordering::Acquire))
    }

    // As `writable`, for a writer that listens on `writable` for room: it
    // says so with `WRITE_WAITING`, unless an earlier wait did.
    #[inline]
    fn writable_waiting(&self) -> Result<(), BodyError> {
        let mut flags = self.flags.load(Ordering::Acquire);
        if flags & WRITE_WAITING == 0 {
            flags = self.flags.fetch_or(WRITE_WAITING, Ordering::AcqRel);
        }
        self.writable_as(flags)
    }

    #[inline]
    fn writable_as(&self, flags: u8) -> Result<(), BodyError> {
        if flags & FAILED != 0 {
            return Err(self.error());
        }
        if flags & READ_CLOSED != 0 {
            return Err(BodyError::Abandoned);
        }
        Ok(())
    }
}

// Panic, as `BodyReader::bounded` documents, on limits no pair accepts.
pub(super) fn check_limits(size_limit: usize, chunk_count_limit: usize) {
    assert!(size_limit > 0, "body size limit must be positive");
    assert!(
        chunk_count_limit > 0,
        "body chunk count limit must be positive"
    );
    assert!(
        chunk_count_limit <= QUEUE_LENGTH_LIMIT,
        "body chunk count limit is above the queue's length limit"
    );
}

fn fields_length(fields: &Fields) -> usize {
    fields.pairs().iter().fold(0usize, |sum, field| {
        sum.saturating_add(field.name().len())
            .saturating_add(field.value().len())
    })
}

// A piece of data in the queue, never empty: only `Piece::new` makes one,
// from data that is not, so that a read that receives a piece adds data.
struct Piece(SharedBuffer);

impl Piece {
    #[inline]
    fn new(data: SharedBuffer) -> Option<Self> {
        (!data.is_empty()).then_some(Self(data))
    }

    #[inline]
    fn len(&self) -> usize {
        self.0.len()
    }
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
/// Data moves through a [`bounded_queue`] of pieces, holding
/// `chunk_count_limit` of them, which the writer allocates when it queues its
/// first piece, so that a body never written costs no queue; the queue
/// allocates nothing after. The reader takes what is ready in one read, up to
/// its limit, and adds each piece to its buffer as [`BufferList::give`] does,
/// copying a small one, of up to 1 KiB, and sharing any other. The size limit
/// counts queued data bytes and trailer name/value bytes; the chunk count
/// limit counts each piece of data queued, which trailers, kept apart from the
/// pieces, take no place in. Data the writer's buffer was given is queued
/// without a copy, in pieces that fit the size limit: a segment that fits
/// waits for room and is queued whole, and a longer one is taken in views of
/// the same bytes.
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
    // `None` until this takes the receiver the writer left, and once closed.
    queue: Option<QueueReceiver<Piece>>,
    closed: bool,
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
    // `None` until the first piece, and once output is closed: dropping the
    // queue's only sender ends it.
    queue: Option<QueueSender<Piece>>,
    closed: bool,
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
    /// Create independently movable input/output halves. The writer
    /// allocates the queue's ring of `chunk_count_limit` slots when it queues
    /// its first piece; writes and reads after allocate nothing.
    ///
    /// # Panics
    ///
    /// When `size_limit` or `chunk_count_limit` is 0, or `chunk_count_limit`
    /// is above [`QUEUE_LENGTH_LIMIT`], the most a [`bounded_queue`] holds. A
    /// limit within it but too large to allocate fails in the write that
    /// queues the first piece, as any allocation does.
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
        check_limits(size_limit, chunk_count_limit);
        let channel = Arc::new(Channel {
            taken_count: AtomicUsize::new(0),
            taken_size: AtomicUsize::new(0),
            flags: AtomicU8::new(0),
            tail: Mutex::default(),
            writable: Event::new(),
            readable: Event::new(),
            size_limit,
            chunk_count_limit,
            length,
        });
        (
            Self {
                channel: Arc::clone(&channel),
                queue: None,
                closed: false,
                front: None,
                taken_count: 0,
                taken_size: 0,
                promised: AtomicUsize::new(0),
            },
            BodyWriter {
                channel,
                queue: None,
                closed: false,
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
        #[cfg(test)]
        tests::at(tests::Point::AfterFailureCheck);
        if self.queue.is_none()
            && !self.closed
            && let Some(read) = self.unqueued_take()
        {
            return read;
        }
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
                    size += give(buffer, front, piece.0, limit - size);
                });
                *taken_count = taken_count.wrapping_add(taken);
            }
        }
        size
    }

    // A read before this took the queue: `None` once it has taken the
    // receiver the writer left, to read as from any queue, and otherwise the
    // read, which ends the body if the writer closed output without making a
    // queue. Kept apart from `fill` and `end`, so that their code is as it
    // would be without it.
    #[cold]
    #[inline(never)]
    fn unqueued_take(&mut self) -> Option<Result<Option<Read>, BodyError>> {
        // Acquire, with the lock: the receiver is in the tail.
        let flags = self.channel.flags.load(Ordering::Acquire);
        if flags & QUEUED != 0 {
            self.queue = self.channel.lock().receiver.take();
            return None;
        }
        if flags & (FINISHED | FAILED) == 0 {
            return Some(Ok(None));
        }
        Some(self.ended(0, flags).map(Some))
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
        match self.ending(size) {
            Some(ended) => ended.map(Some),
            None => Ok((size != 0).then(|| Read::more(size))),
        }
    }

    // Tell the writer of the `size` bytes a read added, and end the body if
    // its data ended with them; `None` while more may come.
    #[inline]
    fn ending(&mut self, size: usize) -> Option<Result<Read, BodyError>> {
        if size != 0 {
            self.publish(size);
        }
        let Some(queue) = &self.queue else {
            return Some(Ok(Read::ended()));
        };
        // Once every sender is gone, what is ready is all there is.
        if self.front.is_some() || !queue.is_closed() || queue.ready_values().next().is_some() {
            return None;
        }
        let flags = self.channel.flags.load(Ordering::Acquire);
        Some(self.ended(size, flags))
    }

    // The read that added `size` bytes, once every piece is read and the
    // writer has closed output, as `flags` say how.
    #[inline]
    fn ended(&mut self, size: usize, flags: u8) -> Result<Read, BodyError> {
        if flags & FINISHED == 0 {
            // Failed: what was read is kept, and the next read fails.
            if size != 0 {
                return Ok(Read::more(size));
            }
            return Err(self.fail());
        }
        let trailers = if flags & TRAILERS != 0 {
            self.channel.lock().trailers.take()
        } else {
            None
        };
        Ok(Read::last(size, trailers))
    }

    // The body failed: drop what is queued, and return its error.
    #[cold]
    fn fail(&mut self) -> BodyError {
        self.let_go();
        self.channel.error()
    }

    // Drop what is queued, and the queue, the writer's receiver included
    // if this had not taken it.
    fn let_go(&mut self) {
        self.front = None;
        if self.queue.take().is_none() && !self.closed {
            // After `READ_CLOSED` or `FAILED`, which a writer making the
            // queue meanwhile looks at under the lock.
            let receiver = self.channel.lock().receiver.take();
            drop(receiver);
        }
        self.closed = true;
    }

    // Wait until the writer makes the queue or closes output.
    #[cold]
    async fn unqueued(&self, cancellation: &Cancellation) -> Result<(), BodyError> {
        let started = |flags: u8| flags & (QUEUED | FINISHED | FAILED) != 0;
        if started(self.channel.flags.load(Ordering::Acquire)) {
            return Ok(());
        }
        #[cfg(test)]
        tests::at(tests::Point::BeforeReadWaiting);
        // Listen before saying so, and looking again, so that a writer that
        // finds `READ_WAITING` notifies this.
        event_listener::listener!(self.channel.readable => listener);
        let flags = self.channel.flags.fetch_or(READ_WAITING, Ordering::AcqRel);
        if !started(flags) {
            cancellable(listener, cancellation).await?;
        }
        Ok(())
    }

    // `is_empty` without a queue.
    #[cold]
    fn unqueued_empty(&self) -> bool {
        if self.closed {
            return true;
        }
        let flags = self.channel.flags.load(Ordering::Acquire);
        if flags & QUEUED != 0 {
            let tail = self.channel.lock();
            let queue = tail.receiver.as_ref().expect("the queue the writer made");
            return self.channel.flags.load(Ordering::Acquire) & FAILED != 0
                || (queue.is_closed() && queue.ready_values().next().is_none());
        }
        flags & (FINISHED | FAILED) != 0
    }

    // `available` without a queue, looking at the receiver the writer left.
    #[cold]
    fn unqueued_available(&self) -> Available {
        if self.closed {
            return Available::UNKNOWN;
        }
        let flags = self.channel.flags.load(Ordering::Acquire);
        if flags & QUEUED == 0 {
            // Nothing queued: the end, once the writer closed output.
            return self.offer(0, flags & (FINISHED | FAILED) != 0, flags);
        }
        let (size, closed) = {
            let tail = self.channel.lock();
            let queue = tail.receiver.as_ref().expect("the queue the writer made");
            let closed = queue.is_closed();
            let size = queue.ready_values().map(|piece| piece.len()).sum::<usize>();
            (size, closed)
        };
        let flags = self.channel.flags.load(Ordering::Acquire);
        self.offer(size, closed, flags)
    }

    // Promise the next read `size` bytes, ending the body if the writer has
    // closed output, as `closed` and `flags` say, unless a promise stands.
    #[inline]
    fn offer(&self, size: usize, closed: bool, flags: u8) -> Available {
        if flags & FAILED != 0 {
            return Available::UNKNOWN;
        }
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

impl ReadableBody for BodyReader {
    type Error = BodyError;

    fn is_empty(&self) -> bool {
        let Some(queue) = &self.queue else {
            return self.unqueued_empty();
        };
        self.channel.flags.load(Ordering::Acquire) & FAILED != 0
            || (self.front.is_none() && queue.is_closed() && queue.ready_values().next().is_none())
    }
    fn length(&self) -> Option<u64> {
        self.channel.length
    }
    fn close(&mut self, error: Option<BodyError>) {
        *self.promised.get_mut() = 0;
        // AcqRel: a writer that set `WRITE_WAITING` before this listened
        // before it, so the notify finds its listener.
        let flags = match error {
            Some(error) => self.channel.fail(error, READ_CLOSED),
            None => self.channel.flags.fetch_or(READ_CLOSED, Ordering::AcqRel),
        };
        self.let_go();
        if flags & WRITE_WAITING != 0 {
            self.channel.writable.notify(usize::MAX);
        }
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
            // `take` found the body open, and nothing ready.
            let Self {
                channel,
                queue,
                front,
                ..
            } = self;
            let Some(queue) = queue.as_mut() else {
                #[cfg(test)]
                tests::at(tests::Point::BeforeUnqueued);
                self.unqueued(cancellation).await?;
                continue;
            };
            let mut size = 0;
            let received = cancellable(
                poll_fn(|context| {
                    // As `take` does: a failure before the wake discards
                    // what is queued.
                    if channel.flags.load(Ordering::Acquire) & FAILED != 0 {
                        return Poll::Ready(None);
                    }
                    #[cfg(test)]
                    tests::at(tests::Point::BeforeReceive);
                    queue
                        .poll_receive(context, 1, |piece| {
                            size = give(buffer, front, piece.0, limit);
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
            // A read that received returns: the data it added, since no
            // `Piece` is empty and the limit is above 0, or, having received
            // nothing because every sender has gone, the end, or the failure
            // of a writer that failed after the look above.
            return self.ending(size).unwrap_or(Ok(Read::more(size)));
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
            return self.unqueued_available();
        };
        // Closed first: once every sender is gone, what is ready is all
        // there is, and the flags say how the body ended.
        let closed = queue.is_closed();
        let flags = self.channel.flags.load(Ordering::Acquire);
        let size = self.front.as_ref().map_or(0, |piece| piece.len())
            + queue.ready_values().map(|piece| piece.len()).sum::<usize>();
        self.offer(size, closed, flags)
    }
}

impl BodyWriter {
    // Whether output may still queue data.
    #[inline]
    fn writable(&self) -> Result<(), BodyError> {
        self.channel.writable()?;
        if self.closed {
            return Err(BodyError::Closed);
        }
        Ok(())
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
            // wakes this, and say so, so that the reader's close does.
            event_listener::listener!(self.channel.writable => listener);
            #[cfg(test)]
            tests::at(tests::Point::BeforeWriteWaiting);
            self.channel.writable_waiting()?;
            if let Some(free) = self.sent.room(&self.channel, size, piece) {
                return Ok(free);
            }
            cancellable(listener, cancellation).await?;
        }
    }

    // Queue `piece`, for which `room` found room.
    #[inline]
    fn send(&mut self, data: SharedBuffer) -> Result<(), BodyError> {
        // Empty data is no piece, and queues nothing.
        let Some(piece) = Piece::new(data) else {
            return Ok(());
        };
        let size = piece.len();
        #[cfg(test)]
        tests::at(tests::Point::BeforeSend);
        if self.queue.is_none() {
            self.start();
        }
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

    // Make the queue, for the first piece, and leave its receiver for the
    // reader, unless the reader closed: the piece then finds the queue
    // closed.
    #[cold]
    #[inline(never)]
    fn start(&mut self) {
        let (sender, receiver) = bounded_queue(self.channel.chunk_count_limit);
        let (flags, unread) = {
            let mut tail = self.channel.lock();
            // Under the lock, which a reader closing meanwhile takes after
            // setting `READ_CLOSED`, to drop a receiver left here.
            if self.channel.flags.load(Ordering::Acquire) & READ_CLOSED == 0 {
                tail.receiver = Some(receiver);
                let flags = self.channel.flags.fetch_or(QUEUED, Ordering::AcqRel);
                (flags, None)
            } else {
                (0, Some(receiver))
            }
        };
        drop(unread);
        if flags & READ_WAITING != 0 {
            self.channel.readable.notify(1);
        }
        self.queue = Some(sender);
    }

    // Close output, once: with an error, which drops what is queued, or with
    // the end and any trailers.
    fn finish(&mut self, trailers: Option<Fields>, error: Option<BodyError>) {
        if std::mem::replace(&mut self.closed, true) {
            return;
        }
        let flags = match (error, trailers) {
            (Some(error), _) => self.channel.fail(error, 0),
            (None, Some(trailers)) => {
                self.channel.lock().trailers = Some(trailers);
                self.channel
                    .flags
                    .fetch_or(FINISHED | TRAILERS, Ordering::AcqRel)
            }
            (None, None) => self.channel.flags.fetch_or(FINISHED, Ordering::AcqRel),
        };
        // The queue's only sender: its end wakes the reader if it waits.
        // Without one, a reader may wait on `readable`.
        match self.queue.take() {
            Some(queue) => drop(queue),
            None if flags & READ_WAITING != 0 => {
                self.channel.readable.notify(1);
            }
            None => {}
        }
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
        if !self.closed {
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

    // A place where a half on another thread may act between two steps of
    // this one.
    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(super) enum Point {
        // `take`, after it found the body not failed.
        AfterFailureCheck,
        // `read`, before it waits for the writer to make the queue.
        BeforeUnqueued,
        // `unqueued`, between its first look and saying it waits.
        BeforeReadWaiting,
        // `room`, between finding no room and saying it waits.
        BeforeWriteWaiting,
        // `send`, after `room` found room.
        BeforeSend,
        // `read`'s wait for a piece, after it found the body not failed.
        BeforeReceive,
    }

    // What the other half does at a `Point`.
    type Step = Box<dyn FnOnce()>;

    std::thread_local! {
        // Run once by the next step at its point on this thread.
        static AT: RefCell<Option<(Point, Step)>> = const { RefCell::new(None) };
    }

    pub(super) fn at(point: Point) {
        let hook = AT.with(|hook| {
            let mut hook = hook.borrow_mut();
            if hook.as_ref().is_some_and(|(at, _)| *at == point) {
                hook.take()
            } else {
                None
            }
        });
        if let Some((_, hook)) = hook {
            hook();
        }
    }

    fn when(point: Point, hook: impl FnOnce() + 'static) {
        AT.with(|at| *at.borrow_mut() = Some((point, Box::new(hook))));
    }

    // Whether the hook `when` set has run.
    fn ran() -> bool {
        AT.with(|at| at.borrow().is_none())
    }

    #[test]
    fn a_writer_gone_while_a_read_starts_to_wait_fails_that_read() {
        let never = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        block_on(writer.write_all(b"a", &never)).unwrap();
        let mut buffer = BufferList::new();
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::more(1))
        );
        // The writer fails after the read found the body open and before it
        // looks at the queue, which every sender has then left.
        when(Point::BeforeReceive, move || drop(writer));
        let read = block_on(futures_lite::future::poll_once(body.read(
            &mut buffer,
            usize::MAX,
            &never,
        )));
        assert!(ran());
        assert!(matches!(read, Some(Err(BodyError::Abandoned))));
    }

    #[test]
    fn a_reader_closed_after_a_write_found_room_fails_the_write_and_drops_that_piece() {
        let never = Cancellation::never();
        for error in [None, Some(BodyError::Closed)] {
            let expected = error.as_ref().map(ToString::to_string);
            let (body, mut writer) = BodyReader::bounded(64, 4);
            let mut buffer = BufferList::new();
            buffer.push(SharedBuffer::from(b"ab".to_vec()));
            buffer.push(SharedBuffer::from(b"cd".to_vec()));
            let mut body = Some(body);
            when(Point::BeforeSend, move || body.take().unwrap().close(error));
            let failed = block_on(writer.write(&mut buffer, None, &never)).unwrap_err();
            match expected {
                None => assert!(matches!(failed, BodyError::Abandoned)),
                Some(expected) => assert_eq!(failed.to_string(), expected),
            }
            // The first piece is dropped, and the buffer keeps the rest.
            assert_eq!(buffer.len(), 2);
        }
    }

    #[test]
    fn a_reader_closed_after_a_copying_write_found_room_fails_the_write() {
        let never = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        // The queue made already: the piece finds the reader's end gone.
        block_on(writer.write_all(b"a", &never)).unwrap();
        let mut buffer = BufferList::new();
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::more(1))
        );
        let mut body = Some(body);
        when(Point::BeforeSend, move || body.take().unwrap().close(None));
        assert!(matches!(
            block_on(writer.write_all(b"b", &never)),
            Err(BodyError::Abandoned)
        ));
    }

    #[test]
    fn a_reader_closed_before_a_full_write_says_it_waits_fails_the_write() {
        let never = Cancellation::never();
        let (body, mut writer) = BodyReader::bounded(1, 4);
        block_on(writer.write_all(b"a", &never)).unwrap();
        let mut body = Some(body);
        when(Point::BeforeWriteWaiting, move || {
            body.take().unwrap().close(None)
        });
        let written = block_on(futures_lite::future::poll_once(
            writer.write_all(b"b", &never),
        ));
        assert!(ran());
        assert!(matches!(written, Some(Err(BodyError::Abandoned))));
    }

    #[test]
    fn a_writer_gone_after_a_read_found_the_body_open_fails_that_read() {
        let never = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        block_on(writer.write_all(b"a", &never)).unwrap();
        let mut buffer = BufferList::new();
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::more(1))
        );
        when(Point::AfterFailureCheck, move || drop(writer));
        assert!(matches!(
            body.try_read(&mut buffer, usize::MAX),
            Err(BodyError::Abandoned)
        ));
    }

    #[test]
    fn empty_data_queues_no_piece() {
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        writer.send(SharedBuffer::from_static(b"")).unwrap();
        // Nothing was sent, so the queue was not made.
        assert!(writer.queue.is_none());
        assert_eq!(writer.sent.count, 0);
        writer.send(SharedBuffer::from(b"a".to_vec())).unwrap();
        writer.send(SharedBuffer::from_static(b"")).unwrap();
        assert_eq!(writer.sent.count, 1);
        let mut buffer = BufferList::new();
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::more(1))
        );
    }

    #[test]
    fn a_read_finds_the_queue_the_writer_made_before_it_waits() {
        let never = Cancellation::never();
        for point in [Point::BeforeUnqueued, Point::BeforeReadWaiting] {
            let (mut body, writer) = BodyReader::bounded(64, 4);
            let writer = Rc::new(RefCell::new(writer));
            let writing = Rc::clone(&writer);
            when(point, move || {
                block_on(writing.borrow_mut().write_all(b"a", &Cancellation::never())).unwrap();
            });
            let mut buffer = BufferList::new();
            let read = block_on(futures_lite::future::poll_once(body.read(
                &mut buffer,
                usize::MAX,
                &never,
            )));
            assert!(ran());
            assert_eq!(read.unwrap().unwrap(), Read::more(1));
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
