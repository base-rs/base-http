// Released under the MIT License.
// Copyright, 2024-2026, by Samuel Williams.

use super::{BodyError, BufferList, End, Read, ReadableBody, SharedBuffer, WritableBody};
use crate::{Fields, future::cancellable};
use base_scheduler::Cancellation;
use event_listener::Event;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

struct State {
    pieces: VecDeque<SharedBuffer>,
    bytes: usize,
    trailers: Option<Fields>,
    read_closed: bool,
    write_closed: bool,
    error: Option<BodyError>,
}

pub(crate) struct Channel {
    state: Mutex<State>,
    readable: Event,
    writable: Event,
    size_limit: usize,
    chunk_count_limit: usize,
    length: Option<u64>,
}

impl Channel {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // The unique writer calls this at most once, from `close_write` or its drop, and never after finishing with the end, so output is still open here.
    pub(crate) fn finish(&self, mut error: Option<BodyError>) {
        let discarded = {
            let mut state = self.lock();
            let discarded = if error.is_some() {
                if state.error.is_none() {
                    state.error = error.take();
                }
                state.bytes = 0;
                state.trailers = None;
                std::mem::take(&mut state.pieces)
            } else {
                VecDeque::new()
            };
            state.write_closed = true;
            discarded
        };
        self.readable.notify(usize::MAX);
        self.writable.notify(usize::MAX);
        drop(discarded);
    }

    // Give up to `limit` bytes from the front of the queue to `buffer`, or
    // report the end, returning what was read; `None` when nothing is ready.
    // A piece longer than the limit is split, and the rest stays queued. An
    // error is the channel's.
    fn take(&self, buffer: &mut BufferList, limit: usize) -> Result<Option<Read>, BodyError> {
        let mut state = self.lock();
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        if limit > 0
            && let Some(front) = state.pieces.front_mut()
        {
            let piece = if front.len() <= limit {
                state.pieces.pop_front().expect("a front piece")
            } else {
                front.split_to(limit)
            };
            let size = piece.len();
            state.bytes -= size;
            buffer.give(piece);
            let read = if state.write_closed && state.pieces.is_empty() {
                Read::last(size, state.trailers.take())
            } else {
                Read::more(size)
            };
            drop(state);
            self.writable.notify(usize::MAX);
            return Ok(Some(read));
        }
        if state.write_closed && state.pieces.is_empty() {
            return Ok(Some(Read::last(0, state.trailers.take())));
        }
        if state.read_closed {
            return Ok(Some(Read::ended()));
        }
        Ok(None)
    }
}

// Whether the writer may still queue data.
fn writable(state: &State) -> Result<(), BodyError> {
    if let Some(error) = &state.error {
        return Err(error.clone());
    }
    if state.read_closed {
        return Err(BodyError::Abandoned);
    }
    if state.write_closed {
        return Err(BodyError::Closed);
    }
    Ok(())
}

fn fields_length(fields: &Fields) -> usize {
    fields.pairs().iter().fold(0usize, |sum, field| {
        sum.saturating_add(field.name().len())
            .saturating_add(field.value().len())
    })
}

/// The readable half of a bounded, single-producer body.
///
/// The size limit counts data and trailer name/value bytes; the chunk count
/// limit counts each piece of data queued, and trailers wait for a piece's
/// room under it without counting against it. Data is queued without a copy, in pieces
/// that fit the size limit, however the writer's buffer holds it: a segment
/// of the buffer that fits waits for room and is queued whole, and a longer
/// one is taken in views of the same bytes. Data from the buffer's own
/// storage is taken as [`BufferList::take_front`] takes it, shared when the
/// piece is a large part of its storage and copied otherwise, so that the
/// storage queued pieces keep alive stays near the data they hold.
/// Trailers larger than the size limit are rejected rather than waiting
/// forever.
/// Owners may retain additional storage. Dropping/closing the reader abandons
/// queued data and wakes the writer. A temporarily empty open body is neither
/// ready nor exhausted.
pub struct BodyReader {
    channel: Arc<Channel>,
}

/// The unique output half of a [`BodyReader`] body.
///
/// Finish by writing with an [`End`] or with `close_write(None)` to preserve
/// queued data. An error closes immediately and discards queued data. Dropping
/// unfinished output reports abandonment. A cancelled or pending write leaves
/// what it had not queued in its buffer.
pub struct BodyWriter {
    channel: Arc<Channel>,
    closed: bool,
}

impl BodyReader {
    /// Create independently movable input/output halves. Panics for zero limits.
    pub fn bounded(size_limit: usize, chunk_count_limit: usize) -> (Self, BodyWriter) {
        Self::pair(size_limit, chunk_count_limit, None)
    }

    /// Declare total representation length; protocol framing checks actual size.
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
        let channel = Arc::new(Channel {
            state: Mutex::new(State {
                pieces: VecDeque::new(),
                bytes: 0,
                trailers: None,
                read_closed: false,
                write_closed: false,
                error: None,
            }),
            readable: Event::new(),
            writable: Event::new(),
            size_limit,
            chunk_count_limit,
            length,
        });
        (
            Self {
                channel: Arc::clone(&channel),
            },
            BodyWriter {
                channel,
                closed: false,
            },
        )
    }
}

impl ReadableBody for BodyReader {
    type Error = BodyError;

    fn is_empty(&self) -> bool {
        let state = self.channel.lock();
        state.pieces.is_empty() && (state.read_closed || state.write_closed)
    }
    fn length(&self) -> Option<u64> {
        self.channel.length
    }
    fn close(&mut self, error: Option<BodyError>) {
        let discarded = {
            let mut state = self.channel.lock();
            state.read_closed = true;
            state.bytes = 0;
            state.trailers = None;
            if state.error.is_none() {
                state.error = error;
            }
            std::mem::take(&mut state.pieces)
        };
        self.channel.readable.notify(usize::MAX);
        self.channel.writable.notify(usize::MAX);
        drop(discarded);
    }

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, BodyError> {
        loop {
            cancellation.check()?;
            // Register before examining the condition to avoid lost wakeups.
            event_listener::listener!(self.channel.readable => listener);
            if let Some(read) = self.channel.take(buffer, limit)? {
                return Ok(read);
            }
            // At a limit of 0 a read returns at once.
            if limit == 0 {
                return Ok(Read::more(0));
            }
            cancellable(listener, cancellation).await?;
        }
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, BodyError> {
        self.channel.take(buffer, limit)
    }
}

impl BodyWriter {
    /// Queue all of the buffer's data, a segment at a time, in pieces that
    /// fit the size limit, waiting for room as the reader takes them; when
    /// `end` is given, close output with its trailers once the data is
    /// queued. Capacity counts data bytes and trailer name/value bytes, plus
    /// every queued piece against the chunk count limit, which trailers wait for
    /// room under; trailers larger than the size limit are refused. A
    /// cancelled or dropped write leaves what it had not queued in the
    /// buffer, and output open, and drops `end`: a caller that may retry
    /// keeps a clone of an end carrying trailers.
    pub async fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> Result<(), BodyError> {
        cancellation.check()?;
        let (end, mut trailers) = match end {
            Some(end) => (true, end.into_trailers()),
            None => (false, None),
        };
        // An empty buffer queues nothing, but fails as any write would once
        // output is closed; other writes check under the loop's lock.
        if buffer.is_empty() && !end {
            return writable(&self.channel.lock());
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
        loop {
            if buffer.is_empty() && !end {
                return Ok(());
            }
            // The room the front of the buffer needs: its first segment whole
            // when it fits the limit, and otherwise as much as fits; once the
            // buffer is empty, which happens here only at the end, the
            // trailers whole.
            let needed = if buffer.is_empty() {
                trailer_length
            } else {
                buffer
                    .front()
                    .map(<[u8]>::len)
                    .filter(|&length| length <= size_limit)
                    .unwrap_or(1)
            };
            event_listener::listener!(self.channel.writable => listener);
            {
                let mut state = self.channel.lock();
                writable(&state)?;
                let room = state.pieces.len() < self.channel.chunk_count_limit
                    && state.bytes <= size_limit - needed;
                if buffer.is_empty() && (needed == 0 || room) {
                    // The end, with any trailers.
                    state.bytes += needed;
                    state.trailers = trailers.take();
                    state.write_closed = true;
                    self.closed = true;
                    drop(state);
                    self.channel.readable.notify(usize::MAX);
                    return Ok(());
                }
                if !buffer.is_empty() && room {
                    let piece = buffer
                        .take_front(size_limit - state.bytes)
                        .expect("a buffer with data has a front segment");
                    state.bytes += piece.len();
                    state.pieces.push_back(piece);
                    drop(state);
                    self.channel.readable.notify(usize::MAX);
                    continue;
                }
            }
            cancellable(listener, cancellation).await?;
        }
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
        writable(&self.channel.lock())?;
        let size_limit = self.channel.size_limit;
        while !bytes.is_empty() {
            event_listener::listener!(self.channel.writable => listener);
            {
                let mut state = self.channel.lock();
                writable(&state)?;
                if state.pieces.len() < self.channel.chunk_count_limit && state.bytes < size_limit {
                    let n = bytes.len().min(size_limit - state.bytes);
                    state.bytes += n;
                    state
                        .pieces
                        .push_back(SharedBuffer::from(Arc::<[u8]>::from(&bytes[..n])));
                    bytes = &bytes[n..];
                    drop(state);
                    self.channel.readable.notify(usize::MAX);
                    continue;
                }
            }
            cancellable(listener, cancellation).await?;
        }
        Ok(())
    }

    pub async fn flush(&mut self, cancellation: &Cancellation) -> Result<(), BodyError> {
        cancellation.check()?;
        let state = self.channel.lock();
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        if state.read_closed {
            return Err(BodyError::Abandoned);
        }
        // Queued data is already visible to the consumer. The protocol
        // writer, rather than this queue, owns transport flushing.
        Ok(())
    }

    pub fn close_write(&mut self, error: Option<BodyError>) {
        if !self.closed {
            self.closed = true;
            self.channel.finish(error);
        }
    }

    pub fn abort(&mut self) {
        self.close_write(Some(BodyError::Abandoned));
    }
}

impl Drop for BodyReader {
    fn drop(&mut self) {
        let discarded = {
            let mut state = self.channel.lock();
            state.read_closed = true;
            state.bytes = 0;
            state.trailers = None;
            std::mem::take(&mut state.pieces)
        };
        self.channel.writable.notify(usize::MAX);
        drop(discarded);
    }
}

impl Drop for BodyWriter {
    fn drop(&mut self) {
        if !self.closed {
            self.channel.finish(Some(BodyError::Abandoned));
        }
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
