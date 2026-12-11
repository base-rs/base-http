// Released under the MIT License.
// Copyright, 2024-2026, by Samuel Williams.

use super::{BodyError, Frame, ReadableBody, Segment, WritableBody, frame::Piece};
use crate::{Fields, future::cancellable};
use base_scheduler::Cancellation;
use event_listener::Event;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

struct State {
    pieces: VecDeque<Piece>,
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
    max_bytes: usize,
    max_chunks: usize,
    length: Option<u64>,
}

impl Channel {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // The unique writer calls this at most once, from `close_write` or its drop, and never after finishing with an ended frame, so output is still open here.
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

    // Give the front of the queue to `frame`, or mark its end, reporting
    // whether it did either; an error is the channel's.
    fn take(&self, frame: &mut Frame<'_>) -> Result<bool, BodyError> {
        let mut state = self.lock();
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        if frame.is_full() {
            return Ok(false);
        }
        if let Some(piece) = state.pieces.pop_front() {
            state.bytes -= piece.len();
            frame.give_segment(Segment(piece));
            if state.write_closed && state.pieces.is_empty() {
                let trailers = state.trailers.take();
                frame.end(trailers);
            }
            drop(state);
            self.writable.notify(usize::MAX);
            return Ok(true);
        }
        if state.write_closed {
            let trailers = state.trailers.take();
            frame.end(trailers);
            return Ok(true);
        }
        if state.read_closed {
            frame.end(None);
            return Ok(true);
        }
        Ok(false)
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
/// Byte limits count data and trailer name/value bytes; the chunk limit counts
/// each piece of data queued, and trailers wait for a piece's room under it
/// without counting against it. Data is queued in pieces that
/// fit the byte limit, however the writer's frame holds it: given data that
/// fits waits for room and is queued whole, and given data larger than the
/// limit is shared and taken in views of the same bytes, without a copy.
/// Trailers larger than the byte limit are rejected rather than waiting
/// forever.
/// Owners may retain additional storage. Dropping/closing the reader abandons
/// queued data and wakes the writer. A temporarily empty open body is neither
/// ready nor exhausted.
pub struct BodyReader {
    channel: Arc<Channel>,
}

/// The unique output half of a [`BodyReader`] body.
///
/// Finish by writing an ended frame or with `close_write(None)` to preserve
/// queued data. An error closes immediately and discards queued data. Dropping
/// unfinished output reports abandonment. A cancelled or pending write leaves
/// what it had not queued in its frame.
pub struct BodyWriter {
    channel: Arc<Channel>,
    closed: bool,
}

impl BodyReader {
    /// Create independently movable input/output halves. Panics for zero limits.
    pub fn bounded(max_bytes: usize, max_chunks: usize) -> (Self, BodyWriter) {
        Self::pair(max_bytes, max_chunks, None)
    }

    /// Declare total representation length; protocol framing checks actual size.
    pub fn with_length(max_bytes: usize, max_chunks: usize, length: u64) -> (Self, BodyWriter) {
        Self::pair(max_bytes, max_chunks, Some(length))
    }

    fn pair(max_bytes: usize, max_chunks: usize, length: Option<u64>) -> (Self, BodyWriter) {
        assert!(max_bytes > 0, "body byte limit must be positive");
        assert!(max_chunks > 0, "body chunk limit must be positive");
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
            max_bytes,
            max_chunks,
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

    fn is_ready(&self) -> bool {
        let state = self.channel.lock();
        !state.pieces.is_empty() || state.read_closed || state.write_closed
    }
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
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> Result<(), BodyError> {
        loop {
            cancellation.check()?;
            // Register before examining the condition to avoid lost wakeups.
            event_listener::listener!(self.channel.readable => listener);
            if self.channel.take(frame)? || frame.is_full() {
                return Ok(());
            }
            cancellable(listener, cancellation).await?;
        }
    }

    fn try_read(&mut self, frame: &mut Frame<'_>) -> Result<bool, BodyError> {
        self.channel.take(frame)
    }
}

impl BodyWriter {
    /// Queue all of the frame's data, taking data given to it without a copy
    /// and copying data from its own buffer, in pieces that fit the byte
    /// limit, waiting for room as the reader takes them; when the frame is
    /// ended, close output with its trailers once its data is queued.
    /// Capacity counts data bytes and trailer name/value bytes, plus every
    /// queued piece against the chunk limit, which trailers wait for room
    /// under; trailers larger than the byte
    /// limit are refused.
    pub async fn write(
        &mut self,
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> Result<(), BodyError> {
        cancellation.check()?;
        // An empty frame queues nothing, but fails as any write would once
        // output is closed; other writes check under the loop's lock.
        if frame.is_empty() && !frame.is_end() {
            return writable(&self.channel.lock());
        }
        let max_bytes = self.channel.max_bytes;
        loop {
            if frame.is_empty() && !frame.is_end() {
                return Ok(());
            }
            // The room the front of the frame needs: given data whole when
            // it fits the limit, and otherwise as much as fits, as for data
            // in the frame's own buffer; the trailers whole.
            let needed = if frame.is_empty() {
                frame.trailers().map_or(0, fields_length)
            } else {
                frame
                    .given_front()
                    .filter(|&length| length <= max_bytes)
                    .unwrap_or(1)
            };
            if needed > max_bytes {
                return Err(BodyError::ChunkTooLarge {
                    length: needed,
                    limit: max_bytes,
                });
            }
            event_listener::listener!(self.channel.writable => listener);
            {
                let mut state = self.channel.lock();
                writable(&state)?;
                let room = state.pieces.len() < self.channel.max_chunks
                    && state.bytes <= max_bytes - needed;
                if frame.is_empty() && (needed == 0 || room) {
                    // The end, with any trailers.
                    state.bytes += needed;
                    state.trailers = frame.take_trailers();
                    state.write_closed = true;
                    self.closed = true;
                    drop(state);
                    self.channel.readable.notify(usize::MAX);
                    return Ok(());
                }
                if !frame.is_empty() && room {
                    let fits = max_bytes - state.bytes;
                    // Given data is taken without a copy, shared when it does
                    // not fit whole; own data is copied.
                    let piece = frame.take_piece(fits).unwrap_or_else(|| {
                        let data = frame.data();
                        let n = data.len().min(fits);
                        let piece = data[..n].to_vec();
                        frame.advance(n);
                        Piece::Owned(piece)
                    });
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
    /// the byte limit, waiting for room as the reader takes them. A cancelled
    /// write may have queued part of them.
    pub async fn write_all(
        &mut self,
        mut bytes: &[u8],
        cancellation: &Cancellation,
    ) -> Result<(), BodyError> {
        cancellation.check()?;
        writable(&self.channel.lock())?;
        let max_bytes = self.channel.max_bytes;
        while !bytes.is_empty() {
            event_listener::listener!(self.channel.writable => listener);
            {
                let mut state = self.channel.lock();
                writable(&state)?;
                if state.pieces.len() < self.channel.max_chunks && state.bytes < max_bytes {
                    let n = bytes.len().min(max_bytes - state.bytes);
                    state.bytes += n;
                    state.pieces.push_back(Piece::Owned(bytes[..n].to_vec()));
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
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> Result<(), BodyError> {
        BodyWriter::write(self, frame, cancellation).await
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
