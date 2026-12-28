// Released under the MIT License.
// Copyright, 2019-2026, by Samuel Williams.
// Copyright, 2020, by Bryan Powell.
// Copyright, 2025, by William T. Nelson.

use super::{Available, BodyError, BufferList, Read, ReadableBody, SharedBuffer};
use base_scheduler::{Cancellation, Cancelled};

/// An in-memory, replayable sequence of chunks.
///
/// Reads give each chunk to the reader's buffer as [`SharedBuffer`], following
/// Socketry's buffered body, so a cached or static body is written from where
/// it is, and closing preserves the chunks for rewinding. A read with a limit
/// shorter than the chunk gives the chunk's front, without a copy, and the
/// next read the rest. A `Vec<u8>` chunk is
/// kept behind an `Arc` without a copy when the body is built. Once a read
/// has reported the end, or the body was closed, reads keep reporting the
/// end and writes are refused, until the body is rewound or cleared.
#[derive(Clone, Debug)]
pub struct BufferedBody {
    chunks: Chunks,
    index: usize,
    // The bytes of the chunk at `index` already given.
    offset: usize,
    // Whether a read reported the end, or the body was closed.
    ended: bool,
    length: Option<u64>,
}

// Keep the common single-chunk response allocation-free beyond its chunk.
// Multiple chunks retain their original order.
#[derive(Clone, Debug)]
enum Chunks {
    Empty,
    One(SharedBuffer),
    Many(Vec<SharedBuffer>),
}

impl Chunks {
    fn as_slice(&self) -> &[SharedBuffer] {
        match self {
            Self::Empty => &[],
            Self::One(chunk) => std::slice::from_ref(chunk),
            Self::Many(chunks) => chunks,
        }
    }

    fn push(&mut self, chunk: SharedBuffer) {
        match self {
            Self::Empty => *self = Self::One(chunk),
            Self::Many(chunks) => chunks.push(chunk),
            Self::One(_) => {
                let Self::One(first) = std::mem::replace(self, Self::Empty) else {
                    unreachable!();
                };
                *self = Self::Many(vec![first, chunk]);
            }
        }
    }
}

impl BufferedBody {
    pub fn new<C: Into<SharedBuffer>>(chunks: impl IntoIterator<Item = C>) -> Self {
        let mut iter = chunks.into_iter().map(Into::into);
        let chunks = match iter.next() {
            None => Chunks::Empty,
            Some(first) => match iter.next() {
                None => Chunks::One(first),
                Some(second) => {
                    let mut chunks = vec![first, second];
                    chunks.extend(iter);
                    Chunks::Many(chunks)
                }
            },
        };
        let length = chunks.as_slice().iter().try_fold(0u64, |sum, chunk| {
            u64::try_from(chunk.len())
                .ok()
                .and_then(|length| sum.checked_add(length))
        });
        Self {
            chunks,
            index: 0,
            offset: 0,
            ended: false,
            length,
        }
    }

    // A body of one chunk, built without walking an iterator.
    #[inline]
    fn one(chunk: SharedBuffer) -> Self {
        let length = u64::try_from(chunk.len()).ok();
        Self {
            chunks: Chunks::One(chunk),
            index: 0,
            offset: 0,
            ended: false,
            length,
        }
    }

    /// All original chunks, including data already read.
    pub fn chunks(&self) -> &[SharedBuffer] {
        self.chunks.as_slice()
    }

    /// Read immediately available memory without scheduling an operation:
    /// the rest of the next chunk.
    pub fn read_chunk(&mut self) -> Option<SharedBuffer> {
        let chunk = self.chunks.as_slice().get(self.index)?.range(self.offset..);
        self.index += 1;
        self.offset = 0;
        Some(chunk)
    }

    /// A buffered representation with an independent cursor at the beginning.
    pub fn buffered(&self) -> Self {
        Self {
            chunks: self.chunks.clone(),
            index: 0,
            offset: 0,
            ended: false,
            length: self.length,
        }
    }

    /// Append a chunk, including after earlier chunks have been read, until a
    /// read has reported the end or the body was closed, after which the
    /// chunk is refused with [`BodyError::Closed`], since a body's end is
    /// final; rewinding or clearing the body allows writes again.
    pub fn write(&mut self, chunk: impl Into<SharedBuffer>) -> Result<(), BodyError> {
        if self.ended {
            return Err(BodyError::Closed);
        }
        let chunk = chunk.into();
        self.length = self
            .length
            .zip(u64::try_from(chunk.len()).ok())
            .and_then(|(length, added)| length.checked_add(added));
        self.chunks.push(chunk);
        Ok(())
    }

    pub fn clear(&mut self) {
        self.chunks = Chunks::Empty;
        self.index = 0;
        self.offset = 0;
        self.ended = false;
        self.length = Some(0);
    }

    // Whether no unread byte remains.
    fn exhausted(&self) -> bool {
        let chunks = self.chunks.as_slice();
        chunks
            .get(self.index)
            .is_none_or(|chunk| chunk.len() == self.offset)
            && chunks[(self.index + 1).min(chunks.len())..]
                .iter()
                .all(|chunk| chunk.is_empty())
    }

    // Give up to `limit` bytes of the next nonempty chunk to the buffer,
    // reporting the end with the last, as every read does.
    #[inline]
    fn fill(&mut self, buffer: &mut BufferList, limit: usize) -> Read {
        if self.ended {
            return Read::ended();
        }
        let chunks = self.chunks.as_slice();
        let mut size = 0;
        while limit > 0
            && let Some(chunk) = chunks.get(self.index)
        {
            let rest = chunk.len() - self.offset;
            if rest == 0 {
                self.index += 1;
                self.offset = 0;
                continue;
            }
            size = rest.min(limit);
            buffer.give_part(chunk, self.offset..self.offset + size);
            self.offset += size;
            if self.offset == chunk.len() {
                self.index += 1;
                self.offset = 0;
            }
            break;
        }
        if self.exhausted() {
            self.index = chunks.len();
            self.offset = 0;
            self.ended = true;
            return Read::last(size, None);
        }
        Read::more(size)
    }
}

impl Default for BufferedBody {
    fn default() -> Self {
        Self {
            chunks: Chunks::Empty,
            index: 0,
            offset: 0,
            ended: false,
            length: Some(0),
        }
    }
}

macro_rules! from_chunk {
    ($($type:ty),*) => {
        $(impl From<$type> for BufferedBody {
            #[inline]
            fn from(chunk: $type) -> Self {
                Self::one(chunk.into())
            }
        })*
    };
}

from_chunk!(SharedBuffer, Vec<u8>, String, &'static [u8], &'static str);

impl<const N: usize> From<&'static [u8; N]> for BufferedBody {
    #[inline]
    fn from(chunk: &'static [u8; N]) -> Self {
        Self::one(chunk.into())
    }
}

impl ReadableBody for BufferedBody {
    type Error = Cancelled;

    fn may_have_trailers(&self) -> bool {
        false
    }

    fn is_empty(&self) -> bool {
        self.ended || self.exhausted()
    }

    fn length(&self) -> Option<u64> {
        self.length
    }

    fn is_rewindable(&self) -> bool {
        true
    }

    fn rewind(&mut self) -> bool {
        self.index = 0;
        self.offset = 0;
        self.ended = false;
        true
    }

    fn close(&mut self, _error: Option<Self::Error>) {
        self.index = self.chunks.as_slice().len();
        self.offset = 0;
        self.ended = true;
    }

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Cancelled> {
        cancellation.check()?;
        Ok(self.fill(buffer, limit))
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Cancelled> {
        Ok(Some(self.fill(buffer, limit)))
    }

    /// The rest of the next chunk with data, which a read gives, ending the
    /// body when no chunk with data follows it.
    #[inline]
    fn available(&self) -> Available {
        if self.ended {
            return Available::last(0);
        }
        let chunks = self.chunks.as_slice();
        let mut offset = self.offset;
        for (index, chunk) in chunks.iter().enumerate().skip(self.index) {
            if chunk.len() > offset {
                let size = chunk.len() - offset;
                return if chunks[index + 1..].iter().all(|chunk| chunk.is_empty()) {
                    Available::last(size)
                } else {
                    Available::more(size)
                };
            }
            offset = 0;
        }
        Available::last(0)
    }
}
