// Released under the MIT License.
// Copyright, 2019-2026, by Samuel Williams.
// Copyright, 2020, by Bryan Powell.
// Copyright, 2025, by William T. Nelson.

use super::{Frame, ReadableBody, Shared};
use base_scheduler::{Cancellation, Cancelled};

/// An in-memory, replayable sequence of chunks.
///
/// Reads give each chunk to the reader's frame as [`Shared`] bytes, following
/// Socketry's buffered body, so a cached or static body is written from where
/// it is, and closing preserves the chunks for rewinding. A `Vec<u8>` chunk is
/// kept behind an `Arc` without a copy when the body is built.
#[derive(Clone, Debug)]
pub struct BufferedBody {
    chunks: Chunks,
    index: usize,
    length: Option<u64>,
}

// Keep the common single-chunk response allocation-free beyond its chunk.
// Multiple chunks retain their original order.
#[derive(Clone, Debug)]
enum Chunks {
    Empty,
    One(Shared),
    Many(Vec<Shared>),
}

impl Chunks {
    fn as_slice(&self) -> &[Shared] {
        match self {
            Self::Empty => &[],
            Self::One(chunk) => std::slice::from_ref(chunk),
            Self::Many(chunks) => chunks,
        }
    }

    fn push(&mut self, chunk: Shared) {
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
    pub fn new<C: Into<Shared>>(chunks: impl IntoIterator<Item = C>) -> Self {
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
            length,
        }
    }

    /// All original chunks, including data already read.
    pub fn chunks(&self) -> &[Shared] {
        self.chunks.as_slice()
    }

    /// Read immediately available memory without scheduling an operation.
    pub fn read_chunk(&mut self) -> Option<Shared> {
        let chunk = self.chunks.as_slice().get(self.index)?.clone();
        self.index += 1;
        Some(chunk)
    }

    /// A buffered representation with an independent cursor at the beginning.
    pub fn buffered(&self) -> Self {
        Self {
            chunks: self.chunks.clone(),
            index: 0,
            length: self.length,
        }
    }

    /// Append a chunk, including after earlier chunks have been read or closed.
    pub fn write(&mut self, chunk: impl Into<Shared>) {
        let chunk = chunk.into();
        self.length = self
            .length
            .zip(u64::try_from(chunk.len()).ok())
            .and_then(|(length, added)| length.checked_add(added));
        self.chunks.push(chunk);
    }

    pub fn clear(&mut self) {
        self.chunks = Chunks::Empty;
        self.index = 0;
        self.length = Some(0);
    }

    // Give the next nonempty chunk to the frame, marking the end with the
    // last, as every read does.
    #[inline]
    fn fill(&mut self, frame: &mut Frame<'_>) {
        let chunks = self.chunks.as_slice();
        while let Some(chunk) = chunks.get(self.index) {
            if frame.is_full() {
                return;
            }
            self.index += 1;
            if !chunk.is_empty() {
                frame.give_shared(chunk.clone());
                break;
            }
        }
        if chunks[self.index..].iter().all(|chunk| chunk.is_empty()) {
            self.index = chunks.len();
            frame.end(None);
        }
    }
}

impl Default for BufferedBody {
    fn default() -> Self {
        Self {
            chunks: Chunks::Empty,
            index: 0,
            length: Some(0),
        }
    }
}

macro_rules! from_chunk {
    ($($type:ty),*) => {
        $(impl From<$type> for BufferedBody {
            fn from(chunk: $type) -> Self {
                Self::new([chunk])
            }
        })*
    };
}

from_chunk!(Shared, Vec<u8>, String, &'static [u8], &'static str);

impl<const N: usize> From<&'static [u8; N]> for BufferedBody {
    fn from(chunk: &'static [u8; N]) -> Self {
        Self::new([chunk])
    }
}

impl ReadableBody for BufferedBody {
    type Error = Cancelled;

    fn may_have_trailers(&self) -> bool {
        false
    }

    fn is_ready(&self) -> bool {
        true
    }

    fn is_empty(&self) -> bool {
        self.chunks.as_slice()[self.index.min(self.chunks.as_slice().len())..]
            .iter()
            .all(|chunk| chunk.is_empty())
    }

    fn length(&self) -> Option<u64> {
        self.length
    }

    fn is_rewindable(&self) -> bool {
        true
    }

    fn rewind(&mut self) -> bool {
        self.index = 0;
        true
    }

    fn close(&mut self, _error: Option<Self::Error>) {
        self.index = self.chunks.as_slice().len();
    }

    async fn read(
        &mut self,
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> Result<(), Cancelled> {
        cancellation.check()?;
        self.fill(frame);
        Ok(())
    }

    fn try_read(&mut self, frame: &mut Frame<'_>) -> Result<bool, Cancelled> {
        if frame.is_full() {
            return Ok(false);
        }
        self.fill(frame);
        Ok(true)
    }
}
