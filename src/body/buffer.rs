// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_buffer::{SharedBytes, SharedBytesList, StreamBuffer};
use base_scheduler::HeapBufferPool;

/// The buffer a body is read into and written from: data given without a
/// copy, as [`SharedBytes`], followed by data read from a source into the
/// buffer's own storage. The order is always the given data, then the own
/// data: giving moves any own data into the given list first, shared or
/// copied as [`StreamBuffer::take_front`] decides, and reading from a source
/// fills the own storage after them.
///
/// A consumer takes the data a segment at a time, with [`data`](Self::data)
/// and [`advance`](Self::advance), sends every segment at once from
/// [`segments`](Self::segments), or keeps data beyond the buffer's next use
/// with [`take_front`](Self::take_front). The buffer's owner keeps it across
/// reads and bodies, and clears it before reading another body into it.
///
/// ```rust
/// use base_http::body::{BodyBuffer, SharedBytes};
///
/// let mut buffer = BodyBuffer::new();
/// buffer.give(SharedBytes::from_static(b"given "));
/// buffer.extend(b"read");
/// assert_eq!(buffer.segments().collect::<Vec<_>>(), [&b"given "[..], b"read"]);
/// buffer.advance(6);
/// assert_eq!(buffer.data(), b"read");
/// ```
#[derive(Debug, Default)]
pub struct BodyBuffer {
    given: SharedBytesList,
    own: StreamBuffer,
}

impl BodyBuffer {
    /// An empty buffer, reading 16 KiB at a time; it allocates at its first
    /// use.
    pub const fn new() -> Self {
        Self {
            given: SharedBytesList::new(),
            own: StreamBuffer::new(),
        }
    }

    /// An empty buffer reading `read_size` bytes at a time.
    ///
    /// # Panics
    ///
    /// When `read_size` is 0.
    pub const fn with_read_size(read_size: usize) -> Self {
        Self {
            given: SharedBytesList::new(),
            own: StreamBuffer::with_read_size(read_size),
        }
    }

    /// Take the own storage from `pool`'s slots when one is free and large
    /// enough, and from the heap otherwise.
    pub fn with_pool(mut self, pool: HeapBufferPool) -> Self {
        self.own = std::mem::take(&mut self.own).with_pool(pool);
        self
    }

    /// Add data the producer holds after the data, without a copy. Own data
    /// before it moves into the given list first, to keep the order.
    pub fn give(&mut self, data: impl Into<SharedBytes>) {
        if !self.own.is_empty() {
            self.given.push(self.own.take_front(usize::MAX));
        }
        self.given.push(data.into());
    }

    /// Copy `bytes` after the data, into the own storage.
    #[inline]
    pub fn extend(&mut self, bytes: &[u8]) {
        self.own.extend(bytes);
    }

    /// The own storage's room after the data, at most `limit` bytes, for a
    /// read from a source to fill; mark what it read with
    /// [`filled`](Self::filled).
    #[inline]
    pub fn spare_up_to(&mut self, limit: usize) -> &mut [u8] {
        self.own.spare_up_to(limit)
    }

    /// Mark the first `n` bytes of the room as data.
    ///
    /// # Panics
    ///
    /// When `n` is longer than the room offered.
    #[inline]
    pub fn filled(&mut self, n: usize) {
        self.own.filled(n);
    }

    /// The own storage, for reads that lend its room or read through a
    /// closure; its data follows the given data. Only add data through it:
    /// its `advance`, `take_front`, `data_mut` or `clear` would consume or
    /// change data from the middle of the buffer while given data precedes
    /// it, so consume through the buffer's own methods.
    #[inline]
    pub fn own_mut(&mut self) -> &mut StreamBuffer {
        &mut self.own
    }

    /// The length of the data.
    #[inline]
    pub fn len(&self) -> usize {
        self.given.len() + self.own.len()
    }

    /// Whether there is no data.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.given.is_empty() && self.own.is_empty()
    }

    /// The front segment of the data: the first given segment, or the own
    /// data.
    #[inline]
    pub fn data(&self) -> &[u8] {
        match self.given.front() {
            Some(front) => front,
            None => self.own.data(),
        }
    }

    /// All the data as one contiguous slice, mutable: the own data in place,
    /// after copying any given data into the own storage before it. The own
    /// storage keeps its pool, and grows as reads would, so it returns to its
    /// read size once emptied.
    pub fn data_mut(&mut self) -> &mut [u8] {
        if !self.given.is_empty() {
            // Own data follows given data only when read after it was given,
            // so it is usually empty, and otherwise copied aside.
            let rest = self.own.data().to_vec();
            self.own.advance(rest.len());
            for segment in self.given.iter() {
                self.own.extend(segment);
            }
            self.own.extend(&rest);
            self.given.clear();
        }
        self.own.data_mut()
    }

    /// The data, a segment at a time, in order: the given segments, then the
    /// own data; none is empty. A writer sends them in one vectored write,
    /// then advances past what was accepted.
    pub fn segments(&self) -> impl Iterator<Item = &[u8]> {
        let own = (!self.own.is_empty()).then(|| self.own.data());
        self.given.iter().map(|segment| &segment[..]).chain(own)
    }

    /// Drop `n` bytes from the front of the data, across segments.
    ///
    /// # Panics
    ///
    /// When `n` is longer than the data.
    pub fn advance(&mut self, n: usize) {
        assert!(n <= self.len(), "advancing past the data");
        let from_given = n.min(self.given.len());
        self.given.advance(from_given);
        self.own.advance(n - from_given);
    }

    /// Take up to `limit` bytes from the front of the data, to keep beyond
    /// the buffer's next use: a given segment, split when longer, shared
    /// unless it is a small part of a large storage, or the own data's front,
    /// shared or copied as [`StreamBuffer::take_front`] decides. `None` when
    /// the buffer is empty or `limit` is 0.
    pub fn take_front(&mut self, limit: usize) -> Option<SharedBytes> {
        if limit == 0 {
            return None;
        }
        if let Some(piece) = self.given.take_front(limit) {
            return Some(piece);
        }
        let piece = self.own.take_front(limit);
        (!piece.is_empty()).then_some(piece)
    }

    /// Drop all the data, keeping the own storage for the next body.
    pub fn clear(&mut self) {
        self.given.clear();
        self.own.clear();
    }
}

impl From<SharedBytes> for BodyBuffer {
    /// A buffer holding `data` without a copy, as a producer gives it.
    fn from(data: SharedBytes) -> Self {
        let mut buffer = Self::new();
        buffer.give(data);
        buffer
    }
}

impl From<Vec<u8>> for BodyBuffer {
    /// A buffer holding `data` without a copy, as a producer gives it.
    fn from(data: Vec<u8>) -> Self {
        Self::from(SharedBytes::from(data))
    }
}
