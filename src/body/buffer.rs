// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_buffer::{SharedBytes, SharedBytesList, SharedBytesListIter, StreamBuffer};
use base_scheduler::HeapBufferPool;
use std::ops::Range;

// Given data of at most this many bytes is copied into the own storage: a
// segment of its own, with its handle moved into the list, dropped after the
// write and written as a slice of its own, costs more than copying it.
const COPIED_GIVEN: usize = 1024;

/// The buffer a body is read into and written from: data given without a
/// copy, as [`SharedBytes`], and data read from a source into the buffer's
/// own storage. Own data written before anything is given, such as a
/// frame's header, stays where it is, in front of the given data, and is
/// written as a slice of its own, without a copy or a handle; reading from a
/// source fills the own storage after the given data. Giving more after own
/// data that follows given data moves the own data into the given list
/// first, shared or copied as [`StreamBuffer::take_front`] decides, to keep
/// the order. Given data of at most 1 KiB, or of the read size when that is
/// smaller, is copied after the own data instead, since a segment of its own
/// costs more to keep and to write than the copy, and small pieces given one
/// after another then gather in one region.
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
/// let given = SharedBytes::from_static(&[1; 4096]);
/// buffer.give(given);
/// buffer.extend(b"read");
/// assert_eq!(buffer.segments().map(<[u8]>::len).collect::<Vec<_>>(), [4096, 4]);
/// buffer.advance(4096);
/// assert_eq!(buffer.data(), b"read");
/// // A small piece is copied after the own data.
/// buffer.give(SharedBytes::from_static(b" more"));
/// assert_eq!(buffer.data(), b"read more");
///
/// // Own data written first stays in front of what is given after it.
/// let mut framed = BodyBuffer::new();
/// framed.extend(b"head");
/// framed.give(SharedBytes::from_static(&[2; 4096]));
/// assert_eq!(framed.segments().map(<[u8]>::len).collect::<Vec<_>>(), [4, 4096]);
/// assert_eq!(framed.data(), b"head");
/// ```
#[derive(Debug, Default)]
pub struct BodyBuffer {
    given: SharedBytesList,
    own: StreamBuffer,
    // How many bytes at the front of the own data come before the given
    // data: the order is those bytes, the given data, then the rest of the
    // own data. Never more than the own data, and 0 whenever nothing is
    // given.
    front: usize,
}

impl BodyBuffer {
    /// An empty buffer, reading 16 KiB at a time; it allocates at its first
    /// use.
    #[inline]
    pub const fn new() -> Self {
        Self {
            given: SharedBytesList::new(),
            own: StreamBuffer::new(),
            front: 0,
        }
    }

    /// An empty buffer reading `read_size` bytes at a time.
    ///
    /// # Panics
    ///
    /// When `read_size` is 0.
    #[inline]
    pub const fn with_read_size(read_size: usize) -> Self {
        Self {
            given: SharedBytesList::new(),
            own: StreamBuffer::with_read_size(read_size),
            front: 0,
        }
    }

    /// Take the own storage from `pool`'s slots when one is free and large
    /// enough, and from the heap otherwise.
    pub fn with_pool(mut self, pool: HeapBufferPool) -> Self {
        self.own = std::mem::take(&mut self.own).with_pool(pool);
        self
    }

    /// Add data the producer holds after the data, without a copy. Own data
    /// before it stays in front of it when nothing was given before, and
    /// otherwise moves into the given list first, to keep the order. Data of
    /// at most 1 KiB, or of the read size when that is smaller, is copied
    /// after the own data instead, which keeps the order too.
    #[inline]
    pub fn give(&mut self, data: impl Into<SharedBytes>) {
        let data = data.into();
        if self.copies(data.len()) {
            self.own.extend(&data);
        } else {
            self.push_given(data);
        }
    }

    /// Give the bytes of `data` in `range`, as [`give`](Self::give) does,
    /// copying a small part from where it is, so that a body holding its
    /// chunks gives them without a handle of their own unless one is kept.
    #[inline]
    pub(crate) fn give_part(&mut self, data: &SharedBytes, range: Range<usize>) {
        if self.copies(range.len()) {
            self.own.extend(&data[range]);
        } else if range == (0..data.len()) {
            self.push_given(data.clone());
        } else {
            self.push_given(data.range(range));
        }
    }

    // Whether given data of `length` bytes is copied into the own storage.
    #[inline]
    fn copies(&self, length: usize) -> bool {
        length <= COPIED_GIVEN.min(self.own.read_size())
    }

    // Add `data` to the given list, after any own data: own data before
    // anything given stays where it is, in front, and own data after given
    // data moves into the list first.
    #[inline]
    fn push_given(&mut self, data: SharedBytes) {
        if self.own.len() != self.front {
            if self.given.is_empty() {
                self.front = self.own.len();
            } else {
                self.move_own();
            }
        }
        self.given.push(data);
    }

    // Move the own data into the given list, before data given after it:
    // the front, before the given data, and the rest, after it.
    #[cold]
    fn move_own(&mut self) {
        self.move_front();
        self.given.push(self.own.take_front(usize::MAX));
    }

    // Move the own data in front of the given data into the given list,
    // before the given data, so that all the own data follows it.
    #[cold]
    fn move_front(&mut self) {
        if self.front == 0 {
            return;
        }
        let given = std::mem::take(&mut self.given);
        self.given.push(self.own.take_front(self.front));
        for segment in given.iter() {
            self.given.push(segment.clone());
        }
        self.front = 0;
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
    /// closure; its data follows the given data, any own data in front of
    /// the given data moving into the given list first. Only add data
    /// through it: its `advance`, `take_front`, `data_mut` or `clear` would
    /// consume or change data from the middle of the buffer while given data
    /// precedes it, so consume through the buffer's own methods.
    #[inline]
    pub fn own_mut(&mut self) -> &mut StreamBuffer {
        if self.front != 0 {
            self.move_front();
        }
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

    /// The front segment of the data: the own data in front of the given
    /// data, the first given segment, or the own data.
    #[inline]
    pub fn data(&self) -> &[u8] {
        if self.front != 0 {
            return &self.own.data()[..self.front];
        }
        match self.given.front() {
            Some(front) => front,
            None => self.own.data(),
        }
    }

    /// All the data as one contiguous slice, mutable: the own data in place,
    /// after copying any given data into the own storage before it. The own
    /// storage keeps its pool and grows as reads would; base-buffer returns
    /// grown storage to the read size once it is no longer needed.
    pub fn data_mut(&mut self) -> &mut [u8] {
        if !self.given.is_empty() {
            // Own data follows given data only when read after it was given,
            // so it is usually empty, and otherwise copied aside; own data in
            // front of it stays in place when nothing follows it.
            let front = self.front;
            let rest = self.own.data()[front..].to_vec();
            if !rest.is_empty() {
                let before = self.own.data()[..front].to_vec();
                self.own.advance(self.own.len());
                self.own.extend(&before);
            }
            for segment in self.given.iter() {
                self.own.extend(segment);
            }
            self.own.extend(&rest);
            self.given.clear();
            self.front = 0;
        }
        self.own.data_mut()
    }

    /// The data, a segment at a time, in order: the own data in front of the
    /// given segments, the given segments, then the rest of the own data;
    /// none is empty. A writer sends them in one vectored write, then
    /// advances past what was accepted.
    #[inline]
    pub fn segments(&self) -> impl Iterator<Item = &[u8]> {
        let own = self.own.data();
        let (front, rest) = match self.front {
            0 => (None, own),
            front => (Some(&own[..front]), &own[front..]),
        };
        Segments {
            front,
            given: (!self.given.is_empty()).then(|| self.given.iter()),
            rest: (!rest.is_empty()).then_some(rest),
        }
    }

    /// Drop `n` bytes from the front of the data, across segments.
    ///
    /// # Panics
    ///
    /// When `n` is longer than the data.
    #[inline]
    pub fn advance(&mut self, mut n: usize) {
        if self.given.is_empty() {
            self.own.advance(n);
            return;
        }
        assert!(n <= self.len(), "advancing past the data");
        if self.front != 0 {
            let from_front = n.min(self.front);
            self.own.advance(from_front);
            self.front -= from_front;
            n -= from_front;
        }
        let from_given = n.min(self.given.len());
        self.given.advance(from_given);
        if n > from_given {
            self.own.advance(n - from_given);
        }
    }

    /// Take up to `limit` bytes from the front of the data, to keep beyond
    /// the buffer's next use: a given segment, split when longer, shared
    /// unless it is a small part of a large storage, or the own data's front,
    /// shared or copied as [`StreamBuffer::take_front`] decides. `None` when
    /// the buffer is empty or `limit` is 0.
    #[inline]
    pub fn take_front(&mut self, limit: usize) -> Option<SharedBytes> {
        if limit == 0 {
            return None;
        }
        if self.front != 0 {
            let piece = self.own.take_front(limit.min(self.front));
            self.front -= piece.len();
            return Some(piece);
        }
        if let Some(piece) = self.given.take_front(limit) {
            return Some(piece);
        }
        let piece = self.own.take_front(limit);
        (!piece.is_empty()).then_some(piece)
    }

    /// Drop all the data, keeping the own storage for the next body.
    #[inline]
    pub fn clear(&mut self) {
        if !self.given.is_empty() {
            self.given.clear();
        }
        self.front = 0;
        self.own.clear();
    }
}

// A buffer's segments, in order: the own data in front of the given data,
// the given segments, then the rest of the own data; each part `None` once
// taken, so that a buffer of own data alone, as small messages leave it,
// never walks the given list.
struct Segments<'a> {
    front: Option<&'a [u8]>,
    given: Option<SharedBytesListIter<'a>>,
    rest: Option<&'a [u8]>,
}

impl<'a> Iterator for Segments<'a> {
    type Item = &'a [u8];

    #[inline]
    fn next(&mut self) -> Option<&'a [u8]> {
        if let Some(front) = self.front.take() {
            return Some(front);
        }
        if let Some(given) = &mut self.given {
            if let Some(segment) = given.next() {
                return Some(&segment[..]);
            }
            self.given = None;
        }
        self.rest.take()
    }
}

impl From<SharedBytes> for BodyBuffer {
    /// A buffer holding `data` without a copy, as its one given segment,
    /// whatever its length: with nothing to gather it with, copying a small
    /// piece would gain nothing.
    fn from(data: SharedBytes) -> Self {
        let mut given = SharedBytesList::new();
        given.push(data);
        Self {
            given,
            own: StreamBuffer::new(),
            front: 0,
        }
    }
}

impl From<Vec<u8>> for BodyBuffer {
    /// A buffer holding `data` without a copy, as its one given segment.
    fn from(data: Vec<u8>) -> Self {
        Self::from(SharedBytes::from(data))
    }
}
