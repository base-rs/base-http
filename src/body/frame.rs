// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The frame a body is read into and written from. Its given segment keeps
//! its bytes' address beside its owner, as `Bytes` does, so reading it does
//! not depend on the owner's kind; this module and `shared` are the only
//! places `base-http` uses `unsafe` code.

mod shared;

use shared::Address;
pub use shared::Shared;

use crate::Fields;
use std::fmt;

/// A body's output, which its owner lends to each read and write: data, then
/// whether it ended the body, and the trailers.
///
/// A frame's data is its own buffer's data followed by at most one segment a
/// body gave it, owned or [`Shared`]. Bodies fill it at the back, reading into
/// [`spare`](Self::spare) and recording what they read with
/// [`filled`](Self::filled), or giving it data they hold with
/// [`give`](Self::give) and [`give_shared`](Self::give_shared); consumers take
/// from the front, a segment at a time, with [`data`](Self::data) and
/// [`advance`](Self::advance). How the data is stored is the frame's own
/// business: it copies small given data into its own buffer, as a writer
/// batches, and takes larger data without a copy.
///
/// The own buffer reads [`READ_SIZE`](Self::READ_SIZE) at a time unless its
/// owner sets another size, and keeps any room in front of its data its owner
/// declares. Owners keep their frames and [`reset`](Self::reset) them between
/// bodies, since a frame's first read allocates its own buffer.
///
/// ```rust
/// use base_http::body::{Frame, Shared};
///
/// let mut frame = Frame::new();
/// let spare = frame.spare();
/// spare[..5].copy_from_slice(b"hello");
/// frame.filled(5);
/// frame.give_shared(Shared::from_static(&[b'!'; 32 * 1024]));
/// assert_eq!(frame.len(), 5 + 32 * 1024);
/// assert_eq!(frame.data(), b"hello");
/// frame.advance(5);
/// assert_eq!(frame.data().len(), 32 * 1024);
/// frame.advance(32 * 1024);
/// frame.end(None);
/// assert!(frame.is_empty() && frame.is_end());
/// ```
pub struct Frame<'a> {
    own: Own<'a>,
    // The own buffer's data is `own[start..finish]`.
    start: usize,
    finish: usize,
    given: Given,
    read_size: usize,
    // What one read may add, which a flow-controlled owner sets per read.
    read_limit: usize,
    reserved: usize,
    // What the own buffer keeps when it shrinks, beyond the read size.
    retained: usize,
    front: usize,
    threshold: usize,
    // The open slot's position in the own buffer, and its width.
    slot: Option<(usize, usize)>,
    ended: bool,
    trailers: Option<Fields>,
}

enum Own<'a> {
    // Initialized storage, allocated at first use.
    Buffer(Vec<u8>),
    Borrowed(&'a mut [u8]),
}

/// Data taken whole from a frame, as a writable body that queues data takes
/// it, which gives it to another frame without a copy. How its bytes are
/// held is the frame's business, as the frame's own storage is, so segments
/// are equal when their bytes are.
#[derive(Clone, Debug)]
pub struct Segment(pub(crate) Piece);

impl PartialEq for Segment {
    fn eq(&self, other: &Self) -> bool {
        self.0.bytes() == other.0.bytes()
    }
}

impl Eq for Segment {}

/// How a segment's bytes are held.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Piece {
    Owned(Vec<u8>),
    Shared(Shared),
}

impl Piece {
    #[inline]
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Owned(bytes) => bytes,
            Self::Shared(bytes) => bytes,
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.bytes().len()
    }
}

impl Segment {
    /// The bytes as an owned buffer, moving owned bytes and copying shared
    /// ones.
    pub fn into_vec(self) -> Vec<u8> {
        match self.0 {
            Piece::Owned(bytes) => bytes,
            Piece::Shared(bytes) => bytes.into_vec(),
        }
    }
}

impl From<Vec<u8>> for Segment {
    fn from(bytes: Vec<u8>) -> Self {
        Self(Piece::Owned(bytes))
    }
}

impl From<Shared> for Segment {
    fn from(bytes: Shared) -> Self {
        Self(Piece::Shared(bytes))
    }
}

impl std::ops::Deref for Segment {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        self.0.bytes()
    }
}

impl AsRef<[u8]> for Segment {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.0.bytes()
    }
}

/// The given segment, its bytes' address and length kept beside its owner;
/// its data is the bytes after `offset`.
struct Given {
    piece: Option<Piece>,
    address: Address,
    length: usize,
    offset: usize,
}

impl Given {
    const NONE: Self = Self {
        piece: None,
        address: Address::DANGLING,
        length: 0,
        offset: 0,
    };

    #[inline]
    fn new(piece: Piece) -> Self {
        let bytes = piece.bytes();
        let (address, length) = (bytes.as_ptr(), bytes.len());
        Self {
            piece: Some(piece),
            address: Address(address),
            length,
            offset: 0,
        }
    }

    #[inline]
    fn is_none(&self) -> bool {
        self.piece.is_none()
    }

    #[inline]
    fn remaining(&self) -> usize {
        self.length - self.offset
    }

    #[inline]
    fn bytes(&self) -> &[u8] {
        // SAFETY: the piece keeps these bytes alive and unchanged while it is
        // held, and moving it does not move them: a vector's bytes are on the
        // heap, and a `Shared`'s are its owner's, which keeps them outside
        // itself. The address is refreshed whenever the bytes are reached
        // mutably, so it never outlives the borrow it came from.
        #[allow(unsafe_code)]
        unsafe {
            std::slice::from_raw_parts(self.address.0, self.length).get_unchecked(self.offset..)
        }
    }

    // The remaining bytes, mutable, when they are an owned vector.
    #[inline]
    fn owned_mut(&mut self) -> Option<&mut [u8]> {
        match &mut self.piece {
            Some(Piece::Owned(bytes)) => {
                // `as_mut_ptr` keeps the address valid for writes through
                // the returned slice and reads after them.
                self.address = Address(bytes.as_mut_ptr());
                Some(&mut bytes[self.offset..])
            }
            _ => None,
        }
    }

    // What remains of the segment, whole.
    fn take(&mut self) -> Option<Piece> {
        let offset = self.offset;
        let piece = std::mem::replace(self, Self::NONE).piece?;
        Some(match piece {
            Piece::Owned(mut bytes) => {
                if offset != 0 {
                    bytes.drain(..offset);
                }
                Piece::Owned(bytes)
            }
            Piece::Shared(mut bytes) => {
                bytes.advance(offset);
                Piece::Shared(bytes)
            }
        })
    }
}

impl Default for Frame<'static> {
    fn default() -> Self {
        Self::new()
    }
}

impl From<Vec<u8>> for Frame<'static> {
    /// A frame holding `data` without a copy, as a producer writes it.
    fn from(data: Vec<u8>) -> Self {
        let mut frame = Self::new().with_threshold(0);
        frame.give(data);
        frame
    }
}

impl From<Shared> for Frame<'static> {
    /// A frame holding `data` without a copy, as a producer writes it.
    fn from(data: Shared) -> Self {
        let mut frame = Self::new().with_threshold(0);
        frame.give_shared(data);
        frame
    }
}

impl Frame<'static> {
    /// The default read size, which is also the default threshold for taking
    /// given data without a copy.
    pub const READ_SIZE: usize = 16 * 1024;

    /// A frame with its own buffer, reading 16 KiB at a time.
    #[inline]
    pub const fn new() -> Self {
        Self::with_read_size(Self::READ_SIZE)
    }

    /// A frame with its own buffer, reading `read_size` bytes at a time and
    /// taking given data of `read_size` bytes or more without a copy.
    #[inline]
    pub const fn with_read_size(read_size: usize) -> Self {
        assert!(read_size > 0, "a frame's read size must be positive");
        Self {
            own: Own::Buffer(Vec::new()),
            start: 0,
            finish: 0,
            given: Given::NONE,
            read_size,
            read_limit: usize::MAX,
            reserved: 0,
            retained: 0,
            front: 0,
            threshold: read_size,
            slot: None,
            ended: false,
            trailers: None,
        }
    }

    /// Keep `front` bytes of room before the own buffer's data, for
    /// [`prepend`](Frame::prepend).
    #[inline]
    pub const fn with_front(mut self, front: usize) -> Self {
        self.front = front;
        self.start = front;
        self.finish = front;
        self
    }

    /// Take given data of at least `threshold` bytes without a copy; 0 for
    /// frames that hand data on, such as a producer's.
    #[inline]
    pub const fn with_threshold(mut self, threshold: usize) -> Self {
        self.threshold = threshold;
        self
    }
}

impl<'a> Frame<'a> {
    /// A frame over the caller's slice, which bodies read into. It neither
    /// grows nor keeps room in front; given data that does not fit is held as
    /// its given segment, after which the frame is full.
    pub fn borrowing(buffer: &'a mut [u8]) -> Self {
        Self {
            read_size: buffer.len(),
            own: Own::Borrowed(buffer),
            start: 0,
            finish: 0,
            given: Given::NONE,
            read_limit: usize::MAX,
            reserved: 0,
            retained: 0,
            front: 0,
            threshold: usize::MAX,
            slot: None,
            ended: false,
            trailers: None,
        }
    }

    #[inline]
    fn own(&self) -> &[u8] {
        match &self.own {
            Own::Buffer(buffer) => buffer,
            Own::Borrowed(buffer) => buffer,
        }
    }

    #[inline]
    fn own_mut(&mut self) -> &mut [u8] {
        match &mut self.own {
            Own::Buffer(buffer) => buffer,
            Own::Borrowed(buffer) => buffer,
        }
    }

    // Room for `room` bytes after the own buffer's data, moving the data to
    // the front first when that makes room; a borrowed frame cannot grow.
    #[inline]
    fn make_room(&mut self, room: usize) {
        // A lazily allocated buffer may be shorter than its room in front.
        if self.own().len().saturating_sub(self.finish) < room {
            self.make_room_slow(room);
        }
    }

    fn make_room_slow(&mut self, room: usize) {
        if self.start > self.front {
            let (front, start, finish) = (self.front, self.start, self.finish);
            self.own_mut().copy_within(start..finish, front);
            self.finish -= start - front;
            if let Some((position, _)) = &mut self.slot {
                *position -= start - front;
            }
            self.start = front;
        }
        if let Own::Buffer(buffer) = &mut self.own
            && buffer.len().saturating_sub(self.finish) < room
        {
            // Grown as a vector grows, and initialized to its capacity, so
            // that data added in small pieces, such as a head, grows the
            // buffer in few steps; a new buffer is allocated as asked. No
            // further than `shrink` keeps, so that emptying the frame does
            // not shrink what the next read grows again.
            let needed = self.finish + room;
            let kept = (self.front + self.read_size)
                .saturating_mul(2)
                .max(self.front + self.reserved.max(self.retained));
            buffer.reserve(needed - buffer.len());
            buffer.resize(buffer.capacity().min(kept).max(needed), 0);
        }
    }

    // An emptied own buffer grown past twice its read size and its room in
    // front, and past the room reserved or retained, returns to them; the
    // slack keeps a batch that overflows a little from reallocating at every
    // message.
    #[inline]
    fn shrink(&mut self) {
        let kept = self.reserved.max(self.retained);
        let normal = self.front + self.read_size;
        if let Own::Buffer(buffer) = &mut self.own
            && buffer.len() > normal.saturating_mul(2).max(self.front + kept)
        {
            let keep = normal.max(self.front + kept);
            buffer.truncate(keep);
            buffer.shrink_to(keep);
        }
    }

    // Move the given segment into the own buffer, after its data.
    #[inline]
    fn gather(&mut self) {
        if !self.given.is_none() {
            self.gather_slow();
        }
    }

    fn gather_slow(&mut self) {
        let given = std::mem::replace(&mut self.given, Given::NONE);
        let bytes = given.bytes();
        self.make_room(bytes.len());
        let finish = self.finish;
        let own = self.own_mut();
        assert!(
            own.len() - finish >= bytes.len(),
            "a borrowed frame cannot gather its given segment"
        );
        own[finish..finish + bytes.len()].copy_from_slice(bytes);
        self.finish += bytes.len();
    }

    /// Writable space after the data, of the read size, or what is left of a
    /// borrowed slice; empty when the frame is full or its read limit is 0.
    /// A given segment the frame holds is first moved into its own buffer.
    #[inline]
    pub fn spare(&mut self) -> &mut [u8] {
        self.spare_up_to(usize::MAX)
    }

    /// As [`spare`](Self::spare), for a body that needs at most `limit`
    /// bytes, so that a new frame allocates no more than that; at least 1
    /// byte, so a read always has room to progress.
    #[inline]
    pub fn spare_up_to(&mut self, limit: usize) -> &mut [u8] {
        assert!(!self.ended, "reading into an ended frame");
        if !self.given.is_none() {
            if matches!(self.own, Own::Borrowed(_)) {
                return &mut [];
            }
            self.gather();
        }
        let size = self
            .read_size
            .max(self.reserved)
            .min(limit.max(1))
            .min(self.read_limit);
        self.make_room(size);
        let finish = self.finish;
        let own = self.own_mut();
        let end = own.len().min(finish + size);
        &mut own[finish..end]
    }

    /// Record that `n` bytes were written at the start of
    /// [`spare`](Self::spare).
    #[inline]
    pub fn filled(&mut self, n: usize) {
        assert!(self.finish + n <= self.own().len());
        self.finish += n;
    }

    /// Keep room for at least `room` bytes after the data, past the read
    /// size, until [`reset`](Self::reset), for an owner that needs data
    /// contiguous.
    #[inline]
    pub fn reserve(&mut self, room: usize) {
        self.gather();
        self.reserved = room;
        self.make_room(room);
    }

    /// Set the read size, which [`spare`](Self::spare) offers and the own
    /// buffer returns to.
    #[inline]
    pub fn set_read_size(&mut self, read_size: usize) {
        assert!(read_size > 0, "a frame's read size must be positive");
        self.read_size = read_size;
    }

    /// Limit what [`spare`](Self::spare) offers, as a flow-controlled writer
    /// limits a read to its credit, without changing the read size; 0 means
    /// not to read, and a read into such a frame may add nothing, which the
    /// progress rule does not forbid. Given data is not limited, so such a
    /// writer sends at most its credit and keeps the rest. The limit stays
    /// until it is set again.
    #[inline]
    pub fn set_read_limit(&mut self, limit: usize) {
        self.read_limit = limit;
    }

    /// Keep up to `room` bytes of the own buffer when it shrinks, so that an
    /// owner such as a WebSocket decoder reuses what it grew.
    #[inline]
    pub fn retain(&mut self, room: usize) {
        self.retained = room;
    }

    // Copy `bytes` after the data, if the frame can hold them.
    #[inline]
    fn copy_in(&mut self, bytes: &[u8]) -> bool {
        if let Own::Borrowed(buffer) = &self.own
            && (buffer.len() - self.finish < bytes.len() || !self.given.is_none())
        {
            return false;
        }
        self.gather();
        self.make_room(bytes.len());
        let finish = self.finish;
        self.own_mut()[finish..finish + bytes.len()].copy_from_slice(bytes);
        self.finish += bytes.len();
        true
    }

    // Copy small data after the own buffer's data when it has room, the
    // batching case, reporting whether it did.
    #[inline(always)]
    fn batch(&mut self, bytes: &[u8]) -> bool {
        let length = bytes.len();
        if length < self.threshold
            && self.given.is_none()
            && let Own::Buffer(buffer) = &mut self.own
            && buffer.len().saturating_sub(self.finish) >= length
        {
            buffer[self.finish..self.finish + length].copy_from_slice(bytes);
            self.finish += length;
            return true;
        }
        false
    }

    #[inline(always)]
    fn accept(&mut self, piece: Piece) {
        assert!(!self.ended, "giving to an ended frame");
        if !self.batch(piece.bytes()) {
            self.take_slow(piece);
        }
    }

    // Give `data` as `give_shared` does, cloning its handle only when the
    // frame keeps it, so small data is copied without touching the handle.
    #[inline]
    pub(crate) fn give_shared_ref(&mut self, data: &Shared) {
        assert!(!self.ended, "giving to an ended frame");
        if !self.batch(data.as_slice()) {
            self.take_slow(Piece::Shared(data.clone()));
        }
    }

    fn take_slow(&mut self, piece: Piece) {
        let length = piece.bytes().len();
        if length == 0 {
            return;
        }
        if (!self.given.is_none() || length < self.threshold) && self.copy_in(piece.bytes()) {
            return;
        }
        assert!(self.given.is_none(), "giving to a full frame");
        self.given = Given::new(piece);
    }

    /// Add data the body owns: taken without a copy, after the own buffer's
    /// data, when it is at least the threshold and the frame holds no given
    /// segment, and copied into the own buffer otherwise. Data added after a
    /// given segment moves the segment into the own buffer, a copy, so
    /// writers send a given segment before adding to the frame.
    #[inline]
    pub fn give(&mut self, data: Vec<u8>) {
        self.accept(Piece::Owned(data));
    }

    /// Add data shared with others, taken by its handle as
    /// [`give`](Self::give) takes owned data, so the giver keeps it.
    #[inline]
    pub fn give_shared(&mut self, data: impl Into<Shared>) {
        self.accept(Piece::Shared(data.into()));
    }

    /// Give a segment taken from another frame, as [`give`](Self::give) and
    /// [`give_shared`](Self::give_shared) do.
    #[inline]
    pub fn give_segment(&mut self, segment: Segment) {
        self.accept(segment.0);
    }

    /// Take the front segment of the data whole: the given segment without a
    /// copy, or the own buffer's data copied into an owned buffer, so the
    /// frame keeps its own buffer. A writable body that queues data takes it
    /// this way.
    pub fn take_segment(&mut self) -> Option<Segment> {
        if self.finish > self.start {
            let data = self.data().to_vec();
            self.advance(data.len());
            return Some(Segment(Piece::Owned(data)));
        }
        self.given.take().map(Segment)
    }

    // The length of the given segment when it is the front of the data.
    #[inline]
    pub(crate) fn given_front(&self) -> Option<usize> {
        (self.finish == self.start && !self.given.is_none()).then(|| self.given.remaining())
    }

    // Take up to `limit` bytes of the given segment when it is the front of
    // the data, without a copy: a larger segment is shared, so that what is
    // taken and what remains hold the same bytes.
    pub(crate) fn take_piece(&mut self, limit: usize) -> Option<Piece> {
        if self.finish > self.start || self.given.is_none() {
            return None;
        }
        if self.given.remaining() <= limit {
            return self.given.take();
        }
        if let Some(Piece::Owned(_)) = &self.given.piece {
            let Some(Piece::Owned(bytes)) = self.given.piece.take() else {
                unreachable!()
            };
            // The vector's bytes stay where they are, so the address holds.
            self.given.piece = Some(Piece::Shared(Shared::from(bytes)));
        }
        let Some(Piece::Shared(shared)) = &self.given.piece else {
            unreachable!()
        };
        let mut taken = shared.clone();
        taken.advance(self.given.offset);
        taken.truncate(limit);
        self.given.offset += limit;
        Some(Piece::Shared(taken))
    }

    // The trailers, without taking them.
    #[inline]
    pub(crate) fn trailers(&self) -> Option<&Fields> {
        self.trailers.as_ref()
    }

    /// Copy `bytes` into the frame, as `write_all` does; its owner may also
    /// after the end, as a writer adds a message's closing framing.
    #[inline]
    pub fn extend(&mut self, bytes: &[u8]) {
        if !bytes.is_empty() && !self.copy_in(bytes) {
            assert!(self.given.is_none(), "giving to a full frame");
            self.given = Given::new(Piece::Owned(bytes.to_vec()));
        }
    }

    /// Whether the frame can take no more in this read: a borrowed frame
    /// holding a given segment or with its slice filled. An owned frame is
    /// never full. Giving to a full frame panics.
    #[inline]
    pub fn is_full(&self) -> bool {
        match &self.own {
            Own::Buffer(_) => false,
            Own::Borrowed(buffer) => !self.given.is_none() || buffer.len() == self.finish,
        }
    }

    /// Mark the data, possibly none, as the body's last, with any trailers.
    #[inline]
    pub fn end(&mut self, trailers: Option<crate::Fields>) {
        self.ended = true;
        self.trailers = trailers;
    }

    /// The length of all the data, in both segments.
    #[inline]
    pub fn len(&self) -> usize {
        self.finish - self.start + self.given.remaining()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The front segment of the data: the own buffer's, or else the given.
    #[inline]
    pub fn data(&self) -> &[u8] {
        if self.finish > self.start {
            &self.own()[self.start..self.finish]
        } else {
            self.given.bytes()
        }
    }

    /// All the data, contiguous and mutable: moved into the own buffer first
    /// when it is in two segments, or shared.
    ///
    /// # Panics
    ///
    /// When a borrowed frame's slice has no room to gather a given segment.
    pub fn data_mut(&mut self) -> &mut [u8] {
        if self.finish == self.start && self.given.owned_mut().is_some() {
            return self.given.owned_mut().unwrap();
        }
        self.gather();
        let (start, finish) = (self.start, self.finish);
        &mut self.own_mut()[start..finish]
    }

    /// All the data, in its two segments in order: the own buffer's, then the
    /// given segment; either may be empty. A writer sends both in one
    /// vectored write, then advances past what it accepted.
    #[inline]
    pub fn segments(&self) -> [&[u8]; 2] {
        // An open slot's zeros would be sent.
        assert!(self.slot.is_none(), "segments with a slot open");
        // An empty own buffer may not reach its room in front.
        let own = if self.finish > self.start {
            &self.own()[self.start..self.finish]
        } else {
            &[]
        };
        [own, self.given.bytes()]
    }

    /// Drop `n` bytes from the front, as a writer does with what it sent.
    #[inline]
    pub fn advance(&mut self, mut n: usize) {
        // All of the own buffer's data, with nothing given: a writer's batch
        // sent whole.
        if n == self.finish - self.start && self.given.is_none() && self.slot.is_none() {
            self.start = self.front;
            self.finish = self.front;
            self.shrink();
            return;
        }
        assert!(n <= self.len());
        // Sending an unfilled slot would put its zeros on the wire.
        assert!(self.slot.is_none(), "advancing with a slot open");
        let own = (self.finish - self.start).min(n);
        self.start += own;
        n -= own;
        if self.start == self.finish {
            self.start = self.front;
            self.finish = self.front;
            self.shrink();
        }
        if n > 0 {
            self.given.offset += n;
            if self.given.remaining() == 0 {
                self.given = Given::NONE;
            }
        }
    }

    /// Fill the room before the data with `bytes`, returning whether it fit.
    #[inline]
    pub fn prepend(&mut self, bytes: &[u8]) -> bool {
        if self.start < bytes.len() {
            return false;
        }
        if let Own::Buffer(buffer) = &mut self.own
            && buffer.len() < self.finish
        {
            buffer.resize(self.finish, 0);
        }
        self.start -= bytes.len();
        let start = self.start;
        self.own_mut()[start..start + bytes.len()].copy_from_slice(bytes);
        true
    }

    /// Reserve `width` bytes after the own buffer's data, to be filled once
    /// what follows is known, as a chunk's size line after a response head.
    /// The frame tracks its one open slot through compaction and
    /// [`prepend`](Self::prepend); the data may not be advanced while it is
    /// open.
    #[inline]
    pub fn slot(&mut self, width: usize) {
        assert!(self.slot.is_none(), "a slot is already open");
        assert!(self.given.is_none(), "a slot after a given segment");
        self.make_room(width);
        assert!(
            self.own().len() - self.finish >= width,
            "no room for a slot"
        );
        self.slot = Some((self.finish, width));
        self.finish += width;
    }

    /// Fill the open slot with `bytes`, at most its width, closing the gap by
    /// moving the shorter side: the data before it, such as a response head,
    /// or the data read after it, such as a small chunk.
    #[inline]
    pub fn fill_slot(&mut self, bytes: &[u8]) {
        let (at, width) = self.slot.take().expect("no slot is open");
        assert!(bytes.len() <= width);
        let gap = width - bytes.len();
        let (start, finish) = (self.start, self.finish);
        let own = self.own_mut();
        if at - start <= finish - (at + width) {
            own[at + gap..at + width].copy_from_slice(bytes);
            own.copy_within(start..at, start + gap);
            self.start += gap;
        } else {
            own[at..at + bytes.len()].copy_from_slice(bytes);
            own.copy_within(at + width..finish, at + bytes.len());
            self.finish -= gap;
        }
    }

    #[inline]
    pub fn is_end(&self) -> bool {
        self.ended
    }

    /// The trailers the body ended with, once.
    #[inline]
    pub fn take_trailers(&mut self) -> Option<Fields> {
        self.trailers.take()
    }

    /// Ready the frame for another body, keeping its own buffer.
    #[inline]
    pub fn reset(&mut self) {
        self.start = self.front;
        self.finish = self.front;
        self.given = Given::NONE;
        self.reserved = 0;
        self.slot = None;
        self.ended = false;
        self.trailers = None;
        self.shrink();
    }
}

impl fmt::Debug for Frame<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Frame")
            .field("own", &&self.own()[self.start..self.finish])
            .field("given", &self.given.bytes())
            .field("ended", &self.ended)
            .field("trailers", &self.trailers)
            .finish()
    }
}

// Frames are sent and shared between threads as their owners are, which the
// compiler checks here.
const _: shared::ThreadSafe<Frame<'static>> = shared::ThreadSafe(std::marker::PhantomData);
const _: shared::ThreadSafe<Segment> = shared::ThreadSafe(std::marker::PhantomData);

#[cfg(test)]
mod tests;
