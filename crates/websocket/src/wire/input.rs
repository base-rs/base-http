// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_buffer::StreamBuffer;

/// A [`Decoder`](super::Decoder)'s input, handed out to be fed: it only adds
/// data after what the input holds, so nothing done with it reaches bytes the
/// decoder has read, unmasked or checked. Read what was received into its
/// spare room with [`spare_up_to`](Self::spare_up_to) and
/// [`filled`](Self::filled), or [`read_from`](Self::read_from) with any
/// reader; copy borrowed bytes with [`extend`](Self::extend); or give an owned
/// vector with [`adopt`](Self::adopt).
///
/// The input's data can be read, but not changed or consumed:
///
/// ```compile_fail
/// use base_http_websocket::wire::{Decoder, Role};
///
/// let mut decoder = Decoder::new(Role::Client);
/// decoder.input().data_mut();
/// ```
pub struct Input<'a> {
    buffer: &'a mut StreamBuffer,
}

impl<'a> Input<'a> {
    #[inline]
    pub(crate) fn new(buffer: &'a mut StreamBuffer) -> Self {
        Self { buffer }
    }

    /// The spare room after the data, as [`StreamBuffer::spare_up_to`]
    /// offers it: the decoder's read size, or room for more of a large frame
    /// in progress, at most `limit` bytes. Mark what a read wrote with
    /// [`filled`](Self::filled).
    #[inline]
    pub fn spare_up_to(&mut self, limit: usize) -> &mut [u8] {
        self.buffer.spare_up_to(limit)
    }

    /// The spare room after the data, as [`spare_up_to`](Self::spare_up_to)
    /// offers it without a limit.
    #[inline]
    pub fn spare(&mut self) -> &mut [u8] {
        self.buffer.spare()
    }

    /// Mark the first `n` bytes of the spare room last offered as data.
    ///
    /// # Panics
    ///
    /// When `n` is longer than the room offered.
    #[inline]
    pub fn filled(&mut self, n: usize) {
        self.buffer.filled(n);
    }

    /// Fill up to `limit` bytes of spare room with one read, as
    /// [`StreamBuffer::read_from`] does.
    ///
    /// # Panics
    ///
    /// When `read` returns more than the room it was given.
    pub async fn read_from<E>(
        &mut self,
        limit: usize,
        read: impl AsyncFnOnce(&mut [u8]) -> Result<usize, E>,
    ) -> Result<usize, E> {
        self.buffer.read_from(limit, read).await
    }

    /// Fill up to `limit` bytes of spare room with one read that does not
    /// wait, as [`StreamBuffer::try_read_from`] does.
    ///
    /// # Panics
    ///
    /// When `read` returns more than the room it was given.
    pub fn try_read_from<E>(
        &mut self,
        limit: usize,
        read: impl FnOnce(&mut [u8]) -> Result<usize, E>,
    ) -> Result<usize, E> {
        self.buffer.try_read_from(limit, read)
    }

    /// Copy `bytes` after the data.
    #[inline]
    pub fn extend(&mut self, bytes: &[u8]) {
        self.buffer.extend(bytes);
    }

    /// Add the bytes of `data` after the data: the vector itself becomes the
    /// input's storage, without a copy, when the input holds nothing, and its
    /// bytes are copied after the data otherwise, as
    /// [`StreamBuffer::adopt`] does.
    #[inline]
    pub fn adopt(&mut self, data: Vec<u8>) {
        self.buffer.adopt(data);
    }

    /// The data the input holds, unread or held by the decoder.
    #[inline]
    pub fn data(&self) -> &[u8] {
        self.buffer.data()
    }

    /// The length of the data.
    #[inline]
    pub fn len(&self) -> usize {
        self.buffer.len()
    }

    /// Whether the input holds no data.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    /// The size of the input's storage, data and room together.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.buffer.capacity()
    }

    /// How much room a read is offered, unless more is reserved for a frame.
    #[inline]
    pub fn read_size(&self) -> usize {
        self.buffer.read_size()
    }
}
