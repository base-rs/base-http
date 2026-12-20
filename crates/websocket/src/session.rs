// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Sessions over Base HTTP bodies. So far: reading a body into a
//! [`Decoder`]'s input.
//!
//! A WebSocket session reads its peer's frames from an input body, such as an
//! upgraded HTTP/1 connection's. [`read`] and [`try_read`] read once from the
//! body into the decoder's input. A body that reads from a source, as a
//! connection's does, reads straight into the input, without a copy of their
//! own: the input's spare room is lent to the [`BodyBuffer`] the body reads
//! into for that read, and what was read there is added to the input in
//! place when it ends, however it ends. Data a body
//! gives rather than reads, as a [`BufferedBody`](base_http::body::BufferedBody)
//! or a channel does, is copied into the input after what it held, in order,
//! and once a body has given, its later reads go into a buffer of their own,
//! so that each copies only what it adds.
//!
//! The body is lent only the input's spare room, as a [`StreamBuffer`] built
//! over a loan of it, which reaches nothing before the room, so whatever a
//! body does with its buffer, it can only add data, which may make the
//! decoder read other frames or fail with a protocol error, and never
//! changes what the decoder has read; a read that is leaked rather than
//! completed or dropped keeps its loan and adds nothing.
use std::mem;

use base_http::body::{BodyBuffer, Read, ReadableBody, StreamBuffer};
use base_scheduler::Cancellation;

use crate::wire::Decoder;

/// Read once from `body` into `decoder`'s input, waiting until the body adds
/// data or ends, and return the read's result: how much it added, and the
/// body's end, which the session keeps, since the decoder does not learn of
/// it. The read is offered the input's room, the decoder's read size, or room
/// for more of a large frame in progress.
///
/// Dropping the read before it completes, as when a session races it against
/// a timer and the timer wins, loses nothing: the decoder keeps what its input
/// held, followed by anything the body added before it was dropped.
///
/// ```rust
/// use base_http::body::BufferedBody;
/// use base_http_websocket::{
///     session,
///     wire::{Decoder, Message, Role},
/// };
/// use base_scheduler::Cancellation;
///
/// # futures_lite::future::block_on(async {
/// let mut body = BufferedBody::from(vec![0x81, 2, b'h', b'i']);
/// let mut decoder = Decoder::new(Role::Client);
/// let read = session::read(&mut decoder, &mut body, &Cancellation::never()).await?;
/// assert_eq!(read.size, 4);
/// assert_eq!(decoder.next_message()?, Some(Message::Text("hi")));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # }).unwrap();
/// ```
pub async fn read<B: ReadableBody>(
    decoder: &mut Decoder,
    body: &mut B,
    cancellation: &Cancellation,
) -> Result<Read, B::Error> {
    let mut lent = Lent::new(decoder);
    body.read(&mut lent.buffer, usize::MAX, cancellation).await
}

/// Read from `body` into `decoder`'s input only what the body has ready,
/// without waiting, as [`ReadableBody::try_read`] does: `None` when it has
/// nothing ready and has not ended. Otherwise as [`read`].
pub fn try_read<B: ReadableBody>(
    decoder: &mut Decoder,
    body: &mut B,
) -> Result<Option<Read>, B::Error> {
    let mut lent = Lent::new(decoder);
    body.try_read(&mut lent.buffer, usize::MAX)
}

// The body buffer one read fills for the decoder, and the decoder, borrowed
// meanwhile: the input's spare room, lent as the buffer's own storage, a
// `StreamBuffer` over the loan, which reaches nothing before it, or, for a
// body that gave last time, an empty buffer of the input's read size.
// Dropping it, whether the read completed, was dropped or panicked, adds
// what the read left in the buffer after the input's data: the loan taken
// back and restored in place, or the data copied. A read leaked keeps its
// loan, and adds nothing.
struct Lent<'a> {
    decoder: &'a mut Decoder,
    buffer: BodyBuffer,
    lent: bool,
}

impl<'a> Lent<'a> {
    #[inline]
    fn new(decoder: &'a mut Decoder) -> Self {
        let mut buffer = BodyBuffer::with_read_size(decoder.read_size());
        let lent = !decoder.gives;
        // With room reserved for a large frame in progress.
        let input = decoder.buffer();
        if lent {
            *buffer.own_mut() = StreamBuffer::from(input.lend_pinned_up_to(usize::MAX));
        }
        Self {
            decoder,
            buffer,
            lent,
        }
    }
}

impl Drop for Lent<'_> {
    fn drop(&mut self) {
        let total = self.buffer.len();
        let own = self.buffer.own_mut();
        let input = self.decoder.storage();
        if self.lent && own.len() == total {
            // All of it was read into the lent room: in place, from its
            // start, unless the body moved it to storage of its own.
            match own.take_loan() {
                Some((loan, n)) => input.restore(loan, n),
                None => input.extend(own.data()),
            }
            return;
        }
        // Given data first, then what was read after it, which may lie in
        // the lent room, so it is copied aside before the room is given back.
        let mut own = mem::take(own);
        let rest = own.data().to_vec();
        if let Some((loan, _)) = own.take_loan() {
            input.restore(loan, 0);
        }
        for segment in self.buffer.segments() {
            input.extend(segment);
        }
        input.extend(&rest);
        if self.lent {
            // The body gave: later reads go into a buffer of their own, and
            // copy only what they add.
            self.decoder.gives = true;
        } else if total != 0 && rest.len() == total {
            // A body that added data without giving any reads into the
            // input's room again.
            self.decoder.gives = false;
        }
    }
}
