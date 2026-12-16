// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Sessions over Base HTTP bodies. So far: reading a body into a
//! [`Decoder`]'s input.
//!
//! A WebSocket session reads its peer's frames from an input body, such as an
//! upgraded HTTP/1 connection's. [`read`] and [`try_read`] read once from the
//! body straight into the decoder's input, without a copy of their own: the
//! input's storage is lent to the [`BodyBuffer`] the body reads into for that
//! read, and returned when it ends, however it ends. Data a body gives rather
//! than reads, as a [`BufferedBody`](base_http::body::BufferedBody) or a
//! channel does, is copied into the input after what it held, in order.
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

// The decoder's input lent as a body buffer's own storage for one read, and
// returned when this is dropped, whether the read completed, was dropped or
// panicked. The decoder is borrowed meanwhile, so nothing sees its input
// missing.
struct Lent<'a> {
    decoder: &'a mut Decoder,
    buffer: BodyBuffer,
}

impl<'a> Lent<'a> {
    fn new(decoder: &'a mut Decoder) -> Self {
        let mut buffer = BodyBuffer::new();
        mem::swap(buffer.own_mut(), decoder.buffer());
        Self { decoder, buffer }
    }
}

impl Drop for Lent<'_> {
    fn drop(&mut self) {
        let total = self.buffer.len();
        let own = self.buffer.own_mut();
        if own.len() == total {
            // All of it is the input's own storage: what it held, then what
            // the read added.
            mem::swap(own, self.decoder.storage());
        } else {
            // Given data, which the buffer keeps before its own storage's
            // data, having moved the input's unread data among it first:
            // the input is all of it, in order.
            let mut input = StreamBuffer::with_read_size(own.read_size());
            for segment in self.buffer.segments() {
                input.extend(segment);
            }
            *self.decoder.storage() = input;
        }
        self.buffer.clear();
    }
}
