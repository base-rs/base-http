// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Sessions over Base HTTP bodies: reading a body into a [`Decoder`]'s
//! input, and writing messages into a body's buffer with an [`Encoder`].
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
//! The body is lent only the input's spare room, as a
//! [`StreamBuffer`](base_http::body::StreamBuffer) built over a loan of it,
//! which reaches nothing before the room, so whatever a body does with its
//! buffer, it can only add data, which may make the decoder read other
//! frames or fail with a protocol error, and never changes what the decoder
//! has read; a read that is leaked rather than completed or dropped adds
//! nothing, and the next read drops what it left.
//!
//! The decoder keeps the body buffer for its reads, so that a read builds no
//! buffer: each points it at a new loan of the input's room, and takes the
//! loan back in place when it ends.
use base_http::body::{BodyBuffer, Read, ReadableBody};
use base_scheduler::Cancellation;

use crate::wire::{
    ClosePayload, Decoder, Encoder, FrameHeader, Message, MessageKind, OwnedMessage, Sendable,
    apply_mask, encoder::opcode, message::Token,
};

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
/// assert_eq!(decoder.next_message()?, Some(Message::Text("hi".into())));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # }).unwrap();
/// ```
pub async fn read<B: ReadableBody>(
    decoder: &mut Decoder,
    body: &mut B,
    cancellation: &Cancellation,
) -> Result<Read, B::Error> {
    let mut lent = Lent::new(decoder);
    body.read(lent.buffer(), usize::MAX, cancellation).await
}

/// Read from `body` into `decoder`'s input only what the body has ready,
/// without waiting, as [`ReadableBody::try_read`] does: `None` when it has
/// nothing ready and has not ended. Otherwise as [`read`].
pub fn try_read<B: ReadableBody>(
    decoder: &mut Decoder,
    body: &mut B,
) -> Result<Option<Read>, B::Error> {
    let mut lent = Lent::new(decoder);
    body.try_read(lent.buffer(), usize::MAX)
}

/// Write `message`, a borrowed [`Message`] or an
/// [`OwnedMessage`], as one frame after what
/// `buffer` holds, for a body to send: its header, from `encoder`, then its
/// payload. An owned message's payload of more than 1 KiB is given without a
/// copy, as base-buffer's `SharedBytes`, so that one message kept with
/// [`Message::into_owned`] and sent to many connections costs each a count,
/// and a body writer sends header and payload together, in one vectored
/// write: kept as a server received it, it is given with the header a
/// server sends it with, which the decoder wrote before it, as one piece;
/// built by the application from its own bytes, or copied when kept, it was
/// copied once with that header before it, and is given as one piece too;
/// made with [`OwnedMessage::binary`] or [`OwnedMessage::text`] from the
/// application's own buffer, or reassembled with no room before it, it is
/// given after a block of the header and its first bytes, or all of them,
/// built the first time it is sent so and kept with it; none of it is copied, nor anything allocated,
/// for each connection, unless it is sent as the last fragment of a message
/// `encoder` is continuing, whose header is a continuation's, written for
/// each connection.
/// Anything else is copied after the header, as [`BodyBuffer::give`] copies
/// a small piece, costing what encoding the header and copying the payload
/// does. A client masks the payload with `mask`, a new key for each frame,
/// which copies it; a server gives `None`.
///
/// ```rust
/// use base_http::body::BodyBuffer;
/// use base_http_websocket::{
///     session,
///     wire::{Encoder, Message, Role},
/// };
///
/// let mut buffer = BodyBuffer::new();
/// let message = Message::Binary((&[7; 3]).into());
/// session::write_message(&mut Encoder::new(Role::Server), &message, None, &mut buffer);
/// assert_eq!(buffer.data(), [0x82, 3, 7, 7, 7]);
/// // Kept, it is sent as it was.
/// let mut kept = BodyBuffer::new();
/// let owned = message.into_owned();
/// session::write_message(&mut Encoder::new(Role::Server), &owned, None, &mut kept);
/// assert_eq!(kept.data(), buffer.data());
/// ```
///
/// # Panics
///
/// As [`Encoder::message`] does.
#[inline]
pub fn write_message(
    encoder: &mut Encoder,
    message: &impl Sendable,
    mask: Option<[u8; 4]>,
    buffer: &mut BodyBuffer,
) {
    let Some((kind, payload)) = message.data(Token(())) else {
        return write_control(encoder, message.message(Token(())), mask, buffer);
    };
    let header = encoder.data(kind, true, payload.len(), mask);
    if mask.is_none()
        && payload.len() > GIVEN_COPIED
        && let Some(owned) = message.owned(Token(()))
    {
        return give(&header, kind, owned, buffer);
    }
    buffer.extend(header.as_ref());
    copy(payload, mask, buffer);
}

// Copy `payload` after what `buffer` holds, masked with `mask` when given.
#[inline]
fn copy(payload: &[u8], mask: Option<[u8; 4]>, buffer: &mut BodyBuffer) {
    match mask {
        None => buffer.extend(payload),
        Some(key) => {
            let own = buffer.own_mut();
            let start = own.len();
            own.extend(payload);
            apply_mask(&mut own.data_mut()[start..], key, 0);
        }
    }
}

// Give an owned message's payload after `header`: as it lies, in one piece,
// when it was kept with that header before it, and otherwise after the
// block of that header and its first bytes the message keeps apart, when
// that is the header, so that none of it is copied for each connection.
fn give(header: &FrameHeader, kind: MessageKind, owned: &OwnedMessage, buffer: &mut BodyBuffer) {
    let (shared, framed) = owned.shared();
    if framed != 0 && shared[..framed] == *header.as_ref() {
        buffer.give(shared.clone());
        return;
    }
    let header = header.as_ref();
    // The block holds the header a server sends the whole message with,
    // which a continuation's is not: asked only then, it is never built for
    // a send it cannot serve.
    if framed == 0
        && header[0] == 0x80 | opcode(kind)
        && let Some(apart) = owned.apart(kind)
        && apart.starts_with(header)
    {
        buffer.give(apart.clone());
        let given = apart.len() - header.len();
        if given < shared.len() {
            buffer.give(shared.range(given..shared.len()));
        }
        return;
    }
    buffer.extend(header);
    buffer.give(match framed {
        0 => shared.clone(),
        _ => shared.range(framed..shared.len()),
    });
}

// Write a control frame, copied after its header.
fn write_control(
    encoder: &mut Encoder,
    message: Message<'_>,
    mask: Option<[u8; 4]>,
    buffer: &mut BodyBuffer,
) {
    let header = encoder.message(&message, mask);
    buffer.extend(header.as_ref());
    match message {
        Message::Close(frame) => {
            let close = frame.map_or_else(ClosePayload::empty, |frame| {
                ClosePayload::new(frame.code, frame.reason)
            });
            copy(close.as_ref(), mask, buffer);
        }
        _ => copy(message.frame().1, mask, buffer),
    }
}

// Payloads of at most this many bytes are copied after the header rather
// than given, as `BodyBuffer::give` copies them.
pub(crate) const GIVEN_COPIED: usize = 1024;

// The session's state between reads, which the decoder keeps for it: the
// body buffer each read fills, reused, and whether the last body gave its
// data rather than reading it into the input's room, so that the next read
// goes into the buffer's own storage, copying only what it adds. Between
// reads the buffer is empty, unless a read was leaked.
pub(crate) struct Reads {
    buffer: BodyBuffer,
    gives: bool,
}

impl Reads {
    pub(crate) const fn new() -> Self {
        Self {
            buffer: BodyBuffer::new(),
            gives: false,
        }
    }
}

// One read into the decoder's input, the decoder borrowed meanwhile: the
// session's body buffer, its own storage pointed at a loan of the input's
// spare room, a `StreamBuffer` over the loan, which reaches nothing before
// it, or, for a body that gave last time, the buffer's own storage of the
// input's read size. Dropping it, whether the read completed, was dropped
// or panicked, adds what the read left in the buffer after the input's
// data: the loan taken back and restored in place, or the data copied. A
// read leaked keeps its loan, and adds nothing: the next read drops what it
// left.
struct Lent<'a> {
    decoder: &'a mut Decoder,
}

impl<'a> Lent<'a> {
    #[inline]
    fn new(decoder: &'a mut Decoder) -> Self {
        let read_size = decoder.read_size();
        // With room reserved for a large frame in progress.
        let (input, reads) = decoder.buffer();
        let buffer = &mut reads.buffer;
        if !buffer.is_empty() {
            // Left by a leaked read, which adds nothing.
            buffer.clear();
        }
        if reads.gives {
            // Of the decoder's read size, rather than the last loan's.
            buffer.own_mut().set_read_size(read_size);
        } else {
            input.lend_to(buffer.own_mut());
        }
        Self { decoder }
    }

    #[inline]
    fn buffer(&mut self) -> &mut BodyBuffer {
        &mut self.decoder.reads.buffer
    }
}

impl Drop for Lent<'_> {
    fn drop(&mut self) {
        let (input, reads) = self.decoder.storage();
        let buffer = &mut reads.buffer;
        let total = buffer.len();
        let own = buffer.own_mut();
        if !reads.gives && own.len() == total {
            // All of it was read into the lent room: in place, from its
            // start, unless the body moved it to storage of its own.
            if !input.restore_from(own) {
                input.extend(own.data());
                own.clear();
            }
            return;
        }
        // Given data first, then what was read after it, which may lie in
        // the lent room, so it is copied aside before the room is given back.
        let rest = own.data().to_vec();
        if !reads.gives
            && let Some((loan, _)) = own.take_loan()
        {
            input.restore(loan, 0);
        } else {
            own.clear();
        }
        // Only the given data is left.
        for segment in buffer.segments() {
            input.extend(segment);
        }
        input.extend(&rest);
        buffer.clear();
        if !reads.gives {
            // The body gave: later reads go into the buffer's own storage,
            // and copy only what they add.
            reads.gives = true;
        } else if total != 0 && rest.len() == total {
            // A body that added data without giving any reads into the
            // input's room again.
            reads.gives = false;
        }
    }
}
