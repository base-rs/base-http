// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{fmt, mem, str};

use base_buffer::{SharedBytes, StreamBuffer, StreamBufferAppender};

use super::{
    ControlKind, DEFAULT_MESSAGE_LIMIT, MAX_CONTROL_PAYLOAD, MessageKind, ProtocolError, Role,
    close::{CloseCode, CloseFrame, parse_close},
    error::fail,
    frame::{BINARY, CLOSE, CONTINUATION, Header, PING, PONG, TEXT},
    mask::{apply_mask, unmask_ascii},
    utf8,
};

// The most room reserved for a frame in progress past the input received, so
// that a header alone commits no more memory than this.
const STEP: usize = 256 * 1024;

/// What the [`Decoder`] read next: a piece of a message or a control frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event<'a> {
    /// Some of a message's data.
    Data(Data<'a>),
    /// A ping, which the receiver answers with a pong carrying its payload.
    Ping(&'a [u8]),
    /// A pong.
    Pong(&'a [u8]),
    /// The peer's close frame, with its code and reason unless it carried
    /// none. The decoder reads nothing after it.
    Close(Option<CloseFrame<'a>>),
}

/// A piece of a message's data: what has arrived of it since the last
/// piece, or, when read after [`Decoder::decode_message`] left a message
/// unfinished, what it had assembled. A piece can be empty, as for an empty
/// frame or one that ends within a character, so that the ends of frames and
/// messages are reported.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Data<'a> {
    /// The piece's bytes, or its text. Checked text pieces are whole
    /// characters: a character split between reads or frames joins the next
    /// piece once complete.
    pub payload: Payload<'a>,
    /// Whether the piece ends its frame.
    pub frame_end: bool,
    /// Whether the piece ends its message.
    pub message_end: bool,
}

/// The data of a message, or of a piece of one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Payload<'a> {
    /// Text, checked as UTF-8.
    Text(&'a str),
    /// Bytes.
    Binary(&'a [u8]),
    /// The bytes of text the decoder did not check, as it reads with
    /// [`with_text_validation(false)`](Decoder::with_text_validation). A
    /// piece of it can end within a character.
    UncheckedText(&'a [u8]),
}

impl<'a> Payload<'a> {
    /// The payload's bytes.
    pub fn as_bytes(&self) -> &'a [u8] {
        match self {
            Self::Text(text) => text.as_bytes(),
            Self::Binary(bytes) | Self::UncheckedText(bytes) => bytes,
        }
    }

    /// Whether the payload is text or binary.
    pub fn kind(&self) -> MessageKind {
        match self {
            Self::Text(_) | Self::UncheckedText(_) => MessageKind::Text,
            Self::Binary(_) => MessageKind::Binary,
        }
    }
}

/// A whole message, or a control frame, as [`Decoder::decode_message`]
/// reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Message<'a> {
    /// A text message.
    Text(&'a str),
    /// A binary message.
    Binary(&'a [u8]),
    /// A text message the decoder did not check, as it reads with
    /// [`with_text_validation(false)`](Decoder::with_text_validation): the
    /// application checks it, and fails the connection with 1007 when it is
    /// not UTF-8, as RFC 6455's section 8.1 requires.
    UncheckedText(&'a [u8]),
    /// A ping, which the receiver answers with a pong carrying its payload.
    Ping(&'a [u8]),
    /// A pong.
    Pong(&'a [u8]),
    /// The peer's close frame, with its code and reason unless it carried
    /// none. The decoder reads nothing after it.
    Close(Option<CloseFrame<'a>>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Header,
    Payload,
    Closed,
}

// What a decode found, which the next call to decode releases.
#[derive(Clone, Copy)]
enum Ready {
    Nothing,
    // A message in one frame, whole in the input with nothing before it but
    // its header: its `length` bytes at `start`.
    Frame {
        kind: MessageKind,
        start: usize,
        length: usize,
        message: bool,
    },
    // The first `length` bytes of the input: a piece, or a whole message.
    Data {
        kind: MessageKind,
        length: usize,
        frame_end: bool,
        message_end: bool,
        message: bool,
    },
    // A control frame of `size` bytes at `offset`, its payload of `length`
    // bytes at `start`.
    Control {
        kind: ControlKind,
        offset: usize,
        size: usize,
        start: usize,
        length: usize,
    },
}

/// Decodes the frames one end of a connection receives.
///
/// Its input is a base-buffer [`StreamBuffer`] of its own, the one way it is
/// fed: a session reads what it receives into [`input`](Self::input), copies
/// borrowed bytes into it with [`extend`](StreamBuffer::extend), or gives it
/// an owned vector with [`adopt`](StreamBuffer::adopt), which becomes the
/// input itself when nothing is unread. Then it decodes what the input
/// holds, until a call returns `false`, with
/// [`decode_event`](Self::decode_event), piece by piece, or
/// [`decode_message`](Self::decode_message), message by message, and reads
/// what each found with [`event`](Self::event) or [`message`](Self::message).
/// What was found stays the decoder's, borrowed until the next call to
/// decode, unless [`take_payload`](Self::take_payload) keeps it beyond that.
/// [`next_event`](Self::next_event) and [`next_message`](Self::next_message)
/// do both in one call. The decoder keeps its position between calls, and
/// its input keeps what was added to it, so a session can stop between reads
/// and continue later without losing anything; a read dropped before it
/// completes loses nothing either when it reads into the input as
/// [`session::read`](crate::session::read) does, or adds to it only once it
/// has its data.
///
/// Payload is unmasked in place as it arrives. A message in one frame is
/// returned where it arrived, after its header; a fragmented one is
/// assembled in place, its later fragments moved back over the headers
/// between them. A frame header or a character split between reads, and a
/// control frame, wait in the input until they are whole. A violation of the
/// protocol fails the decoder with a [`ProtocolError`], which every later
/// call returns.
pub struct Decoder {
    role: Role,
    // The limit on assembled messages, and whether text is checked.
    limit: usize,
    validate: bool,
    input: StreamBuffer,
    state: State,
    failed: Option<ProtocolError>,
    // The frame being read: its kind, whether it ends its message, its
    // length, its payload not yet arrived and its mask.
    kind: MessageKind,
    fin: bool,
    length: u64,
    remaining: u64,
    mask: Option<[u8; 4]>,
    // The data message in progress, and the length its headers announced.
    message: Option<MessageKind>,
    message_length: u64,
    // The message's bytes held at the front of the input, unmasked: how
    // many, how many of them are checked as text, ending on a character
    // boundary, and how many belong to frames before the one being read.
    held: usize,
    checked: usize,
    frame_start: usize,
    // Bytes consumed after the held bytes, which the rest of the message is
    // moved back over as it arrives.
    gap: usize,
    ready: Ready,
    // Whether the last decode assembled messages, and whether it found too
    // little input.
    assembling: bool,
    starved: bool,
    // Masked text frames left to unmask and check in two passes, after the
    // fused pass last found text that is not all ASCII.
    plain: u8,
}

impl Decoder {
    /// A decoder for the frames `role` receives, reading 16 KiB at a time,
    /// checking text and assembling messages of up to
    /// [`DEFAULT_MESSAGE_LIMIT`] bytes.
    pub fn new(role: Role) -> Self {
        Self {
            role,
            limit: DEFAULT_MESSAGE_LIMIT,
            validate: true,
            input: StreamBuffer::new(),
            state: State::Header,
            failed: None,
            kind: MessageKind::Binary,
            fin: false,
            length: 0,
            remaining: 0,
            mask: None,
            message: None,
            message_length: 0,
            held: 0,
            checked: 0,
            frame_start: 0,
            gap: 0,
            ready: Ready::Nothing,
            assembling: true,
            starved: true,
            plain: 0,
        }
    }

    /// Limit the messages [`decode_message`](Self::decode_message) assembles
    /// to `limit` bytes. Pieces read with
    /// [`decode_event`](Self::decode_event) are not limited.
    pub fn with_message_limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    /// Offer reads into [`input`](Self::input) `read_size` bytes of room, 16
    /// KiB by default; a message in one frame larger than that grows the
    /// input in steps of at most 256 KiB as it arrives, and the input returns
    /// to the read size once emptied.
    ///
    /// # Panics
    ///
    /// When `read_size` is 0.
    pub fn with_read_size(mut self, read_size: usize) -> Self {
        self.input.set_read_size(read_size);
        self
    }

    /// Whether to check text as UTF-8, as the decoder does by default. With
    /// checking on, it checks each piece of text as it arrives and fails the
    /// connection with 1007 at the first byte that cannot be text, and offers
    /// text as `&str`. With it off, text is offered only as bytes,
    /// [`Message::UncheckedText`] and [`Payload::UncheckedText`], for an
    /// application that checks it anyway, as a JSON parser does: it must then
    /// fail the connection with 1007 on text that is not UTF-8, to keep to
    /// RFC 6455's section 8.1. Close reasons are always checked.
    pub fn with_text_validation(mut self, validate: bool) -> Self {
        self.validate = validate;
        self
    }

    /// The end whose received frames this decodes.
    pub fn role(&self) -> Role {
        self.role
    }

    /// The limit on assembled messages, in bytes.
    pub fn message_limit(&self) -> usize {
        self.limit
    }

    /// The room a read into the input is offered.
    pub fn read_size(&self) -> usize {
        self.input.read_size()
    }

    /// Whether the decoder checks text as UTF-8.
    pub fn validates_text(&self) -> bool {
        self.validate
    }

    /// The input, the one way the decoder is fed, lent for adding data only:
    /// read what was received into it with
    /// [`spare_up_to`](StreamBufferAppender::spare_up_to) and
    /// [`filled`](StreamBufferAppender::filled), `read_from` with any reader,
    /// or a loan; copy borrowed bytes into it with
    /// [`extend`](StreamBufferAppender::extend); or give it an owned vector
    /// with [`adopt`](StreamBufferAppender::adopt), which takes the vector as
    /// the input without a copy when nothing is unread. Its spare room is the
    /// read size, or, while a message in one frame larger than that arrives
    /// for [`decode_message`](Self::decode_message), room for more of the
    /// frame, at most 256 KiB at a time. The appender cannot change or
    /// consume what the input holds, which the decoder has parsed, unmasked
    /// and checked.
    pub fn input(&mut self) -> StreamBufferAppender<'_> {
        self.buffer().appender()
    }

    // Whether the input keeps little beyond the message bytes it holds: the
    // held bytes, the consumed bytes after them, which `settle` keeps no
    // longer than the held bytes or the read size, and an incomplete header
    // or control frame. The oracle checks it whenever more input is needed.
    #[cfg(any(test, fuzzing))]
    pub(crate) fn retains_little(&self) -> bool {
        let bound = self.held
            + self.held.max(self.input.read_size())
            + super::frame::MAX_HEADER
            + MAX_CONTROL_PAYLOAD;
        self.failed.is_some() || self.state == State::Closed || self.input.len() <= bound
    }

    // The input itself, as it is, for the session layer to take back the
    // storage it lent; only ever added to.
    pub(crate) fn storage(&mut self) -> &mut StreamBuffer {
        &mut self.input
    }

    // The input itself, with room reserved for a large frame in progress,
    // for the session layer's reads; only ever added to.
    pub(crate) fn buffer(&mut self) -> &mut StreamBuffer {
        self.starved = false;
        let room = if self.assembling && self.state == State::Payload {
            let arrived = self.input.len() - self.held - self.gap;
            usize::try_from(self.remaining)
                .unwrap_or(usize::MAX)
                .saturating_sub(arrived)
                .min(STEP)
        } else {
            0
        };
        self.input.reserve(room);
        &mut self.input
    }

    /// Whether the decoder has decoded all it can from its input, so that
    /// another read is needed. After the close frame or a failure, input left
    /// unread stays so, and this stays `false`.
    pub fn needs_input(&self) -> bool {
        self.starved && self.failed.is_none() && self.state != State::Closed
    }

    /// Whether the decoder has read the peer's close frame.
    pub fn is_closed(&self) -> bool {
        self.state == State::Closed
    }

    /// Decode the next piece of a message or control frame, returning whether
    /// there is one to read with [`event`](Self::event): `false` until more
    /// input arrives, and after the close frame.
    ///
    /// Called while [`decode_message`](Self::decode_message) was assembling
    /// a message, it finds what was assembled of whole frames as one piece
    /// first, then the rest of the message piece by piece.
    #[inline]
    pub fn decode_event(&mut self) -> Result<bool, ProtocolError> {
        self.decode(false)
    }

    /// What [`decode_event`](Self::decode_event) found, or, after
    /// [`decode_message`](Self::decode_message), the message it found as one
    /// piece; `None` when it found nothing.
    #[inline]
    pub fn event(&self) -> Option<Event<'_>> {
        Some(match self.ready {
            Ready::Nothing => return None,
            Ready::Frame {
                kind,
                start,
                length,
                ..
            } => Event::Data(Data {
                payload: self.payload(kind, start, length),
                frame_end: true,
                message_end: true,
            }),
            Ready::Data {
                kind,
                length,
                frame_end,
                message_end,
                ..
            } => Event::Data(Data {
                payload: self.payload(kind, 0, length),
                frame_end,
                message_end,
            }),
            Ready::Control {
                kind,
                start,
                length,
                ..
            } => {
                let payload = &self.input.data()[start..start + length];
                match kind {
                    ControlKind::Ping => Event::Ping(payload),
                    ControlKind::Pong => Event::Pong(payload),
                    ControlKind::Close => Event::Close(close_frame(payload)),
                }
            }
        })
    }

    /// Decode the next whole message or control frame, returning whether
    /// there is one to read with [`message`](Self::message): `false` until
    /// more input arrives, and after the close frame. Control frames between
    /// a message's fragments are found as they arrive, and the message
    /// continues with the next call.
    ///
    /// A message over the limit fails with 1009 as soon as a frame header
    /// announces a length that would exceed it. Called after pieces of a
    /// message were read with [`decode_event`](Self::decode_event), it finds
    /// the rest of it.
    #[inline]
    pub fn decode_message(&mut self) -> Result<bool, ProtocolError> {
        self.decode(true)
    }

    /// What [`decode_message`](Self::decode_message) found, borrowed from
    /// the input until the next call to decode; `None` when it found nothing,
    /// or when [`decode_event`](Self::decode_event) found a piece.
    #[inline]
    pub fn message(&self) -> Option<Message<'_>> {
        let (kind, start, length) = match self.ready {
            Ready::Frame {
                kind,
                start,
                length,
                message: true,
            } => (kind, start, length),
            Ready::Data {
                kind,
                length,
                message: true,
                ..
            } => (kind, 0, length),
            Ready::Control { .. } => {
                return self.event().map(|event| match event {
                    Event::Ping(payload) => Message::Ping(payload),
                    Event::Pong(payload) => Message::Pong(payload),
                    Event::Close(close) => Message::Close(close),
                    Event::Data(_) => unreachable!("a control frame"),
                });
            }
            _ => return None,
        };
        Some(match self.payload(kind, start, length) {
            Payload::Text(text) => Message::Text(text),
            Payload::Binary(bytes) => Message::Binary(bytes),
            Payload::UncheckedText(bytes) => Message::UncheckedText(bytes),
        })
    }

    /// Take the payload of what was found to keep beyond the next call to
    /// decode: a message's or a piece's bytes, shared where they arrived
    /// without a copy when they are large, at least 512 bytes and half the
    /// input's storage, and copied otherwise, as
    /// [`StreamBuffer::take_front`] decides; a control frame's payload is
    /// copied. `None` when nothing was found. What was found is released, so
    /// [`message`](Self::message) and [`event`](Self::event) then return
    /// `None`.
    #[inline]
    pub fn take_payload(&mut self) -> Option<SharedBytes> {
        match mem::replace(&mut self.ready, Ready::Nothing) {
            Ready::Nothing => None,
            Ready::Frame { start, length, .. } => {
                self.input.advance(start);
                Some(self.input.take_front(length))
            }
            Ready::Data { length, .. } => {
                let payload = self.input.take_front(length);
                self.consumed_front(length);
                Some(payload)
            }
            Ready::Control {
                offset,
                size,
                start,
                length,
                ..
            } => {
                let payload = SharedBytes::from(self.input.data()[start..start + length].to_vec());
                self.consume(offset, size);
                Some(payload)
            }
        }
    }

    /// The next piece of a message or control frame, or `None` until more
    /// input arrives, and after the close frame:
    /// [`decode_event`](Self::decode_event) and [`event`](Self::event) in one
    /// call.
    #[inline]
    pub fn next_event(&mut self) -> Result<Option<Event<'_>>, ProtocolError> {
        Ok(if self.decode_event()? {
            self.event()
        } else {
            None
        })
    }

    /// The next whole message or control frame, or `None` until more input
    /// arrives, and after the close frame:
    /// [`decode_message`](Self::decode_message) and
    /// [`message`](Self::message) in one call.
    #[inline]
    pub fn next_message(&mut self) -> Result<Option<Message<'_>>, ProtocolError> {
        Ok(if self.decode_message()? {
            self.message()
        } else {
            None
        })
    }

    // The input's `length` bytes at `start` as a payload of `kind`.
    #[inline]
    fn payload(&self, kind: MessageKind, start: usize, length: usize) -> Payload<'_> {
        let bytes = &self.input.data()[start..start + length];
        match kind {
            MessageKind::Binary => Payload::Binary(bytes),
            MessageKind::Text if self.validate => Payload::Text(checked(bytes)),
            MessageKind::Text => Payload::UncheckedText(bytes),
        }
    }

    fn decode(&mut self, assembling: bool) -> Result<bool, ProtocolError> {
        if let Some(found) = self.quickly(assembling) {
            return found;
        }
        self.release();
        if let Some(error) = self.failed {
            return Err(error);
        }
        self.assembling = assembling;
        let found = match self.state {
            State::Closed => false,
            _ => self
                .step(assembling)
                .map_err(|error| fail(&mut self.failed, error))?,
        };
        self.starved = !found;
        Ok(found)
    }

    // Decode the common case without the general path's bookkeeping: with
    // nothing assembled and nothing failed, after a message in one frame or
    // nothing, a valid message in one frame that is whole in the input. `None`
    // for anything else, which the general path decodes, checking each rule;
    // a frame found here keeps every rule it checks.
    #[inline]
    fn quickly(&mut self, assembling: bool) -> Option<Result<bool, ProtocolError>> {
        // A message in one frame leaves nothing held, so it is released
        // here, whatever comes next.
        match self.ready {
            Ready::Frame { start, length, .. } => {
                self.ready = Ready::Nothing;
                self.input.advance(start + length);
            }
            Ready::Nothing => {}
            _ => return None,
        }
        if self.state != State::Header
            || self.held != 0
            || self.gap != 0
            || self.message.is_some()
            || self.failed.is_some()
        {
            return None;
        }
        self.assembling = assembling;
        let data = self.input.data_mut();
        let Ok(Some((header, size))) = Header::parse(data) else {
            return None;
        };
        let kind = match header.opcode {
            TEXT => MessageKind::Text,
            BINARY => MessageKind::Binary,
            _ => return None,
        };
        if !header.fin
            || header.reserved != 0
            || header.mask.is_some() != (self.role == Role::Server)
            || header.length > (data.len() - size) as u64
            || (assembling && header.length > self.limit as u64)
        {
            return None;
        }
        let length = header.length as usize;
        let payload = &mut data[size..size + length];
        let checking = kind == MessageKind::Text && self.validate;
        let fuse = checking && self.plain == 0;
        let ascii = unmask(payload, header.mask, 0, fuse);
        if checking && header.mask.is_some() {
            self.plain = plain_after(self.plain, fuse, ascii);
        }
        // Unmasked, the frame cannot go to the general path, which would
        // unmask it again: invalid text fails here, as it would there.
        if checking && !ascii && str::from_utf8(payload).is_err() {
            return Some(Err(fail(&mut self.failed, ProtocolError::invalid_text())));
        }
        self.ready = Ready::Frame {
            kind,
            start: size,
            length,
            message: assembling,
        };
        self.starved = false;
        Some(Ok(true))
    }

    // Release what the last decode found, consuming it.
    fn release(&mut self) {
        match mem::replace(&mut self.ready, Ready::Nothing) {
            Ready::Nothing => {}
            Ready::Frame { .. } => unreachable!("released by `quickly`"),
            Ready::Data { length, .. } => {
                self.input.advance(length);
                self.consumed_front(length);
            }
            Ready::Control { offset, size, .. } => self.consume(offset, size),
        }
    }

    // Account for `length` held bytes taken from the front of the input.
    fn consumed_front(&mut self, length: usize) {
        self.held -= length;
        self.checked -= length;
        self.frame_start = self.frame_start.saturating_sub(length);
        self.settle();
    }

    // Consume `size` bytes at `offset`, which is the end of the held bytes
    // and the gap after them.
    fn consume(&mut self, offset: usize, size: usize) {
        debug_assert_eq!(offset, self.held + self.gap);
        self.gap += size;
        self.settle();
    }

    // Consume the gap after the held bytes once nothing is held, or once it
    // is longer than both the held bytes and the read size, moving the held
    // bytes forward past it first. While a message is held, its later
    // fragments are moved back over the gap as they arrive, so the gap holds
    // only consumed headers and control frames, which a peer could otherwise
    // send without end between fragments; releasing it moves at most the
    // gap's length, so movement stays proportional to what arrives.
    fn settle(&mut self) {
        if self.gap == 0 {
            return;
        }
        if self.held != 0 {
            if self.gap <= self.held.max(self.input.read_size()) {
                return;
            }
            // Within the gap, which is at least as long as the held bytes.
            self.input.data_mut().copy_within(..self.held, self.gap);
        }
        self.input.advance(self.gap);
        self.gap = 0;
    }

    // Decode what the input holds until something is found, or more input
    // is needed.
    fn step(&mut self, assembling: bool) -> Result<bool, ProtocolError> {
        loop {
            if self.state == State::Header {
                // What `decode_message` assembled of finished frames, read
                // on as pieces.
                if !assembling && self.earlier(self.validating()) {
                    return Ok(true);
                }
                let offset = self.held + self.gap;
                let Some((header, size)) = Header::parse(&self.input.data()[offset..])? else {
                    return Ok(false);
                };
                self.check(&header)?;
                if header.opcode >= CLOSE {
                    return self.control(header, offset, size);
                }
                if offset == 0 && self.whole(&header, size, assembling)? {
                    return Ok(true);
                }
                self.start(header, assembling)?;
                self.consume(offset, size);
                self.frame_start = self.held;
                self.state = State::Payload;
            }
            if assembling && self.message_length > self.limit as u64 {
                // Its headers were read as pieces, without the limit.
                return Err(too_big());
            }
            self.arrive()?;
            let frame_end = self.remaining == 0;
            let message_end = frame_end && self.fin;
            let text = self.validating();
            if message_end && text && self.checked != self.held {
                return Err(ProtocolError::invalid_text());
            }
            if assembling {
                if !frame_end {
                    return Ok(false);
                }
                self.state = State::Header;
                if !message_end {
                    continue;
                }
                self.end_message();
                self.ready = Ready::Data {
                    kind: self.kind,
                    length: self.held,
                    frame_end: true,
                    message_end: true,
                    message: true,
                };
                return Ok(true);
            }
            let ready = if text { self.checked } else { self.held };
            if self.earlier(text) {
                return Ok(true);
            }
            if ready == 0 && !frame_end {
                return Ok(false);
            }
            if frame_end {
                self.state = State::Header;
            }
            if message_end {
                self.end_message();
            }
            self.ready = Ready::Data {
                kind: self.kind,
                length: ready,
                frame_end,
                message_end,
                message: false,
            };
            return Ok(true);
        }
    }

    // Find a message in one frame that is whole in the input, with nothing
    // assembled before it, where it is: the common case, which needs none of
    // the bookkeeping of a message arriving in pieces.
    fn whole(
        &mut self,
        header: &Header,
        size: usize,
        assembling: bool,
    ) -> Result<bool, ProtocolError> {
        let kind = match header.opcode {
            TEXT => MessageKind::Text,
            BINARY => MessageKind::Binary,
            _ => return Ok(false),
        };
        // A continuation, or a frame breaking the fragmentation rules, takes
        // the general path, which checks them.
        if !header.fin || self.message.is_some() || header.length > (self.input.len() - size) as u64
        {
            return Ok(false);
        }
        let length = header.length as usize;
        if assembling && length > self.limit {
            return Err(too_big());
        }
        let payload = &mut self.input.data_mut()[size..size + length];
        let checking = kind == MessageKind::Text && self.validate;
        let fuse = checking && self.plain == 0;
        let ascii = unmask(payload, header.mask, 0, fuse);
        if checking && header.mask.is_some() {
            self.plain = plain_after(self.plain, fuse, ascii);
        }
        if checking && !ascii && str::from_utf8(payload).is_err() {
            return Err(ProtocolError::invalid_text());
        }
        self.ready = Ready::Frame {
            kind,
            start: size,
            length,
            message: assembling,
        };
        Ok(true)
    }

    // Whether the message in progress is text being checked.
    fn validating(&self) -> bool {
        self.kind == MessageKind::Text && self.validate
    }

    // Find what was assembled of frames before the one being read, as a
    // piece on its own: all of it, or, for checked text, as far as the last
    // whole character, which a character begun in an earlier frame and
    // finished in a later one joins.
    fn earlier(&mut self, text: bool) -> bool {
        let mut length = if self.state == State::Header {
            self.held
        } else {
            self.frame_start
        };
        if text {
            if length >= self.checked {
                length = self.checked;
            } else {
                let data = self.input.data();
                while length != 0 && data[length] & 0xc0 == 0x80 {
                    length -= 1;
                }
            }
        }
        if length == 0 {
            return false;
        }
        self.ready = Ready::Data {
            kind: self.kind,
            length,
            frame_end: true,
            message_end: false,
            message: false,
        };
        true
    }

    // Unmask the frame's payload that has arrived after the held bytes and
    // the gap, move it back over the gap, and check it as text.
    fn arrive(&mut self) -> Result<(), ProtocolError> {
        let start = self.held + self.gap;
        let available =
            (self.input.len() - start).min(usize::try_from(self.remaining).unwrap_or(usize::MAX));
        if available != 0 {
            let offset = ((self.length - self.remaining) % 4) as usize;
            let data = self.input.data_mut();
            // Moved back over the gap before it is unmasked, so that the copy
            // reads the bytes as they arrived rather than ones just written.
            if self.gap != 0 {
                data.copy_within(start..start + available, self.held);
            }
            let checking = self.kind == MessageKind::Text && self.validate;
            let fuse = checking && self.plain == 0;
            let pieces = &mut data[self.held..self.held + available];
            let ascii = unmask(pieces, self.mask, offset, fuse);
            if checking && self.mask.is_some() {
                self.plain = plain_after(self.plain, fuse, ascii);
            }
            // ASCII after text checked to a character boundary is checked.
            if ascii && self.checked == self.held {
                self.checked += available;
            }
            self.held += available;
            self.remaining -= available as u64;
        }
        if self.validating() {
            if self.checked < self.held {
                let Some((text, _)) = utf8::split(&self.input.data()[self.checked..self.held])
                else {
                    return Err(ProtocolError::invalid_text());
                };
                self.checked += text.len();
            }
        } else {
            self.checked = self.held;
        }
        Ok(())
    }

    // Find a control frame once all of it has arrived, unmasking its payload.
    fn control(
        &mut self,
        header: Header,
        offset: usize,
        size: usize,
    ) -> Result<bool, ProtocolError> {
        // At most 125 bytes, as `check` made sure.
        let length = header.length as usize;
        if self.input.len() - offset < size + length {
            return Ok(false);
        }
        let start = offset + size;
        if let Some(key) = header.mask {
            apply_mask(&mut self.input.data_mut()[start..start + length], key, 0);
        }
        let kind = match header.opcode {
            PING => ControlKind::Ping,
            PONG => ControlKind::Pong,
            _ => {
                parse_close(&self.input.data()[start..start + length])?;
                self.state = State::Closed;
                ControlKind::Close
            }
        };
        self.ready = Ready::Control {
            kind,
            offset,
            size: size + length,
            start,
            length,
        };
        Ok(true)
    }

    // Check a frame's header against the rules every frame keeps.
    fn check(&self, header: &Header) -> Result<(), ProtocolError> {
        if header.reserved != 0 {
            return Err(ProtocolError::protocol(
                "reserved bits set without an extension",
            ));
        }
        match (self.role, header.mask) {
            (Role::Server, None) => {
                return Err(ProtocolError::protocol("unmasked frame from a client"));
            }
            (Role::Client, Some(_)) => {
                return Err(ProtocolError::protocol("masked frame from a server"));
            }
            _ => {}
        }
        match header.opcode {
            CONTINUATION | TEXT | BINARY => Ok(()),
            CLOSE | PING | PONG => {
                if !header.fin {
                    return Err(ProtocolError::protocol("fragmented control frame"));
                }
                if header.length > MAX_CONTROL_PAYLOAD as u64 {
                    return Err(ProtocolError::protocol(
                        "control frame payload over 125 bytes",
                    ));
                }
                Ok(())
            }
            _ => Err(ProtocolError::protocol("reserved opcode")),
        }
    }

    // Start reading a data frame's payload, against the fragmentation rules
    // and, when assembling, the message limit.
    fn start(&mut self, header: Header, assembling: bool) -> Result<(), ProtocolError> {
        let kind = match header.opcode {
            CONTINUATION => self.message.ok_or(ProtocolError::protocol(
                "continuation without a message in progress",
            ))?,
            _ => {
                if self.message.is_some() {
                    return Err(ProtocolError::protocol(
                        "new message while another is in progress",
                    ));
                }
                self.message_length = 0;
                let kind = if header.opcode == TEXT {
                    MessageKind::Text
                } else {
                    MessageKind::Binary
                };
                self.message = Some(kind);
                kind
            }
        };
        self.message_length = self.message_length.saturating_add(header.length);
        if assembling && self.message_length > self.limit as u64 {
            return Err(too_big());
        }
        self.kind = kind;
        self.fin = header.fin;
        self.length = header.length;
        self.remaining = header.length;
        self.mask = header.mask;
        Ok(())
    }

    fn end_message(&mut self) {
        self.message = None;
        self.message_length = 0;
    }
}

// Unmask `data` with `key` when there is one, from `offset` within its
// payload, and return whether it is all ASCII, checked in the same pass, when
// `fuse` and masked; otherwise `false`, leaving the check to the caller.
#[inline]
fn unmask(data: &mut [u8], key: Option<[u8; 4]>, offset: usize, fuse: bool) -> bool {
    match key {
        Some(key) if fuse => unmask_ascii(data, key, offset),
        Some(key) => {
            apply_mask(data, key, offset);
            false
        }
        None => false,
    }
}

// Arrivals of masked text, each a frame or the part of one that a read
// brought, unmasked and checked in two passes after the fused pass finds text
// that is not all ASCII: such text is checked in full anyway, and the fused
// pass would only add its own work; the fused pass is tried again after them,
// in case the text has turned to ASCII. Counting arrivals rather than frames
// keeps the retry as frequent, in bytes, for a large frame read in pieces.
const PLAIN_RUN: u8 = 64;

// How many arrivals of masked text are left to unmask in two passes, after one
// unmasked with the fused pass, `fused`, or not, that found `ascii` text.
#[inline]
fn plain_after(plain: u8, fused: bool, ascii: bool) -> u8 {
    match (fused, ascii) {
        (true, true) => 0,
        (true, false) => PLAIN_RUN,
        (false, _) => plain - 1,
    }
}

// Text the decoder checked, as the `&str` it is: the crate's one unsafe
// operation. Each byte of text is checked once, as it arrives, so this does
// not check it again; debug builds, which the tests and the fuzz target run,
// check it again here.
#[allow(unsafe_code)]
fn checked(bytes: &[u8]) -> &str {
    debug_assert!(str::from_utf8(bytes).is_ok(), "text checked as it arrived");
    // SAFETY: the precondition is the decoder's own check. It calls this only
    // for text it checked: `Ready::Frame` text is a whole frame found valid by
    // `str::from_utf8` or found all ASCII as it was unmasked, and `Ready::Data`
    // text is at most `checked` bytes of the held bytes, the prefix that
    // `utf8::split` or the ASCII pass accepted, ending on a character
    // boundary, or a prefix of it cut at a character boundary by `earlier`.
    // Nothing changes checked bytes afterwards. Outside the decoder, the
    // input is lent only as a `StreamBufferAppender`, which can add after the
    // data but can neither change nor consume it, and the session layer's
    // reads, the one other way in, only add too. Inside it, unmasking and
    // moving fragments back touch only bytes after the held ones, and
    // releasing a gap moves the held bytes whole, keeping their content and
    // their offsets from the front, which `held` and `checked` count.
    unsafe { str::from_utf8_unchecked(bytes) }
}

// A close frame's code and reason, which `parse_close` accepted when the frame
// was found.
fn close_frame(payload: &[u8]) -> Option<CloseFrame<'_>> {
    parse_close(payload).expect("checked when the frame was found")
}

fn too_big() -> ProtocolError {
    ProtocolError::new(CloseCode::MESSAGE_TOO_BIG, "message exceeds the limit")
}

impl fmt::Debug for Decoder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Decoder")
            .field("role", &self.role)
            .field("message_limit", &self.limit)
            .field("validates_text", &self.validate)
            .field("closed", &self.is_closed())
            .field("failed", &self.failed)
            .finish_non_exhaustive()
    }
}
