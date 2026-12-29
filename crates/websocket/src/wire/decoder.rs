// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{fmt, mem, ops::ControlFlow, str};

use base_buffer::StreamBuffer;

use super::{
    CONTROL_PAYLOAD_SIZE_LIMIT, ControlKind, DEFAULT_MESSAGE_SIZE_LIMIT, Input, MessageKind,
    ProtocolError, Role,
    close::{CloseCode, parse_close},
    error::fail,
    frame::{BINARY, CLOSE, CONTINUATION, Header, PING, PONG, TEXT},
    mask::{apply_mask, unmask_ascii, unmask_from},
    message::{Bytes, CloseFrame, Message, Text, text},
    utf8,
};

// The most room reserved for a frame in progress past the input received, so
// that a header alone commits no more memory than this.
const STEP: usize = 256 * 1024;

// Messages of at least this many bytes are fenced in the input as they are
// found, so that keeping one shares it where it arrived, when the input's
// rule for sharing a piece agrees; smaller ones are copied when kept.
const SHARED: usize = 512;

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
#[non_exhaustive]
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Header,
    Payload,
    Closed,
}

// Not a failure: what a decoder's `failed` holds while text checking, turned
// on during a message, waits for the next, so that the fast paths, which
// only test whether it holds anything, hand each decode to the general path,
// which turns checking on once nothing found or held is left of a message.
// No failure has code 0, which is never sent.
const CHECKING: ProtocolError = ProtocolError::new(CloseCode::new(0), "text checking to start");

fn checking(failed: ProtocolError) -> bool {
    failed.code().get() == 0
}

// What a decode found, which the next call to decode, or handing out the
// input, releases.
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
/// Its input is a base-buffer `StreamBuffer` of its own, the one way it is
/// fed, handed out append-only as an [`Input`]: a session reads what it
/// receives into [`input`](Self::input), copies borrowed bytes into it with
/// [`extend`](Input::extend), or gives it an owned vector with
/// [`adopt`](Input::adopt), which becomes the input itself when nothing is
/// unread. Then it decodes what the input
/// holds, until a call returns `false`, with
/// [`decode_event`](Self::decode_event), piece by piece, or
/// [`decode_message`](Self::decode_message), message by message, and reads
/// what each found with [`event`](Self::event) or [`message`](Self::message).
/// What was found stays the decoder's, borrowed until the next call to
/// decode; a message kept beyond that is kept with
/// [`Message::into_owned`], without a copy when it is large.
/// [`next_event`](Self::next_event) and [`next_message`](Self::next_message)
/// do both in one call. The decoder keeps its position between calls, and
/// its input keeps what was added to it, so a session can stop between reads
/// and continue later without losing anything; a read dropped before it
/// completes loses nothing either when it reads into the input as
/// [`session::read`](crate::session::read) does, or adds to it only once it
/// has its data.
///
/// Payload is unmasked in place as it arrives, and text checked in the same
/// pass. A message in one frame is returned where it arrived, after its
/// header; a fragmented one is assembled in place, its later fragments moved
/// back over the headers between them. A frame header or a character split
/// between reads, and a control frame, wait in the input until they are
/// whole. The input is handed out only to be added to, so what the decoder
/// has checked stays as it was. A violation of the
/// protocol fails the decoder with a [`ProtocolError`], which every later
/// call returns.
pub struct Decoder {
    role: Role,
    // The limit on assembled messages, and whether text is checked.
    message_size_limit: usize,
    validate: bool,
    input: StreamBuffer,
    state: State,
    // The failure every later call reports again, or `CHECKING`.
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
    // The session layer's state between reads, which the decoder only
    // keeps: the body buffer its reads fill, reused rather than built for
    // each read.
    pub(crate) reads: crate::session::Reads,
}

impl Decoder {
    /// A decoder for the frames `role` receives, reading 16 KiB and 16 bytes
    /// at a time, room for a 16 KiB message's frame with its header, checking
    /// text and assembling messages of up to
    /// [`DEFAULT_MESSAGE_SIZE_LIMIT`] bytes.
    pub fn new(role: Role) -> Self {
        Self {
            role,
            message_size_limit: DEFAULT_MESSAGE_SIZE_LIMIT,
            validate: true,
            input: StreamBuffer::with_read_size(super::DEFAULT_READ_SIZE),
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
            reads: crate::session::Reads::new(),
        }
    }

    /// Limit the messages [`decode_message`](Self::decode_message) assembles
    /// to `limit` bytes. Pieces read with
    /// [`decode_event`](Self::decode_event) are not limited.
    pub fn with_message_size_limit(mut self, limit: usize) -> Self {
        self.message_size_limit = limit;
        self
    }

    /// Offer reads into [`input`](Self::input) `read_size` bytes of room, 16
    /// KiB and 16 bytes by default; a message in one frame larger than that
    /// grows the input in steps of at most 256 KiB as it arrives, and the
    /// input returns to the read size once emptied.
    ///
    /// # Panics
    ///
    /// When `read_size` is 0.
    pub fn with_read_size(mut self, read_size: usize) -> Self {
        self.input.set_read_size(read_size);
        self
    }

    /// Whether to check text as UTF-8, as the decoder does by default. With
    /// checking on, it checks each piece of text as it arrives, unmasking and
    /// checking it in one pass, fails the connection with 1007 at the first
    /// byte that cannot be text, and offers text as `&str`. With it off, text is offered only as bytes,
    /// [`Message::UncheckedText`] and [`Payload::UncheckedText`], for an
    /// application that checks it anyway, as a JSON parser does: it must then
    /// fail the connection with 1007 on text that is not UTF-8, to keep to
    /// RFC 6455's section 8.1. Close reasons are always checked.
    ///
    /// Turned off, checking stops at once. Turned on after the decoder has
    /// decoded anything, it starts at the next message: a message, or piece
    /// of one, found or in progress then, whose text arrived unchecked, is
    /// still offered unchecked.
    pub fn with_text_validation(mut self, validate: bool) -> Self {
        if !validate {
            self.validate = false;
            if self.failed.is_some_and(checking) {
                self.failed = None;
            }
        } else if !self.validate && self.failed.is_none() {
            self.failed = Some(CHECKING);
            self.turn_on();
        }
        self
    }

    // Whether `failed` is no failure, but checking waiting to start, and if
    // so, start it when it can.
    #[cold]
    #[inline(never)]
    fn turned_on(&mut self, failed: ProtocolError) -> bool {
        if !checking(failed) {
            return false;
        }
        self.turn_on();
        true
    }

    // Start checking text, turned on during a message, once nothing found
    // or held is left of one and a header is next.
    #[cold]
    fn turn_on(&mut self) {
        if matches!(self.ready, Ready::Nothing)
            && (self.held | self.gap) == 0
            && self.state == State::Header
            && self.message.is_none()
        {
            self.failed = None;
            self.validate = true;
        }
    }

    /// The end whose received frames this decodes.
    pub fn role(&self) -> Role {
        self.role
    }

    /// The limit on assembled messages, in bytes.
    pub fn message_size_limit(&self) -> usize {
        self.message_size_limit
    }

    /// The room a read into the input is offered.
    pub fn read_size(&self) -> usize {
        self.input.read_size()
    }

    /// Whether the decoder checks text as UTF-8, or will from the next
    /// message, as [`with_text_validation`](Self::with_text_validation) set.
    pub fn validates_text(&self) -> bool {
        self.validate || self.failed.is_some_and(checking)
    }

    /// The input, the one way the decoder is fed, handed out append-only:
    /// read what was received into its spare room with
    /// [`spare_up_to`](Input::spare_up_to) and [`filled`](Input::filled), or
    /// [`read_from`](Input::read_from) with any reader; copy borrowed bytes
    /// into it with [`extend`](Input::extend); or give it an owned vector with
    /// [`adopt`](Input::adopt), which takes the vector as the input without a
    /// copy when it holds nothing. Its spare room is the read size, or, while
    /// a message in one frame larger than that arrives for
    /// [`decode_message`](Self::decode_message), room for more of the frame,
    /// at most 256 KiB at a time. Nothing done with it changes what the
    /// decoder has read, so what was found stays to be read.
    pub fn input(&mut self) -> Input<'_> {
        Input::new(self.buffer().0)
    }

    // Whether text is checked now, rather than from the next message.
    #[cfg(any(test, fuzzing))]
    pub(crate) fn checks_text_now(&self) -> bool {
        self.validate
    }

    // Whether the input keeps little beyond the message bytes it holds: the
    // held bytes, the consumed bytes after them, which `settle` keeps no
    // longer than the held bytes or the read size, an incomplete header or
    // control frame. The oracle checks it whenever more input is needed,
    // after a decode that did not fail.
    #[cfg(any(test, fuzzing))]
    pub(crate) fn retains_little(&self) -> bool {
        let bound = self.held
            + self.held.max(self.input.read_size())
            + super::frame::HEADER_SIZE_LIMIT
            + CONTROL_PAYLOAD_SIZE_LIMIT;
        self.state == State::Closed || self.input.len() <= bound
    }

    // The input itself, as it is, for the session layer to take back the
    // storage it lent, and the session's state.
    pub(crate) fn storage(&mut self) -> (&mut StreamBuffer, &mut crate::session::Reads) {
        (&mut self.input, &mut self.reads)
    }

    // The input itself, for the session layer to lend a read its spare room
    // and append what the read added, with room reserved for a large frame
    // in progress, and the session's state.
    pub(crate) fn buffer(&mut self) -> (&mut StreamBuffer, &mut crate::session::Reads) {
        self.starved = false;
        let room = if self.assembling && self.state == State::Payload {
            let arrived = self.input.len().saturating_sub(self.held + self.gap);
            usize::try_from(self.remaining)
                .unwrap_or(usize::MAX)
                .saturating_sub(arrived)
                .min(STEP)
        } else {
            0
        };
        self.input.reserve(room);
        (&mut self.input, &mut self.reads)
    }

    /// Whether the decoder has decoded all it can from its input, so that
    /// another read is needed. After the close frame or a failure, input left
    /// unread stays so, and this stays `false`.
    pub fn needs_input(&self) -> bool {
        self.starved && self.failed.is_none_or(checking) && self.state != State::Closed
    }

    /// Whether the decoder has read the peer's close frame.
    pub fn is_closed(&self) -> bool {
        self.state == State::Closed
    }

    // The control frame found, its kind and payload, however it was decoded,
    // or `None` for anything else. The session asks after every frame, so
    // this reads the decoder's state rather than building the message or
    // piece found.
    #[inline]
    pub(crate) fn found_control(&self) -> Option<(ControlKind, &[u8])> {
        match self.ready {
            Ready::Control {
                kind,
                start,
                length,
                ..
            } => Some((kind, &self.input.data()[start..start + length])),
            _ => None,
        }
    }

    // The control frame found, as a message, out of the data messages' way.
    #[inline(never)]
    fn control_message(&self, kind: ControlKind, start: usize, length: usize) -> Message<'_> {
        let payload = &self.input.data()[start..start + length];
        match kind {
            ControlKind::Ping => Message::Ping(payload),
            ControlKind::Pong => Message::Pong(payload),
            ControlKind::Close => Message::Close(close_frame(payload)),
        }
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
    /// the input until the next call to decode;
    /// `None` when it found nothing, or when
    /// [`decode_event`](Self::decode_event) found a piece.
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
            Ready::Control {
                kind,
                start,
                length,
                ..
            } => return Some(self.control_message(kind, start, length)),
            _ => return None,
        };
        let bytes = Bytes::input(&self.input.data()[start..start + length], &self.input);
        Some(message(kind, self.validate, bytes))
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

    /// Decode every whole message and control frame the input holds, as
    /// [`decode_message`](Self::decode_message) would one by one, calling
    /// `each` with each, borrowed for that call: messages in one frame one
    /// after another are read in one pass over the input, without the
    /// decoder keeping each between calls, and anything else, fragments and
    /// control frames among them, as `decode_message` reads it.
    ///
    /// Returns `ControlFlow::Continue(())` once the input holds no more whole
    /// messages, or after the close frame, and `ControlFlow::Break` with the
    /// value `each` returned to stop early, leaving the message it stopped
    /// at found: [`message`](Self::message) reads it, and the next call to
    /// decode reads on after it. A message `each` keeps beyond its call it
    /// keeps with [`Message::into_owned`], as anywhere else. A violation of
    /// the protocol fails the decoder, after `each` has seen the messages
    /// before it, as `decode_message` would.
    ///
    /// ```rust
    /// use std::ops::ControlFlow;
    ///
    /// use base_http_websocket::wire::{Decoder, Message, Role};
    ///
    /// let mut decoder = Decoder::new(Role::Client);
    /// decoder.input().extend(&[0x81, 2, b'h', b'i', 0x89, 0, 0x82, 1, 7]);
    /// let mut seen = Vec::new();
    /// let flow = decoder.decode_messages(|message| {
    ///     seen.push(format!("{message:?}"));
    ///     ControlFlow::<()>::Continue(())
    /// })?;
    /// assert_eq!(flow, ControlFlow::Continue(()));
    /// assert_eq!(seen, ["Text(\"hi\")", "Ping([])", "Binary([7])"]);
    /// # Ok::<(), base_http_websocket::wire::ProtocolError>(())
    /// ```
    pub fn decode_messages<B>(
        &mut self,
        mut each: impl FnMut(Message<'_>) -> ControlFlow<B>,
    ) -> Result<ControlFlow<B>, ProtocolError> {
        loop {
            if let Some(flow) = self.whole_messages(&mut each)? {
                return Ok(ControlFlow::Break(flow));
            }
            if !self.decode_message()? {
                return Ok(ControlFlow::Continue(()));
            }
            // A message the general path assembled is offered as it is
            // built, as the batch offers one, rather than through `message`,
            // whose arms meet through memory, a control frame's being out of
            // line: read back at once, that cost a store-forwarding stall a
            // message, 4–12% of a small fragmented one.
            let flow = match self.ready {
                Ready::Data {
                    kind,
                    length,
                    message: true,
                    ..
                } => {
                    let bytes = Bytes::input(&self.input.data()[..length], &self.input);
                    each(message(kind, self.validate, bytes))
                }
                _ => each(self.message().expect("a message found")),
            };
            if let ControlFlow::Break(flow) = flow {
                return Ok(ControlFlow::Break(flow));
            }
        }
    }

    // Offer each message in one frame, whole in the input one after another,
    // to `each`, with a cursor of its own over the input, which the input
    // advances past once: the value `each` stopped with, the message it
    // stopped at left found, or `None` once anything else is next.
    fn whole_messages<B>(
        &mut self,
        each: &mut impl FnMut(Message<'_>) -> ControlFlow<B>,
    ) -> Result<Option<B>, ProtocolError> {
        match self.ready {
            Ready::Frame { start, length, .. } => {
                self.ready = Ready::Nothing;
                self.input.advance(start + length);
            }
            Ready::Nothing => {}
            _ => return Ok(None),
        }
        if (self.held | self.gap) != 0
            || self.state != State::Header
            || self.message.is_some()
            || self.failed.is_some()
        {
            return Ok(None);
        }
        self.assembling = true;
        // Messages the input would fence, to be shared where they arrived
        // when kept, are left for `decode_message`, which fences them as it
        // finds them: those read here are copied when kept.
        let limit = Some(
            self.message_size_limit
                .min(self.input.fence_floor().saturating_sub(1)),
        );
        let data = self.input.data_mut();
        let mut at = 0;
        let mut stopped = None;
        let mut failed = None;
        while let Some(found) = frame_at(
            &mut data[at..],
            self.role,
            limit,
            self.validate,
            &mut self.plain,
        ) {
            let (kind, start, length) = match found {
                Ok(found) => found,
                Err(error) => {
                    failed = Some(error);
                    break;
                }
            };
            let payload = &data[at + start..at + start + length];
            if let ControlFlow::Break(flow) = each(message(kind, self.validate, payload.into())) {
                stopped = Some((flow, kind, start, length));
                break;
            }
            at += start + length;
        }
        // Only past what was read: advancing an empty input by nothing
        // would count as an emptying, which shrinks storage still needed.
        if at != 0 {
            self.input.advance(at);
        }
        if let Some(error) = failed {
            return Err(fail(&mut self.failed, error));
        }
        Ok(stopped.map(|(flow, kind, start, length)| {
            // Left found, as `decode_message` leaves it.
            self.ready = Ready::Frame {
                kind,
                start,
                length,
                message: true,
            };
            self.starved = false;
            flow
        }))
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

    // The input's `length` bytes at `start` as a payload of `kind`, which a
    // decode found, and the input still holds, since it is only added to.
    #[inline]
    fn payload(&self, kind: MessageKind, start: usize, length: usize) -> Payload<'_> {
        let bytes = &self.input.data()[start..start + length];
        match kind {
            MessageKind::Binary => Payload::Binary(bytes),
            MessageKind::Text if self.validate => Payload::Text(text(bytes)),
            MessageKind::Text => Payload::UncheckedText(bytes),
        }
    }

    #[inline]
    fn decode(&mut self, assembling: bool) -> Result<bool, ProtocolError> {
        if let Some(found) = self.quickly(assembling) {
            return found;
        }
        self.release();
        if let Some(error) = self.failed
            && !self.turned_on(error)
        {
            return Err(error);
        }
        self.assembling = assembling;
        let found = match self.state {
            State::Closed => false,
            _ => self
                .step(assembling)
                .map_err(|error| fail(&mut self.failed, error))?,
        };
        if found {
            self.fence();
        }
        self.starved = !found;
        Ok(found)
    }

    // Let a message found be kept without a copy when it is large, by
    // fencing it in the input, which then never writes it again while it is
    // shared.
    #[inline]
    fn fence(&mut self) {
        let (start, length) = match self.ready {
            Ready::Frame {
                start,
                length,
                message: true,
                ..
            } => (start, length),
            Ready::Data {
                length,
                message: true,
                ..
            } => (0, length),
            _ => return,
        };
        if length >= SHARED && length >= self.input.fence_floor() {
            self.fence_frame(start, length);
        }
    }

    // Fence a large message found at `start` in the input, so that kept, it
    // is shared where it lies; a message not fenced is copied when kept.
    #[inline(never)]
    fn fence_frame(&mut self, start: usize, length: usize) {
        self.input.fence(start..start + length);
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
        if (self.held | self.gap) != 0
            || self.state != State::Header
            || self.message.is_some()
            || self.failed.is_some()
        {
            return None;
        }
        self.assembling = assembling;
        let limit = assembling.then_some(self.message_size_limit);
        let (kind, start, length) = match frame_at(
            self.input.data_mut(),
            self.role,
            limit,
            self.validate,
            &mut self.plain,
        )? {
            Ok(found) => found,
            Err(error) => return Some(Err(fail(&mut self.failed, error))),
        };
        if assembling && length >= SHARED && length >= self.input.fence_floor() {
            self.fence_frame(start, length);
        }
        self.ready = Ready::Frame {
            kind,
            start,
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
        // Binary gathered by message is not counted as checked.
        self.checked = self.checked.saturating_sub(length);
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
                if assembling && self.continuations()? {
                    return Ok(true);
                }
                let offset = self.held + self.gap;
                let Some((header, size)) = Header::parse(&self.input.data()[offset..]) else {
                    return Ok(false);
                };
                header.check_length()?;
                self.check(&header)?;
                if header.opcode >= CLOSE {
                    return self.control(header, offset, size);
                }
                if offset == 0 && self.whole(&header, size, assembling)? {
                    return Ok(true);
                }
                let kind = self.kind_of(&header)?;
                if assembling
                    && self.message_length.saturating_add(header.length)
                        > self.message_size_limit as u64
                {
                    return Err(too_big());
                }
                // Text `decode_message` assembles is unmasked and checked in
                // one pass once its message is whole, in the decode that
                // offers it, so that nothing checked waits for a later call.
                // Binary, which nothing checks, is unmasked as it arrives,
                // while it is in the cache.
                self.start(kind, header);
                self.consume(offset, size);
                self.frame_start = self.held;
                self.state = State::Payload;
            }
            if assembling && self.message_length > self.message_size_limit as u64 {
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
        if assembling && length > self.message_size_limit {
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
    // finished in a later one joins. Text is offered only as far as it is
    // checked.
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
                let checked = self.input.data();
                while length != 0 && checked[length] & 0xc0 == 0x80 {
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

    // Gather the whole continuation frames that follow in the input, the
    // common case of a fragmented message, without the general path's
    // bookkeeping for each: their headers read in place, each moved back over
    // the gap and unmasked, text checked in the same pass, as `arrive` does.
    // Anything else, a control frame, a
    // frame not yet whole or breaking a rule, is left to the general path,
    // which checks it. Whether the message ended, found.
    fn continuations(&mut self) -> Result<bool, ProtocolError> {
        let masked = self.role == Role::Server;
        // The first fragment of a message starts it.
        let mut started = None;
        let mut checking = self.validating();
        let limit = self.message_size_limit as u64;
        let mut held = self.held;
        let mut offset = held + self.gap;
        let mut announced = self.message_length;
        let mut fin = false;
        let mut checked = self.checked;
        let mut plain = self.plain;
        let data = self.input.data_mut();
        while !fin {
            let [first, second, ..] = data[offset..] else {
                break;
            };
            // A continuation, or a first fragment, without reserved bits,
            // masked as the role requires.
            if self.message.is_none() && started.is_none() {
                let kind = match first {
                    TEXT => MessageKind::Text,
                    BINARY => MessageKind::Binary,
                    _ => break,
                };
                started = Some(kind);
                checking = kind == MessageKind::Text && self.validate;
            } else if first & 0x7f != 0 {
                break;
            }
            if (second & 0x80 != 0) != masked {
                break;
            }
            let rest = &data[offset..];
            let (length, at) = match second & 0x7f {
                126 if rest.len() >= 4 => (u64::from(u16::from_be_bytes([rest[2], rest[3]])), 4),
                127 if rest.len() >= 10 => {
                    let mut length = [0; 8];
                    length.copy_from_slice(&rest[2..10]);
                    (u64::from_be_bytes(length), 10)
                }
                126 | 127 => break,
                length => (u64::from(length), 2),
            };
            let size = if masked { at + 4 } else { at };
            // Whole, which a length with its top bit set never is, and
            // within the limit.
            if rest.len() < size
                || length > (rest.len() - size) as u64
                || announced + length > limit
            {
                break;
            }
            // The key ends the header, which is whole.
            let key = if masked {
                rest[..size].last_chunk::<4>().copied().unwrap_or_default()
            } else {
                [0; 4]
            };
            let length = length as usize;
            let start = offset + size;
            data.copy_within(start..start + length, held);
            let piece = &mut data[held..held + length];
            if checking {
                let fuse = masked && plain == 0;
                let ascii = unmask(piece, masked.then_some(key), 0, fuse);
                if masked {
                    plain = plain_after(plain, fuse, ascii);
                }
                // ASCII after text checked to a character boundary is
                // checked; anything else is checked from there.
                if ascii && checked == held {
                    checked += length;
                } else {
                    let Some((text, _)) = utf8::split(&data[checked..held + length]) else {
                        return Err(ProtocolError::invalid_text());
                    };
                    checked += text.len();
                }
            } else if masked {
                unmask_from(piece, key);
            }
            held += length;
            offset = start + length;
            announced += length as u64;
            fin = first & 0x80 != 0;
        }
        if offset == self.held + self.gap {
            return Ok(false);
        }
        if let Some(kind) = started {
            self.message = Some(kind);
            self.kind = kind;
        }
        self.gap = offset - held;
        self.held = held;
        self.checked = if checking { checked } else { held };
        self.plain = plain;
        self.message_length = announced;
        if !fin {
            self.settle();
            return Ok(false);
        }
        if checking && checked != held {
            return Err(ProtocolError::invalid_text());
        }
        self.end_message();
        self.ready = Ready::Data {
            kind: self.kind,
            length: self.held,
            frame_end: true,
            message_end: true,
            message: true,
        };
        Ok(true)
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
                if header.length > CONTROL_PAYLOAD_SIZE_LIMIT as u64 {
                    return Err(ProtocolError::protocol(
                        "control frame payload over 125 bytes",
                    ));
                }
                Ok(())
            }
            _ => Err(ProtocolError::protocol("reserved opcode")),
        }
    }

    // The kind of a data frame's message, against the fragmentation rules.
    fn kind_of(&self, header: &Header) -> Result<MessageKind, ProtocolError> {
        match (header.opcode, self.message) {
            (CONTINUATION, Some(kind)) => Ok(kind),
            (CONTINUATION, None) => Err(ProtocolError::protocol(
                "continuation without a message in progress",
            )),
            (_, Some(_)) => Err(ProtocolError::protocol(
                "new message while another is in progress",
            )),
            (TEXT, None) => Ok(MessageKind::Text),
            (_, None) => Ok(MessageKind::Binary),
        }
    }

    // Start reading a data frame's payload, of a message of `kind`.
    fn start(&mut self, kind: MessageKind, header: Header) {
        if self.message.is_none() {
            self.message = Some(kind);
            self.message_length = 0;
        }
        self.message_length = self.message_length.saturating_add(header.length);
        self.kind = kind;
        self.fin = header.fin;
        self.length = header.length;
        self.remaining = header.length;
        self.mask = header.mask;
    }

    fn end_message(&mut self) {
        self.message = None;
        self.message_length = 0;
    }
}

// Read a message in one frame, whole at the start of `data`, where it is, the
// common case, without the general path's bookkeeping: its header read in
// place, as `Header::parse` reads it, for the frames this path takes, final,
// without reserved bits, text or binary, masked as `role` receives them,
// whole, and within `limit`, and its payload unmasked, and checked as text
// when `validate`, in one pass. Its kind, and where its payload starts and
// how long it is; `None` for anything else, which the general path decodes,
// checking each rule, and an error for text that is not UTF-8, which, once
// unmasked, cannot go to the general path, which would unmask it again.
#[inline(always)]
fn frame_at(
    data: &mut [u8],
    role: Role,
    limit: Option<usize>,
    validate: bool,
    plain: &mut u8,
) -> Option<Result<(MessageKind, usize, usize), ProtocolError>> {
    let [first, second, ..] = *data else {
        return None;
    };
    let kind = match first {
        0x81 => MessageKind::Text,
        0x82 => MessageKind::Binary,
        _ => return None,
    };
    let masked = second & 0x80 != 0;
    if masked != (role == Role::Server) {
        return None;
    }
    let (length, at) = match second & 0x7f {
        126 if data.len() >= 4 => (u64::from(u16::from_be_bytes([data[2], data[3]])), 4),
        127 if data.len() >= 10 => {
            let mut length = [0; 8];
            length.copy_from_slice(&data[2..10]);
            // A length with its top bit set is never whole.
            (u64::from_be_bytes(length), 10)
        }
        126 | 127 => return None,
        length => (u64::from(length), 2),
    };
    let size = if masked { at + 4 } else { at };
    if data.len() < size
        || length > (data.len() - size) as u64
        || limit.is_some_and(|limit| length > limit as u64)
    {
        return None;
    }
    let (header, rest) = data.split_at_mut(size);
    let payload = &mut rest[..length as usize];
    let mask = if masked {
        // At least six bytes, as `size` is.
        Some(header.last_chunk::<4>().copied().unwrap_or_default())
    } else {
        None
    };
    if kind == MessageKind::Text && validate {
        let fuse = *plain == 0;
        let ascii = unmask(payload, mask, 0, fuse);
        if mask.is_some() {
            *plain = plain_after(*plain, fuse, ascii);
        }
        if !ascii && str::from_utf8(payload).is_err() {
            return Some(Err(ProtocolError::invalid_text()));
        }
    } else {
        unmask(payload, mask, 0, false);
    }
    Some(Ok((kind, size, length as usize)))
}

// Unmask `data` with `key` when there is one, from `offset` within its
// payload, and return whether it is all ASCII, checked in the same pass, when
// `fuse` and masked; otherwise `false`, leaving the check to the caller.
#[inline(always)]
fn unmask(data: &mut [u8], key: Option<[u8; 4]>, offset: usize, fuse: bool) -> bool {
    match key {
        Some(key) if fuse => unmask_ascii(data, key, offset),
        // From the key's start, as a whole frame is, without working out
        // where in the key it starts.
        Some(key) if offset == 0 => {
            unmask_from(data, key);
            false
        }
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

// A data message of `kind` from its payload, checked text when the decoder
// validates text.
#[inline]
fn message(kind: MessageKind, validate: bool, bytes: Bytes<'_>) -> Message<'_> {
    match kind {
        MessageKind::Binary => Message::Binary(bytes),
        MessageKind::Text if validate => Message::Text(Text::checked(bytes)),
        MessageKind::Text => Message::UncheckedText(bytes),
    }
}

// A close frame's code and reason, which `parse_close` accepted when the frame
// was found, and parses again, checking its reason as UTF-8 again: none if
// the payload was changed in the input since.
pub(crate) fn close_frame(payload: &[u8]) -> Option<CloseFrame<'_>> {
    parse_close(payload).unwrap_or(None)
}

fn too_big() -> ProtocolError {
    ProtocolError::new(CloseCode::MESSAGE_TOO_BIG, "message exceeds the limit")
}

impl fmt::Debug for Decoder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Decoder")
            .field("role", &self.role)
            .field("message_size_limit", &self.message_size_limit)
            .field("validates_text", &self.validates_text())
            .field("closed", &self.is_closed())
            .field("failed", &self.failed.filter(|error| !checking(*error)))
            .finish_non_exhaustive()
    }
}
