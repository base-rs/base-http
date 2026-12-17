// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{fmt, mem, str};

use base_buffer::{SharedBytes, StreamBuffer};

use super::{
    CONTROL_PAYLOAD_SIZE_LIMIT, ControlKind, DEFAULT_MESSAGE_SIZE_LIMIT, MessageKind,
    ProtocolError, Role,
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

// Checked text of a frame at most this long is copied into the decoder's own
// vector rather than frozen where it lies: copying up to about this much
// costs less than sharing the storage, which takes a counted handle and two
// atomic operations, as measured, and keeps the storage free to be reused at
// once.
const SMALL_TEXT: usize = 2048;

// Checked text kept at least this long, and at least half the input's
// storage, is shared where it arrived when taken; shorter text is copied, so
// that it does not keep the storage alive. As `StreamBuffer::take_front`.
const SHARED_TEXT: usize = 512;

// Text found in the decoder's copy at least this long is kept by taking the
// copy itself, rather than copying it once more; shorter text is copied, so
// that the copy keeps its storage for the next message.
const TAKEN_COPY: usize = 16 * 1024;

// What a decode found, which the next call to decode releases.
#[derive(Clone, Copy)]
enum Ready {
    Nothing,
    // Checked text out of the input, frozen or copied: a piece, or a whole
    // message, in `found` or `found_copy`.
    Text {
        frame_end: bool,
        message_end: bool,
        message: bool,
    },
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
    message_size_limit: usize,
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
    // boundary, and how many, with the checked text, belong to frames before
    // the one being read. Checked text leaves the input for `text` as soon
    // as it is checked, so for checked text only an incomplete character is
    // held, and none of it is checked.
    held: usize,
    checked: usize,
    frame_start: usize,
    // The checked text of the message in progress, out of the input: frozen
    // where it arrived, pieces joined as they lie one after another, or,
    // when `copying`, in `copy`, after any text found there. A message
    // that needs more input moves to the copy, so that the input's storage
    // is free to be reused, and so does one whose pieces do not lie
    // together.
    text: SharedBytes,
    copy: Vec<u8>,
    copying: bool,
    // Checked text found: frozen out of the input, or, when `found_copy` says
    // how long it is, the front of the copy.
    found: SharedBytes,
    found_copy: Option<usize>,
    // The length of the last text message assembled, which the first frame
    // of the next one makes room for, its own length not yet known.
    assembled: usize,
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
    // Whether the last body the session layer read into the input gave its
    // data rather than reading it into the input's storage, so that the next
    // read copies only what it adds.
    pub(crate) gives: bool,
    // Whether the input was handed out since the last decode, so that the
    // next one checks that what it counted is still there.
    exposed: bool,
}

impl Decoder {
    /// A decoder for the frames `role` receives, reading 16 KiB at a time,
    /// checking text and assembling messages of up to
    /// [`DEFAULT_MESSAGE_SIZE_LIMIT`] bytes.
    pub fn new(role: Role) -> Self {
        Self {
            role,
            message_size_limit: DEFAULT_MESSAGE_SIZE_LIMIT,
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
            text: SharedBytes::default(),
            copy: Vec::new(),
            copying: false,
            found: SharedBytes::default(),
            found_copy: None,
            assembled: 0,
            gap: 0,
            ready: Ready::Nothing,
            assembling: true,
            starved: true,
            plain: 0,
            gives: false,
            exposed: false,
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
    pub fn message_size_limit(&self) -> usize {
        self.message_size_limit
    }

    /// The room a read into the input is offered.
    pub fn read_size(&self) -> usize {
        self.input.read_size()
    }

    /// Whether the decoder checks text as UTF-8.
    pub fn validates_text(&self) -> bool {
        self.validate
    }

    /// The input, the one way the decoder is fed: read what was received into
    /// it with [`spare_up_to`](StreamBuffer::spare_up_to) and
    /// [`filled`](StreamBuffer::filled), `read_from` with any reader, or a
    /// loan; copy borrowed bytes into it with
    /// [`extend`](StreamBuffer::extend); or give it an owned vector with
    /// [`adopt`](StreamBuffer::adopt), which takes the vector as the input
    /// without a copy when nothing is unread. Its spare room is the read
    /// size, or, while a message in one frame larger than that arrives for
    /// [`decode_message`](Self::decode_message), room for more of the frame,
    /// at most 256 KiB at a time.
    ///
    /// Only add to it. The decoder takes checked text out of the input as
    /// soon as it checks it, so changing or consuming what the input holds,
    /// as [`data_mut`](StreamBuffer::data_mut), [`advance`](StreamBuffer::advance)
    /// or [`clear`](StreamBuffer::clear) would, never changes text it offers
    /// as `&str`: it changes what the decoder reads next, or, when the decoder
    /// finds input it counted missing, fails it with a protocol error.
    pub fn input(&mut self) -> &mut StreamBuffer {
        self.buffer()
    }

    // Whether the input keeps little beyond the message bytes it holds: the
    // held bytes, the consumed bytes after them, which `settle` keeps no
    // longer than the held bytes or the read size, and an incomplete header
    // or control frame. The oracle checks it whenever more input is needed.
    #[cfg(any(test, fuzzing))]
    pub(crate) fn retains_little(&self) -> bool {
        let bound = self.held
            + self.held.max(self.input.read_size())
            + super::frame::HEADER_SIZE_LIMIT
            + CONTROL_PAYLOAD_SIZE_LIMIT;
        self.failed.is_some() || self.state == State::Closed || self.input.len() <= bound
    }

    // The input itself, as it is, for the session layer to take back the
    // storage it lent.
    pub(crate) fn storage(&mut self) -> &mut StreamBuffer {
        &mut self.input
    }

    // The input itself, with room reserved for a large frame in progress.
    pub(crate) fn buffer(&mut self) -> &mut StreamBuffer {
        self.starved = false;
        self.exposed = true;
        self.protect();
        let room = if self.assembling && self.state == State::Payload {
            let arrived = self.input.len().saturating_sub(self.held + self.gap);
            let rest = usize::try_from(self.remaining)
                .unwrap_or(usize::MAX)
                .saturating_sub(arrived);
            if self.validating() {
                // Room for as much again as has arrived of the message, so
                // that storage grows with what arrives, and the next such
                // frame finds room for all of it when its header arrives;
                // while frozen text keeps the storage from being reused in
                // place, only the room already there, unless a read needs
                // more.
                let received = self.text_bytes().len() + self.held;
                let room = rest.min(STEP.max(received.saturating_mul(2)));
                if self.text.is_empty() || self.input.room() < self.input.read_size() {
                    self.unpin(room);
                    room
                } else {
                    room.min(self.input.room())
                }
            } else {
                rest.min(STEP)
            }
        } else {
            0
        };
        self.input.reserve(room);
        &mut self.input
    }

    // Copy the frozen text of the message in progress to the decoder's own
    // vector when the input has less room than a read, or `room` reserved,
    // needs after its data: the frozen text keeps the storage from being
    // reused in place, so the data would move to new storage, and the next
    // piece could not join it. Copied, the text frees the storage.
    #[inline]
    fn unpin(&mut self, room: usize) {
        if !self.text.is_empty() && self.input.room() < room.max(self.input.read_size()) {
            self.spill();
        }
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
            Ready::Text {
                frame_end,
                message_end,
                ..
            } => Event::Data(Data {
                payload: Payload::Text(checked(self.found_text())),
                frame_end,
                message_end,
            }),
            Ready::Frame {
                kind,
                start,
                length,
                ..
            } => Event::Data(Data {
                payload: self.payload(kind, start, length)?,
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
                payload: self.payload(kind, 0, length)?,
                frame_end,
                message_end,
            }),
            Ready::Control {
                kind,
                start,
                length,
                ..
            } => {
                let payload = self.input.data().get(start..start + length)?;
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
            Ready::Text { message: true, .. } => {
                // Out of the input, whatever became of it.
                return Some(Message::Text(checked(self.found_text())));
            }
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
        Some(match self.payload(kind, start, length)? {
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
        if self.exposed && self.consumed_outside() {
            return None;
        }
        match mem::replace(&mut self.ready, Ready::Nothing) {
            Ready::Nothing => None,
            Ready::Text { .. } => Some(match self.found_copy.take() {
                // All of the copy, when large enough that copying it would
                // cost more than allocating the next, is taken as it is.
                Some(length) if length >= TAKEN_COPY && length == self.copy.len() => {
                    SharedBytes::from(mem::take(&mut self.copy))
                }
                Some(length) => {
                    let text = SharedBytes::copy_from_slice(&self.copy[..length]);
                    self.copy.drain(..length);
                    text
                }
                None => {
                    let text = mem::take(&mut self.found);
                    if text.len() >= SHARED_TEXT
                        && text.len().saturating_mul(2) >= self.input.capacity()
                    {
                        text
                    } else {
                        SharedBytes::copy_from_slice(&text)
                    }
                }
            }),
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

    // The input's `length` bytes at `start` as a payload of `kind`; None when
    // the input no longer holds them, consumed by whoever was given it. Text
    // here was checked in the decode that found it, and nothing outside the
    // decoder has reached the input since, or it would have been taken out.
    #[inline]
    fn payload(&self, kind: MessageKind, start: usize, length: usize) -> Option<Payload<'_>> {
        let bytes = self.input.data().get(start..start + length)?;
        Some(match kind {
            MessageKind::Binary => Payload::Binary(bytes),
            MessageKind::Text if self.validate => Payload::Text(checked(bytes)),
            MessageKind::Text => Payload::UncheckedText(bytes),
        })
    }

    // Whether input the decoder counted is missing, consumed by whoever was
    // given the input: what was found, the held bytes and the gap after
    // them. The next decode fails, and what was found is not offered, nor is
    // what was found in the input any longer.
    #[inline]
    fn consumed_outside(&self) -> bool {
        let found = match self.ready {
            Ready::Frame { start, length, .. } => start + length,
            Ready::Control { offset, size, .. } => offset + size,
            _ => 0,
        };
        self.input.len() < (self.held + self.gap).max(found)
    }

    #[inline]
    fn decode(&mut self, assembling: bool) -> Result<bool, ProtocolError> {
        // Only while the input was handed out could anything be consumed.
        if self.exposed {
            self.exposed = false;
            if self.consumed_outside() {
                return Err(self.consumed());
            }
        }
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

    // The checked text found.
    #[inline]
    fn found_text(&self) -> &[u8] {
        match self.found_copy {
            Some(length) => &self.copy[..length],
            None => &self.found,
        }
    }

    // Release the checked text found.
    #[inline]
    fn release_text(&mut self) {
        match self.found_copy.take() {
            Some(length) if length == self.copy.len() => self.copy.clear(),
            Some(length) => {
                self.copy.drain(..length);
            }
            None => self.found = SharedBytes::default(),
        }
    }

    // The checked text of the message in progress taken out of the input,
    // which in the copy follows any text found there.
    fn text_bytes(&self) -> &[u8] {
        if self.copying {
            &self.copy[self.found_copy.unwrap_or(0)..]
        } else {
            &self.text
        }
    }

    // Whether checked text of the message in progress is out of the input.
    #[inline]
    fn text_out(&self) -> bool {
        self.copying || !self.text.is_empty()
    }

    // Take text that outside code could reach out of the input, just before
    // the input is handed out: what was found and is still to be read, and
    // the checked text of a message in progress. Text decoded and read within
    // one call, the common case, never needs it.
    #[inline]
    fn protect(&mut self) {
        if !self.validate {
            return;
        }
        match self.ready {
            Ready::Frame {
                kind: MessageKind::Text,
                start,
                length,
                message,
            } => {
                self.input.advance(start);
                self.take_found(length);
                self.ready = Ready::Text {
                    frame_end: true,
                    message_end: true,
                    message,
                };
            }
            Ready::Data {
                kind: MessageKind::Text,
                length,
                frame_end,
                message_end,
                message,
            } => {
                self.take_found(length);
                self.held -= length;
                self.checked -= length;
                self.frame_start = self.frame_start.saturating_sub(length);
                self.settle();
                self.ready = Ready::Text {
                    frame_end,
                    message_end,
                    message,
                };
            }
            _ => {}
        }
        if self.checked != 0 && self.message.is_some() && self.validating() {
            let taken = self.checked;
            self.freeze();
            // A control frame found between the message's fragments lies
            // after the text taken from the front.
            if let Ready::Control { offset, start, .. } = &mut self.ready {
                *offset -= taken;
                *start -= taken;
            }
        }
    }

    // Take the `length` bytes of text found at the front of the input out of
    // it: copied when small, frozen otherwise.
    #[cold]
    fn take_found(&mut self, length: usize) {
        if length <= SMALL_TEXT {
            // Nothing else is in the copy while text is found in the input.
            self.copy.extend_from_slice(&self.input.data()[..length]);
            self.input.advance(length);
            self.found_copy = Some(length);
        } else {
            self.found = self.input.share_front(length);
        }
    }

    // Move the frozen text of the message in progress to the copy, so that
    // the input's storage is free to be reused.
    #[cold]
    fn spill(&mut self) {
        debug_assert!(!self.copying && self.copy.len() == self.found_copy.unwrap_or(0));
        self.copy.extend_from_slice(&self.text);
        self.text = SharedBytes::default();
        self.copying = true;
    }

    // Fail for input consumed outside the decoder.
    #[cold]
    fn consumed(&mut self) -> ProtocolError {
        self.ready = Ready::Nothing;
        self.release_text();
        fail(
            &mut self.failed,
            ProtocolError::protocol("input consumed outside the decoder"),
        )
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
            Ready::Text { .. } => {
                self.ready = Ready::Nothing;
                self.release_text();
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
        let data = self.input.data_mut();
        // The header read where it is, as `Header::parse` reads it, for the
        // frames this path takes: final, without reserved bits, text or
        // binary, masked as the role requires, and whole.
        let [first, second, ..] = *data else {
            return None;
        };
        let kind = match first {
            0x81 => MessageKind::Text,
            0x82 => MessageKind::Binary,
            _ => return None,
        };
        let masked = second & 0x80 != 0;
        if masked != (self.role == Role::Server) {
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
            || (assembling && length > self.message_size_limit as u64)
        {
            return None;
        }
        let mask = masked.then(|| [data[at], data[at + 1], data[at + 2], data[at + 3]]);
        let length = length as usize;
        let payload = &mut data[size..size + length];
        if kind == MessageKind::Text && self.validate {
            let fuse = self.plain == 0;
            let ascii = unmask(payload, mask, 0, fuse);
            if mask.is_some() {
                self.plain = plain_after(self.plain, fuse, ascii);
            }
            // Unmasked, the frame cannot go to the general path, which would
            // unmask it again: invalid text fails here, as it would there.
            if !ascii && str::from_utf8(payload).is_err() {
                return Some(Err(fail(&mut self.failed, ProtocolError::invalid_text())));
            }
        } else {
            unmask(payload, mask, 0, false);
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
            Ready::Frame { .. } | Ready::Text { .. } => unreachable!("released by `quickly`"),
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
        // Text frozen out of the input is held too: its next fragment is
        // moved back over the gap to lie after it, and join it.
        if self.held != 0 || !(self.copying || self.text.is_empty()) {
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
                self.start(header, assembling)?;
                self.consume(offset, size);
                self.frame_start = self.text_bytes().len() + self.held;
                self.state = State::Payload;
                // A small frame's text is copied, and needs no room kept.
                if assembling && self.validating() && self.length > SMALL_TEXT as u64 {
                    self.make_room_for_frame();
                }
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
                if text && self.text_out() {
                    // Text that left the input in an earlier call: the rest
                    // joins it.
                    if self.checked != 0 {
                        self.freeze();
                    }
                    self.assembled = self.text_bytes().len();
                    self.find_text(true, true, true);
                } else {
                    if text {
                        self.assembled = self.held;
                    }
                    self.ready = Ready::Data {
                        kind: self.kind,
                        length: self.held,
                        frame_end: true,
                        message_end: true,
                        message: true,
                    };
                }
                return Ok(true);
            }
            let out = text && self.text_out();
            if out && self.checked != 0 {
                self.freeze();
            }
            let ready = if out {
                self.text_bytes().len()
            } else if text {
                self.checked
            } else {
                self.held
            };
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
            if out {
                self.find_text(frame_end, message_end, false);
            } else {
                self.ready = Ready::Data {
                    kind: self.kind,
                    length: ready,
                    frame_end,
                    message_end,
                    message: false,
                };
            }
            return Ok(true);
        }
    }

    // Find all the checked text taken so far.
    fn find_text(&mut self, frame_end: bool, message_end: bool, message: bool) {
        if self.copying {
            self.copying = false;
            self.found_copy = Some(self.copy.len());
        } else {
            self.found = mem::take(&mut self.text);
        }
        self.frame_start = 0;
        self.ready = Ready::Text {
            frame_end,
            message_end,
            message,
        };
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

    // Make room in the input for the rest of a text frame being assembled, and
    // a read after it when fragments follow, before any of it is frozen, so that the frozen pieces
    // lie one after another and join, without a copy: room for all of it when
    // that commits no more than the step, than twice the storage the
    // connection already has, or than the last message took, all of which
    // data that arrived made it need, and for the step otherwise, as reads
    // would reserve.
    // Later fragments of a message whose text is frozen make no room here,
    // which would move the storage the text keeps; reads decide in `buffer`.
    fn make_room_for_frame(&mut self) {
        if !self.text.is_empty() {
            return;
        }
        let arrived = self.input.len() - self.held - self.gap;
        let mut rest = usize::try_from(self.remaining)
            .unwrap_or(usize::MAX)
            .saturating_sub(arrived);
        if !self.fin {
            // The first of fragments whose total is not known yet: room for as
            // much as the last message took.
            rest = rest.max(self.assembled.saturating_sub(arrived));
        }
        let room = if rest
            <= STEP
                .max(self.input.capacity().saturating_mul(2))
                .max(self.assembled)
        {
            // Fragments to come take reads after this one; a frame alone
            // needs only its rest, and room kept beyond it would only move
            // the data further.
            if self.fin {
                rest
            } else {
                rest.saturating_add(self.input.read_size())
            }
        } else {
            STEP
        };
        if self.input.room() < room {
            self.input.reserve(room);
        }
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
        let out = text && self.text_out();
        if out && self.checked != 0 {
            self.freeze();
        }
        let mut length = if self.state == State::Header {
            self.text_bytes().len() + self.held
        } else {
            self.frame_start
        };
        if text {
            let checked = if out {
                self.text_bytes()
            } else {
                &self.input.data()[..self.checked]
            };
            if length >= checked.len() {
                length = checked.len();
            } else {
                while length != 0 && checked[length] & 0xc0 == 0x80 {
                    length -= 1;
                }
            }
        }
        if length == 0 {
            return false;
        }
        if out {
            // The text is out of the input, the copy holding nothing found:
            // its front is found where it is.
            if self.copying {
                self.found_copy = Some(length);
            } else {
                self.found = self.text.split_to(length);
            }
            self.frame_start = self.frame_start.saturating_sub(length);
            self.ready = Ready::Text {
                frame_end: true,
                message_end: false,
                message: false,
            };
        } else {
            self.ready = Ready::Data {
                kind: self.kind,
                length,
                frame_end: true,
                message_end: false,
                message: false,
            };
        }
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

    // Take the checked text, at the front of the input, out of it, where
    // nothing done with the input can change it: shared where it lies, and
    // joined to the text before it when it follows it in the same storage,
    // or copied when the frame is small or once the text is a copy.
    #[cold]
    fn freeze(&mut self) {
        let length = self.checked;
        if !self.copying && self.text.is_empty() && self.length <= SMALL_TEXT as u64 {
            // A small frame's text is copied, as `take_found` copies it.
            self.copying = true;
        }
        if self.copying {
            self.copy.extend_from_slice(&self.input.data()[..length]);
            self.input.advance(length);
        } else {
            let piece = self.input.share_front(length);
            if let Err(piece) = self.text.try_join(piece) {
                self.spill();
                self.copy.extend_from_slice(&piece);
            }
        }
        self.held -= length;
        self.checked = 0;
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
        if assembling && self.message_length > self.message_size_limit as u64 {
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
    // SAFETY: the precondition is the decoder's own check, on bytes nothing
    // else has changed since. The decoder calls this for two kinds of text:
    //
    // - Text in its input that it checked in the decode that found it: a
    //   whole frame found valid by `str::from_utf8` or all ASCII as it was
    //   unmasked, or at most `checked` held bytes, the prefix `utf8::split`
    //   or the ASCII pass accepted, ending on a character boundary, or a
    //   prefix of it cut at a boundary by `earlier`. Outside code reaches the
    //   input only through `buffer`, behind `input()` and the session layer's
    //   reads, which first takes all such text out of it with `protect`, so
    //   none of it is in the input whenever outside code could change it. A
    //   `&str` of it borrows the decoder, so the input cannot be handed out
    //   while it lives. Inside, unmasking and moving fragments back touch only
    //   bytes after the held ones, and releasing a gap moves the held bytes
    //   whole.
    // - Text out of the input, `found`, `found_copy` and the text in progress:
    //   frozen shared bytes, which the input's `StreamBuffer` never writes
    //   again while anything holds them, joined only over bytes both pieces
    //   left frozen, or the decoder's own vector `copy`, never handed out
    //   mutably, which holds only checked text, added whole by `freeze`,
    //   `spill` and `take_found` and removed from its front.
    unsafe { str::from_utf8_unchecked(bytes) }
}

// A close frame's code and reason, which `parse_close` accepted when the frame
// was found, and parses again, checking its reason as UTF-8 again: none if
// the payload was changed in the input since.
fn close_frame(payload: &[u8]) -> Option<CloseFrame<'_>> {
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
            .field("validates_text", &self.validate)
            .field("closed", &self.is_closed())
            .field("failed", &self.failed)
            .finish_non_exhaustive()
    }
}
