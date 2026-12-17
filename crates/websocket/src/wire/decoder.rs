// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{fmt, mem, str};

use super::{
    CONTROL_PAYLOAD_SIZE_LIMIT, DEFAULT_MESSAGE_SIZE_LIMIT, MessageKind, ProtocolError, Role,
    close::{CloseCode, CloseFrame, parse_close},
    error::fail,
    frame::{BINARY, CLOSE, CONTINUATION, HEADER_SIZE_LIMIT, Header, PING, PONG, TEXT},
    mask::apply_mask,
    utf8,
};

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

/// A piece of a message's data: what a received chunk held of one frame, or,
/// when called after [`Decoder::next_message`] left a message unfinished, what
/// it had assembled. A piece can be empty, as for an empty frame or one
/// that ends within a character, so that the ends of frames and messages are
/// reported.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Data<'a> {
    /// The piece's bytes, or its text. A character split between chunks or
    /// frames is its own piece once complete, so text pieces are whole
    /// characters.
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
}

impl<'a> Payload<'a> {
    /// The payload's bytes.
    pub fn as_bytes(&self) -> &'a [u8] {
        match self {
            Self::Text(text) => text.as_bytes(),
            Self::Binary(bytes) => bytes,
        }
    }

    /// Whether the payload is text or binary.
    pub fn kind(&self) -> MessageKind {
        match self {
            Self::Text(_) => MessageKind::Text,
            Self::Binary(_) => MessageKind::Binary,
        }
    }
}

/// A whole message, or a control frame, as [`Decoder::next_message`] reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Message<'a> {
    /// A text message.
    Text(&'a str),
    /// A binary message.
    Binary(&'a [u8]),
    /// A ping, which the receiver answers with a pong carrying its payload.
    Ping(&'a [u8]),
    /// A pong.
    Pong(&'a [u8]),
    /// The peer's close frame, with its code and reason unless it carried
    /// none. The decoder reads nothing after it.
    Close(Option<CloseFrame<'a>>),
}

impl<'a> Message<'a> {
    // The message an event is, when it is a whole message.
    fn whole(event: Event<'a>) -> Self {
        match event {
            Event::Data(Data {
                payload: Payload::Text(text),
                ..
            }) => Self::Text(text),
            Event::Data(Data {
                payload: Payload::Binary(bytes),
                ..
            }) => Self::Binary(bytes),
            Event::Ping(payload) => Self::Ping(payload),
            Event::Pong(payload) => Self::Pong(payload),
            Event::Close(close) => Self::Close(close),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Header,
    Payload,
    Closed,
}

#[derive(Clone, Copy)]
enum Kind {
    Text,
    Binary,
    Close,
    Ping,
    Pong,
}

// The frame layer: headers, unmasking, validation and pieces.
struct Frames {
    role: Role,
    // The limit on a data message's length, checked as each header announces
    // its frame; unlimited while pieces are read.
    limit: u64,
    chunk: Vec<u8>,
    position: usize,
    // The end of the chunk's unmasked bytes, from `position` onwards.
    unmasked: usize,
    state: State,
    failed: Option<ProtocolError>,
    // A header split between chunks.
    header: [u8; HEADER_SIZE_LIMIT],
    header_length: usize,
    // The frame being read.
    kind: Kind,
    fin: bool,
    starts_message: bool,
    length: u64,
    remaining: u64,
    mask: Option<[u8; 4]>,
    phase: usize,
    // The data message in progress, and the length its headers announced.
    message: Option<MessageKind>,
    message_length: u64,
    // A character split between pieces of text.
    character: [u8; 4],
    character_length: usize,
    // A control frame's payload split between chunks.
    control: [u8; CONTROL_PAYLOAD_SIZE_LIMIT],
    control_length: usize,
}

impl Frames {
    fn new(role: Role) -> Self {
        Self {
            role,
            limit: u64::MAX,
            chunk: Vec::new(),
            position: 0,
            unmasked: 0,
            state: State::Header,
            failed: None,
            header: [0; HEADER_SIZE_LIMIT],
            header_length: 0,
            kind: Kind::Binary,
            fin: false,
            starts_message: false,
            length: 0,
            remaining: 0,
            mask: None,
            phase: 0,
            message: None,
            message_length: 0,
            character: [0; 4],
            character_length: 0,
            control: [0; CONTROL_PAYLOAD_SIZE_LIMIT],
            control_length: 0,
        }
    }

    #[inline]
    fn next_event(&mut self) -> Result<Option<Event<'_>>, ProtocolError> {
        if !self.advance()? {
            return Ok(None);
        }
        self.payload()
    }

    // Start the next frame, if its header is here: whether a frame's payload
    // is being read.
    #[inline(always)]
    fn advance(&mut self) -> Result<bool, ProtocolError> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        match self.state {
            State::Closed => Ok(false),
            State::Header => self.header().map_err(|error| fail(&mut self.failed, error)),
            State::Payload => Ok(true),
        }
    }

    // Whether the frame being read lies whole within the chunk, untouched, and
    // is a control frame or a message of its own, so that it can be returned
    // borrowed from the chunk.
    // A data frame's header may have been read by `next_event`, without the
    // limit, so it is checked again here.
    #[inline]
    fn whole_frame_ready(&self) -> bool {
        self.remaining == self.length
            && self.remaining <= (self.chunk.len() - self.position) as u64
            && match self.kind {
                Kind::Text | Kind::Binary => {
                    self.fin && self.starts_message && self.length <= self.limit
                }
                _ => true,
            }
    }

    // Read a header, or as much of it as the chunk holds, and start its frame.
    #[inline(always)]
    fn header(&mut self) -> Result<bool, ProtocolError> {
        let rest = &self.chunk[self.position..];
        let (header, used) = if self.header_length == 0 {
            match Header::parse(rest)? {
                Some(found) => found,
                None => {
                    self.header[..rest.len()].copy_from_slice(rest);
                    self.header_length = rest.len();
                    self.position = self.chunk.len();
                    return Ok(false);
                }
            }
        } else {
            let had = self.header_length;
            let taken = rest.len().min(HEADER_SIZE_LIMIT - had);
            self.header[had..had + taken].copy_from_slice(&rest[..taken]);
            self.header_length += taken;
            match Header::parse(&self.header[..self.header_length])? {
                Some((header, size)) => {
                    self.header_length = 0;
                    (header, size - had)
                }
                None => {
                    self.position += taken;
                    return Ok(false);
                }
            }
        };
        self.position += used;
        self.start(header)?;
        Ok(true)
    }

    // Check a frame's header against the rules and start reading its payload.
    #[inline(always)]
    fn start(&mut self, header: Header) -> Result<(), ProtocolError> {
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
        let kind = match header.opcode {
            CONTINUATION => match self.message {
                Some(MessageKind::Text) => Kind::Text,
                Some(MessageKind::Binary) => Kind::Binary,
                None => {
                    return Err(ProtocolError::protocol(
                        "continuation without a message in progress",
                    ));
                }
            },
            TEXT | BINARY => {
                if self.message.is_some() {
                    return Err(ProtocolError::protocol(
                        "new message while another is in progress",
                    ));
                }
                self.message_length = 0;
                if header.opcode == TEXT {
                    self.message = Some(MessageKind::Text);
                    Kind::Text
                } else {
                    self.message = Some(MessageKind::Binary);
                    Kind::Binary
                }
            }
            CLOSE => Kind::Close,
            PING => Kind::Ping,
            PONG => Kind::Pong,
            _ => return Err(ProtocolError::protocol("reserved opcode")),
        };
        if header.opcode >= CLOSE {
            if !header.fin {
                return Err(ProtocolError::protocol("fragmented control frame"));
            }
            if header.length > CONTROL_PAYLOAD_SIZE_LIMIT as u64 {
                return Err(ProtocolError::protocol(
                    "control frame payload over 125 bytes",
                ));
            }
        } else {
            self.message_length = self.message_length.saturating_add(header.length);
            if self.message_length > self.limit {
                return Err(too_big());
            }
        }
        self.kind = kind;
        self.fin = header.fin;
        self.starts_message = matches!(header.opcode, TEXT | BINARY);
        self.length = header.length;
        self.remaining = header.length;
        self.mask = header.mask;
        self.phase = 0;
        self.unmasked = self.position;
        self.state = State::Payload;
        Ok(())
    }

    // Read what the chunk holds of the frame's payload.
    #[inline(always)]
    fn payload(&mut self) -> Result<Option<Event<'_>>, ProtocolError> {
        let start = self.position;
        let end = start + self.remaining.min((self.chunk.len() - start) as u64) as usize;
        if let Some(key) = self.mask
            && self.unmasked < end
        {
            apply_mask(&mut self.chunk[self.unmasked..end], key, self.phase);
            self.phase = (self.phase + end - self.unmasked) % 4;
            self.unmasked = end;
        }
        match self.kind {
            Kind::Binary => {
                if start == end && self.remaining != 0 {
                    return Ok(None);
                }
                self.position = end;
                self.remaining -= (end - start) as u64;
                let (frame_end, message_end) = self.end_piece();
                Ok(Some(Event::Data(Data {
                    payload: Payload::Binary(&self.chunk[start..end]),
                    frame_end,
                    message_end,
                })))
            }
            Kind::Text if self.character_length != 0 => self.character(start, end),
            Kind::Text => self.text(start, end),
            _ => self.control(start, end),
        }
    }

    // After a piece: whether it ended its frame and its message.
    #[inline]
    fn end_piece(&mut self) -> (bool, bool) {
        let frame_end = self.remaining == 0;
        let message_end = frame_end && self.fin;
        if frame_end {
            self.state = State::Header;
        }
        if message_end {
            self.message = None;
            self.message_length = 0;
        }
        (frame_end, message_end)
    }

    // Continue a character that the previous piece of text ended within.
    fn character(&mut self, start: usize, end: usize) -> Result<Option<Event<'_>>, ProtocolError> {
        let had = self.character_length;
        let width = utf8::width(self.character[0]);
        let taken = (width - had).min(end - start);
        self.character[had..had + taken].copy_from_slice(&self.chunk[start..start + taken]);
        self.character_length += taken;
        self.position = start + taken;
        self.remaining -= taken as u64;
        if self.character_length == width {
            self.character_length = 0;
            let (frame_end, message_end) = self.end_piece();
            let Ok(text) = str::from_utf8(&self.character[..width]) else {
                return Err(fail(&mut self.failed, ProtocolError::invalid_text()));
            };
            return Ok(Some(Event::Data(Data {
                payload: Payload::Text(text),
                frame_end,
                message_end,
            })));
        }
        if !utf8::is_prefix(&self.character[..self.character_length]) {
            return Err(fail(&mut self.failed, ProtocolError::invalid_text()));
        }
        if self.remaining != 0 {
            return Ok(None);
        }
        // The frame ended within the character, which the next frame continues
        // unless this one ends the message.
        if self.fin {
            return Err(fail(&mut self.failed, ProtocolError::invalid_text()));
        }
        let (frame_end, message_end) = self.end_piece();
        Ok(Some(Event::Data(Data {
            payload: Payload::Text(""),
            frame_end,
            message_end,
        })))
    }

    // Check a piece of text, keeping a character it ends within for the next.
    fn text(&mut self, start: usize, end: usize) -> Result<Option<Event<'_>>, ProtocolError> {
        if start == end && self.remaining != 0 {
            return Ok(None);
        }
        let bytes = &self.chunk[start..end];
        let Some((text, tail)) = utf8::split(bytes) else {
            return Err(fail(&mut self.failed, ProtocolError::invalid_text()));
        };
        self.character[..tail].copy_from_slice(&bytes[bytes.len() - tail..]);
        self.character_length = tail;
        self.position = end;
        self.remaining -= (end - start) as u64;
        // Inline `end_piece`, since `text` borrows the chunk.
        let frame_end = self.remaining == 0;
        if text.is_empty() && !frame_end {
            // The chunk ended within a character.
            return Ok(None);
        }
        let message_end = frame_end && self.fin;
        if message_end && tail != 0 {
            return Err(fail(&mut self.failed, ProtocolError::invalid_text()));
        }
        if frame_end {
            self.state = State::Header;
        }
        if message_end {
            self.message = None;
            self.message_length = 0;
        }
        Ok(Some(Event::Data(Data {
            payload: Payload::Text(text),
            frame_end,
            message_end,
        })))
    }

    // Read a control frame's payload, borrowed from the chunk when it is all
    // there and copied together when it spans chunks.
    fn control(&mut self, start: usize, end: usize) -> Result<Option<Event<'_>>, ProtocolError> {
        let length = end - start;
        self.position = end;
        if self.control_length == 0 && self.remaining == length as u64 {
            self.remaining = 0;
            self.state = State::Header;
            return control(
                self.kind,
                &self.chunk[start..end],
                &mut self.failed,
                &mut self.state,
            );
        }
        let had = self.control_length;
        self.control[had..had + length].copy_from_slice(&self.chunk[start..end]);
        self.control_length += length;
        self.remaining -= length as u64;
        if self.remaining != 0 {
            return Ok(None);
        }
        self.state = State::Header;
        let length = mem::take(&mut self.control_length);
        control(
            self.kind,
            &self.control[..length],
            &mut self.failed,
            &mut self.state,
        )
    }
}

// The event for a whole control frame's payload.
fn control<'a>(
    kind: Kind,
    payload: &'a [u8],
    failed: &mut Option<ProtocolError>,
    state: &mut State,
) -> Result<Option<Event<'a>>, ProtocolError> {
    Ok(Some(match kind {
        Kind::Ping => Event::Ping(payload),
        Kind::Pong => Event::Pong(payload),
        _ => {
            let close = parse_close(payload).map_err(|error| fail(failed, error))?;
            *state = State::Closed;
            Event::Close(close)
        }
    }))
}

fn too_big() -> ProtocolError {
    ProtocolError::new(CloseCode::MESSAGE_TOO_BIG, "message exceeds the limit")
}

// What `next_message` found, without borrowing the decoder.
enum Found {
    Pending,
    Whole,
    Assembled(MessageKind),
    Ping,
    Pong,
    Close(Option<CloseCode>),
    TooBig,
}

/// Decodes the frames one end of a connection receives.
///
/// It is a push parser: give it each received chunk with [`push`](Self::push),
/// then read what it holds, until it returns `None`, with
/// [`next_event`](Self::next_event), piece by piece, or
/// [`next_message`](Self::next_message), message by message. The decoder
/// keeps its position between calls, so a session can stop reading at any
/// point, as when a read is cancelled, and continue later without losing
/// anything.
///
/// Payload is unmasked in place within the chunk, and pieces are borrowed from
/// it, so a frame larger than any chunk streams through without being held
/// whole. A violation of the protocol fails the decoder with a
/// [`ProtocolError`], which every later call returns.
pub struct Decoder {
    frames: Frames,
    limit: usize,
    // The assembly buffer, as bytes or, while it holds text, as a string; one
    // allocation moves between the two.
    bytes: Vec<u8>,
    text: String,
    assembling: Option<MessageKind>,
    // Whether the last piece assembled ended its frame.
    assembled_frame_end: bool,
    // Whether the buffer was handed out, to be cleared by the next call.
    delivered: bool,
    // A control frame met while assembling.
    control: [u8; CONTROL_PAYLOAD_SIZE_LIMIT],
    control_length: usize,
}

impl Decoder {
    /// A decoder for the frames `role` receives, assembling messages of up to
    /// [`DEFAULT_MESSAGE_SIZE_LIMIT`] bytes.
    pub fn new(role: Role) -> Self {
        Self {
            frames: Frames::new(role),
            limit: DEFAULT_MESSAGE_SIZE_LIMIT,
            bytes: Vec::new(),
            text: String::new(),
            assembling: None,
            assembled_frame_end: false,
            delivered: false,
            control: [0; CONTROL_PAYLOAD_SIZE_LIMIT],
            control_length: 0,
        }
    }

    /// Limit the messages [`next_message`](Self::next_message) assembles to
    /// `limit` bytes. Pieces read with [`next_event`](Self::next_event) are not
    /// limited.
    pub fn with_message_size_limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    /// The end whose received frames this decodes.
    pub fn role(&self) -> Role {
        self.frames.role
    }

    /// The size limit on assembled messages, in bytes.
    pub fn message_size_limit(&self) -> usize {
        self.limit
    }

    /// Give the decoder the next received chunk. After a close frame or a
    /// failure, received data is ignored.
    ///
    /// # Panics
    ///
    /// When the previous chunk has not been read, as when the last call to
    /// read did not return `None`.
    pub fn push(&mut self, chunk: Vec<u8>) {
        if self.frames.failed.is_some() || self.frames.state == State::Closed {
            return;
        }
        assert!(self.needs_input(), "the decoder still holds input to read");
        self.frames.chunk = chunk;
        self.frames.position = 0;
        self.frames.unmasked = 0;
    }

    /// Whether the decoder has read all it was given. After the close frame or
    /// a failure, input left unread stays so, and this stays `false`.
    pub fn needs_input(&self) -> bool {
        self.frames.position == self.frames.chunk.len()
    }

    /// Whether the decoder has read the peer's close frame.
    pub fn is_closed(&self) -> bool {
        self.frames.state == State::Closed
    }

    /// The next piece of a message or control frame, or `None` until another
    /// chunk is pushed, and after the close frame.
    ///
    /// Called while [`next_message`](Self::next_message) was assembling a
    /// message, it returns what was assembled as one piece first, then the rest
    /// of the message piece by piece.
    ///
    /// As with every read, call it until it returns `None` before pushing the
    /// next chunk: the handed-over piece leaves the chunk unread.
    pub fn next_event(&mut self) -> Result<Option<Event<'_>>, ProtocolError> {
        // Only after `next_message` is there a buffer to reclaim or hand out.
        if (self.delivered || self.assembling.is_some()) && self.hand_over() {
            // `hand_over` is true only while a message is unfinished, so
            // `None` cannot occur.
            let payload = match self.assembling.take() {
                Some(MessageKind::Text) => Payload::Text(&self.text),
                _ => Payload::Binary(&self.bytes),
            };
            return Ok(Some(Event::Data(Data {
                payload,
                frame_end: self.assembled_frame_end,
                message_end: false,
            })));
        }
        self.frames.limit = u64::MAX;
        self.frames.next_event()
    }

    // Reclaim the buffer, and whether it holds an unfinished message to hand
    // out as a piece. Out of line, so that reading pieces stays small.
    #[cold]
    #[inline(never)]
    fn hand_over(&mut self) -> bool {
        self.reclaim();
        let unfinished = self.assembling.is_some() && self.frames.failed.is_none();
        self.delivered = unfinished;
        unfinished
    }

    // Clear the buffer once what it held was handed out, moving a string's
    // allocation back to the bytes.
    fn reclaim(&mut self) {
        if mem::take(&mut self.delivered) {
            if self.text.capacity() != 0 {
                self.bytes = mem::take(&mut self.text).into_bytes();
            }
            self.bytes.clear();
        }
    }

    /// The next whole message or control frame, or `None` until another
    /// chunk is pushed, and after the close frame. Control frames between a
    /// message's fragments are returned as they arrive, and the message
    /// continues with the next call.
    ///
    /// A message that arrived as one frame within one chunk is borrowed from
    /// the chunk. Any other is assembled in a buffer the decoder reuses, which
    /// keeps its capacity between messages, up to the message size limit. A
    /// message over the limit fails with 1009 as soon as a frame header
    /// announces a length that would exceed it. Called after pieces of a message were read
    /// with [`next_event`](Self::next_event), it returns the rest of it.
    pub fn next_message(&mut self) -> Result<Option<Message<'_>>, ProtocolError> {
        self.frames.limit = self.limit as u64;
        // Most messages are single frames within one chunk, returned borrowed
        // without the loop that assembles the others.
        if !self.delivered && self.assembling.is_none() {
            if !self.frames.advance()? {
                return Ok(None);
            }
            if self.frames.whole_frame_ready() {
                return Ok(self.frames.payload()?.map(Message::whole));
            }
        }
        self.reclaim();
        let found = loop {
            // Start the next frame, to see whether it is whole within the chunk.
            if self.assembling.is_none() {
                if !self.frames.advance()? {
                    break Found::Pending;
                }
                if self.frames.whole_frame_ready() {
                    break Found::Whole;
                }
            }
            let Some(event) = self.frames.next_event()? else {
                break Found::Pending;
            };
            match event {
                Event::Data(data) => {
                    let kind = data.payload.kind();
                    let piece = data.payload.as_bytes();
                    if self.bytes.len() + self.text.len() + piece.len() > self.limit {
                        break Found::TooBig;
                    }
                    if self.assembling.is_none() && kind == MessageKind::Text {
                        // The buffer is empty, so it is text as it is.
                        self.text = String::from_utf8(mem::take(&mut self.bytes))
                            .expect("the buffer is empty between messages");
                    }
                    match data.payload {
                        Payload::Text(text) => {
                            let length = self.text.len();
                            let additional =
                                growth(self.text.capacity(), length, text.len(), self.limit);
                            self.text.reserve_exact(additional);
                            self.text.push_str(text);
                        }
                        Payload::Binary(bytes) => {
                            let length = self.bytes.len();
                            let additional =
                                growth(self.bytes.capacity(), length, bytes.len(), self.limit);
                            self.bytes.reserve_exact(additional);
                            self.bytes.extend_from_slice(bytes);
                        }
                    }
                    self.assembled_frame_end = data.frame_end;
                    if data.message_end {
                        self.assembling = None;
                        break Found::Assembled(kind);
                    }
                    self.assembling = Some(kind);
                }
                // The event borrows the frames, so these are kept by field.
                Event::Ping(payload) => {
                    self.control_length = keep(&mut self.control, payload);
                    break Found::Ping;
                }
                Event::Pong(payload) => {
                    self.control_length = keep(&mut self.control, payload);
                    break Found::Pong;
                }
                Event::Close(None) => break Found::Close(None),
                Event::Close(Some(close)) => {
                    self.control_length = keep(&mut self.control, close.reason.as_bytes());
                    break Found::Close(Some(close.code));
                }
            }
        };
        // A message the close interrupted is never delivered.
        if matches!(found, Found::Close(_)) && self.assembling.take().is_some() {
            self.delivered = true;
        }
        let control = || &self.control[..self.control_length];
        Ok(match found {
            Found::Pending => None,
            // The frame was started above, so its payload is read directly.
            Found::Whole => self.frames.payload()?.map(Message::whole),
            Found::Assembled(kind) => {
                self.delivered = true;
                Some(match kind {
                    MessageKind::Text => Message::Text(&self.text),
                    MessageKind::Binary => Message::Binary(&self.bytes),
                })
            }
            Found::Ping => Some(Message::Ping(control())),
            Found::Pong => Some(Message::Pong(control())),
            Found::Close(code) => Some(Message::Close(code.map(|code| CloseFrame {
                code,
                reason: str::from_utf8(control()).unwrap_or_default(),
            }))),
            Found::TooBig => return Err(fail(&mut self.frames.failed, too_big())),
        })
    }
}

// Keep a control frame's payload met while assembling, returning its length.
fn keep(control: &mut [u8; CONTROL_PAYLOAD_SIZE_LIMIT], payload: &[u8]) -> usize {
    control[..payload.len()].copy_from_slice(payload);
    payload.len()
}

// How much to reserve beyond `length` to append `additional` bytes: nothing
// while there is room, else double the capacity, but not beyond the limit.
fn growth(capacity: usize, length: usize, additional: usize, limit: usize) -> usize {
    let needed = length + additional;
    if needed <= capacity {
        return 0;
    }
    (capacity * 2).min(limit).max(needed) - length
}

impl fmt::Debug for Decoder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Decoder")
            .field("role", &self.frames.role)
            .field("message_size_limit", &self.limit)
            .field("closed", &self.is_closed())
            .field("failed", &self.frames.failed)
            .finish_non_exhaustive()
    }
}
