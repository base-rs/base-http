// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{
    fmt, hash,
    ops::Deref,
    str,
    sync::{Arc, OnceLock},
};

use base_buffer::{SharedBytes, StreamBuffer};

use super::{
    CloseCode, ControlKind, MessageKind,
    encoder::{FrameHeader, opcode},
};
use crate::session::GIVEN_COPIED;

/// A data message's bytes, borrowed: read as a `&[u8]`, through [`Deref`] or
/// [`as_bytes`](Self::as_bytes). `Copy`, with no destructor, so reading
/// them costs what reading a slice does; [`Message::into_owned`] keeps them,
/// sharing them where they arrived when they are large and copying them
/// otherwise, which is why they remember where they lie.
#[derive(Clone, Copy)]
pub struct Bytes<'a> {
    bytes: &'a [u8],
    // The decoder's input they lie in, which shares them when the decoder
    // fenced them as it found them, as `StreamBuffer::share` finds; `None`
    // for bytes from anywhere else, which are copied.
    input: Option<&'a StreamBuffer>,
}

impl<'a> Bytes<'a> {
    // Bytes of the decoder's input, which keeps them.
    #[inline]
    pub(crate) fn input(bytes: &'a [u8], input: &'a StreamBuffer) -> Self {
        Self {
            bytes,
            input: Some(input),
        }
    }

    /// The bytes, for as long as they are borrowed.
    #[inline]
    pub fn as_bytes(&self) -> &'a [u8] {
        self.bytes
    }

    // The bytes of a data message of `kind` kept: shared where they lie in
    // the input when it fenced them, with the header a server sends them
    // with when the decoder wrote it before them, and copied otherwise; and
    // the length of that header, or 0.
    #[inline]
    fn keep(self, kind: Option<MessageKind>) -> Kept {
        // The input is as it was when it fenced them, or not, since they
        // borrow it: bytes shorter than its floor were not.
        // Only a data message's bytes come with the input.
        if self.bytes.len() >= SHARED
            && let Some(kind) = kind
            && let Some(kept) = keep_large(self.bytes, self.input, kind)
        {
            return kept;
        }
        (SharedBytes::copy_from_slice(self.bytes), 0, None)
    }
}

// Bytes kept: shared or copied, the length of the header a server sends them
// with before them when it lies there, and, when they are shared without it,
// a cell for the block they are sent after, which their first send fills.
type Kept = (SharedBytes, u8, Option<Arc<OnceLock<SharedBytes>>>);

// The bytes kept apart after the header when a message is sent without it
// before it: more than a body buffer copies of what it is given, so that
// header and bytes are given to it as they are, and the rest after them,
// neither copied, nor anything before them frozen into storage of its own;
// or all of them, when the rest would be short enough to be copied.
const HEAD: usize = GIVEN_COPIED + 1;

// Bytes shorter than this are never fenced, and so copied when kept without
// asking the input; the input decides for longer ones.
const SHARED: usize = 512;

// Keep the bytes of a data message of `kind` of at least `SHARED` bytes, out
// of line, so that keeping a small message neither calls this nor meets what
// it returns: shared where they lie when the input fenced them, copied with
// the header when longer than `GIVEN_COPIED`, and `None` otherwise, for the
// caller to copy them.
#[inline(never)]
fn keep_large(bytes: &[u8], input: Option<&StreamBuffer>, kind: MessageKind) -> Option<Kept> {
    if let Some(input) = input
        && bytes.len() >= input.fence_floor()
        && let Some(kept) = keep_shared(bytes, input, kind)
    {
        return Some(kept);
    }
    (bytes.len() > GIVEN_COPIED).then(|| copy_framed(bytes, kind))
}

// Copy the large bytes of a data message of `kind` that the input does not
// share, as an application's own are, once, with the header a server sends
// them with before them, so that sent to many connections they are given to
// each as one piece, as a message the input shares with its header is,
// rather than after a header each connection's buffer copies and freezes,
// an allocation for each connection.
#[inline(never)]
fn copy_framed(bytes: &[u8], kind: MessageKind) -> Kept {
    let header = FrameHeader::new(true, opcode(kind), bytes.len(), None);
    let header = header.as_ref();
    let mut framed = Vec::with_capacity(header.len() + bytes.len());
    framed.extend_from_slice(header);
    framed.extend_from_slice(bytes);
    (SharedBytes::from(framed), header.len() as u8, None)
}

// Keep large bytes of the input, as `Bytes::keep` does: the header the
// decoder writes before a large data message it fences is the one a server
// sends it with, which its kind and length decide, so it is found by
// sharing that many bytes before the message too, when the input fenced
// them, and comparing. `None` when the input did not fence them, which
// bytes at least its floor always are as the decoder fences them, for the
// caller to copy them. Shared without the header, as a message assembled
// at the input's front is, with nothing consumed before it, they are sent
// after a block `OwnedMessage::apart` keeps, built the first time it is.
#[inline(never)]
fn keep_shared(bytes: &[u8], input: &StreamBuffer, kind: MessageKind) -> Option<Kept> {
    let header = FrameHeader::new(true, opcode(kind), bytes.len(), None);
    let header = header.as_ref();
    if let Some(frame) = input.share(bytes, header.len())
        && frame[..header.len()] == *header
    {
        return Some((frame, header.len() as u8, None));
    }
    input.share(bytes, 0).map(|shared| {
        let apart = (bytes.len() > GIVEN_COPIED).then(|| Arc::new(OnceLock::new()));
        (shared, 0, apart)
    })
}

impl Deref for Bytes<'_> {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        self.bytes
    }
}

impl AsRef<[u8]> for Bytes<'_> {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.bytes
    }
}

impl<'a> From<&'a [u8]> for Bytes<'a> {
    #[inline]
    fn from(bytes: &'a [u8]) -> Self {
        Self { bytes, input: None }
    }
}

impl<'a, const N: usize> From<&'a [u8; N]> for Bytes<'a> {
    #[inline]
    fn from(bytes: &'a [u8; N]) -> Self {
        Self::from(&bytes[..])
    }
}

impl PartialEq for Bytes<'_> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl Eq for Bytes<'_> {}

impl PartialEq<[u8]> for Bytes<'_> {
    #[inline]
    fn eq(&self, other: &[u8]) -> bool {
        self.bytes == other
    }
}

impl PartialEq<&[u8]> for Bytes<'_> {
    #[inline]
    fn eq(&self, other: &&[u8]) -> bool {
        self.bytes == *other
    }
}

impl<const N: usize> PartialEq<[u8; N]> for Bytes<'_> {
    #[inline]
    fn eq(&self, other: &[u8; N]) -> bool {
        self.bytes == other
    }
}

impl<const N: usize> PartialEq<&[u8; N]> for Bytes<'_> {
    #[inline]
    fn eq(&self, other: &&[u8; N]) -> bool {
        self.bytes == *other
    }
}

impl PartialEq<Vec<u8>> for Bytes<'_> {
    #[inline]
    fn eq(&self, other: &Vec<u8>) -> bool {
        self.bytes == other
    }
}

impl hash::Hash for Bytes<'_> {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        self.bytes.hash(state);
    }
}

impl fmt::Debug for Bytes<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.bytes, formatter)
    }
}

/// A text message's text, borrowed: [`Bytes`] that are UTF-8, read as a
/// `&str`, through [`Deref`] or [`as_str`](Self::as_str), and `Copy` as they
/// are.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Text<'a>(Bytes<'a>);

impl<'a> Text<'a> {
    // Text the decoder checked, borrowed from its input.
    #[inline]
    pub(crate) fn checked(bytes: Bytes<'a>) -> Self {
        debug_assert!(str::from_utf8(&bytes).is_ok(), "text checked as it arrived");
        Self(bytes)
    }

    /// The text, for as long as it is borrowed.
    #[inline]
    pub fn as_str(&self) -> &'a str {
        text(self.0.bytes)
    }

    /// The text's bytes.
    #[inline]
    pub fn as_bytes(&self) -> &'a [u8] {
        self.0.bytes
    }

    // The text's bytes, as the input holds them.
    #[inline]
    pub(crate) fn bytes(self) -> Bytes<'a> {
        self.0
    }
}

impl Deref for Text<'_> {
    type Target = str;

    #[inline]
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for Text<'_> {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl<'a> From<&'a str> for Text<'a> {
    #[inline]
    fn from(text: &'a str) -> Self {
        Self(Bytes::from(text.as_bytes()))
    }
}

impl PartialEq<str> for Text<'_> {
    #[inline]
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for Text<'_> {
    #[inline]
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<String> for Text<'_> {
    #[inline]
    fn eq(&self, other: &String) -> bool {
        self.as_str() == other
    }
}

impl fmt::Debug for Text<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), formatter)
    }
}

impl fmt::Display for Text<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.as_str(), formatter)
    }
}

/// A whole message, or a control frame, as [`Decoder::decode_message`]
/// finds it, borrowed from the decoder's input: `Copy`, with no destructor,
/// read where it lies.
///
/// One that must outlive the borrow, the decode loop that found it, is kept
/// with [`into_owned`](Self::into_owned), anywhere it is held, inside
/// [`Decoder::decode_messages`]'s closure too: a large payload is shared
/// where it arrived, without a copy, and a small one copied, into an
/// [`OwnedMessage`], which the [`Encoder`](super::Encoder) and
/// [`session::write_message`](crate::session::write_message) send as they
/// send a borrowed one.
///
/// [`Decoder::decode_message`]: super::Decoder::decode_message
/// [`Decoder::decode_messages`]: super::Decoder::decode_messages
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Message<'a> {
    /// A text message.
    Text(Text<'a>),
    /// A binary message.
    Binary(Bytes<'a>),
    /// A text message the decoder did not check, as it reads with
    /// [`with_text_validation(false)`](super::Decoder::with_text_validation):
    /// the application checks it, and fails the connection with 1007 when
    /// it is not UTF-8, as RFC 6455's section 8.1 requires.
    UncheckedText(Bytes<'a>),
    /// A ping, which the receiver answers with a pong carrying its payload.
    Ping(&'a [u8]),
    /// A pong.
    Pong(&'a [u8]),
    /// The peer's close frame, with its code and reason unless it carried
    /// none. The decoder reads nothing after it.
    Close(Option<CloseFrame<'a>>),
}

impl<'a> Message<'a> {
    /// The message kept beyond the borrow it came with: a data message's
    /// payload shared where it arrived, without a copy, when it is large, at
    /// least 512 bytes and half of the input's storage, and copied into a
    /// block of its own otherwise, as the bytes of a message an application
    /// builds are; a control frame's copied. A data message of more than
    /// 1 KiB is copied with the header a server sends it with before it, so
    /// that [`session::write_message`](crate::session::write_message) gives
    /// it to many connections as one piece, which none of them copies.
    #[inline]
    pub fn into_owned(self) -> OwnedMessage {
        let (kind, payload, code, data) = match self {
            Self::Text(text) => (Kind::Text, text.bytes(), None, Some(MessageKind::Text)),
            Self::Binary(bytes) => (Kind::Binary, bytes, None, Some(MessageKind::Binary)),
            Self::UncheckedText(bytes) => {
                (Kind::UncheckedText, bytes, None, Some(MessageKind::Text))
            }
            Self::Ping(bytes) => (Kind::Ping, Bytes::from(bytes), None, None),
            Self::Pong(bytes) => (Kind::Pong, Bytes::from(bytes), None, None),
            Self::Close(None) => (Kind::Close, Bytes::from(&[][..]), None, None),
            Self::Close(Some(close)) => (
                Kind::Close,
                Bytes::from(close.reason.as_bytes()),
                Some(close.code),
                None,
            ),
        };
        let (payload, framed, apart) = payload.keep(data);
        OwnedMessage {
            kind,
            data,
            payload,
            framed,
            apart,
            code,
        }
    }

    /// The payload's bytes: a data message's, a ping's or a pong's, and
    /// `None` for a close frame.
    #[inline]
    pub fn payload(&self) -> Option<&'a [u8]> {
        match *self {
            Self::Text(text) => Some(text.as_bytes()),
            Self::Binary(bytes) | Self::UncheckedText(bytes) => Some(bytes.as_bytes()),
            Self::Ping(bytes) | Self::Pong(bytes) => Some(bytes),
            Self::Close(_) => None,
        }
    }

    /// Whether a data message is text or binary; `None` for a control frame.
    #[inline]
    pub fn kind(&self) -> Option<MessageKind> {
        match self {
            Self::Text(_) | Self::UncheckedText(_) => Some(MessageKind::Text),
            Self::Binary(_) => Some(MessageKind::Binary),
            _ => None,
        }
    }

    // What sending the message takes: a data message's kind and payload, or
    // a control frame's.
    #[inline]
    pub(crate) fn frame(&self) -> (Frame, &'a [u8]) {
        match *self {
            Self::Text(text) => (Frame::Data(MessageKind::Text), text.as_bytes()),
            Self::UncheckedText(bytes) => (Frame::Data(MessageKind::Text), bytes.as_bytes()),
            Self::Binary(bytes) => (Frame::Data(MessageKind::Binary), bytes.as_bytes()),
            Self::Ping(bytes) => (Frame::Control(ControlKind::Ping), bytes),
            Self::Pong(bytes) => (Frame::Control(ControlKind::Pong), bytes),
            Self::Close(_) => (Frame::Control(ControlKind::Close), &[]),
        }
    }
}

/// A received close frame's code and reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CloseFrame<'a> {
    /// Why the peer is closing.
    pub code: CloseCode,
    /// The peer's explanation, possibly empty.
    pub reason: &'a str,
}

/// A message kept beyond the decode loop that found it, with
/// [`Message::into_owned`], or made from an application's own buffer,
/// without a copy, with [`binary`](Self::binary) and [`text`](Self::text):
/// `Send`, and cloned by sharing its payload again, so that one message sent
/// to many connections is neither copied nor encoded again. It is read as
/// the borrowed message it holds, with [`as_message`](Self::as_message).
#[derive(Clone)]
pub struct OwnedMessage {
    kind: Kind,
    // The kind a data message is sent as, read without matching on `kind`.
    data: Option<MessageKind>,
    // The payload, after the header a server sends it with when `framed`
    // is that header's length, or a close frame's reason.
    payload: SharedBytes,
    framed: u8,
    // For a large data message held without the header a server sends it
    // with before it, that header and the payload's first bytes, built when
    // it is first sent: see `apart`.
    apart: Option<Arc<OnceLock<SharedBytes>>>,
    // A close frame's code, when it carried one.
    code: Option<CloseCode>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Text,
    Binary,
    UncheckedText,
    Ping,
    Pong,
    Close,
}

impl OwnedMessage {
    /// A binary message of `payload`, the application's own buffer, a
    /// `Vec<u8>`, `Box<[u8]>`, `String` or base-buffer's [`SharedBytes`],
    /// adopted without a copy when it is large, at least 512 bytes, and
    /// copied, as [`Message::into_owned`] copies a small payload, otherwise,
    /// on purpose, even when the copy costs more than the buffer would keep.
    /// A large payload adopted keeps its whole owner alive while the message
    /// or a clone lives: a range of a larger block keeps the block, and a
    /// vector its capacity, so slice or shrink a buffer before adopting it.
    /// Sent unmasked with
    /// [`session::write_message`](crate::session::write_message), one of
    /// more than 1 KiB is given after a block of the header a server sends it
    /// with and its first 1025 bytes, or in that block alone up to 2049
    /// bytes, built on its first such send and kept with the message, so
    /// that sending it to many connections costs each a count for each piece
    /// and no allocation.
    /// Control frames, whose payloads are at most 125 bytes and always
    /// copied, are made with [`Message::into_owned`].
    ///
    /// ```
    /// use base_http_websocket::wire::{Message, OwnedMessage};
    ///
    /// let message = OwnedMessage::binary(vec![7; 4096]);
    /// assert_eq!(message, Message::Binary((&[7; 4096]).into()));
    /// ```
    pub fn binary(payload: impl Into<SharedBytes>) -> Self {
        Self::adopt(Kind::Binary, MessageKind::Binary, payload.into())
    }

    /// A text message of `text`, the application's own string, adopted
    /// without a copy when it is large, and checked, since a `String` is
    /// UTF-8: as [`binary`](Self::binary) makes a binary one.
    ///
    /// ```
    /// use base_http_websocket::wire::{Message, OwnedMessage};
    ///
    /// let message = OwnedMessage::text("é".repeat(2048));
    /// assert_eq!(message.as_message(), Message::Text("é".repeat(2048).as_str().into()));
    /// ```
    pub fn text(text: String) -> Self {
        Self::adopt(Kind::Text, MessageKind::Text, text.into())
    }

    // Keep `payload` as a data message of `kind`: adopted when at least
    // `SHARED` bytes, with a cell for the block it is sent after when more
    // than `GIVEN_COPIED`, whatever its owner keeps alive, as `binary`
    // says, and copied when shorter, so that a payload of less than 512
    // bytes, a piece of a larger buffer or not, keeps nothing else alive.
    fn adopt(kind: Kind, data: MessageKind, payload: SharedBytes) -> Self {
        let length = payload.len();
        let payload = if length < SHARED {
            SharedBytes::copy_from_slice(&payload)
        } else {
            payload
        };
        Self {
            kind,
            data: Some(data),
            payload,
            framed: 0,
            apart: (length > GIVEN_COPIED).then(|| Arc::new(OnceLock::new())),
            code: None,
        }
    }

    /// The message, borrowed, read as any message is.
    #[inline]
    pub fn as_message(&self) -> Message<'_> {
        let bytes = &self.payload[usize::from(self.framed)..];
        match self.kind {
            Kind::Text => Message::Text(Text(Bytes::from(bytes))),
            Kind::Binary => Message::Binary(Bytes::from(bytes)),
            Kind::UncheckedText => Message::UncheckedText(Bytes::from(bytes)),
            Kind::Ping => Message::Ping(bytes),
            Kind::Pong => Message::Pong(bytes),
            Kind::Close => Message::Close(self.code.map(|code| CloseFrame {
                code,
                reason: text(bytes),
            })),
        }
    }

    /// The payload's bytes, as [`Message::payload`] gives them.
    #[inline]
    pub fn payload(&self) -> Option<&[u8]> {
        self.as_message().payload()
    }

    /// Whether a data message is text or binary, as [`Message::kind`] says.
    #[inline]
    pub fn kind(&self) -> Option<MessageKind> {
        self.as_message().kind()
    }

    /// The payload, or a close frame's reason, as base-buffer's
    /// [`SharedBytes`], without a copy.
    pub fn into_payload(self) -> SharedBytes {
        match self.framed {
            0 => self.payload,
            framed => self.payload.range(usize::from(framed)..self.payload.len()),
        }
    }

    // The payload as it is held, and the length of the header a server
    // sends it with before it there, or 0.
    #[inline]
    pub(crate) fn shared(&self) -> (&SharedBytes, usize) {
        (&self.payload, usize::from(self.framed))
    }

    // For a data message of more than `GIVEN_COPIED` bytes, shared where it
    // arrived without the header a server sends it with before it: that
    // header and the payload's first `HEAD` bytes, or all of them when the
    // rest would be no more than `GIVEN_COPIED`, copied once, the first time
    // it is sent so, and kept with the message, so that sending it to many
    // connections gives each this block and the rest of the payload, neither
    // copied for each connection, and shared by its clones. Built on first
    // use, so keeping such a message costs only an empty cell for it, and a
    // client, which masks, never fills it. `None` for anything else. `kind`
    // is the message's own.
    pub(crate) fn apart(&self, kind: MessageKind) -> Option<&SharedBytes> {
        let payload = &self.payload;
        Some(self.apart.as_ref()?.get_or_init(|| {
            let header = FrameHeader::new(true, opcode(kind), payload.len(), None);
            let end = if payload.len() - HEAD <= GIVEN_COPIED {
                payload.len()
            } else {
                HEAD
            };
            SharedBytes::copy_from_slice(&[header.as_ref(), &payload[..end]].concat())
        }))
    }
}

impl PartialEq for OwnedMessage {
    fn eq(&self, other: &Self) -> bool {
        self.as_message() == other.as_message()
    }
}

impl Eq for OwnedMessage {}

impl PartialEq<Message<'_>> for OwnedMessage {
    fn eq(&self, other: &Message<'_>) -> bool {
        self.as_message() == *other
    }
}

impl fmt::Debug for OwnedMessage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.as_message(), formatter)
    }
}

// What a frame carries: a data message of a kind, or a control frame.
#[derive(Clone, Copy)]
pub(crate) enum Frame {
    Data(MessageKind),
    Control(ControlKind),
}

/// A message the [`Encoder`](super::Encoder) and
/// [`session::write_message`](crate::session::write_message) send: a
/// borrowed [`Message`] or an [`OwnedMessage`]. Sealed.
pub trait Sendable: sealed::Sealed {
    // Each takes a token only the crate makes, so that no one else calls
    // them, even through a `Sendable` bound, which reaches them.
    #[doc(hidden)]
    fn message(&self, token: Token) -> Message<'_>;

    #[doc(hidden)]
    fn owned(&self, token: Token) -> Option<&OwnedMessage>;

    // A data message's kind and payload, read from what holds them without
    // building a message, so that sending a small one costs what encoding
    // and copying it directly does; `None` for a control frame.
    #[doc(hidden)]
    fn data(&self, token: Token) -> Option<(MessageKind, &[u8])>;
}

// What only the crate makes, to call `Sendable`'s methods.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct Token(pub(crate) ());

mod sealed {
    pub trait Sealed {}
    impl Sealed for super::Message<'_> {}
    impl Sealed for super::OwnedMessage {}
}

impl Sendable for Message<'_> {
    #[inline]
    fn message(&self, _: Token) -> Message<'_> {
        *self
    }

    #[inline]
    fn owned(&self, _: Token) -> Option<&OwnedMessage> {
        None
    }

    #[inline]
    fn data(&self, _: Token) -> Option<(MessageKind, &[u8])> {
        match self.frame() {
            (Frame::Data(kind), payload) => Some((kind, payload)),
            (Frame::Control(_), _) => None,
        }
    }
}

impl Sendable for OwnedMessage {
    #[inline]
    fn message(&self, _: Token) -> Message<'_> {
        self.as_message()
    }

    #[inline]
    fn owned(&self, _: Token) -> Option<&OwnedMessage> {
        Some(self)
    }

    #[inline]
    fn data(&self, _: Token) -> Option<(MessageKind, &[u8])> {
        let kind = self.data?;
        Some((kind, &self.payload[usize::from(self.framed)..]))
    }
}

// Text that is UTF-8, checked by the decoder as it arrived or by `str` when
// it was given, as the `&str` it is: the crate's one unsafe operation. Text
// is checked once, so this does not check it again; debug builds, which the
// tests and the fuzz targets run, check it again here.
#[allow(unsafe_code)]
#[inline]
pub(crate) fn text(bytes: &[u8]) -> &str {
    debug_assert!(str::from_utf8(bytes).is_ok(), "text checked as it arrived");
    // SAFETY: the bytes are UTF-8, and nothing changes them while they are
    // borrowed:
    //
    // - A `Text` is built only from a `&str`, or bytes the decoder checked,
    //   through `Text::checked`, and an `OwnedMessage` of text, or a close
    //   frame's reason, only from a `Text` or a `&str`, keeping its bytes as
    //   they were: a copy, or a share of them where they lie in the
    //   decoder's input, which the input never writes again while they are
    //   shared, having fenced them; or, by `OwnedMessage::text`, from a
    //   `String`, copied or adopted as a vector no holder writes while it is
    //   shared, and which only `into_payload`, consuming the message, can
    //   hand out to be written alone.
    // - What a decode found, or `decode_messages` offers, is a whole frame
    //   found valid by `str::from_utf8` or all ASCII as it was unmasked, in
    //   the same call, or at most `checked` held bytes, the prefix
    //   `utf8::split` or the ASCII pass accepted, ending on a character
    //   boundary, or a prefix of it cut at a boundary by `earlier`.
    // - The input, a `StreamBuffer` the decoder owns, is reached outside the
    //   decoder only through `Input`, which `input()` returns and which only
    //   adds data after the data, through the session layer's reads, which
    //   lend a body only the input's spare room, as a `StreamBuffer` over a
    //   `StreamBufferLoan`, whose storage is that room alone, and append
    //   what the read left there, in place or copied, and through
    //   `StreamBuffer::share`, which only reads. Making room moves the data
    //   whole, preserving its bytes. A read leaked commits nothing. A
    //   borrowed `&str` borrows the decoder.
    // - Inside, unmasking and moving fragments back touch only bytes after
    //   the checked ones, releasing a gap moves the held bytes whole, and
    //   the header a server sends a large message with is written only
    //   before the message, never over it.
    unsafe { str::from_utf8_unchecked(bytes) }
}
