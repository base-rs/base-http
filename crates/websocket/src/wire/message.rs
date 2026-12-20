// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{fmt, hash, ops::Deref, str};

use base_buffer::{SharedBytes, StreamBuffer};

use super::{CloseCode, MessageKind};

/// A message's bytes: borrowed, from the decoder's input or anywhere, or
/// owned. Reading them is the same either way, as a `&[u8]`, through
/// [`Deref`]; [`into_owned`](Self::into_owned) keeps them beyond the borrow,
/// sharing them where they arrived when they are large, and copying them
/// otherwise, and an owned one is cloned by sharing them again.
#[derive(Clone)]
pub struct Bytes<'a>(Repr<'a>);

#[derive(Clone)]
#[repr(u8)]
enum Repr<'a> {
    // Borrowed from anywhere: kept by a copy.
    Slice(&'a [u8]),
    // Borrowed from the decoder's input, which keeps them: shared without a
    // copy when the decoder fenced them as it found them, as
    // `StreamBuffer::share` finds, and copied otherwise. The length of the
    // header a server sends them with, when the decoder wrote one before
    // them, or 0.
    Input(&'a [u8], &'a StreamBuffer, u8),
    // Owned: shared where they arrived, as they were given, or a copy of
    // their own, in one allocation, after a header of that length, which a
    // server sends with them as one piece, or none.
    Shared(SharedBytes, u8),
}

// Bytes shorter than this are never fenced, and so copied when kept without
// asking the input; the input decides for longer ones.
const SHARED: usize = 512;

impl<'a> Bytes<'a> {
    // Bytes of the decoder's input, which keeps them.
    #[inline]
    pub(crate) fn input(bytes: &'a [u8], input: &'a StreamBuffer, framed: u8) -> Self {
        Self(Repr::Input(bytes, input, framed))
    }

    /// The bytes.
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        match &self.0 {
            Repr::Slice(bytes) | Repr::Input(bytes, ..) => bytes,
            Repr::Shared(shared, framed) => &shared[usize::from(*framed)..],
        }
    }

    /// The bytes kept beyond the borrow they came with: borrowed bytes of the
    /// decoder's input shared where they lie, without a copy, when they are
    /// large, at least 512 bytes and half of the input's storage, and copied
    /// into storage of their own otherwise; owned bytes as they are.
    #[inline(always)]
    pub fn into_owned(self) -> Bytes<'static> {
        Bytes(match self.0 {
            Repr::Input(bytes, input, framed) if bytes.len() >= SHARED => {
                // With the header before them, when the decoder wrote one.
                let frame = match framed {
                    0 => bytes,
                    _ => {
                        let data = input.data();
                        let at = bytes.as_ptr() as usize - data.as_ptr() as usize;
                        &data[at - usize::from(framed)..at + bytes.len()]
                    }
                };
                match input.share(frame) {
                    Some(shared) => Repr::Shared(shared, framed),
                    None => Repr::Shared(SharedBytes::copy_from_slice(bytes), 0),
                }
            }
            Repr::Slice(bytes) | Repr::Input(bytes, ..) => {
                Repr::Shared(SharedBytes::copy_from_slice(bytes), 0)
            }
            Repr::Shared(shared, framed) => Repr::Shared(shared, framed),
        })
    }

    /// The bytes kept, as [`into_owned`](Self::into_owned) keeps them, as
    /// base-buffer's [`SharedBytes`].
    #[inline(always)]
    pub fn into_shared(self) -> SharedBytes {
        match self.0 {
            Repr::Input(bytes, input, _) if bytes.len() >= SHARED => input
                .share(bytes)
                .unwrap_or_else(|| SharedBytes::copy_from_slice(bytes)),
            Repr::Slice(bytes) | Repr::Input(bytes, ..) => SharedBytes::copy_from_slice(bytes),
            Repr::Shared(shared, 0) => shared,
            Repr::Shared(shared, framed) => shared.range(usize::from(framed)..shared.len()),
        }
    }

    // The bytes as `SharedBytes` without a copy, when they are owned, so
    // that a writer gives them as they are, and the length of the header a
    // server sends them with before them in it, or 0; `None` when they are
    // borrowed.
    #[inline]
    pub(crate) fn shared(&self) -> Option<(SharedBytes, usize)> {
        match &self.0 {
            Repr::Shared(shared, framed) => Some((shared.clone(), usize::from(*framed))),
            _ => None,
        }
    }
}

impl Deref for Bytes<'_> {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl AsRef<[u8]> for Bytes<'_> {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl<'a> From<&'a [u8]> for Bytes<'a> {
    #[inline]
    fn from(bytes: &'a [u8]) -> Self {
        Self(Repr::Slice(bytes))
    }
}

impl<'a, const N: usize> From<&'a [u8; N]> for Bytes<'a> {
    #[inline]
    fn from(bytes: &'a [u8; N]) -> Self {
        Self(Repr::Slice(bytes))
    }
}

impl From<SharedBytes> for Bytes<'static> {
    #[inline]
    fn from(bytes: SharedBytes) -> Self {
        Self(Repr::Shared(bytes, 0))
    }
}

impl From<Vec<u8>> for Bytes<'static> {
    #[inline]
    fn from(bytes: Vec<u8>) -> Self {
        Self::from(SharedBytes::from(bytes))
    }
}

impl PartialEq for Bytes<'_> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for Bytes<'_> {}

impl PartialEq<[u8]> for Bytes<'_> {
    #[inline]
    fn eq(&self, other: &[u8]) -> bool {
        self.as_bytes() == other
    }
}

impl PartialEq<&[u8]> for Bytes<'_> {
    #[inline]
    fn eq(&self, other: &&[u8]) -> bool {
        self.as_bytes() == *other
    }
}

impl<const N: usize> PartialEq<[u8; N]> for Bytes<'_> {
    #[inline]
    fn eq(&self, other: &[u8; N]) -> bool {
        self.as_bytes() == other
    }
}

impl<const N: usize> PartialEq<&[u8; N]> for Bytes<'_> {
    #[inline]
    fn eq(&self, other: &&[u8; N]) -> bool {
        self.as_bytes() == *other
    }
}

impl PartialEq<Vec<u8>> for Bytes<'_> {
    #[inline]
    fn eq(&self, other: &Vec<u8>) -> bool {
        self.as_bytes() == other
    }
}

impl hash::Hash for Bytes<'_> {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        self.as_bytes().hash(state);
    }
}

impl fmt::Debug for Bytes<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_bytes(), formatter)
    }
}

/// A message's text: [`Bytes`] that are UTF-8, read as a `&str` through
/// [`Deref`], borrowed or owned as they are. Text the decoder checked stays
/// checked when kept with [`into_owned`](Self::into_owned).
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Text<'a>(Bytes<'a>);

impl<'a> Text<'a> {
    // Text the decoder checked, borrowed from its input.
    #[inline]
    pub(crate) fn checked(bytes: Bytes<'a>) -> Self {
        debug_assert!(str::from_utf8(&bytes).is_ok(), "text checked as it arrived");
        Self(bytes)
    }

    /// The text.
    #[inline]
    pub fn as_str(&self) -> &str {
        text(self.0.as_bytes())
    }

    /// The text's bytes.
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    // The text's bytes, borrowed or owned as they are.
    #[inline]
    pub(crate) fn bytes(&self) -> &Bytes<'a> {
        &self.0
    }

    /// The text kept beyond the borrow it came with, as
    /// [`Bytes::into_owned`] keeps bytes.
    #[inline(always)]
    pub fn into_owned(self) -> Text<'static> {
        Text(self.0.into_owned())
    }

    /// The text's bytes, as [`Bytes`].
    #[inline]
    pub fn into_bytes(self) -> Bytes<'a> {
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

impl From<String> for Text<'static> {
    #[inline]
    fn from(text: String) -> Self {
        Self(Bytes::from(text.into_bytes()))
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
/// finds it, borrowed from the decoder's input, or owned, which an
/// [`Encoder`](super::Encoder) sends either way.
///
/// Reading a message borrows its bytes where they are. One that must
/// outlive the borrow, the decode loop that found it, is kept with
/// [`into_owned`](Self::into_owned), anywhere it is held, inside
/// [`Decoder::decode_messages`]'s closure too: a large payload is shared
/// where it arrived, without a copy, and a small one copied. An owned
/// message is `Send`, and cloned by sharing its bytes again, so that one
/// message sent to many connections is neither copied nor encoded again.
///
/// [`Decoder::decode_message`]: super::Decoder::decode_message
/// [`Decoder::decode_messages`]: super::Decoder::decode_messages
#[derive(Clone, Debug, PartialEq, Eq)]
#[repr(u8)]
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
    Ping(Bytes<'a>),
    /// A pong.
    Pong(Bytes<'a>),
    /// The peer's close frame, with its code and reason unless it carried
    /// none. The decoder reads nothing after it.
    Close(Option<CloseFrame<'a>>),
}

impl Message<'_> {
    /// The message kept beyond the borrow it came with: its payload kept as
    /// [`Bytes::into_owned`] keeps bytes, shared where it arrived when it is
    /// large and copied otherwise.
    #[inline(always)]
    pub fn into_owned(self) -> Message<'static> {
        match self {
            Self::Text(text) => Message::Text(text.into_owned()),
            Self::Binary(bytes) => Message::Binary(bytes.into_owned()),
            Self::UncheckedText(bytes) => Message::UncheckedText(bytes.into_owned()),
            Self::Ping(bytes) => Message::Ping(bytes.into_owned()),
            Self::Pong(bytes) => Message::Pong(bytes.into_owned()),
            Self::Close(close) => Message::Close(close.map(CloseFrame::into_owned)),
        }
    }

    /// The payload's bytes: a data message's, a ping's or a pong's, and
    /// `None` for a close frame.
    #[inline]
    pub fn payload(&self) -> Option<&[u8]> {
        match self {
            Self::Text(text) => Some(text.as_bytes()),
            Self::Binary(bytes)
            | Self::UncheckedText(bytes)
            | Self::Ping(bytes)
            | Self::Pong(bytes) => Some(bytes),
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
}

/// A received close frame's code and reason.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CloseFrame<'a> {
    /// Why the peer is closing.
    pub code: CloseCode,
    /// The peer's explanation, possibly empty.
    pub reason: Text<'a>,
}

impl CloseFrame<'_> {
    /// The frame kept beyond the borrow it came with, its reason copied.
    pub fn into_owned(self) -> CloseFrame<'static> {
        CloseFrame {
            code: self.code,
            reason: self.reason.into_owned(),
        }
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
    // - A `Text` is built only from a `&str`, a `String`, or bytes the
    //   decoder checked, through `Text::checked`, and keeps them as they
    //   were: borrowed, a `SharedBytes` holding a copy, or one sharing them
    //   where they lie in the decoder's input, which the input never writes
    //   again while they are shared, having fenced them.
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
    //   the checked ones, and releasing a gap moves the held bytes whole.
    unsafe { str::from_utf8_unchecked(bytes) }
}
