// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The WebSocket protocol without I/O.
//!
//! This module frames bytes without knowing where they come from, as
//! `protocol-websocket` does for `async-websocket` in Ruby: it performs no I/O
//! and uses no scheduler, so a session over Base HTTP bodies, a blocking
//! thread or any other I/O model can drive it.
//!
//! - A [`Decoder`] reads from an input of its own, a base-buffer
//!   [`StreamBuffer`](base_buffer::StreamBuffer), handed out as an [`Input`],
//!   that a session reads what it receives into, and finds pieces of messages
//!   as [`Event`]s, or whole [`Message`]s, assembled in place when they span
//!   frames, borrowed from the input, or kept with [`Message::into_owned`] as
//!   an [`OwnedMessage`], shared where they arrived when large, as
//!   base-buffer's [`SharedBuffer`], and copied when small. It unmasks payload
//!   in place, checks text as UTF-8 as it arrives, unless told not to, and
//!   enforces RFC 6455's rules and a message limit, failing with the close code
//!   each violation calls for.
//! - An [`Encoder`] writes frame headers, as [`FrameHeader`] values that are
//!   body data without allocating, for any [`Message`] or
//!   [`OwnedMessage`].
//!   [`apply_mask`] masks a client's payload in place, and [`mask_into`]
//!   copies a borrowed one once while masking it.
//!
//! Neither allocates per frame: the decoder's only allocation is its input's
//! storage, which grows while a large message arrives and returns to its read
//! size once emptied.

mod close;
mod decoder;
pub(crate) mod encoder;
mod error;
mod frame;
mod handshake;
mod input;
mod mask;
pub(crate) mod message;
mod utf8;

pub use close::{CloseCode, ClosePayload};
pub(crate) use decoder::close_frame;
pub use decoder::{Data, Decoder, Event, Payload};
pub use encoder::{Encoder, FrameHeader};
pub use error::ProtocolError;
#[cfg(feature = "client")]
pub(crate) use handshake::is_token;
pub use handshake::{Accept, InvalidToken, Key, Tokens, VERSION, tokens};
pub use input::Input;
pub use mask::{apply_mask, mask_into};
pub use message::{Bytes, CloseFrame, Message, OwnedMessage, Sendable, Text};

/// The bytes of a message kept beyond the next read, from base-buffer.
pub use base_buffer::{OwnedBuffer, SharedBuffer};

/// Which end of a connection this is. It decides masking: a client masks every
/// frame it sends and a server none, and each rejects frames masked the other
/// way.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Role {
    /// The end that opened the connection.
    Client,
    /// The end that accepted it.
    Server,
}

/// Whether a message is text or binary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MessageKind {
    /// UTF-8 text.
    Text,
    /// Arbitrary bytes.
    Binary,
}

/// The kind of a control frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ControlKind {
    /// Starts or answers the closing handshake.
    Close,
    /// Asks the peer for a pong.
    Ping,
    /// Answers a ping, or serves as a heartbeat.
    Pong,
}

/// The default size limit on a message the [`Decoder`] assembles: 16 MiB.
pub const DEFAULT_MESSAGE_SIZE_LIMIT: usize = 16 * 1024 * 1024;

// The room each read is offered by default: 16 KiB and 16 bytes, so that the
// frame of a 16 KiB message, with a header of at most 14 bytes, can arrive in
// one read rather than two, the second for its last bytes. Its header is 8
// bytes from a client and 4 from a server; the bytes more are room the next
// frame's start can use. The 14 are rounded up to a multiple of the 8 bytes
// in which storage is allocated, so that storage doubled once is within twice
// the read size, which the input keeps rather than giving back once emptied.
pub(crate) const DEFAULT_READ_SIZE: usize = 16 * 1024 + 16;
const _: () = assert!(DEFAULT_READ_SIZE - 16 * 1024 >= frame::HEADER_SIZE_LIMIT);

/// The size limit on a control frame's payload, in bytes.
pub const CONTROL_PAYLOAD_SIZE_LIMIT: usize = 125;
