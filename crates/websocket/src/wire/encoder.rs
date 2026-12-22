// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::fmt;

use super::{
    CONTROL_PAYLOAD_SIZE_LIMIT, ControlKind, Message, MessageKind, Role, Sendable,
    frame::{BINARY, CLOSE, CONTINUATION, HEADER_SIZE_LIMIT, PING, PONG, TEXT},
    message::Frame,
};

/// A frame's header, held inline: at most 14 bytes, so that sending one
/// allocates nothing. It is body data, so a writer takes it as a chunk before
/// the frame's payload.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    bytes: [u8; HEADER_SIZE_LIMIT],
    length: u8,
}

impl FrameHeader {
    // Encode a header, with the payload's length in its shortest form.
    pub(crate) fn new(fin: bool, opcode: u8, length: usize, mask: Option<[u8; 4]>) -> Self {
        let mut bytes = [0; HEADER_SIZE_LIMIT];
        bytes[0] = (u8::from(fin) << 7) | opcode;
        let masked = if mask.is_some() { 0x80 } else { 0 };
        let mut size = 2;
        if length < 126 {
            bytes[1] = masked | length as u8;
        } else if let Ok(length) = u16::try_from(length) {
            bytes[1] = masked | 126;
            bytes[2..4].copy_from_slice(&length.to_be_bytes());
            size = 4;
        } else {
            bytes[1] = masked | 127;
            bytes[2..10].copy_from_slice(&(length as u64).to_be_bytes());
            size = 10;
        }
        if let Some(key) = mask {
            bytes[size..size + 4].copy_from_slice(&key);
            size += 4;
        }
        Self {
            bytes,
            length: size as u8,
        }
    }
}

// A data frame's opcode for a message of `kind`, when it begins the message.
pub(crate) fn opcode(kind: MessageKind) -> u8 {
    match kind {
        MessageKind::Text => TEXT,
        MessageKind::Binary => BINARY,
    }
}

impl AsRef<[u8]> for FrameHeader {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[..usize::from(self.length)]
    }
}

impl fmt::Debug for FrameHeader {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("FrameHeader")
            .field(&self.as_ref())
            .finish()
    }
}

/// Writes frame headers for one direction of a connection.
///
/// It remembers a message sent in fragments, so that each later fragment is a
/// continuation of it, and it checks the rules a sender must keep: control
/// frames are short and whole, a message is finished before another begins,
/// and frames are masked by a client and only by a client. The payload follows
/// each header; a client masks it with [`apply_mask`](super::apply_mask) and
/// the key it gave the header, a new one for each frame.
#[derive(Clone, Debug)]
pub struct Encoder {
    role: Role,
    message: Option<MessageKind>,
}

impl Encoder {
    /// An encoder for the frames `role` sends.
    pub fn new(role: Role) -> Self {
        Self {
            role,
            message: None,
        }
    }

    /// The end whose frames this encodes.
    pub fn role(&self) -> Role {
        self.role
    }

    /// Whether a message sent in fragments is unfinished.
    pub fn is_in_message(&self) -> bool {
        self.message.is_some()
    }

    /// The header of a data frame of `length` bytes of a `kind` message, the
    /// message's last when `last`. A message begun with a fragment that was not
    /// its last continues with each later call, until one is its last; control
    /// frames may be sent between them.
    ///
    /// # Panics
    ///
    /// When a message of the other kind is unfinished, or when `mask` is given
    /// by a server or missing for a client.
    pub fn data(
        &mut self,
        kind: MessageKind,
        last: bool,
        length: usize,
        mask: Option<[u8; 4]>,
    ) -> FrameHeader {
        self.check_mask(mask);
        let opcode = match self.message {
            Some(message) => {
                assert_eq!(message, kind, "a message of the other kind is unfinished");
                CONTINUATION
            }
            None => match kind {
                MessageKind::Text => TEXT,
                MessageKind::Binary => BINARY,
            },
        };
        self.message = if last { None } else { Some(kind) };
        FrameHeader::new(last, opcode, length, mask)
    }

    /// The header of `message`, a borrowed [`Message`] or an
    /// [`OwnedMessage`](super::OwnedMessage), sent as one frame: a data
    /// message whole, or a control frame, whose payload follows it, a close
    /// frame's as [`ClosePayload::new`](super::ClosePayload::new) makes it
    /// from its code and reason.
    ///
    /// # Panics
    ///
    /// As [`data`](Self::data) and [`control`](Self::control) do.
    pub fn message(&mut self, message: &impl Sendable, mask: Option<[u8; 4]>) -> FrameHeader {
        let message = message.message(super::message::Token(()));
        match message.frame() {
            (Frame::Data(kind), payload) => self.data(kind, true, payload.len(), mask),
            (Frame::Control(ControlKind::Close), _) => {
                let length = match message {
                    Message::Close(Some(close)) => {
                        super::ClosePayload::new(close.code, close.reason)
                            .as_ref()
                            .len()
                    }
                    _ => 0,
                };
                self.control(ControlKind::Close, length, mask)
            }
            (Frame::Control(kind), payload) => self.control(kind, payload.len(), mask),
        }
    }

    /// The header of a control frame of `length` bytes.
    ///
    /// # Panics
    ///
    /// When `length` exceeds [`CONTROL_PAYLOAD_SIZE_LIMIT`], is one byte for a
    /// close frame, or when `mask` is given by a server or missing for a
    /// client.
    pub fn control(&self, kind: ControlKind, length: usize, mask: Option<[u8; 4]>) -> FrameHeader {
        self.check_mask(mask);
        assert!(
            length <= CONTROL_PAYLOAD_SIZE_LIMIT,
            "a control frame's payload is at most 125 bytes"
        );
        assert!(
            kind != ControlKind::Close || length != 1,
            "a close frame's payload is empty or begins with a code"
        );
        let opcode = match kind {
            ControlKind::Close => CLOSE,
            ControlKind::Ping => PING,
            ControlKind::Pong => PONG,
        };
        FrameHeader::new(true, opcode, length, mask)
    }

    fn check_mask(&self, mask: Option<[u8; 4]>) {
        assert_eq!(
            mask.is_some(),
            self.role == Role::Client,
            "a client masks every frame and a server none"
        );
    }
}
