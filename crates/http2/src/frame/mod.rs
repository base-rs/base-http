// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! HTTP/2 frames ([RFC 9113 §4](https://www.rfc-editor.org/rfc/rfc9113.html#section-4),
//! [§6](https://www.rfc-editor.org/rfc/rfc9113.html#section-6)), without I/O.
//!
//! [`decode`] reads one frame from the front of the input, borrowing its
//! payload, once the whole frame is there; it checks each type's length,
//! padding and stream identifier rules that need no connection state, and
//! reports a violation with the scope and code RFC 9113 assigns. The encoders
//! write a frame's 9-byte header into an array, so a header can be written
//! into a buffer's own data or into the headroom before a payload alike.
//!
//! ```rust
//! use base_http2::frame::{self, Frame, StreamId};
//!
//! let ping = frame::ping(false, *b"12345678");
//! // A frame arrives in pieces: nothing is decoded until it is whole.
//! let limit = frame::INITIAL_FRAME_SIZE_LIMIT;
//! assert_eq!(frame::decode(&ping[..5], limit)?, None);
//! let (decoded, size) = frame::decode(&ping, limit)?.unwrap();
//! assert_eq!(size, ping.len());
//! assert_eq!(decoded, Frame::Ping { ack: false, data: *b"12345678" });
//!
//! let header = frame::FrameHeader::data(StreamId::new(1), 5, true).encode();
//! assert_eq!(header, [0, 0, 5, 0, 1, 0, 0, 0, 1]);
//! # Ok::<(), base_http2::ConnectionError>(())
//! ```

mod settings;

pub use settings::{Setting, SettingId, Settings, SettingsIter};

use crate::{ConnectionError, ErrorCode};
use std::{fmt, ops::RangeInclusive};

/// Bytes in every frame's header.
pub const HEADER_SIZE: usize = 9;

/// The client connection preface, sent before the client's first SETTINGS
/// ([RFC 9113 §3.4](https://www.rfc-editor.org/rfc/rfc9113.html#section-3.4)).
pub const PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// The initial `SETTINGS_MAX_FRAME_SIZE` (RFC 9113 §6.5.2), a limit on the
/// frames a peer may send, not a size of any frame: every endpoint accepts
/// frames up to it (§4.2), and frames may be any size below it, empty ones
/// included.
pub const INITIAL_FRAME_SIZE_LIMIT: u32 = 1 << 14;

/// The values a peer may advertise as its `SETTINGS_MAX_FRAME_SIZE`
/// (RFC 9113 §6.5.2): a range of the limit, not of frame sizes, from
/// [`INITIAL_FRAME_SIZE_LIMIT`] to the largest value the 24-bit Length
/// field expresses.
pub const FRAME_SIZE_LIMIT_RANGE: RangeInclusive<u32> = INITIAL_FRAME_SIZE_LIMIT..=(1 << 24) - 1;

/// The most a flow-control window may hold, and the largest window increment
/// (RFC 9113 §6.9.1).
pub const WINDOW_SIZE_LIMIT: u32 = (1 << 31) - 1;

/// A frame type. Unknown types are kept, to be ignored.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct FrameType(pub u8);

impl FrameType {
    pub const DATA: Self = Self(0x0);
    pub const HEADERS: Self = Self(0x1);
    pub const PRIORITY: Self = Self(0x2);
    pub const RST_STREAM: Self = Self(0x3);
    pub const SETTINGS: Self = Self(0x4);
    pub const PUSH_PROMISE: Self = Self(0x5);
    pub const PING: Self = Self(0x6);
    pub const GOAWAY: Self = Self(0x7);
    pub const WINDOW_UPDATE: Self = Self(0x8);
    pub const CONTINUATION: Self = Self(0x9);
    /// [RFC 9218 §7.1](https://www.rfc-editor.org/rfc/rfc9218.html#section-7.1).
    pub const PRIORITY_UPDATE: Self = Self(0x10);
}

impl fmt::Debug for FrameType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        const NAMES: [&str; 10] = [
            "DATA",
            "HEADERS",
            "PRIORITY",
            "RST_STREAM",
            "SETTINGS",
            "PUSH_PROMISE",
            "PING",
            "GOAWAY",
            "WINDOW_UPDATE",
            "CONTINUATION",
        ];
        match NAMES.get(usize::from(self.0)) {
            Some(name) => formatter.write_str(name),
            None if *self == Self::PRIORITY_UPDATE => formatter.write_str("PRIORITY_UPDATE"),
            None => write!(formatter, "FrameType({:#x})", self.0),
        }
    }
}

/// A frame's flags. Each type defines its own; undefined flags are ignored.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Flags(pub u8);

impl Flags {
    pub const NONE: Self = Self(0);
    /// DATA and HEADERS.
    pub const END_STREAM: Self = Self(0x1);
    /// SETTINGS and PING.
    pub const ACK: Self = Self(0x1);
    /// HEADERS, PUSH_PROMISE and CONTINUATION.
    pub const END_HEADERS: Self = Self(0x4);
    /// DATA, HEADERS and PUSH_PROMISE.
    pub const PADDED: Self = Self(0x8);
    /// HEADERS.
    pub const PRIORITY: Self = Self(0x20);

    /// Whether every flag of `flags` is set.
    #[inline]
    pub const fn contains(self, flags: Self) -> bool {
        self.0 & flags.0 == flags.0
    }

    /// These flags and `flags`, when `set`.
    #[inline]
    pub const fn with(self, flags: Self, set: bool) -> Self {
        if set { Self(self.0 | flags.0) } else { self }
    }
}

impl core::ops::BitOr for Flags {
    type Output = Self;

    #[inline]
    fn bitor(self, flags: Self) -> Self {
        Self(self.0 | flags.0)
    }
}

/// A stream identifier: 31 bits, the reserved bit cleared. Zero names the
/// connection.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId(u32);

impl StreamId {
    /// The connection.
    pub const ZERO: Self = Self(0);
    /// The largest identifier.
    pub const MAX: Self = Self((1 << 31) - 1);

    /// The identifier `value`, its reserved bit cleared.
    #[inline]
    pub const fn new(value: u32) -> Self {
        Self(value & Self::MAX.0)
    }

    #[inline]
    pub const fn get(self) -> u32 {
        self.0
    }

    /// Whether this names the connection rather than a stream.
    #[inline]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    /// Whether a client opens streams of this identifier: odd ones.
    #[inline]
    pub const fn is_client_initiated(self) -> bool {
        self.0 & 1 == 1
    }

    #[inline]
    fn read(bytes: [u8; 4]) -> Self {
        Self::new(u32::from_be_bytes(bytes))
    }
}

impl fmt::Debug for StreamId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "StreamId({})", self.0)
    }
}

/// A frame's 9-byte header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameHeader {
    /// The payload's size: the header's 24-bit Length field (RFC 9113 §4.1).
    pub payload_size: u32,
    pub kind: FrameType,
    pub flags: Flags,
    pub stream: StreamId,
}

impl FrameHeader {
    /// The header of a DATA frame of `payload_size` bytes, without padding.
    #[inline]
    pub const fn data(stream: StreamId, payload_size: u32, end_stream: bool) -> Self {
        Self {
            payload_size,
            kind: FrameType::DATA,
            flags: Flags::NONE.with(Flags::END_STREAM, end_stream),
            stream,
        }
    }

    /// Parse a header. The reserved bit is ignored.
    #[inline]
    pub fn parse(bytes: &[u8; HEADER_SIZE]) -> Self {
        Self {
            payload_size: u32::from_be_bytes([0, bytes[0], bytes[1], bytes[2]]),
            kind: FrameType(bytes[3]),
            flags: Flags(bytes[4]),
            stream: StreamId::read([bytes[5], bytes[6], bytes[7], bytes[8]]),
        }
    }

    /// The header's bytes. The payload size's bits above 24 are dropped, so a
    /// caller keeps it within the peer's `SETTINGS_MAX_FRAME_SIZE`.
    #[inline]
    pub fn encode(&self) -> [u8; HEADER_SIZE] {
        // The Length field is 24 bits.
        debug_assert!(self.payload_size < 1 << 24);
        let bytes = self.payload_size.to_be_bytes();
        let stream = self.stream.0.to_be_bytes();
        [
            bytes[1],
            bytes[2],
            bytes[3],
            self.kind.0,
            self.flags.0,
            stream[0],
            stream[1],
            stream[2],
            stream[3],
        ]
    }
}

/// A stream's priority in a HEADERS or PRIORITY frame, which RFC 9113
/// deprecates: it is parsed only to be validated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Priority {
    pub exclusive: bool,
    pub dependency: StreamId,
    /// The weight minus one, as sent.
    pub weight: u8,
}

impl Priority {
    fn read(bytes: &[u8]) -> Self {
        Self {
            exclusive: bytes[0] & 0x80 != 0,
            dependency: StreamId::read([bytes[0], bytes[1], bytes[2], bytes[3]]),
            weight: bytes[4],
        }
    }
}

/// A DATA frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Data<'a> {
    pub stream: StreamId,
    pub end_stream: bool,
    /// Where the data starts in the frame, after its header and any padding
    /// length.
    pub offset: usize,
    pub data: &'a [u8],
    /// The payload's size, data and padding together, which flow control
    /// counts.
    pub flow_size: u32,
}

/// A HEADERS frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Headers<'a> {
    pub stream: StreamId,
    pub end_stream: bool,
    pub end_headers: bool,
    pub priority: Option<Priority>,
    pub fragment: &'a [u8],
}

/// A decoded frame, borrowing its payload from the input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Frame<'a> {
    Data(Data<'a>),
    Headers(Headers<'a>),
    Priority {
        stream: StreamId,
        priority: Priority,
    },
    /// A PRIORITY frame whose length is not 5, a stream error of type
    /// `FRAME_SIZE_ERROR` ([RFC 9113 §6.3](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.3)).
    MalformedPriority {
        stream: StreamId,
    },
    RstStream {
        stream: StreamId,
        code: ErrorCode,
    },
    Settings(SettingsIter<'a>),
    SettingsAck,
    PushPromise {
        stream: StreamId,
        promised: StreamId,
        end_headers: bool,
        fragment: &'a [u8],
    },
    Ping {
        ack: bool,
        data: [u8; 8],
    },
    GoAway {
        last_stream: StreamId,
        code: ErrorCode,
        debug: &'a [u8],
    },
    /// A WINDOW_UPDATE; an increment of zero is the receiver's to reject,
    /// since its scope depends on the stream.
    WindowUpdate {
        stream: StreamId,
        increment: u32,
    },
    Continuation {
        stream: StreamId,
        end_headers: bool,
        fragment: &'a [u8],
    },
    PriorityUpdate {
        prioritized: StreamId,
        value: &'a [u8],
    },
    /// A frame of a type this implementation does not know, to be ignored
    /// unless it interrupts a field block.
    Unknown {
        kind: FrameType,
        stream: StreamId,
    },
}

/// Decode the frame at the front of `input`, returning it and the bytes it
/// takes, or `None` until the whole frame is there.
///
/// A frame longer than `frame_size_limit`, the local `SETTINGS_MAX_FRAME_SIZE`
/// in effect, fails as soon as its header is read, before its payload arrives,
/// so the input never holds more than one frame of that size. Every violation
/// found here is a connection error but a PRIORITY frame's length, which
/// [`Frame::MalformedPriority`] reports for its stream.
pub fn decode(
    input: &[u8],
    frame_size_limit: u32,
) -> Result<Option<(Frame<'_>, usize)>, ConnectionError> {
    let Some((header, rest)) = input.split_first_chunk::<HEADER_SIZE>() else {
        return Ok(None);
    };
    let header = FrameHeader::parse(header);
    if header.payload_size > frame_size_limit {
        return Err(ConnectionError::frame_size(
            "frame exceeds the frame size limit",
        ));
    }
    let payload_size = header.payload_size as usize;
    let Some(payload) = rest.get(..payload_size) else {
        return Ok(None);
    };
    let frame = payload_frame(header, payload)?;
    Ok(Some((frame, HEADER_SIZE + payload_size)))
}

fn payload_frame(header: FrameHeader, payload: &[u8]) -> Result<Frame<'_>, ConnectionError> {
    let FrameHeader {
        kind,
        flags,
        stream,
        ..
    } = header;
    let on_stream = |reason| {
        if stream.is_zero() {
            Err(ConnectionError::protocol(reason))
        } else {
            Ok(())
        }
    };
    let on_connection = |reason| {
        if stream.is_zero() {
            Ok(())
        } else {
            Err(ConnectionError::protocol(reason))
        }
    };
    Ok(match kind {
        FrameType::DATA => {
            on_stream("DATA on stream 0")?;
            let (offset, data) = unpad(flags, payload)?;
            Frame::Data(Data {
                stream,
                end_stream: flags.contains(Flags::END_STREAM),
                offset: HEADER_SIZE + offset,
                data,
                flow_size: header.payload_size,
            })
        }
        FrameType::HEADERS => {
            on_stream("HEADERS on stream 0")?;
            let (_, mut fragment) = unpad(flags, payload)?;
            let priority = if flags.contains(Flags::PRIORITY) {
                let Some((priority, rest)) = fragment.split_at_checked(5) else {
                    // The priority fields are mandatory with the flag; with
                    // padding they may also overlap it.
                    return Err(if flags.contains(Flags::PADDED) {
                        ConnectionError::protocol("padding exceeds the HEADERS payload")
                    } else {
                        ConnectionError::frame_size("HEADERS too short for its priority")
                    });
                };
                fragment = rest;
                Some(Priority::read(priority))
            } else {
                None
            };
            Frame::Headers(Headers {
                stream,
                end_stream: flags.contains(Flags::END_STREAM),
                end_headers: flags.contains(Flags::END_HEADERS),
                priority,
                fragment,
            })
        }
        FrameType::PRIORITY => {
            on_stream("PRIORITY on stream 0")?;
            if payload.len() == 5 {
                Frame::Priority {
                    stream,
                    priority: Priority::read(payload),
                }
            } else {
                Frame::MalformedPriority { stream }
            }
        }
        FrameType::RST_STREAM => {
            on_stream("RST_STREAM on stream 0")?;
            let code = payload
                .try_into()
                .map_err(|_| ConnectionError::frame_size("RST_STREAM length is not 4"))?;
            Frame::RstStream {
                stream,
                code: ErrorCode(u32::from_be_bytes(code)),
            }
        }
        FrameType::SETTINGS => {
            on_connection("SETTINGS on a stream")?;
            if flags.contains(Flags::ACK) {
                if !payload.is_empty() {
                    return Err(ConnectionError::frame_size(
                        "SETTINGS acknowledgment with a payload",
                    ));
                }
                Frame::SettingsAck
            } else if !payload.len().is_multiple_of(6) {
                return Err(ConnectionError::frame_size(
                    "SETTINGS length is not a multiple of 6",
                ));
            } else {
                Frame::Settings(SettingsIter::new(payload))
            }
        }
        FrameType::PUSH_PROMISE => {
            on_stream("PUSH_PROMISE on stream 0")?;
            let (_, fragment) = unpad(flags, payload)?;
            let Some((promised, fragment)) = fragment.split_first_chunk::<4>() else {
                return Err(if flags.contains(Flags::PADDED) {
                    ConnectionError::protocol("padding exceeds the PUSH_PROMISE payload")
                } else {
                    ConnectionError::frame_size("PUSH_PROMISE too short")
                });
            };
            Frame::PushPromise {
                stream,
                promised: StreamId::read(*promised),
                end_headers: flags.contains(Flags::END_HEADERS),
                fragment,
            }
        }
        FrameType::PING => {
            on_connection("PING on a stream")?;
            let data = payload
                .try_into()
                .map_err(|_| ConnectionError::frame_size("PING length is not 8"))?;
            Frame::Ping {
                ack: flags.contains(Flags::ACK),
                data,
            }
        }
        FrameType::GOAWAY => {
            on_connection("GOAWAY on a stream")?;
            let Some((fixed, debug)) = payload.split_first_chunk::<8>() else {
                return Err(ConnectionError::frame_size("GOAWAY too short"));
            };
            Frame::GoAway {
                last_stream: StreamId::read([fixed[0], fixed[1], fixed[2], fixed[3]]),
                code: ErrorCode(u32::from_be_bytes([fixed[4], fixed[5], fixed[6], fixed[7]])),
                debug,
            }
        }
        FrameType::WINDOW_UPDATE => {
            let increment = payload
                .try_into()
                .map_err(|_| ConnectionError::frame_size("WINDOW_UPDATE length is not 4"))?;
            Frame::WindowUpdate {
                stream,
                increment: StreamId::read(increment).get(),
            }
        }
        FrameType::CONTINUATION => {
            on_stream("CONTINUATION on stream 0")?;
            Frame::Continuation {
                stream,
                end_headers: flags.contains(Flags::END_HEADERS),
                fragment: payload,
            }
        }
        FrameType::PRIORITY_UPDATE => {
            on_connection("PRIORITY_UPDATE on a stream")?;
            let Some((prioritized, value)) = payload.split_first_chunk::<4>() else {
                return Err(ConnectionError::frame_size("PRIORITY_UPDATE too short"));
            };
            let prioritized = StreamId::read(*prioritized);
            if prioritized.is_zero() {
                return Err(ConnectionError::protocol("PRIORITY_UPDATE for stream 0"));
            }
            Frame::PriorityUpdate { prioritized, value }
        }
        kind => Frame::Unknown { kind, stream },
    })
}

// The payload without its padding: where the rest starts in the payload, and
// the rest. RFC 9113 §6.1: padding as long as the payload or longer is a
// connection error of type PROTOCOL_ERROR.
#[inline]
fn unpad(flags: Flags, payload: &[u8]) -> Result<(usize, &[u8]), ConnectionError> {
    if !flags.contains(Flags::PADDED) {
        return Ok((0, payload));
    }
    let Some((&padding, rest)) = payload.split_first() else {
        return Err(ConnectionError::frame_size(
            "padded frame without its padding length",
        ));
    };
    match rest.len().checked_sub(usize::from(padding)) {
        Some(size) => Ok((1, &rest[..size])),
        None => Err(ConnectionError::protocol("padding exceeds the payload")),
    }
}

/// A PING frame.
#[inline]
pub fn ping(ack: bool, data: [u8; 8]) -> [u8; HEADER_SIZE + 8] {
    let mut frame = [0; HEADER_SIZE + 8];
    frame[..HEADER_SIZE].copy_from_slice(
        &FrameHeader {
            payload_size: 8,
            kind: FrameType::PING,
            flags: Flags::NONE.with(Flags::ACK, ack),
            stream: StreamId::ZERO,
        }
        .encode(),
    );
    frame[HEADER_SIZE..].copy_from_slice(&data);
    frame
}

/// A SETTINGS acknowledgment.
#[inline]
pub fn settings_ack() -> [u8; HEADER_SIZE] {
    FrameHeader {
        payload_size: 0,
        kind: FrameType::SETTINGS,
        flags: Flags::ACK,
        stream: StreamId::ZERO,
    }
    .encode()
}

/// A WINDOW_UPDATE frame; `increment` is at most [`WINDOW_SIZE_LIMIT`] and
/// not zero.
#[inline]
pub fn window_update(stream: StreamId, increment: u32) -> [u8; HEADER_SIZE + 4] {
    debug_assert!(increment != 0 && increment <= WINDOW_SIZE_LIMIT);
    word_frame(FrameType::WINDOW_UPDATE, stream, increment)
}

/// A RST_STREAM frame.
#[inline]
pub fn rst_stream(stream: StreamId, code: ErrorCode) -> [u8; HEADER_SIZE + 4] {
    word_frame(FrameType::RST_STREAM, stream, code.0)
}

fn word_frame(kind: FrameType, stream: StreamId, word: u32) -> [u8; HEADER_SIZE + 4] {
    let mut frame = [0; HEADER_SIZE + 4];
    frame[..HEADER_SIZE].copy_from_slice(
        &FrameHeader {
            payload_size: 4,
            kind,
            flags: Flags::NONE,
            stream,
        }
        .encode(),
    );
    frame[HEADER_SIZE..].copy_from_slice(&word.to_be_bytes());
    frame
}

/// The fixed part of a GOAWAY frame, header included, for `debug` bytes of
/// debug data that follow it.
#[inline]
pub fn goaway(last_stream: StreamId, code: ErrorCode, debug: usize) -> [u8; HEADER_SIZE + 8] {
    let mut frame = [0; HEADER_SIZE + 8];
    frame[..HEADER_SIZE].copy_from_slice(
        &FrameHeader {
            payload_size: (8 + debug) as u32,
            kind: FrameType::GOAWAY,
            flags: Flags::NONE,
            stream: StreamId::ZERO,
        }
        .encode(),
    );
    frame[HEADER_SIZE..HEADER_SIZE + 4].copy_from_slice(&last_stream.get().to_be_bytes());
    frame[HEADER_SIZE + 4..].copy_from_slice(&code.0.to_be_bytes());
    frame
}

#[cfg(test)]
mod tests;
