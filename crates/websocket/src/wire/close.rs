// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::fmt;

use base_http::body::Chunk;

use super::{MAX_CONTROL_PAYLOAD, ProtocolError};

/// A close frame's status code.
///
/// The constants are the codes RFC 6455 and the IANA registry define for
/// endpoints to send. Applications use 3000 to 4999.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct CloseCode(u16);

impl CloseCode {
    /// 1000: the purpose of the connection is fulfilled.
    pub const NORMAL: Self = Self(1000);
    /// 1001: the endpoint is going away, as a server shutting down or a
    /// browser leaving the page.
    pub const GOING_AWAY: Self = Self(1001);
    /// 1002: the peer violated the protocol.
    pub const PROTOCOL_ERROR: Self = Self(1002);
    /// 1003: the endpoint cannot accept this kind of data.
    pub const UNSUPPORTED_DATA: Self = Self(1003);
    /// 1007: a message's data is inconsistent with its kind, such as text
    /// that is not UTF-8.
    pub const INVALID_DATA: Self = Self(1007);
    /// 1008: a message violates the endpoint's policy.
    pub const POLICY_VIOLATION: Self = Self(1008);
    /// 1009: a message is too big to process.
    pub const MESSAGE_TOO_BIG: Self = Self(1009);
    /// 1010: the server did not negotiate an extension the client requires.
    pub const MANDATORY_EXTENSION: Self = Self(1010);
    /// 1011: the endpoint met an unexpected condition.
    pub const INTERNAL_ERROR: Self = Self(1011);
    /// 1012: the service is restarting.
    pub const SERVICE_RESTART: Self = Self(1012);
    /// 1013: the service is overloaded; try again later.
    pub const TRY_AGAIN_LATER: Self = Self(1013);
    /// 1014: a gateway received an invalid response from upstream.
    pub const BAD_GATEWAY: Self = Self(1014);

    /// A code from its number, which need not be valid on the wire.
    pub const fn new(code: u16) -> Self {
        Self(code)
    }

    /// The code's number.
    pub const fn get(self) -> u16 {
        self.0
    }

    /// Whether the code may appear in a close frame: 1000 to 1003, 1007 to
    /// 1014, and 3000 to 4999. The others are reserved, or, as 1005 and 1006,
    /// stand for the absence of a code and never appear on the wire.
    pub const fn is_valid(self) -> bool {
        matches!(self.0, 1000..=1003 | 1007..=1014 | 3000..=4999)
    }
}

impl fmt::Display for CloseCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

impl fmt::Debug for CloseCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "CloseCode({})", self.0)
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

// Read a close frame's payload: none, or a valid code and a UTF-8 reason.
pub(crate) fn parse_close(payload: &[u8]) -> Result<Option<CloseFrame<'_>>, ProtocolError> {
    let [high, low, reason @ ..] = payload else {
        return if payload.is_empty() {
            Ok(None)
        } else {
            Err(ProtocolError::protocol("close payload of one byte"))
        };
    };
    let code = CloseCode(u16::from_be_bytes([*high, *low]));
    if !code.is_valid() {
        return Err(ProtocolError::protocol(
            "close code not allowed on the wire",
        ));
    }
    let reason = std::str::from_utf8(reason).map_err(|_| ProtocolError::invalid_text())?;
    Ok(Some(CloseFrame { code, reason }))
}

/// The payload of a close frame to send: a code and a reason, held inline, so
/// that sending it allocates nothing.
///
/// A client masks it in place, through [`AsMut`], with
/// [`apply_mask`](super::apply_mask).
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ClosePayload {
    bytes: [u8; MAX_CONTROL_PAYLOAD],
    length: u8,
}

impl ClosePayload {
    /// The longest reason a close frame carries, in bytes.
    pub const MAX_REASON: usize = MAX_CONTROL_PAYLOAD - 2;

    /// The payload for `code` and `reason`. A reason longer than
    /// [`MAX_REASON`](Self::MAX_REASON) bytes is cut at the last character
    /// that fits.
    ///
    /// # Panics
    ///
    /// When `code` may not appear on the wire, as [`CloseCode::is_valid`]
    /// decides.
    pub fn new(code: CloseCode, reason: &str) -> Self {
        assert!(code.is_valid(), "close code {} cannot be sent", code.0);
        let mut end = reason.len().min(Self::MAX_REASON);
        while !reason.is_char_boundary(end) {
            end -= 1;
        }
        let mut bytes = [0; MAX_CONTROL_PAYLOAD];
        bytes[..2].copy_from_slice(&code.0.to_be_bytes());
        bytes[2..2 + end].copy_from_slice(&reason.as_bytes()[..end]);
        Self {
            bytes,
            length: (2 + end) as u8,
        }
    }
}

impl AsRef<[u8]> for ClosePayload {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[..usize::from(self.length)]
    }
}

impl AsMut<[u8]> for ClosePayload {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.bytes[..usize::from(self.length)]
    }
}

impl Chunk for ClosePayload {
    fn into_vec(self) -> Vec<u8> {
        self.as_ref().to_vec()
    }
}

impl fmt::Debug for ClosePayload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("ClosePayload")
            .field(&self.as_ref())
            .finish()
    }
}
