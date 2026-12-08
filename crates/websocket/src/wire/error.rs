// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::{error::Error, fmt};

use super::CloseCode;

/// A violation of the protocol by the peer, which fails the connection.
///
/// It carries the close code RFC 6455 assigns to the violation, to send in the
/// close frame that fails the connection, and a short reason, which fits a close
/// frame's reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProtocolError {
    code: CloseCode,
    reason: &'static str,
}

impl ProtocolError {
    pub(crate) const fn new(code: CloseCode, reason: &'static str) -> Self {
        Self { code, reason }
    }

    // A violation of the framing rules, closed with 1002.
    pub(crate) const fn protocol(reason: &'static str) -> Self {
        Self::new(CloseCode::PROTOCOL_ERROR, reason)
    }

    // Text that is not UTF-8, closed with 1007.
    pub(crate) const fn invalid_text() -> Self {
        Self::new(CloseCode::INVALID_DATA, "text is not UTF-8")
    }

    /// The close code with which to fail the connection.
    pub fn code(&self) -> CloseCode {
        self.code
    }

    /// Why, in a few words, suitable as a close frame's reason.
    pub fn reason(&self) -> &'static str {
        self.reason
    }
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} ({})", self.reason, self.code.get())
    }
}

impl Error for ProtocolError {}

// Record a failure, which every later call reports again.
pub(crate) fn fail(failed: &mut Option<ProtocolError>, error: ProtocolError) -> ProtocolError {
    *failed = Some(error);
    error
}
