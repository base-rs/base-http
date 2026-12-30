// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_http::Protocol;

/// What a stream expects to receive next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Remote {
    /// A response head, interim responses first: a client's stream.
    Head,
    /// Data, then trailers or the end.
    Body,
    /// Nothing: the peer ended the stream, half-closed (remote).
    Closed,
}

/// What a stream sends next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Local {
    /// A response head, interim responses first: a server's stream.
    Head,
    Body,
    /// Nothing: this endpoint ended the stream, half-closed (local).
    Closed,
}

/// An open or half-closed stream. Closed streams are not kept.
#[derive(Debug)]
pub(super) struct Stream {
    pub(super) remote: Remote,
    pub(super) local: Local,
    /// Whether the application knows of the stream: one it opened, or whose
    /// request it was given.
    pub(super) announced: bool,
    /// Credit the peer has to send, and credit read but not yet returned.
    pub(super) receive_window: i64,
    pub(super) unreleased: u64,
    /// The declared size of the data received, and the data so far.
    pub(super) receive_size: Option<u64>,
    pub(super) received: u64,
    /// Credit to send, below zero after the peer lowers its initial window.
    pub(super) send_window: i64,
    /// The declared size of the data to send, and the data sent.
    pub(super) send_size: Option<u64>,
    pub(super) sent: u64,
    /// Whether the request is a HEAD, whose response declares a size
    /// without data.
    pub(super) request_head: bool,
    /// The protocol a server's request asked for, which its response must
    /// echo to accept.
    pub(super) protocol: Option<Protocol>,
    /// Whether a server's request is a CONNECT, classic or extended, which a
    /// 2xx can switch.
    pub(super) request_connect: bool,
    /// Whether a server's response switched the stream, which then carries
    /// the switched exchange's bytes both ways (RFC 9113 §8.5, RFC 8441
    /// §5): its END_STREAM is an orderly close, which completing the
    /// response does not follow with a reset.
    pub(super) switched: bool,
    /// Whether the application abandoned the stream's input, whose data is
    /// then discarded, returning connection credit only, and the stream's
    /// too once it switched.
    pub(super) discarding: bool,
}

impl Stream {
    // The bytes of the declared size left to send, or any when none was
    // declared.
    pub(super) fn declared_remaining(&self) -> usize {
        self.send_size.map_or(usize::MAX, |size| {
            usize::try_from(size - self.sent).unwrap_or(usize::MAX)
        })
    }

    pub(super) fn new(send_window: i64, receive_window: i64) -> Self {
        Self {
            remote: Remote::Body,
            local: Local::Body,
            announced: false,
            receive_window,
            unreleased: 0,
            receive_size: None,
            received: 0,
            send_window,
            send_size: None,
            sent: 0,
            request_head: false,
            protocol: None,
            request_connect: false,
            switched: false,
            discarding: false,
        }
    }
}
