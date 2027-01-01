// Released under the MIT License.
// Copyright, 2026-2027, by Samuel Williams.

use std::time::Duration;

/// A token bucket's budget: `capacity` events at once, refilled at
/// `refill_rate` per second.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Budget {
    pub capacity: u32,
    pub refill_rate: u32,
}

/// A connection's limits and advertised settings. Every limit is finite by
/// default, with the values of the Base HTTP/2 requirements' default limits;
/// a client advertises the same values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Options {
    /// `SETTINGS_INITIAL_WINDOW_SIZE` advertised: each stream's receive
    /// window, bounding its unread data.
    pub stream_window_size: u32,
    /// The connection's receive window, bounding its unread data.
    pub connection_window_size: u32,
    /// `SETTINGS_MAX_FRAME_SIZE` advertised.
    pub frame_size_limit: u32,
    /// `SETTINGS_HEADER_TABLE_SIZE` advertised, and the HPACK encoder's cap
    /// on the table size the peer allows.
    pub header_table_size: u32,
    /// `SETTINGS_MAX_HEADER_LIST_SIZE` advertised and enforced.
    pub header_list_size_limit: u32,
    /// The most fields in a received section.
    pub field_count_limit: usize,
    /// The most bytes in a received header block, HEADERS and CONTINUATION
    /// together.
    pub header_block_size_limit: usize,
    /// The most CONTINUATION frames in a received header block.
    pub continuation_count_limit: usize,
    /// `SETTINGS_MAX_CONCURRENT_STREAMS` advertised and enforced.
    ///
    /// A server ignores the late frames of as many of the peer's streams it
    /// reset as twice this, at least 50 and at most 8192, forgetting the
    /// oldest first; past them, late frames are the peer's errors. Above 4096,
    /// a server that resets more of the peer's streams within one round trip
    /// than the record keeps treats late frames on the oldest of them as
    /// errors: DATA draws `STREAM_CLOSED`, and HEADERS end the connection.
    /// A server keeps the signals of up to as many retired streams as this,
    /// and at most 128, for new streams to renew.
    pub concurrent_stream_count_limit: u32,
    /// Whether a server advertises `SETTINGS_ENABLE_CONNECT_PROTOCOL`,
    /// accepting extended CONNECT (RFC 8441). A client ignores it.
    ///
    /// It is off by default until WebSockets over HTTP/2 work: a server that
    /// advertised it would invite browsers that support RFC 8441 to open
    /// their WebSockets with extended CONNECT, which would fail, whereas
    /// while it is not advertised, a browser opens them over HTTP/1. A server
    /// that serves extended CONNECT sessions can turn it on.
    pub connect_protocol: bool,
    /// Streams reset by the peer, or locally because of the peer's errors,
    /// refusals included.
    pub reset_budget: Budget,
    /// PING, SETTINGS, PRIORITY and PRIORITY_UPDATE frames, empty DATA
    /// without END_STREAM and unknown frame types, together.
    pub glitch_budget: Budget,
    /// The most parameters in a received SETTINGS frame.
    pub settings_count_limit: usize,
    /// The most control frames queued for the transport.
    pub queued_control_count_limit: usize,
    /// How long the peer has to send its connection preface and first
    /// SETTINGS.
    pub preface_timeout: Duration,
    /// How long the peer has to acknowledge each SETTINGS sent.
    pub settings_timeout: Duration,
    /// The longest a server's graceful shutdown waits between its two
    /// GOAWAY frames, for the PING between them to be acknowledged.
    pub drain_timeout: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            stream_window_size: 8 << 20,
            connection_window_size: 8 << 20,
            frame_size_limit: 1 << 14,
            header_table_size: 4096,
            header_list_size_limit: 32 << 10,
            field_count_limit: 1024,
            header_block_size_limit: 64 << 10,
            continuation_count_limit: 8,
            concurrent_stream_count_limit: 100,
            connect_protocol: false,
            reset_budget: Budget {
                capacity: 1000,
                refill_rate: 33,
            },
            glitch_budget: Budget {
                capacity: 10_000,
                refill_rate: 330,
            },
            settings_count_limit: 32,
            queued_control_count_limit: 1000,
            preface_timeout: Duration::from_secs(10),
            settings_timeout: Duration::from_secs(10),
            drain_timeout: Duration::from_secs(1),
        }
    }
}
