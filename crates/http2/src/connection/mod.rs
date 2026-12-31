// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The sans-I/O connection: frames in from a [`StreamBuffer`], [`Event`]s
//! out, and frames to write gathered in a [`BufferList`]. It reads no clock
//! and performs no I/O: the driver gives it the time with each call, writes
//! its output, and calls [`Connection::expire`] at its
//! [`deadline`](Connection::deadline).

mod stream;

use crate::{
    ConnectionError, ErrorCode,
    bucket::Bucket,
    encode::{self, SectionEncoder},
    frame::{
        self, Data, Flags, Frame, FrameHeader, FrameType, HEADER_SIZE, Headers, PREFACE, Setting,
        Settings, SettingsIter, StreamId, WINDOW_SIZE_LIMIT,
    },
    options::Options,
    output::Output,
    section::{Kind, Section},
    stream_map::StreamMap,
};
use base_buffer::{BufferList, SharedBuffer, StreamBuffer};
use base_http::{Fields, Method, RequestMetadata, ResponseMetadata, Status};
use base_http_hpack::{DEFAULT_TABLE_SIZE, Decoder, DecoderOptions, Encoder, EncoderOptions};
use std::{
    collections::VecDeque,
    fmt,
    panic::{self, AssertUnwindSafe},
    time::Instant,
};
use stream::{Local, Remote, Stream};

/// Which end of the connection this is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Client,
    Server,
}

/// What the connection received, for the driver.
#[derive(Debug)]
pub enum Event {
    /// A server's stream opened with a request.
    Request {
        stream: StreamId,
        head: RequestMetadata,
        end_stream: bool,
    },
    /// An interim response, 1xx other than 101.
    Interim {
        stream: StreamId,
        head: ResponseMetadata,
    },
    /// A client's final response.
    Response {
        stream: StreamId,
        head: ResponseMetadata,
        end_stream: bool,
    },
    /// Body data. Its credit returns when the application reads it, through
    /// [`Connection::release`].
    Data {
        stream: StreamId,
        data: SharedBuffer,
        end_stream: bool,
    },
    /// Trailers, which end the stream's input.
    Trailers { stream: StreamId, fields: Fields },
    /// The stream was reset: by the peer when `remote`, or by this endpoint
    /// for the peer's stream error, `reason` saying why.
    Reset {
        stream: StreamId,
        code: ErrorCode,
        remote: bool,
        reason: &'static str,
    },
    /// Send credit grew, on `stream` or, for [`StreamId::ZERO`], on the
    /// connection.
    WindowUpdate { stream: StreamId },
    /// The peer's settings changed.
    Settings,
    /// The peer is going away; streams this endpoint opened above
    /// `last_stream` were reset as refused, and may be retried.
    GoAway {
        last_stream: StreamId,
        code: ErrorCode,
    },
    /// The peer acknowledged a PING.
    Pong { data: [u8; 8] },
}

/// Why something cannot be sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendError {
    /// The stream does not exist here, or can no longer send this.
    Closed,
    /// No stream can be opened now: at the peer's limit, after GOAWAY, or
    /// with identifiers exhausted.
    Unavailable,
    /// The message breaks RFC 9113's rules, or uses an extension the peer
    /// has not enabled.
    Invalid(&'static str),
    /// The data contradicts the declared size; the stream was reset.
    DeclaredSize,
    /// A write broke its promise of what it appends, failing or appending
    /// another size; the frame was removed and the stream reset.
    Promise,
}

impl fmt::Display for SendError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => formatter.write_str("HTTP/2 stream closed"),
            Self::Unavailable => formatter.write_str("no HTTP/2 stream available"),
            Self::Invalid(reason) => write!(formatter, "invalid HTTP/2 message: {reason}"),
            Self::DeclaredSize => {
                formatter.write_str("HTTP/2 body contradicts its declared length")
            }
            Self::Promise => formatter.write_str("HTTP/2 body broke its promise of available data"),
        }
    }
}

impl std::error::Error for SendError {}

/// The streams a client assumes it may have open before the peer's first
/// SETTINGS states its limit. RFC 9113 §6.5.2 leaves the initial limit
/// unlimited and recommends that it be no smaller than 100, so a client
/// that starts with a burst of requests uses one connection, not one per
/// request; a peer whose limit is lower refuses the excess streams, as
/// `REFUSED_STREAM`. Go's client assumes the same.
pub const ASSUMED_CONCURRENT_STREAM_COUNT_LIMIT: u32 = 100;

#[derive(Debug, PartialEq, Eq)]
enum Preface {
    /// A server, matching the client's preface: how many bytes have.
    Client(usize),
    /// Awaiting the peer's first SETTINGS.
    Settings,
    Done,
}

/// A header block being received, across HEADERS and CONTINUATION frames.
#[derive(Debug)]
struct Block {
    stream: StreamId,
    target: Target,
    end_stream: bool,
    size: usize,
    continuations: usize,
}

#[derive(Debug)]
enum Target {
    /// A stream's head: a request opening it, or a response.
    Head(Section),
    Trailers(Section),
    /// Decoded for the dynamic table only; then the stream is reset with the
    /// code, when there is one.
    Discard(Option<(ErrorCode, &'static str)>),
}

/// What a HEADERS frame's block decodes into, chosen before its section is
/// made.
enum Opening {
    Section(Kind),
    Discard(Option<(ErrorCode, &'static str)>),
}

/// One HTTP/2 connection's state.
pub struct Connection {
    role: Role,
    options: Options,
    preface: Preface,
    preface_deadline: Option<Instant>,
    // A server's graceful shutdown, between its two GOAWAY frames.
    drain_deadline: Option<Instant>,
    closed: Option<ConnectionError>,
    // Local settings acknowledged, and those sent awaiting acknowledgment,
    // with their deadlines.
    local: Settings,
    pending: VecDeque<(Settings, Instant)>,
    remote: Settings,
    decoder: Decoder,
    encoder: Encoder,
    sections: SectionEncoder,
    block_buffer: Vec<u8>,
    block: Option<Block>,
    streams: StreamMap<Stream>,
    // The highest stream the peer opened, and the next this endpoint opens.
    last_remote: StreamId,
    next_local: u32,
    remote_count: u32,
    local_count: u32,
    // Receive credit the peer has on the connection, and credit read but not
    // yet returned.
    receive_window: i64,
    unreleased: u32,
    // The DATA bytes received, padding included, whose credit the
    // application has not yet released.
    unread_size: usize,
    send_window: i64,
    // Sent: streams above this are ignored. Received: no more streams open.
    local_goaway: Option<StreamId>,
    remote_goaway: Option<StreamId>,
    reset_bucket: Bucket,
    // The peer's streams this endpoint reset, oldest first, as many as
    // `reset_record_length_limit` allows: their frames still in flight are
    // ignored, where frames on the peer's other closed streams are its
    // errors (RFC 9113 §5.1).
    reset_streams: VecDeque<StreamId>,
    glitch_bucket: Bucket,
    queued_control: usize,
    output: Output,
    events: VecDeque<Event>,
}

impl fmt::Debug for Connection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Connection")
            .field("role", &self.role)
            .field("preface", &self.preface)
            .field("closed", &self.closed)
            .field("streams", &self.streams.len())
            .finish_non_exhaustive()
    }
}

/// The initial window size of every stream and the connection.
const INITIAL_WINDOW: i64 = 65_535;

/// The payload of the PING between a graceful shutdown's GOAWAY frames.
const DRAIN_PING: [u8; 8] = *b"draining";

impl Connection {
    /// A connection, with its preface queued: a client's connection preface,
    /// then this endpoint's SETTINGS and connection window.
    pub fn new(role: Role, options: Options, now: Instant) -> Self {
        let advertised = Settings {
            header_table_size: options.header_table_size,
            // A client disables push; a server must not send the setting.
            enable_push: role == Role::Server,
            concurrent_stream_count_limit: Some(options.concurrent_stream_count_limit),
            initial_window_size: options.stream_window_size.min(WINDOW_SIZE_LIMIT),
            frame_size_limit: options.frame_size_limit.clamp(
                *frame::FRAME_SIZE_LIMIT_RANGE.start(),
                *frame::FRAME_SIZE_LIMIT_RANGE.end(),
            ),
            header_list_size_limit: Some(options.header_list_size_limit),
            enable_connect_protocol: role == Role::Server && options.connect_protocol,
            no_rfc7540_priorities: true,
        };
        let decoder = Decoder::new(DecoderOptions {
            table_size_limit: DEFAULT_TABLE_SIZE,
            initial_table_size: DEFAULT_TABLE_SIZE,
            section_size_limit: options.header_list_size_limit as usize,
            field_count_limit: options.field_count_limit,
            string_length_limit: options.header_block_size_limit,
        });
        let encoder = Encoder::new(EncoderOptions {
            table_size_limit: options.header_table_size as usize,
            ..EncoderOptions::default()
        });
        let mut connection = Self {
            role,
            preface: match role {
                Role::Server => Preface::Client(0),
                Role::Client => Preface::Settings,
            },
            preface_deadline: Some(now + options.preface_timeout),
            drain_deadline: None,
            closed: None,
            local: Settings::INITIAL,
            pending: VecDeque::new(),
            remote: Settings::INITIAL,
            decoder,
            encoder,
            sections: SectionEncoder::default(),
            block_buffer: Vec::new(),
            block: None,
            streams: StreamMap::default(),
            last_remote: StreamId::ZERO,
            next_local: match role {
                Role::Client => 1,
                Role::Server => 2,
            },
            remote_count: 0,
            local_count: 0,
            receive_window: INITIAL_WINDOW,
            unreleased: 0,
            unread_size: 0,
            send_window: INITIAL_WINDOW,
            local_goaway: None,
            remote_goaway: None,
            reset_bucket: Bucket::new(options.reset_budget, now),
            reset_streams: VecDeque::new(),
            glitch_bucket: Bucket::new(options.glitch_budget, now),
            queued_control: 0,
            output: Output::default(),
            events: VecDeque::new(),
            options,
        };
        if role == Role::Client {
            connection.output.extend(PREFACE);
        }
        connection.send_settings(advertised, now);
        let increment = i64::from(
            connection
                .options
                .connection_window_size
                .min(WINDOW_SIZE_LIMIT),
        ) - INITIAL_WINDOW;
        if increment > 0 {
            connection
                .output
                .extend(&frame::window_update(StreamId::ZERO, increment as u32));
            connection.receive_window += increment;
        }
        connection
    }

    fn send_settings(&mut self, settings: Settings, now: Instant) {
        // Settings are sent once, with the preface.
        let previous = self.local;
        let count = settings.changes(&previous).count();
        self.output.extend(&Setting::frame_header(count));
        for setting in settings.changes(&previous) {
            self.output.extend(&setting.encode());
        }
        self.pending
            .push_back((settings, now + self.options.settings_timeout));
    }

    pub fn role(&self) -> Role {
        self.role
    }

    /// The peer's settings, initial until its first SETTINGS.
    pub fn remote_settings(&self) -> &Settings {
        &self.remote
    }

    /// Whether the peer's first SETTINGS has arrived, so that
    /// [`remote_settings`](Self::remote_settings) are its own.
    pub fn has_remote_settings(&self) -> bool {
        self.preface == Preface::Done
    }

    /// The connection error that closed the connection, if one has.
    pub fn error(&self) -> Option<ConnectionError> {
        self.closed
    }

    /// The next event, if any.
    pub fn poll_event(&mut self) -> Option<Event> {
        self.events.pop_front()
    }

    /// The frames to write, complete. The driver writes them and advances
    /// the list past what it wrote.
    pub fn output(&mut self) -> &mut BufferList {
        self.output.pending()
    }

    /// When [`expire`](Self::expire) must next be called, if ever.
    pub fn deadline(&self) -> Option<Instant> {
        let settings = self.pending.front().map(|(_, deadline)| *deadline);
        [self.preface_deadline, settings, self.drain_deadline]
            .into_iter()
            .flatten()
            .min()
    }

    /// Fail the connection if the peer missed a deadline.
    pub fn expire(&mut self, now: Instant) -> Result<(), ConnectionError> {
        if let Some(error) = self.closed {
            return Err(error);
        }
        if self
            .preface_deadline
            .is_some_and(|deadline| now >= deadline)
        {
            return Err(self.fail(ConnectionError::new(
                ErrorCode::PROTOCOL_ERROR,
                "no connection preface and SETTINGS in time",
            )));
        }
        if self
            .pending
            .front()
            .is_some_and(|(_, deadline)| now >= *deadline)
        {
            return Err(self.fail(ConnectionError::new(
                ErrorCode::SETTINGS_TIMEOUT,
                "SETTINGS not acknowledged in time",
            )));
        }
        if self.drain_deadline.is_some_and(|deadline| now >= deadline) {
            self.go_away(ErrorCode::NO_ERROR);
        }
        Ok(())
    }

    // Send GOAWAY for `error`, and stop: for the peer's faults, and for the
    // driver's own, such as a deadline it cannot arm a timer for.
    pub(crate) fn fail(&mut self, error: ConnectionError) -> ConnectionError {
        debug_assert!(self.closed.is_none());
        self.closed = Some(error);
        self.block = None;
        let reason = error.reason().as_bytes();
        self.output
            .extend(&frame::goaway(self.last_remote, error.code(), reason.len()));
        self.output.extend(reason);
        error
    }

    /// Process the frames in `input`, consuming each whole one, and leaving
    /// a partial frame for more input.
    pub fn receive(
        &mut self,
        input: &mut StreamBuffer,
        now: Instant,
    ) -> Result<(), ConnectionError> {
        if let Some(error) = self.closed {
            return Err(error);
        }
        match self.receive_frames(input, now) {
            Ok(()) => Ok(()),
            Err(error) => Err(self.fail(error)),
        }
    }

    fn receive_frames(
        &mut self,
        input: &mut StreamBuffer,
        now: Instant,
    ) -> Result<(), ConnectionError> {
        if let Preface::Client(matched) = self.preface {
            let data = input.data();
            let take = (PREFACE.len() - matched).min(data.len());
            if data[..take] != PREFACE[matched..matched + take] {
                return Err(ConnectionError::protocol("invalid connection preface"));
            }
            input.advance(take);
            self.preface = if matched + take == PREFACE.len() {
                Preface::Settings
            } else {
                Preface::Client(matched + take)
            };
        }
        if matches!(self.preface, Preface::Client(_)) {
            return Ok(());
        }
        loop {
            let (size, data) = match frame::decode(input.data(), self.local.frame_size_limit)? {
                None => return Ok(()),
                Some((frame, size)) => {
                    if self.preface == Preface::Settings && !matches!(frame, Frame::Settings(_)) {
                        return Err(ConnectionError::protocol("the first frame is not SETTINGS"));
                    }
                    match frame {
                        // DATA within a header block is refused with the rest.
                        Frame::Data(data) if self.block.is_none() => {
                            (size, Some(DataFrame::from(data)))
                        }
                        frame => {
                            self.frame(frame, now)?;
                            (size, None)
                        }
                    }
                }
            };
            match data {
                None => input.advance(size),
                Some(data) => {
                    input.advance(data.offset);
                    let piece = input.take_front(data.data_size);
                    input.advance(size - data.offset - data.data_size);
                    self.data(data, piece, now)?;
                }
            }
        }
    }

    fn frame(&mut self, frame: Frame<'_>, now: Instant) -> Result<(), ConnectionError> {
        // RFC 9113 §6.10: nothing may interrupt a header block.
        if let Some(block) = &self.block {
            return match frame {
                Frame::Continuation {
                    stream,
                    end_headers,
                    fragment,
                } if stream == block.stream => self.continuation(end_headers, fragment, now),
                _ => Err(ConnectionError::protocol(
                    "frame interrupted a header block",
                )),
            };
        }
        match frame {
            Frame::Data(_) => unreachable!("DATA is taken by the caller"),
            Frame::Headers(headers) => self.headers(headers, now),
            Frame::Priority { stream, priority } => {
                self.glitch(now)?;
                if priority.dependency != stream {
                    return Ok(());
                }
                self.reset_stream(
                    stream,
                    ErrorCode::PROTOCOL_ERROR,
                    "stream depends on itself",
                    now,
                )
            }
            Frame::MalformedPriority { stream } => {
                self.glitch(now)?;
                self.reset_stream(
                    stream,
                    ErrorCode::FRAME_SIZE_ERROR,
                    "PRIORITY length is not 5",
                    now,
                )
            }
            Frame::RstStream { stream, code } => self.rst_stream(stream, code, now),
            Frame::Settings(settings) => self.settings(settings, now),
            Frame::SettingsAck => self.settings_ack(),
            Frame::PushPromise { .. } => Err(ConnectionError::protocol("PUSH_PROMISE received")),
            Frame::Ping { ack, data } => {
                self.glitch(now)?;
                if ack {
                    if data == DRAIN_PING && self.drain_deadline.is_some() {
                        self.go_away(ErrorCode::NO_ERROR);
                    } else {
                        self.events.push_back(Event::Pong { data });
                    }
                    Ok(())
                } else {
                    self.control(&frame::ping(true, data))
                }
            }
            Frame::GoAway {
                last_stream, code, ..
            } => {
                self.goaway(last_stream, code);
                Ok(())
            }
            Frame::WindowUpdate { stream, increment } => self.window_update(stream, increment, now),
            Frame::Continuation { .. } => Err(ConnectionError::protocol(
                "CONTINUATION outside a header block",
            )),
            Frame::PriorityUpdate { .. } => {
                if self.role == Role::Client {
                    return Err(ConnectionError::protocol("PRIORITY_UPDATE to a client"));
                }
                self.glitch(now)
            }
            Frame::Unknown { .. } => self.glitch(now),
        }
    }

    fn glitch(&mut self, now: Instant) -> Result<(), ConnectionError> {
        if self.glitch_bucket.take(now) {
            Ok(())
        } else {
            Err(ConnectionError::new(
                ErrorCode::ENHANCE_YOUR_CALM,
                "too many control frames",
            ))
        }
    }

    // Queue a control frame the peer caused, within the queue limit.
    fn control(&mut self, bytes: &[u8]) -> Result<(), ConnectionError> {
        if self.output.is_empty() {
            self.queued_control = 0;
        }
        self.queued_control += 1;
        if self.queued_control > self.options.queued_control_count_limit {
            return Err(ConnectionError::new(
                ErrorCode::ENHANCE_YOUR_CALM,
                "too many control frames queued",
            ));
        }
        self.output.extend(bytes);
        Ok(())
    }

    // Whether `stream` is idle: never opened by its initiator.
    fn is_idle_stream(&self, stream: StreamId) -> bool {
        if self.is_local(stream) {
            stream.get() >= self.next_local
        } else {
            stream > self.last_remote
        }
    }

    fn is_local(&self, stream: StreamId) -> bool {
        stream.is_client_initiated() == (self.role == Role::Client)
    }

    // Reset a stream for the peer's error, counting it toward the reset
    // budget.
    fn reset_stream(
        &mut self,
        stream: StreamId,
        code: ErrorCode,
        reason: &'static str,
        now: Instant,
    ) -> Result<(), ConnectionError> {
        if !self.reset_bucket.take(now) {
            return Err(ConnectionError::new(
                ErrorCode::ENHANCE_YOUR_CALM,
                "too many streams reset",
            ));
        }
        self.control(&frame::rst_stream(stream, code))?;
        self.record_reset(stream);
        if self.remove(stream).is_some_and(|stream| stream.announced) {
            self.events.push_back(Event::Reset {
                stream,
                code,
                remote: false,
                reason,
            });
        }
        Ok(())
    }

    // Note that this endpoint reset `id`. Of the peer's streams, the record
    // keeps the latest, so that the frames the peer sent before it learned
    // of the reset are ignored. RFC 9113 §5.1 lets an endpoint limit how long
    // it ignores them, so the oldest is forgotten first. Only a server reads
    // the record, since a client's peer opens no streams.
    fn record_reset(&mut self, id: StreamId) {
        if self.role == Role::Client || self.is_local(id) {
            return;
        }
        if self.reset_streams.len() >= self.reset_record_length_limit() {
            self.reset_streams.pop_front();
        }
        self.reset_streams.push_back(id);
    }

    // The most streams the reset record keeps: twice the concurrent streams
    // allowed, at least 50, as the `h2` crate's record of its resets is
    // bounded, and at most 8192, so that looking a frame's stream up in it
    // stays cheap.
    fn reset_record_length_limit(&self) -> usize {
        (self.options.concurrent_stream_count_limit as usize)
            .saturating_mul(2)
            .clamp(50, 8192)
    }

    // Whether frames on the peer's closed stream `id` are ignored: it is one
    // this endpoint reset, whose frames may still be in flight, or one above
    // the last stream this endpoint's GOAWAY processes. Frames on its other
    // closed streams are the peer's errors (RFC 9113 §5.1). The record is
    // searched from its latest reset, which late frames usually follow.
    fn ignores_closed(&self, id: StreamId) -> bool {
        self.local_goaway.is_some_and(|last| id > last)
            || self.reset_streams.iter().rev().any(|&reset| reset == id)
    }

    fn remove(&mut self, id: StreamId) -> Option<Stream> {
        let stream = self.streams.remove(&id)?;
        if self.is_local(id) {
            self.local_count -= 1;
        } else {
            self.remote_count -= 1;
        }
        // A block still open on the stream, which closed before its last
        // CONTINUATION, is decoded for the dynamic table only, as a closed
        // stream's is (RFC 9113 §5.1); any reset the block itself called
        // for is moot.
        if let Some(block) = &mut self.block
            && block.stream == id
        {
            block.target = Target::Discard(None);
        }
        // Credit read on the stream but not yet returned stays the
        // connection's, until the application reads the rest.
        Some(stream)
    }

    // Forget a stream once both directions are closed. A server's stream
    // whose input was abandoned is reset with NO_ERROR once its response is
    // complete, which stops the rest of the request (RFC 9113 §8.1).
    fn close_if_done(&mut self, id: StreamId) {
        let stream = self.streams.get(&id).expect("its caller found the stream");
        if stream.local == Local::Closed {
            if stream.remote == Remote::Closed {
                self.remove(id);
            } else if stream.discarding && !stream.switched {
                self.cancel(id, ErrorCode::NO_ERROR);
            }
        }
    }

    // RFC 9113 §6.2.
    fn headers(&mut self, headers: Headers<'_>, now: Instant) -> Result<(), ConnectionError> {
        let Headers {
            stream: id,
            end_stream,
            end_headers,
            priority,
            fragment,
        } = headers;
        let self_dependent = priority.is_some_and(|priority| priority.dependency == id);
        let opening = if let Some(stream) = self.streams.get(&id) {
            match (stream.remote, self.role) {
                (Remote::Closed, _) => {
                    Opening::Discard(Some((ErrorCode::STREAM_CLOSED, "HEADERS after END_STREAM")))
                }
                (Remote::Head, _) => Opening::Section(Kind::Response),
                (Remote::Body, _) if !end_stream => Opening::Discard(Some((
                    ErrorCode::PROTOCOL_ERROR,
                    "trailers without END_STREAM",
                ))),
                (Remote::Body, _) => Opening::Section(Kind::Trailers),
            }
        } else if self.is_local(id) {
            if self.is_idle_stream(id) {
                return Err(ConnectionError::protocol("HEADERS on an idle stream"));
            }
            // A stream this endpoint opened and has closed.
            Opening::Discard(None)
        } else if self.role == Role::Client {
            return Err(ConnectionError::protocol("HEADERS on a server stream"));
        } else if id <= self.last_remote {
            // RFC 9113 §5.1: a closed stream this endpoint ignores is
            // minimally processed. On any other, HEADERS is a connection
            // error: a skipped identifier's must be (§5.1.1), and a stream
            // closed both ways, or reset by the peer, cannot be told apart
            // from one.
            if !self.ignores_closed(id) {
                return Err(ConnectionError::protocol("HEADERS on a closed stream"));
            }
            Opening::Discard(None)
        } else {
            self.last_remote = id;
            if self.local_goaway.is_some_and(|last| id > last) {
                Opening::Discard(None)
            } else if self.remote_count >= self.concurrent_stream_count_limit() {
                Opening::Discard(Some((ErrorCode::REFUSED_STREAM, "stream limit reached")))
            } else {
                let mut stream = Stream::new(
                    i64::from(self.remote.initial_window_size),
                    self.stream_receive_window(),
                );
                stream.remote = Remote::Body;
                stream.local = Local::Head;
                self.streams.insert(id, stream);
                self.remote_count += 1;
                Opening::Section(Kind::Request)
            }
        };
        let opening = match opening {
            Opening::Section(_) if self_dependent => Opening::Discard(Some((
                ErrorCode::PROTOCOL_ERROR,
                "stream depends on itself",
            ))),
            opening => opening,
        };
        // The section is made where the block keeps it, so that it is not
        // moved there, as `end_block` finishes it in place.
        self.block = Some(Block {
            stream: id,
            target: match opening {
                Opening::Section(Kind::Trailers) => Target::Trailers(Section::new(Kind::Trailers)),
                Opening::Section(kind) => Target::Head(Section::new(kind)),
                Opening::Discard(reset) => Target::Discard(reset),
            },
            end_stream,
            size: 0,
            continuations: 0,
        });
        self.fragment(fragment)?;
        if !end_headers {
            return Ok(());
        }
        self.end_block(now)
    }

    fn continuation(
        &mut self,
        end_headers: bool,
        fragment: &[u8],
        now: Instant,
    ) -> Result<(), ConnectionError> {
        let block = self.block.as_mut().expect("a block is open");
        block.continuations += 1;
        if block.continuations > self.options.continuation_count_limit {
            return Err(ConnectionError::new(
                ErrorCode::ENHANCE_YOUR_CALM,
                "too many CONTINUATION frames",
            ));
        }
        self.fragment(fragment)?;
        if !end_headers {
            return Ok(());
        }
        self.end_block(now)
    }

    fn fragment(&mut self, fragment: &[u8]) -> Result<(), ConnectionError> {
        let block = self.block.as_mut().expect("a block is open");
        block.size += fragment.len();
        if block.size > self.options.header_block_size_limit {
            return Err(ConnectionError::new(
                ErrorCode::ENHANCE_YOUR_CALM,
                "header block too large",
            ));
        }
        let result = match &mut block.target {
            Target::Head(section) | Target::Trailers(section) => {
                self.decoder.decode(fragment, |field| section.field(field))
            }
            Target::Discard(_) => self.decoder.decode(fragment, |_| {}),
        };
        result.map_err(|_| compression_error())
    }

    fn end_block(&mut self, now: Instant) -> Result<(), ConnectionError> {
        let connect_protocol = self.pending_or_local(|settings| settings.enable_connect_protocol);
        let summary = self.decoder.finish();
        // The section is finished where the block keeps it, so that it is
        // never moved; the block is dropped after.
        let block = self.block.as_mut().expect("a block is open");
        let (id, end_stream) = (block.stream, block.end_stream);
        // Only a server's head opening a stream is a request, which a 431
        // can answer.
        let request = self.role == Role::Server && matches!(block.target, Target::Head(_));
        let section = match (&mut block.target, summary) {
            (_, Err(_)) => {
                self.block = None;
                return Err(compression_error());
            }
            (Target::Discard(reset), _) => {
                let reset = *reset;
                self.block = None;
                return match reset {
                    None => Ok(()),
                    Some((code, reason)) => self.reset_stream(id, code, reason, now),
                };
            }
            (_, Ok(summary)) if summary.limit_exceeded().is_some() => {
                self.block = None;
                return self.oversized(id, end_stream, request, now);
            }
            (Target::Head(section) | Target::Trailers(section), Ok(_)) => section,
        };
        let finished = section.finish(id, end_stream, connect_protocol, &mut self.events);
        self.block = None;
        if let Err(reason) = finished {
            return self.reset_stream(id, ErrorCode::PROTOCOL_ERROR, reason, now);
        }
        // The event is checked where it is queued, and taken back if the
        // section is refused.
        let stream = self
            .streams
            .get_mut(&id)
            .expect("the block's stream exists");
        let event = self.events.back_mut().expect("the section's event");
        let declared = match event {
            Event::Request { head, .. } => {
                stream.request_head = head.method == Method::HEAD;
                stream.request_connect = head.method == Method::CONNECT;
                stream.protocol = head.protocol.clone();
                Ok(head.content_length)
            }
            Event::Response { head, .. } if head.status.is_informational() => {
                if end_stream {
                    Err("interim response with END_STREAM")
                } else if head.status == Status::SWITCHING_PROTOCOLS {
                    Err("101 response")
                } else {
                    // Any field-less variant holds the place while the head
                    // moves.
                    let Event::Response { head, .. } = std::mem::replace(event, Event::Settings)
                    else {
                        unreachable!("the event is a response");
                    };
                    *event = Event::Interim { stream: id, head };
                    return Ok(());
                }
            }
            Event::Response { head, .. } => {
                // RFC 9110 §8.6: a response to HEAD, and a 304, declare a
                // size without data.
                let bodiless = stream.request_head || head.status == Status::NOT_MODIFIED;
                Ok(if bodiless {
                    Some(0)
                } else {
                    head.content_length
                })
            }
            Event::Trailers { .. } => {
                if stream
                    .receive_size
                    .is_some_and(|size| size != stream.received)
                {
                    Err("data shorter than its content-length")
                } else {
                    Ok(stream.receive_size)
                }
            }
            _ => unreachable!("a section is a request, a response or trailers"),
        }
        .and_then(|declared| {
            if end_stream && declared.is_some_and(|size| size != stream.received) {
                Err("data shorter than its content-length")
            } else {
                Ok(declared)
            }
        });
        let declared = match declared {
            Ok(declared) => declared,
            Err(reason) => {
                self.events.pop_back();
                return self.reset_stream(id, ErrorCode::PROTOCOL_ERROR, reason, now);
            }
        };
        stream.receive_size = declared;
        stream.announced = true;
        stream.remote = if end_stream {
            Remote::Closed
        } else {
            Remote::Body
        };
        // Abandoned input's trailers are discarded.
        if stream.discarding {
            self.events.pop_back();
        }
        self.close_if_done(id);
        Ok(())
    }

    // A field section over the header list size or field count: a
    // request's is answered with 431 (RFC 9113 §10.5.1), before the
    // application learns of it; a response's, or trailers', resets the
    // stream, which the application learns of.
    fn oversized(
        &mut self,
        id: StreamId,
        end_stream: bool,
        request: bool,
        now: Instant,
    ) -> Result<(), ConnectionError> {
        if !request {
            return self.reset_stream(
                id,
                ErrorCode::PROTOCOL_ERROR,
                "field section too large",
                now,
            );
        }
        let head = ResponseMetadata::new(Status::new(431).expect("431 is a status"));
        // A bodiless 431 always encodes.
        let _ = self.respond(id, &head, Some(0), true);
        if end_stream {
            self.remove(id);
            Ok(())
        } else {
            // RFC 9113 §8.1: the response is complete, so the rest of the
            // request is not wanted.
            self.reset_stream(id, ErrorCode::NO_ERROR, "field section too large", now)
        }
    }

    fn data(
        &mut self,
        data: DataFrame,
        piece: SharedBuffer,
        now: Instant,
    ) -> Result<(), ConnectionError> {
        let DataFrame {
            stream: id,
            end_stream,
            data_size,
            flow_size,
            ..
        } = data;
        let flow = i64::from(flow_size);
        if flow > self.receive_window {
            return Err(ConnectionError::new(
                ErrorCode::FLOW_CONTROL_ERROR,
                "DATA beyond the connection window",
            ));
        }
        self.receive_window -= flow;
        self.unread_size += flow_size as usize;
        // Padding is returned at once.
        let padding = flow_size as usize - data_size;
        let Some(stream) = self.streams.get_mut(&id) else {
            if self.is_idle_stream(id) {
                return Err(ConnectionError::protocol("DATA on an idle stream"));
            }
            // RFC 9113 §5.1: a closed stream's data counts toward the
            // connection window, and its credit returns. Empty data without
            // END_STREAM is a glitch there too. On a peer's stream this
            // endpoint does not ignore, data is a stream error, and the reset
            // records the stream, so that its later frames are ignored.
            self.release_connection(flow_size as usize);
            if data_size == 0 && !end_stream {
                self.glitch(now)?;
            }
            if self.is_local(id) || self.ignores_closed(id) {
                return Ok(());
            }
            return self.reset_stream(id, ErrorCode::STREAM_CLOSED, "DATA on a closed stream", now);
        };
        let refusal = if stream.remote != Remote::Body {
            Some((
                ErrorCode::STREAM_CLOSED,
                if stream.remote == Remote::Head {
                    "DATA before HEADERS"
                } else {
                    "DATA after END_STREAM"
                },
            ))
        } else if flow > stream.receive_window {
            Some((
                ErrorCode::FLOW_CONTROL_ERROR,
                "DATA beyond the stream window",
            ))
        } else {
            stream.receive_window -= flow;
            stream.received += data_size as u64;
            let received = stream.received;
            stream
                .receive_size
                .is_some_and(|declared| received > declared || (end_stream && received != declared))
                .then_some((
                    ErrorCode::PROTOCOL_ERROR,
                    "data contradicts its content-length",
                ))
        };
        if let Some((code, reason)) = refusal {
            // The data is discarded, so its credit returns at once.
            self.release_connection(flow_size as usize);
            return self.reset_stream(id, code, reason, now);
        }
        if end_stream {
            stream.remote = Remote::Closed;
        }
        if stream.discarding {
            // Abandoned input: the data is discarded, returning connection
            // credit only, so the stream's sender stalls; a switched
            // stream's credit returns too, so that its peer can still send
            // its end.
            if stream.switched {
                self.release(id, flow_size as usize);
            } else {
                self.release_connection(flow_size as usize);
            }
            if data_size == 0 && !end_stream {
                return self.glitch(now);
            }
            self.close_if_done(id);
            return Ok(());
        }
        if padding != 0 {
            self.release(id, padding);
        }
        if data_size == 0 && !end_stream {
            return self.glitch(now);
        }
        self.events.push_back(Event::Data {
            stream: id,
            data: piece,
            end_stream,
        });
        self.close_if_done(id);
        Ok(())
    }

    /// Return credit for `size` bytes of `stream`'s data that the application
    /// has read, sending WINDOW_UPDATE once half a window has been read.
    /// `size` is at most the stream's data received and not yet released;
    /// credit beyond it would let the peer send more than the windows admit.
    pub fn release(&mut self, id: StreamId, size: usize) {
        if self.closed.is_some() {
            return;
        }
        let target = self.stream_receive_window();
        if let Some(stream) = self.streams.get_mut(&id)
            && stream.remote == Remote::Body
            && (!stream.discarding || stream.switched)
        {
            stream.unreleased += size as u64;
            if stream.unreleased >= (target / 2) as u64 {
                let increment = stream.unreleased.min(u64::from(WINDOW_SIZE_LIMIT)) as u32;
                stream.unreleased -= u64::from(increment);
                stream.receive_window += i64::from(increment);
                self.output.extend(&frame::window_update(id, increment));
            }
        }
        self.release_connection(size);
    }

    /// The DATA bytes received on the connection, padding included, whose
    /// credit has not been released: those waiting in streams' queues, and
    /// those the application has read whose release has yet to reach the
    /// connection.
    pub(crate) fn unread_size(&self) -> usize {
        self.unread_size
    }

    fn release_connection(&mut self, size: usize) {
        // Saturating, so that a caller releasing more than it received
        // leaves the count at 0 rather than overflowing.
        self.unread_size = self.unread_size.saturating_sub(size);
        self.unreleased += size as u32;
        let target = i64::from(self.options.connection_window_size.min(WINDOW_SIZE_LIMIT));
        if i64::from(self.unreleased) >= target / 2 && self.unreleased != 0 {
            let increment = self.unreleased;
            self.unreleased = 0;
            self.receive_window += i64::from(increment);
            self.output
                .extend(&frame::window_update(StreamId::ZERO, increment));
        }
    }

    // The receive window a new stream starts with: the larger of the
    // acknowledged and pending initial window sizes, since the peer may use
    // either until it processes the change (RFC 9113 §6.9.2).
    fn stream_receive_window(&self) -> i64 {
        let pending = self
            .pending
            .back()
            .map_or(0, |(settings, _)| settings.initial_window_size);
        i64::from(self.local.initial_window_size.max(pending))
    }

    // The stricter of the acknowledged and pending limits.
    fn concurrent_stream_count_limit(&self) -> u32 {
        self.pending
            .iter()
            .map(|(settings, _)| settings.concurrent_stream_count_limit)
            .chain([self.local.concurrent_stream_count_limit])
            .map(|limit| limit.unwrap_or(u32::MAX))
            .min()
            .expect("acknowledged settings exist")
    }

    fn pending_or_local(&self, get: impl Fn(&Settings) -> bool) -> bool {
        // Extended CONNECT is accepted once advertised, not acknowledged: the
        // peer learns of it from the SETTINGS it acknowledges.
        get(&self.local) || self.pending.iter().any(|(settings, _)| get(settings))
    }

    fn rst_stream(
        &mut self,
        id: StreamId,
        code: ErrorCode,
        now: Instant,
    ) -> Result<(), ConnectionError> {
        if self.is_idle_stream(id) {
            return Err(ConnectionError::protocol("RST_STREAM on an idle stream"));
        }
        if !self.reset_bucket.take(now) {
            return Err(ConnectionError::new(
                ErrorCode::ENHANCE_YOUR_CALM,
                "too many streams reset",
            ));
        }
        if self.remove(id).is_some_and(|stream| stream.announced) {
            self.events.push_back(Event::Reset {
                stream: id,
                code,
                remote: true,
                reason: "reset by the peer",
            });
        }
        Ok(())
    }

    // RFC 9113 §6.5.
    fn settings(
        &mut self,
        settings: SettingsIter<'_>,
        now: Instant,
    ) -> Result<(), ConnectionError> {
        self.glitch(now)?;
        if settings.len() > self.options.settings_count_limit {
            return Err(ConnectionError::new(
                ErrorCode::ENHANCE_YOUR_CALM,
                "too many settings",
            ));
        }
        // RFC 9113 §6.5.2: a server must not enable push.
        if self.role == Role::Client && settings_has_push(settings) {
            return Err(ConnectionError::protocol("server enabled push"));
        }
        let previous = self.remote;
        for setting in settings {
            self.remote.apply(setting)?;
        }
        let delta =
            i64::from(self.remote.initial_window_size) - i64::from(previous.initial_window_size);
        if delta != 0 {
            for (id, stream) in self.streams.iter_mut() {
                stream.send_window += delta;
                if stream.send_window > i64::from(WINDOW_SIZE_LIMIT) {
                    return Err(ConnectionError::new(
                        ErrorCode::FLOW_CONTROL_ERROR,
                        "initial window change overflows a stream window",
                    ));
                }
                if delta > 0 {
                    self.events.push_back(Event::WindowUpdate { stream: id });
                }
            }
        }
        if self.remote.header_table_size != previous.header_table_size {
            self.encoder
                .set_table_size_limit(self.remote.header_table_size as usize);
        }
        self.control(&frame::settings_ack())?;
        if self.preface == Preface::Settings {
            self.preface = Preface::Done;
            self.preface_deadline = None;
        }
        self.events.push_back(Event::Settings);
        Ok(())
    }

    fn settings_ack(&mut self) -> Result<(), ConnectionError> {
        let Some((settings, _)) = self.pending.pop_front() else {
            return Err(ConnectionError::protocol(
                "unexpected SETTINGS acknowledgment",
            ));
        };
        let previous = std::mem::replace(&mut self.local, settings);
        if settings.header_table_size != previous.header_table_size {
            self.decoder
                .set_table_size_limit(settings.header_table_size as usize);
        }
        // A lowered window applies once acknowledged; a raised one already
        // applies.
        let delta =
            i64::from(settings.initial_window_size) - i64::from(previous.initial_window_size);
        if delta < 0 {
            for stream in self.streams.values_mut() {
                stream.receive_window += delta;
            }
        }
        Ok(())
    }

    fn goaway(&mut self, last_stream: StreamId, code: ErrorCode) {
        self.remote_goaway = Some(
            self.remote_goaway
                .map_or(last_stream, |previous| previous.min(last_stream)),
        );
        let refused: Vec<StreamId> = self
            .streams
            .keys()
            .copied()
            .filter(|&id| self.is_local(id) && id > last_stream)
            .collect();
        for id in refused {
            self.remove(id);
            self.events.push_back(Event::Reset {
                stream: id,
                code: ErrorCode::REFUSED_STREAM,
                remote: true,
                reason: "not processed before GOAWAY",
            });
        }
        self.events.push_back(Event::GoAway { last_stream, code });
    }

    // RFC 9113 §6.9.
    fn window_update(
        &mut self,
        id: StreamId,
        increment: u32,
        now: Instant,
    ) -> Result<(), ConnectionError> {
        if id.is_zero() {
            if increment == 0 {
                return Err(ConnectionError::protocol("WINDOW_UPDATE of zero"));
            }
            self.send_window += i64::from(increment);
            if self.send_window > i64::from(WINDOW_SIZE_LIMIT) {
                return Err(ConnectionError::new(
                    ErrorCode::FLOW_CONTROL_ERROR,
                    "connection window above 2^31-1",
                ));
            }
            self.events.push_back(Event::WindowUpdate { stream: id });
            return Ok(());
        }
        if self.is_idle_stream(id) {
            return Err(ConnectionError::protocol("WINDOW_UPDATE on an idle stream"));
        }
        let Some(stream) = self.streams.get_mut(&id) else {
            return Ok(());
        };
        if increment == 0 {
            return self.reset_stream(id, ErrorCode::PROTOCOL_ERROR, "WINDOW_UPDATE of zero", now);
        }
        stream.send_window += i64::from(increment);
        let overflow = stream.send_window > i64::from(WINDOW_SIZE_LIMIT);
        if overflow {
            return self.reset_stream(
                id,
                ErrorCode::FLOW_CONTROL_ERROR,
                "stream window above 2^31-1",
                now,
            );
        }
        self.events.push_back(Event::WindowUpdate { stream: id });
        Ok(())
    }

    // Sending.

    /// Whether a stream can be opened now.
    ///
    /// Until the peer's first SETTINGS, its limit is unlimited (RFC 9113
    /// §6.5.2).
    pub fn can_open(&self) -> bool {
        self.identifiers_left().is_some_and(|_| {
            self.local_count
                < self
                    .remote
                    .concurrent_stream_count_limit
                    .unwrap_or(u32::MAX)
        })
    }

    /// How many streams this endpoint should have open at once, as a client
    /// publishes for admission: the peer's limit, bounded by the identifiers
    /// left, and at most [`ASSUMED_CONCURRENT_STREAM_COUNT_LIMIT`] until the
    /// peer's first SETTINGS says what its limit is. `None` once no more can
    /// be opened: after GOAWAY in either direction, once the connection has
    /// closed, or with the identifiers exhausted.
    pub fn concurrency_limit(&self) -> Option<u32> {
        let identifiers = self.identifiers_left()?;
        let limit = self
            .remote
            .concurrent_stream_count_limit
            .unwrap_or(u32::MAX);
        let limit = match self.preface {
            Preface::Done => limit,
            _ => limit.min(ASSUMED_CONCURRENT_STREAM_COUNT_LIMIT),
        };
        Some(limit.min(self.local_count.saturating_add(identifiers)))
    }

    /// Whether a stream can open now within the
    /// [`concurrency_limit`](Self::concurrency_limit).
    pub fn has_room(&self) -> bool {
        self.concurrency_limit()
            .is_some_and(|limit| self.local_count < limit)
    }

    // The identifiers left for streams this endpoint opens, unless it can
    // open no more.
    fn identifiers_left(&self) -> Option<u32> {
        if self.closed.is_some() || self.remote_goaway.is_some() || self.local_goaway.is_some() {
            return None;
        }
        let identifiers = (StreamId::MAX.get() + 2).saturating_sub(self.next_local) / 2;
        (identifiers != 0).then_some(identifiers)
    }

    /// Open a stream with a request, a client's. `content_length` is the
    /// length declared for its body, as `declared_length` resolves it. A
    /// request sent as extended CONNECT, a CONNECT carrying a protocol or a
    /// GET carrying one with an extended CONNECT mapping, fails before any
    /// of it is sent unless the peer has advertised
    /// `SETTINGS_ENABLE_CONNECT_PROTOCOL`, which a client may count on only
    /// once its first SETTINGS has arrived ([RFC 8441 §3], and RFC 9113 §5.5:
    /// an extension that changes existing semantics is negotiated before it
    /// is used).
    ///
    /// [RFC 8441 §3]: https://www.rfc-editor.org/rfc/rfc8441.html#section-3
    pub fn open(
        &mut self,
        head: &RequestMetadata,
        content_length: Option<u64>,
        end_stream: bool,
    ) -> Result<StreamId, SendError> {
        if self.role != Role::Client {
            return Err(SendError::Invalid("a server cannot open a stream"));
        }
        if !self.can_open() {
            return Err(SendError::Unavailable);
        }
        let form = encode::request_form(head).map_err(SendError::Invalid)?;
        if form == encode::RequestForm::ExtendedConnect && !self.remote.enable_connect_protocol {
            return Err(SendError::Invalid(
                "extended CONNECT to a peer that has not enabled it",
            ));
        }
        self.block_buffer.clear();
        self.sections
            .request(
                &mut self.encoder,
                &mut self.block_buffer,
                head,
                form,
                content_length,
            )
            .map_err(SendError::Invalid)?;
        let id = StreamId::new(self.next_local);
        self.next_local += 2;
        let mut stream = Stream::new(
            i64::from(self.remote.initial_window_size),
            self.stream_receive_window(),
        );
        stream.request_head = head.method == Method::HEAD;
        stream.send_size = content_length;
        stream.local = if end_stream {
            Local::Closed
        } else {
            Local::Body
        };
        stream.remote = Remote::Head;
        stream.announced = true;
        self.streams.insert(id, stream);
        self.local_count += 1;
        self.write_block(id, end_stream);
        Ok(id)
    }

    /// Respond on a server's stream: interim responses first, then the final
    /// one. `content_length` is as for [`open`](Self::open).
    pub fn respond(
        &mut self,
        id: StreamId,
        head: &ResponseMetadata,
        content_length: Option<u64>,
        end_stream: bool,
    ) -> Result<(), SendError> {
        let stream = self.streams.get(&id).ok_or(SendError::Closed)?;
        if stream.local != Local::Head || self.closed.is_some() {
            return Err(SendError::Closed);
        }
        let status =
            encode::response_status(head, stream.protocol.as_ref()).map_err(SendError::Invalid)?;
        let interim = status.is_informational();
        if interim && end_stream {
            return Err(SendError::Invalid("interim response ending the stream"));
        }
        let bodiless = stream.request_head || status == Status::NOT_MODIFIED;
        self.block_buffer.clear();
        self.sections
            .response(
                &mut self.encoder,
                &mut self.block_buffer,
                head,
                status,
                if interim { None } else { content_length },
            )
            .map_err(SendError::Invalid)?;
        let stream = self.streams.get_mut(&id).expect("checked");
        if !interim {
            stream.send_size = if bodiless { Some(0) } else { content_length };
            stream.local = if end_stream {
                Local::Closed
            } else {
                Local::Body
            };
        }
        self.write_block(id, end_stream);
        self.close_if_done(id);
        Ok(())
    }

    /// Switch a server's stream with its final response, a 2xx to a CONNECT,
    /// classic or extended, whose head does not end the stream and declares
    /// no content (RFC 9110 §9.3.6): its DATA then carries the switched
    /// exchange's bytes both ways (RFC 9113 §8.5, RFC 8441 §5). Once it
    /// switched, abandoned input still has its data discarded, but returns
    /// the stream's credit as well as the connection's, and completing the
    /// response does not reset the stream, so that the peer can end it in
    /// order. A head that does not switch is refused, as
    /// [`respond`](Self::respond) refuses one, before any of it is sent.
    pub fn switch(&mut self, id: StreamId, head: &ResponseMetadata) -> Result<(), SendError> {
        let stream = self.streams.get(&id).ok_or(SendError::Closed)?;
        if !stream.request_connect {
            return Err(SendError::Invalid("switch on a request other than CONNECT"));
        }
        let status =
            encode::response_status(head, stream.protocol.as_ref()).map_err(SendError::Invalid)?;
        if !status.is_success() {
            return Err(SendError::Invalid("switch with a status other than 2xx"));
        }
        if head.fields.contains("content-length") {
            return Err(SendError::Invalid("content-length on a switch"));
        }
        self.respond(id, head, None, false)?;
        self.streams.get_mut(&id).expect("responded").switched = true;
        Ok(())
    }

    /// Whether a server's `stream` has yet to send its final response's
    /// head.
    pub fn is_awaiting_head(&self, id: StreamId) -> bool {
        self.closed.is_none()
            && self
                .streams
                .get(&id)
                .is_some_and(|stream| stream.local == Local::Head)
    }

    /// Whether `stream` switched and its peer has not ended it, so that it
    /// still receives.
    pub fn is_switched_open(&self, id: StreamId) -> bool {
        self.closed.is_none()
            && self
                .streams
                .get(&id)
                .is_some_and(|stream| stream.switched && stream.remote != Remote::Closed)
    }

    /// Send trailers, ending the stream.
    pub fn trailers(&mut self, id: StreamId, fields: &Fields) -> Result<(), SendError> {
        let stream = self.streams.get(&id).ok_or(SendError::Closed)?;
        if stream.local != Local::Body || self.closed.is_some() {
            return Err(SendError::Closed);
        }
        if stream.send_size.is_some_and(|size| size != stream.sent) {
            self.cancel(id, ErrorCode::INTERNAL_ERROR);
            return Err(SendError::DeclaredSize);
        }
        self.block_buffer.clear();
        self.sections
            .trailers(&mut self.encoder, &mut self.block_buffer, fields)
            .map_err(SendError::Invalid)?;
        self.streams.get_mut(&id).expect("checked").local = Local::Closed;
        self.write_block(id, true);
        self.close_if_done(id);
        Ok(())
    }

    // Write the encoded block as HEADERS and CONTINUATION frames of at most
    // the peer's frame size.
    fn write_block(&mut self, id: StreamId, end_stream: bool) {
        let frame_size = self.remote.frame_size_limit as usize;
        let mut chunks = self.block_buffer.chunks(frame_size).peekable();
        let mut kind = FrameType::HEADERS;
        let mut flags = Flags::NONE.with(Flags::END_STREAM, end_stream);
        // An empty block still needs its HEADERS frame.
        let empty: &[u8] = &[];
        let first = chunks.next().unwrap_or(empty);
        let mut chunk = first;
        loop {
            let last = chunks.peek().is_none();
            let header = FrameHeader {
                payload_size: chunk.len() as u32,
                kind,
                flags: flags.with(Flags::END_HEADERS, last),
                stream: id,
            };
            self.output.extend(&header.encode());
            self.output.extend(chunk);
            match chunks.next() {
                Some(next) => chunk = next,
                None => break,
            }
            kind = FrameType::CONTINUATION;
            flags = Flags::NONE;
        }
    }

    /// Whether finishing `stream`'s exchange must reset it: it can still
    /// send, its head or its body, or it switched and its peer has not
    /// ended it. It looks the stream up once, as every exchange's finish
    /// asks it.
    pub(crate) fn is_unfinished(&self, id: StreamId) -> bool {
        self.closed.is_none()
            && self.streams.get(&id).is_some_and(|stream| {
                stream.local != Local::Closed
                    || (stream.switched && stream.remote != Remote::Closed)
            })
    }

    /// Whether `stream` can still send: its head, or its body.
    pub fn is_sending(&self, id: StreamId) -> bool {
        self.closed.is_none()
            && self
                .streams
                .get(&id)
                .is_some_and(|stream| stream.local != Local::Closed)
    }

    /// Whether a response with `status` on `stream` has no content, for a
    /// HEAD request, a 204 or a 304 (RFC 9110 §6.4.1), so its head ends
    /// the stream.
    pub fn is_bodiless(&self, id: StreamId, status: Status) -> bool {
        status == Status::NO_CONTENT
            || status == Status::NOT_MODIFIED
            || self
                .streams
                .get(&id)
                .is_some_and(|stream| stream.request_head)
    }

    /// How much of the declared size `stream` has left to send, when it
    /// declared one.
    pub fn send_remaining(&self, id: StreamId) -> Option<u64> {
        let stream = self.streams.get(&id)?;
        stream.send_size.map(|size| size - stream.sent)
    }

    /// The data `stream` may send now: its window and the connection's.
    pub fn send_capacity(&self, id: StreamId) -> usize {
        match self.streams.get(&id) {
            Some(stream) if stream.local == Local::Body && self.closed.is_none() => {
                let window = stream.send_window.min(self.send_window).max(0) as usize;
                window.min(stream.declared_remaining())
            }
            _ => 0,
        }
    }

    /// Send one DATA frame on stream `id` of `size` bytes, or as many as the
    /// frame size, the windows and any declared size allow, its header
    /// first: `write` then
    /// appends exactly the size it is given to the list, the connection's
    /// output, and returns whether it succeeded. The frame ends the stream
    /// when `end_stream` and all `size` bytes fit; return the size sent, 0
    /// with nothing written, and `write` not called, when no data fits and
    /// the stream does not end.
    ///
    /// This is the frame of a body that said what its next read adds, as
    /// `ReadableBody::available` does: the header precedes a payload read in
    /// place, so nothing is filled in afterwards. A write that fails or
    /// appends another size breaks the frame, which is removed from the
    /// output, and the stream is reset with `INTERNAL_ERROR`, returning
    /// [`SendError::Promise`]; so is a write that panics, before the panic
    /// continues. A write that removes output from before the frame breaks
    /// the connection's framing, which fails with `INTERNAL_ERROR`.
    #[inline]
    pub fn send_data_exact(
        &mut self,
        id: StreamId,
        size: usize,
        end_stream: bool,
        write: impl FnOnce(&mut BufferList, usize) -> bool,
    ) -> Result<usize, SendError> {
        self.data_frame(id, size, end_stream, write)
    }

    /// Send one DATA frame on stream `id` from the front of `data`, as much
    /// as the frame size, the windows and any declared size allow, moved
    /// after its header with
    /// `BufferList::append_from`; end the stream when `end_stream` and all
    /// of `data` fits. Return the size sent, 0 with nothing written when no
    /// data fits and the stream does not end. When the frame takes part of a
    /// list that is all own data, the list's data is first made one shared
    /// segment of its storage, where base-buffer allows it, so that the
    /// output holds this frame's payload and later ones' as ranges of it,
    /// until they are written, rather than copies.
    #[inline]
    pub fn send_data_from(
        &mut self,
        id: StreamId,
        data: &mut BufferList,
        end_stream: bool,
    ) -> Result<usize, SendError> {
        let size = data.len();
        self.data_frame(id, size, end_stream, |list, size| {
            // Own data this frame would cut is shared whole first, when it
            // is large enough to share, so that this frame and the ones
            // after it are ranges of its storage rather than copies: the
            // output then holds their headers, handles on that storage and
            // at most 1 KiB of each frame, rather than growing to hold their
            // payloads while the writer is behind.
            if size < data.len() && data.shared_size() == 0 {
                share_own(data);
            }
            list.append_from(data, size);
            true
        })
    }

    // One DATA frame, with one lookup of the stream, and another only when
    // the frame ends it.
    #[inline]
    fn data_frame(
        &mut self,
        id: StreamId,
        size: usize,
        end_stream: bool,
        write: impl FnOnce(&mut BufferList, usize) -> bool,
    ) -> Result<usize, SendError> {
        let stream = self.streams.get_mut(&id).ok_or(SendError::Closed)?;
        if stream.local != Local::Body || self.closed.is_some() {
            return Err(SendError::Closed);
        }
        let window = stream.send_window.min(self.send_window).max(0) as usize;
        let limit = window
            .min(stream.declared_remaining())
            .min(self.remote.frame_size_limit as usize);
        let sent = size.min(limit);
        let ending = end_stream && sent == size;
        if sent == 0 && !ending {
            return Ok(0);
        }
        let short = ending
            && stream
                .send_size
                .is_some_and(|size| size != stream.sent + sent as u64);
        let end_stream = ending && !short;
        self.output
            .extend(&FrameHeader::data(id, sent as u32, end_stream).encode());
        let list = self.output.list();
        let before = list.len();
        // A panic, as from a body's read, leaves no partial frame behind,
        // since the driver's lock ignores poisoning and carries on.
        let wrote = match panic::catch_unwind(AssertUnwindSafe(|| write(list, sent))) {
            Ok(wrote) => wrote,
            Err(panic) => {
                self.break_frame(id, before);
                panic::resume_unwind(panic);
            }
        };
        if !wrote || list.len().checked_sub(before) != Some(sent) {
            self.break_frame(id, before);
            return Err(SendError::Promise);
        }
        stream.sent += sent as u64;
        stream.send_window -= sent as i64;
        self.send_window -= sent as i64;
        if short {
            self.cancel(id, ErrorCode::INTERNAL_ERROR);
            return Err(SendError::DeclaredSize);
        }
        if end_stream {
            stream.local = Local::Closed;
            self.close_if_done(id);
        }
        Ok(sent)
    }

    // Remove a DATA frame whose payload, from `payload` on, broke its size,
    // and reset its stream; or fail the connection if output before the
    // frame went too, which no frame boundary can mend.
    #[cold]
    fn break_frame(&mut self, id: StreamId, payload: usize) {
        let frame = payload - HEADER_SIZE;
        let list = self.output.list();
        if list.len() < frame {
            if self.closed.is_none() {
                self.fail(ConnectionError::new(
                    ErrorCode::INTERNAL_ERROR,
                    "a DATA frame's write removed earlier output",
                ));
            }
            return;
        }
        list.truncate(frame);
        self.cancel(id, ErrorCode::INTERNAL_ERROR);
    }

    /// Reset a stream for this endpoint's own reasons, such as a cancelled
    /// exchange (`CANCEL`) or a failed body (`INTERNAL_ERROR`). Nothing is
    /// sent for a stream already closed.
    pub fn cancel(&mut self, id: StreamId, code: ErrorCode) {
        if self.closed.is_none() && self.remove(id).is_some() {
            self.output.extend(&frame::rst_stream(id, code));
            self.record_reset(id);
        }
    }

    /// Abandon a stream's input, as when the application drops its body
    /// before the end: a client resets the stream with `CANCEL`; a server
    /// discards the rest of the request, returning connection credit but
    /// not the stream's, and resets the stream with `NO_ERROR` once its
    /// response is complete. Nothing happens once the input has ended.
    /// Return the credit of data delivered but unread with
    /// [`release`](Self::release) first.
    pub fn abandon(&mut self, id: StreamId) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        if stream.remote == Remote::Closed {
            return;
        }
        match self.role {
            Role::Client => self.cancel(id, ErrorCode::CANCEL),
            Role::Server => {
                stream.discarding = true;
                self.close_if_done(id);
            }
        }
    }

    /// Send a PING, whose acknowledgment is an [`Event::Pong`].
    pub fn ping(&mut self, data: [u8; 8]) {
        if self.closed.is_none() {
            self.output.extend(&frame::ping(false, data));
        }
    }

    /// Begin graceful shutdown (RFC 9113 §6.8). A server sends GOAWAY
    /// with the largest stream identifier and a PING, and once the PING is
    /// acknowledged or the drain timeout passes, as
    /// [`expire`](Self::expire) finds, it sends [`go_away`](Self::go_away)'s
    /// GOAWAY: streams the peer opened meanwhile are still processed. A
    /// client, which accepts no streams, goes away at once.
    pub fn drain(&mut self, now: Instant) {
        if self.closed.is_some() || self.is_draining() {
            return;
        }
        match self.role {
            Role::Client => self.go_away(ErrorCode::NO_ERROR),
            Role::Server => {
                let last = StreamId::MAX;
                self.output
                    .extend(&frame::goaway(last, ErrorCode::NO_ERROR, 0));
                self.output.extend(&frame::ping(false, DRAIN_PING));
                self.drain_deadline = Some(now + self.options.drain_timeout);
            }
        }
    }

    /// Whether this endpoint is shutting down, after [`drain`](Self::drain)
    /// or [`go_away`](Self::go_away).
    pub fn is_draining(&self) -> bool {
        self.drain_deadline.is_some() || self.local_goaway.is_some()
    }

    /// Whether this endpoint sent its final GOAWAY.
    pub fn has_gone_away(&self) -> bool {
        self.local_goaway.is_some()
    }

    /// Whether the peer sent GOAWAY, so no more streams can be opened.
    pub fn is_gone(&self) -> bool {
        self.remote_goaway.is_some()
    }

    /// Stop accepting streams: none above the last the peer opened will be
    /// processed. This ends a [`drain`](Self::drain) early.
    pub fn go_away(&mut self, code: ErrorCode) {
        if self.closed.is_none() && self.local_goaway.is_none() {
            self.drain_deadline = None;
            self.local_goaway = Some(self.last_remote);
            self.output
                .extend(&frame::goaway(self.last_remote, code, 0));
        }
    }

    /// Whether streams remain open.
    pub fn is_idle(&self) -> bool {
        self.streams.is_empty()
    }
}

// Turn a list that is all own data into one shared segment of its storage,
// when its storage may be shared as `take_front` would share it, and leave
// it as it is otherwise, for `append_from` to copy what each frame takes: a
// fence that fails copies nothing. With no shared data, `own_mut` gives the
// list's whole data and moves none of it. Out of line, so that a frame it is
// not needed for pays for its caller's test alone.
#[inline(never)]
fn share_own(data: &mut BufferList) {
    let size = data.len();
    if data.own_mut().fence(0..size)
        && let Some(piece) = data.take_front(size)
    {
        data.push(piece);
    }
}

fn compression_error() -> ConnectionError {
    ConnectionError::new(ErrorCode::COMPRESSION_ERROR, "invalid header block")
}

fn settings_has_push(settings: SettingsIter<'_>) -> bool {
    settings
        .into_iter()
        .any(|setting| setting.id == frame::SettingId::ENABLE_PUSH && setting.value == 1)
}

/// The parts of a DATA frame kept once its payload is taken from the input.
#[derive(Clone, Copy, Debug)]
struct DataFrame {
    stream: StreamId,
    end_stream: bool,
    offset: usize,
    data_size: usize,
    flow_size: u32,
}

impl From<Data<'_>> for DataFrame {
    fn from(data: Data<'_>) -> Self {
        Self {
            stream: data.stream,
            end_stream: data.end_stream,
            offset: data.offset,
            data_size: data.data.len(),
            flow_size: data.flow_size,
        }
    }
}

#[cfg(test)]
mod tests;
