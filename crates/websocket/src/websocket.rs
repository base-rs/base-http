// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! One WebSocket over a pair of bodies: the peer's frames read from an input
//! body, and this side's written to an output body.

use std::{
    fmt,
    future::{Future, poll_fn},
    pin::{Pin, pin},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use base_buffer::{Heap, Layer, OwnedBuffer, Provider};
use base_http::body::{BodyError, BufferList, End, Read, ReadableBody, WritableBody};
use base_scheduler::{Cancellation, Clock, TimeoutError};

use crate::{
    session::{self, GIVEN_COPIED},
    wire::{
        CloseCode, ControlKind, Decoder, Encoder, Event, FrameHeader, Message, MessageKind,
        ProtocolError, Role, Sendable, apply_mask, close_frame, message::Token,
    },
};

/// How a [`WebSocket`] reads, closes and keeps its connection alive.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Options {
    /// The largest message the session assembles, after which the
    /// connection fails with 1009: 16 MiB by default.
    pub message_size_limit: usize,
    /// How much a read from the input is offered: 16 KiB and 16 bytes by
    /// default, room for a 16 KiB message's frame with its header, so that it
    /// can arrive in one read.
    pub read_size: usize,
    /// Whether text is checked as UTF-8 as it arrives: on by default.
    pub text_validation: bool,
    /// How long the closing handshake waits for the peer's close, and then
    /// for the transport to end: 10 seconds by default.
    pub close_timeout: Duration,
    /// With keepalive, how long a read waits with nothing received before
    /// it sends a ping: off by default.
    pub keepalive_interval: Option<Duration>,
    /// With keepalive, how long a read waits after its ping before failing
    /// the connection with 1011: the interval by default.
    pub pong_timeout: Option<Duration>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            message_size_limit: crate::wire::DEFAULT_MESSAGE_SIZE_LIMIT,
            read_size: crate::wire::DEFAULT_READ_SIZE,
            text_validation: true,
            close_timeout: Duration::from_secs(10),
            keepalive_interval: None,
            pong_timeout: None,
        }
    }
}

// Frames written are handed to the output once this many bytes are queued,
// so that a run of small frames leaves in one vectored write.
pub(crate) const OUTGOING: usize = 64 * 1024;

// The most room any frame header takes: 10 bytes from a server, 14 masked
// from a client.
const SERVER_HEADER: usize = 10;
const CLIENT_HEADER: usize = 14;

/// Why a session ended or failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The peer violated the protocol, and the connection was failed with
    /// the error's close code.
    Protocol(ProtocolError),
    /// The input body failed.
    Input(BodyError),
    /// The output body failed.
    Output(BodyError),
    /// The input ended without a closing handshake, as RFC 6455 reports
    /// with 1006.
    Abnormal,
    /// The session has closed, so it reads and writes nothing more.
    Closed,
    /// The closing handshake did not finish within the close timeout.
    CloseTimeout,
    /// Keepalive's ping was not answered within the pong timeout, and the
    /// connection was failed with 1011.
    KeepaliveTimeout,
    /// The clock failed a timer.
    Clock(std::io::Error),
    /// The operation's cancellation was requested.
    Cancelled,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(error) => write!(formatter, "WebSocket protocol error: {error}"),
            Self::Input(_) => formatter.write_str("WebSocket input failed"),
            Self::Output(_) => formatter.write_str("WebSocket output failed"),
            Self::Abnormal => formatter.write_str("WebSocket input ended without a close"),
            Self::Closed => formatter.write_str("WebSocket is closed"),
            Self::CloseTimeout => formatter.write_str("WebSocket closing handshake timed out"),
            Self::KeepaliveTimeout => formatter.write_str("WebSocket peer stopped answering pings"),
            Self::Clock(_) => formatter.write_str("WebSocket timer failed"),
            Self::Cancelled => formatter.write_str("WebSocket operation cancelled"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Protocol(error) => Some(error),
            Self::Input(error) | Self::Output(error) => Some(error),
            Self::Clock(error) => Some(error),
            _ => None,
        }
    }
}

// The session's state of closing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Closing {
    // Neither side has sent a close.
    Open,
    // This side sent its close and waits for the peer's.
    Sent,
    // The peer's close arrived, and this side answered it, or the session
    // failed: nothing more is read or written.
    Done,
}

/// A WebSocket over an input body of the peer's bytes and an output body of
/// this side's, as `protocol-websocket`'s `Connection` is over a stream: it
/// reads messages, writes them, answers pings and runs the closing
/// handshake, the same over every HTTP version and placement.
///
/// [`read`](Self::read) returns the next message, borrowed from the
/// session's input until the next call; [`write`](Self::write) queues a
/// message's frame and [`flush`](Self::flush) hands queued frames to the
/// output, so that frames written together leave in one vectored write;
/// [`send`](Self::send) does both. A ping is answered with a pong before
/// the next read continues. [`close`](Self::close) runs the closing
/// handshake. Timeouts and keepalive use `clock`.
///
/// A read cancelled or dropped loses nothing: the decoder keeps its place in
/// the input. A write dropped over an output that keeps what it has not
/// written, as the HTTP/1 server's does, leaves the queued frames queued,
/// whatever part of them the output had taken, and they leave with the next
/// flush; a cancelled write ends the server's output instead, keeping the
/// unsent frames queued but failing later writes. A client's output abandons
/// its exchange when a started write is cancelled or dropped, leaving the
/// queue empty, and later writes fail.
pub struct WebSocket<'c, I, O, C: ?Sized> {
    pub(crate) decoder: Decoder,
    pub(crate) input: I,
    pub(crate) output: O,
    pub(crate) clock: &'c C,
    pub(crate) options: Options,
    // What the session writes, and the frames queued.
    pub(crate) out: Outgoing,
    // The payload of the latest ping, owed a pong.
    pub(crate) pong: Option<Pong>,
    pub(crate) closing: Closing,
    // Whether the output has been ended.
    pub(crate) ended: bool,
    // Whether the input has ended, so that what the decoder holds is all
    // there is.
    pub(crate) input_ended: bool,
    // The peer's violation, or the application's failure, that the session
    // failed for and lingers after.
    pub(crate) failure: Option<ProtocolError>,
}

// A ping's payload, owed a pong, and its length.
pub(crate) type Pong = ([u8; 125], u8);

// What a session writes: its encoder, the frames queued and not yet handed
// to the output, a client's mask keys, drawn from the system's random
// source in blocks, and where payload buffers come from, with room for a
// frame header.
pub(crate) struct Outgoing {
    pub(crate) encoder: Encoder,
    pub(crate) queue: BufferList,
    masks: Masks,
    provider: Layer<Heap>,
}

impl Outgoing {
    fn new(role: Role) -> Self {
        let header = match role {
            Role::Client => CLIENT_HEADER,
            Role::Server => SERVER_HEADER,
        };
        Self {
            encoder: Encoder::new(role),
            queue: BufferList::new(),
            masks: Masks::new(role),
            provider: Layer::new(Heap, header, 0, usize::MAX),
        }
    }

    // Queue `message` as one frame.
    pub(crate) fn message(&mut self, message: &impl Sendable) {
        let mask = self.masks.next();
        if let Some(key) = mask
            && let Some((kind, payload)) = message.data(Token(()))
            && payload.len() > GIVEN_COPIED
        {
            // A client's large payload is masked as it is copied into a
            // segment of its own, behind room for its header, rather than
            // into the queue's own storage, which would grow to hold it.
            let header = self.encoder.data(kind, true, payload.len(), mask);
            let mut buffer = self.buffer(payload.len());
            let tail = &mut buffer.tail_mut()[..payload.len()];
            tail.copy_from_slice(payload);
            apply_mask(tail, key, 0);
            buffer.filled(payload.len());
            self.queue_framed(&header, buffer);
        } else {
            session::write_message(&mut self.encoder, message, mask, &mut self.queue);
        }
    }

    // What a session holds while a duplex run has its own: nothing, with
    // no allocation.
    pub(crate) fn placeholder() -> Self {
        Self {
            encoder: Encoder::new(Role::Server),
            queue: BufferList::new(),
            masks: Masks { keys: None },
            provider: Layer::new(Heap, 0, 0, usize::MAX),
        }
    }

    // Queue a control frame.
    pub(crate) fn control(&mut self, message: Message<'_>) {
        let mask = self.masks.next();
        session::write_message(&mut self.encoder, &message, mask, &mut self.queue);
    }

    // Write a control frame into `target` rather than the queue, ahead of
    // what the queue holds.
    pub(crate) fn control_into(&mut self, message: Message<'_>, target: &mut BufferList) {
        let mask = self.masks.next();
        session::write_message(&mut self.encoder, &message, mask, target);
    }

    // Queue a pong with this payload.
    pub(crate) fn pong(&mut self, payload: &[u8]) {
        self.control(Message::Pong(payload));
    }

    // Queue a close frame, with `close`'s code and reason when given.
    pub(crate) fn close(&mut self, close: Option<(CloseCode, &str)>) {
        self.control(Message::Close(
            close.map(|(code, reason)| crate::wire::CloseFrame { code, reason }),
        ));
    }

    // Queue one fragment of a `kind` message.
    pub(crate) fn fragment(&mut self, kind: MessageKind, payload: &[u8], last: bool) {
        let mask = self.masks.next();
        let header = self.encoder.data(kind, last, payload.len(), mask);
        self.queue.extend(header.as_ref());
        copy_masked(payload, mask, &mut self.queue);
    }

    pub(crate) fn buffer(&self, capacity: usize) -> OwnedBuffer {
        self.provider
            .allocate(capacity)
            .expect("the heap provides every size")
    }

    // Queue `payload`, a buffer from `buffer`, as one frame of a `kind`
    // message, its header written into its room.
    pub(crate) fn framed(&mut self, kind: MessageKind, mut payload: OwnedBuffer) {
        let mask = self.masks.next();
        let header = self.encoder.data(kind, true, payload.len(), mask);
        if let Some(key) = mask {
            apply_mask(payload.data_mut(), key, 0);
        }
        self.queue_framed(&header, payload);
    }

    // Queue `payload` after `header`: a small frame is copied into the
    // queue's own storage, which costs less than a segment of its own; a
    // large one keeps its segment, with the header written into its room,
    // or before it when it has none.
    fn queue_framed(&mut self, header: &FrameHeader, mut payload: OwnedBuffer) {
        if payload.len() <= GIVEN_COPIED {
            self.queue.extend(header.as_ref());
            self.queue.extend(payload.data());
            return;
        }
        match payload.prepend(header.as_ref().len()) {
            Some(room) => room.copy_from_slice(header.as_ref()),
            None => self.queue.extend(header.as_ref()),
        }
        self.queue.push(payload);
    }
}

impl<'c, I: ReadableBody, O: WritableBody, C: Clock + ?Sized> WebSocket<'c, I, O, C> {
    /// A session for `role` reading `input` and writing `output`, after the
    /// opening handshake, with `options` and `clock`.
    pub fn new(role: Role, input: I, output: O, clock: &'c C, options: Options) -> Self {
        let decoder = Decoder::new(role)
            .with_message_size_limit(options.message_size_limit)
            .with_read_size(options.read_size)
            .with_text_validation(options.text_validation);
        Self {
            decoder,
            input,
            output,
            clock,
            options,
            out: Outgoing::new(role),
            pong: None,
            closing: Closing::Open,
            ended: false,
            input_ended: false,
            failure: None,
        }
    }

    /// Which end of the connection this is.
    pub fn role(&self) -> Role {
        self.out.encoder.role()
    }

    /// Whether the session has finished: the closing handshake completed,
    /// or the connection failed.
    pub fn is_closed(&self) -> bool {
        self.closing == Closing::Done
    }

    /// The input and output, once the session is done with them.
    pub fn into_parts(self) -> (I, O) {
        (self.input, self.output)
    }

    /// Read the next message: text, binary, a ping, which is answered before
    /// the next read continues, a pong, or the peer's close, after which the
    /// session has answered the close and ended its output, and reads
    /// nothing more. The message is borrowed from the session's input until
    /// the next call.
    ///
    /// A protocol violation fails the connection with its close code, ending
    /// the output, and returns [`Error::Protocol`]. Input that ends without
    /// a close returns [`Error::Abnormal`].
    pub async fn read(&mut self, cancellation: &Cancellation) -> Result<Message<'_>, Error> {
        self.next::<true>(cancellation).await?;
        Ok(self.decoder.message().expect("a message was found"))
    }

    /// Read the next piece of a message, or control frame, as
    /// [`Decoder::decode_event`] finds them, for messages too large to
    /// assemble, which the message size limit does not bound: what has
    /// arrived of a message since the last piece, borrowed from the
    /// session's input until the next call. Pings and the peer's close are
    /// handled as [`read`](Self::read) handles them, and the two can be
    /// mixed: a message begun with one is finished with the other.
    pub async fn read_frame(&mut self, cancellation: &Cancellation) -> Result<Event<'_>, Error> {
        self.next::<false>(cancellation).await?;
        Ok(self.decoder.event().expect("a piece was found"))
    }

    // Decode the next message, when `WHOLE`, or piece, answering a ping and
    // the peer's close, and keeping the connection alive.
    async fn next<const WHOLE: bool>(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        if self.closing == Closing::Done {
            return Err(Error::Closed);
        }
        let mut deadline = self.keepalive_deadline();
        let mut pinged = false;
        loop {
            if self.pong.is_some() {
                // The pong owed is written, and flushed, before the read
                // continues.
                self.flush(cancellation).await?;
            }
            match decode::<WHOLE>(&mut self.decoder) {
                Ok(true) => {}
                Ok(false) => {
                    if self.input_ended {
                        // The input ended without a close: RFC 6455's 1006.
                        self.closing = Closing::Done;
                        self.end_output_abruptly();
                        return Err(Error::Abnormal);
                    }
                    match self.receive(deadline, cancellation).await? {
                        Received::Data => {
                            deadline = self.keepalive_deadline();
                            pinged = false;
                        }
                        Received::Nothing => {
                            if pinged {
                                return Err(self.keepalive_failed(cancellation).await);
                            }
                            pinged = true;
                            self.ping_for_keepalive(cancellation).await?;
                            deadline = self.pong_deadline();
                        }
                    }
                    continue;
                }
                Err(error) => return Err(self.fail(error, true, cancellation).await),
            }
            match control(&self.decoder, self.closing == Closing::Open) {
                // Answered before the next frame is decoded, and not after
                // this side's close.
                Control::Ping(pong) => self.pong = Some(pong),
                // Not boxed, unlike the other closes: its future is smaller
                // than `receive`'s, which shares its room in this one.
                Control::Close(code) => self.closed_by_peer(code, cancellation).await?,
                Control::None => {}
            }
            return Ok(());
        }
    }

    /// Queue `message` as one frame, a borrowed [`Message`] or an
    /// [`OwnedMessage`](crate::wire::OwnedMessage), handing queued frames to
    /// the output, and waiting for it, once they are many; flush to hand
    /// them over sooner.
    ///
    /// # Panics
    ///
    /// When a message sent in fragments is unfinished and `message` is a data
    /// message, as [`Encoder::message`] does.
    pub async fn write(
        &mut self,
        message: &impl Sendable,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.writable()?;
        self.out.message(message);
        self.hand_over_when_full(cancellation).await
    }

    /// Queue one fragment of a `kind` message, its last when `last`. Control
    /// frames, and pongs the session owes, may be written between fragments.
    ///
    /// # Panics
    ///
    /// When a message of the other kind is unfinished.
    pub async fn write_fragment(
        &mut self,
        kind: MessageKind,
        payload: &[u8],
        last: bool,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.writable()?;
        self.out.fragment(kind, payload, last);
        self.hand_over_when_full(cancellation).await
    }

    /// A buffer for a payload of up to `capacity` bytes, with room before it
    /// for its frame's header, which [`write_buffer`](Self::write_buffer)
    /// writes there in place: write the payload into its
    /// [tail](OwnedBuffer::tail_mut) and mark it [filled](OwnedBuffer::filled).
    pub fn buffer(&self, capacity: usize) -> OwnedBuffer {
        self.out.buffer(capacity)
    }

    /// Queue `payload`, a buffer from [`buffer`](Self::buffer), as one frame
    /// of a `kind` message: its header is written into the room before it,
    /// and a client's mask applied in place, so that the payload is not
    /// copied. A buffer without room for the header is sent after a header of
    /// its own.
    ///
    /// # Panics
    ///
    /// When a message sent in fragments is unfinished.
    pub async fn write_buffer(
        &mut self,
        kind: MessageKind,
        payload: OwnedBuffer,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.writable()?;
        self.out.framed(kind, payload);
        self.hand_over_when_full(cancellation).await
    }

    /// Hand every queued frame, and a pong owed, to the output, and wait
    /// until the output has taken them.
    pub async fn flush(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        if self.closing == Closing::Open {
            self.queue_pong();
        }
        // As `hand_over` does, here rather than through its future, which
        // every flush would otherwise poll.
        if !self.out.queue.is_empty() {
            let written = self
                .output
                .write(&mut self.out.queue, None, cancellation)
                .await;
            written.map_err(|error| self.output_failed(error, cancellation))?;
        }
        self.output
            .flush(cancellation)
            .await
            .map_err(|error| self.output_failed(error, cancellation))
    }

    /// Write `message` and flush.
    pub async fn send(
        &mut self,
        message: &impl Sendable,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.write(message, cancellation).await?;
        self.flush(cancellation).await
    }

    /// Start the closing handshake with `code` and `reason`, then read,
    /// discarding data, until the peer's close arrives, and end the output,
    /// all within the close timeout. A server's side then ends; a client
    /// waits, within the same timeout, for the server to end its input, as
    /// RFC 6455 §7.1.1 prefers. A session that already sent its close, as a
    /// [duplex](Self::duplex) run's sender does, sends nothing more and
    /// finishes the handshake.
    ///
    /// # Panics
    ///
    /// When `code` cannot be sent, as [`ClosePayload::new`](crate::wire::ClosePayload::new).
    pub async fn close(
        &mut self,
        code: CloseCode,
        reason: &str,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        if self.closing == Closing::Done {
            return Err(Error::Closed);
        }
        let clock = self.clock;
        let timeout = self.options.close_timeout;
        let send = self.closing == Closing::Open;
        // The handshake is boxed: a session closes at most once, unless a
        // close is cancelled and tried again, so the futures that may close
        // it, such as `finish`'s, hold a pointer to it rather than its state.
        let closing = cold(clock.timeout(timeout, async {
            if send {
                self.send_close(Some((code, reason)), cancellation).await?;
                self.closing = Closing::Sent;
            }
            loop {
                match self.read(cancellation).await? {
                    Message::Close(_) => break,
                    _ => continue,
                }
            }
            self.wait_for_end(cancellation).await
        }));
        match closing.await {
            Ok(result) => result,
            // A timer that could not be armed ends the handshake as the
            // timeout does, but is reported as the clock's failure.
            Err(timeout) => {
                self.closing = Closing::Done;
                self.end_output_abruptly();
                Err(match timeout {
                    TimeoutError::Elapsed => Error::CloseTimeout,
                    TimeoutError::Clock(error) => Error::Clock(error.into()),
                })
            }
        }
    }

    // End the session once its application has returned: close it with
    // 1000 if the closing handshake has not begun, or fail it with 1011 if
    // the application failed; a session that sent its close finishes the
    // handshake, and one closed is left as it is, its output ended.
    pub(crate) async fn finish(&mut self, result: &Result<(), Error>, cancellation: &Cancellation) {
        match (self.closing, result) {
            (Closing::Open | Closing::Sent, Ok(())) | (Closing::Sent, Err(_)) => {
                let _ = self.close(CloseCode::NORMAL, "", cancellation).await;
            }
            (Closing::Open, Err(_)) => {
                let _ = self
                    .fail(
                        ProtocolError::new(CloseCode::INTERNAL_ERROR, "the application failed"),
                        true,
                        cancellation,
                    )
                    .await;
            }
            _ => {}
        }
        if !self.ended {
            self.end_output_abruptly();
        }
    }

    // After the closing handshake, a client waits for the server to end the
    // connection, reading and discarding anything that arrives.
    pub(crate) async fn wait_for_end(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        if self.role() == Role::Server {
            return Ok(());
        }
        self.discard(cancellation).await
    }

    // Once failed, with its output ended, linger: read and discard input
    // until the peer ends it, within the close timeout. Input left unread
    // when the connection closes makes TCP reset it, which can discard the
    // close on its way to a peer still sending, as RFC 9112 §9.6 describes
    // for HTTP/1; base-http's server lingers so for its connections, but
    // not for a switched one, whose protocol owns the input.
    pub(crate) async fn linger(&mut self, cancellation: &Cancellation) {
        if !self.input_ended {
            let clock = self.clock;
            let timeout = self.options.close_timeout;
            // Boxed, as the close is: a session lingers at most once. A
            // timer that could not be armed cuts the linger short, as the
            // timeout does.
            let _ = cold(clock.timeout(timeout, self.discard(cancellation))).await;
        }
    }

    // Read and discard input until it ends.
    async fn discard(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        let mut buffer = BufferList::new();
        loop {
            let read = self
                .input
                .read(&mut buffer, usize::MAX, cancellation)
                .await
                .map_err(|error| Error::Input(BodyError::new(error)))?;
            buffer.clear();
            if read.is_end() {
                self.input_ended = true;
                return Ok(());
            }
        }
    }

    // The peer's close arrived: answer it with its code, unless this side
    // sent its own already, and end the output.
    async fn closed_by_peer(
        &mut self,
        code: Option<CloseCode>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let answer = self.closing == Closing::Open;
        self.closing = Closing::Done;
        self.pong = None;
        if answer {
            // RFC 6455 §5.5.1: the endpoint typically echoes the code it
            // received.
            self.send_close(code.map(|code| (code, "")), cancellation)
                .await?;
        }
        self.end_output(cancellation).await
    }

    // Write a close frame after what is queued and hand everything over.
    async fn send_close(
        &mut self,
        close: Option<(CloseCode, &str)>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.queue_pong();
        self.out.close(close);
        self.flush(cancellation).await
    }

    // Fail the connection for the peer's violation: send the close code for
    // it and end the output, without waiting for the peer's close, within
    // the close timeout, then, when `lingers`, linger for a peer that may
    // still be sending.
    async fn fail(
        &mut self,
        error: ProtocolError,
        lingers: bool,
        cancellation: &Cancellation,
    ) -> Error {
        debug_assert_ne!(self.closing, Closing::Done, "only an open session fails");
        // A session that sent its close sends nothing after it.
        let answer = self.closing == Closing::Open;
        self.closing = Closing::Done;
        self.pong = None;
        let clock = self.clock;
        let timeout = self.options.close_timeout;
        // Boxed, as the close is: a session fails at most once, so `read`'s
        // future, which may fail it, holds a pointer to the failure rather
        // than its state.
        let failing = cold(clock.timeout(timeout, async {
            if answer {
                self.out.close(Some((error.code(), error.reason())));
            }
            self.end_output(cancellation).await
        }));
        // A timer that could not be armed ends the output abruptly, as the
        // timeout does.
        if matches!(failing.await, Ok(Ok(()))) {
            if lingers {
                self.failure = Some(error);
                self.linger(cancellation).await;
            }
        } else {
            self.end_output_abruptly();
        }
        Error::Protocol(error)
    }

    // Keepalive's ping went unanswered: fail with 1011.
    async fn keepalive_failed(&mut self, cancellation: &Cancellation) -> Error {
        let _ = self
            .fail(
                ProtocolError::new(CloseCode::INTERNAL_ERROR, "keepalive timed out"),
                false,
                cancellation,
            )
            .await;
        Error::KeepaliveTimeout
    }

    async fn ping_for_keepalive(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        self.out.control(Message::Ping(b""));
        self.flush(cancellation).await
    }

    // Queue the pong owed, if any. Every flush calls it, as each message sent
    // does, and almost always none is owed, so it is encoded from where it is
    // owed: taking it moved the whole payload on every flush.
    fn queue_pong(&mut self) {
        if let Some((payload, length)) = &self.pong {
            self.out.pong(&payload[..usize::from(*length)]);
            self.pong = None;
        }
    }

    // Read once from the input into the decoder, or wait until `deadline`
    // for keepalive, reporting whether anything arrived.
    async fn receive(
        &mut self,
        deadline: Option<Instant>,
        cancellation: &Cancellation,
    ) -> Result<Received, Error> {
        match receive(
            &mut self.decoder,
            &mut self.input,
            self.clock,
            deadline,
            cancellation,
        )
        .await
        {
            Ok(Some(read)) => {
                self.input_ended = read.is_end();
                Ok(Received::Data)
            }
            Ok(None) => Ok(Received::Nothing),
            Err(error @ Error::Input(_)) => {
                self.closing = Closing::Done;
                self.end_output_abruptly();
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    fn keepalive_deadline(&self) -> Option<Instant> {
        let interval = self.options.keepalive_interval?;
        self.clock.now().checked_add(interval)
    }

    // Keepalive pings only with an interval, which bounds the pong unless
    // a pong timeout is set.
    fn pong_deadline(&self) -> Option<Instant> {
        self.options
            .pong_timeout
            .or(self.options.keepalive_interval)
            .and_then(|timeout| self.clock.now().checked_add(timeout))
    }

    fn writable(&self) -> Result<(), Error> {
        if self.closing == Closing::Open {
            Ok(())
        } else {
            Err(Error::Closed)
        }
    }

    async fn hand_over_when_full(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        if self.out.queue.len() >= OUTGOING {
            self.hand_over(cancellation).await?;
        }
        Ok(())
    }

    // Hand the queued frames to the output, which takes them from the queue
    // as it writes them: over an output that keeps what it has not written,
    // a write dropped leaves the rest queued, in order, and a write cancelled
    // leaves them queued but ends the output; a client's output abandons its
    // exchange on a started write cancelled or dropped, leaving the queue
    // empty. `flush` does the same itself, without this future.
    async fn hand_over(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        debug_assert!(
            !self.out.queue.is_empty(),
            "only frames queued are handed over"
        );
        let written = self
            .output
            .write(&mut self.out.queue, None, cancellation)
            .await;
        written.map_err(|error| self.output_failed(error, cancellation))
    }

    // End the output after the queued frames: once, since the session is
    // done once it has.
    async fn end_output(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        debug_assert!(!self.ended, "the output ends once");
        let written = self
            .output
            .write(&mut self.out.queue, Some(End::default()), cancellation)
            .await;
        written.map_err(|error| self.output_failed(error, cancellation))?;
        self.ended = true;
        self.output
            .flush(cancellation)
            .await
            .map_err(|error| self.output_failed(error, cancellation))
    }

    pub(crate) fn end_output_abruptly(&mut self) {
        if !self.ended {
            self.ended = true;
            self.out.queue.clear();
            self.output.abort();
        }
    }

    fn output_failed(&mut self, error: O::Error, cancellation: &Cancellation) -> Error {
        if cancellation.is_cancelled() {
            return Error::Cancelled;
        }
        self.closing = Closing::Done;
        self.end_output_abruptly();
        Error::Output(BodyError::new(error))
    }
}

impl<I, O, C: ?Sized> fmt::Debug for WebSocket<'_, I, O, C> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WebSocket")
            .field("role", &self.out.encoder.role())
            .field("closing", &self.closing)
            .finish_non_exhaustive()
    }
}

// Decode the next message, when `WHOLE`, or piece.
#[inline]
pub(crate) fn decode<const WHOLE: bool>(decoder: &mut Decoder) -> Result<bool, ProtocolError> {
    if WHOLE {
        decoder.decode_message()
    } else {
        decoder.decode_event()
    }
}

// What a control frame found asks of the session.
pub(crate) enum Control {
    // A ping, answered with this pong: only while the session is open.
    Ping(Pong),
    // The peer's close, with its code.
    Close(Option<CloseCode>),
    None,
}

// What the decoder found asks of the session, which is `open` until it
// sends its close.
#[inline]
pub(crate) fn control(decoder: &Decoder, open: bool) -> Control {
    match decoder.found_control() {
        Some((ControlKind::Ping, payload)) if open => Control::Ping(pong(payload)),
        Some((ControlKind::Close, payload)) => {
            Control::Close(close_frame(payload).map(|frame| frame.code))
        }
        _ => Control::None,
    }
}

// A ping's payload, copied to be answered.
fn pong(payload: &[u8]) -> Pong {
    let mut copy = [0; 125];
    copy[..payload.len()].copy_from_slice(payload);
    (copy, payload.len() as u8)
}

// What a receive found.
enum Received {
    Data,
    Nothing,
}

// Read once from `input` into `decoder`, or wait until `deadline` for
// keepalive: the read, or `None` when the deadline passed first. A failed
// input is [`Error::Input`], unless the read was cancelled.
pub(crate) async fn receive<I: ReadableBody, C: Clock + ?Sized>(
    decoder: &mut Decoder,
    input: &mut I,
    clock: &C,
    deadline: Option<Instant>,
    cancellation: &Cancellation,
) -> Result<Option<Read>, Error> {
    let reading = pin!(session::read(decoder, input, cancellation));
    let read = match deadline {
        None => reading.await,
        Some(deadline) => {
            let mut reading = reading;
            let mut sleeping = pin!(clock.sleep_until(deadline, cancellation));
            let read = poll_fn(|context| {
                if let Poll::Ready(read) = reading.as_mut().poll(context) {
                    return Poll::Ready(Ok(Some(read)));
                }
                match sleeping.as_mut().poll(context) {
                    Poll::Ready(Ok(())) => Poll::Ready(Ok(None)),
                    Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
                    Poll::Pending => Poll::Pending,
                }
            })
            .await
            .map_err(|error| {
                if cancellation.is_cancelled() {
                    Error::Cancelled
                } else {
                    Error::Clock(error.into())
                }
            })?;
            match read {
                Some(read) => read,
                None => return Ok(None),
            }
        }
    };
    match read {
        Ok(read) => Ok(Some(read)),
        Err(_) if cancellation.is_cancelled() => Err(Error::Cancelled),
        Err(error) => Err(Error::Input(BodyError::new(error))),
    }
}

// A cold path's future, boxed, so that the futures of the paths that may
// take it hold a pointer rather than its state, and polled out of line, so
// that their code does not grow with it.
#[must_use = "futures do nothing unless polled"]
pub(crate) struct Cold<F>(Pin<Box<F>>);

#[cold]
#[inline(never)]
pub(crate) fn cold<F: Future>(future: F) -> Cold<F> {
    Cold(Box::pin(future))
}

impl<F: Future> Future for Cold<F> {
    type Output = F::Output;

    #[inline(never)]
    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        self.0.as_mut().poll(context)
    }
}

// Copy `payload` after what `buffer` holds, masked with `mask` when given.
fn copy_masked(payload: &[u8], mask: Option<[u8; 4]>, buffer: &mut BufferList) {
    match mask {
        None => buffer.extend(payload),
        Some(key) => {
            let own = buffer.own_mut();
            let start = own.len();
            own.extend(payload);
            apply_mask(&mut own.data_mut()[start..], key, 0);
        }
    }
}

// A client's mask keys: each frame's from the system's random source, drawn
// in blocks so that a frame costs no system call, as RFC 6455 §5.3 requires
// of keys, which must be unpredictable. A server masks nothing.
struct Masks {
    keys: Option<Box<([u8; KEYS * 4], usize)>>,
}

const KEYS: usize = 64;

impl Masks {
    fn new(role: Role) -> Self {
        Self {
            keys: (role == Role::Client).then(|| Box::new(([0; KEYS * 4], KEYS))),
        }
    }

    #[inline]
    fn next(&mut self) -> Option<[u8; 4]> {
        let keys = self.keys.as_mut()?;
        if keys.1 == KEYS {
            getrandom::fill(&mut keys.0).expect("the system's random source is available");
            keys.1 = 0;
        }
        let index = keys.1 * 4;
        keys.1 += 1;
        Some(keys.0[index..index + 4].try_into().unwrap())
    }
}
