// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Drives a [`Connection`] over a transport. A [`Driver`] is the
//! connection's state, shared between the futures that use it, all polled
//! within one connection's future:
//!
//! - [`read`](Driver::read) reads the transport, processes what arrives and
//!   meets the connection's deadlines;
//! - [`write`](Driver::write) writes the connection's output, returning the
//!   credit of data the application has read;
//! - each stream's exchange sends its messages, such as a server's
//!   [`send_response`](Driver::send_response).
//!
//! Received data waits in each stream's queue until its [`IncomingBody`]
//! reads it, so a stream whose consumer is slow never parks the reader:
//! the peer's flow-control windows bound what waits. Output is written in
//! turns: the writer takes everything queued, and senders of data wait
//! while a turn's worth is already queued, each sending one frame before
//! letting others send theirs.

mod body;
mod client;
mod send;
#[cfg(test)]
mod tests;

pub use body::IncomingBody;
pub use client::Answer;

use crate::{
    Connection, ConnectionError, ErrorCode, Event, Options, Role, SendError, frame::StreamId,
    stream_map::StreamMap,
};
use base_buffer::{BufferList, StreamBuffer};
use base_endpoint::stream::{ReadableStream, WritableStream};
use base_http::{
    Request, ResponseMetadata,
    body::{BodyError, SharedBuffer},
};
use base_scheduler::{Cancellation, Clock, OperationError};
use body::{Inbox, Notes, Signal, lock};
use std::{
    collections::VecDeque,
    fmt,
    future::{Future, poll_fn},
    io::{self, IoSlice},
    pin::pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll, Waker},
    time::Instant,
};

/// Output queued for the transport beyond which senders of data wait.
const OUTPUT_SIZE_LIMIT: usize = 64 << 10;

/// The most slices one vectored write gathers.
const SLICE_COUNT: usize = 64;

/// Why a stream or the connection cannot go on.
#[derive(Clone, Debug)]
pub enum Error {
    /// This endpoint failed the connection, sending GOAWAY with the error.
    Protocol(ConnectionError),
    /// The peer ended the connection with GOAWAY and an error code.
    GoAway(ErrorCode),
    /// The stream was reset: by the peer when `remote`.
    Reset {
        code: ErrorCode,
        remote: bool,
    },
    /// The message cannot be sent.
    Send(SendError),
    /// The outgoing body failed, so the stream was reset.
    Body(BodyError),
    /// The transport failed.
    Io(Arc<io::Error>),
    /// The connection ended first: the peer closed it, or it was stopped.
    Closed,
    Cancelled,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(error) => error.fmt(formatter),
            Self::GoAway(code) => write!(formatter, "HTTP/2 peer went away with {code:?}"),
            Self::Reset { code, remote: true } => {
                write!(formatter, "HTTP/2 stream reset by the peer with {code:?}")
            }
            Self::Reset {
                code,
                remote: false,
            } => {
                write!(formatter, "HTTP/2 stream reset with {code:?}")
            }
            Self::Send(error) => error.fmt(formatter),
            Self::Body(_) => formatter.write_str("HTTP/2 outgoing body failed"),
            Self::Io(_) => formatter.write_str("HTTP/2 connection I/O failed"),
            Self::Closed => formatter.write_str("HTTP/2 connection closed"),
            Self::Cancelled => formatter.write_str("HTTP/2 operation cancelled"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Body(error) => Some(error),
            Self::Io(error) => Some(&**error),
            _ => None,
        }
    }
}

impl Error {
    /// Whether the peer refused the stream before processing it, so that its
    /// request may be retried (RFC 9113 §8.7): reset with `REFUSED_STREAM`,
    /// as streams above a GOAWAY's last are.
    pub fn is_refused(&self) -> bool {
        matches!(self, Self::Reset { code, .. } if *code == ErrorCode::REFUSED_STREAM)
    }
}

impl From<SendError> for Error {
    fn from(error: SendError) -> Self {
        Self::Send(error)
    }
}

/// A request a server received, for its exchange.
pub struct Incoming {
    pub stream: StreamId,
    pub request: Request<IncomingBody>,
    /// Cancelled when the stream is reset or the connection ends, and by
    /// the driver's own cancellation.
    pub cancellation: Cancellation,
}

impl fmt::Debug for Incoming {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Incoming")
            .field("stream", &self.stream)
            .field("request", &self.request)
            .finish_non_exhaustive()
    }
}

/// The connection and its streams, shared by the futures that drive it.
#[derive(Clone)]
pub struct Driver {
    shared: Arc<Shared>,
}

impl fmt::Debug for Driver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Driver").finish_non_exhaustive()
    }
}

struct Shared {
    state: Mutex<State>,
    signal: Arc<Signal>,
    cancellation: Cancellation,
}

/// Why the connection ended.
#[derive(Clone, Copy, Debug)]
enum Ended {
    /// The connection completed, or the peer closed its input.
    Closed,
    Failed(ConnectionError),
    GoAway(ErrorCode),
    /// The transport failed, or the driver was stopped.
    Stopped,
}

impl Ended {
    fn error(self) -> Error {
        match self {
            Self::Failed(error) => Error::Protocol(error),
            Self::GoAway(code) => Error::GoAway(code),
            Self::Closed | Self::Stopped => Error::Closed,
        }
    }
}

struct State {
    connection: Connection,
    streams: StreamMap<Entry>,
    // A server's requests, until accepted.
    accepted: VecDeque<StreamId>,
    accept_waker: Option<Waker>,
    reader_waker: Option<Waker>,
    // The writer's waker, set when it finds nothing to write. What changes
    // under this state wakes it here; bodies wake it through the signal.
    writer_waker: Option<Waker>,
    // Senders waiting for queued output to be taken.
    room: Vec<Waker>,
    // A client's openers and admission, waiting for what it may open to
    // change.
    capacity: Vec<Waker>,
    ended: Option<Ended>,
}

/// A stream the application knows of.
struct Entry {
    queue: Inbox,
    heads: Heads,
    sender: Option<Waker>,
    receiver: Option<Waker>,
    reset: Option<(ErrorCode, bool)>,
    // Whether the stream's exchange still runs.
    sending: bool,
    // Whether a client still awaits the stream's final response.
    receiving: bool,
    // Whether a client's stream received its final response's head.
    answered: bool,
    cancellation: Cancellation,
}

// The heads a stream's peer sent, until taken. A server's streams have
// only a request, and a client's only responses, so an entry holds only
// the larger of the two.
enum Heads {
    // A server's request, until accepted.
    Request(Option<base_http::RequestMetadata>),
    // A client's interim responses, then its final one.
    Responses {
        interim: VecDeque<ResponseMetadata>,
        response: Option<ResponseMetadata>,
    },
}

impl Heads {
    fn responses() -> Self {
        Self::Responses {
            interim: VecDeque::new(),
            response: None,
        }
    }
}

impl Entry {
    fn new(queue: Inbox, heads: Heads, cancellation: Cancellation) -> Self {
        Self {
            queue,
            heads,
            sender: None,
            receiver: None,
            reset: None,
            answered: false,
            sending: true,
            receiving: false,
            cancellation,
        }
    }

    // The responses a client's stream has received, until taken.
    fn responses(
        &mut self,
    ) -> (
        &mut VecDeque<ResponseMetadata>,
        &mut Option<ResponseMetadata>,
    ) {
        match &mut self.heads {
            Heads::Responses { interim, response } => (interim, response),
            Heads::Request(_) => unreachable!("only a client receives responses"),
        }
    }

    // Wake the stream's sender and its receiver, which a change of its
    // state concerns.
    fn wake(&mut self) {
        wake(&mut self.sender);
        wake(&mut self.receiver);
    }
}

impl Driver {
    /// A driver of a new connection, its preface queued. Streams'
    /// cancellations are children of `cancellation`.
    pub fn new(role: Role, options: Options, now: Instant, cancellation: &Cancellation) -> Self {
        Self {
            shared: Arc::new(Shared {
                state: Mutex::new(State {
                    connection: Connection::new(role, options, now),
                    streams: StreamMap::default(),
                    accepted: VecDeque::new(),
                    accept_waker: None,
                    reader_waker: None,
                    writer_waker: None,
                    room: Vec::new(),
                    capacity: Vec::new(),
                    ended: None,
                }),
                signal: Arc::default(),
                cancellation: cancellation.clone(),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        lock(&self.shared.state)
    }

    /// Read and process input until the connection ends, meeting its
    /// deadlines with `clock`. `input` may hold bytes already read, such as
    /// those preface detection inspected. Ends at the peer's end of input,
    /// or once the connection has ended otherwise.
    pub async fn read<R: ReadableStream, C: Clock>(
        &self,
        reader: &mut R,
        input: &mut StreamBuffer,
        clock: &C,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        enum Step {
            Ended,
            Expired,
            Read(Result<usize, OperationError>),
        }
        if !input.is_empty() {
            self.receive(input, clock.now())?;
        }
        let never = Cancellation::never();
        let mut armed = None;
        let mut timer = pin!(clock.sleep_until(clock.now(), &never));
        loop {
            let step = {
                let mut read = pin!(input.read_from(usize::MAX, async |spare| {
                    reader.read_into(spare, cancellation).await
                }));
                poll_fn(|context| {
                    let deadline = {
                        let mut state = self.lock();
                        if state.ended.is_some() {
                            return Poll::Ready(Step::Ended);
                        }
                        set_waker(&mut state.reader_waker, context);
                        state.connection.deadline()
                    };
                    if deadline != armed {
                        armed = deadline;
                        if let Some(deadline) = deadline {
                            timer.set(clock.sleep_until(deadline, &never));
                        }
                    }
                    if armed.is_some() && timer.as_mut().poll(context).is_ready() {
                        armed = None;
                        return Poll::Ready(Step::Expired);
                    }
                    read.as_mut().poll(context).map(Step::Read)
                })
                .await
            };
            match step {
                Step::Ended => return Ok(()),
                Step::Expired => {
                    let mut state = self.lock();
                    let result = state.connection.expire(clock.now());
                    self.settle(&mut state, result)?;
                }
                Step::Read(Ok(0)) => {
                    self.end(&mut self.lock(), Ended::Closed);
                    return Ok(());
                }
                Step::Read(Ok(_)) => self.receive(input, clock.now())?,
                Step::Read(Err(error)) => {
                    self.end(&mut self.lock(), Ended::Stopped);
                    return Err(match error {
                        OperationError::Cancelled(_) => Error::Cancelled,
                        OperationError::Io(error) => Error::Io(Arc::new(error)),
                    });
                }
            }
        }
    }

    fn receive(&self, input: &mut StreamBuffer, now: Instant) -> Result<(), Error> {
        let mut state = self.lock();
        let result = state.connection.receive(input, now);
        self.settle(&mut state, result)
    }

    // Dispatch the connection's events, and end it on its error.
    fn settle(&self, state: &mut State, result: Result<(), ConnectionError>) -> Result<(), Error> {
        self.dispatch(state);
        // Settings, closed streams and GOAWAY change what a client may open.
        client::wake_all(&mut state.capacity);
        state.wake_writer();
        if let Err(error) = result {
            self.end(state, Ended::Failed(error));
            return Err(Error::Protocol(error));
        }
        Ok(())
    }

    fn dispatch(&self, state: &mut State) {
        while let Some(event) = state.connection.poll_event() {
            match event {
                Event::Request {
                    stream,
                    head,
                    end_stream,
                } => {
                    let queue = Inbox::new(stream, self.shared.signal.clone(), end_stream);
                    let cancellation = self.shared.cancellation.child();
                    // The head is written where the entry is kept, so that
                    // it moves once from the event.
                    let entry = state.streams.insert_with(stream, || {
                        Entry::new(queue, Heads::Request(None), cancellation)
                    });
                    entry.heads = Heads::Request(Some(head));
                    state.accepted.push_back(stream);
                    wake(&mut state.accept_waker);
                }
                Event::Data {
                    stream,
                    data,
                    end_stream,
                } => self.deliver(state, stream, data, end_stream),
                Event::Trailers { stream, fields } => {
                    if let Some(entry) = state.streams.get(&stream) {
                        entry.queue.end(Some(fields));
                        state.retire(stream);
                    }
                }
                Event::Interim { stream, head } => {
                    if let Some(entry) = state.streams.get_mut(&stream) {
                        entry.responses().0.push_back(head);
                        wake(&mut entry.receiver);
                    }
                }
                Event::Response {
                    stream,
                    head,
                    end_stream,
                } => {
                    if let Some(entry) = state.streams.get_mut(&stream) {
                        *entry.responses().1 = Some(head);
                        entry.answered = true;
                        if end_stream {
                            entry.queue.end(None);
                        }
                        wake(&mut entry.receiver);
                    }
                }
                Event::Reset {
                    stream,
                    code,
                    remote,
                    ..
                } => {
                    if let Some(entry) = state.streams.get_mut(&stream) {
                        // A server that answered may ask its client to stop
                        // sending the request without error, which the
                        // client must not discard the response for (RFC
                        // 9113 §8.1). So the stream only sends no more, and
                        // a send is refused as `Send(Closed)`; the response
                        // stays, and a body cut short still fails.
                        if !(remote && code == ErrorCode::NO_ERROR && entry.answered) {
                            entry.reset = Some((code, remote));
                        }
                        entry.queue.fail(&Error::Reset { code, remote });
                        entry.cancellation.cancel();
                        entry.wake();
                        state.retire(stream);
                    }
                }
                Event::WindowUpdate { stream } if stream.is_zero() => state.wake_senders(),
                Event::WindowUpdate { stream } => {
                    if let Some(entry) = state.streams.get_mut(&stream) {
                        entry.wake();
                    }
                }
                // A change of window or frame size reaches every sender.
                Event::Settings => state.wake_senders(),
                Event::GoAway { code, .. } if code != ErrorCode::NO_ERROR => {
                    self.end(state, Ended::GoAway(code));
                }
                Event::GoAway { .. } => wake(&mut state.accept_waker),
                Event::Pong { .. } => {}
            }
        }
    }

    fn deliver(&self, state: &mut State, id: StreamId, data: SharedBuffer, end_stream: bool) {
        let size = data.len();
        match state.streams.get(&id) {
            Some(entry) if entry.queue.push(data, end_stream) => {
                if end_stream {
                    state.retire(id);
                }
            }
            // Nobody reads it: the connection's credit returns at once,
            // and the stream's never, as for any abandoned input, so that
            // its sender stalls.
            _ => state.connection.release(StreamId::ZERO, size),
        }
    }

    // End the connection, failing its streams.
    fn end(&self, state: &mut State, ended: Ended) {
        if state.ended.is_some() {
            return;
        }
        state.ended = Some(ended);
        let error = ended.error();
        for entry in state.streams.values_mut() {
            entry.queue.fail(&error);
            entry.cancellation.cancel();
            entry.wake();
        }
        wake(&mut state.accept_waker);
        wake(&mut state.reader_waker);
        client::wake_all(&mut state.capacity);
        state.room.drain(..).for_each(Waker::wake);
        state.wake_writer();
    }

    /// Write the connection's output until the connection has ended and its
    /// last output is written, such as its GOAWAY.
    pub async fn write<W: WritableStream>(
        &self,
        writer: &mut W,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let mut list = BufferList::new();
        let mut notes = Notes::default();
        loop {
            let finished = poll_fn(|context| {
                self.shared.signal.take(context, &mut notes);
                let mut state = self.lock();
                state.note(&mut notes);
                let output = state.connection.output();
                if !output.is_empty() {
                    std::mem::swap(output, &mut list);
                    state.room.drain(..).for_each(Waker::wake);
                    return Poll::Ready(false);
                }
                if state.is_finished() {
                    self.end(&mut state, Ended::Closed);
                    return Poll::Ready(true);
                }
                set_waker(&mut state.writer_waker, context);
                Poll::Pending
            })
            .await;
            if finished {
                return Ok(());
            }
            if let Err(error) = write_all(writer, &mut list, cancellation).await {
                self.end(&mut self.lock(), Ended::Stopped);
                return Err(error);
            }
        }
    }

    /// The next request, on a server; `None` once the connection has ended.
    pub fn poll_accept(&self, context: &mut Context<'_>) -> Poll<Option<Incoming>> {
        let mut state = self.lock();
        while let Some(id) = state.accepted.pop_front() {
            let Some(entry) = state.streams.get_mut(&id) else {
                continue;
            };
            let Heads::Request(request) = &mut entry.heads else {
                unreachable!("only a server accepts requests");
            };
            let head = request.take().expect("a request is accepted once");
            let size = head.content_length.or_else(|| entry.queue.ended_size());
            let body = IncomingBody::new(entry.queue.clone(), size);
            return Poll::Ready(Some(Incoming {
                stream: id,
                request: Request::from_parts(head, body),
                cancellation: entry.cancellation.clone(),
            }));
        }
        if state.ended.is_some() {
            return Poll::Ready(None);
        }
        set_waker(&mut state.accept_waker, context);
        Poll::Pending
    }

    /// Begin graceful shutdown, as [`Connection::drain`] describes. The
    /// connection ends once its streams have completed.
    pub fn drain(&self, now: Instant) {
        let mut state = self.lock();
        state.connection.drain(now);
        // The drain's deadline, for the reader's timer.
        wake(&mut state.reader_waker);
        state.wake_writer();
    }

    /// Whether the connection is shutting down or has ended.
    pub fn is_draining(&self) -> bool {
        let state = self.lock();
        state.ended.is_some() || state.connection.is_draining()
    }

    /// Stop at once: reset the open streams the driver knows of, and end
    /// the connection, which ends the rest.
    pub fn stop(&self) {
        let mut state = self.lock();
        let ids: Vec<StreamId> = state.streams.keys().copied().collect();
        for id in ids {
            state.connection.cancel(id, ErrorCode::CANCEL);
        }
        self.end(&mut state, Ended::Stopped);
    }

    /// The connection's error, when it failed.
    pub fn error(&self) -> Option<Error> {
        match self.lock().ended? {
            Ended::Closed => None,
            ended => Some(ended.error()),
        }
    }

    /// Send an interim response on a server's stream.
    pub fn send_interim(&self, id: StreamId, head: &ResponseMetadata) -> Result<(), Error> {
        let mut state = self.lock();
        state.check(id)?;
        state.connection.respond(id, head, None, false)?;
        state.wake_writer();
        Ok(())
    }

    /// End a stream's exchange: one whose message is unfinished is reset
    /// with `CANCEL`. A stream the driver has no entry for, forgotten or
    /// with its request not yet arrived whole, is left alone.
    pub fn finish(&self, id: StreamId) {
        let mut state = self.lock();
        if state.streams.get(&id).is_none() {
            return;
        }
        if state.connection.is_sending(id) {
            self.reset(&mut state, id, ErrorCode::CANCEL);
        }
        let entry = state
            .streams
            .get_mut(&id)
            .expect("a reset keeps the stream's entry");
        entry.sending = false;
        state.retire(id);
        client::wake_all(&mut state.capacity);
        state.wake_writer();
    }

    // Reset a stream for this endpoint's reasons, failing its input, whose
    // reader learns of it.
    fn reset(&self, state: &mut State, id: StreamId, code: ErrorCode) {
        state.connection.cancel(id, code);
        if let Some(entry) = state.streams.get_mut(&id)
            && entry.reset.is_none()
        {
            entry.reset = Some((code, false));
            entry.queue.fail(&Error::Reset {
                code,
                remote: false,
            });
            entry.cancellation.cancel();
            entry.wake();
        }
    }
}

impl State {
    // Wake the writer to write what changed under this state.
    fn wake_writer(&mut self) {
        wake(&mut self.writer_waker);
    }

    fn wake_senders(&mut self) {
        self.streams.values_mut().for_each(Entry::wake);
    }

    // Return credit and abandon input as bodies noted.
    fn note(&mut self, notes: &mut Notes) {
        for (id, size) in notes.credit.drain(..) {
            self.connection.release(id, size);
        }
        for id in notes.abandoned.drain(..) {
            let sending = self.connection.is_sending(id);
            self.connection.abandon(id);
            // A client's abandoned input resets a stream that still sends,
            // which its sender learns of as a reset, not as a stream that
            // only sends no more.
            if sending
                && !self.connection.is_sending(id)
                && let Some(entry) = self.streams.get_mut(&id)
            {
                entry.reset.get_or_insert((ErrorCode::CANCEL, false));
                entry.cancellation.cancel();
                entry.wake();
            }
            self.retire(id);
            client::wake_all(&mut self.capacity);
        }
    }

    // Forget a stream once its exchange is done and no more input will come.
    fn retire(&mut self, id: StreamId) {
        if self
            .streams
            .get(&id)
            .is_some_and(|entry| !entry.sending && !entry.receiving && entry.queue.is_done())
        {
            self.streams.discard(&id);
            // The last stream's end may finish the connection.
            if self.is_finished() {
                self.wake_writer();
            }
        }
    }

    // Whether the connection is complete: ended, or gone away with nothing
    // left open.
    fn is_finished(&self) -> bool {
        self.ended.is_some()
            || (self.streams.is_empty()
                && self.connection.is_idle()
                && (self.connection.is_gone() || self.connection.has_gone_away()))
    }

    // The error that stops `id` from sending, if any.
    fn check(&self, id: StreamId) -> Result<(), Error> {
        if let Some(ended) = self.ended {
            return Err(ended.error());
        }
        // A stream without an entry is one this driver has forgotten, or
        // one whose request has not yet arrived whole.
        match self.streams.get(&id) {
            None => Err(Error::Send(SendError::Closed)),
            Some(Entry {
                reset: Some((code, remote)),
                ..
            }) => Err(Error::Reset {
                code: *code,
                remote: *remote,
            }),
            Some(_) if !self.connection.is_sending(id) => Err(Error::Send(SendError::Closed)),
            Some(_) => Ok(()),
        }
    }
}

fn set_waker(slot: &mut Option<Waker>, context: &Context<'_>) {
    match slot {
        Some(waker) if waker.will_wake(context.waker()) => {}
        _ => *slot = Some(context.waker().clone()),
    }
}

fn wake(slot: &mut Option<Waker>) {
    if let Some(waker) = slot.take() {
        waker.wake();
    }
}

async fn write_all<W: WritableStream>(
    writer: &mut W,
    list: &mut BufferList,
    cancellation: &Cancellation,
) -> Result<(), Error> {
    let failed = |error: OperationError| match error {
        OperationError::Cancelled(_) => Error::Cancelled,
        OperationError::Io(error) => Error::Io(Arc::new(error)),
    };
    while !list.is_empty() {
        let mut slices = [IoSlice::new(&[]); SLICE_COUNT];
        let count = list.fill_io_slices(&mut slices);
        let written = writer
            .write_vectored(&slices[..count], cancellation)
            .await
            .map_err(failed)?;
        if written == 0 {
            return Err(Error::Io(Arc::new(io::ErrorKind::WriteZero.into())));
        }
        list.advance(written);
    }
    list.clear();
    writer.flush(cancellation).await.map_err(failed)
}
