// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A session run full duplex, as `Live`'s page runs: a writer owns the
//! output and drains a bounded queue of frames, and the application reads
//! and sends at once, its sends waiting while the queue is full. Pongs and
//! keepalive's pings take a priority slot beside the queue, which the
//! writer sends first, so that a read never waits for room. These are
//! futures joined in the caller's task, so that reads continue while a write
//! waits, and only the writer touches the output.
//!
//! The futures share their state behind one lock, which only one of them
//! takes at a time unless the application hands its reader or sender to
//! another task. A change one makes while the run is being polled only
//! marks the state changed, and the run polls its futures again, so that a
//! send wakes no task; a change made from another task wakes the run's.

use std::{
    future::poll_fn,
    mem,
    pin::{Pin, pin},
    sync::{Mutex, MutexGuard, PoisonError},
    task::{Context, Poll, Waker},
    time::Instant,
};

use base_buffer::OwnedBuffer;
use base_http::body::{BodyError, BufferList, End, ReadableBody, WritableBody};
use base_scheduler::{Cancellation, Clock, TimeoutError, budget};
use event_listener::EventListener;

use crate::{
    websocket::{
        Closing, Control, Error, OUTGOING, Options, Outgoing, Pong, WebSocket, cold, control,
        decode, receive,
    },
    wire::{CloseCode, Decoder, Event, Message, MessageKind, ProtocolError, Role, Sendable},
};

// The queue accepts frames while it holds fewer than this many, and fewer
// bytes than `OUTGOING`, so that a larger frame is accepted alone.
const FRAMES: usize = 32;

impl<I: ReadableBody, O: WritableBody, C: Clock + ?Sized> WebSocket<'_, I, O, C> {
    /// Run the session full duplex while `application` runs: it is given a
    /// [`Reader`], which reads messages, and a [`Sender`], which sends them
    /// through a bounded queue that the session's writer drains into the
    /// output, so that the application can read while a send waits for
    /// room. Each ping read is answered, in turn, before queued data: a read
    /// that finds a ping while the last pong waits for the writer waits
    /// with it, and one cancelled while it waits still owes its pong, which
    /// the next read hands over first. The reader keeps the session alive, as [`read`](Self::read)
    /// does. A failure for the peer's violation sends its close after what
    /// is queued and lingers, as [`read`](Self::read)'s does.
    ///
    /// The run ends once `application` has returned and the writer has
    /// handed over what it queued, within the close timeout when the session
    /// is closing. The session is then unsplit again: one still open can be
    /// read, written and closed as before, and one whose sender sent a close
    /// finishes the handshake with [`close`](Self::close). A client whose
    /// run finished the handshake it started waits, within the close
    /// timeout, for the server to end its input.
    ///
    /// The run returns `application`'s result, or the output's failure,
    /// which ends the session without a close. Dropping the run while its
    /// writer has part of a frame in the output ends the session the same
    /// way; otherwise frames queued and not yet written stay queued.
    pub async fn duplex<R>(
        &mut self,
        application: impl AsyncFnOnce(&mut Reader<'_, I, C>, &Sender<'_>) -> Result<R, Error>,
        cancellation: &Cancellation,
    ) -> Result<R, Error> {
        if self.closing == Closing::Done {
            return Err(Error::Closed);
        }
        let role = self.role();
        let clock = self.clock;
        let timeout = self.options.close_timeout;
        let shared = Shared {
            state: Mutex::new(State::new(
                mem::replace(&mut self.out, Outgoing::placeholder()),
                self.pong.take(),
                self.closing,
            )),
            remote: event_listener::Event::new(),
        };
        let (application, written, finished) = {
            let _restore = Restore {
                shared: &shared,
                out: &mut self.out,
                pong: &mut self.pong,
                closing: &mut self.closing,
                ended: &mut self.ended,
                failure: &mut self.failure,
            };
            let mut reader = Reader {
                decoder: &mut self.decoder,
                input: &mut self.input,
                input_ended: &mut self.input_ended,
                clock,
                options: &self.options,
                shared: &shared,
            };
            let sender = Sender {
                shared: &shared,
                role,
            };
            let output = &mut self.output;
            let mut writer = pin!(Some(async {
                Writer {
                    output,
                    batch: BufferList::new(),
                    shared: &shared,
                    writing: false,
                }
                .run(cancellation)
                .await
            }));
            let mut running = pin!(application(&mut reader, &sender));
            let mut application = None;
            let mut written = None;
            // Whether the writer goes first in the next poll: set by a poll
            // in which it did not go first, and by whose application's
            // return the scheduler's budget was spent.
            let mut writer_first = false;
            poll_fn(|context| {
                shared.enter(context.waker());
                let went_first = mem::take(&mut writer_first);
                if went_first {
                    poll_writer(writer.as_mut(), &mut written, context);
                }
                loop {
                    if application.is_none()
                        && let Poll::Ready(result) = running.as_mut().poll(context)
                    {
                        application = Some(result);
                        shared.with(|state| {
                            state.done = true;
                            state.dirty = true;
                        });
                    }
                    // An application whose reads never wait, as from a peer
                    // sending as fast as the transport allows, may spend the
                    // budget in every poll, which would refuse the writer's
                    // operations in each, its pongs and queued frames then
                    // waiting for the peer to stop: so once the budget is spent
                    // by the application's return, in a poll in which the
                    // writer did not go first, the writer goes first in the
                    // next. Not probing after the writer went first keeps a
                    // writer that spends the budget itself, as on a batch whose
                    // write spends a unit on each part it takes, from going
                    // first in every poll until the batch is written, refusing
                    // the application's reads in each: under such contention
                    // the two go first in turn. Probing gives the unit back
                    // while one remains; polling the writer first in every poll
                    // instead cost 11–22% of an echoed or broadcast message's
                    // instructions.
                    if !went_first && budget::poll_proceed(context).is_pending() {
                        writer_first = true;
                    }
                    poll_writer(writer.as_mut(), &mut written, context);
                    if application.is_some() {
                        shared.leave();
                        return Poll::Ready(());
                    }
                    if shared.settle() {
                        return Poll::Pending;
                    }
                }
            })
            .await;
            // Why the drain did not finish, if it did not.
            let mut unfinished = None;
            if written.is_none() {
                // What the application queued leaves before the run ends,
                // within the close timeout once the session is closing.
                let closing = shared.lock().closing != Closing::Open;
                let draining = poll_fn(|context| {
                    shared.enter(context.waker());
                    let polled = writer
                        .as_mut()
                        .as_pin_mut()
                        .expect("the writer runs")
                        .poll(context);
                    shared.leave();
                    polled
                });
                if closing {
                    // Boxed, as the close is: the run drains once.
                    match cold(clock.timeout(timeout, draining)).await {
                        Ok(result) => written = Some(result),
                        Err(timeout) => {
                            writer.set(None);
                            unfinished = Some(timeout);
                        }
                    }
                } else {
                    written = Some(draining.await);
                }
            }
            let finished = unfinished.is_none();
            let state = shared.lock();
            // A client whose handshake, started by its sender, finished.
            let waits = finished
                && state.initiated
                && !state.failed
                && state.closing == Closing::Done
                && role == Role::Client;
            let lingers = finished && state.failure.is_some() && !state.failed;
            drop(state);
            (
                application.expect("the application returned"),
                written,
                (unfinished, waits, lingers),
            )
        };
        let (unfinished, waits, lingers) = finished;
        if let Some(timeout) = unfinished {
            self.closing = Closing::Done;
            self.end_output_abruptly();
            // A timer that could not be armed ends the drain as the timeout
            // does, but is reported as the clock's failure.
            return Err(match timeout {
                TimeoutError::Elapsed => Error::CloseTimeout,
                TimeoutError::Clock(error) => Error::Clock(error.into()),
            });
        }
        if let Some(Err(error)) = written {
            return Err(error);
        }
        if lingers {
            self.linger(cancellation).await;
        }
        if waits {
            // Boxed, as the close is: a client waits for the end at most once.
            match cold(clock.timeout(timeout, self.wait_for_end(cancellation))).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(error),
                Err(TimeoutError::Elapsed) => return Err(Error::CloseTimeout),
                // A timer that could not be armed ends the wait as the
                // timeout does, but is reported as the clock's failure.
                Err(TimeoutError::Clock(error)) => return Err(Error::Clock(error.into())),
            }
        }
        application
    }
}

/// A [duplex](WebSocket::duplex) run's reading half: it reads messages as
/// [`WebSocket::read`] does, handing the pongs it owes and the closes it
/// answers to the writer rather than writing them.
pub struct Reader<'d, I, C: ?Sized> {
    decoder: &'d mut Decoder,
    input: &'d mut I,
    input_ended: &'d mut bool,
    clock: &'d C,
    options: &'d Options,
    shared: &'d Shared,
}

impl<I: ReadableBody, C: Clock + ?Sized> Reader<'_, I, C> {
    /// Read the next message, as [`WebSocket::read`] does: a ping is
    /// answered by the writer, before data it has queued, and the peer's
    /// close is answered with its code, after which the writer ends the
    /// output once it has written what was queued.
    pub async fn read(&mut self, cancellation: &Cancellation) -> Result<Message<'_>, Error> {
        self.next::<true>(cancellation).await?;
        Ok(self.decoder.message().expect("a message was found"))
    }

    /// Read the next piece of a message, or control frame, as
    /// [`WebSocket::read_frame`] does, with pings and the peer's close
    /// handed to the writer as [`read`](Self::read) hands them.
    pub async fn read_frame(&mut self, cancellation: &Cancellation) -> Result<Event<'_>, Error> {
        self.next::<false>(cancellation).await?;
        Ok(self.decoder.event().expect("a piece was found"))
    }

    // Decode the next message, when `WHOLE`, or piece.
    async fn next<const WHOLE: bool>(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        let owes = {
            let state = self.shared.lock();
            if state.closing == Closing::Done {
                return Err(Error::Closed);
            }
            state.owed.is_some()
        };
        if owes {
            // A read cancelled while it waited to hand over its pong.
            answer(self.shared, None, cancellation).await?;
        }
        let mut deadline = after(self.clock, self.options.keepalive_interval);
        let mut pinged = false;
        loop {
            match decode::<WHOLE>(self.decoder) {
                Ok(true) => break,
                Ok(false) => {}
                Err(error) => {
                    self.shared.with(|state| {
                        state.fail(error);
                        state.failure = Some(error);
                    });
                    return Err(Error::Protocol(error));
                }
            }
            if *self.input_ended {
                // The input ended without a close: RFC 6455's 1006.
                self.shared.with(State::abort);
                return Err(Error::Abnormal);
            }
            match receive(self.decoder, self.input, self.clock, deadline, cancellation).await {
                Ok(Some(read)) => {
                    *self.input_ended = read.is_end();
                    deadline = after(self.clock, self.options.keepalive_interval);
                    pinged = false;
                }
                Ok(None) if pinged => {
                    self.shared.with(|state| {
                        state.fail(ProtocolError::new(
                            CloseCode::INTERNAL_ERROR,
                            "keepalive timed out",
                        ));
                    });
                    return Err(Error::KeepaliveTimeout);
                }
                Ok(None) => {
                    pinged = true;
                    self.shared.with(State::ping);
                    // Keepalive pings only with an interval, which bounds
                    // the pong unless a pong timeout is set.
                    deadline = after(
                        self.clock,
                        self.options
                            .pong_timeout
                            .or(self.options.keepalive_interval),
                    );
                }
                Err(error @ Error::Input(_)) => {
                    self.shared.with(State::abort);
                    return Err(error);
                }
                Err(error) => return Err(error),
            }
        }
        // Whether the session is open is the state's to say, under its lock.
        match control(self.decoder, true) {
            // Every ping is answered, in order, as the session unsplit
            // answers them: a ping read while the last pong waits for the
            // writer waits with it.
            Control::Ping(pong) => answer(self.shared, Some(pong), cancellation).await?,
            Control::Close(code) => self.shared.with(|state| state.closed_by_peer(code)),
            Control::None => {}
        }
        Ok(())
    }
}

// Owe `pong`, if any, and hand what is owed to the slot once the writer has
// taken the last; a pong still owed if this is cancelled is handed over by
// the next read. It borrows only `shared`, so that a reader's future is
// `Send` whatever its input.
async fn answer(
    shared: &Shared,
    pong: Option<Pong>,
    cancellation: &Cancellation,
) -> Result<(), Error> {
    let mut pong = pong;
    shared
        .wait(cancellation, |state| {
            if let Some(pong) = pong.take() {
                state.owed = Some(pong);
            }
            if state.pong.is_some() && state.closing == Closing::Open {
                return None;
            }
            let owed = state.owed.take().expect("a pong is owed");
            state.pong(owed);
            Some(())
        })
        .await
}

/// A [duplex](WebSocket::duplex) run's sending half: it queues frames for
/// the writer, waiting while the queue is full, so that the output's
/// backpressure reaches the application.
pub struct Sender<'d> {
    shared: &'d Shared,
    role: Role,
}

impl Sender<'_> {
    /// Which end of the connection this is.
    pub fn role(&self) -> Role {
        self.role
    }

    /// Queue `message` as one frame, waiting while the queue is full: while
    /// it holds 32 frames or 64 KiB, so that a larger frame is accepted
    /// alone. The writer writes it with what else is queued, and flushes
    /// once nothing is.
    ///
    /// # Panics
    ///
    /// When a message sent in fragments is unfinished and `message` is a data
    /// message, as [`Encoder::message`](crate::wire::Encoder::message) does.
    pub async fn write(
        &self,
        message: &impl Sendable,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.queue(cancellation, |out| out.message(message)).await
    }

    /// Queue one fragment of a `kind` message, its last when `last`, as
    /// [`write`](Self::write) does. Pongs can be written between fragments.
    ///
    /// # Panics
    ///
    /// When a message of the other kind is unfinished.
    pub async fn write_fragment(
        &self,
        kind: MessageKind,
        payload: &[u8],
        last: bool,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.queue(cancellation, |out| out.fragment(kind, payload, last))
            .await
    }

    /// A buffer for a payload of up to `capacity` bytes, with room before it
    /// for its frame's header, as [`WebSocket::buffer`] gives.
    pub fn buffer(&self, capacity: usize) -> OwnedBuffer {
        self.shared.lock().out.buffer(capacity)
    }

    /// Queue `payload`, a buffer from [`buffer`](Self::buffer), as one frame
    /// of a `kind` message, as [`WebSocket::write_buffer`] does.
    ///
    /// # Panics
    ///
    /// When a message sent in fragments is unfinished.
    pub async fn write_buffer(
        &self,
        kind: MessageKind,
        payload: OwnedBuffer,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let mut payload = Some(payload);
        self.queue(cancellation, |out| {
            out.framed(kind, payload.take().expect("queued once"));
        })
        .await
    }

    /// Wait until the frames queued so far have been written and flushed.
    pub async fn flush(&self, cancellation: &Cancellation) -> Result<(), Error> {
        let target = self.shared.with(|state| {
            if state.wanted < state.queued {
                state.wanted = state.queued;
                state.dirty = true;
            }
            state.queued
        });
        self.flushed(target, cancellation).await
    }

    /// Write `message` and flush.
    pub async fn send(
        &self,
        message: &impl Sendable,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        self.write(message, cancellation).await?;
        self.flush(cancellation).await
    }

    /// Start the closing handshake: queue a close frame with `code` and
    /// `reason` after what is queued, whatever the queue holds, and wait
    /// until it has been written. Nothing can be sent after it; the reader
    /// reads on until the peer's close, after which the writer ends the
    /// output.
    ///
    /// # Panics
    ///
    /// When `code` cannot be sent, as [`ClosePayload::new`](crate::wire::ClosePayload::new).
    pub async fn close(
        &self,
        code: CloseCode,
        reason: &str,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let target = self.shared.with(|state| {
            if state.closing != Closing::Open {
                return Err(Error::Closed);
            }
            state.out.close(Some((code, reason)));
            state.closing = Closing::Sent;
            state.initiated = true;
            state.queued += 1;
            state.wanted = state.queued;
            state.dirty = true;
            Ok(state.queued)
        })?;
        self.flushed(target, cancellation).await
    }

    // Queue a frame with `encode` once the queue has room.
    async fn queue(
        &self,
        cancellation: &Cancellation,
        mut encode: impl FnMut(&mut Outgoing),
    ) -> Result<(), Error> {
        self.shared
            .wait(cancellation, |state| {
                if state.closing != Closing::Open {
                    return Some(Err(Error::Closed));
                }
                if state.frames > 0 && (state.frames >= FRAMES || state.out.queue.len() >= OUTGOING)
                {
                    return None;
                }
                encode(&mut state.out);
                state.frames += 1;
                state.queued += 1;
                state.dirty = true;
                Some(Ok(()))
            })
            .await?
    }

    // Wait until the writer has flushed the frames queued up to `target`.
    async fn flushed(&self, target: u64, cancellation: &Cancellation) -> Result<(), Error> {
        self.shared
            .wait(cancellation, |state| {
                if state.flushed >= target {
                    Some(Ok(()))
                } else if state.failed {
                    Some(Err(Error::Closed))
                } else {
                    None
                }
            })
            .await?
    }
}

impl std::fmt::Debug for Sender<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Sender")
            .field("role", &self.role)
            .finish_non_exhaustive()
    }
}

impl<I, C: ?Sized> std::fmt::Debug for Reader<'_, I, C> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Reader").finish_non_exhaustive()
    }
}

// What a run's futures share.
struct Shared {
    state: Mutex<State>,
    // Wakes what waits in another task than the run's.
    remote: event_listener::Event,
}

struct State {
    out: Outgoing,
    // The priority slot: the pong owed, and whether keepalive's ping is.
    pong: Option<Pong>,
    ping: bool,
    // A pong the reader owes behind the slot's, for a ping read while the
    // slot was taken.
    owed: Option<Pong>,
    closing: Closing,
    // Whether this side's sender started the closing handshake.
    initiated: bool,
    // Frames in the queue, for its bound.
    frames: usize,
    // Counts of frames: queued, taken by the writer, flushed by it, and the
    // latest a flush waits for.
    queued: u64,
    taken: u64,
    flushed: u64,
    wanted: u64,
    // The writer ends the output once it has written what is queued, or
    // aborts it at once; it has ended it, or failed.
    end: bool,
    abort: bool,
    ended: bool,
    failed: bool,
    // The peer's violation the session failed for, after which it lingers
    // once its output has ended.
    failure: Option<ProtocolError>,
    // How many waits in other tasks listen for `remote`.
    listening: usize,
    // The application returned, so the writer stops once nothing is queued.
    done: bool,
    // The run's task, whether it is polling its futures, and whether the
    // state changed while it did, so that it polls them again.
    task: Waker,
    polling: bool,
    changed: bool,
    // Whether the latest change is yet to be published.
    dirty: bool,
}

impl State {
    fn new(out: Outgoing, pong: Option<Pong>, closing: Closing) -> Self {
        Self {
            out,
            pong,
            ping: false,
            owed: None,
            closing,
            initiated: false,
            frames: 0,
            queued: 0,
            taken: 0,
            flushed: 0,
            wanted: 0,
            end: false,
            abort: false,
            ended: false,
            failed: false,
            failure: None,
            listening: 0,
            done: false,
            // The run's waker replaces it before anything publishes.
            task: Waker::noop().clone(),
            polling: false,
            changed: false,
            dirty: false,
        }
    }

    // Owe `pong`, unless the session sent its close.
    fn pong(&mut self, pong: Pong) {
        if self.closing == Closing::Open {
            self.pong = Some(pong);
            self.dirty = true;
        }
    }

    fn ping(&mut self) {
        if self.closing == Closing::Open {
            self.ping = true;
            self.dirty = true;
        }
    }

    // The peer's close arrived: answer it with its code after what is
    // queued, unless this side sent its own, and end the output. A pong
    // owed for a ping before the close is still sent, first, as the session
    // unsplit sends it.
    fn closed_by_peer(&mut self, code: Option<CloseCode>) {
        let answer = self.closing == Closing::Open;
        self.closing = Closing::Done;
        self.ping = false;
        if answer {
            // RFC 6455 §5.5.1: the endpoint typically echoes the code it
            // received.
            self.out.close(code.map(|code| (code, "")));
            self.queued += 1;
        }
        self.end = true;
        self.dirty = true;
    }

    // Fail the connection: send the close code for `error` after what is
    // queued, as the session unsplit would have written it before reading
    // on, unless this side sent its close, and end the output.
    fn fail(&mut self, error: ProtocolError) {
        if self.closing == Closing::Done {
            return;
        }
        if self.closing == Closing::Open {
            self.out.close(Some((error.code(), error.reason())));
            self.queued += 1;
        }
        self.closing = Closing::Done;
        self.pong = None;
        self.ping = false;
        self.end = true;
        self.dirty = true;
    }

    // End the session without a close: the input ended or failed.
    fn abort(&mut self) {
        self.closing = Closing::Done;
        self.out.queue.clear();
        self.frames = 0;
        self.pong = None;
        self.ping = false;
        self.abort = true;
        self.failed = true;
        self.dirty = true;
    }

    // What the writer does next, with what it writes moved into `batch`:
    // the priority slot's frames first, then the queue.
    fn next(&mut self, batch: &mut BufferList) -> Option<Step> {
        if self.abort {
            return Some(Step::Abort);
        }
        if let Some((payload, length)) = self.pong.take() {
            self.out
                .control_into(Message::Pong(&payload[..usize::from(length)]), batch);
            // A read holding the next ping's pong waits for the slot.
            self.dirty = true;
        }
        if mem::take(&mut self.ping) {
            self.out.control_into(Message::Ping(b""), batch);
        }
        if batch.is_empty() && !self.out.queue.is_empty() {
            // The batch was written, so swapping costs nothing, and the
            // queue keeps the batch's storage for what comes next.
            mem::swap(batch, &mut self.out.queue);
            self.frames = 0;
            self.taken = self.queued;
            self.dirty = true;
        }
        if !batch.is_empty() {
            return Some(if self.end && self.out.queue.is_empty() {
                Step::End(self.taken)
            } else {
                Step::Write(self.taken)
            });
        }
        if self.end {
            return Some(Step::End(self.taken));
        }
        self.done.then_some(Step::Done)
    }

    // Whether the writer flushes after a batch: once nothing more is ready,
    // or when a flush waits.
    fn flush_owed(&self) -> bool {
        (self.out.queue.is_empty() && self.pong.is_none() && !self.ping)
            || self.wanted > self.flushed
    }

    fn flushed_to(&mut self, taken: u64) {
        self.flushed = self.flushed.max(taken);
        self.dirty = true;
    }
}

// What the writer does next.
enum Step {
    // Write the batch, which holds the frames queued up to the count.
    Write(u64),
    // Write the batch and end the output.
    End(u64),
    Abort,
    Done,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Change the state with `change`, then tell what waits.
    fn with<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        let mut state = self.lock();
        let value = change(&mut state);
        self.publish(&mut state);
        value
    }

    // Tell what waits that the state changed: the run's own futures by
    // polling them again, if it is polling them, or by waking its task, and
    // what waits in other tasks through `remote`, which costs one load when
    // nothing does.
    fn publish(&self, state: &mut State) {
        if !mem::take(&mut state.dirty) {
            return;
        }
        if state.polling {
            state.changed = true;
        } else {
            state.task.wake_by_ref();
        }
        // Only while another task listens: once anything has listened,
        // notifying takes the event's lock, even with no one listening.
        if state.listening > 0 {
            self.remote.notify(usize::MAX);
        }
    }

    // Listen for `remote`, counted while listening.
    fn listen(&self) -> Listening<'_> {
        self.lock().listening += 1;
        Listening {
            shared: self,
            listener: self.remote.listen(),
        }
    }

    // The run starts polling its futures with `waker`.
    fn enter(&self, waker: &Waker) {
        let mut state = self.lock();
        if !state.task.will_wake(waker) {
            state.task = waker.clone();
        }
        state.polling = true;
        state.changed = false;
    }

    fn leave(&self) {
        self.lock().polling = false;
    }

    // Stop polling unless the state changed while the run polled, reporting
    // whether it stopped.
    fn settle(&self) -> bool {
        let mut state = self.lock();
        if mem::take(&mut state.changed) {
            return false;
        }
        state.polling = false;
        true
    }

    // Wait until `ready`, called with the state locked, returns something,
    // or until `cancellation` is requested.
    async fn wait<T>(
        &self,
        cancellation: &Cancellation,
        mut ready: impl FnMut(&mut State) -> Option<T>,
    ) -> Result<T, Error> {
        if let Some(value) = self.with(&mut ready) {
            return Ok(value);
        }
        if cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mut cancelled = pin!(cancellation.cancelled());
        let mut listener = None;
        poll_fn(|context| {
            if let Poll::Ready(value) = self.poll_ready(context, &mut ready, &mut listener) {
                return Poll::Ready(Ok(value));
            }
            match cancelled.as_mut().poll(context) {
                Poll::Ready(()) => Poll::Ready(Err(Error::Cancelled)),
                Poll::Pending => Poll::Pending,
            }
        })
        .await
    }

    // Wait until `ready`, called with the state locked, returns something.
    async fn wait_for<T>(&self, mut ready: impl FnMut(&mut State) -> Option<T>) -> T {
        let mut listener = None;
        poll_fn(|context| self.poll_ready(context, &mut ready, &mut listener)).await
    }

    // Whether `ready` returns something now: if not, a future of the run's
    // is polled again when the state changes, and one in another task
    // listens for `remote` with `listener`.
    fn poll_ready<'s, T>(
        &'s self,
        context: &mut Context<'_>,
        ready: &mut impl FnMut(&mut State) -> Option<T>,
        listener: &mut Option<Listening<'s>>,
    ) -> Poll<T> {
        loop {
            {
                let mut state = self.lock();
                let value = ready(&mut state);
                self.publish(&mut state);
                if let Some(value) = value {
                    return Poll::Ready(value);
                }
                if state.task.will_wake(context.waker()) {
                    return Poll::Pending;
                }
            }
            match listener.as_mut() {
                // Listen, then look again, so that no change is missed.
                None => *listener = Some(self.listen()),
                Some(listening) => {
                    if Pin::new(&mut listening.listener).poll(context).is_pending() {
                        return Poll::Pending;
                    }
                    *listener = None;
                }
            }
        }
    }
}

// Puts what the run's futures shared back into the session when the run
// ends, however it ends.
struct Restore<'a> {
    shared: &'a Shared,
    out: &'a mut Outgoing,
    pong: &'a mut Option<Pong>,
    closing: &'a mut Closing,
    ended: &'a mut bool,
    failure: &'a mut Option<ProtocolError>,
}

impl Drop for Restore<'_> {
    fn drop(&mut self) {
        let mut state = self.shared.lock();
        mem::swap(self.out, &mut state.out);
        // The session unsplit owes one pong at most: the slot's, or else
        // the reader's.
        *self.pong = state.pong.take().or(state.owed.take());
        *self.closing = state.closing;
        *self.ended |= state.ended;
        *self.failure = self.failure.or(state.failure);
    }
}

// A wait in another task listening for the state to change.
struct Listening<'s> {
    shared: &'s Shared,
    listener: EventListener,
}

impl Drop for Listening<'_> {
    fn drop(&mut self) {
        self.shared.lock().listening -= 1;
    }
}

// The run's writer: it owns the output, and writes the priority slot's
// frames and the queue's to it a batch at a time.
struct Writer<'d, O: WritableBody> {
    output: &'d mut O,
    batch: BufferList,
    shared: &'d Shared,
    // Whether the output holds part of the batch, so that stopping now
    // would leave a frame unfinished.
    writing: bool,
}

impl<O: WritableBody> Writer<'_, O> {
    async fn run(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        let shared = self.shared;
        // The count last flushed, recorded in the next step's lock session
        // rather than one of its own.
        let mut flushed_to = None;
        loop {
            let batch = &mut self.batch;
            let step = shared
                .wait_for(|state| {
                    if let Some(taken) = flushed_to.take() {
                        state.flushed_to(taken);
                    }
                    state.next(batch)
                })
                .await;
            match step {
                Step::Write(taken) => {
                    self.writing = true;
                    let written = self.output.write(&mut self.batch, None, cancellation).await;
                    written.map_err(|error| self.failed(error, cancellation))?;
                    self.writing = false;
                    if shared.lock().flush_owed() {
                        let flushed = self.output.flush(cancellation).await;
                        flushed.map_err(|error| self.failed(error, cancellation))?;
                        flushed_to = Some(taken);
                    }
                }
                Step::End(taken) => {
                    self.writing = true;
                    let written = self
                        .output
                        .write(&mut self.batch, Some(End::default()), cancellation)
                        .await;
                    written.map_err(|error| self.failed(error, cancellation))?;
                    self.writing = false;
                    shared.with(|state| {
                        state.ended = true;
                        state.flushed_to(taken);
                    });
                    let flushed = self.output.flush(cancellation).await;
                    return flushed.map_err(|error| self.failed(error, cancellation));
                }
                Step::Abort => {
                    self.output.abort();
                    shared.with(|state| {
                        state.ended = true;
                        state.dirty = true;
                    });
                    return Ok(());
                }
                Step::Done => return Ok(()),
            }
        }
    }

    // The output failed: the session ends without a close.
    fn failed(&mut self, error: O::Error, cancellation: &Cancellation) -> Error {
        self.writing = false;
        self.output.abort();
        self.shared.with(|state| {
            state.closing = Closing::Done;
            state.out.queue.clear();
            state.ended = true;
            state.failed = true;
            state.dirty = true;
        });
        if cancellation.is_cancelled() {
            Error::Cancelled
        } else {
            Error::Output(BodyError::new(error))
        }
    }
}

impl<O: WritableBody> Drop for Writer<'_, O> {
    fn drop(&mut self) {
        // Dropped within a frame, the writer cannot finish it: the session
        // ends without a close, as a poisoned HTTP/1 output closes its
        // connection.
        if self.writing {
            self.output.abort();
            self.shared.with(|state| {
                state.closing = Closing::Done;
                state.ended = true;
                state.failed = true;
                state.dirty = true;
            });
        }
    }
}

// Poll the run's writer, while it runs and has not finished, keeping its
// result once it has.
#[inline(always)]
fn poll_writer<F: Future>(
    writer: Pin<&mut Option<F>>,
    written: &mut Option<F::Output>,
    context: &mut Context<'_>,
) {
    if written.is_none()
        && let Some(writing) = writer.as_pin_mut()
        && let Poll::Ready(result) = writing.poll(context)
    {
        *written = Some(result);
    }
}

fn after<C: Clock + ?Sized>(clock: &C, interval: Option<std::time::Duration>) -> Option<Instant> {
    interval.and_then(|interval| clock.now().checked_add(interval))
}
