// Released under the MIT License.
// Copyright, 2026-2027, by Samuel Williams.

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
//! letting others send theirs. Waiting senders queue in the order they came,
//! and each turn wakes only as many as the room it made admits.

mod body;
mod client;
mod room;
mod send;
mod switch;
#[cfg(test)]
mod tests;

pub use body::IncomingBody;
pub use client::Answer;
pub use switch::StreamOutput;

use crate::{
    Connection, ConnectionError, ErrorCode, Event, Options, Role, SendError,
    frame::{self, StreamId},
    stream_map::StreamMap,
};
use base_buffer::{BufferList, SlotPool, StreamBuffer};
use base_endpoint::stream::{ReadableStream, WritableStream};
use base_http::{
    Request, ResponseMetadata,
    body::{BodyError, SharedBuffer},
};
use base_scheduler::{Cancellation, CancellationPool, Clock, OperationError, OperationResult};
use body::{Inbox, Notes, Signal, lock};
use std::{
    collections::VecDeque,
    fmt,
    future::{Future, poll_fn},
    io::{self, IoSlice},
    pin::pin,
    sync::{
        Arc, Mutex, MutexGuard, Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

/// Output queued for the transport beyond which senders of data wait.
const OUTPUT_SIZE_LIMIT: usize = 64 << 10;

/// The size of each slot of the pool the input takes its storage from: room
/// for a frame of the default maximum size, 16 KiB of payload after its
/// 9-byte header, the next frame's header, read with it, and about 4 KiB of
/// small frames before it, such as a request's HEADERS, so that the frame's
/// payload is at least half its storage and shared with the application
/// rather than copied. It does not follow a raised `frame_size_limit`:
/// base-buffer shares a piece of a slot only when it is at least about half
/// of it, so slots of more than 32 KiB would copy the 16 KiB payloads most
/// peers send, and a larger frame is read into a slot of the input's
/// second pool, or storage from the heap, instead.
const INPUT_SLOT_SIZE: usize = 20 << 10;

/// The largest frame payload, in `SETTINGS_MAX_FRAME_SIZE`'s measure, that
/// is read to its end and the next header in room reserved as its header
/// arrives: a frame larger than a slot then takes a slot of the input's
/// second pool, or one heap block, rather than storage that grows as the
/// frame comes, whose payload may be copied. It is
/// reserved so only while the input's storage is no larger than twice its
/// payload. From a slot or a block others hold, its payload is then about
/// half of the block or more and shared from it, and what a header commits
/// ahead of the frame's bytes is a block of at most about twice this, as
/// base-buffer at least doubles storage it outgrows. In rarer cases, such as
/// from a block just short of the frame and the next header, one that cannot
/// be compacted, or a larger free block base-buffer reuses, the payload may
/// be copied, as before the pool. Larger frames
/// grow their storage as their bytes come, as before the pool.
const RESERVED_FRAME_SIZE_LIMIT: usize = 64 << 10;

/// Unread DATA on the connection beyond which the reader lets the
/// application run after each read before it reads again: 16 frames of the
/// default maximum size.
const UNREAD_SIZE_LIMIT: usize = 16 * frame::INITIAL_FRAME_SIZE_LIMIT as usize;

/// The slots in the input's pool, a slab of 360 KiB: one for each frame of
/// the default maximum size the unread limit admits, since a slot holds one
/// such frame and the next one's header, which moves on; one for the frame
/// being read; and one the pool keeps free, so that payloads are shared
/// rather than copied.
const INPUT_SLOT_COUNT: usize = UNREAD_SIZE_LIMIT / frame::INITIAL_FRAME_SIZE_LIMIT as usize + 2;

/// The size of each slot of the input's second pool, which it takes its
/// storage from while it reads a frame larger than a slot whose payload is
/// at least half of one of these, while the pool has two slots free, so
/// that the payload is shared with the application: room for a frame of
/// the largest payload read in reserved room, its header, and the next
/// frame's header, read with it. A frame whose payload is smaller is read
/// into a heap block of at most 64 KiB, whose pieces are shared too.
const LARGE_SLOT_SIZE: usize = RESERVED_FRAME_SIZE_LIMIT + 2 * frame::HEADER_SIZE;

/// The slots in the input's second pool, a slab of about 384 KiB, counted as
/// the first pool's are: one for each such frame the unread limit admits,
/// one for the frame being read, and one the pool keeps free.
const LARGE_SLOT_COUNT: usize = UNREAD_SIZE_LIMIT / RESERVED_FRAME_SIZE_LIMIT + 2;

/// A read of at least this many bytes gives the input its pool, and puts off
/// its return to the heap.
const BULK_READ_SIZE: usize = 8 << 10;

/// How long the input keeps its pool after its last read of at least
/// `BULK_READ_SIZE`, before its storage returns to the heap; and how long,
/// after that, the reader first waits to look whether the application still
/// holds a slot, keeping the pool until it holds none.
const INPUT_IDLE_PERIOD: Duration = Duration::from_millis(250);

/// The longest the reader waits between looks at a kept pool: each look that
/// finds a slot still held doubles the wait, up to this, so that a payload
/// the application keeps wakes its connection rarely.
const INPUT_HOLD_PERIOD_LIMIT: Duration = Duration::from_secs(8);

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
    /// The clock could not arm a timer for one of the connection's
    /// deadlines, as when the scheduler's timer queue is full or its clock
    /// has closed, so this endpoint failed the connection with
    /// `INTERNAL_ERROR`.
    Clock(Arc<io::Error>),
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
            Self::Clock(_) => formatter.write_str("HTTP/2 connection's timer could not be armed"),
            Self::Closed => formatter.write_str("HTTP/2 connection closed"),
            Self::Cancelled => formatter.write_str("HTTP/2 operation cancelled"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Body(error) => Some(error),
            Self::Io(error) | Self::Clock(error) => Some(&**error),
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
    // What the reader did with its input, for tests to check.
    #[cfg(test)]
    probe: Mutex<Probe>,
}

// What the reader did with its input: the pools it built and dropped, the
// returns to the heap it put off and made, the periods it kept a pool whose
// slots the application held, its reads and those after which it let the
// application run first, and the largest storage it read into.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Probe {
    pool_count: usize,
    deferral_count: usize,
    release_count: usize,
    hold_count: usize,
    // The first pools dropped, and the second.
    drop_count: usize,
    large_drop_count: usize,
    read_count: usize,
    yield_count: usize,
    largest_storage_size: usize,
    // Reads after which the input, reading into its pool, held more of a
    // frame than its header, which moves on when its slot fills.
    partial_count: usize,
    // The largest storage the input held while a pool had a slot out.
    largest_pooled_storage_size: usize,
    // The second pools built, for frames larger than a slot.
    large_pool_count: usize,
    // Reads into the second pool after which it had no slot free, so that
    // the payloads read would be copied when taken.
    exhausted_read_count: usize,
    // The size of the input's storage after its last return to the heap.
    released_storage_size: usize,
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

// The most retired streams' signals a server keeps, however many streams the
// peer may open: each spare keeps its node, about 200 bytes, until it is
// renewed or dropped, or at the latest until the driver is dropped. In steady
// use the pool holds about as many as the most streams open at once, less
// those open now.
const SPARE_COUNT_LIMIT: usize = 128;

// How many retired streams' signals a server keeps: one per stream the peer
// may open, and at most `SPARE_COUNT_LIMIT`.
fn spare_count_limit(options: &Options) -> usize {
    (options.concurrent_stream_count_limit as usize).min(SPARE_COUNT_LIMIT)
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
    // Senders waiting for queued output to be taken, in order.
    room: room::Queue,
    // A client's openers and admission, waiting for what it may open to
    // change.
    capacity: Vec<Waker>,
    // A server's switched streams, waiting for their peers to end them,
    // which no event reports once their input is abandoned: woken by every
    // read and by the connection's end.
    ends: Vec<Waker>,
    ended: Option<Ended>,
    // A server's retired streams' signals, which `CancellationPool` renews
    // for new streams rather than make each a new child of the connection's;
    // at most `spare_count_limit` are kept, until the driver is dropped. A
    // client has none, since it gives its streams' signals to the caller.
    spares: Option<CancellationPool>,
}

/// A stream the application knows of.
struct Entry {
    queue: Inbox,
    heads: Heads,
    sender: Option<Waker>,
    receiver: Option<Waker>,
    // The stream's place among the senders waiting for room, and the
    // waker of its sender there, kept between its waits.
    room: room::Room,
    room_waker: Waker,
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
            room: room::Room::Clear,
            room_waker: Waker::noop().clone(),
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
                    spares: (role == Role::Server).then(|| {
                        CancellationPool::new(cancellation.clone(), spare_count_limit(&options))
                    }),
                    connection: Connection::new(role, options, now),
                    streams: StreamMap::default(),
                    accepted: VecDeque::new(),
                    accept_waker: None,
                    reader_waker: None,
                    writer_waker: None,
                    room: room::Queue::default(),
                    capacity: Vec::new(),
                    ends: Vec::new(),
                    ended: None,
                }),
                signal: Arc::default(),
                cancellation: cancellation.clone(),
                #[cfg(test)]
                probe: Mutex::default(),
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
    ///
    /// After a read of 8 KiB or more, the input takes its storage from a
    /// pool of eighteen 20 KiB slots once its storage must move: a DATA
    /// frame's payload is then handed to the application in its slot,
    /// without an allocation or a copy, while the pool has a slot free, and
    /// copied otherwise.
    /// While the input reads into its pool, a frame of at least half a slot,
    /// and with a payload of at most 64 KiB, is read to its end and the next
    /// frame's header, with that room reserved first, so that its storage
    /// ends where the frame does and only the header moves on to the next:
    /// a slot; for a frame larger than a slot whose payload is at least half
    /// of 64 KiB and two headers, a slot of that size from a second pool
    /// while it has two slots free, of six such slots, built when the first
    /// such frame comes; and for one smaller, a heap block. Otherwise, while
    /// the frame the input holds the start of fits a slot, a read fills at
    /// most the room left in a slot after it, so that the frame and the read
    /// share one. While more than 256 KiB of DATA wait unread, the reader lets the
    /// application run after each read before it reads again, so that the
    /// payloads its handlers read release their slots.
    /// Once no read of 8 KiB or more has come for 250 ms, the input returns
    /// to the heap; each pool is kept, and used again by the next read into
    /// it, until the application holds none of its slots, when it is
    /// dropped.
    pub async fn read<R: ReadableStream, C: Clock>(
        &self,
        reader: &mut R,
        input: &mut StreamBuffer,
        clock: &C,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        enum Step {
            Ended,
            Expired(OperationResult<()>),
            Read(Result<usize, OperationError>),
        }
        if !input.is_empty() {
            self.receive(input, clock.now())?;
        }
        let never = Cancellation::never();
        let mut armed = None;
        // The timer for the earliest deadline, while there is one and it has
        // not rung: a timer holds its place in the clock's queue until it is
        // dropped, so an idle connection holds none. It is polled with the
        // alarm's waker, and only once it rang or was set, rather than on
        // every wake, each poll reading the clock.
        let mut timer = pin!(None);
        let alarm = Arc::new(Alarm {
            shared: Arc::downgrade(&self.shared),
            rang: AtomicBool::new(false),
        });
        let alarm_waker = Waker::from(alarm.clone());
        // The input's pool, while the input reads into it or the
        // application holds any of its slots; whether the input reads into
        // it; and when to look again whether a bulk read has come since
        // `read_at`, or whether the application still holds a slot, after
        // `hold_period`, which grows while it does. The
        // connection's timer meets that with the connection's deadlines, once
        // for each idle period however many reads come.
        let mut pool: Option<SlotPool> = None;
        let mut pooled = false;
        let mut hold_period = INPUT_IDLE_PERIOD;
        let mut release = None;
        let mut read_at = clock.now();
        // Whether room is reserved for a frame read to its end.
        let mut reserved = false;
        // The second pool, while the input reads into it or the application
        // holds any of its slots, and whether the input reads into it.
        let mut large = None;
        let mut in_large = false;
        loop {
            let step = {
                // The data begins with the frame's header, once `receive`
                // has processed what came before it, so it is less than a
                // frame. A frame whose payload will be shared, at least half
                // a slot, is read to its end and the next header, in room
                // reserved for them, so that the slot ends at the frame's end
                // and its next frame does not start there: the start would
                // move to a fresh slot, copied, while the payload holds this
                // one. A frame larger than a slot, up to the reservation
                // limit, is read so into one slot of the second pool if its
                // payload is at least half of one, as below, and into one
                // heap block if it is smaller, while the input's storage is a
                // slot or a block no larger than twice its payload:
                // base-buffer moves held heap storage to storage as large, so
                // that from a larger block the payload would be copied and
                // the block committed ahead of its bytes. Otherwise a partial frame that fits a
                // slot and the read after it share one, rather than moving to
                // larger storage, whose pieces are copied; a frame larger than
                // a slot, or a preface, is read without the limit. The limit
                // is kept above 0, which would read as the end of input,
                // should that ever not hold.
                let frame_size = match input.data() {
                    [high, middle, low, ..] => {
                        frame::HEADER_SIZE + u32::from_be_bytes([0, *high, *middle, *low]) as usize
                    }
                    _ => 0,
                };
                let reserving = pooled
                    && frame_size * 2 >= INPUT_SLOT_SIZE
                    && frame_size <= frame::HEADER_SIZE + RESERVED_FRAME_SIZE_LIMIT
                    && (frame_size + frame::HEADER_SIZE <= INPUT_SLOT_SIZE
                        || input.capacity() <= 2 * (frame_size - frame::HEADER_SIZE));
                // While the second pool has fewer than two slots free, as
                // while the application keeps payloads in the others, the
                // input takes no new slot of it, since a payload read into
                // the last free one would be copied when taken: a frame is
                // read into the storage the input has if nothing else holds
                // it and it fits the frame, and into a heap block otherwise,
                // as before the pool.
                let large_frame = reserving
                    && frame_size + frame::HEADER_SIZE > INPUT_SLOT_SIZE
                    && (frame_size - frame::HEADER_SIZE) * 2 >= LARGE_SLOT_SIZE
                    && large
                        .as_ref()
                        .is_none_or(|large: &SlotPool| large.available_count() >= 2);
                if large_frame != in_large {
                    in_large = large_frame;
                    if in_large {
                        #[cfg(test)]
                        self.note(|probe| probe.large_pool_count += usize::from(large.is_none()));
                        Self::take_pool(input, &mut large, LARGE_SLOT_COUNT, LARGE_SLOT_SIZE);
                    } else {
                        Self::take_pool(input, &mut pool, INPUT_SLOT_COUNT, INPUT_SLOT_SIZE);
                    }
                }
                let limit = if reserving {
                    let room = (frame_size + frame::HEADER_SIZE)
                        .saturating_sub(input.len())
                        .max(1);
                    input.reserve(room);
                    reserved = true;
                    room
                } else {
                    if reserved {
                        input.reserve(0);
                        reserved = false;
                    }
                    if frame_size <= INPUT_SLOT_SIZE {
                        INPUT_SLOT_SIZE.saturating_sub(input.len()).max(1)
                    } else {
                        usize::MAX
                    }
                };
                let mut read = pin!(input.read_from(limit, async |spare| {
                    reader.read_into(spare, cancellation).await
                }));
                poll_fn(|context| {
                    let deadline = {
                        let mut state = self.lock();
                        if state.ended.is_some() {
                            return Poll::Ready(Step::Ended);
                        }
                        set_waker(&mut state.reader_waker, context);
                        [state.connection.deadline(), release]
                            .into_iter()
                            .flatten()
                            .min()
                    };
                    if deadline != armed {
                        armed = deadline;
                        match deadline {
                            Some(deadline) => {
                                timer.set(Some(clock.sleep_until(deadline, &never)));
                                alarm.rang.store(true, Ordering::Relaxed);
                            }
                            None => timer.set(None),
                        }
                    }
                    if armed.is_some()
                        && alarm.rang.swap(false, Ordering::Acquire)
                        && let Some(timer_future) = timer.as_mut().as_pin_mut()
                        && let Poll::Ready(result) =
                            timer_future.poll(&mut Context::from_waker(&alarm_waker))
                    {
                        armed = None;
                        timer.set(None);
                        return Poll::Ready(Step::Expired(result));
                    }
                    read.as_mut().poll(context).map(Step::Read)
                })
                .await
            };
            match step {
                Step::Ended => return Ok(()),
                // A timer that could not be armed is not a deadline met:
                // taken as one, the deadline would be armed again at once,
                // and the reader would spin.
                Step::Expired(Err(error)) => {
                    let mut state = self.lock();
                    // A connection a broken DATA frame already failed keeps
                    // its error and its one GOAWAY.
                    let failed = state.connection.error().unwrap_or_else(|| {
                        state.connection.fail(ConnectionError::new(
                            ErrorCode::INTERNAL_ERROR,
                            "no timer for a deadline",
                        ))
                    });
                    let _ = self.settle(&mut state, Err(failed));
                    return Err(Error::Clock(Arc::new(error.into())));
                }
                Step::Expired(Ok(())) => {
                    let now = clock.now();
                    if release.is_some_and(|release| now >= release) {
                        release = None;
                        if pooled {
                            let idle_at = read_at + INPUT_IDLE_PERIOD;
                            if now < idle_at {
                                release = Some(idle_at);
                                #[cfg(test)]
                                self.note(|probe| probe.deferral_count += 1);
                            } else {
                                Self::return_to_heap(input);
                                pooled = false;
                                // The next turn must not give the input, now on the
                                // heap, the first pool, which would build one after
                                // it was dropped, unseen.
                                in_large = false;
                                #[cfg(test)]
                                self.note(|probe| {
                                    probe.release_count += 1;
                                    probe.released_storage_size = input.capacity();
                                });
                            }
                        }
                        // A pool whose slots the application holds is kept,
                        // so that the next read into it uses it rather than
                        // building another beside it, and each is dropped
                        // once it holds none of its own, so that a payload
                        // kept in one does not pin the other's slab.
                        if !pooled {
                            let held = |pool: &Option<SlotPool>| {
                                pool.as_ref().is_some_and(|pool| {
                                    pool.available_count() < pool.buffer_count()
                                })
                            };
                            let (pool_held, large_held) = (held(&pool), held(&large));
                            if pool.is_some() && !pool_held {
                                pool = None;
                                #[cfg(test)]
                                self.note(|probe| probe.drop_count += 1);
                            }
                            if large.is_some() && !large_held {
                                large = None;
                                #[cfg(test)]
                                self.note(|probe| probe.large_drop_count += 1);
                            }
                            if pool_held || large_held {
                                release = Some(now + hold_period);
                                hold_period = (hold_period * 2).min(INPUT_HOLD_PERIOD_LIMIT);
                                #[cfg(test)]
                                self.note(|probe| probe.hold_count += 1);
                            }
                        }
                    }
                    let mut state = self.lock();
                    if state
                        .connection
                        .deadline()
                        .is_some_and(|deadline| now >= deadline)
                    {
                        let result = state.connection.expire(now);
                        self.settle(&mut state, result)?;
                    }
                }
                Step::Read(Ok(0)) => {
                    self.end(&mut self.lock(), Ended::Closed);
                    return Ok(());
                }
                Step::Read(Ok(n)) => {
                    let now = clock.now();
                    #[cfg(test)]
                    self.note(|probe| {
                        probe.read_count += 1;
                        probe.largest_storage_size =
                            probe.largest_storage_size.max(input.capacity());
                    });
                    let unread = self.receive(input, now)?;
                    #[cfg(test)]
                    self.note(|probe| {
                        probe.partial_count +=
                            usize::from(pooled && input.len() > frame::HEADER_SIZE);
                        if [&pool, &large]
                            .into_iter()
                            .flatten()
                            .any(|pool| pool.available_count() < pool.buffer_count())
                        {
                            probe.largest_pooled_storage_size =
                                probe.largest_pooled_storage_size.max(input.capacity());
                        }
                        probe.exhausted_read_count += usize::from(
                            in_large
                                && large
                                    .as_ref()
                                    .is_some_and(|large| large.available_count() == 0),
                        );
                    });
                    // Only bulk reads put off the input's return to the
                    // heap: smaller ones, such as PING or a small message,
                    // are copied out of the pool, and a peer sending large
                    // frames in small reads goes back to the heap's storage,
                    // as before the pool, rather than keep one for them.
                    if n >= BULK_READ_SIZE {
                        read_at = now;
                        hold_period = INPUT_IDLE_PERIOD;
                        if !pooled {
                            #[cfg(test)]
                            let built = pool.is_none();
                            Self::take_pool(input, &mut pool, INPUT_SLOT_COUNT, INPUT_SLOT_SIZE);
                            pooled = true;
                            // A look at a kept pool may be seconds away.
                            release = Some(now + INPUT_IDLE_PERIOD);
                            #[cfg(test)]
                            self.note(|probe| probe.pool_count += usize::from(built));
                        }
                    }
                    // Unread data pins the slots it was read into, so the
                    // handlers that read it run first. The reader yields
                    // rather than stops: other streams' frames, PING and
                    // SETTINGS are still read, one read a turn, and flow
                    // control bounds what a handler that stopped reading
                    // holds. The count includes data read whose release
                    // the writer has yet to make, as yielding then costs no
                    // more than counting exactly.
                    if unread > UNREAD_SIZE_LIMIT {
                        #[cfg(test)]
                        self.note(|probe| probe.yield_count += 1);
                        send::yield_now().await;
                    }
                }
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

    #[cfg(test)]
    fn note(&self, change: impl FnOnce(&mut Probe)) {
        change(&mut lock(&self.shared.probe));
    }

    #[cfg(test)]
    fn probe(&self) -> Probe {
        *lock(&self.shared.probe)
    }

    // Read the input into `pool` from now on: the one kept, or a new one of
    // `slot_count` slots of `slot_size`. This and `return_to_heap` run once
    // for each idle period, or for each switch between the pools, at most,
    // and are kept out of line, so that the buffers they drop do not change
    // how the drops on every request's path are inlined.
    #[cold]
    #[inline(never)]
    fn take_pool(
        input: &mut StreamBuffer,
        pool: &mut Option<SlotPool>,
        slot_count: usize,
        slot_size: usize,
    ) {
        let pool = pool
            .get_or_insert_with(|| {
                SlotPool::new(slot_count, slot_size).expect("an input pool's options are valid")
            })
            .clone();
        *input = std::mem::take(input).with_provider(pool);
    }

    // Move the input's data, a partial frame if any, to storage from the heap,
    // so that the input holds none of its pool's slots.
    #[cold]
    #[inline(never)]
    fn return_to_heap(input: &mut StreamBuffer) {
        let mut heap = StreamBuffer::with_read_size(input.read_size());
        heap.extend(input.data());
        *input = heap;
    }

    // Process the input, returning the DATA bytes then unread.
    fn receive(&self, input: &mut StreamBuffer, now: Instant) -> Result<usize, Error> {
        let mut state = self.lock();
        let result = state.connection.receive(input, now);
        self.settle(&mut state, result)?;
        Ok(state.connection.unread_size())
    }

    // Dispatch the connection's events, and end it on its error.
    fn settle(&self, state: &mut State, result: Result<(), ConnectionError>) -> Result<(), Error> {
        self.dispatch(state);
        // Settings, closed streams and GOAWAY change what a client may open.
        wake_all(&mut state.capacity);
        wake_all(&mut state.ends);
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
                    // The oldest retired stream's signal, renewed if
                    // nothing holds it, or else a new child of the
                    // connection's.
                    let cancellation = state
                        .spares
                        .as_mut()
                        .expect("a server keeps its streams' signals")
                        .child();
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
                        state.interrupt_room(stream);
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
        wake_all(&mut state.capacity);
        wake_all(&mut state.ends);
        state.end_room();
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
                    state.made_room();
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
    /// [`Driver::poll_accept_into`] writes it where the caller keeps it
    /// instead.
    pub fn poll_accept(&self, context: &mut Context<'_>) -> Poll<Option<Incoming>> {
        let mut slot = None;
        self.poll_accept_into(context, &mut slot).map(|_| slot)
    }

    /// The next request, on a server, written into `slot` rather than
    /// returned: `true` once it is there, and `false` once the connection
    /// has ended. A caller that keeps `slot` where it serves each request
    /// saves moving the request through the poll. Whatever `slot` held is
    /// dropped first, before the driver is locked, so that what its drop
    /// runs, such as a body's abandon, which wakes the writer, runs with the
    /// driver unlocked. `slot` then holds a request exactly when this
    /// returns `true`.
    pub fn poll_accept_into(
        &self,
        context: &mut Context<'_>,
        slot: &mut Option<Incoming>,
    ) -> Poll<bool> {
        *slot = None;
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
            *slot = Some(Incoming {
                stream: id,
                request: Request::from_parts(head, body),
                cancellation: entry.cancellation.clone(),
            });
            return Poll::Ready(true);
        }
        if state.ended.is_some() {
            return Poll::Ready(false);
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
    /// with `CANCEL`, and so is a switched stream its peer has not ended,
    /// which RFC 8441 §5 maps to a reset of the switched connection. A
    /// stream the driver has no entry for, forgotten or with its request not
    /// yet arrived whole, is left alone.
    pub fn finish(&self, id: StreamId) {
        let mut state = self.lock();
        if state.streams.get(&id).is_none() {
            return;
        }
        if state.connection.is_unfinished(id) {
            self.reset(&mut state, id, ErrorCode::CANCEL);
        }
        let entry = state
            .streams
            .get_mut(&id)
            .expect("a reset keeps the stream's entry");
        entry.sending = false;
        state.retire(id);
        wake_all(&mut state.capacity);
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
            state.interrupt_room(id);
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
                self.interrupt_room(id);
            }
            self.retire(id);
            wake_all(&mut self.capacity);
        }
    }

    // Forget a stream once its exchange is done and no more input will come.
    fn retire(&mut self, id: StreamId) {
        if let Some(entry) = self
            .streams
            .get_mut(&id)
            .filter(|entry| !entry.sending && !entry.receiving && entry.queue.is_done())
        {
            // A server offers the stream's signal to its pool, for a new
            // stream to renew; a client's is dropped with the entry.
            if let Some(spares) = &mut self.spares {
                spares.recycle(std::mem::replace(
                    &mut entry.cancellation,
                    Cancellation::never(),
                ));
            }
            // A sender still waiting for room learns the stream is gone.
            self.interrupt_room(id);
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

// The waker of the reader's timer: it notes that the timer rang, and wakes
// the reader to meet it. It holds the connection's state weakly, so that a
// clock keeping the waker longer than the timer does not keep the state.
struct Alarm {
    shared: Weak<Shared>,
    rang: AtomicBool,
}

impl Wake for Alarm {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.rang.store(true, Ordering::Release);
        // The reader is woken after the state's lock is released, as the
        // timer may ring on another thread at any time.
        let Some(shared) = self.shared.upgrade() else {
            return;
        };
        let waker = lock(&shared.state).reader_waker.take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

// Register a waiter for a change, once: a task polled again while it waits,
// as one woken for another reason is, is not added again.
fn register(wakers: &mut Vec<Waker>, context: &Context<'_>) {
    if !wakers.iter().any(|waker| waker.will_wake(context.waker())) {
        wakers.push(context.waker().clone());
    }
}

// Wake every waiter for a change. Many calls, as each read's settling,
// find none, so those return without the drain's work.
fn wake_all(wakers: &mut Vec<Waker>) {
    if !wakers.is_empty() {
        wakers.drain(..).for_each(Waker::wake);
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
