// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! `relay` and `RemoteBody`: a body only its own task may read reaches
//! another through a relay that keeps its backpressure, and a body that may
//! move does so.

use base_http::Fields;
use base_http::body::{
    Available, BodyError, BufferList, Read, ReadableBody, RemoteBody, SharedBuffer, relay,
};
use base_scheduler::{Cancellation, Cancelled};
use futures_lite::future::{block_on, poll_once, zip};
use std::pin::pin;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

fn trailers() -> Fields {
    Fields::try_from_pairs([("checksum", "1")]).expect("valid trailers")
}

// A body over borrowed bytes, so not `'static`, read in pieces of at most
// `piece` bytes, which may fail once `fail_at` bytes are read, and which
// records how far it was read and whether it was closed.
struct Borrowed<'a> {
    data: &'a [u8],
    piece: usize,
    position: Arc<AtomicUsize>,
    closed: Arc<AtomicBool>,
    fail_at: Option<usize>,
    trailers: Option<Fields>,
}

impl<'a> Borrowed<'a> {
    fn new(data: &'a [u8], piece: usize) -> Self {
        Self {
            data,
            piece,
            position: Arc::default(),
            closed: Arc::default(),
            fail_at: None,
            trailers: None,
        }
    }
}

impl ReadableBody for Borrowed<'_> {
    type Error = BodyError;

    fn length(&self) -> Option<u64> {
        Some(self.data.len() as u64)
    }
    fn close(&mut self, _error: Option<BodyError>) {
        self.closed.store(true, Ordering::Relaxed);
    }
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, BodyError> {
        cancellation.check()?;
        let position = self.position.load(Ordering::Relaxed);
        if self.fail_at.is_some_and(|at| position >= at) {
            return Err(BodyError::new(std::io::Error::other("broken")));
        }
        let size = self.piece.min(limit).min(self.data.len() - position);
        buffer.push(SharedBuffer::from(
            self.data[position..position + size].to_vec(),
        ));
        self.position.store(position + size, Ordering::Relaxed);
        if position + size == self.data.len() {
            return Ok(Read::last(size, self.trailers.take()));
        }
        Ok(Read::more(size))
    }
}

// A body's data and trailers, read to its end.
type Drained = Result<(Vec<u8>, Option<Fields>), BodyError>;

async fn drain(body: &mut impl ReadableBody<Error = BodyError>) -> Drained {
    let never = Cancellation::never();
    let mut buffer = BufferList::new();
    let mut data = Vec::new();
    loop {
        let read = body.read(&mut buffer, usize::MAX, &never).await?;
        while let Some(front) = buffer.front() {
            data.extend_from_slice(front);
            let size = front.len();
            buffer.advance(size);
        }
        if let Some(end) = read.end {
            return Ok((data, end.into_trailers()));
        }
    }
}

fn spawn_drain<M: ReadableBody + 'static>(
    mut body: RemoteBody<M>,
) -> std::thread::JoinHandle<Drained> {
    std::thread::spawn(move || block_on(drain(&mut body)))
}

#[test]
fn a_body_only_its_task_may_read_is_relayed_to_another_thread() {
    let data: Vec<u8> = (0..=255).cycle().take(10_000).collect();
    let mut body = Borrowed::new(&data, 700);
    body.trailers = Some(trailers());
    let never = Cancellation::never();
    let (remote, relaying) = relay(body, 1024, 4, &never);
    assert_eq!(remote.length(), Some(10_000));
    let reader = spawn_drain(remote);
    block_on(relaying);
    let (received, received_trailers) = reader.join().unwrap().unwrap();
    assert_eq!(received, data);
    assert_eq!(received_trailers, Some(trailers()));
}

#[test]
fn a_relay_waits_while_the_remote_body_is_full() {
    let data = [7u8; 64];
    let body = Borrowed::new(&data, 4);
    let position = Arc::clone(&body.position);
    let never = Cancellation::never();
    let (mut remote, relaying) = relay(body, 8, 2, &never);
    let mut relaying = pin!(relaying);
    // Two pieces of four bytes fill the pair, and the relay waits, having
    // read one piece more that it holds until there is room.
    assert!(block_on(poll_once(relaying.as_mut())).is_none());
    assert_eq!(position.load(Ordering::Relaxed), 12);
    let mut buffer = BufferList::new();
    assert_eq!(
        remote.try_read(&mut buffer, usize::MAX).unwrap(),
        Some(Read::more(8))
    );
    assert!(block_on(poll_once(relaying.as_mut())).is_none());
    assert_eq!(position.load(Ordering::Relaxed), 20);
    // The rest follows as the remote body is read.
    let ((data, _), ()) = block_on(zip(async { drain(&mut remote).await.unwrap() }, relaying));
    assert_eq!(data.len(), 56);
}

#[test]
fn a_failed_read_fails_the_remote_body_with_its_error() {
    let data = [1u8; 32];
    let mut body = Borrowed::new(&data, 8);
    body.fail_at = Some(16);
    let never = Cancellation::never();
    let (mut remote, relaying) = relay(body, 64, 8, &never);
    let (result, ()) = block_on(zip(drain(&mut remote), relaying));
    let Err(BodyError::Failed(error)) = result else {
        panic!("the body's own error: {result:?}");
    };
    assert_eq!(error.to_string(), "broken");
}

#[test]
fn a_remote_body_closed_closes_the_relayed_body_and_ends_the_relay() {
    let data = [1u8; 64];
    let body = Borrowed::new(&data, 4);
    let closed = Arc::clone(&body.closed);
    let never = Cancellation::never();
    let (mut remote, relaying) = relay(body, 8, 2, &never);
    let mut relaying = pin!(relaying);
    assert!(block_on(poll_once(relaying.as_mut())).is_none());
    remote.close(None);
    block_on(relaying);
    assert!(closed.load(Ordering::Relaxed));
}

#[test]
fn a_cancelled_relay_closes_the_body_and_fails_the_remote_body() {
    let data = [1u8; 64];
    let body = Borrowed::new(&data, 4);
    let closed = Arc::clone(&body.closed);
    let cancellation = Cancellation::new();
    let (mut remote, relaying) = relay(body, 8, 2, &cancellation);
    let mut relaying = pin!(relaying);
    // The relay waits for room, and is cancelled there.
    assert!(block_on(poll_once(relaying.as_mut())).is_none());
    cancellation.cancel();
    block_on(relaying);
    assert!(closed.load(Ordering::Relaxed));
    // A failure discards what was queued.
    assert!(matches!(
        block_on(drain(&mut remote)),
        Err(BodyError::Cancelled)
    ));
}

#[test]
fn a_relay_dropped_abandons_the_remote_body() {
    let data = [1u8; 64];
    let never = Cancellation::never();
    let (mut remote, relaying) = relay(Borrowed::new(&data, 4), 8, 2, &never);
    {
        let mut relaying = pin!(relaying);
        assert!(block_on(poll_once(relaying.as_mut())).is_none());
    }
    assert!(matches!(
        block_on(drain(&mut remote)),
        Err(BodyError::Abandoned)
    ));
}

// A `'static` body that may move, whose errors are `E`, and which records
// the error it was closed with.
struct Movable<E> {
    data: Option<Vec<u8>>,
    closed_with: Arc<Mutex<Option<Option<String>>>>,
    error: std::marker::PhantomData<fn() -> E>,
}

impl<E> Movable<E> {
    fn new(data: &[u8]) -> Self {
        Self {
            data: Some(data.to_vec()),
            closed_with: Arc::default(),
            error: std::marker::PhantomData,
        }
    }
}

impl<E: std::error::Error + Send + Sync + From<Cancelled> + 'static> ReadableBody for Movable<E> {
    type Error = E;

    fn close(&mut self, error: Option<E>) {
        *self.closed_with.lock().unwrap() = Some(error.map(|error| error.to_string()));
    }
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, E> {
        cancellation.check()?;
        let data = self.data.take().unwrap_or_default();
        let size = data.len();
        if size != 0 {
            buffer.push(SharedBuffer::from(data));
        }
        Ok(Read::last(size, None))
    }
    fn take_remote(&mut self) -> Option<impl ReadableBody + 'static + use<E>> {
        Some(Self {
            data: self.data.take(),
            closed_with: Arc::clone(&self.closed_with),
            error: std::marker::PhantomData,
        })
    }
}

#[test]
fn a_body_that_may_move_moves_and_relays_nothing() {
    let body = Movable::<BodyError>::new(b"moved");
    let never = Cancellation::never();
    let (remote, relaying) = relay(body, 1, 1, &never);
    // Nothing to relay: the future is ready at once.
    assert!(block_on(poll_once(relaying)).is_some());
    let (data, trailers) = spawn_drain(remote).join().unwrap().unwrap();
    assert_eq!(data, b"moved");
    assert_eq!(trailers, None);
}

#[test]
fn closing_a_moved_body_passes_its_error_on_only_as_its_own_type() {
    let never = Cancellation::never();
    let body = Movable::<BodyError>::new(b"x");
    let closed_with = Arc::clone(&body.closed_with);
    let (mut remote, _relaying) = relay(body, 1, 1, &never);
    remote.close(Some(BodyError::Closed));
    assert_eq!(
        *closed_with.lock().unwrap(),
        Some(Some(BodyError::Closed.to_string()))
    );

    // A body whose errors are another type is closed without one.
    let body = Movable::<Cancelled>::new(b"x");
    let closed_with = Arc::clone(&body.closed_with);
    let (mut remote, _relaying) = relay(body, 1, 1, &never);
    remote.close(Some(BodyError::Closed));
    assert_eq!(*closed_with.lock().unwrap(), Some(None));
}

#[test]
fn a_remote_body_may_cross_threads() {
    fn moves<T: Send + 'static>(_: &T) {}
    let data = [0u8; 4];
    let never = Cancellation::never();
    let (remote, _relaying) = relay(Borrowed::new(&data, 4), 4, 1, &never);
    moves(&remote);
}

// A body that only its task may read, whose errors are base-scheduler's
// `Cancelled` rather than `BodyError`s, which promises no trailers, and
// whose read waits until it is cancelled.
#[derive(Default)]
struct Waiting {
    closed: Arc<AtomicBool>,
}

impl ReadableBody for Waiting {
    type Error = Cancelled;

    fn may_have_trailers(&self) -> bool {
        false
    }
    fn close(&mut self, _error: Option<Cancelled>) {
        self.closed.store(true, Ordering::Relaxed);
    }
    async fn read(
        &mut self,
        _buffer: &mut BufferList,
        _limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Cancelled> {
        cancellation.cancelled().await;
        Err(Cancelled)
    }
}

#[test]
fn a_relay_cancelled_while_reading_fails_the_remote_body_as_cancelled_whatever_the_error_type() {
    let body = Waiting::default();
    let closed = Arc::clone(&body.closed);
    let cancellation = Cancellation::new();
    let (mut remote, relaying) = relay(body, 8, 2, &cancellation);
    let mut relaying = pin!(relaying);
    // The relay waits in the body's read, and is cancelled there.
    assert!(block_on(poll_once(relaying.as_mut())).is_none());
    cancellation.cancel();
    block_on(relaying);
    assert!(closed.load(Ordering::Relaxed));
    assert!(matches!(
        block_on(drain(&mut remote)),
        Err(BodyError::Cancelled)
    ));
}

#[test]
fn a_relayed_body_keeps_its_promise_of_no_trailers() {
    let never = Cancellation::never();
    let (remote, _relaying) = relay(Waiting::default(), 8, 2, &never);
    assert!(!remote.may_have_trailers());
    // A body that may have trailers still says so.
    let data = [0u8; 4];
    let (remote, _relaying) = relay(Borrowed::new(&data, 4), 4, 1, &never);
    assert!(remote.may_have_trailers());
}

#[test]
#[should_panic(expected = "body size limit must be positive")]
fn a_moved_body_checks_the_relays_limits_too() {
    let never = Cancellation::never();
    let _ = relay(Movable::<BodyError>::new(b"x"), 0, 1, &never);
}

#[test]
#[should_panic(expected = "body chunk count limit is above the queue's length limit")]
fn a_moved_body_checks_the_chunk_count_limit_too() {
    let never = Cancellation::never();
    let _ = relay(Movable::<BodyError>::new(b"x"), 1, usize::MAX, &never);
}

// A `'static` body that may move, whose answers differ from the defaults,
// and whose `try_read` fails, so that a moved body is seen to pass each on.
struct Answering;

impl ReadableBody for Answering {
    type Error = BodyError;

    fn is_empty(&self) -> bool {
        true
    }
    fn length(&self) -> Option<u64> {
        Some(7)
    }
    fn may_have_trailers(&self) -> bool {
        false
    }
    fn is_rewindable(&self) -> bool {
        true
    }
    fn rewind(&mut self) -> bool {
        true
    }
    fn close(&mut self, _error: Option<BodyError>) {}
    async fn read(
        &mut self,
        _buffer: &mut BufferList,
        _limit: usize,
        _cancellation: &Cancellation,
    ) -> Result<Read, BodyError> {
        Ok(Read::ended())
    }
    fn try_read(
        &mut self,
        _buffer: &mut BufferList,
        _limit: usize,
    ) -> Result<Option<Read>, BodyError> {
        Err(BodyError::Closed)
    }
    fn available(&self) -> Available {
        Available::last(0)
    }
    fn take_remote(&mut self) -> Option<impl ReadableBody + 'static + use<>> {
        Some(Self)
    }
}

#[test]
fn a_moved_body_answers_as_the_body_does() {
    let never = Cancellation::never();
    let (mut remote, _relaying) = relay(Answering, 8, 2, &never);
    assert!(remote.is_empty());
    assert_eq!(remote.length(), Some(7));
    assert!(!remote.may_have_trailers());
    assert!(remote.is_rewindable());
    assert!(remote.rewind());
    assert_eq!(remote.available(), Available::last(0));
    let mut buffer = BufferList::new();
    assert!(remote.try_read(&mut buffer, usize::MAX).is_err());
}

#[test]
fn a_relayed_body_answers_as_its_reader_does_and_cannot_rewind() {
    let data = [0u8; 4];
    let never = Cancellation::never();
    let (mut remote, relaying) = relay(Borrowed::new(&data, 4), 8, 2, &never);
    assert!(!remote.is_empty());
    assert!(!remote.is_rewindable());
    assert!(!remote.rewind());
    assert_eq!(remote.available(), Available::UNKNOWN);
    block_on(relaying);
    assert!(!remote.is_empty());
    assert_eq!(remote.available(), Available::last(4));
}

#[test]
fn a_body_lent_by_reference_moves_as_the_body_would() {
    let mut body = Movable::<BodyError>::new(b"lent");
    let lent = &mut body;
    let mut moved = ReadableBody::take_remote(&mut &mut *lent).expect("a body that may move");
    let mut buffer = BufferList::new();
    let read = block_on(moved.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
    assert_eq!(read, Read::last(4, None));
    assert!(ReadableBody::take_remote(&mut &mut *lent).is_some());
}
