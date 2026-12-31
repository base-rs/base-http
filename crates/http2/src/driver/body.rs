// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Incoming bodies: each stream's received data waits in a queue of its
//! own, which the driver fills and the body reads. A read returns the
//! credit for what it hands over through the connection's [`Signal`], and
//! dropping a body abandons the rest. Neither locks the connection, so a
//! response body that reads a request body of the same connection can be
//! read while the connection is locked to send it.

use super::Error;
use crate::frame::StreamId;
use base_http::{
    Fields,
    body::{BodyError, BufferList, End, Read, ReadableBody},
};
use base_scheduler::Cancellation;
use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll, Waker},
};

pub(super) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic while locked leaves plain data, which stays usable.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What bodies tell the driver's writer, which they wake: credit to return
/// and input abandoned. What changes under the driver's state wakes the
/// writer there.
#[derive(Debug, Default)]
pub(super) struct Signal {
    inner: Mutex<Notes>,
}

#[derive(Debug, Default)]
pub(super) struct Notes {
    pub(super) credit: Vec<(StreamId, usize)>,
    pub(super) abandoned: Vec<StreamId>,
    waker: Option<Waker>,
}

impl Signal {
    fn credit(&self, id: StreamId, size: usize) {
        let mut notes = lock(&self.inner);
        match notes.credit.last_mut() {
            Some((last, total)) if *last == id => *total += size,
            _ => notes.credit.push((id, size)),
        }
        let waker = notes.waker.take();
        drop(notes);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn abandon(&self, id: StreamId, unread: usize) {
        let mut notes = lock(&self.inner);
        if unread != 0 {
            notes.credit.push((id, unread));
        }
        notes.abandoned.push(id);
        let waker = notes.waker.take();
        drop(notes);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Take the notes into `into`, whose vectors are empty, registering the
    /// writer to be woken by the next.
    pub(super) fn take(&self, context: &mut Context<'_>, into: &mut Notes) {
        let mut notes = lock(&self.inner);
        std::mem::swap(&mut notes.credit, &mut into.credit);
        std::mem::swap(&mut notes.abandoned, &mut into.abandoned);
        match &notes.waker {
            Some(waker) if waker.will_wake(context.waker()) => {}
            _ => notes.waker = Some(context.waker().clone()),
        }
    }
}

/// One stream's received data.
#[derive(Debug)]
pub(super) struct Queue {
    id: StreamId,
    signal: Arc<Signal>,
    input: Mutex<Input>,
}

#[derive(Debug, Default)]
struct Input {
    data: BufferList,
    // Whether the end was received, whether or not it was read.
    ended: bool,
    // The end, with any trailers, until read.
    end: Option<End>,
    error: Option<BodyError>,
    abandoned: bool,
    waker: Option<Waker>,
}

impl Input {
    fn wake(&mut self) {
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }
}

impl Queue {
    pub(super) fn new(id: StreamId, signal: Arc<Signal>, ended: bool) -> Self {
        Self {
            id,
            signal,
            input: Mutex::new(Input {
                ended,
                end: ended.then(End::new),
                ..Input::default()
            }),
        }
    }

    /// Queue received data, ending the input with it when `end`. False
    /// when the input was abandoned, so the data's credit returns at once.
    pub(super) fn push(&self, data: base_http::body::SharedBuffer, end: bool) -> bool {
        let mut input = lock(&self.input);
        if input.abandoned {
            return false;
        }
        input.data.give(data);
        if end {
            input.ended = true;
            input.end = Some(End::new());
        }
        input.wake();
        true
    }

    /// End the input, with trailers when they were received.
    pub(super) fn end(&self, trailers: Option<Fields>) {
        let mut input = lock(&self.input);
        input.ended = true;
        input.end = Some(trailers.map_or_else(End::new, End::with_trailers));
        input.wake();
    }

    /// Fail reads once the queued data is read, unless the input ended.
    pub(super) fn fail(&self, error: &Error) {
        let mut input = lock(&self.input);
        if !input.ended && input.error.is_none() {
            input.error = Some(BodyError::new(error.clone()));
            input.wake();
        }
    }

    /// The body's whole size, once its end is queued: the data not yet
    /// read, which is all of it before the body is read.
    pub(super) fn ended_size(&self) -> Option<u64> {
        let input = lock(&self.input);
        input.ended.then_some(input.data.len() as u64)
    }

    /// Whether no more input will be queued.
    pub(super) fn is_done(&self) -> bool {
        let input = lock(&self.input);
        input.ended || input.error.is_some() || input.abandoned
    }
}

/// A stream's queue, or none for an input that ended with its head, which
/// nothing more is queued to, so a request without a body costs no queue.
#[derive(Clone, Debug)]
pub(super) struct Inbox(Option<Arc<Queue>>);

impl Inbox {
    pub(super) fn new(id: StreamId, signal: Arc<Signal>, ended: bool) -> Self {
        Self((!ended).then(|| Arc::new(Queue::new(id, signal, false))))
    }

    pub(super) fn push(&self, data: base_http::body::SharedBuffer, end: bool) -> bool {
        self.0.as_ref().is_some_and(|queue| queue.push(data, end))
    }

    pub(super) fn end(&self, trailers: Option<Fields>) {
        if let Some(queue) = &self.0 {
            queue.end(trailers);
        }
    }

    pub(super) fn fail(&self, error: &Error) {
        if let Some(queue) = &self.0 {
            queue.fail(error);
        }
    }

    pub(super) fn ended_size(&self) -> Option<u64> {
        self.0.as_ref().map_or(Some(0), |queue| queue.ended_size())
    }

    pub(super) fn is_done(&self) -> bool {
        self.0.as_ref().is_none_or(|queue| queue.is_done())
    }
}

/// A received message's body: a request's, on a server, or a response's,
/// on a client. Reading returns the data's flow-control credit to the peer;
/// dropping or closing the body before its end abandons the rest of the
/// input, as [`Connection::abandon`](crate::Connection::abandon) describes.
///
/// Its data may share the storage the connection read it into, a slot of
/// the connection's input pool, which a piece keeps allocated, with the
/// rest of the pool's 360 KiB, for as long as it is held, after the
/// connection ends too. Copy data kept beyond the exchange, such as a body
/// cached, rather than keep the pieces read.
#[derive(Debug)]
pub struct IncomingBody {
    queue: Inbox,
    size: Option<u64>,
    ended: bool,
}

impl IncomingBody {
    pub(super) fn new(queue: Inbox, size: Option<u64>) -> Self {
        Self {
            queue,
            size,
            ended: false,
        }
    }

    // Take what is available: `None` when nothing is and the end is not known,
    // registering `waker` to be woken when something is.
    fn take(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        waker: Option<&Waker>,
    ) -> Option<Result<Read, BodyError>> {
        if self.ended {
            return Some(Ok(Read::ended()));
        }
        let Some(queue) = &self.queue.0 else {
            self.ended = true;
            return Some(Ok(Read::last(0, None)));
        };
        let mut input = lock(&queue.input);
        let mut size = 0;
        while size < limit {
            let Some(piece) = input.data.take_front(limit - size) else {
                break;
            };
            size += piece.len();
            buffer.give(piece);
        }
        let end = if input.data.is_empty() {
            input.end.take()
        } else {
            None
        };
        let result = if size != 0 || end.is_some() {
            self.ended = end.is_some();
            Some(Ok(Read { size, end }))
        } else if let Some(error) = &input.error {
            Some(Err(error.clone()))
        } else {
            // A read polled again by the same task keeps the waker it
            // stored, rather than cloning it on every poll.
            if let Some(waker) = waker {
                match &input.waker {
                    Some(stored) if stored.will_wake(waker) => {}
                    _ => input.waker = Some(waker.clone()),
                }
            }
            None
        };
        drop(input);
        if size != 0 {
            queue.signal.credit(queue.id, size);
        }
        result
    }

    fn poll_take(
        &mut self,
        context: &mut Context<'_>,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Poll<Result<Read, BodyError>> {
        if limit == 0 {
            // A read at a limit of 0 waits for nothing.
            return Poll::Ready(self.take(buffer, 0, None).unwrap_or(Ok(Read::more(0))));
        }
        match self.take(buffer, limit, Some(context.waker())) {
            Some(result) => Poll::Ready(result),
            None => Poll::Pending,
        }
    }

    fn abandon(&mut self) {
        if self.ended {
            return;
        }
        self.ended = true;
        let Some(queue) = &self.queue.0 else {
            return;
        };
        let mut input = lock(&queue.input);
        if input.ended && input.data.is_empty() {
            return;
        }
        input.abandoned = true;
        let unread = input.data.len();
        input.data.clear();
        drop(input);
        queue.signal.abandon(queue.id, unread);
    }
}

impl Drop for IncomingBody {
    fn drop(&mut self) {
        self.abandon();
    }
}

impl ReadableBody for IncomingBody {
    type Error = BodyError;

    fn is_empty(&self) -> bool {
        let Some(queue) = self.queue.0.as_ref().filter(|_| !self.ended) else {
            return true;
        };
        let input = lock(&queue.input);
        input.data.is_empty() && input.ended
    }

    fn length(&self) -> Option<u64> {
        self.size
    }

    // The stream's input is the connection's to fill, under its own lock,
    // whatever task reads it, so the body moves as it is.
    fn take_remote(&mut self) -> Option<impl ReadableBody + 'static + use<>> {
        let ended = Self {
            queue: Inbox(None),
            size: self.size,
            ended: true,
        };
        Some(std::mem::replace(self, ended))
    }

    /// Any HTTP/2 message may end with trailers, until its end arrives
    /// without them.
    fn may_have_trailers(&self) -> bool {
        let Some(queue) = self.queue.0.as_ref().filter(|_| !self.ended) else {
            return false;
        };
        let input = lock(&queue.input);
        !input.ended
            || input
                .end
                .as_ref()
                .is_some_and(|end| end.trailers().is_some())
    }

    fn close(&mut self, _error: Option<Self::Error>) {
        self.abandon();
    }

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Self::Error> {
        cancellation.check()?;
        if cancellation.is_never() {
            return poll_fn(|context| self.poll_take(context, buffer, limit)).await;
        }
        let mut cancelled = pin!(cancellation.cancelled());
        poll_fn(|context| {
            if let Poll::Ready(result) = self.poll_take(context, buffer, limit) {
                return Poll::Ready(result);
            }
            cancelled
                .as_mut()
                .poll(context)
                .map(|()| Err(BodyError::Cancelled))
        })
        .await
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, Self::Error> {
        self.take(buffer, limit, None).transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_lite::future::{block_on, poll_once};

    fn read(body: &mut IncomingBody, limit: usize) -> Read {
        block_on(body.read(&mut BufferList::new(), limit, &Cancellation::never())).unwrap()
    }

    #[test]
    fn a_request_that_ended_with_its_head_has_no_queue() {
        let inbox = Inbox::new(StreamId::new(1), Arc::default(), true);
        assert!(inbox.0.is_none());
        // Nothing is queued to it, and ending or failing it changes nothing.
        assert!(!inbox.push(base_http::body::SharedBuffer::from(b"x".to_vec()), true));
        inbox.end(None);
        inbox.fail(&Error::Closed);
        assert_eq!(inbox.ended_size(), Some(0));
        assert!(inbox.is_done());
        let mut body = IncomingBody::new(inbox, Some(0));
        assert!(body.is_empty());
        assert!(!body.may_have_trailers());
        assert_eq!(read(&mut body, 10), Read::last(0, None));
        assert_eq!(read(&mut body, 0), Read::ended());
        body.close(None);
    }

    #[test]
    fn reads_wait_for_data_until_cancelled() {
        let signal = Arc::<Signal>::default();
        let inbox = Inbox::new(StreamId::new(1), signal, false);
        let mut body = IncomingBody::new(inbox.clone(), None);
        // A read at a limit of 0 waits for nothing.
        assert_eq!(read(&mut body, 0), Read::more(0));

        let cancelled = Cancellation::new();
        cancelled.cancel();
        let mut buffer = BufferList::new();
        let result = block_on(body.read(&mut buffer, 10, &cancelled));
        assert!(matches!(result, Err(BodyError::Cancelled)));

        let cancellation = Cancellation::new();
        {
            let mut reading = pin!(body.read(&mut buffer, 10, &cancellation));
            assert!(block_on(poll_once(reading.as_mut())).is_none());
            cancellation.cancel();
            assert!(matches!(block_on(reading), Err(BodyError::Cancelled)));
        }

        // Closing abandons the input: what arrives later is refused.
        body.close(None);
        assert!(body.is_empty());
        assert!(!inbox.push(base_http::body::SharedBuffer::from(b"x".to_vec()), false));
    }

    #[test]
    fn a_body_moves_to_be_read_by_another_task_and_leaves_an_ended_one() {
        let inbox = Inbox::new(StreamId::new(1), Arc::default(), false);
        let body = IncomingBody::new(inbox.clone(), Some(2));
        let never = Cancellation::never();
        let (mut remote, relaying) = base_http::body::relay(body, 1, 1, &never);
        // The body moved, so there is nothing to relay.
        assert!(block_on(poll_once(relaying)).is_some());
        assert!(inbox.push(base_http::body::SharedBuffer::from(b"ab".to_vec()), true));
        let reader = std::thread::spawn(move || {
            let mut buffer = BufferList::new();
            let read = block_on(remote.read(&mut buffer, 10, &Cancellation::never()));
            (read.unwrap(), buffer.front().map(<[u8]>::to_vec))
        });
        assert_eq!(
            reader.join().unwrap(),
            (Read::last(2, None), Some(b"ab".to_vec()))
        );

        // What `take_remote` leaves is ended, and reads as ended.
        let inbox = Inbox::new(StreamId::new(3), Arc::default(), false);
        let mut body = IncomingBody::new(inbox, Some(4));
        let moved = body.take_remote();
        assert!(moved.is_some());
        assert!(body.is_empty());
        assert_eq!(body.length(), Some(4));
        assert_eq!(read(&mut body, 10), Read::ended());
    }

    #[test]
    fn abandoning_input_wakes_the_writer_once() {
        struct Count(std::sync::atomic::AtomicUsize);
        impl std::task::Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let count = Arc::new(Count(Default::default()));
        let waker = Waker::from(count.clone());
        let signal = Signal::default();
        let mut notes = Notes::default();
        signal.take(&mut Context::from_waker(&waker), &mut notes);
        signal.abandon(StreamId::new(1), 5);
        signal.abandon(StreamId::new(3), 0);
        assert_eq!(count.0.load(std::sync::atomic::Ordering::Relaxed), 1);
        signal.take(&mut Context::from_waker(&waker), &mut notes);
        assert_eq!(notes.credit, [(StreamId::new(1), 5)]);
        assert_eq!(notes.abandoned, [StreamId::new(1), StreamId::new(3)]);
    }
}
