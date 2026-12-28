// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Request input lent to one request body at a time.
//!
//! A server connection reads each request head itself, then lends its input to
//! the request body, which borrows it for one read at a time. The body is
//! therefore an independent value: a handler can pass it to work that outlives
//! the call, such as a client writing it upstream. Between reads the input
//! rests with the connection's shared slot, so the connection can take it back
//! whenever the body is not reading, and a read in progress when it does so
//! stops at once.
use crate::{
    Error, Exchange, IncomingBody, RequestReader,
    input::{BodyState, Framing},
};
use base_endpoint::stream::ReadableStream;
use base_http::{
    Request,
    body::{BufferList, Read, ReadableBody},
};
use base_scheduler::Cancellation;
use std::{
    future::{Future, poll_fn},
    io,
    pin::pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Poll, Waker},
};

struct Slot<R> {
    state: Mutex<State<R>>,
}

struct State<R> {
    /// The input while it rests between body reads.
    reader: Option<Box<RequestReader<R>>>,
    /// The lane that may borrow the input; earlier lanes are refused.
    generation: u64,
    /// Whether the current lane's body still exists and is not closed.
    held: bool,
    /// The connection took the input back while the body could still read.
    reclaimed: bool,
    /// The connection waiting for the input to rest.
    connection: Option<Waker>,
    /// A body read waiting for input, which a reclaim must stop.
    borrower: Option<Waker>,
}

impl<R> Slot<R> {
    fn lock(&self) -> MutexGuard<'_, State<R>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn register(slot: &mut Option<Waker>, waker: &Waker) {
    match slot {
        Some(registered) if registered.will_wake(waker) => {}
        _ => *slot = Some(waker.clone()),
    }
}

/// A connection's request input, lent to one request body at a time.
///
/// [`read_request`](Self::read_request) returns a request whose body owns its
/// lane to this input rather than borrowing the connection, so it lives as
/// long as `R`. Before reading the next request, the connection waits until
/// the previous body has ended, or has been closed or dropped; a body that
/// outlives its handler, such as one a client is still forwarding, delays the
/// next request only until then. [`reclaim`](Self::reclaim) takes the input
/// back at once, as the connection does when it is cancelled or fails, after
/// which the body's reads fail with [`Error::Closed`].
///
/// The slot is allocated once per connection; lending and reading allocate
/// nothing further.
pub struct LentInput<R> {
    slot: Arc<Slot<R>>,
    /// The input while the connection holds it.
    reader: Option<Box<RequestReader<R>>>,
    /// The exchange of the request whose body holds the input.
    lent: Option<Exchange>,
    reclaimed: bool,
}

impl<R: ReadableStream> LentInput<R> {
    pub fn new(reader: RequestReader<R>) -> Self {
        Self {
            slot: Arc::new(Slot {
                state: Mutex::new(State {
                    reader: None,
                    generation: 0,
                    held: false,
                    reclaimed: false,
                    connection: None,
                    borrower: None,
                }),
            }),
            reader: Some(Box::new(reader)),
            lent: None,
            reclaimed: false,
        }
    }

    /// Wait until the previous request body has returned the input, then read
    /// the next request head and lend the input to its body. Clean EOF between
    /// requests returns `None`; partial heads are errors. Cancellation takes
    /// the input back, as [`reclaim`](Self::reclaim) does.
    pub async fn read_request(
        &mut self,
        cancellation: &Cancellation,
    ) -> Result<Option<(Request<LentBody<R>>, Exchange)>, Error> {
        self.read_request_with_idle(cancellation, cancellation)
            .await
    }

    /// Read the next request as [`read_request`](Self::read_request) does, but
    /// wait for its first byte with `idle`, and for the rest of it, and the
    /// previous body's return, with `cancellation`. A server stopping
    /// gracefully passes its connection's stop signal as `idle`, so that an
    /// idle connection ends at once while a request the client has begun
    /// sending, or has already sent behind another, is still read.
    pub async fn read_request_with_idle(
        &mut self,
        idle: &Cancellation,
        cancellation: &Cancellation,
    ) -> Result<Option<(Request<LentBody<R>>, Exchange)>, Error> {
        self.returned(cancellation).await?;
        if self.reclaimed {
            return Err(Error::Invalid("request input was taken back"));
        }
        let reader = self
            .reader
            .as_mut()
            .expect("returned input rests with the connection");
        let Some((head, exchange, framing, length)) =
            reader.read_request_head(idle, cancellation).await?
        else {
            return Ok(None);
        };
        // Input that can never change needs no lending: the body has already
        // ended, and the connection keeps its input for the next request.
        if exchange.is_settled() {
            let body = LentBody {
                lane: None,
                state: BodyState::new(exchange.clone(), framing, length, false, false),
            };
            return Ok(Some((Request::from_parts(head, body), exchange)));
        }
        let generation = {
            let mut state = self.slot.lock();
            state.generation += 1;
            state.held = true;
            state.reader = self.reader.take();
            state.generation
        };
        self.lent = Some(exchange.clone());
        let lane = Lane {
            slot: self.slot.clone(),
            generation,
        };
        let body = LentBody {
            lane: Some(lane),
            state: BodyState::new(exchange.clone(), framing, length, false, false),
        };
        Ok(Some((Request::from_parts(head, body), exchange)))
    }

    /// Wait until the lent body no longer needs the input: it has ended, and
    /// no protocol switch made it raw input, or it was closed or dropped. The
    /// body keeps working after an end, returning end without input. On
    /// cancellation, take the input back and report `Cancelled`.
    pub async fn returned(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        if self.reader.is_some() {
            return Ok(());
        }
        let exchange = self.lent.clone();
        let done = |exchange: &Option<Exchange>| {
            exchange
                .as_ref()
                .is_some_and(|exchange| exchange.is_complete() && !exchange.is_tunnel())
        };
        let mut cancelled = pin!(cancellation.cancelled());
        let reader = poll_fn(|cx| {
            if !cancellation.is_never() && cancelled.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            let mut state = self.slot.lock();
            if state.reader.is_some() && (!state.held || done(&exchange)) {
                state.generation += 1;
                state.held = false;
                return Poll::Ready(state.reader.take());
            }
            register(&mut state.connection, cx.waker());
            Poll::Pending
        })
        .await;
        match reader {
            Some(reader) => {
                self.reader = Some(reader);
                self.lent = None;
                Ok(())
            }
            None => {
                self.reclaim().await;
                Err(Error::Cancelled)
            }
        }
    }

    /// Take the input back now. A body read in progress stops, losing no
    /// input, and every later read of the lent body fails with
    /// [`Error::Closed`]. The input lends no further bodies.
    pub async fn reclaim(&mut self) {
        self.reclaimed = true;
        if self.reader.is_some() {
            return;
        }
        let borrower = {
            let mut state = self.slot.lock();
            state.reclaimed = true;
            state.borrower.take()
        };
        if let Some(borrower) = borrower {
            borrower.wake();
        }
        let reader = poll_fn(|cx| {
            let mut state = self.slot.lock();
            match state.reader.take() {
                Some(reader) => {
                    state.generation += 1;
                    state.held = false;
                    Poll::Ready(reader)
                }
                None => {
                    register(&mut state.connection, cx.waker());
                    Poll::Pending
                }
            }
        })
        .await;
        self.reader = Some(reader);
        self.lent = None;
    }

    /// The raw input of the latest exchange, which switched protocols after
    /// the input was taken back with [`reclaim`](Self::reclaim): the bytes
    /// after its head, from those read with it to those the transport has yet
    /// to deliver, read straight from the input for the borrow, rather than
    /// lent to a body for each read.
    ///
    /// A switched connection reads no further request, so it lends its input
    /// for the switched protocol, as hyper's `upgrade::on` hands over the
    /// connection with the bytes it read past the head, though here only for
    /// the borrow. Taken back before the switch, the input is never read raw
    /// by the lent body, whose reads then fail.
    ///
    /// # Panics
    ///
    /// If the connection does not hold its input, or its latest exchange did
    /// not switch.
    pub fn switched(&mut self) -> IncomingBody<'_, R> {
        let reader = self
            .reader
            .as_mut()
            .expect("the input is taken back before a switch");
        let exchange = reader
            .previous
            .clone()
            .filter(Exchange::is_tunnel)
            .expect("only a switched exchange has raw input");
        // With nothing buffered left for the protocol, the buffer goes until
        // a read smaller than the read size needs it.
        reader.release_drained();
        IncomingBody::new(reader, exchange, Framing::Fixed(0), None, true, false)
    }

    /// The input, while the connection holds it: before the first request,
    /// and after [`returned`](Self::returned) or [`reclaim`](Self::reclaim).
    pub fn input(&self) -> Option<&RequestReader<R>> {
        self.reader.as_deref()
    }

    /// Whether the held input can admit another request. Input still lent, or
    /// taken back from a body, cannot.
    pub fn is_reusable(&self) -> bool {
        !self.reclaimed && self.input().is_some_and(RequestReader::is_reusable)
    }

    /// Take the input back, then read and discard it, as
    /// [`RequestReader::discard`] does.
    pub async fn discard(&mut self, cancellation: &Cancellation) -> Result<(), Error> {
        self.reclaim().await;
        self.reader
            .as_mut()
            .expect("reclaimed input rests with the connection")
            .discard(cancellation)
            .await
    }

    /// Take the input back, then close it.
    pub async fn close(&mut self) -> io::Result<()> {
        self.reclaim().await;
        self.reader
            .as_mut()
            .expect("reclaimed input rests with the connection")
            .close()
            .await
    }
}

/// A request body that borrows its connection's [`LentInput`] for one read at
/// a time, so it borrows nothing and can outlive its exchange. It frames input
/// as [`IncomingBody`] does, and its reads are likewise
/// cancellation safe. Once the connection takes the input back, reads fail
/// with [`Error::Closed`]; a body that has ended, or was closed, keeps
/// returning end, unless its exchange switched, when an ended body would
/// read on as raw input, so it fails too.
pub struct LentBody<R> {
    /// The lane to the connection's input, absent for settled input, whose
    /// body has ended before it is read.
    lane: Option<Lane<R>>,
    state: BodyState,
}

impl<R: ReadableStream + Send> ReadableBody for LentBody<R> {
    type Error = Error;
    fn may_have_trailers(&self) -> bool {
        self.state.may_have_trailers()
    }
    fn is_empty(&self) -> bool {
        self.state.is_empty()
    }
    fn length(&self) -> Option<u64> {
        self.state.length()
    }
    fn close(&mut self, _: Option<Error>) {
        self.state.close();
        if let Some(lane) = &self.lane {
            lane.release();
        }
    }
    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Error> {
        cancellation.check()?;
        // A finished body needs no input, which its connection may already
        // have taken back for the next request.
        // Settled input has no lane, and its body has ended.
        match &self.lane {
            Some(lane) if !self.state.is_finished() => {
                lane.read(&mut self.state, buffer, limit, cancellation)
                    .await
            }
            _ => Ok(Read::ended()),
        }
    }
    fn try_read(&mut self, buffer: &mut BufferList, limit: usize) -> Result<Option<Read>, Error> {
        match &self.lane {
            Some(lane) if !self.state.is_finished() => {
                let mut input = lane.borrow()?;
                self.state.try_read(input.reader(), buffer, limit)
            }
            _ => Ok(Some(Read::ended())),
        }
    }
}

impl<R> Drop for LentBody<R> {
    fn drop(&mut self) {
        self.state.abandon_unfinished();
    }
}

/// A request body's lane to its connection's lent input.
struct Lane<R> {
    slot: Arc<Slot<R>>,
    generation: u64,
}

/// The input, borrowed for one body read.
struct Borrowed<'a, R> {
    slot: &'a Slot<R>,
    reader: Option<Box<RequestReader<R>>>,
}

impl<R> Borrowed<'_, R> {
    fn reader(&mut self) -> &mut RequestReader<R> {
        self.reader
            .as_mut()
            .expect("a borrow holds the input until dropped")
    }
}

impl<R> Drop for Borrowed<'_, R> {
    fn drop(&mut self) {
        let connection = {
            let mut state = self.slot.lock();
            state.reader = self.reader.take();
            state.borrower = None;
            state.connection.take()
        };
        if let Some(connection) = connection {
            connection.wake();
        }
    }
}

impl<R: ReadableStream> Lane<R> {
    fn borrow(&self) -> Result<Borrowed<'_, R>, Error> {
        let mut state = self.slot.lock();
        if state.reclaimed || state.generation != self.generation {
            return Err(Error::Closed);
        }
        // The connection takes the input only by advancing the generation or
        // reclaiming it, and this lane's own reads hold it only while borrowed.
        let reader = state
            .reader
            .take()
            .expect("a current lane finds its input at rest");
        Ok(Borrowed {
            slot: &self.slot,
            reader: Some(reader),
        })
    }

    /// Read once with the borrowed input, stopping if the connection
    /// takes it back meanwhile. A stopped read loses no input.
    async fn read(
        &self,
        state: &mut BodyState,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Error> {
        let mut input = self.borrow()?;
        let slot = input.slot;
        let mut read = pin!(state.read(input.reader(), buffer, limit, cancellation));
        poll_fn(|cx| {
            if let Poll::Ready(result) = read.as_mut().poll(cx) {
                return Poll::Ready(result);
            }
            let mut state = slot.lock();
            if state.reclaimed {
                return Poll::Ready(Err(Error::Closed));
            }
            register(&mut state.borrower, cx.waker());
            Poll::Pending
        })
        .await
    }
}

impl<R> Lane<R> {
    /// The body no longer reads: let the connection take the input back.
    fn release(&self) {
        let connection = {
            let mut state = self.slot.lock();
            if state.generation != self.generation || !state.held {
                return;
            }
            state.held = false;
            state.connection.take()
        };
        if let Some(connection) = connection {
            connection.wake();
        }
    }
}

impl<R> Drop for Lane<R> {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Options;
    use base_scheduler::OperationResult;
    use futures_lite::future::{block_on, poll_once};

    struct Bytes(&'static [u8]);
    impl ReadableStream for Bytes {
        async fn read_into(
            &mut self,
            buffer: &mut [u8],
            _: &Cancellation,
        ) -> OperationResult<usize> {
            self.try_read_into(buffer).map_err(Into::into)
        }
        fn try_read_into(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let n = self.0.len().min(buffer.len());
            buffer[..n].copy_from_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Ok(n)
        }
        async fn close(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    const POST: &[u8] = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello";

    fn lend(bytes: &'static [u8]) -> (LentInput<Bytes>, LentBody<Bytes>) {
        let mut input =
            LentInput::new(RequestReader::new(Bytes(bytes), Options::default()).unwrap());
        let (request, _) = block_on(input.read_request(&Cancellation::never()))
            .unwrap()
            .unwrap();
        (input, request.body)
    }

    #[test]
    fn a_lent_body_reports_its_framing() {
        let (_input, mut body) = lend(POST);
        assert_eq!(body.length(), Some(5));
        assert!(!body.may_have_trailers());
        assert!(!body.is_empty());
        let mut buffer = BufferList::new();
        let next = block_on(body.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
        assert_eq!(buffer.front(), Some(&b"hello"[..]));
        assert!(next.is_end());
        assert!(body.is_empty());
    }

    #[test]
    fn dropping_a_held_body_wakes_its_waiting_connection() {
        let (mut input, body) = lend(POST);
        let never = Cancellation::never();
        {
            let mut returned = pin!(input.returned(&never));
            assert!(block_on(poll_once(returned.as_mut())).is_none());
            drop(body);
            block_on(returned).unwrap();
        }
        // The unread body was abandoned, so the input cannot be reused.
        assert!(!input.is_reusable());
    }

    #[test]
    fn closing_a_held_body_wakes_its_waiting_connection_once() {
        let (mut input, mut body) = lend(POST);
        let never = Cancellation::never();
        {
            let mut returned = pin!(input.returned(&never));
            assert!(block_on(poll_once(returned.as_mut())).is_none());
            body.close(None);
            block_on(returned).unwrap();
        }
        // The input has returned, so closing again changes nothing.
        body.close(None);
        let mut buffer = BufferList::new();
        let next = block_on(body.read(&mut buffer, usize::MAX, &never)).unwrap();
        assert!(next.is_end() && buffer.is_empty());
    }

    #[test]
    fn taken_back_input_lends_no_further_bodies() {
        let (mut input, mut body) = lend(POST);
        block_on(input.reclaim());
        let closed =
            block_on(body.read(&mut BufferList::new(), usize::MAX, &Cancellation::never()))
                .err()
                .unwrap();
        assert_eq!(closed.to_string(), Error::Closed.to_string());
        assert!(!input.is_reusable());
        let refused = block_on(input.read_request(&Cancellation::never()))
            .err()
            .unwrap();
        assert_eq!(
            refused.to_string(),
            "invalid HTTP/1 message: request input was taken back"
        );
        block_on(input.close()).unwrap();
    }

    #[test]
    fn cancelled_reads_and_waits_report_cancellation() {
        let (mut input, mut body) = lend(POST);
        let cancelled = Cancellation::new();
        cancelled.cancel();
        let read = block_on(body.read(&mut BufferList::new(), usize::MAX, &cancelled))
            .err()
            .unwrap();
        assert_eq!(read.to_string(), Error::Cancelled.to_string());
        // Waiting for the held body is cancelled, which takes the input back.
        let next = block_on(input.read_request(&cancelled)).err().unwrap();
        assert_eq!(next.to_string(), Error::Cancelled.to_string());
        assert!(!input.is_reusable());
    }

    #[test]
    fn an_idle_signal_ends_only_the_wait_for_a_requests_first_byte() {
        let stopped = Cancellation::new();
        stopped.cancel();
        let never = Cancellation::never();
        // With nothing buffered, the idle signal ends the wait for the next request.
        let mut input = LentInput::new(RequestReader::new(Bytes(b""), Options::default()).unwrap());
        let error = block_on(input.read_request_with_idle(&stopped, &never))
            .err()
            .unwrap();
        assert_eq!(error.to_string(), Error::Cancelled.to_string());

        // A request whose bytes have arrived is read despite it.
        let mut input = LentInput::new(
            RequestReader::new(
                Bytes(b"GET /a HTTP/1.1\r\nHost: x\r\n\r\nGET /b HTTP/1.1\r\nHost: x\r\n\r\n"),
                Options::default(),
            )
            .unwrap(),
        );
        block_on(input.read_request(&never)).unwrap().unwrap();
        let (request, _) = block_on(input.read_request_with_idle(&stopped, &never))
            .unwrap()
            .unwrap();
        assert_eq!(request.path.as_deref(), Some("/b"));
    }

    // Waits on every read until cancelled, though input can be taken at once.
    struct Waiting(&'static [u8]);
    impl ReadableStream for Waiting {
        async fn read_into(
            &mut self,
            _: &mut [u8],
            cancellation: &Cancellation,
        ) -> OperationResult<usize> {
            cancellation.cancelled().await;
            Err(base_scheduler::Cancelled.into())
        }
        fn try_read_into(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            Bytes(self.0)
                .try_read_into(buffer)
                .inspect(|n| self.0 = &self.0[*n..])
        }
        async fn close(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_stop_during_the_wait_still_reads_a_request_already_in_the_transport() {
        let idle = Cancellation::new();
        let never = Cancellation::never();
        let mut input = LentInput::new(
            RequestReader::new(
                Waiting(b"GET /c HTTP/1.1\r\nHost: x\r\n\r\n"),
                Options::default(),
            )
            .unwrap(),
        );
        let request = {
            let mut read = std::pin::pin!(input.read_request_with_idle(&idle, &never));
            assert!(block_on(poll_once(read.as_mut())).is_none());
            idle.cancel();
            block_on(read).unwrap().unwrap().0
        };
        assert_eq!(request.path.as_deref(), Some("/c"));
        block_on(input.close()).unwrap();
    }

    const CHUNKED: &[u8] = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\nX-Tail: 1\r\n\r\n";

    #[test]
    fn a_lent_body_reads_buffered_input_synchronously() {
        let (mut input, mut body) = lend(CHUNKED);
        let mut buffer = BufferList::new();
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::more(5))
        );
        assert_eq!(buffer.front(), Some(&b"hello"[..]));
        buffer.advance(5);
        // The last chunk and the trailer section end the body synchronously.
        let trailers = base_http::Fields::try_from_pairs([("X-Tail", "1")]).unwrap();
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::last(0, Some(trailers)))
        );
        assert!(buffer.is_empty());
        // After the end, a synchronous read ends the body again, though the
        // connection has taken its input back.
        block_on(input.returned(&Cancellation::never())).unwrap();
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::ended())
        );
        assert!(buffer.is_empty());
        assert!(input.is_reusable());
    }

    #[test]
    fn a_lent_body_without_buffered_input_reads_nothing_synchronously() {
        let (mut input, mut body) =
            lend(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\n");
        let mut buffer = BufferList::new();
        assert!(body.try_read(&mut buffer, usize::MAX).unwrap().is_none());
        assert!(buffer.is_empty());
        // Once the connection takes the input back, a synchronous read fails.
        block_on(input.reclaim());
        let closed = body.try_read(&mut buffer, usize::MAX).err().unwrap();
        assert_eq!(closed.to_string(), Error::Closed.to_string());
    }

    #[test]
    fn a_settled_body_has_ended_without_its_input() {
        let (mut input, mut body) = lend(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        // Settled input is never lent, so the connection holds it already.
        assert!(input.input().is_some());
        let mut buffer = BufferList::new();
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::ended())
        );
        assert!(buffer.is_empty());
        body.close(None);
        let next = block_on(body.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
        assert!(buffer.is_empty() && next.is_end());
        // The input ended cleanly, so no further request follows.
        assert!(
            block_on(input.read_request(&Cancellation::never()))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_connection_waiting_again_for_its_input_keeps_its_registration() {
        let (mut input, body) = lend(POST);
        let never = Cancellation::never();
        block_on(async {
            let mut returned = pin!(input.returned(&never));
            assert!(poll_once(returned.as_mut()).await.is_none());
            assert!(poll_once(returned.as_mut()).await.is_none());
            drop(body);
            returned.await.unwrap();
        });
    }

    #[test]
    fn taking_input_back_stops_a_waiting_read_and_waits_for_its_return() {
        let stopped = Cancellation::new();
        stopped.cancel();
        let never = Cancellation::never();
        let mut input = LentInput::new(
            RequestReader::new(
                Waiting(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\n"),
                Options::default(),
            )
            .unwrap(),
        );
        let (request, _) = block_on(input.read_request_with_idle(&stopped, &never))
            .unwrap()
            .unwrap();
        let mut body = request.body;
        let mut buffer = BufferList::new();
        block_on(async {
            let mut read = pin!(body.read(&mut buffer, usize::MAX, &never));
            // The read borrows the input and waits for the transport.
            assert!(poll_once(read.as_mut()).await.is_none());
            let mut reclaim = pin!(input.reclaim());
            // Taking the input back wakes the read, and waits for its return.
            assert!(poll_once(reclaim.as_mut()).await.is_none());
            let closed = read.as_mut().await.err().unwrap();
            assert_eq!(closed.to_string(), Error::Closed.to_string());
            reclaim.await;
        });
        assert!(buffer.is_empty());
        let closed = block_on(body.read(&mut buffer, usize::MAX, &never))
            .err()
            .unwrap();
        assert_eq!(closed.to_string(), Error::Closed.to_string());
        assert!(!input.is_reusable());
    }

    #[test]
    fn discarding_takes_the_input_back_and_reads_it_to_its_end() {
        let (mut input, mut body) = lend(CHUNKED);
        block_on(input.discard(&Cancellation::never())).unwrap();
        let reader = input.input().expect("the input rests with the connection");
        assert!(reader.has_ended() && reader.is_poisoned());
        let closed = body
            .try_read(&mut BufferList::new(), usize::MAX)
            .err()
            .unwrap();
        assert_eq!(closed.to_string(), Error::Closed.to_string());
    }

    #[test]
    fn a_switched_input_reads_the_bytes_past_the_head_and_the_lent_body_no_more() {
        // The peer's first frame arrived with the handshake, in one read.
        let mut input = LentInput::new(
            RequestReader::new(
                Bytes(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: websocket\r\n\r\nframe"),
                Options::default(),
            )
            .unwrap(),
        );
        let never = Cancellation::never();
        let (request, exchange) = block_on(input.read_request(&never)).unwrap().unwrap();
        let mut body = request.body;
        // As the server does: the input taken back, then the switch.
        block_on(input.reclaim());
        exchange.switch();
        let mut buffer = BufferList::new();
        {
            let mut switched = input.switched();
            let read = block_on(switched.read(&mut buffer, usize::MAX, &never)).unwrap();
            assert_eq!(read.size, 5);
            assert_eq!(buffer.front(), Some(&b"frame"[..]));
            buffer.clear();
            assert!(
                block_on(switched.read(&mut buffer, usize::MAX, &never))
                    .unwrap()
                    .is_end()
            );
        }
        let closed = block_on(body.read(&mut buffer, usize::MAX, &never))
            .err()
            .unwrap();
        assert_eq!(closed.to_string(), Error::Closed.to_string());
        // The connection has held its input since taking it back, and the
        // switched exchange has ended it.
        assert!(input.input().is_some_and(RequestReader::has_ended));
        assert!(input.input().is_some_and(RequestReader::is_switched));
        assert!(!input.is_reusable());
    }

    // Each read takes the next segment, cut to the room.
    struct Segments(std::collections::VecDeque<&'static [u8]>);
    impl ReadableStream for Segments {
        async fn read_into(
            &mut self,
            buffer: &mut [u8],
            _: &Cancellation,
        ) -> OperationResult<usize> {
            self.try_read_into(buffer).map_err(Into::into)
        }
        fn try_read_into(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let segment = self.0.pop_front().unwrap_or_default();
            let n = segment.len().min(buffer.len());
            buffer[..n].copy_from_slice(&segment[..n]);
            Ok(n)
        }
        async fn close(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    // Switched input with nothing buffered gives back its buffer, and reads
    // straight into the protocol's room; a read smaller than the read size
    // takes a buffer again. With input buffered, it keeps the buffer.
    #[test]
    fn switched_input_with_nothing_buffered_gives_back_its_buffer() {
        const HEAD: &[u8] =
            b"GET / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: websocket\r\n\r\n";
        // The switched protocol's first byte arrived with the head.
        const HEAD_AND_A_BYTE: &[u8] =
            b"GET / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: websocket\r\n\r\nx";
        let never = Cancellation::never();
        for (first, released) in [(HEAD, true), (HEAD_AND_A_BYTE, false)] {
            let mut input = LentInput::new(
                RequestReader::new(
                    Segments([first, b"frame", b"more"].into()),
                    Options::default(),
                )
                .unwrap(),
            );
            let (request, exchange) = block_on(input.read_request(&never)).unwrap().unwrap();
            drop(request);
            block_on(input.reclaim());
            exchange.switch();
            let mut buffer = BufferList::new();
            let mut switched = input.switched();
            let held = |body: &IncomingBody<'_, Segments>| body.buffer_capacity() != 0;
            assert_eq!(held(&switched), !released, "{first:?}");
            if !released {
                block_on(switched.read(&mut buffer, usize::MAX, &never)).unwrap();
                assert_eq!(buffer.front(), Some(&b"x"[..]));
                buffer.clear();
            }
            block_on(switched.read(&mut buffer, usize::MAX, &never)).unwrap();
            assert_eq!(buffer.front(), Some(&b"frame"[..]), "{first:?}");
            assert_eq!(held(&switched), !released, "{first:?}");
            buffer.clear();
            block_on(switched.read(&mut buffer, 2, &never)).unwrap();
            assert_eq!(buffer.front(), Some(&b"mo"[..]), "{first:?}");
            assert!(held(&switched), "{first:?}");
            drop(switched);
            block_on(input.close()).unwrap();
        }
    }

    #[test]
    #[should_panic(expected = "only a switched exchange has raw input")]
    fn lending_raw_input_of_an_exchange_that_did_not_switch_panics() {
        let mut input = LentInput::new(
            RequestReader::new(
                Bytes(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"),
                Options::default(),
            )
            .unwrap(),
        );
        let never = Cancellation::never();
        let _ = block_on(input.read_request(&never)).unwrap().unwrap();
        block_on(input.reclaim());
        let _ = input.switched();
    }
}
