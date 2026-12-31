// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A server's driver at its edges: refused heads, bodies that fail or break
//! their word, sends that outlive their stream, and frames the driver only
//! notes.

use super::*;
use base_http::body::EmptyBody;

// One answer a scripted body gives to a read.
enum Step {
    // Nothing yet: `try_read` returns `None`, and `read` waits until it is
    // cancelled.
    Wait,
    Give(Read),
    Fail,
}

// A body that answers its reads from a script, saying `available` of each.
struct Scripted {
    available: Available,
    steps: VecDeque<Step>,
}

impl Scripted {
    fn new(available: Available, steps: impl IntoIterator<Item = Step>) -> Self {
        Self {
            available,
            steps: steps.into_iter().collect(),
        }
    }

    fn answer(&mut self, buffer: &mut BufferList) -> Option<Result<Read, BodyError>> {
        match self.steps.pop_front().expect("the script has a step") {
            Step::Wait => None,
            Step::Give(read) => {
                buffer.extend(&vec![b'x'; read.size]);
                Some(Ok(read))
            }
            Step::Fail => Some(Err(BodyError::Abandoned)),
        }
    }
}

impl ReadableBody for Scripted {
    type Error = BodyError;

    fn close(&mut self, _: Option<Self::Error>) {}

    fn available(&self) -> Available {
        self.available
    }

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Self::Error> {
        match self.answer(buffer) {
            Some(answer) => answer,
            None => {
                cancellation.cancelled().await;
                Err(BodyError::Cancelled)
            }
        }
    }

    fn try_read(&mut self, buffer: &mut BufferList, _: usize) -> Result<Option<Read>, Self::Error> {
        self.answer(buffer).transpose()
    }
}

// Process what the peer has written, as the driver's reader would.
fn receive(driver: &Driver, peer: &mut Peer, clock: &TestClock) -> Result<(), Error> {
    peer.flush();
    let mut input = StreamBuffer::new();
    input.extend(&peer.to_server.take(&mut Context::from_waker(Waker::noop())));
    driver.receive(&mut input, clock.now()).map(drop)
}

fn send(
    driver: &Driver,
    id: StreamId,
    body: Scripted,
    content_length: Option<u64>,
) -> Result<(), Error> {
    let mut response = Response::new(Status::OK, body);
    response.metadata.content_length = content_length;
    block_on(driver.send_response(id, response, &Cancellation::never()))
}

#[test]
fn a_response_contradicting_its_bodys_size_is_refused() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let (id, _) = accepted(&driver, &mut peer, &clock);
    let mut response = Response::new(Status::OK, BufferedBody::from(b"abc".to_vec()));
    response.metadata.content_length = Some(5);
    let result = block_on(driver.send_response(id, response, &Cancellation::never()));
    assert!(
        matches!(result, Err(Error::Send(SendError::Invalid(_)))),
        "{result:?}"
    );
}

// A body that fails, or breaks its word, before any of its data is sent:
// at the probe for its end before the head, at the probe for an end it said
// was all it had left, and when it said it had only its end left but had
// more.
#[test]
fn a_body_failing_or_breaking_its_word_at_its_end_is_reported() {
    for (available, steps, promise) in [
        (Available::UNKNOWN, vec![Step::Fail], false),
        (Available::last(0), vec![Step::Wait, Step::Fail], false),
        (Available::last(0), vec![Step::Wait, Step::Wait], true),
    ] {
        let clock = TestClock::new();
        let driver = server(Options::default(), &clock);
        let mut peer = Peer::new(Options::default());
        let (id, _) = accepted(&driver, &mut peer, &clock);
        let result = send(&driver, id, Scripted::new(available, steps), None);
        if promise {
            assert!(
                matches!(result, Err(Error::Send(SendError::Promise))),
                "{result:?}"
            );
        } else {
            assert!(matches!(result, Err(Error::Body(_))), "{result:?}");
        }
    }
}

// Once its declared size is sent, a body's next read finds its end, here
// with trailers, which follow the head; or fails, which resets the stream.
#[test]
fn a_body_whose_declared_size_is_sent_ends_or_fails_at_its_next_read() {
    let trailers = Fields::try_from_pairs([("x-checksum", "1")]).unwrap();
    for (last, ends) in [
        (Step::Give(Read::last(0, Some(trailers))), true),
        (Step::Fail, false),
    ] {
        let clock = TestClock::new();
        let driver = server(Options::default(), &clock);
        let mut peer = Peer::new(Options::default());
        let (id, _) = accepted(&driver, &mut peer, &clock);
        let steps = [Step::Wait, Step::Give(Read::more(4)), last];
        let body = Scripted::new(Available::UNKNOWN, steps);
        let result = send(&driver, id, body, Some(4));
        assert_eq!(result.is_ok(), ends, "{result:?}");
        let headers = frame_count(&driver, FrameType::HEADERS, id);
        let resets = frame_count(&driver, FrameType::RST_STREAM, id);
        assert_eq!((headers, resets), if ends { (2, 0) } else { (1, 1) });
    }
}

// A body that says its next read is its last, short of the declared
// size, resets the stream.
#[test]
fn a_promised_last_frame_short_of_the_declared_size_resets_the_stream() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let (id, _) = accepted(&driver, &mut peer, &clock);
    let steps = [Step::Wait, Step::Give(Read::last(2, None))];
    let result = send(
        &driver,
        id,
        Scripted::new(Available::last(2), steps),
        Some(4),
    );
    assert!(
        matches!(result, Err(Error::Send(SendError::DeclaredSize))),
        "{result:?}"
    );
    assert_eq!(frame_count(&driver, FrameType::RST_STREAM, id), 1);
}

// A send waiting for its body's data is cancelled by its cancellation.
#[test]
fn a_send_waiting_for_its_bodys_data_is_cancelled() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let (id, _) = accepted(&driver, &mut peer, &clock);
    let cancellation = Cancellation::new();
    let body = Scripted::new(Available::UNKNOWN, [Step::Wait, Step::Wait, Step::Wait]);
    let response = Response::new(Status::OK, body);
    let mut sending = pin!(driver.send_response(id, response, &cancellation));
    let mut idle = Context::from_waker(Waker::noop());
    assert!(sending.as_mut().poll(&mut idle).is_pending());
    cancellation.cancel();
    let poll = sending.as_mut().poll(&mut idle);
    assert!(
        matches!(poll, Poll::Ready(Err(Error::Cancelled))),
        "{poll:?}"
    );
}

// A send whose cancellation is cancelled before its body's first frame
// sends none of it, and resets its stream.
#[test]
fn a_send_cancelled_before_its_first_frame_sends_none() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let (id, _) = accepted(&driver, &mut peer, &clock);
    let cancellation = Cancellation::new();
    cancellation.cancel();
    let response = Response::new(Status::OK, BufferedBody::new([vec![b'x'; 100]]));
    let result = block_on(driver.send_response(id, response, &cancellation));
    assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
    assert_eq!(frame_count(&driver, FrameType::DATA, id), 0);
    assert_eq!(frame_count(&driver, FrameType::RST_STREAM, id), 1);
}

// A send waiting for credit is woken by its stream's reset, and learns of
// it.
#[test]
fn a_send_waiting_for_credit_learns_of_its_streams_reset() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let options = Options {
        stream_window_size: 0,
        ..Options::default()
    };
    let mut peer = Peer::new(options);
    let (id, _) = accepted(&driver, &mut peer, &clock);
    let response = Response::new(Status::OK, BufferedBody::from(b"data".to_vec()));
    let never = Cancellation::never();
    let mut sending = pin!(driver.send_response(id, response, &never));
    let count = Arc::new(WakeCount::default());
    let waker = Waker::from(count.clone());
    let mut waiting = Context::from_waker(&waker);
    assert!(sending.as_mut().poll(&mut waiting).is_pending());
    peer.connection.cancel(id, ErrorCode::CANCEL);
    receive(&driver, &mut peer, &clock).unwrap();
    assert!(
        count.0.load(Ordering::SeqCst) > 0,
        "the reset wakes the send"
    );
    let poll = sending.as_mut().poll(&mut waiting);
    assert!(
        matches!(
            poll,
            Poll::Ready(Err(Error::Reset {
                code: ErrorCode::CANCEL,
                remote: true
            }))
        ),
        "{poll:?}"
    );
}

// Heads sent where the stream cannot take them are refused: an interim or
// a second final head while a body is sent, any head once the peer reset
// the stream or once its exchange is over; and an end on a stream the
// driver never knew. Finishing twice does nothing more.
#[test]
fn heads_and_ends_a_stream_cannot_take_are_refused() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let (sending, answered) = accepted(&driver, &mut peer, &clock);
    let never = Cancellation::never();
    let hints = ResponseMetadata::new(Status::EARLY_HINTS);
    // A body that waits keeps the stream sending.
    let body = Scripted::new(Available::UNKNOWN, [Step::Wait, Step::Wait, Step::Wait]);
    let mut responding =
        pin!(driver.send_response(sending, Response::new(Status::OK, body), &never));
    let mut idle = Context::from_waker(Waker::noop());
    assert!(responding.as_mut().poll(&mut idle).is_pending());
    let closed = |result: Result<(), Error>| matches!(result, Err(Error::Send(SendError::Closed)));
    assert!(closed(driver.send_interim(sending, &hints)));
    let again = Response::new(Status::OK, EmptyBody);
    assert!(closed(block_on(
        driver.send_response(sending, again, &never)
    )));
    // The peer resets the stream.
    peer.connection.cancel(sending, ErrorCode::CANCEL);
    receive(&driver, &mut peer, &clock).unwrap();
    let reset = driver.send_interim(sending, &hints);
    assert!(
        matches!(reset, Err(Error::Reset { remote: true, .. })),
        "{reset:?}"
    );
    // An exchange that is over.
    let response = Response::new(Status::OK, EmptyBody);
    block_on(driver.send_response(answered, response, &never)).unwrap();
    driver.finish(answered);
    driver.finish(answered);
    assert_eq!(frame_count(&driver, FrameType::RST_STREAM, answered), 0);
    assert!(closed(driver.send_interim(answered, &hints)));
    assert!(closed(driver.send_end(StreamId::new(99), End::new())));
    assert!(driver.error().is_none());
}

// A request whose exchange is finished before it is accepted, by its
// stream's number, is reset and never accepted.
#[test]
fn a_request_finished_before_it_is_accepted_is_skipped() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let skipped = peer.open("/", None, true);
    let next = peer.open("/", None, true);
    receive(&driver, &mut peer, &clock).unwrap();
    driver.finish(skipped);
    let mut idle = Context::from_waker(Waker::noop());
    let Poll::Ready(Some(incoming)) = driver.poll_accept(&mut idle) else {
        panic!("the next request is accepted");
    };
    assert_eq!(incoming.stream, next);
    assert!(driver.poll_accept(&mut idle).is_pending());
    assert_eq!(frame_count(&driver, FrameType::RST_STREAM, skipped), 1);
}

// Requests accepted into a slot are written there in the order they came,
// each after the slot's previous request is dropped; a poll that finds none, or finds the
// connection ended, empties the slot, and the slot form reports the end as
// `poll_accept` reports `None`.
#[test]
fn requests_are_accepted_into_a_slot() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let first = peer.open("/", None, true);
    let second = peer.open("/", None, true);
    receive(&driver, &mut peer, &clock).unwrap();
    let mut idle = Context::from_waker(Waker::noop());
    let mut slot = None;
    let stream = |slot: &Option<Incoming>| slot.as_ref().map(|incoming| incoming.stream);
    assert_eq!(
        driver.poll_accept_into(&mut idle, &mut slot),
        Poll::Ready(true)
    );
    assert_eq!(stream(&slot), Some(first));
    assert_eq!(
        driver.poll_accept_into(&mut idle, &mut slot),
        Poll::Ready(true)
    );
    assert_eq!(stream(&slot), Some(second));
    assert!(driver.poll_accept_into(&mut idle, &mut slot).is_pending());
    assert_eq!(stream(&slot), None);
    let third = peer.open("/", None, true);
    receive(&driver, &mut peer, &clock).unwrap();
    assert_eq!(
        driver.poll_accept_into(&mut idle, &mut slot),
        Poll::Ready(true)
    );
    assert_eq!(stream(&slot), Some(third));
    driver.stop();
    assert_eq!(
        driver.poll_accept_into(&mut idle, &mut slot),
        Poll::Ready(false)
    );
    assert_eq!(stream(&slot), None);
    assert!(matches!(driver.poll_accept(&mut idle), Poll::Ready(None)));
}

// The request a slot held is dropped before the driver locks, so that what
// its drop runs, runs with the driver unlocked: here its body, whose input
// has not ended, wakes the writer as it is abandoned, and the writer's waker
// finds the driver unlocked.
#[test]
fn a_slots_request_is_dropped_before_the_driver_locks() {
    struct Unlocked {
        shared: Arc<Shared>,
        woken: Mutex<Vec<bool>>,
    }
    impl std::task::Wake for Unlocked {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            let unlocked = self.shared.state.try_lock().is_ok();
            lock(&self.woken).push(unlocked);
        }
    }
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let first = peer.open("/upload", None, false);
    let second = peer.open("/", None, true);
    receive(&driver, &mut peer, &clock).unwrap();
    let unlocked = Arc::new(Unlocked {
        shared: driver.shared.clone(),
        woken: Mutex::default(),
    });
    let waker = Waker::from(unlocked.clone());
    let (_, mut writer) = pipes(&peer);
    let never = Cancellation::never();
    let mut writing = pin!(driver.write(&mut writer, &never));
    // The writer writes what it owes, and waits to be woken.
    assert!(
        writing
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    lock(&unlocked.woken).clear();
    let mut idle = Context::from_waker(Waker::noop());
    let mut slot = None;
    let stream = |slot: &Option<Incoming>| slot.as_ref().map(|incoming| incoming.stream);
    assert_eq!(
        driver.poll_accept_into(&mut idle, &mut slot),
        Poll::Ready(true)
    );
    assert_eq!(stream(&slot), Some(first));
    assert_eq!(
        driver.poll_accept_into(&mut idle, &mut slot),
        Poll::Ready(true)
    );
    assert_eq!(stream(&slot), Some(second));
    assert_eq!(*lock(&unlocked.woken), [true]);
}

// Data that arrives for a body dropped before the writer noted it is
// discarded, and its credit returned to the connection only, as for any
// abandoned input, so that the stream's sender stalls.
#[test]
fn data_for_a_dropped_body_not_yet_noted_returns_the_connections_credit() {
    let clock = TestClock::new();
    // Windows of the protocol's initial size, whose credit returns at half
    // of each.
    let options = Options {
        connection_window_size: 65_535,
        stream_window_size: 65_535,
        ..Options::default()
    };
    let driver = server(options, &clock);
    let mut peer = Peer::new(Options::default());
    let id = peer.open("/upload", None, false);
    receive(&driver, &mut peer, &clock).unwrap();
    let mut idle = Context::from_waker(Waker::noop());
    let Poll::Ready(Some(incoming)) = driver.poll_accept(&mut idle) else {
        panic!("the request is accepted");
    };
    drop(incoming);
    peer.send(id, &vec![0; 40_000], false);
    driver.lock().connection.output().clear();
    receive(&driver, &mut peer, &clock).unwrap();
    assert_eq!(
        frame_count(&driver, FrameType::WINDOW_UPDATE, StreamId::ZERO),
        1
    );
    assert_eq!(frame_count(&driver, FrameType::WINDOW_UPDATE, id), 0);
}

// A stream whose request has not yet arrived whole is not the
// application's: the driver refuses heads on it, and finishing it does
// nothing.
#[test]
fn a_stream_whose_request_is_still_arriving_takes_nothing_from_the_application() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    accepted(&driver, &mut peer, &clock);
    // HEADERS for stream 5 without END_HEADERS, its block begun.
    let id = StreamId::new(5);
    peer.to_server.push(&[0, 0, 1, 0x1, 0, 0, 0, 0, 5, 0x82]);
    receive(&driver, &mut peer, &clock).unwrap();
    let never = Cancellation::never();
    let response = Response::new(Status::OK, BufferedBody::from(b"data".to_vec()));
    let closed = |result: Result<(), Error>| matches!(result, Err(Error::Send(SendError::Closed)));
    assert!(closed(block_on(driver.send_response(id, response, &never))));
    let hints = ResponseMetadata::new(Status::EARLY_HINTS);
    assert!(closed(driver.send_interim(id, &hints)));
    driver.finish(id);
    assert_eq!(frame_count(&driver, FrameType::RST_STREAM, id), 0);
    assert!(driver.error().is_none());
}

// Frames the driver only notes: an acknowledgment of a PING it never sent,
// and a GOAWAY with an error, which ends the connection with it.
#[test]
fn a_stray_pong_is_ignored_and_a_goaway_with_an_error_ends_the_connection() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let (id, _) = accepted(&driver, &mut peer, &clock);
    peer.to_server.push(&frame::ping(true, [1; 8]));
    receive(&driver, &mut peer, &clock).unwrap();
    assert!(driver.error().is_none());
    peer.connection.go_away(ErrorCode::INTERNAL_ERROR);
    receive(&driver, &mut peer, &clock).unwrap();
    assert!(
        matches!(
            driver.error(),
            Some(Error::GoAway(ErrorCode::INTERNAL_ERROR))
        ),
        "{:?}",
        driver.error()
    );
    let hints = ResponseMetadata::new(Status::EARLY_HINTS);
    let refused = driver.send_interim(id, &hints);
    assert!(matches!(refused, Err(Error::GoAway(_))), "{refused:?}");
}

// Input already read, such as what preface detection inspected, that is
// not HTTP/2 fails the reader at once.
#[test]
fn input_read_before_the_reader_that_is_not_http2_fails_it() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let peer = Peer::new(Options::default());
    let (mut reader, _) = pipes(&peer);
    let mut input = StreamBuffer::new();
    input.extend(b"GET / HTTP/1.1\r\nhost: example.com\r\n\r\n");
    let never = Cancellation::never();
    let result = block_on(driver.read(&mut reader, &mut input, &clock, &never));
    assert!(matches!(result, Err(Error::Protocol(_))), "{result:?}");
}

// A transport that accepts nothing.
struct Refusing;

impl WritableStream for Refusing {
    async fn write(
        &mut self,
        _: &[u8],
        _: &Cancellation,
    ) -> base_scheduler::OperationResult<usize> {
        Ok(0)
    }

    async fn flush(&mut self, _: &Cancellation) -> base_scheduler::OperationResult<()> {
        Ok(())
    }

    async fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_transport_that_accepts_nothing_fails_the_writer() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let never = Cancellation::never();
    let result = block_on(driver.write(&mut Refusing, &never));
    let Err(Error::Io(error)) = result else {
        panic!("{result:?}");
    };
    assert_eq!(error.kind(), io::ErrorKind::WriteZero);
    assert!(matches!(driver.error(), Some(Error::Closed)));
}

#[test]
fn drivers_and_requests_describe_themselves() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    assert_eq!(format!("{driver:?}"), "Driver { .. }");
    let mut peer = Peer::new(Options::default());
    let id = peer.open("/", None, true);
    receive(&driver, &mut peer, &clock).unwrap();
    let mut idle = Context::from_waker(Waker::noop());
    let Poll::Ready(Some(incoming)) = driver.poll_accept(&mut idle) else {
        panic!("the request is accepted");
    };
    let text = format!("{incoming:?}");
    assert!(text.starts_with("Incoming { stream: "), "{text}");
    assert!(text.contains(&format!("{id:?}")), "{text}");
}
