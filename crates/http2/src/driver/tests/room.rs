// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A server's senders waiting for room in the output: each turn of the
//! writer wakes, in the order they came, only as many as the room it made
//! admits, and none is left waiting for a wake that does not come, whether
//! its stream is reset or finished, it gives up, it polls again, the peer's
//! settings or credit change, or the connection ends.

use super::super::send::output_is_full;
use super::*;
use crate::frame::{Setting, SettingId};
use base_http::body::WritableBody;

type Boxed<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

// The size of each response's body: four frames of the default size.
const BODY_SIZE: usize = 64 << 10;

// The frames a turn's room admits, of the default size.
const TURN_FRAME_COUNT: usize = OUTPUT_SIZE_LIMIT / frame::INITIAL_FRAME_SIZE_LIMIT as usize;

// A response being sent, polled by hand, counting its wakes.
struct Sending<'a> {
    id: StreamId,
    future: Option<Boxed<'a, Result<(), Error>>>,
    result: Option<Result<(), Error>>,
    count: Arc<WakeCount>,
    waker: Waker,
    // The wakes seen when it was last polled.
    seen: usize,
    _request: Request<IncomingBody>,
}

impl Sending<'_> {
    fn wakes(&self) -> usize {
        self.count.0.load(Ordering::SeqCst)
    }

    // Whether it waits, woken since it was last polled.
    fn is_woken(&self) -> bool {
        self.future.is_some() && self.wakes() > self.seen
    }
}

// A server's connection whose reader, writer and responses are polled by
// hand, its peer's windows too large to wait for.
struct Fixture<'a> {
    driver: &'a Driver,
    peer: Peer,
    reading: Boxed<'a, Result<(), Error>>,
    writing: Boxed<'a, Result<(), Error>>,
    sending: Vec<Sending<'a>>,
    // A stream answered without a declared size, whose data fills the
    // output as another stream's would.
    filler: StreamId,
    // A CONNECT switched with a 2xx, when asked for, and its request.
    switched: Option<StreamId>,
    _requests: Vec<Request<IncomingBody>>,
}

impl<'a> Fixture<'a> {
    // `count` requests, each answered with `BODY_SIZE` bytes, none yet
    // polled.
    fn new(driver: &'a Driver, clock: &'a TestClock, count: usize) -> Self {
        Self::with(driver, clock, count, false)
    }

    // As `new`, and a switched stream too when `switch`.
    fn with(driver: &'a Driver, clock: &'a TestClock, count: usize, switch: bool) -> Self {
        let mut peer = Peer::new(Options {
            stream_window_size: 1 << 24,
            connection_window_size: 1 << 30,
            ..Options::default()
        });
        for _ in 0..count {
            peer.open("/", None, true);
        }
        let filler = peer.open("/filler", None, true);
        let switched = switch.then(|| {
            let mut head = RequestMetadata::new(Method::CONNECT);
            head.authority = Some(Authority::from("example.com:443"));
            peer.connection.open(&head, None, false).unwrap()
        });
        let (reader, writer) = pipes(&peer);
        let reading: Boxed<'a, _> = Box::pin(async move {
            let (mut reader, mut input) = (reader, StreamBuffer::new());
            driver
                .read(&mut reader, &mut input, clock, &Cancellation::never())
                .await
        });
        let writing: Boxed<'a, _> = Box::pin(async move {
            let mut writer = writer;
            driver.write(&mut writer, &Cancellation::never()).await
        });
        let mut fixture = Self {
            driver,
            peer,
            reading,
            writing,
            sending: Vec::new(),
            filler,
            switched,
            _requests: Vec::new(),
        };
        fixture.read();
        let mut idle = Context::from_waker(Waker::noop());
        while let Poll::Ready(Some(incoming)) = driver.poll_accept(&mut idle) {
            let Incoming {
                stream,
                request,
                cancellation,
            } = incoming;
            if stream == filler {
                let head = ResponseMetadata::new(Status::OK);
                let mut state = driver.lock();
                state
                    .connection
                    .respond(stream, &head, None, false)
                    .unwrap();
                continue;
            }
            if Some(stream) == switched {
                driver
                    .send_head(stream, &ResponseMetadata::new(Status::OK))
                    .unwrap();
                fixture._requests.push(request);
                continue;
            }
            let body = BufferedBody::new([vec![b'x'; BODY_SIZE]]);
            let future: Boxed<'a, _> = Box::pin(async move {
                driver
                    .send_response(stream, Response::new(Status::OK, body), &cancellation)
                    .await
            });
            let count = Arc::new(WakeCount::default());
            fixture.sending.push(Sending {
                id: stream,
                future: Some(future),
                result: None,
                waker: Waker::from(count.clone()),
                count,
                seen: 0,
                _request: request,
            });
        }
        assert_eq!(fixture.sending.len(), count);
        // The server's preface goes first.
        fixture.write();
        fixture
    }

    fn id(&self, index: usize) -> StreamId {
        self.sending[index].id
    }

    fn index(&self, id: StreamId) -> usize {
        self.sending
            .iter()
            .position(|sending| sending.id == id)
            .unwrap()
    }

    // Process what the peer sent.
    fn read(&mut self) {
        self.peer.flush();
        let mut idle = Context::from_waker(Waker::noop());
        if let Poll::Ready(result) = self.reading.as_mut().poll(&mut idle) {
            panic!("the reader ended: {result:?}");
        }
    }

    // Let the writer take its turn, returning the size it wrote.
    fn write(&mut self) -> usize {
        let mut idle = Context::from_waker(Waker::noop());
        assert!(self.writing.as_mut().poll(&mut idle).is_pending());
        self.peer
            .to_peer
            .take(&mut Context::from_waker(Waker::noop()))
            .len()
    }

    // Poll the response at `index` with `waker`, returning whether it is
    // done.
    fn poll_with(&mut self, index: usize, waker: &Waker) -> bool {
        let sending = &mut self.sending[index];
        sending.seen = sending.wakes();
        if let Some(future) = &mut sending.future
            && let Poll::Ready(result) = future.as_mut().poll(&mut Context::from_waker(waker))
        {
            sending.result = Some(result);
            sending.future = None;
        }
        sending.future.is_none()
    }

    fn poll(&mut self, index: usize) -> bool {
        let waker = self.sending[index].waker.clone();
        self.poll_with(index, &waker)
    }

    // Poll each response once, in order, then those woken until none is.
    fn start(&mut self) {
        for index in 0..self.sending.len() {
            self.poll(index);
        }
        self.settle();
    }

    // Poll the woken responses until none is, returning the polls.
    fn settle(&mut self) -> usize {
        let mut poll_count = 0;
        for _ in 0..1_000 {
            let woken = self.woken();
            if woken.is_empty() {
                return poll_count;
            }
            for id in woken {
                let index = self.index(id);
                self.poll(index);
                poll_count += 1;
            }
        }
        panic!("the senders keep waking: {:?}", self.woken());
    }

    // The responses waiting, woken since they were last polled.
    fn woken(&self) -> Vec<StreamId> {
        self.sending
            .iter()
            .filter(|sending| sending.is_woken())
            .map(|sending| sending.id)
            .collect()
    }

    fn wake_count(&self) -> usize {
        self.sending.iter().map(Sending::wakes).sum()
    }

    fn queue(&self) -> Vec<StreamId> {
        self.driver.lock().room.order()
    }

    // Take turns until every response is done.
    fn drain(&mut self) {
        for _ in 0..1_000 {
            if self.is_done() {
                self.write();
                return;
            }
            self.write();
            self.settle();
        }
        let waiting: Vec<StreamId> = self
            .sending
            .iter()
            .filter(|sending| sending.future.is_some())
            .map(|sending| sending.id)
            .collect();
        panic!("{waiting:?} are left waiting, the queue {:?}", self.queue());
    }

    fn is_done(&self) -> bool {
        self.sending.iter().all(|sending| sending.future.is_none())
    }

    fn result(&self, index: usize) -> &Result<(), Error> {
        self.sending[index].result.as_ref().expect("done")
    }

    // Fill the output past its limit with another stream's data.
    fn fill(&mut self) {
        let id = self.filler;
        let mut state = self.driver.lock();
        while !output_is_full(&mut state) {
            let mut data = BufferList::from(vec![0; 1 << 14]);
            state
                .connection
                .send_data_from(id, &mut data, false)
                .unwrap();
        }
    }
}

// The streams `queue` would wake first in a turn of the default size.
fn front(queue: &[StreamId]) -> Vec<StreamId> {
    queue.iter().copied().take(TURN_FRAME_COUNT).collect()
}

fn sorted(mut ids: Vec<StreamId>) -> Vec<StreamId> {
    ids.sort();
    ids
}

// Sixteen responses of four frames each, the output taking four frames a
// turn: each turn wakes the four senders whose turn it is, and at most one
// more whose turn comes early, rather than every sender for each.
#[test]
fn a_turn_wakes_only_the_senders_its_room_admits() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut fixture = Fixture::new(&driver, &clock, 16);
    fixture.start();
    let mut turn_count = 0;
    let mut written = 0;
    while !fixture.is_done() {
        let before = fixture.wake_count();
        written += fixture.write();
        let woken = fixture.wake_count() - before;
        assert!(woken <= TURN_FRAME_COUNT, "a turn woke {woken} senders");
        // Each sends a frame and yields once, and one may come early.
        let poll_count = fixture.settle();
        assert!(
            poll_count <= 2 * TURN_FRAME_COUNT + 1,
            "a turn polled the senders {poll_count} times"
        );
        turn_count += 1;
        assert!(turn_count <= 16 * 4 + 1, "the responses are sent");
    }
    written += fixture.write();
    assert!(written > 16 * BODY_SIZE);
    for index in 0..16 {
        assert!(fixture.result(index).is_ok());
    }
    assert_eq!(driver.lock().room.len(), 0);
}

// The senders wait in the order they came, and a turn wakes those at the
// front; one polled before its turn keeps its place, and the waker it last
// gave is the one its turn wakes.
#[test]
fn senders_take_their_turns_in_the_order_they_came() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut fixture = Fixture::new(&driver, &clock, 8);
    fixture.start();
    let queue = fixture.queue();
    // Those that sent a frame first came back last.
    let first: Vec<StreamId> = (0..TURN_FRAME_COUNT)
        .map(|index| fixture.id(index))
        .collect();
    assert_eq!(queue.len(), 8);
    assert_eq!(&queue[8 - TURN_FRAME_COUNT..], &first[..]);
    // The last polls again, with another waker, before its turn.
    let last = fixture.index(queue[7]);
    let count = Arc::new(WakeCount::default());
    assert!(!fixture.poll_with(last, &Waker::from(count.clone())));
    assert_eq!(fixture.queue(), queue);
    fixture.write();
    assert_eq!(sorted(fixture.woken()), sorted(front(&queue)));
    // A turn later, the queue has come round: those that sent wait behind
    // those that did not.
    fixture.settle();
    let turned = [&queue[TURN_FRAME_COUNT..], &queue[..TURN_FRAME_COUNT]].concat();
    assert_eq!(fixture.queue(), turned);
    // Its turn wakes the waker it last gave, not the first.
    fixture.write();
    assert_eq!(
        sorted(fixture.woken()),
        sorted(front(&turned)[..3].to_vec())
    );
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    fixture.poll(last);
    fixture.settle();
    fixture.drain();
}

// A sender woken for its turn that finds the output full, taken by another
// stream first, keeps its place at the front of those waiting, with others
// woken with it in the order they came back.
#[test]
fn a_woken_sender_finding_the_output_full_keeps_its_place() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut fixture = Fixture::new(&driver, &clock, 8);
    fixture.start();
    let queue = fixture.queue();
    fixture.write();
    let woken = front(&queue);
    assert_eq!(sorted(fixture.woken()), sorted(woken.clone()));
    // Another stream takes the room.
    fixture.fill();
    // Polled in reverse, the woken come back in that order.
    for id in woken.iter().rev() {
        let index = fixture.index(*id);
        assert!(!fixture.poll(index));
    }
    let mut returned = woken.clone();
    returned.reverse();
    assert_eq!(fixture.queue()[..TURN_FRAME_COUNT], returned[..]);
    assert_eq!(fixture.queue().len(), 8);
    // One of them gives up its place.
    let index = fixture.index(returned[1]);
    fixture.sending[index].future = None;
    returned.remove(1);
    assert_eq!(fixture.queue()[..TURN_FRAME_COUNT - 1], returned[..]);
    // The rest are the next turn's, before the next who came.
    let next = fixture.queue()[TURN_FRAME_COUNT - 1];
    fixture.write();
    assert_eq!(
        sorted(fixture.woken()),
        sorted([&returned[..], &[next]].concat())
    );
    driver.finish(fixture.id(index));
    fixture.settle();
    fixture.drain();
}

// A turn given out and not yet taken when the writer next takes the output
// holds no room in the turn after; and a sender coming while room is held
// for those woken waits behind them, but goes ahead of no one into room
// none is woken for.
#[test]
fn a_turn_holds_its_room_until_the_writer_next_takes_the_output() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut fixture = Fixture::new(&driver, &clock, 5);
    fixture.start();
    let queue = fixture.queue();
    assert_eq!(queue.len(), 5);
    fixture.write();
    let woken = front(&queue);
    assert_eq!(sorted(fixture.woken()), sorted(woken.clone()));
    // A sender woken in this turn takes a frame; polled again before the
    // others take theirs, it finds room, held for them, and waits.
    let first = fixture.index(woken[0]);
    assert!(!fixture.poll(first));
    assert!(fixture.woken().contains(&queue[4]));
    assert!(!fixture.poll(first));
    assert_eq!(fixture.queue(), vec![woken[0]]);
    fixture.sending[first].future = None;
    driver.finish(woken[0]);
    // The writer takes its turn before the others take theirs, whose
    // shares end with the turn they were given in.
    fixture.fill();
    fixture.write();
    let second = fixture.index(woken[1]);
    assert!(!fixture.poll(second));
    // So the room after its frame is held for no one: polled again, it
    // goes ahead.
    assert!(!fixture.poll(second));
    assert!(fixture.queue().is_empty());
    fixture.settle();
    fixture.drain();
}

// A stream reset by its peer, or finished, while it waits in the queue,
// leaves it, and its sender is woken to learn why; one reset while woken
// for its turn passes the turn to the next.
#[test]
fn a_stream_reset_or_finished_while_waiting_leaves_the_queue() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut fixture = Fixture::new(&driver, &clock, 8);
    fixture.start();
    let queue = fixture.queue();
    // Reset while queued, not yet woken.
    let reset = queue[TURN_FRAME_COUNT];
    fixture.peer.connection.cancel(reset, ErrorCode::CANCEL);
    fixture.read();
    assert_eq!(fixture.woken(), vec![reset]);
    assert!(!fixture.queue().contains(&reset));
    let index = fixture.index(reset);
    assert!(fixture.poll(index));
    assert!(fixture.result(index).is_err());
    // Finished while queued, as when its exchange ends without the
    // response.
    let finished = queue[TURN_FRAME_COUNT + 1];
    driver.finish(finished);
    assert_eq!(fixture.woken(), vec![finished]);
    assert!(!fixture.queue().contains(&finished));
    let index = fixture.index(finished);
    assert!(fixture.poll(index));
    assert!(fixture.result(index).is_err());
    // Reset when woken for its turn, which the next sender takes.
    fixture.write();
    let woken = front(&queue);
    assert_eq!(sorted(fixture.woken()), sorted(woken.clone()));
    fixture.peer.connection.cancel(woken[0], ErrorCode::CANCEL);
    fixture.read();
    let next = queue[TURN_FRAME_COUNT + 2];
    assert!(fixture.woken().contains(&next));
    fixture.settle();
    fixture.drain();
    let failed = [reset, finished, woken[0]];
    for index in 0..8 {
        let id = fixture.id(index);
        assert_eq!(
            fixture.result(index).is_err(),
            failed.contains(&id),
            "{id:?}"
        );
    }
    assert_eq!(driver.lock().room.len(), 0);
}

// A sender dropped while it waits, as when its exchange is cancelled,
// leaves the queue; one dropped when woken for its turn passes it to the
// next.
#[test]
fn a_sender_dropped_while_waiting_leaves_the_queue() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut fixture = Fixture::new(&driver, &clock, 8);
    fixture.start();
    let queue = fixture.queue();
    let dropped = queue[TURN_FRAME_COUNT];
    let index = fixture.index(dropped);
    fixture.sending[index].future = None;
    assert!(!fixture.queue().contains(&dropped));
    assert_eq!(fixture.queue().len(), 7);
    fixture.write();
    let woken = front(&queue);
    assert_eq!(sorted(fixture.woken()), sorted(woken.clone()));
    let index = fixture.index(woken[0]);
    fixture.sending[index].future = None;
    let next = queue[TURN_FRAME_COUNT + 1];
    assert_eq!(
        sorted(fixture.woken()),
        sorted([&woken[1..], &[next]].concat())
    );
    for id in [dropped, woken[0]] {
        driver.finish(id);
    }
    fixture.settle();
    fixture.drain();
    assert_eq!(driver.lock().room.len(), 0);
}

// The peer's settings change what a turn admits: with no credit, a waiting
// sender of data waits for credit instead, without a wake, and its credit
// wakes it; with larger frames, a turn admits fewer senders.
#[test]
fn a_turn_admits_by_the_peers_credit_and_frame_size() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut fixture = Fixture::new(&driver, &clock, 8);
    fixture.start();
    let queue = fixture.queue();
    // No stream has credit, and larger frames.
    let settings = [
        Setting {
            id: SettingId::INITIAL_WINDOW_SIZE,
            value: 0,
        },
        Setting {
            id: SettingId::FRAME_SIZE_LIMIT,
            value: 1 << 15,
        },
    ];
    let mut bytes = Setting::frame_header(settings.len()).to_vec();
    for setting in settings {
        bytes.extend(setting.encode());
    }
    fixture.peer.to_server.push(&bytes);
    fixture.read();
    assert!(fixture.woken().is_empty());
    // The turn finds no one with credit to send, and wakes no one.
    fixture.write();
    assert!(fixture.woken().is_empty());
    assert_eq!(driver.lock().room.len(), 0);
    // Credit wakes those it is for.
    for id in &queue {
        let window = driver.lock().connection.send_capacity(*id);
        assert_eq!(window, 0);
        fixture
            .peer
            .to_server
            .push(&frame::window_update(*id, 1 << 20));
    }
    fixture.read();
    assert_eq!(sorted(fixture.woken()), sorted(queue.clone()));
    // Each turn now admits two frames of twice the size.
    fixture.settle();
    let waiting = fixture.queue();
    assert_eq!(waiting.len(), 8);
    let before = fixture.wake_count();
    fixture.write();
    assert_eq!(fixture.wake_count() - before, 2);
    assert_eq!(sorted(fixture.woken()), sorted(waiting[..2].to_vec()));
    fixture.settle();
    fixture.drain();
    for index in 0..8 {
        assert!(fixture.result(index).is_ok());
    }
}

// A sender woken for its turn whose credit is gone by its poll waits for
// credit, passing its turn on.
#[test]
fn a_woken_sender_without_credit_passes_its_turn() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut fixture = Fixture::new(&driver, &clock, 8);
    fixture.start();
    let queue = fixture.queue();
    fixture.write();
    let woken = front(&queue);
    // The credit is taken after the turn.
    let mut bytes = Setting::frame_header(1).to_vec();
    bytes.extend(
        Setting {
            id: SettingId::INITIAL_WINDOW_SIZE,
            value: 0,
        }
        .encode(),
    );
    fixture.peer.to_server.push(&bytes);
    fixture.read();
    let index = fixture.index(woken[0]);
    assert!(!fixture.poll(index));
    // Its turn passes on, waking no one: those waiting have no credit
    // either, and wait for it instead.
    assert_eq!(sorted(fixture.woken()), sorted(woken[1..].to_vec()));
    fixture.settle();
    assert_eq!(driver.lock().room.len(), 0);
    for id in &queue {
        fixture
            .peer
            .to_server
            .push(&frame::window_update(*id, 1 << 20));
    }
    fixture.read();
    fixture.settle();
    fixture.drain();
}

// The end of the connection wakes every sender waiting for room, queued or
// woken, and each learns it.
#[test]
fn the_end_of_the_connection_wakes_every_waiting_sender() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut fixture = Fixture::new(&driver, &clock, 8);
    fixture.start();
    fixture.write();
    fixture.fill();
    let woken = fixture.woken();
    assert_eq!(woken.len(), TURN_FRAME_COUNT);
    // One woken finds the output full again, and waits.
    let index = fixture.index(woken[0]);
    assert!(!fixture.poll(index));
    assert_eq!(fixture.queue().len(), 8 - TURN_FRAME_COUNT + 1);
    fixture.peer.to_server.close();
    let mut idle = Context::from_waker(Waker::noop());
    assert!(fixture.reading.as_mut().poll(&mut idle).is_ready());
    assert_eq!(fixture.woken().len(), 8);
    assert_eq!(driver.lock().room.len(), 0);
    fixture.settle();
    assert!(fixture.is_done());
    for index in 0..8 {
        assert!(fixture.result(index).is_err());
    }
}

// A switched stream's flush waits for room alone, needing no credit: one
// dropped while it waits leaves the queue, and one waiting with no credit
// at all is woken for its turn, and finds room.
#[test]
fn a_flush_waits_its_turn_for_room_without_credit() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut fixture = Fixture::with(&driver, &clock, 0, true);
    let id = fixture.switched.unwrap();
    let never = Cancellation::never();
    let mut output = StreamOutput::new(&driver, id);
    fixture.fill();
    {
        let mut flush = pin!(output.flush(&never));
        let mut idle = Context::from_waker(Waker::noop());
        assert!(flush.as_mut().poll(&mut idle).is_pending());
        assert_eq!(fixture.queue(), vec![id]);
    }
    assert!(fixture.queue().is_empty());
    // No stream has credit.
    let mut bytes = Setting::frame_header(1).to_vec();
    bytes.extend(
        Setting {
            id: SettingId::INITIAL_WINDOW_SIZE,
            value: 0,
        }
        .encode(),
    );
    fixture.peer.to_server.push(&bytes);
    fixture.read();
    assert_eq!(driver.lock().connection.send_capacity(id), 0);
    let count = Arc::new(WakeCount::default());
    let waker = Waker::from(count.clone());
    let mut context = Context::from_waker(&waker);
    let mut flush = pin!(output.flush(&never));
    assert!(flush.as_mut().poll(&mut context).is_pending());
    assert_eq!(fixture.queue(), vec![id]);
    fixture.write();
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert!(matches!(
        flush.as_mut().poll(&mut context),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(driver.lock().room.len(), 0);
}
