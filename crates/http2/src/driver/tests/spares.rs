// Released under the MIT License.
// Copyright, 2027, by Samuel Williams.

//! A server's retired streams' signals, kept in a `CancellationPool` for new
//! streams to renew. The pool's own tests cover which spare it renews, keeps
//! and drops; these check what the driver owns: which signals go to the pool,
//! its limit, and that a stream's signal keeps its contract when renewed.
//! `tests/stream_signals.rs` checks that a new stream renews a spare rather
//! than allocate.

use super::*;
use base_http::body::EmptyBody;

// A driver whose streams' signals are children of `connection`.
fn server_of(connection: &Cancellation, options: Options, clock: &TestClock) -> Driver {
    Driver::new(Role::Server, options, clock.now(), connection)
}

// Process what the peer has written, as the driver's reader would.
fn receive(driver: &Driver, peer: &mut Peer, clock: &TestClock) {
    peer.flush();
    let mut input = StreamBuffer::new();
    input.extend(&peer.to_server.take(&mut Context::from_waker(Waker::noop())));
    driver.receive(&mut input, clock.now()).unwrap();
}

// Open a request with no body on the peer, and accept it.
fn accept(driver: &Driver, peer: &mut Peer, clock: &TestClock) -> Incoming {
    let id = peer.open("/", None, true);
    receive(driver, peer, clock);
    let Poll::Ready(Some(incoming)) = driver.poll_accept(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("a request is accepted");
    };
    assert_eq!(incoming.stream, id);
    incoming
}

// Answer a request and end its exchange, as the server does, which retires
// its stream, and return its signal as its handler held it.
fn answer(driver: &Driver, incoming: Incoming) -> Cancellation {
    let Incoming {
        stream,
        request,
        cancellation,
    } = incoming;
    drop(request);
    let response = Response::new(Status::OK, EmptyBody);
    block_on(driver.send_response(stream, response, &Cancellation::never())).unwrap();
    driver.finish(stream);
    cancellation
}

// The limit of a server's spares is one per stream the peer may open, and at
// most `SPARE_COUNT_LIMIT` however many that is.
#[test]
fn the_spare_count_limit_is_one_per_stream_the_peer_may_open_and_at_most_128() {
    let limit = |count| {
        spare_count_limit(&Options {
            concurrent_stream_count_limit: count,
            ..Options::default()
        })
    };
    assert_eq!(limit(0), 0);
    assert_eq!(limit(2), 2);
    assert_eq!(limit(100), 100);
    assert_eq!(limit(128), SPARE_COUNT_LIMIT);
    assert_eq!(limit(u32::MAX), SPARE_COUNT_LIMIT);
    assert_eq!(SPARE_COUNT_LIMIT, 128);
}

// A server keeps its streams' signals; a client, which gives them to the
// caller, keeps none.
#[test]
fn only_a_server_keeps_its_streams_signals() {
    let connection = Cancellation::new();
    let now = Instant::now();
    let server = Driver::new(Role::Server, Options::default(), now, &connection);
    let client = Driver::new(Role::Client, Options::default(), now, &connection);
    assert!(server.lock().spares.is_some());
    assert!(client.lock().spares.is_none());
}

// A retired stream's signal, once its handler has dropped its clone, is
// renewed for the next stream, whose reset cancels it and not the connection.
#[test]
fn a_renewed_signal_is_cancelled_by_its_streams_reset() {
    let clock = TestClock::new();
    let connection = Cancellation::new();
    let driver = server_of(&connection, Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let first = accept(&driver, &mut peer, &clock);
    drop(answer(&driver, first));
    let second = accept(&driver, &mut peer, &clock);
    assert!(!second.cancellation.is_cancelled());
    peer.connection.cancel(second.stream, ErrorCode::CANCEL);
    receive(&driver, &mut peer, &clock);
    assert!(second.cancellation.is_cancelled());
    assert!(!connection.is_cancelled());
}

// A signal its handler holds past its stream's end is never given to a later
// stream: later streams' resets, whether their signals are renewed or new,
// don't reach it, and it is still cancelled with its connection.
#[test]
fn a_signal_held_past_its_stream_sees_no_later_streams_reset() {
    let clock = TestClock::new();
    let connection = Cancellation::new();
    let driver = server_of(&connection, Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let first = accept(&driver, &mut peer, &clock);
    let held = answer(&driver, first);
    for _ in 0..4 {
        // A stream whose handler lets its signal go, leaving a spare that a
        // later stream can renew.
        let free = accept(&driver, &mut peer, &clock);
        drop(answer(&driver, free));
        let reset = accept(&driver, &mut peer, &clock);
        peer.connection.cancel(reset.stream, ErrorCode::CANCEL);
        receive(&driver, &mut peer, &clock);
        assert!(reset.cancellation.is_cancelled());
        assert!(!held.is_cancelled());
        drop(reset.request);
        driver.finish(reset.stream);
    }
    connection.cancel();
    assert!(held.is_cancelled());
}

// A renewed signal keeps its place among the connection's children, so the
// connection's cancellation reaches it as it would a new child.
#[test]
fn a_renewed_signal_is_cancelled_with_its_connection() {
    let clock = TestClock::new();
    let connection = Cancellation::new();
    let driver = server_of(&connection, Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let first = accept(&driver, &mut peer, &clock);
    drop(answer(&driver, first));
    let second = accept(&driver, &mut peer, &clock);
    connection.cancel();
    assert!(second.cancellation.is_cancelled());
}

// Once the connection is cancelled, its spares are cancelled with it and not
// renewed: a new stream gets a new child, which comes out cancelled, as any
// stream's did before spares were kept.
#[test]
fn a_new_stream_of_a_cancelled_connection_comes_out_cancelled() {
    let clock = TestClock::new();
    let connection = Cancellation::new();
    let driver = server_of(&connection, Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let first = accept(&driver, &mut peer, &clock);
    drop(answer(&driver, first));
    connection.cancel();
    let second = accept(&driver, &mut peer, &clock);
    assert!(second.cancellation.is_cancelled());
}
