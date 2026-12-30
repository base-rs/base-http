// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Switched streams: a 2xx to a CONNECT whose body streams itself, run in
//! its stream's own worker with the request body as its input, after which
//! each side ends the stream in order.

use super::*;
use crate::streamable::{Mode, SIZE, Switch};
use base_http::{Protocol, body::BufferList};

// Windows of 1 MiB on both ends, smaller than what the tests that use them
// send, so that their peers wait for credit.
const WINDOW_SIZE: u32 = 1 << 20;

fn windows() -> base_http2::Options {
    base_http2::Options {
        stream_window_size: WINDOW_SIZE,
        connection_window_size: WINDOW_SIZE,
        ..base_http2::Options::default()
    }
}

fn http2_windows() -> Options {
    Options {
        http2: windows(),
        ..http2(Plaintext::Http2)
    }
}

impl Peer {
    // Open a CONNECT, an extended one for `protocol`.
    fn connect(&mut self, protocol: Option<&str>) -> StreamId {
        let mut head = RequestMetadata::new(Method::CONNECT);
        head.authority = Some(Authority::from("localhost:443"));
        if let Some(protocol) = protocol {
            head.protocol = Some(Protocol::new(protocol).unwrap());
            head.scheme = Some(Scheme::HTTP);
            head.path = Some(Path::from("/chat"));
        }
        let id = self.connection.open(&head, None, false).unwrap();
        self.flush();
        id
    }

    // Send `bytes` as the server's credit allows, reading meanwhile, then
    // the end when `end_stream`.
    fn send(&mut self, id: StreamId, bytes: &[u8], end_stream: bool) {
        let mut list = BufferList::from(bytes.to_vec());
        loop {
            let size = self
                .connection
                .send_data_from(id, &mut list, end_stream)
                .unwrap();
            self.flush();
            if list.is_empty() {
                return;
            }
            if size == 0 {
                assert!(self.read(), "the server closed first");
            }
        }
    }

    fn status(&self, id: StreamId) -> Option<Status> {
        self.events.iter().find_map(|event| match event {
            Event::Response { stream, head, .. } if *stream == id => Some(head.status),
            _ => None,
        })
    }

    fn reset(&self, id: StreamId) -> Option<ErrorCode> {
        self.events.iter().find_map(|event| match event {
            Event::Reset { stream, code, .. } if *stream == id => Some(*code),
            _ => None,
        })
    }
}

#[test]
fn a_connect_s_streaming_body_echoes_its_stream_and_both_ends_close_in_order() {
    let mut options = http2(Plaintext::Http2);
    options.http2.connect_protocol = true;
    let (served, ()) = serve(Switch(Mode::Echo), options, |socket, _| {
        let mut peer = Peer::new(socket);
        // A classic CONNECT, then an extended one, whose 101 goes as a 200
        // (RFC 8441 §5), once the server's SETTINGS allow it.
        let classic = peer.connect(None);
        peer.until(|peer| peer.connection.remote_settings().enable_connect_protocol);
        let extended = peer.connect(Some("echo"));
        for id in [classic, extended] {
            peer.until(|peer| peer.status(id).is_some());
            assert_eq!(peer.status(id), Some(Status::OK));
            peer.send(id, b"one", false);
            peer.until(|peer| peer.received.get(&id).is_some_and(|data| data == b"one"));
            // The peer's end arrives with its last data, and the session's
            // end follows its echo of it.
            peer.send(id, b"two", true);
            peer.until(|peer| peer.ended(id));
            assert_eq!(peer.received[&id], b"onetwo");
            assert_eq!(peer.reset(id), None);
        }
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    assert_eq!(served.unwrap(), 2);
}

#[test]
fn a_streaming_body_writes_and_reads_more_than_a_window_at_once() {
    let (served, ()) = serve(Switch(Mode::Duplex), http2_windows(), |socket, _| {
        let mut peer = Peer::with_options(socket, windows());
        let id = peer.connect(None);
        peer.send(id, &vec![b'r'; SIZE], true);
        peer.until(|peer| peer.ended(id));
        assert_eq!(peer.received[&id].len(), SIZE);
        assert_eq!(peer.reset(id), None);
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    assert_eq!(served.unwrap(), 1);
}

#[test]
fn a_stream_its_session_ended_awaits_its_peer_s_end_and_returns_its_credit() {
    let (served, ()) = serve(Switch(Mode::Return), http2_windows(), |socket, _| {
        let mut peer = Peer::with_options(socket, windows());
        let id = peer.connect(None);
        // The session returned without ending its output, which the server
        // ends.
        peer.until(|peer| peer.ended(id));
        assert_eq!(peer.received[&id], b"early");
        // Its input was dropped, yet the stream still receives, its data
        // discarded and its credit returned, more than a window of it, for a
        // peer that ends a little later.
        peer.send(id, &vec![b'r'; 3 << 20], false);
        std::thread::sleep(Duration::from_millis(50));
        peer.send(id, &[], true);
        // A later stream is answered after it, and neither is reset.
        let later = peer.connect(None);
        peer.until(|peer| peer.ended(later));
        peer.send(later, &[], true);
        assert_eq!(peer.reset(id), None);
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
        assert_eq!(peer.reset(later), None);
    });
    assert_eq!(served.unwrap(), 2);
}

#[test]
fn a_stream_its_peer_does_not_end_is_cancelled_at_the_close_time() {
    let mut options = http2(Plaintext::Http2);
    options.close_time = Duration::from_millis(100);
    let (served, ()) = serve(Switch(Mode::Return), options, |socket, _| {
        let mut peer = Peer::new(socket);
        let id = peer.connect(None);
        peer.until(|peer| peer.ended(id));
        let ended = Instant::now();
        peer.until(|peer| peer.reset(id).is_some());
        assert!(ended.elapsed() >= Duration::from_millis(50));
        assert_eq!(peer.reset(id), Some(ErrorCode::CANCEL));
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    // The session finished, so its exchange was answered.
    assert_eq!(served.unwrap(), 1);
}

#[test]
fn a_failing_streaming_body_resets_only_its_stream() {
    let (served, ()) = serve(Switch(Mode::Fail), http2(Plaintext::Http2), |socket, _| {
        let mut peer = Peer::new(socket);
        let first = peer.connect(None);
        peer.until(|peer| peer.reset(first).is_some());
        assert_eq!(peer.status(first), Some(Status::OK));
        assert_eq!(peer.reset(first), Some(ErrorCode::INTERNAL_ERROR));
        let second = peer.connect(None);
        peer.until(|peer| peer.reset(second).is_some());
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    // Neither was answered.
    assert_eq!(served.unwrap(), 0);
}

#[test]
fn a_streaming_body_runs_on_its_parent_and_aborting_resets_its_stream() {
    let (served, ()) = serve(
        Switch(Mode::Placed),
        http2(Plaintext::Http2),
        |socket, _| {
            let mut peer = Peer::new(socket);
            let id = peer.connect(None);
            peer.until(|peer| peer.ended(id));
            assert_eq!(peer.status(id), Some(Status::OK));
            assert_eq!(peer.reset(id), Some(ErrorCode::CANCEL));
            peer.socket.shutdown(Shutdown::Write).unwrap();
            peer.closed();
        },
    );
    assert_eq!(served.unwrap(), 1);
}

#[test]
fn a_forced_stop_cancels_a_streaming_body() {
    let (served, ()) = serve(
        Switch(Mode::Echo),
        http2(Plaintext::Http2),
        |socket, stop| {
            let mut peer = Peer::new(socket);
            let id = peer.connect(None);
            peer.until(|peer| peer.status(id).is_some());
            stop.cancel();
            peer.closed();
        },
    );
    assert!(matches!(served, Err(Error::Cancelled)));
}

#[test]
fn a_streaming_body_on_a_response_that_does_not_switch_is_answered_with_a_500() {
    let (served, ()) = serve(Switch(Mode::Echo), http2(Plaintext::Http2), |socket, _| {
        let mut peer = Peer::new(socket);
        // A 101 to a GET, and a 200 to one.
        for path in ["/", "/ordinary"] {
            assert_eq!(peer.get(path), (Status::INTERNAL_SERVER_ERROR, Vec::new()));
        }
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    assert_eq!(served.unwrap(), 0);
}

#[test]
fn a_head_http2_cannot_carry_is_answered_with_a_500() {
    let (served, ()) = serve(Demo::new(), http2(Plaintext::Http2), |socket, _| {
        let mut peer = Peer::new(socket);
        assert_eq!(
            peer.get("/invalid"),
            (Status::INTERNAL_SERVER_ERROR, Vec::new())
        );
        assert_eq!(peer.get("/").0, Status::OK);
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    assert_eq!(served.unwrap(), 1);
}
