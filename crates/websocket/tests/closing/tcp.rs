// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A server's sessions over TCP: a graceful stop closes them with 1001,
//! going away, within their close timeout, and a forced stop ends them at
//! once; a session failed while its peer is still sending lingers, so that
//! the peer reads the close rather than a reset.
use std::{
    io::{BufRead as _, BufReader, Read as _, Write as _},
    net::{SocketAddr, TcpStream},
    time::{Duration, Instant},
};

use base_http_server::{Endpoint, Options, Server, Statistics};
use base_scheduler::{Cancellation, SocketLocalAddress};
use base_scheduler_native::NativeScheduler;
use futures_lite::future::block_on;

use crate::support::Echoing;

// Serve `Echoing` while `peer` runs on its own thread with the server's
// address and cancellation.
fn serve(peer: impl FnOnce(SocketAddr, Cancellation) + Send + 'static) -> Statistics {
    let scheduler = NativeScheduler::new().unwrap();
    let handler = Echoing;
    let options = Options::default();
    let statistics = block_on(async {
        let endpoint = Endpoint::bind(&scheduler, "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let address = scheduler.socket_local_address(endpoint.listener()).unwrap();
        let cancellation = Cancellation::new();
        let peer = {
            let cancellation = cancellation.clone();
            std::thread::spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    peer(address, cancellation.clone())
                }));
                // A failing peer forces the server, so the test fails
                // rather than waits.
                if result.is_err() {
                    cancellation.cancel();
                }
                result
            })
        };
        let statistics = Server::new(&handler, endpoint, &options)
            .run(&scheduler, &cancellation)
            .await
            .unwrap();
        if let Err(panic) = peer.join().unwrap() {
            std::panic::resume_unwind(panic);
        }
        statistics
    });
    block_on(scheduler.shutdown());
    statistics
}

// Open a session at `address`, and check that it echoes.
fn open(address: SocketAddr) -> BufReader<TcpStream> {
    open_at(address, "/")
}

// Open a session at `address` and `path`, and check that it echoes.
fn open_at(address: SocketAddr, path: &str) -> BufReader<TcpStream> {
    let stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut peer = BufReader::new(stream);
    peer.get_mut()
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n").as_bytes(),
        )
        .unwrap();
    let mut line = String::new();
    peer.read_line(&mut line).unwrap();
    assert!(line.starts_with("HTTP/1.1 101"), "{line}");
    while line != "\r\n" {
        line.clear();
        peer.read_line(&mut line).unwrap();
    }
    // Masked with a zero key.
    peer.get_mut()
        .write_all(&[0x81, 0x82, 0, 0, 0, 0, b'h', b'i'])
        .unwrap();
    let mut echo = [0; 4];
    peer.read_exact(&mut echo).unwrap();
    assert_eq!(echo, [0x81, 2, b'h', b'i']);
    peer
}

// What the server sends until it closes the connection.
fn rest(peer: &mut BufReader<TcpStream>) -> Vec<u8> {
    let mut rest = Vec::new();
    let _ = peer.read_to_end(&mut rest);
    rest
}

const GOING_AWAY: [u8; 4] = [0x88, 2, 0x03, 0xe9];

#[test]
fn a_graceful_stop_closes_a_session_with_1001() {
    let statistics = serve(|address, cancellation| {
        let mut peer = open(address);
        assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
        let mut close = [0; 4];
        peer.read_exact(&mut close).unwrap();
        assert_eq!(close, GOING_AWAY);
        // Answered, the server ends the connection.
        peer.get_mut()
            .write_all(&[0x88, 0x82, 0, 0, 0, 0, 0x03, 0xe9])
            .unwrap();
        assert!(rest(&mut peer).is_empty());
    });
    assert_eq!(statistics.failed_connections, 0);
    assert_eq!(statistics.forced_connections, 0);
}

#[test]
fn a_peer_that_never_answers_the_1001_is_ended_at_the_close_timeout() {
    let statistics = serve(|address, cancellation| {
        let mut peer = open(address);
        let stopped = Instant::now();
        assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
        // The support's sessions wait 300 ms for a close.
        assert_eq!(rest(&mut peer), GOING_AWAY);
        assert!(stopped.elapsed() >= Duration::from_millis(250));
    });
    assert_eq!(statistics.failed_connections, 0);
    assert_eq!(statistics.forced_connections, 0);
}

#[test]
fn a_forced_stop_ends_a_closing_session_at_once() {
    let statistics = serve(|address, cancellation| {
        let mut peer = open(address);
        let stopped = Instant::now();
        // Forced before the session's close timeout.
        assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_millis(50))));
        assert_eq!(rest(&mut peer), GOING_AWAY);
        assert!(stopped.elapsed() < Duration::from_millis(250));
    });
    assert_eq!(statistics.forced_connections, 1);
}

#[test]
fn a_peer_still_sending_when_the_session_fails_reads_its_close() {
    let statistics = serve(|address, cancellation| {
        let mut peer = open(address);
        // A binary frame of the default limit and one byte more: the session
        // fails at its header, with 16 MiB still to come.
        let size = 16usize << 20 | 1;
        let mut header = vec![0x82, 0x80 | 127];
        header.extend((size as u64).to_be_bytes());
        header.extend([0; 4]);
        let mut writer = peer.get_ref().try_clone().unwrap();
        let sending = std::thread::spawn(move || {
            writer.write_all(&header)?;
            let chunk = vec![0; 64 << 10];
            for _ in 0..size / chunk.len() {
                writer.write_all(&chunk)?;
            }
            writer.write_all(&[0])?;
            // Then answers the close, as a peer reading it after sending
            // would.
            writer.write_all(&[0x88, 0x82, 0, 0, 0, 0, 0x03, 0xf1])?;
            writer.shutdown(std::net::Shutdown::Write)
        });
        // Every byte was taken, none refused with a reset.
        sending.join().unwrap().unwrap();
        let mut close = [0; 4];
        peer.read_exact(&mut close).unwrap();
        assert_eq!([close[0], close[2], close[3]], [0x88, 0x03, 0xf1]);
        // The reason, then the end of the connection.
        assert_eq!(rest(&mut peer).len(), usize::from(close[1]) - 2);
        // Gracefully, so that the session ends as it would.
        assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
    });
    // The session failed for its peer's violation.
    assert_eq!(statistics.failed_connections, 1);
}

#[test]
fn a_graceful_stop_while_a_failed_session_lingers_reports_its_failure() {
    let statistics = serve(|address, cancellation| {
        let mut peer = open(address);
        // A frame over the limit, in part, which fails the session.
        let mut frame = vec![0x82, 0x80 | 127];
        frame.extend((16u64 << 20 | 1).to_be_bytes());
        frame.extend([0; 4 + 1024]);
        peer.get_mut().write_all(&frame).unwrap();
        // Its close, and the end of its output, while it lingers for this
        // side, which never ends its own.
        let mut close = [0; 4];
        peer.read_exact(&mut close).unwrap();
        assert_eq!([close[0], close[2], close[3]], [0x88, 0x03, 0xf1]);
        assert_eq!(rest(&mut peer).len(), usize::from(close[1]) - 2);
        let stopped = Instant::now();
        assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
        // Still lingering, for at most its close timeout: the connection
        // closes, and a write is refused, within it.
        let refused = loop {
            if peer.get_mut().write_all(&[0; 1024]).is_err() {
                break stopped.elapsed();
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        assert!(refused < Duration::from_secs(2), "{refused:?}");
    });
    assert_eq!(statistics.failed_connections, 1);
    assert_eq!(statistics.forced_connections, 0);
}

static STOPPED: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();

#[test]
fn a_graceful_stop_after_a_failed_session_lingered_reports_its_failure_at_once() {
    let statistics = serve(|address, cancellation| {
        let mut peer = open_at(address, "/hold");
        // A frame with a reserved opcode, which fails the session.
        peer.get_mut().write_all(&[0x83, 0x80, 0, 0, 0, 0]).unwrap();
        let mut close = [0; 4];
        peer.read_exact(&mut close).unwrap();
        assert_eq!([close[0], close[2], close[3]], [0x88, 0x03, 0xea]);
        assert_eq!(rest(&mut peer).len(), usize::from(close[1]) - 2);
        // Ending this side's output ends the session's linger, and the
        // application, holding on, waits for the stop.
        peer.get_mut().shutdown(std::net::Shutdown::Write).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        STOPPED.set(Instant::now()).unwrap();
        assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
    });
    // The session lingers no more, its input having ended, so the server
    // stops well within the session's close timeout of 300 ms.
    let stopping = STOPPED.get().unwrap().elapsed();
    assert!(stopping < Duration::from_millis(200), "{stopping:?}");
    assert_eq!(statistics.failed_connections, 1);
    assert_eq!(statistics.forced_connections, 0);
}
