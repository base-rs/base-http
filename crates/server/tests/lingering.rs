// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_http::{
    Request, Response, Status,
    body::{BufferedBody, ReadableBody},
};
use base_http_server::{Handler, Options, ServerContext};
use base_scheduler::{Cancellation, SocketAccept, SocketClose};
use futures_lite::future::block_on;
use std::{
    io::{self, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    time::{Duration, Instant},
};

mod support;
use support::*;

const LARGE: usize = 8 * 1024 * 1024;

// Answers `/large` with 8 MiB, and anything else with five bytes.
struct Sized;

impl<'h> Handler<'h, ServerContext> for Sized {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, io::Error> {
        let large = request.path.as_deref() == Some("/large");
        let body = if large {
            vec![0x5a; LARGE]
        } else {
            b"hello".to_vec()
        };
        Ok(Response::new(Status::OK, BufferedBody::from(body)))
    }
}

// Serve one connection with `options` and `cancellation`, while `peer` runs on
// its own thread, returning the connection's result, how long serving took,
// and the peer's result.
fn serve<T: Send + 'static>(
    options: Options,
    cancellation: Cancellation,
    peer: impl FnOnce(SocketAddr) -> T + Send + 'static,
) -> (Result<u64, base_http_server::Error>, Duration, T) {
    let scheduler = scheduler();
    let result = block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let peer = std::thread::spawn(move || peer(address));
        let never = Cancellation::never();
        let (socket, _) = scheduler.socket_accept(&listener, &never).await.unwrap();
        scheduler.socket_close(listener).await.unwrap();
        let started = Instant::now();
        let served =
            base_http_server::serve_connection(&scheduler, socket, &Sized, &options, &cancellation)
                .await;
        let elapsed = started.elapsed();
        (served, elapsed, peer.join().unwrap())
    });
    block_on(scheduler.shutdown());
    result
}

// Send a request that closes the connection, wait for its response head, then
// send `extra` bytes the server never reads as a request.
fn request_then_extra(address: SocketAddr, path: &str, extra: usize) -> BufReader<TcpStream> {
    let mut peer = connect(address);
    peer.get_mut()
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .unwrap();
    let response = head(&mut peer);
    assert_eq!(response.status, 200);
    assert_eq!(response.get("connection"), Some("close"));
    peer.get_mut().write_all(&vec![b'x'; extra]).unwrap();
    peer
}

#[test]
fn a_closing_server_delivers_its_whole_response_despite_unread_input() {
    let options = Options::default();
    let (served, _, received) = serve(options, Cancellation::new(), |address| {
        let mut peer = request_then_extra(address, "/large", 64);
        // The response is still being sent when the input arrives; read it slowly.
        std::thread::sleep(Duration::from_millis(100));
        let mut body = Vec::new();
        peer.read_to_end(&mut body).unwrap();
        body.len()
    });
    assert_eq!(served.unwrap(), 1);
    assert_eq!(received, LARGE);
}

#[test]
fn lingering_ends_once_the_byte_limit_is_discarded() {
    let options = Options {
        linger_time: Duration::from_secs(60),
        linger_limit: 1024,
        ..Options::default()
    };
    let (served, elapsed, ()) = serve(options, Cancellation::new(), |address| {
        let mut peer = request_then_extra(address, "/", 4096);
        let mut body = [0; 5];
        peer.read_exact(&mut body).unwrap();
        assert_eq!(&body, b"hello");
        // The server closes without waiting for this peer, which never closes.
        let _ = peer.read(&mut [0]);
    });
    assert_eq!(served.unwrap(), 1);
    assert!(elapsed < Duration::from_secs(30), "{elapsed:?}");
}

#[test]
fn lingering_ends_at_the_linger_time() {
    let options = Options {
        linger_time: Duration::from_millis(100),
        ..Options::default()
    };
    let (served, elapsed, ()) = serve(options, Cancellation::new(), |address| {
        let mut peer = request_then_extra(address, "/", 16);
        let mut body = [0; 5];
        peer.read_exact(&mut body).unwrap();
        // The end of the response arrives at once, before the server closes.
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        // This peer never closes, so the server closes once lingering times out.
        std::thread::sleep(Duration::from_millis(500));
    });
    assert_eq!(served.unwrap(), 1);
    assert!(elapsed >= Duration::from_millis(100), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(30), "{elapsed:?}");
}

#[test]
fn forcing_a_stop_ends_lingering_at_once() {
    let options = Options {
        linger_time: Duration::from_secs(60),
        ..Options::default()
    };
    let cancellation = Cancellation::new();
    let forcing = cancellation.clone();
    let (served, elapsed, ()) = serve(options, cancellation, move |address| {
        let mut peer = request_then_extra(address, "/", 0);
        let mut body = [0; 5];
        peer.read_exact(&mut body).unwrap();
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        // The server is lingering for this peer, which never closes.
        forcing.cancel();
        let _ = peer.read(&mut [0]);
    });
    assert_eq!(served.unwrap(), 1);
    assert!(elapsed < Duration::from_secs(30), "{elapsed:?}");
}

#[test]
fn a_client_that_closes_first_is_not_lingered_for() {
    let options = Options {
        linger_time: Duration::from_secs(60),
        ..Options::default()
    };
    let (served, elapsed, ()) = serve(options, Cancellation::new(), |address| {
        let mut peer = connect(address);
        peer.get_mut()
            .write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let response = head(&mut peer);
        assert_eq!(body(&mut peer, &response).0, b"hello");
        // The client ends its output; the server reads the end and closes.
        peer.get_mut().shutdown(std::net::Shutdown::Write).unwrap();
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    });
    assert_eq!(served.unwrap(), 1);
    assert!(elapsed < Duration::from_secs(30), "{elapsed:?}");
}
