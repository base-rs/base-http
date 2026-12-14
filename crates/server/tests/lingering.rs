// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_http::{
    Request, Response, Status,
    body::{self, BodyBuffer, BufferedBody, ReadableBody},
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
fn an_unread_upload_is_discarded_so_the_whole_response_arrives() {
    // Far more than the response, so most of it remains to discard.
    const UPLOAD: usize = 32 * 1024 * 1024;
    let (served, _, received) = serve(Options::default(), Cancellation::new(), |address| {
        let mut peer = connect(address);
        peer.get_mut()
            .write_all(
                format!("POST /large HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: {UPLOAD}\r\n\r\n")
                    .as_bytes(),
            )
            .unwrap();
        // The client keeps uploading a body the handler never reads, then ends it.
        let mut uploading = peer.get_ref().try_clone().unwrap();
        let uploader = std::thread::spawn(move || {
            let _ = uploading.write_all(&vec![b'u'; UPLOAD]);
            let _ = uploading.shutdown(std::net::Shutdown::Write);
        });
        let response = head(&mut peer);
        assert_eq!(response.status, 200);
        let mut body = Vec::new();
        peer.read_to_end(&mut body).unwrap();
        uploader.join().unwrap();
        body.len()
    });
    assert_eq!(served.unwrap(), 1);
    assert_eq!(received, LARGE);
}

#[test]
fn lingering_ends_at_the_close_time() {
    let options = Options {
        close_time: Duration::from_millis(100),
        ..Options::default()
    };
    let (served, elapsed, ()) = serve(options, Cancellation::new(), |address| {
        let mut peer = request_then_extra(address, "/", 0);
        let mut body = [0; 5];
        peer.read_exact(&mut body).unwrap();
        // The end of the response arrives at once, before the server closes.
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        // This peer holds the connection long after the close time, so the
        // server closes when lingering times out, not when the peer closes.
        std::thread::sleep(Duration::from_secs(3));
    });
    assert_eq!(served.unwrap(), 1);
    assert!(elapsed >= Duration::from_millis(100), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
}

#[test]
fn forcing_a_stop_ends_lingering_at_once() {
    let options = Options {
        close_time: Duration::from_secs(60),
        ..Options::default()
    };
    let cancellation = Cancellation::new();
    let forcing = cancellation.clone();
    let (served, elapsed, ()) = serve(options, cancellation, move |address| {
        let mut peer = request_then_extra(address, "/", 0);
        let mut body = [0; 5];
        peer.read_exact(&mut body).unwrap();
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        // The server is lingering for this peer, which does not close.
        std::thread::sleep(Duration::from_millis(200));
        forcing.cancel();
        let _ = peer.read(&mut [0]);
    });
    assert_eq!(served.unwrap(), 1);
    // It lingered until forced, then closed long before its close time.
    assert!(elapsed >= Duration::from_millis(200), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(30), "{elapsed:?}");
}

// End to end: a client that ends its output first is answered and closed at
// once, whether the server sees its end before or while lingering.
#[test]
fn a_client_that_closes_first_is_not_lingered_for() {
    let options = Options {
        close_time: Duration::from_secs(60),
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

// Holds the connection open after the response's end has arrived, reporting
// how long the peer waited; a server that lingers closes only when it does.
fn hold(mut peer: BufReader<TcpStream>, wait: Duration) {
    let mut rest = Vec::new();
    let _ = peer.read_to_end(&mut rest);
    std::thread::sleep(wait);
}

#[test]
fn a_rejected_request_lingers_for_its_client() {
    let options = Options {
        close_time: Duration::from_secs(60),
        ..Options::default()
    };
    let (served, elapsed, ()) = serve(options, Cancellation::new(), |address| {
        let mut peer = connect(address);
        peer.get_mut().write_all(b"NOT HTTP\r\n\r\n").unwrap();
        assert_eq!(head(&mut peer).status, 400);
        hold(peer, Duration::from_millis(300));
    });
    assert!(served.is_err());
    assert!(elapsed >= Duration::from_millis(300), "{elapsed:?}");
}

// A response body of one piece, which then ends or fails.
struct Short {
    sent: bool,
    fails: bool,
}

impl ReadableBody for Short {
    type Error = io::Error;
    fn close(&mut self, _: Option<io::Error>) {}
    async fn read(
        &mut self,
        buffer: &mut BodyBuffer,
        _: usize,
        _: &Cancellation,
    ) -> Result<body::Read, io::Error> {
        if !std::mem::replace(&mut self.sent, true) {
            buffer.extend(b"part");
            Ok(body::Read::more(4))
        } else if self.fails {
            Err(io::Error::other("the body failed"))
        } else {
            Ok(body::Read::ended())
        }
    }
}

// Answers with a body that fails, or switches protocols and sends a short
// body that ends without reading the switched input.
struct CutShort;

impl<'h> Handler<'h, ServerContext> for CutShort {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = Short;
    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<Short>, io::Error> {
        if request.protocol.is_some() {
            let body = Short {
                sent: false,
                fails: false,
            };
            let mut response = Response::new(Status::SWITCHING_PROTOCOLS, body);
            response.protocol = request.metadata.protocol;
            return Ok(response);
        }
        let body = Short {
            sent: false,
            fails: true,
        };
        Ok(Response::new(Status::OK, body))
    }
}

// Serve one connection with `CutShort` and a long close time, returning its
// result and how long serving took.
fn serve_cut_short(request: &'static [u8]) -> (Result<u64, base_http_server::Error>, Duration) {
    let scheduler = scheduler();
    let options = Options {
        close_time: Duration::from_secs(60),
        ..Options::default()
    };
    let result = block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let peer = std::thread::spawn(move || {
            let mut peer = connect(address);
            peer.get_mut().write_all(request).unwrap();
            hold(peer, Duration::from_secs(1));
        });
        let never = Cancellation::never();
        let (socket, _) = scheduler.socket_accept(&listener, &never).await.unwrap();
        scheduler.socket_close(listener).await.unwrap();
        let started = Instant::now();
        let served =
            base_http_server::serve_connection(&scheduler, socket, &CutShort, &options, &never)
                .await;
        let elapsed = started.elapsed();
        peer.join().unwrap();
        (served, elapsed)
    });
    block_on(scheduler.shutdown());
    result
}

#[test]
fn a_response_cut_short_closes_without_lingering() {
    let (served, elapsed) = serve_cut_short(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(served.is_err());
    // The peer holds the connection for a second; the server did not wait for it.
    assert!(elapsed < Duration::from_millis(800), "{elapsed:?}");
}

#[test]
fn a_switched_connection_closes_without_lingering() {
    let (served, elapsed) = serve_cut_short(
        b"GET / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n",
    );
    assert_eq!(served.unwrap(), 1);
    assert!(elapsed < Duration::from_millis(800), "{elapsed:?}");
}

#[test]
fn a_close_time_beyond_the_clock_lingers_until_the_client_closes() {
    let options = Options {
        close_time: Duration::MAX,
        ..Options::default()
    };
    let (served, elapsed, ()) = serve(options, Cancellation::new(), |address| {
        let peer = request_then_extra(address, "/", 0);
        hold(peer, Duration::from_millis(300));
    });
    assert_eq!(served.unwrap(), 1);
    assert!(elapsed >= Duration::from_millis(300), "{elapsed:?}");
}

#[test]
fn a_stop_with_the_next_request_already_sent_delivers_both_responses_whole() {
    let cancellation = Cancellation::new();
    let stopping = cancellation.clone();
    let (served, _, ()) = serve(Options::default(), cancellation, move |address| {
        let mut peer = connect(address);
        peer.get_mut()
            .write_all(b"GET /large HTTP/1.1\r\nHost: x\r\n\r\nGET / HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let response = head(&mut peer);
        assert!(stopping.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
        assert_eq!(body(&mut peer, &response).0.len(), LARGE);
        let response = head(&mut peer);
        assert_eq!(response.get("connection"), Some("close"));
        assert_eq!(body(&mut peer, &response).0, b"hello");
        let mut rest = Vec::new();
        peer.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty());
    });
    assert_eq!(served.unwrap(), 2);
}

#[test]
fn a_lingering_connection_is_not_counted_as_forced() {
    let scheduler = scheduler();
    let (statistics, elapsed) = block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let cancellation = Cancellation::new();
        let started = Instant::now();
        let peer = {
            let cancellation = cancellation.clone();
            std::thread::spawn(move || {
                let mut peer = request_then_extra(address, "/", 0);
                let mut body = [0; 5];
                peer.read_exact(&mut body).unwrap();
                assert_eq!(peer.read(&mut [0]).unwrap(), 0);
                // The connection is lingering when the stop's deadline forces it.
                assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_millis(100))));
                std::thread::sleep(Duration::from_millis(500));
            })
        };
        let options = Options {
            close_time: Duration::from_secs(60),
            ..Options::default()
        };
        let statistics = base_http_server::Server::new(
            &Sized,
            base_http_server::Endpoint::new(listener),
            &options,
        )
        .run(&scheduler, &cancellation)
        .await
        .unwrap();
        let elapsed = started.elapsed();
        peer.join().unwrap();
        (statistics, elapsed)
    });
    block_on(scheduler.shutdown());
    // The deadline cut off a connection that was lingering.
    assert!(elapsed >= Duration::from_millis(100), "{elapsed:?}");
    assert_eq!(statistics.requests, 1);
    assert_eq!(statistics.forced_connections, 0);
    assert_eq!(statistics.failed_connections, 0);
}

// Returns an informational status as its final response, which the writer refuses.
struct Refused;

impl<'h> Handler<'h, ServerContext> for Refused {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        _: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, io::Error> {
        Ok(Response::new(Status::CONTINUE, BufferedBody::default()))
    }
}

#[test]
fn a_refused_response_to_a_request_with_a_body_lingers() {
    let scheduler = scheduler();
    let options = Options {
        close_time: Duration::from_secs(60),
        ..Options::default()
    };
    let (served, elapsed) = block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let peer = std::thread::spawn(move || {
            let mut peer = connect(address);
            peer.get_mut()
                .write_all(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nhello")
                .unwrap();
            assert_eq!(head(&mut peer).status, 500);
            hold(peer, Duration::from_millis(300));
        });
        let never = Cancellation::never();
        let (socket, _) = scheduler.socket_accept(&listener, &never).await.unwrap();
        scheduler.socket_close(listener).await.unwrap();
        let started = Instant::now();
        let served =
            base_http_server::serve_connection(&scheduler, socket, &Refused, &options, &never)
                .await;
        let elapsed = started.elapsed();
        peer.join().unwrap();
        (served, elapsed)
    });
    block_on(scheduler.shutdown());
    assert!(served.is_err());
    // The request body held the input, which the server took back to linger.
    assert!(elapsed >= Duration::from_millis(300), "{elapsed:?}");
}

// A close that does not linger still ends its output within the close time,
// which over plain TCP takes one attempt: a client that reads receives the
// whole response and then the end of the stream, with any close time.
#[test]
fn a_close_that_does_not_linger_delivers_its_whole_response() {
    for close_time in [Duration::ZERO, Duration::from_secs(60)] {
        let options = Options {
            close_time,
            ..Options::default()
        };
        let (served, elapsed, received) = serve(options, Cancellation::new(), |address| {
            let mut peer = connect(address);
            // With a zero close time a close never lingers; otherwise the
            // client ends its input, so the server reads that and does not.
            peer.get_mut()
                .write_all(b"GET /large HTTP/1.1\r\nHost: x\r\n\r\n")
                .unwrap();
            peer.get_mut().shutdown(std::net::Shutdown::Write).unwrap();
            let response = head(&mut peer);
            let (data, _) = body(&mut peer, &response);
            assert_eq!(peer.read(&mut [0]).unwrap(), 0);
            data.len()
        });
        assert_eq!(served.unwrap(), 1);
        assert_eq!(received, LARGE);
        assert!(elapsed < Duration::from_secs(30), "{elapsed:?}");
    }
}
