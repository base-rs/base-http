// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_http::{
    Request, Response, Status,
    body::{BufferedBody, ReadableBody},
};
use base_http_server::{Handler, Options, ServerContext, Statistics};
use base_scheduler::{Cancellation, SocketAccept, SocketClose};
use futures_lite::future::block_on;
use std::{
    io::{self, BufReader, ErrorKind, Read, Write},
    net::{SocketAddr, TcpStream},
    sync::{Mutex, mpsc},
    time::{Duration, Instant},
};

mod support;
use support::*;

// Answers `/` at once. `/slow` reports that it has started and waits for
// `release`; `/winds-down` reports that it has started and waits for a stop.
struct Gated {
    started: Mutex<mpsc::Sender<()>>,
    release: Cancellation,
}

impl<'h> Handler<'h, ServerContext> for Gated {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        cancellation: &Cancellation,
    ) -> Result<Response<BufferedBody>, io::Error> {
        let path = request.path.as_ref().map(|path| path.as_str().to_owned());
        let body = match path.as_deref() {
            Some("/slow") => {
                self.started.lock().unwrap().send(()).unwrap();
                self.release.cancelled().await;
                "done"
            }
            Some("/winds-down") => {
                self.started.lock().unwrap().send(()).unwrap();
                cancellation.stop_requested().await;
                assert!(!cancellation.is_cancelled());
                "stopped"
            }
            _ => "hello",
        };
        Ok(Response::new(
            Status::OK,
            BufferedBody::from(body.as_bytes().to_vec()),
        ))
    }
}

// Serve with `Gated` while `peer` runs on its own thread with the server's
// cancellation, the handler's release and its started notifications.
fn serve<T: Send + 'static>(
    peer: impl FnOnce(SocketAddr, Cancellation, Cancellation, mpsc::Receiver<()>) -> T + Send + 'static,
) -> (Statistics, T) {
    let scheduler = scheduler();
    let (started, started_receiver) = mpsc::channel();
    let handler = Gated {
        started: Mutex::new(started),
        release: Cancellation::new(),
    };
    let result = block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let cancellation = Cancellation::new();
        let peer = {
            let (cancellation, release) = (cancellation.clone(), handler.release.clone());
            std::thread::spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    peer(
                        address,
                        cancellation.clone(),
                        release.clone(),
                        started_receiver,
                    )
                }));
                // A failing peer forces the server and releases the handler, so the test fails rather than waits.
                if result.is_err() {
                    cancellation.cancel();
                    release.cancel();
                }
                result
            })
        };
        let options = Options::default();
        let statistics = base_http_server::Server::new(
            &handler,
            base_http_server::Endpoint::new(listener),
            &options,
        )
        .run(&scheduler, &cancellation)
        .await
        .unwrap();
        let peer = peer
            .join()
            .unwrap()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        (statistics, peer)
    });
    block_on(scheduler.shutdown());
    result
}

fn request(peer: &mut BufReader<TcpStream>, path: &str) {
    peer.get_mut()
        .write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
        .unwrap();
}

fn closed(peer: &mut BufReader<TcpStream>) -> bool {
    match peer.read(&mut [0]) {
        Ok(0) => true,
        Ok(_) => false,
        Err(error) => error.kind() == ErrorKind::ConnectionReset,
    }
}

// Whether the listener is closed, which follows the stop once serving stops
// accepting, found by connecting until a connection is refused, with how many
// probes connected before then. A probe that connects may be accepted, and
// counted as a connection served, before the listener closes.
fn refused(address: SocketAddr) -> Option<u64> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut connected = 0;
    while Instant::now() < deadline {
        match TcpStream::connect(address) {
            Err(error) if error.kind() == ErrorKind::ConnectionRefused => return Some(connected),
            Ok(_) => connected += 1,
            Err(_) => {}
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    None
}

#[test]
fn a_stop_closes_idle_connections_and_finishes_an_exchange_in_progress_with_connection_close() {
    let (statistics, probes) = serve(|address, cancellation, release, started| {
        let mut idle = connect(address);
        request(&mut idle, "/");
        let response = head(&mut idle);
        assert_eq!(response.status, 200);
        assert_eq!(response.get("connection"), None);
        assert_eq!(body(&mut idle, &response).0, b"hello");

        let mut slow = connect(address);
        request(&mut slow, "/slow");
        started.recv().unwrap();
        assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_secs(10))));

        assert!(closed(&mut idle));
        let probes = refused(address).expect("the listener closes");
        release.cancel();
        let response = head(&mut slow);
        assert_eq!(response.status, 200);
        assert_eq!(response.get("connection"), Some("close"));
        assert_eq!(body(&mut slow, &response).0, b"done");
        assert!(closed(&mut slow));
        probes
    });
    // The two connections served, and any probe accepted before the listener
    // closed, which sends no request.
    assert!((2..=2 + probes).contains(&statistics.connections));
    assert_eq!(statistics.requests, 2);
    assert_eq!(statistics.failed_connections, 0);
    assert_eq!(statistics.forced_connections, 0);
}

#[test]
fn a_request_whose_first_bytes_arrived_before_the_stop_is_served() {
    let (statistics, ()) = serve(|address, cancellation, _, _| {
        let mut peer = connect(address);
        // The second request's first bytes arrive with the first request.
        peer.get_mut()
            .write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\nGET / HTTP/1.1\r\nHo")
            .unwrap();
        let response = head(&mut peer);
        assert_eq!(response.get("connection"), None);
        assert_eq!(body(&mut peer, &response).0, b"hello");

        assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
        peer.get_mut().write_all(b"st: x\r\n\r\n").unwrap();
        let response = head(&mut peer);
        assert_eq!(response.status, 200);
        assert_eq!(response.get("connection"), Some("close"));
        assert_eq!(body(&mut peer, &response).0, b"hello");
        assert!(closed(&mut peer));
    });
    assert_eq!(statistics.requests, 2);
    assert_eq!(statistics.forced_connections, 0);
}

#[test]
fn a_handler_that_never_finishes_learns_of_the_stop_and_winds_down() {
    let (statistics, ()) = serve(|address, cancellation, _, started| {
        let mut peer = connect(address);
        request(&mut peer, "/winds-down");
        started.recv().unwrap();
        assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
        let response = head(&mut peer);
        assert_eq!(response.get("connection"), Some("close"));
        assert_eq!(body(&mut peer, &response).0, b"stopped");
        assert!(closed(&mut peer));
    });
    assert_eq!(statistics.requests, 1);
    assert_eq!(statistics.forced_connections, 0);
}

#[test]
fn the_stops_deadline_forces_an_exchange_that_does_not_finish() {
    let (statistics, ()) = serve(|address, cancellation, _, started| {
        let mut peer = connect(address);
        request(&mut peer, "/slow");
        started.recv().unwrap();
        assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_millis(100))));
        assert!(closed(&mut peer));
    });
    assert_eq!(statistics.requests, 0);
    assert_eq!(statistics.failed_connections, 0);
    assert_eq!(statistics.forced_connections, 1);
}

#[test]
fn forcing_a_stop_with_cancel_ends_an_exchange_in_progress_at_once() {
    let (statistics, ()) = serve(|address, cancellation, _, started| {
        let mut peer = connect(address);
        request(&mut peer, "/slow");
        started.recv().unwrap();
        assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
        assert!(cancellation.cancel());
        assert!(closed(&mut peer));
    });
    assert_eq!(statistics.requests, 0);
    assert_eq!(statistics.forced_connections, 1);
}

#[test]
fn a_request_already_sent_when_the_stop_arrives_is_served() {
    let scheduler = scheduler();
    let (started, _) = mpsc::channel();
    let handler = Gated {
        started: Mutex::new(started),
        release: Cancellation::new(),
    };
    block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let (sent, sent_receiver) = mpsc::channel();
        let peer = std::thread::spawn(move || {
            let mut peer = connect(address);
            request(&mut peer, "/");
            sent.send(()).unwrap();
            let response = head(&mut peer);
            assert_eq!(response.get("connection"), Some("close"));
            assert_eq!(body(&mut peer, &response).0, b"hello");
            assert!(closed(&mut peer));
        });
        let never = Cancellation::never();
        let (socket, _) = scheduler.socket_accept(&listener, &never).await.unwrap();
        scheduler.socket_close(listener).await.unwrap();
        sent_receiver.recv().unwrap();
        // Loopback delivers a write before it returns; the pause only guards a loaded host.
        std::thread::sleep(Duration::from_millis(20));
        // The request is in the transport, unread, when the stop is requested.
        let cancellation = Cancellation::new();
        cancellation.cancel_by(None);
        let served = base_http_server::serve_connection(
            &scheduler,
            socket,
            &handler,
            &Options::default(),
            &cancellation,
        )
        .await;
        assert_eq!(served.unwrap(), 1);
        peer.join().unwrap();
    });
    block_on(scheduler.shutdown());
}

#[test]
fn a_deadline_brought_forward_forces_the_stop_at_the_earlier_time() {
    let (statistics, elapsed) = serve(|address, cancellation, _, started| {
        let mut peer = connect(address);
        request(&mut peer, "/slow");
        started.recv().unwrap();
        let start = Instant::now();
        assert!(cancellation.cancel_by(Some(start + Duration::from_secs(60))));
        assert!(cancellation.cancel_by(Some(start + Duration::from_millis(100))));
        assert!(closed(&mut peer));
        start.elapsed()
    });
    assert!(elapsed < Duration::from_secs(30), "{elapsed:?}");
    assert_eq!(statistics.forced_connections, 1);
}

#[test]
fn idle_connections_are_not_counted_as_forced() {
    let (statistics, ()) = serve(|address, cancellation, _, _| {
        let mut idle = connect(address);
        request(&mut idle, "/");
        let response = head(&mut idle);
        assert_eq!(body(&mut idle, &response).0, b"hello");
        assert!(cancellation.cancel());
        assert!(closed(&mut idle));
    });
    assert_eq!(statistics.requests, 1);
    assert_eq!(statistics.forced_connections, 0);
}
