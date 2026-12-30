// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! HTTP/2 connections end to end, with a blocking peer built on the
//! sans-I/O client from `base-http2`.

use base_buffer::StreamBuffer;
use base_http::{
    Authority, HandlerContext, InterimHandler, InterimRelay, InterimResponses, InterimSender,
    Method, Path, Request, RequestMetadata, Response, ResponseMetadata, Scheme, Status,
    body::{BodyError, BufferList, Read as BodyRead, ReadableBody},
};
use base_http_protocol::{HttpProtocol, HttpProtocols, NegotiationError, Plaintext, ProtocolError};
use base_http_server::{Error, Handler, Options, ServerContext};
use base_http2::{Connection, ErrorCode, Event, Role, frame::StreamId};
use base_scheduler::{Cancellation, SocketAccept, SocketClose};
use futures_lite::future::block_on;
use std::{
    collections::HashMap,
    io::{self, Read, Write},
    net::{Shutdown, TcpStream},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::support::{listener, scheduler};

mod switched;

/// Paths: `/` greets, `/echo` echoes the body once read, `/hints` sends two
/// 103s first, `/fail` fails, `/wait` waits until it is dropped and `/slow` for
/// `release`. `/stream` streams a body longer than any window, and `/broken`
/// sends some of its body and then fails; both report when dropped. `/keep`
/// keeps its exchange's interim sender, which `/stale` then sends with.
/// `/replace` replaces its whole context, `/swap` swaps it with one of its own
/// and `/finish` finishes its interim responses; `/peer` sends a 103 and
/// answers with the peer's address. `/invalid` answers with a head HTTP/2
/// cannot carry.
#[derive(Clone)]
struct Demo {
    cancelled: Arc<Mutex<Vec<String>>>,
    // Set once `/linger`'s body is first read.
    lingering: Cancellation,
    release: Cancellation,
    kept: Arc<Mutex<Option<InterimSender>>>,
}

impl Demo {
    fn new() -> Self {
        Self {
            cancelled: Arc::default(),
            lingering: Cancellation::new(),
            release: Cancellation::new(),
            kept: Arc::default(),
        }
    }
}

impl<'h> Handler<'h, ServerContext> for Demo {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = Generated;

    async fn call<B: ReadableBody + 'h>(
        &self,
        mut request: Request<B>,
        context: &mut ServerContext,
        cancellation: &Cancellation,
    ) -> Result<Response<Generated>, io::Error> {
        // A CONNECT request has no path: it answers with the scheme it sees.
        if request.method == Method::CONNECT {
            let scheme = request
                .scheme
                .as_deref()
                .unwrap_or_default()
                .as_bytes()
                .to_vec();
            return Ok(Response::new(Status::OK, Generated::from(scheme)));
        }
        let path = request.path.as_ref().unwrap().as_str().to_owned();
        let generated = |size, fail| Generated {
            data: Vec::new(),
            remaining: size,
            fail,
            linger: None,
            _guard: Some(Dropped(self.cancelled.clone(), path.clone())),
        };
        let body = match path.as_str() {
            "/invalid" => {
                let mut response = Response::new(Status::OK, Generated::from(b"no".to_vec()));
                response.fields.add("connection", "close").unwrap();
                return Ok(response);
            }
            "/stream" => return Ok(Response::new(Status::OK, generated(64 << 20, false))),
            "/broken" => return Ok(Response::new(Status::OK, generated(100, true))),
            "/echo" => {
                let mut buffer = BufferList::new();
                while !request
                    .body
                    .read(&mut buffer, usize::MAX, cancellation)
                    .await
                    .map_err(io::Error::other)?
                    .is_end()
                {}
                buffer.segments().flatten().copied().collect()
            }
            "/hints" => {
                for _ in 0..2 {
                    let hints = ResponseMetadata::new(Status::EARLY_HINTS);
                    context
                        .interim()
                        .send_interim_response(hints, cancellation)
                        .await
                        .map_err(io::Error::other)?;
                }
                b"hinted".to_vec()
            }
            "/keep" => {
                let other = InterimResponses::new(InterimRelay::new().sender());
                let kept = std::mem::replace(context.interim(), other).into_inner();
                *self.kept.lock().unwrap() = Some(kept);
                b"kept".to_vec()
            }
            "/stale" => {
                let mut kept = self.kept.lock().unwrap().take().unwrap();
                let hints = ResponseMetadata::new(Status::EARLY_HINTS);
                let refused = kept.on_interim_response(hints, cancellation).await;
                refused.unwrap_err().to_string().into_bytes()
            }
            "/replace" => {
                let other = InterimRelay::new();
                *context = ServerContext::new(Arc::default(), other.sender());
                b"replaced".to_vec()
            }
            "/swap" => {
                let other = InterimRelay::new();
                let mut own = ServerContext::new(Arc::default(), other.sender());
                std::mem::swap(context, &mut own);
                b"swapped".to_vec()
            }
            "/finish" => {
                context.interim().finish();
                b"finished".to_vec()
            }
            "/peer" => {
                let hints = ResponseMetadata::new(Status::EARLY_HINTS);
                context
                    .interim()
                    .send_interim_response(hints, cancellation)
                    .await
                    .map_err(io::Error::other)?;
                let address = context.peer().address().map(|address| address.to_string());
                address.unwrap_or_default().into_bytes()
            }
            "/fail" => return Err(io::Error::other("failed")),
            "/wait" => {
                // A reset drops the handler, which this guard reports.
                let _guard = Dropped(self.cancelled.clone(), path);
                std::future::pending::<()>().await;
                unreachable!()
            }
            "/slow" => {
                self.release.cancelled().await;
                b"done".to_vec()
            }
            "/linger" => {
                // The response's body outlives the connection.
                let mut body = Generated::from(b"late".to_vec());
                body.linger = Some(Linger {
                    started: self.lingering.clone(),
                    cancelled: self.cancelled.clone(),
                    release: self.release.clone(),
                });
                return Ok(Response::new(Status::OK, body));
            }
            _ => b"hello".to_vec(),
        };
        Ok(Response::new(Status::OK, Generated::from(body)))
    }
}

// A body of `data`, then `remaining` more bytes made as they are read, then
// its end, or a failure when `fail`. One that lingers first outlives its
// connection.
struct Generated {
    data: Vec<u8>,
    remaining: usize,
    fail: bool,
    linger: Option<Linger>,
    _guard: Option<Dropped>,
}

// A read that notes that it started, then that the connection ended, then
// waits for release, ignoring its cancellation meanwhile.
struct Linger {
    started: Cancellation,
    cancelled: Arc<Mutex<Vec<String>>>,
    release: Cancellation,
}

impl From<Vec<u8>> for Generated {
    fn from(data: Vec<u8>) -> Self {
        Self {
            data,
            remaining: 0,
            fail: false,
            linger: None,
            _guard: None,
        }
    }
}

impl ReadableBody for Generated {
    type Error = BodyError;

    fn length(&self) -> Option<u64> {
        (!self.fail && self.linger.is_none()).then_some((self.data.len() + self.remaining) as u64)
    }

    fn may_have_trailers(&self) -> bool {
        false
    }

    fn close(&mut self, _: Option<BodyError>) {}

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<BodyRead, BodyError> {
        if let Some(linger) = self.linger.take() {
            linger.started.cancel();
            cancellation.cancelled().await;
            linger.cancelled.lock().unwrap().push("/linger".into());
            linger.release.cancelled().await;
        }
        Ok(self.try_read(buffer, limit)?.unwrap())
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<BodyRead>, BodyError> {
        if self.linger.is_some() {
            return Ok(None);
        }
        let mut size = self.data.len().min(limit);
        buffer.extend(&self.data[..size]);
        self.data.drain(..size);
        let made = self.remaining.min(limit - size).min(16 << 10);
        buffer.extend(&vec![b'x'; made]);
        self.remaining -= made;
        size += made;
        if !self.data.is_empty() || self.remaining != 0 {
            return Ok(Some(BodyRead::more(size)));
        }
        if self.fail {
            if size != 0 {
                return Ok(Some(BodyRead::more(size)));
            }
            return Err(BodyError::new(io::Error::other("broken")));
        }
        Ok(Some(BodyRead::last(size, None)))
    }
}

// Reports its path once dropped.
struct Dropped(Arc<Mutex<Vec<String>>>, String);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.lock().unwrap().push(std::mem::take(&mut self.1));
    }
}

fn http2(plaintext: Plaintext) -> Options {
    Options {
        protocols: HttpProtocols {
            enabled: vec![HttpProtocol::Http2, HttpProtocol::Http1],
            plaintext,
            require_alpn: false,
        },
        ..Options::default()
    }
}

// Serve one connection with `handler`, while `peer` runs on its own thread
// with the server's cancellation.
fn serve<H, T: Send + 'static>(
    handler: H,
    options: Options,
    peer: impl FnOnce(TcpStream, Cancellation) -> T + Send + 'static,
) -> (Result<u64, Error>, T)
where
    H: for<'h> Handler<'h, ServerContext>,
{
    let scheduler = scheduler();
    let result = block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let cancellation = Cancellation::new();
        let peer_cancellation = cancellation.clone();
        let peer = std::thread::spawn(move || {
            let socket = TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            socket.set_nodelay(true).unwrap();
            peer(socket, peer_cancellation)
        });
        let (socket, _) = scheduler
            .socket_accept(&listener, &cancellation)
            .await
            .unwrap();
        scheduler.socket_close(listener).await.unwrap();
        let served = base_http_server::serve_connection(
            &scheduler,
            socket,
            &handler,
            &options,
            &cancellation,
        )
        .await;
        (served, peer.join().unwrap())
    });
    block_on(scheduler.shutdown());
    result
}

// A blocking HTTP/2 client.
struct Peer {
    socket: TcpStream,
    connection: Connection,
    input: StreamBuffer,
    events: Vec<Event>,
    received: HashMap<StreamId, Vec<u8>>,
}

impl Peer {
    fn new(socket: TcpStream) -> Self {
        let mut peer = Self::unsent(socket);
        peer.flush();
        peer
    }

    // A peer whose preface, SETTINGS and window, its first output, is sent
    // one byte at a time.
    fn byte_by_byte(socket: TcpStream) -> Self {
        let mut peer = Self::unsent(socket);
        let output = peer.connection.output();
        let bytes: Vec<u8> = output.segments().flatten().copied().collect();
        output.clear();
        for byte in bytes {
            peer.socket.write_all(&[byte]).unwrap();
            std::thread::sleep(Duration::from_micros(200));
        }
        peer
    }

    // A peer with `options` rather than the defaults.
    fn with_options(socket: TcpStream, options: base_http2::Options) -> Self {
        let mut peer = Self::unsent_with_options(socket, options);
        peer.flush();
        peer
    }

    fn unsent(socket: TcpStream) -> Self {
        Self::unsent_with_options(socket, base_http2::Options::default())
    }

    fn unsent_with_options(socket: TcpStream, options: base_http2::Options) -> Self {
        Self {
            socket,
            connection: Connection::new(Role::Client, options, Instant::now()),
            input: StreamBuffer::new(),
            events: Vec::new(),
            received: HashMap::new(),
        }
    }

    fn flush(&mut self) {
        let output = self.connection.output();
        let bytes: Vec<u8> = output.segments().flatten().copied().collect();
        output.clear();
        // The peer may have closed already.
        let _ = self.socket.write_all(&bytes);
    }

    // Read once, reporting whether the server's output continues.
    fn read(&mut self) -> bool {
        let mut buffer = [0; 16 << 10];
        let size = match self.socket.read(&mut buffer) {
            Ok(size) => size,
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => 0,
            Err(error) => panic!("{error}"),
        };
        if size == 0 {
            return false;
        }
        self.input.extend(&buffer[..size]);
        self.connection
            .receive(&mut self.input, Instant::now())
            .unwrap();
        while let Some(event) = self.connection.poll_event() {
            if let Event::Data { stream, data, .. } = &event {
                self.received.entry(*stream).or_default().extend(&data[..]);
                self.connection.release(*stream, data.len());
            }
            self.events.push(event);
        }
        self.flush();
        true
    }

    fn until(&mut self, done: impl Fn(&Self) -> bool) {
        while !done(self) {
            assert!(self.read(), "the server closed first");
        }
    }

    // Read until the server closes.
    fn closed(&mut self) {
        while self.read() {}
    }

    fn open(&mut self, path: &str, body: Option<&[u8]>) -> StreamId {
        let mut head = RequestMetadata::new(if body.is_some() {
            Method::POST
        } else {
            Method::GET
        });
        head.scheme = Some(Scheme::HTTP);
        head.authority = Some(Authority::from("localhost"));
        head.path = Some(Path::from(path));
        let length = body.map(|body| body.len() as u64);
        let id = self.connection.open(&head, length, body.is_none()).unwrap();
        if let Some(body) = body {
            self.connection
                .send_data_exact(id, body.len(), true, |list, size| {
                    assert_eq!(size, body.len());
                    list.extend(body);
                    true
                })
                .unwrap();
        }
        self.flush();
        id
    }

    fn ended(&self, id: StreamId) -> bool {
        self.events.iter().any(|event| match event {
            Event::Data {
                stream,
                end_stream: true,
                ..
            }
            | Event::Response {
                stream,
                end_stream: true,
                ..
            }
            | Event::Reset { stream, .. } => *stream == id,
            _ => false,
        })
    }

    fn response(&mut self, id: StreamId) -> (Status, Vec<u8>) {
        self.until(|peer| peer.ended(id));
        let status = self
            .events
            .iter()
            .find_map(|event| match event {
                Event::Response { stream, head, .. } if *stream == id => Some(head.status),
                _ => None,
            })
            .expect("a response");
        (status, self.received.remove(&id).unwrap_or_default())
    }

    fn get(&mut self, path: &str) -> (Status, Vec<u8>) {
        let id = self.open(path, None);
        self.response(id)
    }

    fn goaways(&self) -> Vec<StreamId> {
        self.events
            .iter()
            .filter_map(|event| match event {
                Event::GoAway { last_stream, .. } => Some(*last_stream),
                _ => None,
            })
            .collect()
    }
}

#[test]
fn prior_knowledge_serves_concurrent_streams() {
    let (served, ()) = serve(Demo::new(), http2(Plaintext::Http2), |socket, _| {
        let mut peer = Peer::new(socket);
        let greeting = peer.open("/", None);
        let echo = peer.open("/echo", Some(b"echo me"));
        let hints = peer.open("/hints", None);
        let failure = peer.open("/fail", None);
        assert_eq!(peer.response(greeting), (Status::OK, b"hello".to_vec()));
        assert_eq!(peer.response(echo), (Status::OK, b"echo me".to_vec()));
        assert_eq!(peer.response(hints), (Status::OK, b"hinted".to_vec()));
        // Both interim responses, each written once the handler hands it over.
        let interim_count = peer
            .events
            .iter()
            .filter(|event| matches!(
                event,
                Event::Interim { stream, head } if *stream == hints && head.status == Status::EARLY_HINTS
            ))
            .count();
        assert_eq!(interim_count, 2);
        // A failed handler answers its own stream; the others go on.
        assert_eq!(
            peer.response(failure),
            (Status::INTERNAL_SERVER_ERROR, Vec::new())
        );
        assert_eq!(peer.get("/").0, Status::OK);
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    // The failed exchange is not counted as answered.
    assert_eq!(served.unwrap(), 4);
}

#[test]
fn interim_senders_kept_from_earlier_exchanges_send_nothing() {
    let (served, ()) = serve(Demo::new(), http2(Plaintext::Http2), |socket, _| {
        let mut peer = Peer::new(socket);
        let hinted = |peer: &Peer, id| {
            peer.events.iter().any(|event| matches!(
                event,
                Event::Interim { stream, head } if *stream == id && head.status == Status::EARLY_HINTS
            ))
        };
        // One at a time, each exchange runs in the same worker, so they share
        // its relay, and the kept sender's is the one `/stale` holds.
        let kept = peer.open("/keep", None);
        assert_eq!(peer.response(kept), (Status::OK, b"kept".to_vec()));
        let hints = peer.open("/hints", None);
        assert_eq!(peer.response(hints), (Status::OK, b"hinted".to_vec()));
        assert!(hinted(&peer, hints));
        let stale = peer.open("/stale", None);
        assert_eq!(
            peer.response(stale),
            (Status::OK, b"the exchange has finished".to_vec())
        );
        assert!(!hinted(&peer, stale));
        let again = peer.open("/hints", None);
        assert_eq!(peer.response(again), (Status::OK, b"hinted".to_vec()));
        assert!(hinted(&peer, again));
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    assert_eq!(served.unwrap(), 4);
}

#[test]
fn a_later_stream_sees_its_own_context_whatever_an_earlier_one_did_to_it() {
    let (served, ()) = serve(Demo::new(), http2(Plaintext::Http2), |socket, _| {
        let address = socket.local_addr().unwrap().to_string().into_bytes();
        let mut peer = Peer::new(socket);
        // One at a time, each exchange runs in the same worker, so it reuses
        // the context that the exchange before it changed. This relies on
        // `Exchanges::accept` handing sequential streams to the same idle
        // worker, last in, first out; if worker selection changed, this would
        // stop testing reuse.
        for (path, body) in [
            ("/replace", &b"replaced"[..]),
            ("/swap", b"swapped"),
            ("/finish", b"finished"),
        ] {
            let changed = peer.open(path, None);
            assert_eq!(peer.response(changed), (Status::OK, body.to_vec()));
            let next = peer.open("/peer", None);
            assert_eq!(peer.response(next), (Status::OK, address.clone()));
            let hinted = peer.events.iter().any(|event| matches!(
                event,
                Event::Interim { stream, head } if *stream == next && head.status == Status::EARLY_HINTS
            ));
            assert!(hinted, "no 103 after {path}");
        }
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    assert_eq!(served.unwrap(), 6);
}

#[test]
fn detection_selects_http2_and_gives_it_the_preface() {
    let (served, ()) = serve(Demo::new(), http2(Plaintext::Detect), |socket, _| {
        let mut peer = Peer::byte_by_byte(socket);
        let id = peer.open("/", None);
        assert_eq!(peer.response(id), (Status::OK, b"hello".to_vec()));
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    assert_eq!(served.unwrap(), 1);
}

#[test]
fn detection_gives_http1_every_byte_it_read() {
    for request in [
        &b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"[..],
        // A method beginning as the preface does.
        b"PUT /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nConnection: close\r\n\r\nhi",
        b"PRI /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nConnection: close\r\n\r\nhi",
    ] {
        let (served, response) = serve(
            Demo::new(),
            http2(Plaintext::Detect),
            move |mut socket, _| {
                for byte in request {
                    socket.write_all(&[*byte]).unwrap();
                }
                let mut response = Vec::new();
                socket.read_to_end(&mut response).unwrap();
                String::from_utf8(response).unwrap()
            },
        );
        assert_eq!(served.unwrap(), 1);
        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
        assert!(
            response.ends_with("hello") || response.ends_with("hi"),
            "{response:?}"
        );
    }
}

#[test]
fn detection_ending_early_gives_http1_the_bytes() {
    let (served, response) = serve(Demo::new(), http2(Plaintext::Detect), |mut socket, _| {
        socket.write_all(b"PRI * HTTP/2").unwrap();
        socket.shutdown(Shutdown::Write).unwrap();
        let mut response = Vec::new();
        socket.read_to_end(&mut response).unwrap();
        String::from_utf8(response).unwrap()
    });
    // HTTP/1 finds an incomplete request line.
    assert!(matches!(
        served,
        Err(Error::Protocol(ProtocolError::Http1(_)))
    ));
    assert!(response.starts_with("HTTP/1.1 400"), "{response}");
}

// A preface that differs only in its last bytes is not HTTP/2's, so the
// detecting server hands it to HTTP/1, which refuses its request line. Over
// prior knowledge the same bytes fail the connection with GOAWAY instead, as
// base-http2's own tests and h2spec's 3.5/2 check.
#[test]
fn detection_gives_http1_a_preface_differing_at_its_end() {
    let (served, response) = serve(Demo::new(), http2(Plaintext::Detect), |mut socket, _| {
        socket
            .write_all(b"PRI * HTTP/2.0\r\n\r\nXX\r\n\r\n")
            .unwrap();
        let mut response = Vec::new();
        socket.read_to_end(&mut response).unwrap();
        String::from_utf8(response).unwrap()
    });
    assert!(matches!(
        served,
        Err(Error::Protocol(ProtocolError::Http1(_)))
    ));
    assert!(response.starts_with("HTTP/1.1 400"), "{response}");
}

#[test]
fn detection_waits_at_most_the_preface_timeout() {
    let mut options = http2(Plaintext::Detect);
    options.http2.preface_timeout = Duration::from_millis(50);
    let (served, ()) = serve(Demo::new(), options, |mut socket, _| {
        let mut response = Vec::new();
        socket.read_to_end(&mut response).unwrap();
        assert!(response.is_empty());
    });
    match served {
        Err(Error::Io(error)) => assert_eq!(error.kind(), io::ErrorKind::TimedOut),
        other => panic!("{other:?}"),
    }
}

// Detection that cannot arm its timer, as when the scheduler's timers are
// all held, ends the connection with the clock's error: the peer was not
// late.
#[test]
fn detection_without_a_timer_reports_the_clock() {
    let scheduler = timer_limited();
    let never = Cancellation::never();
    let options = http2(Plaintext::Detect);
    let (served, response) = block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let peer = std::thread::spawn(move || {
            let mut socket = TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut response = Vec::new();
            // The connection may end with a reset.
            let _ = socket.read_to_end(&mut response);
            response
        });
        let (socket, _) = scheduler.socket_accept(&listener, &never).await.unwrap();
        scheduler.socket_close(listener).await.unwrap();
        let held = hold_every_timer(&scheduler, &never);
        let served =
            base_http_server::serve_connection(&scheduler, socket, &Demo::new(), &options, &never)
                .await;
        drop(held);
        (served, peer.join().unwrap())
    });
    block_on(scheduler.shutdown());
    match served {
        Err(Error::Io(error)) => assert_eq!(error.kind(), io::ErrorKind::WouldBlock),
        other => panic!("{other:?}"),
    }
    assert!(response.is_empty());
}

#[test]
fn an_engine_that_is_not_enabled_is_refused() {
    let mut options = http2(Plaintext::Http2);
    options.protocols.enabled = vec![HttpProtocol::Http1];
    let (served, ()) = serve(Demo::new(), options, |_, _| {});
    assert!(matches!(
        served,
        Err(Error::Negotiation(NegotiationError::Disabled(
            HttpProtocol::Http2
        )))
    ));
}

#[test]
fn a_peer_reset_cancels_only_its_handler() {
    let demo = Demo::new();
    let cancelled = demo.cancelled.clone();
    let (served, ()) = serve(demo, http2(Plaintext::Http2), |socket, _| {
        let mut peer = Peer::new(socket);
        let waiting = peer.open("/wait", None);
        // Its request is read before the next.
        assert_eq!(peer.get("/").0, Status::OK);
        peer.connection.cancel(waiting, ErrorCode::CANCEL);
        peer.flush();
        assert_eq!(peer.get("/").0, Status::OK);
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    assert_eq!(served.unwrap(), 2);
    assert_eq!(*cancelled.lock().unwrap(), ["/wait"]);
}

#[test]
fn a_graceful_stop_drains_streams_with_two_goaways() {
    let demo = Demo::new();
    let release = demo.release.clone();
    let (served, ()) = serve(demo, http2(Plaintext::Http2), move |socket, stop| {
        let mut peer = Peer::new(socket);
        let slow = peer.open("/slow", None);
        assert_eq!(peer.get("/").0, Status::OK);
        stop.cancel_by(None);
        // The first names the largest stream; the PING between them is
        // answered by the peer, and the second names the last processed.
        peer.until(|peer| peer.goaways().len() == 2);
        assert_eq!(
            peer.goaways(),
            [StreamId::new((1 << 31) - 1), StreamId::new(3)]
        );
        release.cancel();
        assert_eq!(peer.response(slow), (Status::OK, b"done".to_vec()));
        // Then the server closes.
        peer.closed();
    });
    assert_eq!(served.unwrap(), 2);
}

#[test]
fn a_graceful_stop_ends_at_the_drain_timeout_when_the_peer_is_silent() {
    let mut options = http2(Plaintext::Http2);
    options.http2.drain_timeout = Duration::from_millis(50);
    let started = Instant::now();
    let (served, ()) = serve(Demo::new(), options, move |socket, stop| {
        let mut peer = Peer::new(socket);
        assert_eq!(peer.get("/").0, Status::OK);
        stop.cancel_by(None);
        // Neither PING acknowledged nor input closed: only read, unanswered.
        let mut socket = peer.socket;
        let mut rest = Vec::new();
        socket.read_to_end(&mut rest).unwrap();
    });
    assert_eq!(served.unwrap(), 1);
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[test]
fn a_served_endpoint_drains_a_silent_peer_at_the_drain_timeout() {
    let scheduler = base_scheduler_native::NativeScheduler::with_options(
        base_scheduler_native::NativeOptions {
            worker_count: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let mut options = http2(Plaintext::Http2);
    options.http2.drain_timeout = Duration::from_millis(200);
    let started = Instant::now();
    let statistics = block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let stop = Cancellation::new();
        let peer_stop = stop.clone();
        let peer = std::thread::spawn(move || {
            let socket = TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut peer = Peer::new(socket);
            assert_eq!(peer.get("/").0, Status::OK);
            peer_stop.cancel_by(None);
            let mut socket = peer.socket;
            let mut rest = Vec::new();
            socket.read_to_end(&mut rest).unwrap();
        });
        let handler = Demo::new();
        let statistics = base_http_server::Server::new(
            &handler,
            base_http_server::Endpoint::new(listener),
            &options,
        )
        .run(&scheduler, &stop)
        .await
        .unwrap();
        peer.join().unwrap();
        statistics
    });
    block_on(scheduler.shutdown());
    assert_eq!(statistics.requests, 1);
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[test]
fn a_forced_stop_resets_streams_and_closes() {
    let (served, ()) = serve(Demo::new(), http2(Plaintext::Http2), |socket, stop| {
        let mut peer = Peer::new(socket);
        let slow = peer.open("/slow", None);
        assert_eq!(peer.get("/").0, Status::OK);
        stop.cancel();
        while peer.read() {}
        let _ = slow;
    });
    assert!(matches!(served, Err(Error::Cancelled)));
}

#[test]
fn a_protocol_error_closes_the_connection_with_goaway() {
    let (served, ()) = serve(Demo::new(), http2(Plaintext::Http2), |socket, _| {
        let mut peer = Peer::new(socket);
        peer.until(|peer| {
            peer.events
                .iter()
                .any(|event| matches!(event, Event::Settings))
        });
        // DATA on an idle stream.
        peer.socket
            .write_all(&[0, 0, 1, 0, 0, 0, 0, 0, 9, b'x'])
            .unwrap();
        let mut rest = Vec::new();
        let _ = peer.socket.read_to_end(&mut rest);
        // A GOAWAY frame, perhaps after the SETTINGS acknowledgment.
        let mut types = Vec::new();
        let mut frames = &rest[..];
        while frames.len() >= 9 {
            let size =
                usize::from(frames[0]) << 16 | usize::from(frames[1]) << 8 | usize::from(frames[2]);
            types.push(frames[3]);
            frames = &frames[(9 + size).min(frames.len())..];
        }
        assert_eq!(types.last(), Some(&7), "{rest:?}");
    });
    assert!(matches!(
        served,
        Err(Error::Protocol(ProtocolError::Http2(
            base_http2::Error::Protocol(_)
        )))
    ));
}

#[test]
fn a_reset_while_a_body_is_sent_drops_only_its_body() {
    let demo = Demo::new();
    let dropped = demo.cancelled.clone();
    let (served, ()) = serve(demo, http2(Plaintext::Http2), |socket, _| {
        let mut peer = Peer::new(socket);
        let streaming = peer.open("/stream", None);
        // Some of the body arrives, then the peer resets the stream.
        peer.until(|peer| {
            peer.received
                .get(&streaming)
                .is_some_and(|data| !data.is_empty())
        });
        peer.connection.cancel(streaming, ErrorCode::CANCEL);
        peer.flush();
        assert_eq!(peer.get("/"), (Status::OK, b"hello".to_vec()));
        // No more of it is sent once the reset is read: what follows the
        // next response is bounded by what was in flight, within the peer's
        // stream window.
        let window = base_http2::Options::default().stream_window_size as usize;
        let before = peer.received.get(&streaming).map_or(0, Vec::len);
        assert_eq!(peer.get("/"), (Status::OK, b"hello".to_vec()));
        let after = peer.received.get(&streaming).map_or(0, Vec::len);
        assert!(after - before <= window, "{before} then {after}");
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    assert_eq!(served.unwrap(), 2);
    assert_eq!(*dropped.lock().unwrap(), ["/stream"]);
}

#[test]
fn a_body_that_fails_resets_its_stream_with_an_internal_error() {
    let (served, ()) = serve(Demo::new(), http2(Plaintext::Http2), |socket, _| {
        let mut peer = Peer::new(socket);
        let broken = peer.open("/broken", None);
        peer.until(|peer| peer.ended(broken));
        // Its data arrived, but the stream never ended: it was reset.
        assert_eq!(peer.received[&broken].len(), 100);
        assert!(peer.events.iter().any(|event| matches!(
            event,
            Event::Reset { stream, code, .. } if *stream == broken && *code == ErrorCode::INTERNAL_ERROR
        )));
        assert!(!peer.events.iter().any(|event| matches!(
            event,
            Event::Data { stream, end_stream: true, .. } if *stream == broken
        )));
        // The connection goes on.
        assert_eq!(peer.get("/").0, Status::OK);
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    assert_eq!(served.unwrap(), 1);
}

#[test]
fn closing_the_connection_with_streams_open_drops_their_handlers() {
    let demo = Demo::new();
    let dropped = demo.cancelled.clone();
    let (served, ()) = serve(demo, http2(Plaintext::Http2), |socket, _| {
        let mut peer = Peer::new(socket);
        let waiting = peer.open("/wait", None);
        let streaming = peer.open("/stream", None);
        peer.until(|peer| {
            peer.received
                .get(&streaming)
                .is_some_and(|data| !data.is_empty())
        });
        let _ = waiting;
        // Closed at once, with no GOAWAY, and unread data in flight.
        drop(peer);
    });
    // Ending with unread data, the transport may report a reset or a
    // broken pipe; the connection ends either way.
    match served {
        Ok(requests) => assert_eq!(requests, 0),
        Err(Error::Protocol(ProtocolError::Http2(base_http2::Error::Io(_))))
        | Err(Error::Io(_)) => {}
        Err(error) => panic!("{error:?}"),
    }
    let mut dropped = dropped.lock().unwrap().clone();
    dropped.sort();
    assert_eq!(dropped, ["/stream", "/wait"]);
}

#[test]
fn the_end_of_input_ends_the_connection_and_its_streams() {
    let demo = Demo::new();
    let dropped = demo.cancelled.clone();
    let (served, ()) = serve(demo, http2(Plaintext::Http2), |socket, _| {
        let mut peer = Peer::new(socket);
        let waiting = peer.open("/wait", None);
        assert_eq!(peer.get("/").0, Status::OK);
        // HTTP/2 has no half-closed connection: the end of input without
        // GOAWAY ends it, and the server closes too.
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
        // Never answered; perhaps reset, as the connection closed.
        assert!(!peer.events.iter().any(|event| matches!(
            event,
            Event::Response { stream, .. } if *stream == waiting
        )));
    });
    assert_eq!(served.unwrap(), 1);
    assert_eq!(*dropped.lock().unwrap(), ["/wait"]);
}

#[test]
fn a_connect_request_takes_the_connection_scheme() {
    let (served, ()) = serve(Demo::new(), http2(Plaintext::Http2), |socket, _| {
        let mut peer = Peer::new(socket);
        // RFC 9113 §8.5: CONNECT carries only `:method` and `:authority`.
        let mut head = RequestMetadata::new(Method::CONNECT);
        head.authority = Some(Authority::from("example:443"));
        let id = peer.connection.open(&head, None, false).unwrap();
        peer.flush();
        peer.until(|peer| peer.received.get(&id).is_some_and(|data| data.len() == 4));
        assert_eq!(peer.received[&id], b"http");
        peer.socket.shutdown(Shutdown::Write).unwrap();
        peer.closed();
    });
    // Its body ended the response, which is answered whole.
    assert_eq!(served.unwrap(), 1);
}

#[test]
fn a_connection_ends_only_once_its_lingering_exchanges_return() {
    let demo = Demo::new();
    let (cancelled, release) = (demo.cancelled.clone(), demo.release.clone());
    let lingering = demo.lingering.clone();
    let (served, ()) = serve(demo, http2(Plaintext::Http2), move |socket, _| {
        let mut peer = Peer::new(socket);
        peer.open("/linger", None);
        // A request whose connection ends before its handler runs is
        // abandoned unprocessed, so end the connection once its response's
        // body is being read.
        while !lingering.is_cancelled() {
            std::thread::sleep(Duration::from_millis(1));
        }
        peer.socket.shutdown(Shutdown::Write).unwrap();
        // The connection has ended, and its writer with it, while the
        // exchange still runs.
        while !cancelled
            .lock()
            .unwrap()
            .iter()
            .any(|path| path == "/linger")
        {
            std::thread::sleep(Duration::from_millis(1));
        }
        std::thread::sleep(Duration::from_millis(20));
        release.cancel();
        peer.closed();
    });
    // Its response could not be sent.
    assert_eq!(served.unwrap(), 0);
}

// Answers with the CPU time, in nanoseconds, of the thread that runs it.
#[cfg(unix)]
struct ThreadTime;

#[cfg(unix)]
impl<'h> Handler<'h, ServerContext> for ThreadTime {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = base_http::body::BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        _: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<base_http::body::BufferedBody>, io::Error> {
        let mut time = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        assert_eq!(
            unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) },
            0
        );
        let nanoseconds = time.tv_sec as u128 * 1_000_000_000 + time.tv_nsec as u128;
        Ok(Response::new(
            Status::OK,
            nanoseconds.to_string().into_bytes().into(),
        ))
    }
}

// A scheduler of one worker, whose timers `hold_every_timer` can fill.
fn timer_limited() -> base_scheduler_native::NativeScheduler {
    base_scheduler_native::NativeScheduler::with_options(base_scheduler_native::NativeOptions {
        worker_count: 1,
        timer_capacity: 1,
        ..Default::default()
    })
    .unwrap()
}

// Timers holding every place in `clock`'s queue, so that the next one
// fails with `WouldBlock`, as a full queue makes it, while they are kept.
fn hold_every_timer<'c>(
    clock: &'c base_scheduler_native::NativeScheduler,
    never: &'c Cancellation,
) -> Vec<std::pin::Pin<Box<dyn Future<Output = base_scheduler::OperationResult<()>> + 'c>>> {
    use base_scheduler::{Clock, OperationError};
    use std::task::{Context, Poll, Waker};
    let deadline = clock.now() + Duration::from_secs(3600);
    let mut held = Vec::new();
    loop {
        let mut timer: std::pin::Pin<Box<dyn Future<Output = _>>> =
            Box::pin(clock.sleep_until(deadline, never));
        match timer.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Pending => held.push(timer),
            Poll::Ready(Err(OperationError::Io(error))) => {
                assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
                return held;
            }
            Poll::Ready(other) => panic!("{other:?}"),
        }
        assert!(held.len() < 1 << 16, "the queue has no limit");
    }
}

// With the scheduler's timers all held, as by connections waiting for their
// prefaces, a connection that cannot arm one for its preface's deadline is
// failed with INTERNAL_ERROR, while the server goes on serving and
// accepting. A refused connection that spun within one poll, as one taking
// its refused timer as expiry did, would stall the server and never close,
// so the refused peer's wait for its close would time out; one that spun
// yielding would fail the bound on the CPU time of the thread running the
// connections, the test's, which `run` interleaves them on. The connections' timers, and
// the test's, are registered from threads that are not workers, so all go
// to the one worker's queue.
#[cfg(unix)]
#[test]
fn a_connection_without_a_timer_fails_without_stopping_the_server() {
    let scheduler = timer_limited();
    let options = http2(Plaintext::Http2);
    let never = Cancellation::never();
    let statistics = std::thread::scope(|scope| {
        let (listener, address) = block_on(listener(&scheduler));
        let stop = Cancellation::new();
        let peer_stop = stop.clone();
        let (scheduler, never) = (&scheduler, &never);
        let peer = scope.spawn(move || {
            // A peer that fails stops the server at once.
            struct Forced(Cancellation);
            impl Drop for Forced {
                fn drop(&mut self) {
                    if std::thread::panicking() {
                        self.0.cancel();
                    }
                }
            }
            let _forced = Forced(peer_stop.clone());
            let connect = || {
                let socket = TcpStream::connect(address).unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                socket
            };
            let thread_time = |peer: &mut Peer| {
                let id = peer.open("/", None);
                let (status, body) = peer.response(id);
                assert_eq!(status, Status::OK);
                String::from_utf8(body).unwrap().parse::<u128>().unwrap()
            };
            // An established connection holds no timer once the server has
            // its SETTINGS acknowledged, which a PING after it shows.
            let mut established = Peer::new(connect());
            let before = thread_time(&mut established);
            established.connection.ping(*b"settled!");
            established.flush();
            established.until(|peer| {
                peer.events
                    .iter()
                    .any(|event| matches!(event, Event::Pong { data } if data == b"settled!"))
            });
            let held = hold_every_timer(scheduler, never);
            let mut refused = Peer::new(connect());
            refused.closed();
            assert!(refused.events.iter().any(|event| matches!(
                event,
                Event::GoAway {
                    code: ErrorCode::INTERNAL_ERROR,
                    ..
                }
            )));
            std::thread::sleep(Duration::from_millis(300));
            let after = thread_time(&mut established);
            let spent = Duration::from_nanos((after - before) as u64);
            assert!(spent < Duration::from_millis(100), "{spent:?}");
            // Once timers are free again, so are new connections.
            drop(held);
            let mut next = Peer::new(connect());
            thread_time(&mut next);
            peer_stop.cancel_by(None);
        });
        let statistics = block_on(
            base_http_server::Server::new(
                &ThreadTime,
                base_http_server::Endpoint::new(listener),
                &options,
            )
            .run(scheduler, &stop),
        )
        .unwrap();
        peer.join().unwrap();
        statistics
    });
    block_on(scheduler.shutdown());
    assert_eq!(statistics.requests, 3);
    assert_eq!(statistics.connections, 3);
}
