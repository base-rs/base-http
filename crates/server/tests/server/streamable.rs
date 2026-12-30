// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Switched exchanges whose response body streams itself: once the server
//! writes the switching head, it hands the body the connection's input and
//! output and polls it in the connection's task, rather than reading it.
use base_http::{
    Request, Response, Status,
    body::{
        BodyError, BufferList, EmptyBody, Read as BodyRead, ReadableBody, Streamable, WritableBody,
    },
};
use base_http_server::{Handler, ServerContext};
use base_scheduler::{Cancellation, Clock, Parent, SpawnScoped};
use futures_lite::future::{poll_once, zip};
use std::{
    future::Future,
    io::{self, Read, Write},
    net::Shutdown,
    pin::Pin,
    time::Duration,
};

use super::support::*;

/// What the streamable does with the switched exchange.
#[derive(Clone, Copy)]
pub(super) enum Mode {
    /// Echo the input to the output until the input ends, then end the output
    /// and flush it, as a WebSocket session's close does.
    Echo,
    /// Write `SIZE` bytes while reading `SIZE` bytes, both at once.
    Duplex,
    /// Write `early`, then return without ending the output.
    Return,
    /// Write `early`, then fail.
    Fail,
    /// Sleep on the parent's clock, then place a child that writes nothing.
    Placed,
    /// Panic once streaming.
    Panic,
}

pub(super) const SIZE: usize = 8 * 1024 * 1024;

/// A body that streams itself over the input the server hands it, holding
/// the request body, whose reads then fail, and `_hold` too.
pub(super) struct Session<B, H = ()> {
    pub(super) input: Option<B>,
    pub(super) mode: Mode,
    pub(super) _hold: H,
}

impl<B: ReadableBody, H: Send> ReadableBody for Session<B, H> {
    type Error = io::Error;

    fn close(&mut self, _: Option<io::Error>) {}

    async fn read(
        &mut self,
        _: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<BodyRead, io::Error> {
        Err(io::Error::other("a session's body is streamed, not read"))
    }

    fn take_streamable(&mut self) -> Option<impl Streamable + use<B, H>> {
        Some(Streaming {
            input: self.input.take()?,
            mode: self.mode,
        })
    }
}

struct Streaming<B> {
    input: B,
    mode: Mode,
}

impl<B: ReadableBody> Streamable for Streaming<B> {
    #[allow(clippy::manual_async_fn)]
    fn stream<'a, 'p, I, O, P>(
        self,
        input: Option<I>,
        output: O,
        parent: P,
        cancellation: &'a Cancellation,
    ) -> impl Future<Output = Result<(), BodyError>> + Send + 'a
    where
        Self: 'a,
        I: ReadableBody + 'a,
        O: WritableBody + 'a,
        P: Parent<'p> + 'p,
        P::Scheduler: Clock + Sync,
        'p: 'a,
    {
        async move {
            let body = self.input;
            match input {
                // HTTP/1 hands over the connection's input, after which the
                // request body's reads fail, even when the handler read it to
                // its end, since it would otherwise read on as the raw input.
                Some(input) => {
                    let mut body = body;
                    let mut buffer = BufferList::new();
                    assert!(
                        body.read(&mut buffer, usize::MAX, cancellation)
                            .await
                            .is_err()
                    );
                    session(self.mode, input, output, parent, cancellation).await
                }
                // HTTP/2 hands over none: the request body reads the stream.
                None => session(self.mode, body, output, parent, cancellation).await,
            }
        }
    }
}

// Run a session of `mode` over `input` and `output`.
async fn session<'p, I, O, P>(
    mode: Mode,
    mut input: I,
    mut output: O,
    parent: P,
    cancellation: &Cancellation,
) -> Result<(), BodyError>
where
    I: ReadableBody,
    O: WritableBody,
    P: Parent<'p> + 'p,
    P::Scheduler: Clock + Sync,
{
    let mut buffer = BufferList::new();
    match mode {
        Mode::Echo => loop {
            let read = input
                .read(&mut buffer, usize::MAX, cancellation)
                .await
                .map_err(BodyError::new)?;
            output
                .write(&mut buffer, None, cancellation)
                .await
                .map_err(BodyError::new)?;
            output.flush(cancellation).await.map_err(BodyError::new)?;
            if read.is_end() {
                output
                    .write(&mut buffer, Some(Default::default()), cancellation)
                    .await
                    .map_err(BodyError::new)?;
                // A flush after the end succeeds, though the peer's end may
                // already have closed the stream.
                output.flush(cancellation).await.map_err(BodyError::new)?;
                // Later writes are refused.
                assert!(output.write_all(b"late", cancellation).await.is_err());
                return Ok(());
            }
        },
        Mode::Duplex => {
            let writing = async {
                let mut sent = 0;
                while sent < SIZE {
                    let mut chunk = BufferList::from(vec![b'w'; 64 * 1024]);
                    output
                        .write(&mut chunk, None, cancellation)
                        .await
                        .map_err(BodyError::new)?;
                    sent += 64 * 1024;
                }
                output.close_write(None);
                Ok::<_, BodyError>(())
            };
            let reading = async {
                let mut received = 0;
                loop {
                    let read = input
                        .read(&mut buffer, usize::MAX, cancellation)
                        .await
                        .map_err(BodyError::new)?;
                    received += read.size;
                    buffer.clear();
                    if read.is_end() {
                        assert_eq!(received, SIZE);
                        return Ok::<_, BodyError>(());
                    }
                }
            };
            let (written, read) = zip(writing, reading).await;
            written.and(read)
        }
        Mode::Return | Mode::Fail => {
            output
                .write_all(b"early", cancellation)
                .await
                .map_err(BodyError::new)?;
            match mode {
                Mode::Fail => Err(BodyError::new(io::Error::other("session failed"))),
                _ => Ok(()),
            }
        }
        Mode::Placed => {
            parent
                .scheduler()
                .sleep(Duration::from_millis(1), cancellation)
                .await
                .map_err(BodyError::new)?;
            let placed = parent.place(async { 7 }).map_err(BodyError::new)?;
            assert_eq!(placed.await.ok(), Some(7));
            output.abort();
            // Aborting again changes nothing.
            output.abort();
            Ok(())
        }
        Mode::Panic => panic!("the streaming body panics, as its test intends"),
    }
}

/// Accepts every request with a switching response whose body streams
/// itself: a 200 to a classic CONNECT and a 101 otherwise, which over HTTP/2
/// accepts an extended CONNECT's protocol, and goes as a 200 (RFC 8441 §5);
/// or, for `/ordinary`, with that body on a 200.
pub(super) struct Switch(pub(super) Mode);

impl<'h> Handler<'h, ServerContext> for Switch {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = Session<B>;

    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<Session<B>>, io::Error> {
        let ordinary = request.path.as_deref() == Some("/ordinary");
        let connect = request.is_connect();
        let protocol = request.protocol.clone();
        let mut response = Response::new(
            if ordinary || (connect && protocol.is_none()) {
                Status::OK
            } else {
                Status::SWITCHING_PROTOCOLS
            },
            Session {
                input: Some(request.body),
                mode: self.0,
                _hold: (),
            },
        );
        response.protocol = protocol;
        Ok(response)
    }
}

/// Reads the request body to its end, checks it, then switches with a body
/// that echoes the switched input.
struct ReadFirst;

impl<'h> Handler<'h, ServerContext> for ReadFirst {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = Session<B>;

    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        cancellation: &Cancellation,
    ) -> Result<Response<Session<B>>, io::Error> {
        let protocol = request.protocol.clone();
        let mut body = request.body;
        let mut buffer = BufferList::new();
        let mut data = Vec::new();
        loop {
            let read = body
                .read(&mut buffer, usize::MAX, cancellation)
                .await
                .map_err(io::Error::other)?;
            while let Some(chunk) = buffer.front() {
                data.extend_from_slice(chunk);
                let length = chunk.len();
                buffer.advance(length);
            }
            if read.is_end() {
                break;
            }
        }
        assert_eq!(data, b"hello");
        let mut response = Response::new(
            Status::SWITCHING_PROTOCOLS,
            Session {
                input: Some(body),
                mode: Mode::Echo,
                _hold: (),
            },
        );
        response.protocol = protocol;
        Ok(response)
    }
}

#[test]
fn a_switch_after_a_read_request_body_hands_over_the_bytes_after_it() {
    // The bytes after the body arrive with it, in one write, so the reader
    // holds them when the body ends.
    for framing in [
        &b"Content-Length: 5\r\n\r\nhello"[..],
        b"Transfer-Encoding: chunked\r\n\r\n2\r\nhe\r\n3\r\nllo\r\n0\r\nX-Tail: 1\r\n\r\n",
    ] {
        let (served, ()) = connection(ReadFirst, move |mut peer, _| {
            let mut bytes =
                b"POST / HTTP/1.1\r\nHost: example\r\nConnection: upgrade\r\nUpgrade: echo\r\n"
                    .to_vec();
            bytes.extend_from_slice(framing);
            bytes.extend_from_slice(b"after");
            peer.get_mut().write_all(&bytes).unwrap();
            let response = head(&mut peer);
            assert_eq!(response.status, 101);
            let mut after = [0; 5];
            peer.read_exact(&mut after).unwrap();
            assert_eq!(&after, b"after");
            peer.get_mut().shutdown(Shutdown::Write).unwrap();
            assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        });
        assert_eq!(served.unwrap(), 1);
    }
}

const UPGRADE: &[u8] =
    b"GET / HTTP/1.1\r\nHost: example\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n";

#[test]
fn a_streaming_body_echoes_the_switched_input_and_ends_the_connection_cleanly() {
    let (served, ()) = connection(Switch(Mode::Echo), |mut peer, _| {
        let mut bytes = UPGRADE.to_vec();
        bytes.extend_from_slice(b"early");
        peer.get_mut().write_all(&bytes).unwrap();
        let response = head(&mut peer);
        assert_eq!(response.status, 101);
        assert_eq!(response.get("upgrade"), Some("echo"));
        let mut early = [0; 5];
        peer.read_exact(&mut early).unwrap();
        assert_eq!(&early, b"early");
        for bytes in [&b"one"[..], b"GET /still-raw HTTP/1.1\r\n\r\n"] {
            peer.get_mut().write_all(bytes).unwrap();
            let mut reply = vec![0; bytes.len()];
            peer.read_exact(&mut reply).unwrap();
            assert_eq!(reply, bytes);
        }
        peer.get_mut().shutdown(Shutdown::Write).unwrap();
        // The output ends cleanly once the body has finished.
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    });
    assert_eq!(served.unwrap(), 1);
}

#[test]
fn a_forced_stop_while_a_streaming_body_waits_for_input_is_cancellation() {
    // The body fails, its read cancelled by the stop, and the connection
    // reports the stop rather than the body's failure.
    let (served, ()) = connection(Switch(Mode::Echo), |mut peer, cancellation| {
        peer.get_mut().write_all(UPGRADE).unwrap();
        assert_eq!(head(&mut peer).status, 101);
        // Echoed, so the body is running and next waits for more input.
        peer.get_mut().write_all(b"one").unwrap();
        let mut reply = [0; 3];
        peer.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"one");
        cancellation.cancel();
        // The connection closes with nothing more written.
        let mut rest = Vec::new();
        let _ = peer.read_to_end(&mut rest);
        assert!(rest.is_empty());
    });
    assert!(matches!(
        served.unwrap_err(),
        base_http_server::Error::Cancelled
    ));
}

#[test]
fn a_streaming_body_streams_a_connect_tunnel() {
    let (served, ()) = connection(Switch(Mode::Echo), |mut peer, _| {
        peer.get_mut()
            .write_all(b"CONNECT example:443 HTTP/1.1\r\nHost: example:443\r\n\r\nping")
            .unwrap();
        let response = head(&mut peer);
        assert_eq!(response.status, 200);
        let mut reply = [0; 4];
        peer.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"ping");
        peer.get_mut().shutdown(Shutdown::Write).unwrap();
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    });
    assert_eq!(served.unwrap(), 1);
}

#[test]
fn a_streaming_body_writes_while_its_peer_is_not_reading() {
    let (served, ()) = connection(Switch(Mode::Duplex), |mut peer, _| {
        peer.get_mut().write_all(UPGRADE).unwrap();
        assert_eq!(head(&mut peer).status, 101);
        // Both sides write 8 MiB before reading any, which a body the server
        // pulled could not do: its output would wait on a peer that is
        // waiting on its input.
        let mut writer = peer.get_ref().try_clone().unwrap();
        let sending = std::thread::spawn(move || {
            writer.write_all(&vec![b'r'; SIZE]).unwrap();
            writer.shutdown(Shutdown::Write).unwrap();
        });
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        sending.join().unwrap();
        assert_eq!(received.len(), SIZE);
        assert!(received.iter().all(|&byte| byte == b'w'));
    });
    assert_eq!(served.unwrap(), 1);
}

/// Serves one connection, whose streaming body does as `mode` says, as a
/// task of a scope, and returns the server's statistics once `peer` has
/// finished and stopped the server.
fn in_a_scope<T: Send + 'static>(
    mode: Mode,
    peer: impl FnOnce(std::io::BufReader<std::net::TcpStream>) -> T + Send + 'static,
) -> (base_http_server::Statistics, T) {
    use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
    let scheduler = scheduler();
    let (listener, address) = futures_lite::future::block_on(listener(&scheduler));
    let cancellation = Cancellation::new();
    let stop = cancellation.clone();
    let peer = std::thread::spawn(move || {
        let result = catch_unwind(AssertUnwindSafe(|| peer(connect(address))));
        stop.cancel();
        result
    });
    let handler = Switch(mode);
    let options = base_http_server::Options::default();
    let served = scheduler.scope(async |scope| {
        base_http_server::Server::new(
            &handler,
            base_http_server::Endpoint::new(listener),
            &options,
        )
        .run(scope, &cancellation)
        .await
    });
    let peer = peer
        .join()
        .unwrap()
        .unwrap_or_else(|panic| resume_unwind(panic));
    futures_lite::future::block_on(scheduler.shutdown());
    (served.unwrap(), peer)
}

#[test]
fn in_a_scope_a_streaming_body_writes_while_its_peer_is_not_reading() {
    let (statistics, ()) = in_a_scope(Mode::Duplex, |mut peer| {
        peer.get_mut().write_all(UPGRADE).unwrap();
        assert_eq!(head(&mut peer).status, 101);
        let mut writer = peer.get_ref().try_clone().unwrap();
        let sending = std::thread::spawn(move || {
            writer.write_all(&vec![b'r'; SIZE]).unwrap();
            writer.shutdown(Shutdown::Write).unwrap();
        });
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        sending.join().unwrap();
        assert_eq!(received.len(), SIZE);
    });
    assert_eq!(statistics.connections, 1);
    assert_eq!(statistics.failed_connections, 0);
}

#[test]
fn in_a_scope_a_streaming_body_places_a_child_on_its_parent() {
    let (statistics, ()) = in_a_scope(Mode::Placed, |mut peer| {
        peer.get_mut().write_all(UPGRADE).unwrap();
        assert_eq!(head(&mut peer).status, 101);
        let mut rest = Vec::new();
        let _ = peer.read_to_end(&mut rest);
        assert!(rest.is_empty());
    });
    assert_eq!(statistics.connections, 1);
    assert_eq!(statistics.failed_connections, 0);
}

#[test]
fn in_a_scope_a_panicking_streaming_body_is_a_failed_connection() {
    let (statistics, ()) = in_a_scope(Mode::Panic, |mut peer| {
        peer.get_mut().write_all(UPGRADE).unwrap();
        assert_eq!(head(&mut peer).status, 101);
        // The connection's task unwinds, closing the connection.
        let mut rest = Vec::new();
        let _ = peer.read_to_end(&mut rest);
        assert!(rest.is_empty());
    });
    assert_eq!(statistics.connections, 1);
    assert_eq!(statistics.failed_connections, 1);
}

#[test]
fn a_streaming_body_that_returns_without_ending_its_output_ends_cleanly() {
    let (served, ()) = connection(Switch(Mode::Return), |mut peer, _| {
        peer.get_mut().write_all(UPGRADE).unwrap();
        assert_eq!(head(&mut peer).status, 101);
        let mut rest = Vec::new();
        peer.read_to_end(&mut rest).unwrap();
        assert_eq!(rest, b"early");
    });
    assert_eq!(served.unwrap(), 1);
}

#[test]
fn a_failing_streaming_body_fails_its_connection() {
    let (served, ()) = connection(Switch(Mode::Fail), |mut peer, _| {
        peer.get_mut().write_all(UPGRADE).unwrap();
        assert_eq!(head(&mut peer).status, 101);
        let mut rest = Vec::new();
        let _ = peer.read_to_end(&mut rest);
        assert_eq!(rest, b"early");
    });
    let error = served.unwrap_err();
    assert!(
        matches!(error, base_http_server::Error::Handler(_)),
        "{error:?}"
    );
}

#[test]
fn a_streaming_body_runs_on_its_parent_and_aborting_ends_the_connection_abruptly() {
    let (served, ()) = connection(Switch(Mode::Placed), |mut peer, _| {
        peer.get_mut().write_all(UPGRADE).unwrap();
        assert_eq!(head(&mut peer).status, 101);
        let mut rest = Vec::new();
        let _ = peer.read_to_end(&mut rest);
        assert!(rest.is_empty());
    });
    assert_eq!(served.unwrap(), 1);
}

#[test]
fn a_streaming_body_on_an_ordinary_response_is_read_and_fails() {
    let (served, ()) = connection(Switch(Mode::Echo), |mut peer, _| {
        peer.get_mut()
            .write_all(b"GET /ordinary HTTP/1.1\r\nHost: example\r\n\r\n")
            .unwrap();
        let mut rest = Vec::new();
        let _ = peer.read_to_end(&mut rest);
        // The body's read failed after the head was written, so the
        // connection closed without completing the response.
        assert!(rest.starts_with(b"HTTP/1.1 200 OK\r\n"), "{rest:?}");
    });
    assert!(served.is_err());
}

#[test]
fn an_unsolicited_switch_with_a_streaming_body_is_refused_with_a_server_error() {
    let (served, ()) = connection(Switch(Mode::Echo), |mut peer, _| {
        peer.get_mut()
            .write_all(b"GET / HTTP/1.1\r\nHost: example\r\n\r\n")
            .unwrap();
        assert_eq!(head(&mut peer).status, 500);
    });
    assert!(matches!(
        served.unwrap_err(),
        base_http_server::Error::Response(_)
    ));
}

#[test]
fn a_switch_over_an_unread_request_body_is_refused_with_a_server_error() {
    // The input is taken back from the unread body before the switch is
    // tried, as the refusal needs, and the refusal still reaches the peer.
    let (served, ()) = connection(Switch(Mode::Echo), |mut peer, _| {
        peer.get_mut()
            .write_all(
                b"POST / HTTP/1.1\r\nHost: example\r\nConnection: upgrade\r\nUpgrade: echo\r\nContent-Length: 5\r\n\r\nhello",
            )
            .unwrap();
        assert_eq!(head(&mut peer).status, 500);
    });
    assert!(matches!(
        served.unwrap_err(),
        base_http_server::Error::Response(_)
    ));
}

/// A read of the request body, polled once and left waiting.
type ParkedRead<'h> = Pin<Box<dyn Future<Output = ()> + Send + 'h>>;

/// Switches with a response holding a read of the unread request body,
/// polled once and left waiting, as an adapter that keeps its read in flight.
struct Parked;

impl<'h> Handler<'h, ServerContext> for Parked {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = Session<EmptyBody, ParkedRead<'h>>;

    async fn call<B: ReadableBody + 'h>(
        &self,
        mut request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<Self::Body<B>>, io::Error> {
        let protocol = request.protocol.take();
        let mut body = request.body;
        let mut read: ParkedRead<'h> = Box::pin(async move {
            let never = Cancellation::never();
            let _ = body.read(&mut BufferList::new(), usize::MAX, &never).await;
        });
        assert!(poll_once(read.as_mut()).await.is_none());
        let mut response = Response::new(
            Status::SWITCHING_PROTOCOLS,
            Session {
                input: Some(EmptyBody),
                mode: Mode::Echo,
                _hold: read,
            },
        );
        response.protocol = protocol;
        Ok(response)
    }
}

#[test]
fn a_switch_refused_over_an_unread_body_lets_go_of_a_read_its_response_holds() {
    // The response, and the read it holds, is dropped before the input is
    // taken back, so the refusal is not left waiting for that read.
    let (served, ()) = connection(Parked, |mut peer, _| {
        peer.get_mut()
            .write_all(
                b"POST / HTTP/1.1\r\nHost: example\r\nConnection: upgrade\r\nUpgrade: echo\r\nContent-Length: 5\r\n\r\n",
            )
            .unwrap();
        assert_eq!(head(&mut peer).status, 500);
    });
    assert!(matches!(
        served.unwrap_err(),
        base_http_server::Error::Response(_)
    ));
}
