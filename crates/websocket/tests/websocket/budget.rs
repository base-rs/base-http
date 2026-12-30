// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A duplex run under the scheduler's cooperative budget, over TCP, whose
//! peer sends as fast as loopback allows, so that the run's reads never
//! wait: its writer still writes, rather than waiting for the peer to stop.
//! And one polled by hand, whose writer spends the budget itself: its
//! application still reads in every other poll.
use std::{
    io::{BufRead as _, BufReader, Read as _, Write as _},
    net::{SocketAddr, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use crate::support::{BINARY, CLOSE, FIN, PING, PONG, TEXT, raw};
use base_http::{
    Request, Response, Status,
    body::{EmptyBody, ReadableBody, WritableBody},
};
use base_http_server::{Endpoint, Handler, Options, Server, ServerContext};
use base_http_websocket::{
    Error, WebSocket,
    server::{AcceptOptions, Accepted, Application, Session, accept},
    wire::Message,
};
use base_scheduler::{Cancellation, Clock, SocketLocalAddress};
use base_scheduler_native::NativeScheduler;

// What the duplex application does besides reading every message to the
// peer's close.
#[derive(Clone, Copy)]
enum Mode {
    // Only reads: the session's writer owes the pongs.
    Read,
    // Also queues one message, through its sender, once it has read
    // `BEFORE` messages, and reads on without waiting for it.
    Send,
}

struct Reads(Mode);

impl Application for Reads {
    async fn run<I: ReadableBody, O: WritableBody, C: Clock + ?Sized>(
        self,
        websocket: &mut WebSocket<'_, I, O, C>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let mode = self.0;
        websocket
            .duplex(
                async |reader, sender| {
                    let mut count = 0;
                    loop {
                        if let Message::Close(_) = reader.read(cancellation).await? {
                            return Ok(());
                        }
                        count += 1;
                        if let Mode::Send = mode
                            && count == BEFORE
                        {
                            sender
                                .write(&Message::Text("hello".into()), cancellation)
                                .await?;
                        }
                    }
                },
                cancellation,
            )
            .await
    }
}

struct Accepting(Mode);

enum Body<B: ReadableBody> {
    Session(Session<B, Reads>),
    Empty(EmptyBody),
}

impl<B: ReadableBody> ReadableBody for Body<B> {
    type Error = std::io::Error;

    fn close(&mut self, error: Option<std::io::Error>) {
        if let Self::Session(session) = self {
            session.close(error);
        }
    }

    async fn read(
        &mut self,
        buffer: &mut base_http::body::BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> std::io::Result<base_http::body::Read> {
        match self {
            Self::Session(session) => session.read(buffer, limit, cancellation).await,
            Self::Empty(empty) => empty
                .read(buffer, limit, cancellation)
                .await
                .map_err(std::io::Error::other),
        }
    }

    fn take_streamable(&mut self) -> Option<impl base_http::body::Streamable + use<B>> {
        match self {
            Self::Session(session) => session.take_streamable(),
            Self::Empty(_) => None,
        }
    }
}

impl<'h> Handler<'h, ServerContext> for Accepting {
    type Error = std::convert::Infallible;
    type Body<B: ReadableBody + 'h> = Body<B>;

    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<Body<B>>, Self::Error> {
        Ok(match accept(request, &AcceptOptions::default()) {
            Accepted::Upgrade(upgrade) => upgrade.respond(Reads(self.0)).map_body(Body::Session),
            Accepted::Declined(response) => response.map_body(Body::Empty),
            Accepted::Ordinary(_) => Response::new(Status::NOT_FOUND, Body::Empty(EmptyBody)),
        })
    }
}

// The 16 KiB frames the peer sends before its ping, or the application
// reads before it sends, so that the sockets are full by then.
const BEFORE: usize = 1024;
// The peer stops sending once it has sent this much, so that a writer that
// never writes while it sends fails the test rather than hangs it.
const LIMIT: usize = 256 << 20;
// What the peer may have sent before the frame it waits for arrives: what
// the sockets buffer and a few polls' reads, of 128 reads of 16 KiB each.
const SEEN: usize = 64 << 20;

// Serve `Accepting(mode)` on the root future of `NativeScheduler::block_on`,
// which runs each poll with a budget, while a peer opens a session and sends
// 16 KiB frames as fast as loopback allows, with a ping after `BEFORE` of
// them when `mode` only reads, until `wanted` arrives or it has sent
// `LIMIT`, then closes. Returns what the peer had sent after the first
// `BEFORE` frames when `wanted` arrived, if it did.
fn flooded(mode: Mode, wanted: Vec<u8>) -> Option<usize> {
    let scheduler = NativeScheduler::new().unwrap();
    let handler = Accepting(mode);
    let options = Options::default();
    let seen = scheduler.block_on(async {
        let endpoint = Endpoint::bind(&scheduler, "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let address = scheduler.socket_local_address(endpoint.listener()).unwrap();
        let cancellation = Cancellation::new();
        let peer = {
            let cancellation = cancellation.clone();
            std::thread::spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    flood(address, mode, wanted)
                }));
                // Stopped whether the peer failed or not, so that the
                // server's future ends.
                cancellation.cancel();
                result
            })
        };
        Server::new(&handler, endpoint, &options)
            .run(&scheduler, &cancellation)
            .await
            .unwrap();
        match peer.join().unwrap() {
            Ok(seen) => seen,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    });
    futures_lite::future::block_on(scheduler.shutdown());
    seen
}

fn flood(address: SocketAddr, mode: Mode, wanted: Vec<u8>) -> Option<usize> {
    let stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let mut reading = BufReader::new(stream.try_clone().unwrap());
    let mut writing = stream;
    writing
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n")
        .unwrap();
    let mut line = String::new();
    reading.read_line(&mut line).unwrap();
    assert!(line.starts_with("HTTP/1.1 101"), "{line}");
    while line != "\r\n" {
        line.clear();
        reading.read_line(&mut line).unwrap();
    }
    let sent = Arc::new(AtomicUsize::new(0));
    let found = Arc::new(AtomicBool::new(false));
    // Read the server's frames until its close, noting what had been sent
    // when `wanted` arrived.
    let watcher = {
        let (sent, found) = (sent.clone(), found.clone());
        std::thread::spawn(move || {
            let mut seen = None;
            let mut wanted = Some(wanted);
            loop {
                let frame = next_frame(&mut reading);
                if wanted.as_ref() == Some(&frame) {
                    seen = Some(sent.load(Ordering::SeqCst));
                    found.store(true, Ordering::SeqCst);
                    wanted = None;
                }
                if frame[0] & 0x0f == CLOSE {
                    return seen;
                }
            }
        })
    };
    let frame = raw(FIN | BINARY, &vec![7; 16 << 10], Some([0; 4]));
    let chunk = frame.repeat(64);
    let mut frames = 0;
    while !found.load(Ordering::SeqCst) && sent.load(Ordering::SeqCst) < LIMIT {
        if frames == BEFORE {
            // From here on, what is sent counts.
            sent.store(0, Ordering::SeqCst);
            if let Mode::Read = mode {
                writing
                    .write_all(&raw(FIN | PING, b"ping", Some([0; 4])))
                    .unwrap();
            }
        }
        writing.write_all(&chunk).unwrap();
        frames += 64;
        sent.fetch_add(chunk.len(), Ordering::SeqCst);
    }
    writing
        .write_all(&raw(FIN | CLOSE, &1000_u16.to_be_bytes(), Some([0; 4])))
        .unwrap();
    watcher.join().unwrap()
}

// The next unmasked frame from the server, whole.
fn next_frame(reading: &mut BufReader<TcpStream>) -> Vec<u8> {
    let mut head = [0; 2];
    reading.read_exact(&mut head).unwrap();
    let mut frame = head.to_vec();
    let length = match head[1] & 0x7f {
        126 => {
            let mut length = [0; 2];
            reading.read_exact(&mut length).unwrap();
            frame.extend(length);
            usize::from(u16::from_be_bytes(length))
        }
        127 => {
            let mut length = [0; 8];
            reading.read_exact(&mut length).unwrap();
            frame.extend(length);
            u64::from_be_bytes(length) as usize
        }
        length => usize::from(length),
    };
    let start = frame.len();
    frame.resize(start + length, 0);
    reading.read_exact(&mut frame[start..]).unwrap();
    frame
}

// A duplex application that only reads, from a peer that never makes its
// reads wait, still has the pong its read owes written by the run's writer,
// within a few polls' reads, rather than once the peer stops sending.
#[test]
fn a_duplex_run_whose_reads_never_wait_still_answers_a_ping() {
    let seen = flooded(Mode::Read, raw(FIN | PONG, b"ping", None));
    assert!(
        seen.is_some_and(|sent| sent < SEEN),
        "the pong arrived after the peer sent {seen:?} bytes"
    );
}

// A duplex application whose reads never wait still has what it sends
// written.
#[test]
fn a_duplex_run_whose_reads_never_wait_still_writes_what_it_sends() {
    let seen = flooded(Mode::Send, raw(FIN | TEXT, b"hello", None));
    assert!(
        seen.is_some_and(|sent| sent < SEEN),
        "the message arrived after the peer sent {seen:?} bytes"
    );
}

// An input whose every read completes at once, spending a unit of the
// scheduler's budget and giving way once it is spent: an endless run of the
// client's binary frame `frame`, each read taking up to the end of the
// frame in progress, within its limit.
struct Endless {
    frame: Vec<u8>,
    offset: usize,
}

impl ReadableBody for Endless {
    type Error = std::io::Error;

    fn close(&mut self, _: Option<std::io::Error>) {}

    async fn read(
        &mut self,
        buffer: &mut base_http::body::BufferList,
        limit: usize,
        _: &Cancellation,
    ) -> std::io::Result<base_http::body::Read> {
        std::future::poll_fn(|context| {
            base_scheduler::budget::poll_proceed(context).map(|unit| unit.made_progress())
        })
        .await;
        let size = limit.min(self.frame.len() - self.offset);
        buffer.extend(&self.frame[self.offset..self.offset + size]);
        self.offset = (self.offset + size) % self.frame.len();
        Ok(base_http::body::Read { size, end: None })
    }
}

// An output that takes every write at once, but spends a unit of the
// scheduler's budget on each 8 bytes it takes, giving way once it is spent,
// so that a writer with a batch queued spends the budget itself.
struct Hungry;

impl WritableBody for Hungry {
    type Error = std::io::Error;

    async fn write(
        &mut self,
        buffer: &mut base_http::body::BufferList,
        _: Option<base_http::body::End>,
        _: &Cancellation,
    ) -> std::io::Result<()> {
        std::future::poll_fn(|context| {
            while !buffer.is_empty() {
                std::task::ready!(base_scheduler::budget::poll_proceed(context)).made_progress();
                buffer.advance(buffer.len().min(8));
            }
            std::task::Poll::Ready(())
        })
        .await;
        Ok(())
    }

    async fn flush(&mut self, _: &Cancellation) -> std::io::Result<()> {
        Ok(())
    }

    fn close_write(&mut self, _: Option<std::io::Error>) {}

    fn abort(&mut self) {}
}

// A duplex application that queues a full queue of frames and then only
// reads, from an input whose reads never wait, into an output whose writes
// spend the budget themselves: the writer, going first after a poll whose
// application spent the budget, spends the budget in turn, and the
// application still goes first in the poll after that one, rather than
// waiting for the writer to write all that is queued. Polled by hand, each
// poll with a fresh budget, as a task's are.
#[test]
fn a_duplex_writer_that_spends_the_budget_does_not_go_first_in_every_poll() {
    use std::{
        pin::pin,
        sync::Mutex,
        task::{Context, Waker},
    };
    const QUEUED: usize = 32;
    const READ_COUNT: usize = 2000;
    let clock = NativeScheduler::new().unwrap();
    let mut options = base_http_websocket::Options::default();
    options.keepalive_interval = None;
    let input = Endless {
        frame: raw(FIN | BINARY, &[7; 16], Some([0; 4])),
        offset: 0,
    };
    let mut websocket = WebSocket::new(
        base_http_websocket::wire::Role::Server,
        input,
        Hungry,
        &clock,
        options,
    );
    let poll_count = AtomicUsize::new(0);
    // The poll in which each read completed.
    let reads = Mutex::new(Vec::with_capacity(READ_COUNT));
    let cancellation = Cancellation::never();
    let payload = vec![1; 1024];
    let mut run = pin!(websocket.duplex(
        async |reader, sender| {
            for _ in 0..QUEUED {
                sender
                    .write(&Message::Binary(payload.as_slice().into()), &cancellation)
                    .await?;
            }
            for _ in 0..READ_COUNT {
                reader.read(&cancellation).await?;
                reads
                    .lock()
                    .unwrap()
                    .push(poll_count.load(Ordering::Relaxed));
            }
            Ok(())
        },
        &cancellation,
    ));
    let mut context = Context::from_waker(Waker::noop());
    while base_scheduler::budget::budget(|| run.as_mut().poll(&mut context)).is_pending() {
        assert!(
            poll_count.fetch_add(1, Ordering::Relaxed) < 100_000,
            "the run did not end"
        );
    }
    let reads = std::mem::take(&mut *reads.lock().unwrap());
    assert_eq!(reads.len(), READ_COUNT);
    let largest = reads
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .max()
        .unwrap();
    assert!(
        largest <= 2,
        "the application read nothing for {} polls",
        largest - 1
    );
}
