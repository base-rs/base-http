// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The session over a pair of bodies: messages each way, fragments, buffers
//! framed in their headroom, pings, the closing handshake, failures,
//! timeouts, keepalive and cancellation.
use std::{
    io,
    time::{Duration, Instant},
};

use base_http::body::{BodyReader, BodyWriter, BufferList, End, Read, ReadableBody, WritableBody};
use base_http_websocket::{
    Error, Options, WebSocket,
    wire::{CloseCode, CloseFrame, Message, MessageKind, OwnedBuffer, OwnedMessage, Role},
};
use base_scheduler::{Cancellation, Clock, OperationResult};
use base_scheduler_native::NativeScheduler;
use futures_lite::future::{block_on, yield_now, zip};

type Session<'c> = WebSocket<'c, BodyReader, BodyWriter, NativeScheduler>;

const LIMIT: usize = 1 << 20;

fn options() -> Options {
    let mut options = Options::default();
    options.close_timeout = Duration::from_millis(200);
    options
}

// A client and a server session over two bodies, one each way.
fn connected(clock: &NativeScheduler, options: Options) -> (Session<'_>, Session<'_>) {
    let (to_client, from_server) = BodyReader::bounded(LIMIT, 64);
    let (to_server, from_client) = BodyReader::bounded(LIMIT, 64);
    let client = WebSocket::new(Role::Client, to_client, from_client, clock, options.clone());
    let server = WebSocket::new(Role::Server, to_server, from_server, clock, options);
    (client, server)
}

// A server session whose peer is the test: what it writes to the returned
// writer is the session's input, and what the session writes is read from
// the returned reader.
fn raw_server(clock: &NativeScheduler, options: Options) -> (Session<'_>, BodyWriter, BodyReader) {
    let (input, peer) = BodyReader::bounded(LIMIT, 64);
    let (output, writer) = BodyReader::bounded(LIMIT, 64);
    let server = WebSocket::new(Role::Server, input, writer, clock, options);
    (server, peer, output)
}

// A client session whose peer is the test, as `raw_server`.
fn raw_client(clock: &NativeScheduler, options: Options) -> (Session<'_>, BodyWriter, BodyReader) {
    let (input, peer) = BodyReader::bounded(LIMIT, 64);
    let (output, writer) = BodyReader::bounded(LIMIT, 64);
    let client = WebSocket::new(Role::Client, input, writer, clock, options);
    (client, peer, output)
}

// An output that takes every write, failing one whose cancellation was
// requested, and fails its flushes: every one, or once it has ended.
struct Flaky {
    always: bool,
    ended: bool,
}

impl WritableBody for Flaky {
    type Error = io::Error;

    async fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<End>,
        cancellation: &Cancellation,
    ) -> io::Result<()> {
        if cancellation.is_cancelled() {
            return Err(io::Error::other("cancelled"));
        }
        buffer.clear();
        self.ended |= end.is_some();
        Ok(())
    }

    async fn flush(&mut self, _: &Cancellation) -> io::Result<()> {
        if self.always || self.ended {
            return Err(io::Error::other("flush failed"));
        }
        Ok(())
    }

    fn close_write(&mut self, _: Option<io::Error>) {}

    fn abort(&mut self) {}
}

// An input that never reads, whatever its cancellation.
struct Deaf;

impl ReadableBody for Deaf {
    type Error = io::Error;

    fn close(&mut self, _: Option<io::Error>) {}

    async fn read(&mut self, _: &mut BufferList, _: usize, _: &Cancellation) -> io::Result<Read> {
        std::future::pending().await
    }
}

// A clock whose timers fail.
struct Broken;

impl Clock for Broken {
    fn now(&self) -> Instant {
        Instant::now()
    }

    async fn sleep_until(&self, _: Instant, _: &Cancellation) -> OperationResult<()> {
        Err(io::Error::other("broken").into())
    }
}

// Everything a body holds until it ends.
async fn drain(body: &mut BodyReader) -> Vec<u8> {
    let mut buffer = BufferList::new();
    loop {
        let read = body
            .read(&mut buffer, usize::MAX, &Cancellation::never())
            .await
            .unwrap();
        if read.is_end() {
            // Every segment, since `data` is only the front one.
            return buffer.segments().flatten().copied().collect();
        }
    }
}

// A client's frame, masked with a zero key so that the payload reads as it is.
fn masked(opcode: u8, payload: &[u8]) -> Vec<u8> {
    assert!(payload.len() < 126);
    let mut frame = vec![0x80 | opcode, 0x80 | payload.len() as u8, 0, 0, 0, 0];
    frame.extend(payload);
    frame
}

fn text(message: Message<'_>) -> String {
    match message {
        Message::Text(text) => text.as_str().to_owned(),
        other => panic!("not text: {other:?}"),
    }
}

fn binary(message: Message<'_>) -> Vec<u8> {
    match message {
        Message::Binary(bytes) => bytes.to_vec(),
        other => panic!("not binary: {other:?}"),
    }
}

#[test]
fn messages_travel_each_way() {
    let clock = NativeScheduler::new().unwrap();
    let (mut client, mut server) = connected(&clock, options());
    let never = Cancellation::never();
    assert_eq!(client.role(), Role::Client);
    assert_eq!(server.role(), Role::Server);
    block_on(async {
        for size in [0, 5, 125, 126, 1024, 1025, 70_000] {
            let payload = vec![size as u8; size];
            client
                .send(&Message::Binary((&payload[..]).into()), &never)
                .await
                .unwrap();
            assert_eq!(binary(server.read(&never).await.unwrap()), payload);
            server
                .send(&Message::Binary((&payload[..]).into()), &never)
                .await
                .unwrap();
            assert_eq!(binary(client.read(&never).await.unwrap()), payload);
            // Owned, as an echo keeps it.
            let owned = OwnedMessage::binary(payload.clone());
            server.send(&owned, &never).await.unwrap();
            assert_eq!(binary(client.read(&never).await.unwrap()), payload);
            client.send(&owned, &never).await.unwrap();
            assert_eq!(binary(server.read(&never).await.unwrap()), payload);
        }
        client
            .send(&OwnedMessage::text("hello".to_owned()), &never)
            .await
            .unwrap();
        assert_eq!(text(server.read(&never).await.unwrap()), "hello");
    });
}

#[test]
fn queued_frames_leave_together_once_many() {
    let clock = NativeScheduler::new().unwrap();
    let (mut client, mut server) = connected(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        // Written, not flushed: they are handed over once 64 KiB are queued.
        let payload = vec![1; 1000];
        for _ in 0..70 {
            server
                .write(&Message::Binary((&payload[..]).into()), &never)
                .await
                .unwrap();
        }
        for _ in 0..65 {
            assert_eq!(binary(client.read(&never).await.unwrap()), payload);
        }
        server.flush(&never).await.unwrap();
        for _ in 0..5 {
            assert_eq!(binary(client.read(&never).await.unwrap()), payload);
        }
    });
}

#[test]
fn fragments_assemble_into_one_message() {
    let clock = NativeScheduler::new().unwrap();
    let (mut client, mut server) = connected(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        for turn in 0..2 {
            let (writer, reader) = if turn == 0 {
                (&mut client, &mut server)
            } else {
                (&mut server, &mut client)
            };
            writer
                .write_fragment(MessageKind::Text, b"hel", false, &never)
                .await
                .unwrap();
            // A control frame between fragments.
            writer.write(&Message::Ping(b"p"), &never).await.unwrap();
            writer
                .write_fragment(MessageKind::Text, b"lo", true, &never)
                .await
                .unwrap();
            writer.flush(&never).await.unwrap();
            if turn == 1 {
                // The server's pong for the client's ping, sent as it read
                // on, arrives first.
                assert_eq!(reader.read(&never).await.unwrap(), Message::Pong(b"p"));
            }
            assert_eq!(reader.read(&never).await.unwrap(), Message::Ping(b"p"));
            assert_eq!(text(reader.read(&never).await.unwrap()), "hello");
        }
        // The client's pong, sent as it read on.
        assert_eq!(server.read(&never).await.unwrap(), Message::Pong(b"p"));
    });
}

#[test]
fn buffers_are_framed_in_their_room() {
    let clock = NativeScheduler::new().unwrap();
    let (mut client, mut server) = connected(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        for size in [3, 1024, 1025, 100_000] {
            let payload: Vec<u8> = (0..size).map(|index| index as u8).collect();
            for turn in 0..2 {
                let (writer, reader) = if turn == 0 {
                    (&mut client, &mut server)
                } else {
                    (&mut server, &mut client)
                };
                let mut buffer = writer.buffer(size);
                assert!(buffer.headroom() >= 10);
                buffer.tail_mut()[..size].copy_from_slice(&payload);
                buffer.filled(size);
                writer
                    .write_buffer(MessageKind::Binary, buffer, &never)
                    .await
                    .unwrap();
                // One without room is sent after a header of its own.
                let mut bare = OwnedBuffer::with_capacity(size);
                bare.tail_mut()[..size].copy_from_slice(&payload);
                bare.filled(size);
                writer
                    .write_buffer(MessageKind::Binary, bare, &never)
                    .await
                    .unwrap();
                writer.flush(&never).await.unwrap();
                assert_eq!(binary(reader.read(&never).await.unwrap()), payload);
                assert_eq!(binary(reader.read(&never).await.unwrap()), payload);
            }
        }
    });
}

#[test]
fn pings_are_answered_before_the_next_read() {
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, mut output) = raw_server(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        let mut frames = masked(0x9, b"one");
        frames.extend(masked(0x9, b"two"));
        frames.extend(masked(0x1, b"after"));
        peer.write_all(&frames, &never).await.unwrap();
        assert_eq!(server.read(&never).await.unwrap(), Message::Ping(b"one"));
        assert_eq!(server.read(&never).await.unwrap(), Message::Ping(b"two"));
        // Only the latest ping is owed a pong.
        assert_eq!(text(server.read(&never).await.unwrap()), "after");
        peer.write_all(&masked(0x8, &[0x03, 0xe8]), &never)
            .await
            .unwrap();
        assert!(matches!(
            server.read(&never).await.unwrap(),
            Message::Close(_)
        ));
        let bytes = drain(&mut output).await;
        assert_eq!(
            bytes,
            [
                0x8a, 3, b'o', b'n', b'e', 0x8a, 3, b't', b'w', b'o', 0x88, 2, 0x03, 0xe8
            ]
        );
    });
}

#[test]
fn a_peer_close_is_answered_with_its_code() {
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, mut output) = raw_server(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        // A ping before the close is answered before it; one owed at the
        // close is not.
        let mut frames = masked(0x9, b"x");
        frames.extend(masked(0x8, &[0x0f, 0xa0, b'b', b'y', b'e']));
        peer.write_all(&frames, &never).await.unwrap();
        assert_eq!(server.read(&never).await.unwrap(), Message::Ping(b"x"));
        assert_eq!(
            server.read(&never).await.unwrap(),
            Message::Close(Some(CloseFrame {
                code: CloseCode::new(4000),
                reason: "bye"
            }))
        );
        assert!(server.is_closed());
        assert!(matches!(server.read(&never).await, Err(Error::Closed)));
        assert!(matches!(
            server.send(&Message::Ping(b""), &never).await,
            Err(Error::Closed)
        ));
        assert!(matches!(
            server.close(CloseCode::NORMAL, "", &never).await,
            Err(Error::Closed)
        ));
        assert!(matches!(
            server
                .write_fragment(MessageKind::Text, b"", true, &never)
                .await,
            Err(Error::Closed)
        ));
        let buffer = server.buffer(1);
        assert!(matches!(
            server
                .write_buffer(MessageKind::Binary, buffer, &never)
                .await,
            Err(Error::Closed)
        ));
        let bytes = drain(&mut output).await;
        assert_eq!(bytes, [0x8a, 1, b'x', 0x88, 2, 0x0f, 0xa0]);
        // An empty close is answered with an empty close.
        let (mut server, mut peer, mut output) = raw_server(&clock, options());
        peer.write_all(&masked(0x8, b""), &never).await.unwrap();
        assert_eq!(server.read(&never).await.unwrap(), Message::Close(None));
        assert_eq!(drain(&mut output).await, [0x88, 0]);
    });
}

#[test]
fn closing_completes_the_handshake() {
    let clock = NativeScheduler::new().unwrap();
    let (mut client, mut server) = connected(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        server
            .send(&Message::Text("unread".into()), &never)
            .await
            .unwrap();
        let (closed, ()) = zip(client.close(CloseCode::NORMAL, "done", &never), async {
            let message = server.read(&never).await.unwrap();
            assert_eq!(
                message,
                Message::Close(Some(CloseFrame {
                    code: CloseCode::NORMAL,
                    reason: "done"
                }))
            );
        })
        .await;
        closed.unwrap();

        assert!(client.is_closed());
        assert!(server.is_closed());
        let (input, _) = client.into_parts();
        drop(input);
    });
}

#[test]
fn a_server_close_does_not_wait_for_the_end() {
    let clock = NativeScheduler::new().unwrap();
    let (mut client, mut server) = connected(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        let (closed, _) = zip(server.close(CloseCode::GOING_AWAY, "", &never), async {
            assert!(matches!(
                client.read(&never).await.unwrap(),
                Message::Close(_)
            ));
        })
        .await;
        closed.unwrap();
    });
}

// A closing handshake whose timer cannot be armed ends as one that timed out
// does, but reports the clock's failure.
#[test]
fn closing_without_a_timer_reports_the_clock() {
    let clock = crate::support::timer_limited();
    let never = Cancellation::never();
    let _held = crate::support::hold_every_timer(&clock, &never);
    let (mut server, _peer, _output) = raw_server(&clock, options());
    let error = block_on(server.close(CloseCode::NORMAL, "", &never)).unwrap_err();
    assert!(
        matches!(&error, Error::Clock(error) if error.kind() == io::ErrorKind::WouldBlock),
        "{error:?}"
    );
    assert!(server.is_closed());
}

#[test]
fn closing_times_out_without_the_peer() {
    let clock = NativeScheduler::new().unwrap();
    let (mut server, _peer, mut output) = raw_server(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        let error = server
            .close(CloseCode::NORMAL, "", &never)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::CloseTimeout), "{error:?}");
        assert!(server.is_closed());
        // The output was aborted after the close was handed over.
        let mut buffer = BufferList::new();
        let mut failed = false;
        for _ in 0..4 {
            match output.read(&mut buffer, usize::MAX, &never).await {
                Ok(read) if read.is_end() => break,
                Ok(_) => continue,
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
        assert!(failed);
    });
}

#[test]
fn a_violation_fails_the_connection() {
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, mut output) = raw_server(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        // Unmasked, from a client.
        peer.write_all(&[0x81, 1, b'x'], &never).await.unwrap();
        let error = server.read(&never).await.unwrap_err();
        let Error::Protocol(protocol) = &error else {
            panic!("{error:?}");
        };
        assert_eq!(protocol.code(), CloseCode::PROTOCOL_ERROR);
        assert!(error.to_string().contains("protocol"));
        assert!(std::error::Error::source(&error).is_some());
        assert!(server.is_closed());
        let bytes = drain(&mut output).await;
        assert_eq!(&bytes[..4], [0x88, bytes[1], 0x03, 0xea]);
    });
}

#[test]
fn a_violation_after_this_sides_close_sends_nothing_more() {
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, mut output) = raw_server(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        // A ping, then a violation: neither is answered after the close.
        peer.write_all(&masked(9, b"p"), &never).await.unwrap();
        peer.write_all(&[0x81, 1, b'x'], &never).await.unwrap();
        let error = server
            .close(CloseCode::NORMAL, "", &never)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Protocol(_)));
        assert_eq!(drain(&mut output).await, [0x88, 2, 0x03, 0xe8]);
    });
}

#[test]
fn frames_are_read_in_pieces_beyond_the_message_limit() {
    use base_http_websocket::wire::{Event, Payload};
    let clock = NativeScheduler::new().unwrap();
    let mut options = options();
    options.message_size_limit = 64;
    let (mut server, mut peer, mut output) = raw_server(&clock, options);
    let never = Cancellation::never();
    block_on(async {
        // A binary message of two 100-byte fragments, with a ping between.
        let mut first = vec![0x02, 0x80 | 100, 0, 0, 0, 0];
        first.extend([1; 100]);
        peer.write_all(&first, &never).await.unwrap();
        peer.write_all(&masked(9, b"p"), &never).await.unwrap();
        peer.write_all(&masked(0, &[2; 100]), &never).await.unwrap();
        peer.write_all(&masked(1, b"hi"), &never).await.unwrap();
        let mut received: Vec<u8> = Vec::new();
        let mut pinged = false;
        loop {
            match server.read_frame(&never).await.unwrap() {
                Event::Data(data) => {
                    let Payload::Binary(bytes) = data.payload else {
                        panic!("{data:?}");
                    };
                    received.extend(bytes);
                    if data.message_end {
                        break;
                    }
                }
                Event::Ping(payload) => {
                    assert_eq!(payload, b"p");
                    pinged = true;
                }
                other => panic!("{other:?}"),
            }
        }
        assert!(pinged);
        assert_eq!(received.len(), 200);
        assert!(received[..100].iter().all(|&byte| byte == 1));
        assert!(received[100..].iter().all(|&byte| byte == 2));
        // Read whole, the next message.
        assert_eq!(text(server.read(&never).await.unwrap()), "hi");
        // The peer's close, as a piece, is answered.
        peer.write_all(&masked(8, &1000u16.to_be_bytes()), &never)
            .await
            .unwrap();
        assert!(matches!(
            server.read_frame(&never).await.unwrap(),
            Event::Close(Some(_))
        ));
        assert!(matches!(
            server.read_frame(&never).await,
            Err(Error::Closed)
        ));
        let bytes = drain(&mut output).await;
        assert_eq!(bytes, [0x8a, 1, b'p', 0x88, 2, 0x03, 0xe8]);
    });
}

// The start of a binary frame over `options`' limit of 64 bytes, as a peer
// sending it would leave it unread.
fn over_the_limit() -> Vec<u8> {
    let mut frame = vec![0x82, 0x80 | 126, 0, 200, 0, 0, 0, 0];
    frame.extend([7; 100]);
    frame
}

#[test]
fn a_failed_session_lingers_until_the_peer_ends_its_input() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let clock = NativeScheduler::new().unwrap();
    let mut options = options();
    options.message_size_limit = 64;
    // Long enough that only the peer's end can finish the linger.
    options.close_timeout = Duration::from_secs(10);
    let (mut server, mut peer, mut output) = raw_server(&clock, options);
    let never = Cancellation::never();
    let ended = AtomicBool::new(false);
    let (failed, written) = block_on(zip(
        async {
            let error = server.read(&never).await.unwrap_err();
            // Only once the peer ended its input.
            assert!(ended.load(Ordering::SeqCst));
            error
        },
        async {
            peer.write_all(&over_the_limit(), &never).await.unwrap();
            // The close, and the end of the output, arrive first.
            let written = drain(&mut output).await;
            // The rest of the frame is still taken, and discarded.
            peer.write_all(&[7; 100], &never).await.unwrap();
            ended.store(true, Ordering::SeqCst);
            peer.close_write(None);
            written
        },
    ));
    assert!(matches!(failed, Error::Protocol(error) if error.code() == CloseCode::MESSAGE_TOO_BIG));
    assert_eq!(
        written,
        [&[0x88, 27, 0x03, 0xf1][..], b"message exceeds the limit"].concat()
    );
    assert!(server.is_closed());
}

#[test]
fn a_failed_session_lingers_no_longer_than_the_close_timeout() {
    let clock = NativeScheduler::new().unwrap();
    let mut options = options();
    options.message_size_limit = 64;
    let (mut server, mut peer, mut output) = raw_server(&clock, options);
    let never = Cancellation::never();
    block_on(async {
        peer.write_all(&over_the_limit(), &never).await.unwrap();
        let started = Instant::now();
        let (failed, written) = zip(server.read(&never), drain(&mut output)).await;
        assert!(matches!(failed, Err(Error::Protocol(_))));
        assert_eq!(
            written,
            [&[0x88, 27, 0x03, 0xf1][..], b"message exceeds the limit"].concat()
        );
        // The support's close timeout is 200 ms.
        assert!(started.elapsed() >= Duration::from_millis(150));
    });
}

#[test]
fn input_ending_without_a_close_is_abnormal() {
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, _output) = raw_server(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        // Part of a frame, then the end.
        peer.write_all(&[0x81], &never).await.unwrap();
        peer.close_write(None);
        let error = server.read(&never).await.unwrap_err();
        assert!(matches!(error, Error::Abnormal), "{error:?}");
        assert!(server.is_closed());
    });
}

#[test]
fn failed_bodies_fail_the_session() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    block_on(async {
        let (mut server, mut peer, _output) = raw_server(&clock, options());
        peer.abort();
        let error = server.read(&never).await.unwrap_err();
        assert!(matches!(error, Error::Input(_)), "{error:?}");
        assert_eq!(error.to_string(), "WebSocket input failed");
        assert!(std::error::Error::source(&error).is_some());
        assert!(server.is_closed());

        let (mut server, _peer, output) = raw_server(&clock, options());
        drop(output);
        let error = server
            .send(&Message::Text("lost".into()), &never)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Output(_)), "{error:?}");
        assert!(server.is_closed());
    });
}

#[test]
fn keepalive_pings_and_fails_without_a_pong() {
    let clock = NativeScheduler::new().unwrap();
    let mut options = options();
    options.keepalive_interval = Some(Duration::from_millis(20));
    let (mut server, _peer, mut output) = raw_server(&clock, options.clone());
    let never = Cancellation::never();
    block_on(async {
        let error = server.read(&never).await.unwrap_err();
        assert!(matches!(error, Error::KeepaliveTimeout), "{error:?}");
        let bytes = drain(&mut output).await;
        assert_eq!(&bytes[..2], [0x89, 0]);
        assert_eq!(&bytes[2..6], [0x88, bytes[3], 0x03, 0xf3]);
    });
    // Answered, it keeps the connection.
    let (mut client, mut server) = connected(&clock, options);
    block_on(async {
        let (server_read, _) = zip(server.read(&never), async {
            assert_eq!(client.read(&never).await.unwrap(), Message::Ping(b""));
            // Answered with this flush, then quiet for longer than the pong
            // timeout would allow without it.
            client.flush(&never).await.unwrap();
            clock_sleep(Duration::from_millis(30));
            client
                .send(&Message::Text("late".into()), &never)
                .await
                .unwrap();
        })
        .await;
        assert_eq!(server_read.unwrap(), Message::Pong(b""));
        assert_eq!(text(server.read(&never).await.unwrap()), "late");
    });
}

fn clock_sleep(duration: Duration) {
    std::thread::sleep(duration);
}

#[test]
fn cancelled_reads_lose_nothing() {
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, _output) = raw_server(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        let cancelled = Cancellation::new();
        cancelled.cancel();
        let error = server.read(&cancelled).await.unwrap_err();
        assert!(matches!(error, Error::Cancelled), "{error:?}");
        assert!(!server.is_closed());
        peer.write_all(&masked(0x1, b"kept"), &never).await.unwrap();
        assert_eq!(text(server.read(&never).await.unwrap()), "kept");
    });
}

#[test]
fn errors_describe_themselves() {
    for error in [
        Error::Abnormal,
        Error::Closed,
        Error::CloseTimeout,
        Error::KeepaliveTimeout,
        Error::Cancelled,
        Error::Clock(std::io::Error::other("clock")),
    ] {
        assert!(!error.to_string().is_empty());
        let _ = std::error::Error::source(&error);
    }
    let clock = NativeScheduler::new().unwrap();
    let (client, _) = connected(&clock, options());
    assert!(format!("{client:?}").contains("Client"));
}

#[test]
fn a_pong_owed_leaves_before_the_close() {
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, mut output) = raw_server(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        peer.write_all(&masked(0x9, b"x"), &never).await.unwrap();
        assert_eq!(server.read(&never).await.unwrap(), Message::Ping(b"x"));
        let (closed, ()) = zip(server.close(CloseCode::NORMAL, "", &never), async {
            peer.write_all(&masked(0x8, &[0x03, 0xe8]), &never)
                .await
                .unwrap();
        })
        .await;
        closed.unwrap();
        let bytes = drain(&mut output).await;
        assert_eq!(bytes, [0x8a, 1, b'x', 0x88, 2, 0x03, 0xe8]);
    });
}

// The server's side of a client's closing handshake: read the client's
// close, answer it, then `after`.
async fn answer_close(
    peer: &mut BodyWriter,
    output: &mut BodyReader,
    after: impl AsyncFnOnce(&mut BodyWriter),
) {
    let never = Cancellation::never();
    let mut buffer = BufferList::new();
    // The client's masked close with its code.
    while buffer.len() < 8 {
        output.read(&mut buffer, usize::MAX, &never).await.unwrap();
    }
    assert_eq!(buffer.front().unwrap()[0], 0x88);
    peer.write_all(&[0x88, 0], &never).await.unwrap();
    // The client reads the close before what follows.
    for _ in 0..4 {
        yield_now().await;
    }
    after(peer).await;
}

#[test]
fn a_client_session_masks_its_frames_over_any_stream() {
    // A client's session over a pair of bodies, as over an extended
    // CONNECT's stream on HTTP/2 or HTTP/3, which RFC 8441 and RFC 9220 run
    // RFC 6455 over unchanged, masks every frame it sends, as over HTTP/1.
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (mut client, _peer, mut output) = raw_client(&clock, options());
    let binary: Vec<u8> = (0..200).map(|index| index as u8).collect();
    block_on(async {
        client
            .send(&Message::Text("hello".into()), &never)
            .await
            .unwrap();
        client
            .send(&Message::Binary((&binary[..]).into()), &never)
            .await
            .unwrap();
        let mut buffer = BufferList::new();
        while buffer.len() < 11 + 208 {
            output.read(&mut buffer, usize::MAX, &never).await.unwrap();
        }
        let wire: Vec<u8> = buffer.segments().flatten().copied().collect();
        // Each frame: its opcode, the mask bit with its length, its key,
        // and its payload masked with the key.
        let mut rest = &wire[..];
        for (opcode, payload) in [(0x81, &b"hello"[..]), (0x82, &binary[..])] {
            assert_eq!(rest[0], opcode);
            assert_eq!(rest[1] & 0x80, 0x80, "the mask bit");
            let (length, header) = match rest[1] & 0x7f {
                126 => (usize::from(u16::from_be_bytes([rest[2], rest[3]])), 4),
                length => (usize::from(length), 2),
            };
            assert_eq!(length, payload.len());
            let key = [
                rest[header],
                rest[header + 1],
                rest[header + 2],
                rest[header + 3],
            ];
            let masked = &rest[header + 4..header + 4 + length];
            let unmasked: Vec<u8> = masked
                .iter()
                .enumerate()
                .map(|(index, byte)| byte ^ key[index % 4])
                .collect();
            assert_eq!(unmasked, payload);
            rest = &rest[header + 4 + length..];
        }
        assert!(rest.is_empty());
    });
}

#[test]
fn a_client_close_waits_for_the_servers_end() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    block_on(async {
        // What arrives after the close is discarded, until the end.
        let (mut client, mut peer, mut output) = raw_client(&clock, options());
        let (closed, ()) = zip(
            client.close(CloseCode::NORMAL, "", &never),
            answer_close(&mut peer, &mut output, async |peer| {
                peer.write_all(b"after", &never).await.unwrap();
                for _ in 0..4 {
                    yield_now().await;
                }
                peer.close_write(None);
            }),
        )
        .await;
        closed.unwrap();
        assert!(client.is_closed());

        // An input that fails meanwhile fails the close.
        let (mut client, mut peer, mut output) = raw_client(&clock, options());
        let (closed, ()) = zip(
            client.close(CloseCode::NORMAL, "", &never),
            answer_close(&mut peer, &mut output, async |peer| peer.abort()),
        )
        .await;
        assert!(matches!(closed, Err(Error::Input(_))), "{closed:?}");

        // A server that never ends its side times the close out, its
        // output already ended.
        let (mut client, mut peer, mut output) = raw_client(&clock, options());
        let (closed, ()) = zip(
            client.close(CloseCode::NORMAL, "", &never),
            answer_close(&mut peer, &mut output, async |_| {}),
        )
        .await;
        assert!(matches!(closed, Err(Error::CloseTimeout)), "{closed:?}");
        assert!(drain(&mut output).await.is_empty());
    });
}

#[test]
fn a_violation_with_a_failed_output_still_fails_the_connection() {
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, output) = raw_server(&clock, options());
    let never = Cancellation::never();
    drop(output);
    block_on(async {
        peer.write_all(&[0x81, 1, b'x'], &never).await.unwrap();
        let error = server.read(&never).await.unwrap_err();
        assert!(matches!(error, Error::Protocol(_)), "{error:?}");
        assert!(server.is_closed());
    });
}

#[test]
fn failed_flushes_fail_the_session() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    block_on(async {
        let (input, _peer) = BodyReader::bounded(LIMIT, 64);
        let output = Flaky {
            always: true,
            ended: false,
        };
        let mut server = WebSocket::new(Role::Server, input, output, &clock, options());
        let error = server.flush(&never).await.unwrap_err();
        assert!(matches!(error, Error::Output(_)), "{error:?}");
        assert_eq!(error.to_string(), "WebSocket output failed");
        assert!(server.is_closed());

        // Once the output has ended, after the peer's close was answered.
        let (input, mut peer) = BodyReader::bounded(LIMIT, 64);
        let output = Flaky {
            always: false,
            ended: false,
        };
        let mut server = WebSocket::new(Role::Server, input, output, &clock, options());
        peer.write_all(&masked(0x8, b""), &never).await.unwrap();
        let error = server.read(&never).await.unwrap_err();
        assert!(matches!(error, Error::Output(_)), "{error:?}");
        assert!(server.is_closed());
    });
}

#[test]
fn a_cancelled_write_leaves_the_session_open() {
    let clock = NativeScheduler::new().unwrap();
    let (input, _peer) = BodyReader::bounded(LIMIT, 64);
    let output = Flaky {
        always: false,
        ended: false,
    };
    let mut server = WebSocket::new(Role::Server, input, output, &clock, options());
    let cancelled = Cancellation::new();
    cancelled.cancel();
    block_on(async {
        let error = server
            .send(&Message::Text("x".into()), &cancelled)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Cancelled), "{error:?}");
        assert!(!server.is_closed());
        server.flush(&Cancellation::never()).await.unwrap();
    });
}

#[test]
fn keepalive_timers_report_their_failure_and_cancellation() {
    let mut options = options();
    options.keepalive_interval = Some(Duration::from_millis(20));
    let never = Cancellation::never();
    block_on(async {
        // A clock that fails.
        let (input, _peer) = BodyReader::bounded(LIMIT, 64);
        let (_output, writer) = BodyReader::bounded(LIMIT, 64);
        let mut server = WebSocket::new(Role::Server, input, writer, &Broken, options.clone());
        let error = server.read(&never).await.unwrap_err();
        assert!(matches!(error, Error::Clock(_)), "{error:?}");

        // Cancellation observed by the timer, not by an input that waits on.
        let clock = NativeScheduler::new().unwrap();
        let (_output, writer) = BodyReader::bounded(LIMIT, 64);
        let mut server = WebSocket::new(Role::Server, Deaf, writer, &clock, options);
        let cancellation = Cancellation::new();
        let (read, _) = zip(server.read(&cancellation), async { cancellation.cancel() }).await;
        assert!(matches!(read, Err(Error::Cancelled)), "{read:?}");
    });
}

#[test]
fn a_failed_output_fails_whatever_writes() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let failed = |result: Result<(), Error>| matches!(result, Err(Error::Output(_)));
    block_on(async {
        // Answering a ping, before the next read continues.
        let (mut server, mut peer, output) = raw_server(&clock, options());
        drop(output);
        let mut frames = masked(0x9, b"x");
        frames.extend(masked(0x1, b"y"));
        peer.write_all(&frames, &never).await.unwrap();
        assert_eq!(server.read(&never).await.unwrap(), Message::Ping(b"x"));
        assert!(failed(server.read(&never).await.map(drop)));

        // Answering a close.
        let (mut server, mut peer, output) = raw_server(&clock, options());
        drop(output);
        peer.write_all(&masked(0x8, b""), &never).await.unwrap();
        assert!(failed(server.read(&never).await.map(drop)));

        // Starting one.
        let (mut server, _peer, output) = raw_server(&clock, options());
        drop(output);
        assert!(failed(server.close(CloseCode::NORMAL, "", &never).await));

        // Handing over a full queue.
        let (mut server, _peer, output) = raw_server(&clock, options());
        drop(output);
        let payload = vec![0; 70_000];
        assert!(failed(
            server
                .write(&Message::Binary((&payload[..]).into()), &never)
                .await
        ));

        // Keepalive's ping.
        let mut keepalive = options();
        keepalive.keepalive_interval = Some(Duration::from_millis(10));
        let (mut server, _peer, output) = raw_server(&clock, keepalive);
        drop(output);
        assert!(failed(server.read(&never).await.map(drop)));
    });
}

#[test]
fn a_failed_input_fails_the_close() {
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, _output) = raw_server(&clock, options());
    let never = Cancellation::never();
    block_on(async {
        let (closed, ()) = zip(server.close(CloseCode::NORMAL, "", &never), async {
            peer.abort()
        })
        .await;
        assert!(matches!(closed, Err(Error::Input(_))), "{closed:?}");
    });
}
