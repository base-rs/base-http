// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A session run full duplex over a pair of bodies: reads continuing while
//! sends wait, pings answered ahead of queued data and between fragments,
//! the queue's bound, flushes, the closing handshake from either side,
//! failures, keepalive, cancellation and waits from another task.
use std::time::Duration;

use base_http::body::{BodyReader, BodyWriter, BufferList, ReadableBody, WritableBody};
use base_http_websocket::{
    Error, Options, WebSocket,
    wire::{CloseCode, Message, MessageKind, OwnedMessage, Role},
};
use base_scheduler::Cancellation;
use base_scheduler_native::NativeScheduler;
use futures_lite::future::{block_on, poll_once, yield_now, zip};

type Session<'c> = WebSocket<'c, BodyReader, BodyWriter, NativeScheduler>;

const LIMIT: usize = 1 << 20;

fn options() -> Options {
    let mut options = Options::default();
    options.close_timeout = Duration::from_millis(200);
    options
}

// A client and a server session over two bodies, one each way, each holding
// at most `limit` bytes.
fn connected(
    clock: &NativeScheduler,
    options: Options,
    limit: usize,
) -> (Session<'_>, Session<'_>) {
    let (to_client, from_server) = BodyReader::bounded(limit, 64);
    let (to_server, from_client) = BodyReader::bounded(limit, 64);
    let client = WebSocket::new(Role::Client, to_client, from_client, clock, options.clone());
    let server = WebSocket::new(Role::Server, to_server, from_server, clock, options);
    (client, server)
}

// A server session whose peer is the test: what it writes to the returned
// writer is the session's input, and what the session writes is read from
// the returned reader, each holding at most `limit` bytes.
fn raw_server(
    clock: &NativeScheduler,
    options: Options,
    limit: usize,
) -> (Session<'_>, BodyWriter, BodyReader) {
    let (input, peer) = BodyReader::bounded(LIMIT, 64);
    let (output, writer) = BodyReader::bounded(limit, 64);
    let server = WebSocket::new(Role::Server, input, writer, clock, options);
    (server, peer, output)
}

// A client's frame, masked with a zero key so that the payload reads as it is.
fn masked(opcode: u8, payload: &[u8]) -> Vec<u8> {
    assert!(payload.len() < 126);
    let mut frame = vec![0x80 | opcode, 0x80 | payload.len() as u8, 0, 0, 0, 0];
    frame.extend(payload);
    frame
}

async fn give(peer: &mut BodyWriter, bytes: &[u8]) {
    let mut buffer = BufferList::new();
    buffer.extend(bytes);
    peer.write(&mut buffer, None, &Cancellation::never())
        .await
        .unwrap();
}

// Read exactly `n` bytes of what the session wrote.
async fn take(output: &mut BodyReader, n: usize) -> Vec<u8> {
    let mut buffer = BufferList::new();
    while buffer.len() < n {
        let wanted = n - buffer.len();
        let read = output
            .read(&mut buffer, wanted, &Cancellation::never())
            .await
            .unwrap();
        assert!(!read.is_end(), "ended after {} bytes", buffer.len());
    }
    bytes(&buffer)
}

// All of a list's segments, in order.
fn bytes(buffer: &BufferList) -> Vec<u8> {
    buffer.segments().flatten().copied().collect()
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
            return bytes(&buffer);
        }
    }
}

// Echo every data message until the peer's close.
async fn echo(websocket: &mut Session<'_>, cancellation: &Cancellation) -> Result<usize, Error> {
    websocket
        .duplex(
            async |reader, sender| {
                let mut echoed = 0;
                loop {
                    match reader.read(cancellation).await? {
                        message @ (Message::Text(_) | Message::Binary(_)) => {
                            let owned = message.into_owned();
                            sender.send(&owned, cancellation).await?;
                            echoed += 1;
                        }
                        Message::Close(_) => return Ok(echoed),
                        _ => {}
                    }
                }
            },
            cancellation,
        )
        .await
}

#[test]
fn a_duplex_session_echoes_messages_and_fragments() {
    let clock = NativeScheduler::new().unwrap();
    let (mut client, mut server) = connected(&clock, options(), LIMIT);
    let never = Cancellation::never();
    let (echoed, ()) = block_on(zip(echo(&mut server, &never), async {
        client
            .send(&Message::Text("hi".into()), &never)
            .await
            .unwrap();
        assert_eq!(
            client.read(&never).await.unwrap(),
            Message::Text("hi".into())
        );
        client
            .write_fragment(MessageKind::Binary, b"ab", false, &never)
            .await
            .unwrap();
        client
            .write_fragment(MessageKind::Binary, b"cd", true, &never)
            .await
            .unwrap();
        client.flush(&never).await.unwrap();
        assert_eq!(
            client.read(&never).await.unwrap(),
            Message::Binary((&b"abcd"[..]).into())
        );
        client.close(CloseCode::NORMAL, "", &never).await.unwrap();
    }));
    assert_eq!(echoed.unwrap(), 2);
    assert!(server.is_closed());
    assert!(matches!(
        block_on(server.duplex(async |_, _| Ok(()), &never)),
        Err(Error::Closed)
    ));
}

// Send `total` bytes in messages of `size` while reading as much, each side
// a duplex run, over bodies holding far less than either sends.
async fn exchange(websocket: &mut Session<'_>, total: usize, size: usize) -> usize {
    let never = Cancellation::never();
    websocket
        .duplex(
            async |reader, sender| {
                let sending = async {
                    let payload = vec![7; size];
                    for _ in 0..total / size {
                        sender
                            .write(&Message::Binary((&payload[..]).into()), &never)
                            .await?;
                    }
                    sender.flush(&never).await
                };
                let reading = async {
                    let mut received = 0;
                    while received < total / size * size {
                        match reader.read(&never).await? {
                            Message::Binary(payload) => received += payload.as_bytes().len(),
                            other => panic!("{other:?}"),
                        }
                    }
                    Ok::<_, Error>(received)
                };
                let (sent, received) = zip(sending, reading).await;
                sent?;
                received
            },
            &never,
        )
        .await
        .unwrap()
}

#[test]
fn both_sides_send_8_mib_while_reading() {
    const TOTAL: usize = 8 << 20;
    let clock = NativeScheduler::new().unwrap();
    // Each way holds 64 KiB: unsplit, both would wait to write forever.
    let (mut client, mut server) = connected(&clock, options(), 64 << 10);
    for size in [100, 16 << 10, 1 << 20] {
        let (to_server, to_client) = block_on(zip(
            exchange(&mut client, TOTAL, size),
            exchange(&mut server, TOTAL, size),
        ));
        assert_eq!(
            (to_server, to_client),
            (TOTAL / size * size, TOTAL / size * size)
        );
    }
    let never = Cancellation::never();
    block_on(zip(
        async { client.close(CloseCode::NORMAL, "", &never).await.unwrap() },
        async {
            assert!(matches!(server.read(&never).await, Ok(Message::Close(_))));
        },
    ));
}

#[test]
fn a_server_whose_peer_stops_reading_still_receives_and_answers_pings() {
    let clock = NativeScheduler::new().unwrap();
    // The output holds 4 KiB, which the peer never reads until the end.
    let (mut server, mut peer, mut output) = raw_server(&clock, options(), 4 << 10);
    let never = Cancellation::never();
    let received = block_on(zip(
        server.duplex(
            async |reader, sender| {
                let sending = async {
                    let payload = [1; 1000];
                    // The queue fills behind the full output, and the send
                    // waits.
                    loop {
                        if let Err(error) = sender
                            .write(&Message::Binary((&payload[..]).into()), &never)
                            .await
                        {
                            return error;
                        }
                    }
                };
                let reading = async {
                    let mut texts = Vec::new();
                    loop {
                        match reader.read(&never).await {
                            Ok(Message::Text(text)) => texts.push(text.as_str().to_owned()),
                            Ok(Message::Close(_)) => return texts,
                            Ok(_) => {}
                            Err(error) => panic!("{error}"),
                        }
                    }
                };
                let (error, texts) = zip(sending, reading).await;
                assert!(matches!(error, Error::Closed));
                Ok(texts)
            },
            &never,
        ),
        async {
            for text in ["one", "two"] {
                give(&mut peer, &masked(1, text.as_bytes())).await;
            }
            give(&mut peer, &masked(9, b"ping")).await;
            // The pong leaves once the output takes the frame it was
            // writing, ahead of the queue, which is full.
            let pong = [0x8a, 4, b'p', b'i', b'n', b'g'];
            let mut written = Vec::new();
            let at = loop {
                written.extend(take(&mut output, 1).await);
                if written.ends_with(&pong) {
                    break written.len();
                }
            };
            // The writer's batch when the ping arrived was the queue it had
            // taken, 32 frames; the queue behind it waits for the pong.
            assert_eq!(at, 32 * 1004 + pong.len());
            // The peer's close is answered after the queue.
            give(&mut peer, &masked(8, &1000u16.to_be_bytes())).await;
            written.extend(drain(&mut output).await);
            (written, at)
        },
    ));
    let (written, at) = received.1;
    let received = received.0.unwrap();
    assert!(written.ends_with(&[0x88, 2, 0x03, 0xe8]));
    assert!(written.len() > at + 32 * 1000);
    assert_eq!(received, ["one", "two"]);
}

#[test]
fn an_idle_writer_answers_pings_and_pings_between_fragments() {
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, mut output) = raw_server(&clock, options(), LIMIT);
    let never = Cancellation::never();
    block_on(zip(
        server.duplex(
            async |reader, sender| {
                // Idle: only the reader runs.
                assert_eq!(reader.read(&never).await?, Message::Ping(b"a"));
                sender
                    .write_fragment(MessageKind::Text, b"x", false, &never)
                    .await?;
                sender.flush(&never).await?;
                assert_eq!(reader.read(&never).await?, Message::Ping(b"b"));
                assert_eq!(reader.read(&never).await?, Message::Pong(b""));
                sender
                    .write_fragment(MessageKind::Text, b"y", true, &never)
                    .await?;
                sender.flush(&never).await
            },
            &never,
        ),
        async {
            give(&mut peer, &masked(9, b"a")).await;
            assert_eq!(take(&mut output, 3).await, [0x8a, 1, b'a']);
            assert_eq!(take(&mut output, 3).await, [0x01, 1, b'x']);
            give(&mut peer, &masked(9, b"b")).await;
            assert_eq!(take(&mut output, 3).await, [0x8a, 1, b'b']);
            give(&mut peer, &masked(10, b"")).await;
            assert_eq!(take(&mut output, 3).await, [0x80, 1, b'y']);
        },
    ))
    .0
    .unwrap();
    assert!(!server.is_closed());
}

#[test]
fn the_queue_holds_32_frames_or_64_kib() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    // An output that holds one byte until the test reads it.
    let (mut server, _peer, mut output) = raw_server(&clock, options(), 1);
    block_on(server.duplex(
        async |_, sender| {
            let small = Message::Binary((&[0; 10][..]).into());
            // The queue takes 32 frames; once the run polls its writer,
            // which takes them all, and the output its first byte, 32 more.
            for expected in [32, 32] {
                let mut accepted = 0;
                while poll_once(sender.write(&small, &never)).await.is_some() {
                    accepted += 1;
                }
                assert_eq!(accepted, expected);
                yield_now().await;
            }
            // Once the first 32 are written, the writer takes the queue.
            assert_eq!(take(&mut output, 32 * 12).await.len(), 32 * 12);
            assert!(poll_once(sender.write(&small, &never)).await.is_some());
            // What the run queued leaves before it returns.
            assert_eq!(take(&mut output, 33 * 12).await.len(), 33 * 12);
            Ok(())
        },
        &never,
    ))
    .unwrap();
    // A frame larger than 64 KiB is accepted alone.
    let (mut server, _peer, mut output) = raw_server(&clock, options(), 1);
    let large = OwnedMessage::binary(vec![0; 100_000]);
    block_on(zip(
        server.duplex(
            async |_, sender| {
                sender.write(&large, &never).await?;
                sender.write(&large, &never).await?;
                assert!(poll_once(sender.write(&large, &never)).await.is_none());
                Ok(())
            },
            &never,
        ),
        async {
            assert_eq!(take(&mut output, 2 * 100_010).await.len(), 2 * 100_010);
        },
    ))
    .0
    .unwrap();
}

#[test]
fn either_side_closes_a_duplex_session() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    // The server's sender closes; its reader reads on until the peer's.
    let (mut client, mut server) = connected(&clock, options(), LIMIT);
    let (closed, ()) = block_on(zip(
        server.duplex(
            async |reader, sender| {
                sender.write(&Message::Text("last".into()), &never).await?;
                sender.close(CloseCode::GOING_AWAY, "bye", &never).await?;
                assert!(matches!(
                    sender.write(&Message::Text("late".into()), &never).await,
                    Err(Error::Closed)
                ));
                assert!(matches!(
                    sender.close(CloseCode::NORMAL, "", &never).await,
                    Err(Error::Closed)
                ));
                loop {
                    if let Message::Close(frame) = reader.read(&never).await? {
                        return Ok(frame.map(|frame| frame.code));
                    }
                }
            },
            &never,
        ),
        async {
            assert_eq!(
                client.read(&never).await.unwrap(),
                Message::Text("last".into())
            );
            match client.read(&never).await.unwrap() {
                Message::Close(Some(frame)) => {
                    assert_eq!(frame.code, CloseCode::GOING_AWAY);
                    assert_eq!(frame.reason, "bye");
                }
                other => panic!("{other:?}"),
            }
        },
    ));
    assert_eq!(closed.unwrap(), Some(CloseCode::GOING_AWAY));
    assert!(server.is_closed());
    // The client's sender closes and its run finishes the handshake, then
    // waits for the server to end its side.
    let (mut client, mut server) = connected(&clock, options(), LIMIT);
    let (closed, ()) = block_on(zip(
        client.duplex(
            async |reader, sender| {
                sender.close(CloseCode::NORMAL, "", &never).await?;
                assert!(matches!(reader.read(&never).await?, Message::Close(_)));
                assert!(matches!(reader.read(&never).await, Err(Error::Closed)));
                Ok(())
            },
            &never,
        ),
        async {
            // Answered, the server ends its side, which the client's run
            // waits for.
            assert!(matches!(server.read(&never).await, Ok(Message::Close(_))));
        },
    ));
    closed.unwrap();
    assert!(client.is_closed());
}

#[test]
fn a_run_that_returns_after_its_close_leaves_the_handshake_to_finish() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (mut client, mut server) = connected(&clock, options(), LIMIT);
    block_on(zip(
        async {
            server
                .duplex(
                    async |_, sender| sender.close(CloseCode::NORMAL, "", &never).await,
                    &never,
                )
                .await
                .unwrap();
            assert!(!server.is_closed());
            // Unsplit, the session waits for the peer's close.
            server.close(CloseCode::NORMAL, "", &never).await.unwrap();
            assert!(server.is_closed());
        },
        async {
            assert!(matches!(client.read(&never).await, Ok(Message::Close(_))));
        },
    ));
}

#[test]
fn a_run_that_returns_open_leaves_the_session_open() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (mut client, mut server) = connected(&clock, options(), LIMIT);
    block_on(zip(
        async {
            // What the run queued and the pong it owed leave before it
            // returns, or after it, unsplit.
            server
                .duplex(
                    async |reader, sender| {
                        assert_eq!(reader.read(&never).await?, Message::Ping(b"p"));
                        sender.write(&Message::Text("a".into()), &never).await
                    },
                    &never,
                )
                .await
                .unwrap();
            server
                .send(&Message::Text("b".into()), &never)
                .await
                .unwrap();
            assert!(matches!(server.read(&never).await, Ok(Message::Close(_))));
        },
        async {
            client.send(&Message::Ping(b"p"), &never).await.unwrap();
            assert_eq!(client.read(&never).await.unwrap(), Message::Pong(b"p"));
            assert_eq!(
                client.read(&never).await.unwrap(),
                Message::Text("a".into())
            );
            assert_eq!(
                client.read(&never).await.unwrap(),
                Message::Text("b".into())
            );
            client.close(CloseCode::NORMAL, "", &never).await.unwrap();
        },
    ));
}

#[test]
fn a_violation_fails_a_duplex_session_at_once() {
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, mut output) = raw_server(&clock, options(), LIMIT);
    let never = Cancellation::never();
    block_on(zip(
        async {
            let failed = server
                .duplex(
                    async |reader, sender| {
                        sender
                            .write(&Message::Text("queued".into()), &never)
                            .await?;
                        reader.read(&never).await.map(|_| ())
                    },
                    &never,
                )
                .await;
            match failed {
                Err(Error::Protocol(error)) => assert_eq!(error.code(), CloseCode::PROTOCOL_ERROR),
                other => panic!("{other:?}"),
            }
        },
        async {
            // Unmasked, from a client.
            give(&mut peer, &[0x81, 1, b'x']).await;
            let written = drain(&mut output).await;
            // The text the writer had taken, then the close for 1002.
            let (text, close) = written.split_at(8);
            assert_eq!(text, b"\x81\x06queued");
            assert_eq!(close[0], 0x88);
            assert_eq!(&close[2..4], [0x03, 0xea]);
            assert_eq!(close.len(), 2 + usize::from(close[1]));
        },
    ));
    assert!(server.is_closed());
}

// A client session whose peer is the test, as `raw_server`.
fn raw_client(
    clock: &NativeScheduler,
    options: Options,
    limit: usize,
) -> (Session<'_>, BodyWriter, BodyReader) {
    let (input, peer) = BodyReader::bounded(LIMIT, 64);
    let (output, writer) = BodyReader::bounded(limit, 64);
    let client = WebSocket::new(Role::Client, input, writer, clock, options);
    (client, peer, output)
}

#[test]
fn keepalive_pings_from_a_duplex_reader_and_fails_without_a_pong() {
    let clock = NativeScheduler::new().unwrap();
    let mut options = options();
    options.keepalive_interval = Some(Duration::from_millis(20));
    options.pong_timeout = Some(Duration::from_millis(20));
    let (mut server, _peer, mut output) = raw_server(&clock, options, LIMIT);
    let never = Cancellation::never();
    let (failed, written) = block_on(zip(
        server.duplex(
            async |reader, _| reader.read(&never).await.map(|_| ()),
            &never,
        ),
        drain(&mut output),
    ));
    assert!(matches!(failed, Err(Error::KeepaliveTimeout)));
    // The ping, then the close for 1011.
    assert_eq!(&written[..2], [0x89, 0]);
    assert_eq!(&written[2..3], [0x88]);
    assert_eq!(&written[4..6], [0x03, 0xf3]);
    assert!(server.is_closed());
}

#[test]
fn an_input_that_ends_or_fails_ends_a_duplex_session_without_a_close() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    for fails in [false, true] {
        let (mut server, mut peer, mut output) = raw_server(&clock, options(), LIMIT);
        if fails {
            drop(peer);
        } else {
            peer.close_write(None);
        }
        let ended = block_on(server.duplex(
            async |reader, sender| {
                sender
                    .write(&Message::Text("discarded".into()), &never)
                    .await?;
                let read = reader.read(&never).await.map(|_| ());
                // Nothing more is sent or read.
                assert!(matches!(sender.flush(&never).await, Err(Error::Closed)));
                assert!(matches!(reader.read(&never).await, Err(Error::Closed)));
                read
            },
            &never,
        ));
        if fails {
            assert!(matches!(ended, Err(Error::Input(_))));
        } else {
            assert!(matches!(ended, Err(Error::Abnormal)));
        }
        assert!(server.is_closed());
        // The output was aborted, with nothing of the queue written.
        let mut buffer = BufferList::new();
        assert!(block_on(output.read(&mut buffer, usize::MAX, &never)).is_err());
    }
}

// An output that fails one way: its writes, its flushes, the write that
// ends it, or the flush after that.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Fault {
    Write,
    Flush,
    End,
    EndFlush,
}

struct Faulty {
    fault: Fault,
    ended: bool,
}

impl Faulty {
    fn new(fault: Fault) -> Self {
        Self {
            fault,
            ended: false,
        }
    }
}

impl WritableBody for Faulty {
    type Error = std::io::Error;

    async fn write(
        &mut self,
        buffer: &mut BufferList,
        end: Option<base_http::body::End>,
        _: &Cancellation,
    ) -> std::io::Result<()> {
        if self.fault == Fault::Write || (self.fault == Fault::End && end.is_some()) {
            return Err(std::io::Error::other("write failed"));
        }
        buffer.clear();
        self.ended |= end.is_some();
        Ok(())
    }

    async fn flush(&mut self, _: &Cancellation) -> std::io::Result<()> {
        if self.fault == Fault::Flush || (self.fault == Fault::EndFlush && self.ended) {
            return Err(std::io::Error::other("flush failed"));
        }
        Ok(())
    }

    fn close_write(&mut self, _: Option<std::io::Error>) {}

    fn abort(&mut self) {}
}

#[test]
fn a_failed_output_fails_the_run_and_what_waits_on_it() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (input, mut peer) = BodyReader::bounded(LIMIT, 64);
    let mut server = WebSocket::new(
        Role::Server,
        input,
        Faulty::new(Fault::Write),
        &clock,
        options(),
    );
    let (failed, ()) = block_on(zip(
        server.duplex(
            async |reader, sender| {
                let (read, sent) = zip(reader.read(&never), async {
                    let sent = sender.send(&Message::Text("x".into()), &never).await;
                    assert!(matches!(sent, Err(Error::Closed)));
                    assert!(matches!(
                        sender.write(&Message::Text("y".into()), &never).await,
                        Err(Error::Closed)
                    ));
                })
                .await;
                // A violation arriving after the failure fails nothing more.
                let () = sent;
                assert!(matches!(read, Err(Error::Protocol(_))));
                Ok(())
            },
            &never,
        ),
        async {
            yield_now().await;
            give(&mut peer, &[0x81, 1, b'x']).await;
        },
    ));
    assert!(matches!(failed, Err(Error::Output(_))));
    assert!(server.is_closed());
}

#[test]
fn a_run_cancelled_while_its_writer_writes_ends_the_session() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (mut server, _peer, _output) = raw_server(&clock, options(), LIMIT);
    let cancellation = Cancellation::new();
    let ended = block_on(server.duplex(
        async |_, sender| {
            sender.write(&Message::Text("x".into()), &never).await?;
            cancellation.cancel();
            sender.flush(&never).await
        },
        &cancellation,
    ));
    assert!(matches!(ended, Err(Error::Cancelled)));
    assert!(server.is_closed());
}

#[test]
fn a_run_dropped_within_a_frame_ends_the_session_and_one_dropped_idle_does_not() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    // The output holds one byte, so the writer stays within its frame.
    let (mut server, _peer, _output) = raw_server(&clock, options(), 1);
    {
        let run = server.duplex(
            async |_, sender| {
                sender.send(&Message::Text("x".into()), &never).await?;
                Ok(())
            },
            &never,
        );
        assert!(block_on(poll_once(run)).is_none());
    }
    assert!(server.is_closed());
    // Dropped while its writer waits for frames, the session keeps what was
    // queued, and sends it unsplit.
    let (mut server, _peer, mut output) = raw_server(&clock, options(), LIMIT);
    {
        let run = server.duplex(
            async |_, _| std::future::pending::<Result<(), Error>>().await,
            &never,
        );
        assert!(block_on(poll_once(run)).is_none());
    }
    assert!(!server.is_closed());
    block_on(server.send(&Message::Text("y".into()), &never)).unwrap();
    assert_eq!(block_on(take(&mut output, 3)), [0x81, 1, b'y']);
}

#[test]
fn a_closing_run_whose_peer_stops_reading_times_out() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (mut server, _peer, _output) = raw_server(&clock, options(), 1);
    let ended = block_on(server.duplex(
        async |_, sender| {
            sender.write(&Message::Text("x".into()), &never).await?;
            // Queued, the close cannot be written: the run returns at once.
            assert!(
                poll_once(sender.close(CloseCode::NORMAL, "", &never))
                    .await
                    .is_none()
            );
            Ok(())
        },
        &never,
    ));
    assert!(matches!(ended, Err(Error::CloseTimeout)));
    assert!(server.is_closed());
}

// A closing run's drain of its queued output whose timer cannot be armed
// ends as one that timed out does, but reports the clock's failure.
#[test]
fn a_closing_run_whose_drain_has_no_timer_reports_the_clock() {
    let clock = crate::support::timer_limited();
    let never = Cancellation::never();
    let _held = crate::support::hold_every_timer(&clock, &never);
    let (mut server, _peer, _output) = raw_server(&clock, options(), 1);
    let ended = block_on(server.duplex(
        async |_, sender| {
            sender.write(&Message::Text("x".into()), &never).await?;
            // Queued, the close cannot be written: the run returns at once.
            assert!(
                poll_once(sender.close(CloseCode::NORMAL, "", &never))
                    .await
                    .is_none()
            );
            Ok(())
        },
        &never,
    ));
    assert!(
        matches!(&ended, Err(Error::Clock(error)) if error.kind() == std::io::ErrorKind::WouldBlock),
        "{ended:?}"
    );
    assert!(server.is_closed());
}

// A client's wait for the server's end whose timer cannot be armed ends as
// one that timed out does, but reports the clock's failure.
#[test]
fn a_client_run_whose_wait_for_the_end_has_no_timer_reports_the_clock() {
    let clock = crate::support::timer_limited();
    let never = Cancellation::never();
    let _held = crate::support::hold_every_timer(&clock, &never);
    let (mut client, mut peer, mut output) = raw_client(&clock, options(), LIMIT);
    let (ended, _peer) = block_on(zip(
        client.duplex(
            async |reader, sender| {
                sender.close(CloseCode::NORMAL, "", &never).await?;
                assert!(matches!(reader.read(&never).await?, Message::Close(_)));
                Ok(())
            },
            &never,
        ),
        async {
            let _ = take(&mut output, 8).await;
            give(&mut peer, &[0x88, 0]).await;
            // Kept until the run is done, so the input never ends.
            peer
        },
    ));
    assert!(
        matches!(&ended, Err(Error::Clock(error)) if error.kind() == std::io::ErrorKind::WouldBlock),
        "{ended:?}"
    );
}

#[test]
fn a_client_run_waits_for_the_server_to_end_within_the_close_timeout() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    for ends in ["never", "fails"] {
        let (mut client, mut peer, mut output) = raw_client(&clock, options(), LIMIT);
        let (ended, _peer) = block_on(zip(
            client.duplex(
                async |reader, sender| {
                    sender.close(CloseCode::NORMAL, "", &never).await?;
                    assert!(matches!(reader.read(&never).await?, Message::Close(_)));
                    Ok(())
                },
                &never,
            ),
            async {
                let _ = take(&mut output, 8).await;
                give(&mut peer, &[0x88, 0]).await;
                if ends == "fails" {
                    for _ in 0..4 {
                        yield_now().await;
                    }
                    drop(peer);
                    return None;
                }
                // Kept until the run is done, so the input never ends.
                Some(peer)
            },
        ));
        match ends {
            "never" => assert!(matches!(ended, Err(Error::CloseTimeout))),
            _ => assert!(matches!(ended, Err(Error::Input(_)))),
        }
    }
}

#[test]
fn after_its_close_a_duplex_session_sends_neither_pongs_nor_a_second_close() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (mut server, mut peer, mut output) = raw_server(&clock, options(), LIMIT);
    let (failed, written) = block_on(zip(
        server.duplex(
            async |reader, sender| {
                sender.close(CloseCode::NORMAL, "", &never).await?;
                assert_eq!(reader.read(&never).await?, Message::Ping(b"p"));
                reader.read(&never).await.map(|_| ())
            },
            &never,
        ),
        async {
            give(&mut peer, &masked(9, b"p")).await;
            // Unmasked, from a client.
            give(&mut peer, &[0x81, 1, b'x']).await;
            drain(&mut output).await
        },
    ));
    assert!(matches!(failed, Err(Error::Protocol(_))));
    assert_eq!(written, [0x88, 2, 0x03, 0xe8]);
}

#[test]
fn a_cancelled_read_or_send_leaves_a_duplex_session_usable() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (mut server, mut peer, mut output) = raw_server(&clock, options(), 1);
    block_on(zip(
        server.duplex(
            async |reader, sender| {
                // A read cancelled while it waits loses nothing.
                let cancellation = Cancellation::new();
                let (read, ()) = zip(reader.read(&cancellation), async {
                    yield_now().await;
                    cancellation.cancel();
                })
                .await;
                assert!(matches!(read, Err(Error::Cancelled)));
                assert_eq!(reader.read(&never).await?, Message::Text("a".into()));
                // Fill the queue behind the one-byte output, and the
                // writer's batch.
                let small = Message::Binary((&[0; 10][..]).into());
                for _ in 0..2 {
                    while poll_once(sender.write(&small, &never)).await.is_some() {}
                    yield_now().await;
                }
                // A send waiting for room, and one cancelled before it
                // waits, queue nothing.
                let cancellation = Cancellation::new();
                let (sent, ()) = zip(sender.write(&small, &cancellation), async {
                    yield_now().await;
                    cancellation.cancel();
                })
                .await;
                assert!(matches!(sent, Err(Error::Cancelled)));
                assert!(matches!(
                    sender.write(&small, &cancellation).await,
                    Err(Error::Cancelled)
                ));
                // As is a flush that would wait.
                assert!(matches!(
                    sender.flush(&cancellation).await,
                    Err(Error::Cancelled)
                ));
                // Then the output takes what was queued.
                let queued = take(&mut output, 64 * 12).await;
                assert_eq!(queued.len(), 64 * 12);
                sender.write(&Message::Text("b".into()), &never).await?;
                // The writer writes as the output takes, so the flush waits
                // for the take; a second flush has nothing to wait for.
                let (flushed, taken) = zip(sender.flush(&never), take(&mut output, 3)).await;
                flushed?;
                assert_eq!(taken, [0x81, 1, b'b']);
                sender.flush(&never).await?;
                Ok(())
            },
            &never,
        ),
        async {
            yield_now().await;
            yield_now().await;
            give(&mut peer, &masked(1, b"a")).await;
        },
    ))
    .0
    .unwrap();
}

// Counts its wakes, as a task other than the run's would.
struct Counting(std::sync::atomic::AtomicUsize);

impl std::task::Wake for Counting {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[test]
fn a_send_waiting_in_another_task_is_woken_when_room_is_made() {
    use std::{
        sync::{Arc, atomic::Ordering},
        task::{Context, Poll, Waker},
    };
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (mut server, _peer, mut output) = raw_server(&clock, options(), 1);
    block_on(server.duplex(
        async |_, sender| {
            let small = Message::Binary((&[0; 10][..]).into());
            while poll_once(sender.write(&small, &never)).await.is_some() {}
            let counting = Arc::new(Counting(0.into()));
            let waker = Waker::from(counting.clone());
            let mut context = Context::from_waker(&waker);
            let mut waiting = std::pin::pin!(sender.write(&small, &never));
            assert!(waiting.as_mut().poll(&mut context).is_pending());
            assert!(waiting.as_mut().poll(&mut context).is_pending());
            assert_eq!(counting.0.load(Ordering::SeqCst), 0);
            // The run's writer makes room, which wakes the other task.
            let _ = take(&mut output, 32 * 12).await;
            assert!(counting.0.load(Ordering::SeqCst) > 0);
            assert!(matches!(
                waiting.as_mut().poll(&mut context),
                Poll::Ready(Ok(()))
            ));
            let _ = take(&mut output, 12).await;
            Ok(())
        },
        &never,
    ))
    .unwrap();
}

// A flush waiting in another task is woken by the writer's flush alone, once
// the batch it waits for was taken before.
#[test]
fn a_flush_waiting_in_another_task_is_woken_when_the_writer_flushes() {
    use std::{
        sync::{Arc, atomic::Ordering},
        task::{Context, Poll, Waker},
    };
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (mut server, _peer, mut output) = raw_server(&clock, options(), 1);
    block_on(server.duplex(
        async |_, sender| {
            let counting = Arc::new(Counting(0.into()));
            let waker = Waker::from(counting.clone());
            let mut context = Context::from_waker(&waker);
            sender
                .write(&Message::Binary((&[0; 10][..]).into()), &never)
                .await?;
            let mut waiting = std::pin::pin!(sender.flush(&never));
            assert!(waiting.as_mut().poll(&mut context).is_pending());
            // The writer takes the batch and waits for room in the output.
            yield_now().await;
            yield_now().await;
            assert!(waiting.as_mut().poll(&mut context).is_pending());
            let before = counting.0.load(Ordering::SeqCst);
            take(&mut output, 12).await;
            for _ in 0..4 {
                yield_now().await;
            }
            // Only the count flushed has changed since.
            assert!(counting.0.load(Ordering::SeqCst) > before);
            assert!(matches!(
                waiting.as_mut().poll(&mut context),
                Poll::Ready(Ok(()))
            ));
            Ok(())
        },
        &never,
    ))
    .unwrap();
}

#[test]
fn a_sender_frames_buffers_and_describes_itself() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    for role in [Role::Server, Role::Client] {
        let (mut websocket, _peer, mut output) = match role {
            Role::Server => raw_server(&clock, options(), LIMIT),
            Role::Client => raw_client(&clock, options(), LIMIT),
        };
        let written = block_on(zip(
            websocket.duplex(
                async |reader, sender| {
                    assert_eq!(sender.role(), role);
                    assert!(format!("{sender:?}").contains("Sender"));
                    assert!(format!("{reader:?}").contains("Reader"));
                    for length in [3, 2000] {
                        let mut buffer = sender.buffer(length);
                        buffer.tail_mut()[..length].fill(b'z');
                        buffer.filled(length);
                        sender
                            .write_buffer(MessageKind::Binary, buffer, &never)
                            .await?;
                    }
                    sender.flush(&never).await
                },
                &never,
            ),
            take(
                &mut output,
                2 + 3 + 4 + 2000 + if role == Role::Client { 8 } else { 0 },
            ),
        ));
        written.0.unwrap();
        let bytes = written.1;
        assert_eq!(bytes[0], 0x82);
        if role == Role::Server {
            assert_eq!(&bytes[..5], [0x82, 3, b'z', b'z', b'z']);
            assert_eq!(&bytes[5..9], [0x82, 126, 0x07, 0xd0]);
            assert!(bytes[9..].iter().all(|&byte| byte == b'z'));
        }
    }
}

#[test]
fn a_failed_flush_or_end_fails_the_run() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    for fault in [Fault::Flush, Fault::End, Fault::EndFlush] {
        let (input, mut peer) = BodyReader::bounded(LIMIT, 64);
        let mut server = WebSocket::new(Role::Server, input, Faulty::new(fault), &clock, options());
        let (failed, ()) = block_on(zip(
            server.duplex(
                async |reader, sender| {
                    if fault == Fault::Flush {
                        return sender.send(&Message::Text("x".into()), &never).await;
                    }
                    assert!(matches!(reader.read(&never).await?, Message::Close(_)));
                    // Nothing can be sent once the peer's close arrived.
                    assert!(matches!(
                        sender.send(&Message::Text("x".into()), &never).await,
                        Err(Error::Closed)
                    ));
                    Ok(())
                },
                &never,
            ),
            give(&mut peer, &masked(8, &1000u16.to_be_bytes())),
        ));
        assert!(
            matches!(failed, Err(Error::Output(_))),
            "{fault:?}: {failed:?}"
        );
        assert!(server.is_closed());
    }
}

#[test]
fn keepalive_after_this_sides_close_sends_no_ping() {
    let clock = NativeScheduler::new().unwrap();
    let mut options = options();
    options.keepalive_interval = Some(Duration::from_millis(20));
    let (mut server, _peer, mut output) = raw_server(&clock, options, LIMIT);
    let never = Cancellation::never();
    let (failed, written) = block_on(zip(
        server.duplex(
            async |reader, sender| {
                sender.close(CloseCode::NORMAL, "", &never).await?;
                reader.read(&never).await.map(|_| ())
            },
            &never,
        ),
        drain(&mut output),
    ));
    assert!(matches!(failed, Err(Error::KeepaliveTimeout)));
    assert_eq!(written, [0x88, 2, 0x03, 0xe8]);
}

#[test]
fn a_send_in_another_task_woken_without_room_waits_again() {
    use std::{
        sync::{Arc, atomic::Ordering},
        task::{Context, Waker},
    };
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (mut server, _peer, mut output) = raw_server(&clock, options(), 1);
    block_on(server.duplex(
        async |_, sender| {
            let small = Message::Binary((&[0; 10][..]).into());
            for _ in 0..2 {
                while poll_once(sender.write(&small, &never)).await.is_some() {}
                yield_now().await;
            }
            let counting = Arc::new(Counting(0.into()));
            let waker = Waker::from(counting.clone());
            let mut context = Context::from_waker(&waker);
            let mut waiting = std::pin::pin!(sender.write(&small, &never));
            assert!(waiting.as_mut().poll(&mut context).is_pending());
            // A flush asked for changes the state without making room.
            assert!(poll_once(sender.flush(&never)).await.is_none());
            assert_eq!(counting.0.load(Ordering::SeqCst), 1);
            assert!(waiting.as_mut().poll(&mut context).is_pending());
            let _ = take(&mut output, 64 * 12).await;
            assert!(waiting.as_mut().poll(&mut context).is_ready());
            let _ = take(&mut output, 12).await;
            Ok(())
        },
        &never,
    ))
    .unwrap();
}

#[test]
fn a_duplex_reader_reads_pieces() {
    use base_http_websocket::wire::{Event, Payload};
    let clock = NativeScheduler::new().unwrap();
    let mut options = options();
    options.message_size_limit = 64;
    let (mut server, mut peer, mut output) = raw_server(&clock, options, LIMIT);
    let never = Cancellation::never();
    let (read, written) = block_on(zip(
        server.duplex(
            async |reader, _| {
                let mut received = 0;
                let mut pinged = false;
                loop {
                    match reader.read_frame(&never).await? {
                        Event::Data(data) => {
                            assert!(matches!(data.payload, Payload::Binary(_)));
                            received += data.payload.as_bytes().len();
                            if data.message_end {
                                break;
                            }
                        }
                        Event::Ping(_) => pinged = true,
                        other => panic!("{other:?}"),
                    }
                }
                assert!(pinged);
                assert!(matches!(reader.read_frame(&never).await?, Event::Close(_)));
                assert!(matches!(
                    reader.read_frame(&never).await,
                    Err(Error::Closed)
                ));
                Ok(received)
            },
            &never,
        ),
        async {
            let mut first = vec![0x02, 0x80 | 100, 0, 0, 0, 0];
            first.extend([1; 100]);
            give(&mut peer, &first).await;
            give(&mut peer, &masked(9, b"p")).await;
            give(&mut peer, &masked(0, &[2; 100])).await;
            give(&mut peer, &masked(8, &1000u16.to_be_bytes())).await;
            drain(&mut output).await
        },
    ));
    assert_eq!(read.unwrap(), 200);
    // The close arrived with the ping, before the writer ran: the pong owed
    // is still sent, before the close's answer.
    assert_eq!(written, [0x8a, 1, b'p', 0x88, 2, 0x03, 0xe8]);
}

#[test]
fn a_failed_duplex_run_lingers_until_the_peer_ends_its_input() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let clock = NativeScheduler::new().unwrap();
    let mut options = options();
    options.message_size_limit = 64;
    options.close_timeout = Duration::from_secs(10);
    let (mut server, mut peer, mut output) = raw_server(&clock, options, LIMIT);
    let never = Cancellation::never();
    let ended = AtomicBool::new(false);
    let (failed, written) = block_on(zip(
        async {
            let failed = server
                .duplex(
                    async |reader, _| reader.read(&never).await.map(drop),
                    &never,
                )
                .await;
            // Only once the peer ended its input.
            assert!(ended.load(Ordering::SeqCst));
            failed
        },
        async {
            // A binary frame of 200 bytes, over the limit, in part.
            let mut frame = vec![0x82, 0x80 | 126, 0, 200, 0, 0, 0, 0];
            frame.extend([7; 100]);
            give(&mut peer, &frame).await;
            let written = drain(&mut output).await;
            give(&mut peer, &[7; 100]).await;
            ended.store(true, Ordering::SeqCst);
            peer.close_write(None);
            written
        },
    ));
    assert!(
        matches!(failed, Err(Error::Protocol(error)) if error.code() == CloseCode::MESSAGE_TOO_BIG)
    );
    assert_eq!(
        written,
        [&[0x88, 27, 0x03, 0xf1][..], b"message exceeds the limit"].concat()
    );
    assert!(server.is_closed());
}

#[test]
fn every_ping_read_together_is_answered_in_order() {
    // Autobahn's case 2.10: ten pings in one read.
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, mut output) = raw_server(&clock, options(), LIMIT);
    let never = Cancellation::never();
    let mut input = Vec::new();
    for index in 0..10u8 {
        input.extend(masked(9, &[b'p', b'0' + index]));
    }
    input.extend(masked(8, &1000u16.to_be_bytes()));
    let (pings, written) = block_on(zip(
        server.duplex(
            async |reader, _| {
                let mut pings = 0;
                loop {
                    match reader.read(&never).await? {
                        Message::Ping(_) => pings += 1,
                        Message::Close(_) => return Ok(pings),
                        other => panic!("{other:?}"),
                    }
                }
            },
            &never,
        ),
        async {
            give(&mut peer, &input).await;
            drain(&mut output).await
        },
    ));
    assert_eq!(pings.unwrap(), 10);
    let mut expected = Vec::new();
    for index in 0..10u8 {
        expected.extend([0x8a, 2, b'p', b'0' + index]);
    }
    expected.extend([0x88, 2, 0x03, 0xe8]);
    assert_eq!(written, expected);
}

#[test]
fn what_is_queued_before_a_violation_is_sent_before_the_failures_close() {
    // Autobahn's case 3.2: a message, then a frame with RSV2 set, then a
    // ping, in one read.
    let clock = NativeScheduler::new().unwrap();
    let (mut server, mut peer, mut output) = raw_server(&clock, options(), LIMIT);
    let never = Cancellation::never();
    let mut input = masked(1, b"hello");
    let mut reserved = masked(1, b"bad");
    reserved[0] |= 0x20;
    input.extend(reserved);
    input.extend(masked(9, b"p"));
    let (echoed, written) = block_on(zip(
        server.duplex(
            async |reader, sender| loop {
                let message = reader.read(&never).await?.into_owned();
                sender.write(&message, &never).await?;
            },
            &never,
        ),
        async {
            give(&mut peer, &input).await;
            let written = drain(&mut output).await;
            peer.close_write(None);
            written
        },
    ));
    assert!(
        matches!(echoed, Err::<(), _>(Error::Protocol(error)) if error.code() == CloseCode::PROTOCOL_ERROR)
    );
    // The echo, then the close for 1002, and no pong.
    assert_eq!(&written[..7], [0x81, 5, b'h', b'e', b'l', b'l', b'o']);
    assert_eq!([written[7], written[9], written[10]], [0x88, 0x03, 0xea]);
    assert_eq!(written.len(), 9 + usize::from(written[8]));
}

#[test]
fn a_read_cancelled_while_its_pong_waits_for_the_writer_fails_cancelled() {
    use std::cell::Cell;
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    // The output holds one byte, and takes nothing until the test does.
    let (mut server, mut peer, mut output) = raw_server(&clock, options(), 1);
    let mut input = masked(9, b"p0");
    input.extend(masked(9, b"p1"));
    block_on(give(&mut peer, &input));
    let cancelled = Cell::new(false);
    let (ran, written) = block_on(zip(
        server.duplex(
            async |reader, sender| {
                // The writer takes a frame, and waits for the output.
                sender
                    .write(&Message::Binary((&[0; 10][..]).into()), &never)
                    .await?;
                yield_now().await;
                assert_eq!(reader.read(&never).await?, Message::Ping(b"p0"[..].into()));
                // The first ping's pong waits for the writer, so the second's
                // read waits for it, until cancelled, and a read cancelled
                // before it waits fails at once; the pong is still owed.
                let cancellation = Cancellation::new();
                let (read, ()) = zip(reader.read(&cancellation), async {
                    yield_now().await;
                    cancellation.cancel();
                })
                .await;
                assert!(matches!(read, Err(Error::Cancelled)));
                assert!(matches!(
                    reader.read(&cancellation).await,
                    Err(Error::Cancelled)
                ));
                cancelled.set(true);
                // The next read hands it over first, once the output takes
                // what came before, then reads on.
                assert_eq!(reader.read(&never).await?, Message::Text("a".into()));
                Ok(())
            },
            &never,
        ),
        async {
            while !cancelled.get() {
                yield_now().await;
            }
            let written = take(&mut output, 12 + 4 + 4).await;
            give(&mut peer, &masked(1, b"a")).await;
            written
        },
    ));
    ran.unwrap();
    assert_eq!(
        written,
        [
            &[0x82, 10][..],
            &[0; 10],
            &[0x8a, 2, b'p', b'0'],
            &[0x8a, 2, b'p', b'1']
        ]
        .concat()
    );
}

#[test]
fn a_pong_owed_when_a_duplex_run_returns_is_sent_after_it() {
    let clock = NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (mut server, mut peer, mut output) = raw_server(&clock, options(), 1);
    let mut input = masked(9, b"p0");
    input.extend(masked(9, b"p1"));
    block_on(give(&mut peer, &input));
    let (ran, written) = block_on(zip(
        async {
            server
                .duplex(
                    async |reader, sender| {
                        sender
                            .write(&Message::Binary((&[0; 10][..]).into()), &never)
                            .await?;
                        yield_now().await;
                        assert_eq!(reader.read(&never).await?, Message::Ping(b"p0"[..].into()));
                        let cancellation = Cancellation::new();
                        cancellation.cancel();
                        let (read, ()) = zip(reader.read(&cancellation), yield_now()).await;
                        assert!(matches!(read, Err(Error::Cancelled)));
                        Ok(())
                    },
                    &never,
                )
                .await?;
            // The session unsplit sends the pong the reader still owed.
            server.close(CloseCode::NORMAL, "", &never).await
        },
        async {
            let written = take(&mut output, 12 + 4 + 4 + 4).await;
            give(&mut peer, &masked(8, &1000u16.to_be_bytes())).await;
            written
        },
    ));
    ran.unwrap();
    assert_eq!(
        written,
        [
            &[0x82, 10][..],
            &[0; 10],
            &[0x8a, 2, b'p', b'0'],
            &[0x8a, 2, b'p', b'1'],
            &[0x88, 2, 0x03, 0xe8]
        ]
        .concat()
    );
}
