// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A server's switched streams: a 2xx to a CONNECT, whose stream then
//! carries the exchange's bytes both ways, each side ending it in order.

use super::super::send::output_is_full;
use super::*;
use base_http::body::{EmptyBody, WritableBody};
use futures_lite::future::poll_once;
use std::pin::pin;
use std::sync::atomic::AtomicBool;

impl Peer {
    // Open a classic CONNECT, which needs no setting.
    fn connect(&mut self) -> StreamId {
        let mut head = RequestMetadata::new(Method::CONNECT);
        head.authority = Some(Authority::from("example.com:443"));
        let id = self.connection.open(&head, None, false).unwrap();
        self.flush();
        id
    }

    // Send `bytes` as credit allows, then the end when `end_stream`.
    async fn send_all(&mut self, id: StreamId, bytes: &[u8], end_stream: bool) {
        let mut rest = bytes;
        while !rest.is_empty() {
            self.until(|peer| peer.connection.send_capacity(id) > 0)
                .await;
            let size = self.connection.send_capacity(id).min(rest.len());
            self.send(id, &rest[..size], false);
            rest = &rest[size..];
        }
        if end_stream {
            self.send(id, &[], true);
        }
    }
}

fn ok() -> ResponseMetadata {
    ResponseMetadata::new(Status::OK)
}

// Whether a switched stream's peer has ended it, polled once.
fn remote_ended(driver: &Driver, id: StreamId) -> bool {
    let count = Arc::new(WakeCount::default());
    let waker = Waker::from(count);
    driver
        .poll_remote_end(id, &mut Context::from_waker(&waker))
        .is_ready()
}

// A session echoing what it reads until its input ends, which ends its
// output: both ends close in order, and nothing resets the stream. A flush
// after the end succeeds, as a WebSocket session's last one does, though the
// stream has closed.
#[test]
fn a_switched_stream_carries_bytes_both_ways_and_closes_in_order() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move {
            let id = incoming.stream;
            let mut body = incoming.request.body;
            driver.send_head(id, &ok()).unwrap();
            let mut output = StreamOutput::new(&driver, id);
            let never = Cancellation::never();
            let mut buffer = BufferList::new();
            loop {
                let read = body.read(&mut buffer, usize::MAX, &never).await.unwrap();
                let ended = read.end.is_some();
                output.write(&mut buffer, read.end, &never).await.unwrap();
                if ended {
                    break;
                }
            }
            assert!(output.is_closed());
            output.flush(&never).await.unwrap();
            assert!(remote_ended(&driver, id));
            driver.finish(id);
        }
    });
    let scenario = async {
        let id = peer.connect();
        peer.until(|peer| peer.status(id).is_some()).await;
        assert_eq!(peer.status(id), Some(Status::OK));
        peer.send(id, b"ping", false);
        peer.until(|peer| peer.received.get(&id).is_some_and(|data| data == b"ping"))
            .await;
        peer.send(id, b"pong", true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], b"pingpong");
        assert_eq!(peer.reset(id), None);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

// A session that ends its output and drops its input while the peer is still
// sending: the peer's data is discarded, its credit returned for the stream
// as well as the connection, so that a peer with more than a window still to
// send can finish, and the stream ends with the peer's END_STREAM, without a
// reset, which the session's wait sees. A flush after the session's end
// succeeds while the peer still sends.
#[test]
fn a_switched_stream_s_abandoned_input_lets_its_peer_finish() {
    let options = Options {
        stream_window_size: 65_535,
        connection_window_size: 65_535,
        ..Options::default()
    };
    let clock = TestClock::new();
    let driver = server(options, &clock);
    let mut peer = Peer::new(Options::default());
    let waited = AtomicBool::new(false);
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        let waited = &waited;
        async move {
            let id = incoming.stream;
            driver.send_head(id, &ok()).unwrap();
            let mut output = StreamOutput::new(&driver, id);
            let never = Cancellation::never();
            let mut buffer = BufferList::new();
            buffer.extend(b"bye");
            output
                .write(&mut buffer, Some(End::default()), &never)
                .await
                .unwrap();
            output.flush(&never).await.unwrap();
            drop(incoming.request.body);
            poll_fn(|context| driver.poll_remote_end(id, context)).await;
            waited.store(true, Ordering::SeqCst);
            driver.finish(id);
        }
    });
    let scenario = async {
        let id = peer.connect();
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], b"bye");
        peer.send_all(id, &[7; 200_000], false).await;
        delivered(&peer).await;
        assert!(!waited.load(Ordering::SeqCst));
        peer.send(id, &[], true);
        peer.until(|_| waited.load(Ordering::SeqCst)).await;
        delivered(&peer).await;
        assert_eq!(peer.reset(id), None);
        assert!(peer.connection.is_idle());
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}

// A peer that never ends a switched stream: the session's wait is still
// pending when the stream finishes, which resets it with `CANCEL`; on another
// stream the wait ends with the connection.
#[test]
fn a_switched_stream_its_peer_never_ends_is_reset_when_it_finishes() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move {
            let id = incoming.stream;
            driver.send_head(id, &ok()).unwrap();
            let mut output = StreamOutput::new(&driver, id);
            output.close_write(None);
            drop(incoming.request.body);
            if id == StreamId::new(1) {
                assert!(!remote_ended(&driver, id));
                driver.finish(id);
                assert!(remote_ended(&driver, id));
            } else {
                poll_fn(|context| driver.poll_remote_end(id, context)).await;
                driver.finish(id);
            }
        }
    });
    let scenario = async {
        let first = peer.connect();
        peer.until(|peer| peer.ended(first)).await;
        assert_eq!(peer.reset(first), Some(ErrorCode::CANCEL));
        let second = peer.connect();
        peer.until(|peer| peer.received.contains_key(&second) || peer.ended(second))
            .await;
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
}

// A switched output's ends: trailers, which a connected stream does not
// carry, an error and an abort each reset the stream with `CANCEL`, after
// which writes fail as closed; a flush after an orderly end succeeds, and an
// abort after it does nothing, so the peer can still end the stream in order;
// and a reset for the exchange's own reasons carries its code. A head that
// does not switch is refused before any of it is sent, and the stream can
// still be answered.
#[test]
fn a_switched_output_resets_on_trailers_errors_and_aborts() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        async move {
            let id = incoming.stream;
            let never = Cancellation::never();
            if incoming.request.metadata.method != Method::CONNECT {
                assert!(matches!(
                    driver.send_head(id, &ok()),
                    Err(Error::Send(SendError::Invalid(_)))
                ));
                assert!(driver.is_unanswered(id));
                respond(&driver, incoming, EmptyBody).await;
                assert!(!driver.is_unanswered(id));
                return;
            }
            driver.send_head(id, &ok()).unwrap();
            let mut output = StreamOutput::new(&driver, id);
            let mut buffer = BufferList::new();
            buffer.extend(b"data");
            match id.get() {
                1 => {
                    let trailers = Fields::try_from_pairs([("x-checksum", "1")]).unwrap();
                    let result = output
                        .write(&mut buffer, Some(End::with_trailers(trailers)), &never)
                        .await;
                    assert!(matches!(result, Err(Error::Send(SendError::Invalid(_)))));
                }
                3 => {
                    output.write(&mut buffer, None, &never).await.unwrap();
                    // A flush waits while the connection's output is full,
                    // and a cancelled one fails.
                    {
                        let mut state = driver.lock();
                        while !output_is_full(&mut state) {
                            let mut data = BufferList::from(vec![0; 16 << 10]);
                            state
                                .connection
                                .send_data_from(id, &mut data, false)
                                .unwrap();
                        }
                        state.wake_writer();
                    }
                    {
                        let mut flush = pin!(output.flush(&never));
                        assert!(poll_once(flush.as_mut()).await.is_none());
                        flush.await.unwrap();
                    }
                    let cancelled = Cancellation::new();
                    cancelled.cancel();
                    assert!(matches!(
                        output.flush(&cancelled).await,
                        Err(Error::Cancelled)
                    ));
                    output.close_write(Some(Error::Closed));
                    output.close_write(None);
                }
                5 => output.abort(),
                7 => {
                    output.close_write(None);
                    output.flush(&never).await.unwrap();
                    output.abort();
                    poll_fn(|context| driver.poll_remote_end(id, context)).await;
                    driver.finish(id);
                    return;
                }
                _ => {
                    // A reset for the exchange's own reasons fails the next
                    // write, which closes the output.
                    driver.reset_stream(id, ErrorCode::INTERNAL_ERROR);
                    assert!(!output.is_closed());
                    // A reset stream does not switch.
                    assert!(matches!(
                        driver.send_head(id, &ok()),
                        Err(Error::Reset {
                            code: ErrorCode::INTERNAL_ERROR,
                            remote: false
                        })
                    ));
                    let result = output.write(&mut buffer, None, &never).await;
                    assert!(matches!(
                        result,
                        Err(Error::Reset {
                            code: ErrorCode::INTERNAL_ERROR,
                            remote: false
                        })
                    ));
                }
            }
            assert!(output.is_closed());
            buffer.extend(b"more");
            let result = output.write(&mut buffer, None, &never).await;
            assert!(matches!(result, Err(Error::Send(SendError::Closed))));
            assert!(output.flush(&never).await.is_err());
            driver.finish(id);
        }
    });
    let scenario = async {
        let ids: Vec<StreamId> = (0..5).map(|_| peer.connect()).collect();
        let get = peer.open("/", None, true);
        // The peer ends the stream whose output ended in order.
        peer.until(|peer| peer.ended(ids[3])).await;
        peer.send(ids[3], &[], true);
        peer.until(|peer| peer.ended(get) && ids.iter().all(|&id| peer.ended(id)))
            .await;
        assert_eq!(peer.status(get), Some(Status::OK));
        let codes: Vec<_> = ids.iter().map(|&id| peer.reset(id)).collect();
        assert_eq!(
            codes,
            [
                Some(ErrorCode::CANCEL),
                Some(ErrorCode::CANCEL),
                Some(ErrorCode::CANCEL),
                None,
                Some(ErrorCode::INTERNAL_ERROR),
            ]
        );
        assert_eq!(peer.received[&ids[1]].len(), 4 + (64 << 10));
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
}

// Answer a switched stream with 200, then copy each piece the session reads
// into its own storage, as a WebSocket session's decoder does, dropping the
// piece at once, until the input ends; return the size read.
async fn copy_session(driver: &Driver, incoming: Incoming) -> usize {
    let id = incoming.stream;
    let mut body = incoming.request.body;
    driver.send_head(id, &ok()).unwrap();
    let never = Cancellation::never();
    let mut buffer = BufferList::new();
    let mut size = 0;
    let mut copy = Vec::new();
    loop {
        let read = body.read(&mut buffer, usize::MAX, &never).await.unwrap();
        for segment in buffer.segments() {
            copy.extend_from_slice(segment);
        }
        size += buffer.len();
        buffer.clear();
        copy.clear();
        if read.end.is_some() {
            break;
        }
    }
    let mut output = StreamOutput::new(driver, id);
    output
        .write(&mut BufferList::new(), Some(End::default()), &never)
        .await
        .unwrap();
    driver.finish(id);
    size
}

// A session receiving 10,000 small messages over thirty seconds of the
// clock, in a hundred bursts, each a bulk read that gives the input a pool:
// the input reads no message into it, since a burst fits the storage the
// input already has, and pieces as small as these are copied out of a slot
// in any case, so in each idle period the input returns to the heap and the
// one slab it built is dropped.
#[test]
fn a_session_of_small_messages_holds_at_most_one_slab_and_none_when_idle() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let read = Mutex::new(None);
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        let read = &read;
        async move {
            *lock(read) = Some(copy_session(&driver, incoming).await);
        }
    });
    let burst_size = 100 * 100;
    let scenario = async {
        let id = peer.connect();
        peer.until(|peer| peer.status(id).is_some()).await;
        for burst in 0..100 {
            peer.until(|peer| peer.connection.send_capacity(id) >= burst_size)
                .await;
            for message in 0..100u8 {
                peer.send(id, &[message; 100], false);
            }
            delivered(&peer).await;
            let probe = driver.probe();
            assert_eq!(probe.pool_count - probe.drop_count, 1, "{probe:?}");
            assert_eq!(probe.largest_pooled_storage_size, 0, "{probe:?}");
            clock.advance(Duration::from_millis(300));
            delivered(&peer).await;
            let probe = driver.probe();
            assert_eq!(probe.release_count, burst + 1, "{probe:?}");
            assert_eq!(probe.pool_count, probe.drop_count, "{probe:?}");
        }
        peer.send(id, &[], true);
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.reset(id), None);
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert_eq!(*lock(&read), Some(100 * burst_size));
}

// A session that keeps a message it copied pins nothing: its input returns to
// the heap, and its slab is dropped, once idle, while the session still holds
// the message.
#[test]
fn a_session_keeping_a_copied_message_pins_no_slab() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let message: Vec<u8> = (0..32_768u32).map(|i| (i % 251) as u8).collect();
    let (release, copied) = futures_channel::oneshot::channel::<()>();
    let copied = Mutex::new(Some(copied));
    let kept = Mutex::new(None);
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        let copied = lock(&copied).take().unwrap();
        let kept = &kept;
        async move {
            let id = incoming.stream;
            let mut body = incoming.request.body;
            driver.send_head(id, &ok()).unwrap();
            let never = Cancellation::never();
            let mut buffer = BufferList::new();
            let mut copy = Vec::new();
            while copy.len() < 32_768 {
                body.read(&mut buffer, usize::MAX, &never).await.unwrap();
                for segment in buffer.segments() {
                    copy.extend_from_slice(segment);
                }
                buffer.clear();
            }
            *lock(kept) = Some(copy);
            // The session keeps the message, and its stream, open.
            let _ = copied.await;
            drop(body);
            let mut output = StreamOutput::new(&driver, id);
            output
                .write(&mut BufferList::new(), Some(End::default()), &never)
                .await
                .unwrap();
            driver.finish(id);
        }
    });
    let scenario = async {
        let id = peer.connect();
        peer.until(|peer| peer.status(id).is_some()).await;
        peer.send(id, &message, false);
        peer.until(|_| lock(&kept).is_some()).await;
        delivered(&peer).await;
        assert_eq!(driver.probe().pool_count, 1);
        clock.advance(Duration::from_millis(300));
        delivered(&peer).await;
        let probe = driver.probe();
        assert_eq!((probe.release_count, probe.drop_count), (1, 1), "{probe:?}");
        assert_eq!(lock(&kept).as_deref(), Some(&message[..]));
        release.send(()).unwrap();
        peer.send(id, &[], true);
        peer.until(|peer| peer.ended(id)).await;
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
}

// A tunnel that holds every piece until its upstream takes them, here until
// released, reading none: the peer can send one window and no more, as no
// credit returns, of which the input's one slab holds what fits and the
// heap's storage the rest, rather than another slab; released, the tunnel
// forwards everything, the peer sends the rest, and once idle the slab is
// dropped.
#[test]
fn a_tunnel_holding_its_pieces_holds_one_window_and_one_slab() {
    let clock = TestClock::new();
    let driver = server(Options::default(), &clock);
    let mut peer = Peer::new(Options::default());
    let window = Options::default().stream_window_size as usize;
    let data: Vec<u8> = (0..2 * window as u32).map(|i| (i % 241) as u8).collect();
    let (release, upstream) = futures_channel::oneshot::channel::<()>();
    let upstream = Mutex::new(Some(upstream));
    let pipes = pipes(&peer);
    let served = serve(&driver, pipes, &clock, |incoming| {
        let driver = driver.clone();
        let upstream = lock(&upstream).take().unwrap();
        async move {
            let id = incoming.stream;
            let mut body = incoming.request.body;
            driver.send_head(id, &ok()).unwrap();
            let _ = upstream.await;
            let mut output = StreamOutput::new(&driver, id);
            let never = Cancellation::never();
            let mut buffer = BufferList::new();
            loop {
                let read = body.read(&mut buffer, usize::MAX, &never).await.unwrap();
                let ended = read.end.is_some();
                output.write(&mut buffer, read.end, &never).await.unwrap();
                if ended {
                    break;
                }
            }
            driver.finish(id);
        }
    });
    let scenario = async {
        let id = peer.connect();
        peer.until(|peer| peer.status(id).is_some()).await;
        let mut sent = 0;
        while sent < data.len() && peer.connection.send_capacity(id) > 0 {
            let size = peer.connection.send_capacity(id).min(data.len() - sent);
            peer.send(id, &data[sent..sent + size], false);
            sent += size;
            delivered(&peer).await;
            // Any credit the server returned reaches the peer.
            peer.until(|_| true).await;
        }
        assert_eq!(sent, window);
        let probe = driver.probe();
        assert_eq!((probe.pool_count, probe.drop_count), (1, 0), "{probe:?}");
        release.send(()).unwrap();
        peer.send_all(id, &data[sent..], true).await;
        peer.until(|peer| peer.ended(id)).await;
        assert_eq!(peer.received[&id], data);
        assert_eq!(peer.reset(id), None);
        delivered(&peer).await;
        assert_eq!(driver.probe().pool_count, 1);
        clock.advance(Duration::from_millis(300));
        delivered(&peer).await;
        let probe = driver.probe();
        assert_eq!((probe.pool_count, probe.drop_count), (1, 1), "{probe:?}");
        peer.to_server.close();
    };
    let (served, ()) = block_on(zip(served, scenario));
    assert!(matches!(served.read, Some(Ok(()))));
    assert!(served.write.is_ok());
    assert!(driver.error().is_none());
}
