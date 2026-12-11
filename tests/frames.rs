// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The channel (`BodyReader`/`BodyWriter`) under the body-frame interface:
//! given data moves without a copy, own-buffer data is copied in pieces that
//! fit the byte limit, trailers travel with the end, and a cancelled write
//! leaves unqueued data in its frame.

use base_http::body::{BodyError, BodyReader, Frame, ReadableBody, Shared, WritableBody};
use base_http::{Fields, Method, Request, Response, Status};
use base_http_fixtures::body::collect;
use base_scheduler::Cancellation;
use futures_lite::future::{block_on, poll_once, zip};
use std::pin::pin;

fn trailers(name: &str, value: &str) -> Fields {
    Fields::try_from_pairs([(name, value)]).expect("valid trailers")
}

// Read once into `frame`, returning the data it added.
async fn read_once(body: &mut BodyReader, frame: &mut Frame<'_>, cancel: &Cancellation) -> Vec<u8> {
    body.read(frame, cancel).await.expect("read the body");
    let mut data = Vec::new();
    while !frame.is_empty() {
        let chunk = frame.data();
        data.extend_from_slice(chunk);
        frame.advance(chunk.len());
    }
    data
}

#[test]
fn given_data_moves_without_a_copy() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(4096, 4);
        let data = vec![42u8; 128];
        let address = data.as_ptr();
        writer.write(&mut Frame::from(data), &cancel).await.unwrap();
        // Shared data moves by its handle, too.
        static BYTES: [u8; 64] = [7; 64];
        writer
            .write(&mut Frame::from(Shared::from(&BYTES)), &cancel)
            .await
            .unwrap();
        writer.close_write(None);

        // A frame with no threshold takes each queued piece as its given
        // segment, so it holds the same bytes the producer built.
        let mut frame = Frame::new().with_threshold(0);
        body.read(&mut frame, &cancel).await.unwrap();
        assert_eq!(frame.data().as_ptr(), address);
        assert_eq!(frame.data(), &[42u8; 128][..]);
        assert!(!frame.is_end());
        frame.advance(128);
        body.read(&mut frame, &cancel).await.unwrap();
        assert_eq!(frame.data().as_ptr(), BYTES.as_ptr());
        assert_eq!(frame.len(), 64);
        assert!(frame.is_end());
    });
}

#[test]
fn a_default_frame_copies_small_given_data_and_takes_large_data_without_a_copy() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(4 * Frame::READ_SIZE, 4);
        let small = vec![1u8; 128];
        let small_address = small.as_ptr();
        let large = vec![2u8; Frame::READ_SIZE];
        let large_address = large.as_ptr();
        writer
            .write(&mut Frame::from(small), &cancel)
            .await
            .unwrap();
        writer
            .write(&mut Frame::from(large), &cancel)
            .await
            .unwrap();
        writer.close_write(None);

        // Below the threshold, the frame copies the piece into its own buffer.
        let mut frame = Frame::new();
        body.read(&mut frame, &cancel).await.unwrap();
        assert_ne!(frame.data().as_ptr(), small_address);
        assert_eq!(frame.data(), &[1u8; 128][..]);
        frame.advance(128);
        // At the threshold, it takes the piece without a copy.
        body.read(&mut frame, &cancel).await.unwrap();
        assert_eq!(frame.data().as_ptr(), large_address);
        assert_eq!(frame.len(), Frame::READ_SIZE);
        assert!(frame.is_end());
    });
}

#[test]
fn own_buffer_data_is_copied_in_pieces_that_fit_the_byte_limit() {
    block_on(async {
        let cancel = Cancellation::never();
        // A byte limit of 8 makes the writer split 20 bytes of its frame's own
        // buffer into pieces of at most 8 bytes, waiting for the reader to
        // take each.
        let (mut body, mut writer) = BodyReader::bounded(8, 8);
        let expected: Vec<u8> = (0..20).collect();
        let write = async {
            let mut frame = Frame::new();
            frame.extend(&expected);
            frame.end(None);
            writer.write(&mut frame, &cancel).await.unwrap();
            assert!(frame.is_empty());
        };
        let read = async {
            let mut frame = Frame::new();
            let mut sizes = Vec::new();
            let mut data = Vec::new();
            loop {
                let piece = read_once(&mut body, &mut frame, &cancel).await;
                if !piece.is_empty() {
                    sizes.push(piece.len());
                }
                data.extend(piece);
                if frame.is_end() {
                    return (sizes, data);
                }
            }
        };
        let ((), (sizes, data)) = zip(write, read).await;
        assert!(sizes.iter().all(|&size| size <= 8), "{sizes:?}");
        assert!(sizes.len() >= 3, "{sizes:?}");
        assert_eq!(sizes.iter().sum::<usize>(), 20);
        assert_eq!(data, expected);
    });
}

#[test]
fn given_data_that_fits_the_byte_limit_waits_for_room_and_moves_whole() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(16 * 1024, 8);
        let pieces: Vec<Vec<u8>> = (0..3u8).map(|byte| vec![byte; 10 * 1024]).collect();
        let addresses: Vec<usize> = pieces.iter().map(|piece| piece.as_ptr() as usize).collect();
        let producer = async {
            for piece in pieces {
                writer
                    .write(&mut Frame::from(piece), &cancel)
                    .await
                    .unwrap();
            }
            writer.close_write(None);
        };
        let consumer = async {
            let mut frame = Frame::new().with_threshold(0);
            let mut received = Vec::new();
            loop {
                body.read(&mut frame, &cancel).await.unwrap();
                while !frame.is_empty() {
                    let piece = frame.data();
                    received.push((piece.as_ptr() as usize, piece.len()));
                    frame.advance(piece.len());
                }
                if frame.is_end() {
                    return received;
                }
            }
        };
        let ((), received) = futures_lite::future::zip(producer, consumer).await;
        // Each vector arrives whole, where it was built, though the channel
        // could not hold two at once.
        let expected: Vec<(usize, usize)> = addresses
            .into_iter()
            .map(|address| (address, 10 * 1024))
            .collect();
        assert_eq!(received, expected);
    });
}

#[test]
fn a_given_piece_larger_than_the_byte_limit_is_shared_in_pieces_that_fit() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(4, 8);
        let data: Vec<u8> = (0..10).collect();
        let address = data.as_ptr();
        let producer = async {
            let mut frame = Frame::from(data);
            frame.end(None);
            writer.write(&mut frame, &cancel).await.unwrap();
        };
        let consumer = async {
            // Each piece is a view of the producer's bytes, never a copy.
            let mut frame = Frame::new().with_threshold(0);
            let mut offsets = Vec::new();
            let mut received = Vec::new();
            loop {
                body.read(&mut frame, &cancel).await.unwrap();
                while !frame.is_empty() {
                    let piece = frame.data();
                    assert!(piece.len() <= 4, "{}", piece.len());
                    offsets.push(piece.as_ptr() as usize - address as usize);
                    received.extend_from_slice(piece);
                    frame.advance(piece.len());
                }
                if frame.is_end() {
                    return (offsets, received);
                }
            }
        };
        let ((), (offsets, received)) = futures_lite::future::zip(producer, consumer).await;
        assert_eq!(offsets, [0, 4, 8]);
        assert_eq!(received, (0..10).collect::<Vec<u8>>());
    });
}

#[test]
fn trailers_larger_than_the_byte_limit_fail_with_chunk_too_large() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(4, 8);
        // Trailers count their names and values against the byte limit.
        let mut frame = Frame::new();
        frame.end(Some(trailers("x", "1234")));
        assert!(matches!(
            writer.write(&mut frame, &cancel).await,
            Err(BodyError::ChunkTooLarge {
                length: 5,
                limit: 4,
            })
        ));
        // The channel stays usable: a smaller write succeeds.
        writer
            .write(&mut Frame::from(vec![1u8; 2]), &cancel)
            .await
            .unwrap();
        writer.close_write(None);
        let collected = collect(&mut body, &cancel).await.unwrap();
        assert_eq!(collected.data, [1, 1]);
        assert!(collected.trailers.is_none());
    });
}

#[test]
fn write_all_queues_data_larger_than_the_byte_limit_in_pieces() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(8, 8);
        let producer = async {
            writer.write_all(&[3u8; 20], &cancel).await.unwrap();
            writer.close_write(None);
        };
        let (_, collected) = futures_lite::future::zip(producer, collect(&mut body, &cancel)).await;
        assert_eq!(collected.unwrap().data, [3u8; 20]);
    });
}

#[test]
fn trailers_are_delivered_with_the_end() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(128, 4);
        writer.write_all(b"hello", &cancel).await.unwrap();
        let mut frame = Frame::new();
        frame.end(Some(trailers("x-check", "1")));
        writer.write(&mut frame, &cancel).await.unwrap();
        // The writer finished before the read, so the last data, the end and
        // the trailers come in one read.
        let mut frame = Frame::new();
        assert_eq!(read_once(&mut body, &mut frame, &cancel).await, b"hello");
        assert!(frame.is_end());
        let trailers = frame.take_trailers().expect("trailers with the end");
        assert_eq!(trailers.values("x-check").next(), Some(&b"1"[..]));
        // Trailers come once; a later read marks the end without them.
        frame.reset();
        body.read(&mut frame, &cancel).await.unwrap();
        assert!(frame.is_end() && frame.is_empty());
        assert!(frame.take_trailers().is_none());
    });
}

#[test]
fn an_ended_frame_with_trailers_waits_for_room() {
    block_on(async {
        let never = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(4, 2);
        writer.write_all(&[1; 4], &never).await.unwrap();
        {
            let mut frame = Frame::new();
            frame.end(Some(trailers("x", "1")));
            let mut pending = pin!(writer.write(&mut frame, &never));
            assert!(poll_once(pending.as_mut()).await.is_none());
        }
        let mut frame = Frame::new();
        assert_eq!(read_once(&mut body, &mut frame, &never).await, [1; 4]);
        // The dropped write did not end the body.
        assert!(!frame.is_end());
        let mut ended = Frame::new();
        ended.end(Some(trailers("x", "1")));
        writer.write(&mut ended, &never).await.unwrap();
        let cancelled = Cancellation::new();
        cancelled.cancel();
        assert!(matches!(
            body.read(&mut frame, &cancelled).await,
            Err(BodyError::Cancelled)
        ));
        body.read(&mut frame, &never).await.unwrap();
        assert!(frame.is_empty() && frame.is_end());
        let trailers = frame.take_trailers().expect("trailers with the end");
        assert_eq!(trailers.values("x").next(), Some(&b"1"[..]));
    });
}

#[test]
fn the_end_is_marked_with_the_last_data_when_the_writer_has_finished() {
    block_on(async {
        let cancel = Cancellation::never();
        // Data and the end written in one frame.
        let (mut body, mut writer) = BodyReader::bounded(128, 2);
        let mut frame = Frame::from(vec![1u8, 2, 3]);
        frame.end(None);
        writer.write(&mut frame, &cancel).await.unwrap();
        assert!(frame.is_empty());
        // The body is finished, so further writes fail.
        assert!(matches!(
            writer.write_all(&[4], &cancel).await,
            Err(BodyError::Closed)
        ));
        // Dropping the finished writer does not abandon the body.
        drop(writer);
        let mut frame = Frame::new();
        assert_eq!(read_once(&mut body, &mut frame, &cancel).await, [1, 2, 3]);
        assert!(frame.is_end());
        // A later read marks the end again and adds nothing.
        let mut next = Frame::new();
        body.read(&mut next, &cancel).await.unwrap();
        assert!(next.is_empty() && next.is_end());

        // Data written before the writer finished is read without the end,
        // which a later read marks alone.
        let (mut body, mut writer) = BodyReader::bounded(128, 2);
        writer.write_all(&[5], &cancel).await.unwrap();
        let mut frame = Frame::new();
        assert_eq!(read_once(&mut body, &mut frame, &cancel).await, [5]);
        assert!(!frame.is_end());
        writer.close_write(None);
        body.read(&mut frame, &cancel).await.unwrap();
        assert!(frame.is_empty() && frame.is_end());

        // The end alone needs no data, nor room for any.
        let (mut body, mut writer) = BodyReader::bounded(1, 1);
        writer.write_all(&[6], &cancel).await.unwrap();
        let mut frame = Frame::new();
        frame.end(None);
        writer.write(&mut frame, &cancel).await.unwrap();
        let collected = collect(&mut body, &cancel).await.unwrap();
        assert_eq!((collected.data, collected.reads), (vec![6], 1));
    });
}

#[test]
fn close_preserves_queued_data_and_abort_discards_it() {
    block_on(async {
        let cancel = Cancellation::never();
        // Closing without an error preserves queued data.
        let (mut body, mut writer) = BodyReader::bounded(128, 4);
        writer.write_all(b"abc", &cancel).await.unwrap();
        writer.close_write(None);
        assert_eq!(collect(&mut body, &cancel).await.unwrap().data, b"abc");

        // Aborting discards queued data, and the reader sees the abandonment.
        let (mut body, mut writer) = BodyReader::bounded(128, 4);
        writer.write_all(b"abc", &cancel).await.unwrap();
        writer.abort();
        assert!(matches!(
            body.read(&mut Frame::new(), &cancel).await,
            Err(BodyError::Abandoned)
        ));

        // Dropping an unfinished writer abandons the body.
        let (mut body, mut writer) = BodyReader::bounded(128, 4);
        writer.write_all(b"abc", &cancel).await.unwrap();
        drop(writer);
        assert!(matches!(
            body.read(&mut Frame::new(), &cancel).await,
            Err(BodyError::Abandoned)
        ));

        // Closing the reader abandons the writer's further writes.
        let (mut body, mut writer) = BodyReader::bounded(128, 4);
        body.close(None);
        assert!(matches!(
            writer.write_all(b"abc", &cancel).await,
            Err(BodyError::Abandoned)
        ));
    });
}

#[test]
fn a_cancelled_write_leaves_unqueued_data_in_the_frame() {
    block_on(async {
        let never = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(8, 1);
        // One piece fills the chunk limit, so the next write must wait.
        writer.write_all(b"abc", &never).await.unwrap();
        let cancel = Cancellation::new();
        let mut frame = Frame::from(vec![0u8; 2]);
        {
            let mut pending = pin!(writer.write(&mut frame, &cancel));
            assert!(poll_once(pending.as_mut()).await.is_none());
            cancel.cancel();
            assert!(matches!(
                poll_once(pending.as_mut()).await,
                Some(Err(BodyError::Cancelled))
            ));
        }
        // Nothing was queued, so the frame keeps both bytes.
        assert_eq!(frame.len(), 2);

        // Own-buffer data queues what fits before waiting, and keeps the rest.
        let (mut other, mut partial) = BodyReader::bounded(8, 4);
        let cancel = Cancellation::new();
        let mut frame = Frame::new();
        frame.extend(&[9; 20]);
        {
            let mut pending = pin!(partial.write(&mut frame, &cancel));
            assert!(poll_once(pending.as_mut()).await.is_none());
            cancel.cancel();
            assert!(matches!(pending.await, Err(BodyError::Cancelled)));
        }
        assert_eq!(frame.len(), 12);
        let mut read = Frame::new();
        assert_eq!(read_once(&mut other, &mut read, &never).await, [9; 8]);

        // The cancelled write closed nothing: the queued data remains, and the
        // frame's data can still be written after it.
        assert_eq!(
            read_once(&mut body, &mut Frame::new(), &never).await,
            b"abc"
        );
        let mut frame = Frame::from(vec![0u8; 2]);
        frame.end(None);
        writer.write(&mut frame, &never).await.unwrap();
        let collected = collect(&mut body, &never).await.unwrap();
        assert_eq!(collected.data, [0, 0]);
    });
}

#[test]
fn try_read_takes_queued_data_without_waiting() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(128, 4);
        // Nothing is queued, so there is nothing to take.
        let mut frame = Frame::new();
        assert!(!body.try_read(&mut frame).unwrap());
        assert!(frame.is_empty() && !frame.is_end());
        writer.write_all(b"hello", &cancel).await.unwrap();
        assert!(body.try_read(&mut frame).unwrap());
        assert_eq!(frame.data(), b"hello");
        assert!(!frame.is_end());
        frame.advance(frame.len());
        assert!(!body.try_read(&mut frame).unwrap());
        // Once the writer has finished, a try marks the end.
        writer.close_write(None);
        assert!(body.try_read(&mut frame).unwrap());
        assert!(frame.is_empty() && frame.is_end());

        // An aborted body's try reports the error.
        let (mut body, mut writer) = BodyReader::bounded(128, 4);
        writer.abort();
        assert!(matches!(
            body.try_read(&mut Frame::new()),
            Err(BodyError::Abandoned)
        ));
    });
}

#[test]
fn forwarding_through_the_writable_trait_moves_data_and_trailers_without_a_copy() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut input, mut producer) = BodyReader::bounded(4096, 2);
        let (mut output, mut writer) = BodyReader::bounded(4096, 2);
        let data = vec![42u8; 128];
        let data_pointer = data.as_ptr();
        let fields = Fields::try_from_pairs([("x-result", vec![b'a'; 512])]).unwrap();
        let field_pointer = fields.pairs()[0].value().as_ptr();
        producer
            .write(&mut Frame::from(data), &cancel)
            .await
            .unwrap();
        let mut frame = Frame::new();
        frame.end(Some(fields));
        producer.write(&mut frame, &cancel).await.unwrap();
        drop(producer);

        // Exercise the generic writable trait, rather than relying on an
        // inherent method.
        async fn forward<W: WritableBody>(
            writer: &mut W,
            frame: &mut Frame<'_>,
            cancel: &Cancellation,
        ) -> Result<(), W::Error> {
            writer.write(frame, cancel).await
        }
        let mut frame = Frame::new().with_threshold(0);
        loop {
            input.read(&mut frame, &cancel).await.unwrap();
            let end = frame.is_end();
            forward(&mut writer, &mut frame, &cancel).await.unwrap();
            // The write accepts all of the frame's data.
            assert!(frame.is_empty());
            if end {
                break;
            }
        }
        drop(writer);
        let mut frame = Frame::new().with_threshold(0);
        output.read(&mut frame, &cancel).await.unwrap();
        assert_eq!(frame.data().as_ptr(), data_pointer);
        assert_eq!(frame.len(), 128);
        assert!(frame.is_end());
        let trailers = frame.take_trailers().expect("trailers with the end");
        assert_eq!(trailers.pairs()[0].value().as_ptr(), field_pointer);
    });
}

#[test]
fn messages_deliver_trailers_without_mutating_the_initial_head() {
    block_on(async {
        let cancel = Cancellation::never();
        let (body, mut writer) = BodyReader::bounded(128, 1);
        let mut request = Request::new(Method::POST, "/", body);
        request.fields.add("x-initial", "initial").unwrap();
        let mut frame = Frame::new();
        frame.end(Some(trailers("x-tail", "tail")));
        writer.write(&mut frame, &cancel).await.unwrap();
        let mut frame = Frame::new();
        request.read(&mut frame, &cancel).await.unwrap();
        assert!(frame.is_empty() && frame.is_end());
        let fields = frame.take_trailers().expect("owned trailers");
        assert!(!request.fields.contains("x-tail"));
        assert_eq!(request.fields.len(), 1);
        let mut headers = base_http::HttpHeaders::new(request.fields.clone());
        headers.append_trailers(fields).unwrap();
        assert_eq!(headers.trailers()[0].value(), b"tail");
        assert_eq!(request.fields.len(), 1);
        let mut response = Response::new(Status::OK, request.body);
        let mut frame = Frame::new();
        response.read(&mut frame, &cancel).await.unwrap();
        assert!(frame.is_empty() && frame.is_end());
        assert!(frame.take_trailers().is_none());
    });
}
