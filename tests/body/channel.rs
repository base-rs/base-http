// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The channel (`BodyReader`/`BodyWriter`): given data moves without a copy,
//! a buffer's own data is queued in pieces that fit the size limit, trailers
//! travel with the end, and a cancelled write leaves unqueued data in its
//! buffer.

use base_http::body::{
    Available, BodyError, BodyReader, BufferList, End, Read, ReadableBody, SharedBuffer,
    WritableBody,
};
use base_http::{Fields, Method, Request, Response, Status};
use base_http_fixtures::body::collect;
use base_scheduler::Cancellation;
use futures_lite::future::{block_on, poll_once, zip};
use std::pin::pin;

fn trailers(name: &str, value: &str) -> Fields {
    Fields::try_from_pairs([(name, value)]).expect("valid trailers")
}

// Read once into `buffer`, returning the data it added and the read.
async fn read_once(
    body: &mut BodyReader,
    buffer: &mut BufferList,
    cancel: &Cancellation,
) -> (Vec<u8>, Read) {
    let next = body
        .read(buffer, usize::MAX, cancel)
        .await
        .expect("read the body");
    let mut data = Vec::new();
    while !buffer.is_empty() {
        let chunk = buffer.front().unwrap_or_default();
        data.extend_from_slice(chunk);
        let n = chunk.len();
        buffer.advance(n);
    }
    (data, next)
}

#[test]
fn given_data_moves_without_a_copy() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(8192, 4);
        let data = vec![42u8; 2048];
        let address = data.as_ptr();
        writer
            .write(&mut BufferList::from(data), None, &cancel)
            .await
            .unwrap();
        // Shared bytes move by their handle, too.
        static BYTES: [u8; 2048] = [7; 2048];
        writer
            .write(
                &mut BufferList::from(SharedBuffer::from(&BYTES)),
                None,
                &cancel,
            )
            .await
            .unwrap();
        writer.close_write(None);

        // A read gives each queued piece to the buffer as a given segment,
        // so it holds the same bytes the producer built; it takes every
        // piece ready, and the end with them.
        let mut buffer = BufferList::new();
        let next = body.read(&mut buffer, usize::MAX, &cancel).await.unwrap();
        assert_eq!(next, Read::last(4096, None));
        assert_eq!(buffer.front().unwrap_or_default().as_ptr(), address);
        assert_eq!(buffer.front().unwrap_or_default(), &[42u8; 2048][..]);
        buffer.advance(2048);
        assert_eq!(buffer.front().unwrap_or_default().as_ptr(), BYTES.as_ptr());
        assert_eq!(buffer.len(), 2048);
    });
}

#[test]
fn given_data_is_read_without_a_copy_unless_small() {
    block_on(async {
        let cancel = Cancellation::never();
        let read_size = base_http::body::StreamBuffer::READ_SIZE;
        let (mut body, mut writer) = BodyReader::bounded(4 * read_size, 4);
        let small = vec![1u8; 128];
        let small_address = small.as_ptr();
        let large = vec![2u8; read_size];
        let large_address = large.as_ptr();
        writer
            .write(&mut BufferList::from(small), None, &cancel)
            .await
            .unwrap();
        writer
            .write(&mut BufferList::from(large), None, &cancel)
            .await
            .unwrap();
        writer.close_write(None);

        // Each piece is given to the reader's buffer as it was queued, and a
        // small one is copied into its own storage.
        let mut buffer = BufferList::new();
        let read = body.read(&mut buffer, usize::MAX, &cancel).await.unwrap();
        assert_eq!(read, Read::last(128 + read_size, None));
        assert_ne!(buffer.front().unwrap_or_default().as_ptr(), small_address);
        assert_eq!(buffer.front().unwrap_or_default(), &[1u8; 128][..]);
        assert_eq!(buffer.len(), 128 + read_size);
        buffer.advance(128);
        assert_eq!(buffer.front().unwrap_or_default().as_ptr(), large_address);
    });
}

#[test]
fn small_pieces_gather_in_the_readers_own_storage() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(4096, 8);
        for piece in [&b"one "[..], b"two ", b"three"] {
            writer
                .write(&mut BufferList::from(piece.to_vec()), None, &cancel)
                .await
                .unwrap();
        }
        writer.close_write(None);
        let mut buffer = BufferList::new();
        loop {
            if body
                .read(&mut buffer, usize::MAX, &cancel)
                .await
                .unwrap()
                .is_end()
            {
                break;
            }
        }
        // Each piece was copied after the last, into one segment.
        assert_eq!(
            buffer.segments().collect::<Vec<_>>(),
            [&b"one two three"[..]]
        );
    });
}

#[test]
fn a_read_limit_splits_a_queued_piece_without_a_copy() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(8192, 4);
        let data: Vec<u8> = (0..4096).map(|i| i as u8).collect();
        let expected = data.clone();
        let address = data.as_ptr();
        writer
            .write(&mut BufferList::from(data), None, &cancel)
            .await
            .unwrap();
        let mut buffer = BufferList::new();
        // A limit of 0 returns at once, with nothing.
        assert_eq!(body.try_read(&mut buffer, 0).unwrap(), None);
        assert_eq!(
            body.read(&mut buffer, 0, &cancel).await.unwrap(),
            Read::more(0)
        );
        let read = body.read(&mut buffer, 2048, &cancel).await.unwrap();
        assert_eq!(read, Read::more(2048));
        assert_eq!(
            (
                buffer.front().unwrap_or_default(),
                buffer.front().unwrap_or_default().as_ptr()
            ),
            (&expected[..2048], address)
        );
        buffer.clear();
        writer.close_write(None);
        // The rest stays queued, and is the last data.
        let read = body.read(&mut buffer, 8192, &cancel).await.unwrap();
        assert_eq!(read, Read::last(2048, None));
        assert_eq!(
            (
                buffer.front().unwrap_or_default(),
                buffer.front().unwrap_or_default().as_ptr()
            ),
            (&expected[2048..], address.wrapping_add(2048))
        );
        // A finished body's end is known at a limit of 0.
        assert_eq!(body.try_read(&mut buffer, 0).unwrap(), Some(Read::ended()));
    });
}

#[test]
fn own_buffer_data_is_copied_in_pieces_that_fit_the_size_limit() {
    block_on(async {
        let cancel = Cancellation::never();
        // A size limit of 8 makes the writer split 20 bytes of its buffer's own
        // storage into pieces of at most 8 bytes, waiting for the reader to
        // take each.
        let (mut body, mut writer) = BodyReader::bounded(8, 8);
        let expected: Vec<u8> = (0..20).collect();
        let write = async {
            let mut buffer = BufferList::new();
            buffer.extend(&expected);
            writer
                .write(&mut buffer, Some(End::default()), &cancel)
                .await
                .unwrap();
            assert!(buffer.is_empty());
        };
        let read = async {
            let mut buffer = BufferList::new();
            let mut sizes = Vec::new();
            let mut data = Vec::new();
            loop {
                let (piece, next) = read_once(&mut body, &mut buffer, &cancel).await;
                if !piece.is_empty() {
                    sizes.push(piece.len());
                }
                data.extend(piece);
                if next.is_end() {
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
fn given_data_that_fits_the_size_limit_waits_for_room_and_moves_whole() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(16 * 1024, 8);
        let pieces: Vec<Vec<u8>> = (0..3u8).map(|byte| vec![byte; 10 * 1024]).collect();
        let addresses: Vec<usize> = pieces.iter().map(|piece| piece.as_ptr() as usize).collect();
        let producer = async {
            for piece in pieces {
                writer
                    .write(&mut BufferList::from(piece), None, &cancel)
                    .await
                    .unwrap();
            }
            writer.close_write(None);
        };
        let consumer = async {
            let mut buffer = BufferList::new();
            let mut received = Vec::new();
            loop {
                let next = body.read(&mut buffer, usize::MAX, &cancel).await.unwrap();
                while !buffer.is_empty() {
                    let piece = buffer.front().unwrap_or_default();
                    received.push((piece.as_ptr() as usize, piece.len()));
                    let n = piece.len();
                    buffer.advance(n);
                }
                if next.is_end() {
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
fn a_given_piece_larger_than_the_size_limit_is_shared_in_pieces_that_fit() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(2048, 8);
        let data: Vec<u8> = (0..6000).map(|i| i as u8).collect();
        let expected = data.clone();
        let address = data.as_ptr();
        let producer = async {
            let mut buffer = BufferList::from(data);
            writer
                .write(&mut buffer, Some(End::default()), &cancel)
                .await
                .unwrap();
        };
        let consumer = async {
            // Each piece is a view of the producer's bytes, never a copy.
            let mut buffer = BufferList::new();
            let mut offsets = Vec::new();
            let mut received = Vec::new();
            loop {
                let next = body.read(&mut buffer, usize::MAX, &cancel).await.unwrap();
                while !buffer.is_empty() {
                    let piece = buffer.front().unwrap_or_default();
                    assert!(piece.len() <= 2048, "{}", piece.len());
                    offsets.push(piece.as_ptr() as usize - address as usize);
                    received.extend_from_slice(piece);
                    let n = piece.len();
                    buffer.advance(n);
                }
                if next.is_end() {
                    return (offsets, received);
                }
            }
        };
        let ((), (offsets, received)) = futures_lite::future::zip(producer, consumer).await;
        assert_eq!(offsets, [0, 2048, 4096]);
        assert_eq!(received, expected);
    });
}

#[test]
fn trailers_larger_than_the_size_limit_fail_with_chunk_too_large() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(4, 8);
        // Trailers count their names and values against the size limit.
        let end = Some(End::with_trailers(trailers("x", "1234")));
        assert!(matches!(
            writer.write(&mut BufferList::new(), end, &cancel).await,
            Err(BodyError::ChunkTooLarge {
                length: 5,
                limit: 4,
            })
        ));
        // Refused with data, the write queues none of it, and leaves it in
        // the buffer.
        let mut data = BufferList::from(vec![9u8; 2]);
        let end = Some(End::with_trailers(trailers("x", "1234")));
        assert!(matches!(
            writer.write(&mut data, end, &cancel).await,
            Err(BodyError::ChunkTooLarge { .. })
        ));
        assert_eq!(data.len(), 2);
        assert_eq!(
            body.try_read(&mut BufferList::new(), usize::MAX).unwrap(),
            None
        );
        // The channel stays usable: a smaller write succeeds.
        writer
            .write(&mut BufferList::from(vec![1u8; 2]), None, &cancel)
            .await
            .unwrap();
        writer.close_write(None);
        let collected = collect(&mut body, &cancel).await.unwrap();
        assert_eq!(collected.data, [1, 1]);
        assert!(collected.trailers.is_none());
    });
}

#[test]
fn write_all_queues_data_larger_than_the_size_limit_in_pieces() {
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
        writer
            .write(
                &mut BufferList::new(),
                Some(End::with_trailers(trailers("x-check", "1"))),
                &cancel,
            )
            .await
            .unwrap();
        // The writer finished before the read, so the last data, the end and
        // the trailers come in one read.
        let mut buffer = BufferList::new();
        let (data, next) = read_once(&mut body, &mut buffer, &cancel).await;
        assert_eq!(data, b"hello");
        let Some(trailers) = next.end.and_then(End::into_trailers) else {
            panic!("trailers with the end");
        };
        assert_eq!(trailers.values("x-check").next(), Some(&b"1"[..]));
        // Trailers come once; a later read reports the end without them.
        let next = body.read(&mut buffer, usize::MAX, &cancel).await.unwrap();
        assert!(next == Read::ended() && buffer.is_empty());
    });
}

#[test]
fn an_end_with_trailers_waits_for_room() {
    block_on(async {
        let never = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(4, 2);
        writer.write_all(&[1; 4], &never).await.unwrap();
        {
            let mut buffer = BufferList::new();
            let end = Some(End::with_trailers(trailers("x", "1")));
            let mut pending = pin!(writer.write(&mut buffer, end, &never));
            assert!(poll_once(pending.as_mut()).await.is_none());
        }
        let mut buffer = BufferList::new();
        let (data, next) = read_once(&mut body, &mut buffer, &never).await;
        assert_eq!(data, [1; 4]);
        // The dropped write did not end the body.
        assert_eq!(next.end, None);
        writer
            .write(
                &mut BufferList::new(),
                Some(End::with_trailers(trailers("x", "1"))),
                &never,
            )
            .await
            .unwrap();
        let cancelled = Cancellation::new();
        cancelled.cancel();
        assert!(matches!(
            body.read(&mut buffer, usize::MAX, &cancelled).await,
            Err(BodyError::Cancelled)
        ));
        let next = body.read(&mut buffer, usize::MAX, &never).await.unwrap();
        assert!(buffer.is_empty());
        let Some(trailers) = next.end.and_then(End::into_trailers) else {
            panic!("trailers with the end");
        };
        assert_eq!(trailers.values("x").next(), Some(&b"1"[..]));
    });
}

#[test]
fn the_end_is_marked_with_the_last_data_when_the_writer_has_finished() {
    block_on(async {
        let cancel = Cancellation::never();
        // Data and the end written in one write.
        let (mut body, mut writer) = BodyReader::bounded(128, 2);
        let mut buffer = BufferList::from(vec![1u8, 2, 3]);
        writer
            .write(&mut buffer, Some(End::default()), &cancel)
            .await
            .unwrap();
        assert!(buffer.is_empty());
        // The body is finished, so further writes fail.
        assert!(matches!(
            writer.write_all(&[4], &cancel).await,
            Err(BodyError::Closed)
        ));
        // Dropping the finished writer does not abandon the body.
        drop(writer);
        let mut buffer = BufferList::new();
        let (data, next) = read_once(&mut body, &mut buffer, &cancel).await;
        assert_eq!((data, next), (vec![1, 2, 3], Read::last(3, None)));
        // A later read reports the end again and adds nothing.
        let next = body.read(&mut buffer, usize::MAX, &cancel).await.unwrap();
        assert!(buffer.is_empty() && next == Read::ended());

        // Data written before the writer finished is read without the end,
        // which a later read marks alone.
        let (mut body, mut writer) = BodyReader::bounded(128, 2);
        writer.write_all(&[5], &cancel).await.unwrap();
        let mut buffer = BufferList::new();
        let (data, next) = read_once(&mut body, &mut buffer, &cancel).await;
        assert_eq!((data, next), (vec![5], Read::more(1)));
        writer.close_write(None);
        let next = body.read(&mut buffer, usize::MAX, &cancel).await.unwrap();
        assert!(buffer.is_empty() && next.is_end());

        // The end alone needs no data, nor room for any.
        let (mut body, mut writer) = BodyReader::bounded(1, 1);
        writer.write_all(&[6], &cancel).await.unwrap();
        writer
            .write(&mut BufferList::new(), Some(End::default()), &cancel)
            .await
            .unwrap();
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
            body.read(&mut BufferList::new(), usize::MAX, &cancel).await,
            Err(BodyError::Abandoned)
        ));

        // Dropping an unfinished writer abandons the body.
        let (mut body, mut writer) = BodyReader::bounded(128, 4);
        writer.write_all(b"abc", &cancel).await.unwrap();
        drop(writer);
        assert!(matches!(
            body.read(&mut BufferList::new(), usize::MAX, &cancel).await,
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
fn a_cancelled_write_leaves_unqueued_data_in_the_buffer() {
    block_on(async {
        let never = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(8, 1);
        // One piece fills the chunk count limit, so the next write must wait.
        writer.write_all(b"abc", &never).await.unwrap();
        let cancel = Cancellation::new();
        let mut buffer = BufferList::from(vec![0u8; 2]);
        {
            let mut pending = pin!(writer.write(&mut buffer, None, &cancel));
            assert!(poll_once(pending.as_mut()).await.is_none());
            cancel.cancel();
            assert!(matches!(
                poll_once(pending.as_mut()).await,
                Some(Err(BodyError::Cancelled))
            ));
        }
        // Nothing was queued, so the buffer keeps both bytes.
        assert_eq!(buffer.len(), 2);

        // Own-buffer data queues what fits before waiting, and keeps the rest.
        let (mut other, mut partial) = BodyReader::bounded(8, 4);
        let cancel = Cancellation::new();
        let mut buffer = BufferList::new();
        buffer.extend(&[9; 20]);
        {
            let mut pending = pin!(partial.write(&mut buffer, None, &cancel));
            assert!(poll_once(pending.as_mut()).await.is_none());
            cancel.cancel();
            assert!(matches!(pending.await, Err(BodyError::Cancelled)));
        }
        assert_eq!(buffer.len(), 12);
        let mut read = BufferList::new();
        let (data, _) = read_once(&mut other, &mut read, &never).await;
        assert_eq!(data, [9; 8]);

        // The cancelled write closed nothing: the queued data remains, and the
        // buffer's data can still be written after it.
        let (data, _) = read_once(&mut body, &mut BufferList::new(), &never).await;
        assert_eq!(data, b"abc");
        let mut buffer = BufferList::from(vec![0u8; 2]);
        writer
            .write(&mut buffer, Some(End::default()), &never)
            .await
            .unwrap();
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
        let mut buffer = BufferList::new();
        assert_eq!(body.try_read(&mut buffer, usize::MAX).unwrap(), None);
        assert!(buffer.is_empty());
        writer.write_all(b"hello", &cancel).await.unwrap();
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::more(5))
        );
        assert_eq!(buffer.front().unwrap_or_default(), b"hello");
        buffer.advance(5);
        assert_eq!(body.try_read(&mut buffer, usize::MAX).unwrap(), None);
        // Once the writer has finished, a try reports the end.
        writer.close_write(None);
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::ended())
        );
        assert!(buffer.is_empty());

        // An aborted body's try reports the error.
        let (mut body, mut writer) = BodyReader::bounded(128, 4);
        writer.abort();
        assert!(matches!(
            body.try_read(&mut BufferList::new(), usize::MAX),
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
        let data = vec![42u8; 2048];
        let data_pointer = data.as_ptr();
        let fields = Fields::try_from_pairs([("x-result", vec![b'a'; 512])]).unwrap();
        let field_pointer = fields.pairs()[0].value().as_ptr();
        producer
            .write(&mut BufferList::from(data), None, &cancel)
            .await
            .unwrap();
        producer
            .write(
                &mut BufferList::new(),
                Some(End::with_trailers(fields)),
                &cancel,
            )
            .await
            .unwrap();
        drop(producer);

        // Exercise the generic writable trait, rather than relying on an
        // inherent method.
        async fn forward<W: WritableBody>(
            writer: &mut W,
            buffer: &mut BufferList,
            end: Option<End>,
            cancel: &Cancellation,
        ) -> Result<(), W::Error> {
            writer.write(buffer, end, cancel).await
        }
        let mut buffer = BufferList::new();
        loop {
            let next = input.read(&mut buffer, usize::MAX, &cancel).await.unwrap();
            let end = next.is_end();
            forward(&mut writer, &mut buffer, next.end, &cancel)
                .await
                .unwrap();
            // The write accepts all of the buffer's data.
            assert!(buffer.is_empty());
            if end {
                break;
            }
        }
        drop(writer);
        let mut buffer = BufferList::new();
        let next = output.read(&mut buffer, usize::MAX, &cancel).await.unwrap();
        assert_eq!(buffer.front().unwrap_or_default().as_ptr(), data_pointer);
        assert_eq!(buffer.len(), 2048);
        let Some(trailers) = next.end.and_then(End::into_trailers) else {
            panic!("trailers with the end");
        };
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
        writer
            .write(
                &mut BufferList::new(),
                Some(End::with_trailers(trailers("x-tail", "tail"))),
                &cancel,
            )
            .await
            .unwrap();
        let mut buffer = BufferList::new();
        let next = request
            .read(&mut buffer, usize::MAX, &cancel)
            .await
            .unwrap();
        assert!(buffer.is_empty());
        let Some(fields) = next.end.and_then(End::into_trailers) else {
            panic!("owned trailers");
        };
        assert!(!request.fields.contains("x-tail"));
        assert_eq!(request.fields.len(), 1);
        let mut headers = base_http::HttpHeaders::new(request.fields.clone());
        headers.append_trailers(fields).unwrap();
        assert_eq!(headers.trailers()[0].value(), b"tail");
        assert_eq!(request.fields.len(), 1);
        let mut response = Response::new(Status::OK, request.body);
        let mut buffer = BufferList::new();
        let next = response
            .read(&mut buffer, usize::MAX, &cancel)
            .await
            .unwrap();
        assert!(buffer.is_empty() && next == Read::ended());
    });
}

#[test]
fn a_promise_holds_while_the_writer_queues_more() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        writer.write_all(b"abc", &cancel).await.unwrap();
        let available = body.available();
        assert_eq!(available, Available::more(3));
        // More arrives between the promise and the read, as from another
        // worker; the read adds what was promised, at any limit.
        writer.write_all(b"de", &cancel).await.unwrap();
        assert_eq!(body.available(), available);
        let mut buffer = BufferList::new();
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::more(3))
        );
        assert_eq!(&*buffer.make_contiguous(), b"abc");
        assert_eq!(body.available(), Available::more(2));
    });
}

#[test]
fn a_promise_holds_through_a_failure_after_it() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        writer.write_all(b"abc", &cancel).await.unwrap();
        assert_eq!(body.available(), Available::more(3));
        writer.abort();
        // The promised read does not fail; the next one does.
        let mut buffer = BufferList::new();
        assert_eq!(body.try_read(&mut buffer, 2).unwrap(), Some(Read::more(2)));
        assert!(matches!(
            body.try_read(&mut buffer, usize::MAX),
            Err(BodyError::Abandoned)
        ));
        assert!(body.is_empty());
        assert_eq!(body.available(), Available::UNKNOWN);
    });
}

#[test]
fn an_end_is_promised_only_without_trailers() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        let mut data = BufferList::from(b"abc".to_vec());
        writer
            .write(&mut data, Some(End::new()), &cancel)
            .await
            .unwrap();
        assert_eq!(body.available(), Available::last(3));
        // A read short of the promise does not end the body.
        let mut buffer = BufferList::new();
        assert_eq!(body.try_read(&mut buffer, 1).unwrap(), Some(Read::more(1)));
        assert_eq!(body.available(), Available::last(2));
        assert_eq!(
            body.try_read(&mut buffer, 2).unwrap(),
            Some(Read::last(2, None))
        );
        assert_eq!(body.try_read(&mut buffer, 2).unwrap(), Some(Read::ended()));

        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        let mut data = BufferList::from(b"abc".to_vec());
        let end = End::with_trailers(trailers("x-sum", "1"));
        writer.write(&mut data, Some(end), &cancel).await.unwrap();
        assert_eq!(body.available(), Available::more(3));
        let read = body.try_read(&mut BufferList::new(), usize::MAX).unwrap();
        assert_eq!(read, Some(Read::last(3, Some(trailers("x-sum", "1")))));
    });
}

#[test]
fn a_read_splits_a_piece_at_its_limit_and_keeps_the_rest_first() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        writer.write_all(b"abcdef", &cancel).await.unwrap();
        writer.write_all(b"gh", &cancel).await.unwrap();
        writer.close_write(None);
        let mut buffer = BufferList::new();
        let read = body.read(&mut buffer, 4, &cancel).await.unwrap();
        assert_eq!(read, Read::more(4));
        assert_eq!(body.available(), Available::last(4));
        let read = body.read(&mut buffer, usize::MAX, &cancel).await.unwrap();
        assert_eq!(read, Read::last(4, None));
        assert_eq!(&*buffer.make_contiguous(), b"abcdefgh");
    });
}

#[test]
fn data_crosses_threads_in_order_under_tight_limits() {
    const PIECES: usize = 20_000;
    let (mut body, mut writer) = BodyReader::bounded(37, 3);
    let producer = std::thread::spawn(move || {
        block_on(async {
            let cancel = Cancellation::never();
            let mut buffer = BufferList::new();
            for piece in 0..PIECES {
                // Pieces of 1 to 50 bytes, some longer than the size limit.
                let length = 1 + piece % 50;
                buffer.push(SharedBuffer::from(vec![piece as u8; length]));
                if piece % 3 == 0 {
                    writer.write(&mut buffer, None, &cancel).await.unwrap();
                }
            }
            let end = End::with_trailers(trailers("x-pieces", "all"));
            writer.write(&mut buffer, Some(end), &cancel).await.unwrap();
        })
    });
    block_on(async {
        let cancel = Cancellation::never();
        let mut buffer = BufferList::new();
        let mut limit = 0;
        let end = loop {
            limit = limit % 61 + 1;
            let read = body.read(&mut buffer, limit, &cancel).await.unwrap();
            assert!(read.size <= limit);
            if let Some(end) = read.end {
                break end;
            }
            assert_ne!(read.size, 0);
        };
        assert_eq!(end.trailers(), Some(&trailers("x-pieces", "all")));
        let data = buffer.make_contiguous();
        let mut at = 0;
        for piece in 0..PIECES {
            let length = 1 + piece % 50;
            assert!(
                data[at..at + length]
                    .iter()
                    .all(|&byte| byte == piece as u8)
            );
            at += length;
        }
        assert_eq!(at, data.len());
    });
    producer.join().unwrap();
}

#[test]
fn both_halves_may_be_shared_between_threads() {
    fn shared<T: Send + Sync>() {}
    shared::<BodyReader>();
    shared::<base_http::body::BodyWriter>();
}

#[test]
fn a_failure_before_a_parked_read_runs_discards_what_was_queued() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        let mut buffer = BufferList::new();
        {
            let mut read = pin!(body.read(&mut buffer, usize::MAX, &cancel));
            assert!(poll_once(read.as_mut()).await.is_none());
            // Data, then the failure, both before the parked read runs.
            writer.write_all(b"abc", &cancel).await.unwrap();
            writer.abort();
            assert!(matches!(read.await, Err(BodyError::Abandoned)));
        }
        assert!(buffer.is_empty());
    });
}

#[test]
fn a_promised_read_at_a_limit_of_0_adds_nothing() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        writer.write_all(b"abc", &cancel).await.unwrap();
        let mut buffer = BufferList::new();
        assert_eq!(body.available(), Available::more(3));
        assert_eq!(body.try_read(&mut buffer, 0).unwrap(), Some(Read::more(0)));
        // So does a read of a promised end's first part.
        writer.close_write(None);
        assert_eq!(body.available(), Available::last(3));
        assert_eq!(body.try_read(&mut buffer, 1).unwrap(), Some(Read::more(1)));
        assert_eq!(body.available(), Available::last(2));
        assert_eq!(body.try_read(&mut buffer, 0).unwrap(), Some(Read::more(0)));
        assert!(buffer.len() == 1);
    });
}

#[test]
fn a_read_before_the_first_write_wakes_for_its_piece() {
    let (mut body, mut writer) = BodyReader::bounded(64, 4);
    let never = Cancellation::never();
    let mut buffer = BufferList::new();
    block_on(async {
        let mut read = pin!(body.read(&mut buffer, usize::MAX, &never));
        assert!(poll_once(read.as_mut()).await.is_none());
        writer.write_all(b"abc", &never).await.unwrap();
        assert_eq!(read.await.unwrap(), Read::more(3));
    });
    assert_eq!(buffer.front(), Some(&b"abc"[..]));
}

#[test]
fn a_read_before_any_write_wakes_for_an_end_without_data() {
    let never = Cancellation::never();
    for close in 0..4 {
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        let mut buffer = BufferList::new();
        let read = block_on(async {
            let mut read = pin!(body.read(&mut buffer, usize::MAX, &never));
            assert!(poll_once(read.as_mut()).await.is_none());
            match close {
                0 => writer.close_write(None),
                1 => {
                    let end = End::with_trailers(trailers("checksum", "1"));
                    writer
                        .write(&mut BufferList::new(), Some(end), &never)
                        .await
                        .unwrap();
                }
                2 => writer.abort(),
                _ => drop(writer),
            }
            read.await
        });
        match close {
            0 => assert_eq!(read.unwrap(), Read::last(0, None)),
            1 => assert_eq!(
                read.unwrap(),
                Read::last(0, Some(trailers("checksum", "1")))
            ),
            _ => assert!(matches!(read, Err(BodyError::Abandoned))),
        }
        assert!(body.is_empty());
    }
}

#[test]
fn a_reader_closed_before_taking_the_queue_lets_go_of_it() {
    let never = Cancellation::never();
    for error in [None, Some(BodyError::Abandoned)] {
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        let data: std::sync::Arc<[u8]> = std::sync::Arc::from(&b"abc"[..]);
        let mut buffer = BufferList::new();
        buffer.push(SharedBuffer::from(std::sync::Arc::clone(&data)));
        block_on(writer.write(&mut buffer, None, &never)).unwrap();
        assert_eq!(std::sync::Arc::strong_count(&data), 2);
        body.close(error);
        // The queued piece went with the queue the reader never took.
        assert_eq!(std::sync::Arc::strong_count(&data), 1);
        assert!(matches!(
            block_on(writer.write_all(b"d", &never)),
            Err(BodyError::Abandoned)
        ));
    }
}

#[test]
fn a_reader_gone_before_the_first_write_fails_it() {
    let never = Cancellation::never();
    let (body, mut writer) = BodyReader::bounded(64, 1);
    drop(body);
    assert!(matches!(
        block_on(writer.write_all(b"abc", &never)),
        Err(BodyError::Abandoned)
    ));
}

#[test]
fn a_body_not_yet_read_reports_what_the_writer_queued() {
    let never = Cancellation::never();
    let (mut body, mut writer) = BodyReader::bounded(64, 4);
    assert_eq!(body.available(), Available::UNKNOWN);
    assert!(!body.is_empty());
    block_on(writer.write_all(b"abc", &never)).unwrap();
    assert!(!body.is_empty());
    assert_eq!(body.available(), Available::more(3));
    writer.close_write(None);
    // The promise stands, and the next read keeps it, finding the end too.
    assert_eq!(body.available(), Available::more(3));
    let mut buffer = BufferList::new();
    assert_eq!(
        body.try_read(&mut buffer, usize::MAX).unwrap(),
        Some(Read::last(3, None))
    );

    // Ended without data, before any read.
    let (body, mut writer) = BodyReader::bounded(64, 4);
    writer.close_write(None);
    assert!(body.is_empty());
    assert_eq!(body.available(), Available::last(0));
}

#[test]
#[should_panic(expected = "body chunk count limit is above the queue's length limit")]
fn a_chunk_count_limit_above_the_queue_length_limit_panics_where_it_is_given() {
    let _ = BodyReader::bounded(1, base_scheduler::QUEUE_LENGTH_LIMIT + 1);
}

#[test]
#[should_panic(expected = "body chunk count limit is above the queue's length limit")]
fn with_length_checks_the_chunk_count_limit_too() {
    let _ = BodyReader::with_length(1, usize::MAX, 0);
}

#[test]
fn a_writer_waiting_again_for_room_wakes_when_the_reader_closes() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(4, 1);
        writer.write_all(b"full", &cancel).await.unwrap();
        let mut more = BufferList::from(b"more".to_vec());
        let mut buffer = BufferList::new();
        {
            // The first wait says it waits, and a read wakes it.
            let mut write = pin!(writer.write(&mut more, None, &cancel));
            assert!(poll_once(write.as_mut()).await.is_none());
            body.try_read(&mut buffer, usize::MAX).unwrap();
            assert!(matches!(poll_once(write.as_mut()).await, Some(Ok(()))));
        }
        // The second finds that said already, and the reader's close, with
        // an error, wakes it all the same.
        let mut last = BufferList::from(b"last".to_vec());
        let mut write = pin!(writer.write(&mut last, None, &cancel));
        assert!(poll_once(write.as_mut()).await.is_none());
        body.close(Some(BodyError::Cancelled));
        assert!(matches!(write.await, Err(BodyError::Cancelled)));
    });
}

#[test]
fn a_failed_body_promises_nothing() {
    let never = Cancellation::never();
    let (mut body, mut writer) = BodyReader::bounded(64, 4);
    block_on(writer.write_all(b"a", &never)).unwrap();
    let mut buffer = BufferList::new();
    assert_eq!(
        body.try_read(&mut buffer, usize::MAX).unwrap(),
        Some(Read::more(1))
    );
    block_on(writer.write_all(b"b", &never)).unwrap();
    writer.close_write(Some(BodyError::Closed));
    assert_eq!(body.available(), Available::UNKNOWN);
    assert!(body.try_read(&mut buffer, usize::MAX).is_err());
}

#[test]
fn a_read_cancelled_before_the_first_write_fails_as_cancelled() {
    let (mut body, _writer) = BodyReader::bounded(64, 4);
    let cancellation = Cancellation::new();
    let mut buffer = BufferList::new();
    let mut reading = pin!(body.read(&mut buffer, usize::MAX, &cancellation));
    assert!(block_on(poll_once(reading.as_mut())).is_none());
    cancellation.cancel();
    assert!(matches!(block_on(reading), Err(BodyError::Cancelled)));
}

#[test]
fn a_read_cancelled_while_it_waits_for_a_piece_fails_as_cancelled() {
    let never = Cancellation::never();
    let (mut body, mut writer) = BodyReader::bounded(64, 4);
    block_on(writer.write_all(b"a", &never)).unwrap();
    let mut buffer = BufferList::new();
    assert_eq!(
        body.try_read(&mut buffer, usize::MAX).unwrap(),
        Some(Read::more(1))
    );
    // The queue is made and drained, so the read waits in it.
    let cancellation = Cancellation::new();
    let mut reading = pin!(body.read(&mut buffer, usize::MAX, &cancellation));
    assert!(block_on(poll_once(reading.as_mut())).is_none());
    cancellation.cancel();
    assert!(matches!(block_on(reading), Err(BodyError::Cancelled)));
}

#[test]
fn an_end_cancelled_while_its_trailers_wait_for_room_fails_as_cancelled() {
    let never = Cancellation::never();
    let (_body, mut writer) = BodyReader::bounded(4, 4);
    block_on(writer.write_all(b"abcd", &never)).unwrap();
    // The data fills the size limit, so the trailers wait for room.
    let cancellation = Cancellation::new();
    let mut buffer = BufferList::new();
    let end = Some(End::with_trailers(trailers("x", "1")));
    let mut ending = pin!(writer.write(&mut buffer, end, &cancellation));
    assert!(block_on(poll_once(ending.as_mut())).is_none());
    cancellation.cancel();
    assert!(matches!(block_on(ending), Err(BodyError::Cancelled)));
}

#[test]
fn a_failure_before_a_read_parked_in_the_queue_runs_discards_what_was_queued() {
    block_on(async {
        let cancel = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(64, 4);
        let mut buffer = BufferList::new();
        // The queue is made and drained, so the read parks in it.
        writer.write_all(b"x", &cancel).await.unwrap();
        assert_eq!(
            body.try_read(&mut buffer, usize::MAX).unwrap(),
            Some(Read::more(1))
        );
        buffer.clear();
        {
            let mut read = pin!(body.read(&mut buffer, usize::MAX, &cancel));
            assert!(poll_once(read.as_mut()).await.is_none());
            // Data, then the failure, both before the parked read runs.
            writer.write_all(b"abc", &cancel).await.unwrap();
            writer.abort();
            assert!(matches!(read.await, Err(BodyError::Abandoned)));
        }
        assert!(buffer.is_empty());
    });
}
