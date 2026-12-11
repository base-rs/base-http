// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

mod contract;
mod coverage;
mod error;
mod frame;
mod readable;
mod writable;

use base_http::body::{BufferedBody, EmptyBody, Frame, HeadBody, ReadableBody, Shared};
use base_scheduler::{Cancellation, Cancelled};
use futures_lite::future::block_on;
use std::sync::Arc;

// Read once, returning the data the read added and whether it marked the end.
async fn next_chunk<B: ReadableBody>(
    body: &mut B,
    cancellation: &Cancellation,
) -> Result<(Vec<u8>, bool), B::Error> {
    let mut frame = Frame::new();
    body.read(&mut frame, cancellation).await?;
    assert!(frame.take_trailers().is_none());
    let mut data = Vec::new();
    while !frame.is_empty() {
        let chunk = frame.data();
        data.extend_from_slice(chunk);
        frame.advance(chunk.len());
    }
    Ok((data, frame.is_end()))
}

#[test]
fn buffered_length_survives_consumption_close_and_rewind() {
    let mut body = BufferedBody::new([b"hello".to_vec(), b"world".to_vec()]);
    assert_eq!(body.length(), Some(10));
    assert!(body.is_ready());
    assert!(!body.is_empty());
    assert_eq!(body.read_chunk().as_deref(), Some(&b"hello"[..]));
    assert_eq!(body.length(), Some(10));
    body.close(None);
    assert!(body.is_empty());
    assert_eq!(body.read_chunk(), None);
    assert!(body.is_rewindable());
    assert!(body.rewind());
    assert_eq!(body.read_chunk().as_deref(), Some(&b"hello"[..]));
    assert_eq!(body.read_chunk().as_deref(), Some(&b"world"[..]));
    assert_eq!(body.read_chunk(), None);
    assert_eq!(body.length(), Some(10));
    assert!(body.is_ready());
}

#[test]
fn empty_chunks_are_skipped_and_the_end_comes_with_the_last_data() {
    let mut body = BufferedBody::new([Vec::<u8>::new()]);
    assert_eq!(body.length(), Some(0));
    // A body of only empty chunks is exhausted, since empty chunks are skipped.
    assert!(body.is_empty());
    // `read_chunk` still reports the empty chunk as given.
    let chunk = body.read_chunk().expect("an empty chunk is still a chunk");
    assert!(chunk.is_empty());
    assert_eq!(body.read_chunk(), None);
    // A read marks the end and adds nothing.
    let mut frame = Frame::new();
    block_on(body.read(&mut frame, &Cancellation::never())).unwrap();
    assert!(frame.is_empty() && frame.is_end());

    // Between and after data, empty chunks are skipped, so the last data's
    // read marks the end.
    let mut body = BufferedBody::new([&b"a"[..], b"", b"b", b""]);
    let never = Cancellation::never();
    assert_eq!(
        block_on(next_chunk(&mut body, &never)),
        Ok((b"a".to_vec(), false))
    );
    assert_eq!(
        block_on(next_chunk(&mut body, &never)),
        Ok((b"b".to_vec(), true))
    );
    assert_eq!(
        block_on(next_chunk(&mut body, &never)),
        Ok((Vec::new(), true))
    );
}

#[test]
fn returned_chunks_do_not_mutate_the_replay_source() {
    let mut body = BufferedBody::from(b"hello".to_vec());
    // The body still holds the chunk, so taking its bytes copies them.
    let mut chunk = body.read_chunk().expect("a chunk").into_vec();
    chunk.fill(b'x');
    body.rewind();
    assert_eq!(body.read_chunk().as_deref(), Some(&b"hello"[..]));
}

#[test]
fn immutable_shared_chunks_do_not_require_copying_payloads() {
    let original: Arc<[u8]> = Arc::from(&b"hello"[..]);
    let mut body = BufferedBody::from(Shared::from(Arc::clone(&original)));
    let returned = body.read_chunk().expect("a chunk");
    assert_eq!(returned.as_ptr(), original.as_ptr());
    assert_eq!(returned, b"hello");
}

#[test]
fn shared_chunks_are_readable_body_data() {
    let original: Arc<[u8]> = Arc::from(&b"hello"[..]);
    let mut body = BufferedBody::from(Shared::from(Arc::clone(&original)));
    // A frame that takes given data whole holds the shared bytes themselves.
    let mut frame = Frame::new().with_threshold(0);
    block_on(body.read(&mut frame, &Cancellation::never())).unwrap();
    assert_eq!(frame.data().as_ptr(), original.as_ptr());
    assert_eq!(frame.data(), b"hello");
    assert!(frame.is_end());
    // A shared buffer may have other owners, so taking it as a vector copies.
    let segment = frame.take_segment().expect("the given segment");
    let vector = segment.into_vec();
    assert_ne!(vector.as_ptr(), original.as_ptr());
    assert_eq!(vector, b"hello");
}

#[test]
fn buffered_representation_has_an_independent_cursor() {
    let mut body = BufferedBody::new([&b"one"[..], &b"two"[..]]);
    assert_eq!(body.read_chunk().as_deref(), Some(&b"one"[..]));
    let mut copy = body.buffered();
    assert_eq!(copy.read_chunk().as_deref(), Some(&b"one"[..]));
    assert_eq!(body.read_chunk().as_deref(), Some(&b"two"[..]));
}

#[test]
fn append_and_clear_keep_length_and_cursor_consistent() {
    let mut body = BufferedBody::from(b"one".to_vec());
    assert_eq!(body.length(), Some(3));
    body.close(None);
    body.write(b"two");
    assert!(!body.is_empty());
    assert_eq!(body.length(), Some(6));
    assert_eq!(body.read_chunk().as_deref(), Some(&b"two"[..]));
    body.clear();
    assert_eq!(body.length(), Some(0));
    assert!(body.is_empty());
    assert!(body.chunks().is_empty());
    assert!(body.rewind());
    assert_eq!(body.read_chunk(), None);
}

#[test]
fn unpolled_and_precancelled_reads_leave_the_body_unchanged() {
    let mut body = BufferedBody::from(b"hello".to_vec());
    let cancelled = Cancellation::new();
    cancelled.cancel();
    drop(next_chunk(&mut body, &Cancellation::never()));
    assert!(!body.is_empty());
    assert_eq!(block_on(next_chunk(&mut body, &cancelled)), Err(Cancelled));
    assert_eq!(
        block_on(next_chunk(&mut body, &Cancellation::never())),
        Ok((b"hello".to_vec(), true))
    );
}

#[test]
fn memory_body_reads_need_only_cancellation_and_return_send_futures() {
    fn require_send<T: Send>(future: T) -> T {
        future
    }
    let mut body = BufferedBody::from(&b"hello"[..]);
    let cancellation = Cancellation::never();
    let future = require_send(next_chunk(&mut body, &cancellation));
    // The last data's read marks the end, and a later read marks it again.
    assert_eq!(block_on(future), Ok((b"hello".to_vec(), true)));
    let future = require_send(next_chunk(&mut body, &cancellation));
    assert_eq!(block_on(future), Ok((Vec::new(), true)));
}

#[test]
fn head_captures_total_length_and_closes_its_source() {
    let mut source = BufferedBody::new([b"hello".to_vec(), b"world".to_vec()]);
    source.read_chunk();
    let mut head = HeadBody::for_body(&mut source);
    assert!(source.is_empty());
    assert_eq!(head.length(), Some(10));
    assert!(head.is_ready());
    assert!(head.is_empty());
    assert_eq!(
        block_on(next_chunk(&mut head, &Cancellation::never())),
        Ok((Vec::new(), true))
    );
    assert_eq!(head.length(), Some(10));
}

#[test]
fn empty_and_unknown_length_head_remain_distinct() {
    let mut empty = EmptyBody;
    assert_eq!(empty.length(), Some(0));
    assert!(empty.is_ready());
    assert!(empty.is_empty());
    assert_eq!(
        block_on(next_chunk(&mut empty, &Cancellation::never())),
        Ok((Vec::new(), true))
    );
    let mut head = HeadBody::new(None);
    assert_eq!(head.length(), None);
    assert!(head.is_ready());
    assert!(head.is_empty());
    assert_eq!(
        block_on(next_chunk(&mut head, &Cancellation::never())),
        Ok((Vec::new(), true))
    );
}

#[test]
fn buffered_storage_transitions_preserve_slices_replay_and_append_after_eof() {
    let mut body = BufferedBody::default();
    assert!(body.chunks().is_empty());
    body.write(b"one");
    assert_eq!(body.chunks(), [Shared::from(b"one")]);
    assert_eq!(body.read_chunk().as_deref(), Some(&b"one"[..]));
    body.write(b"two");
    body.write(b"three");
    assert_eq!(
        body.chunks(),
        [
            Shared::from(b"one"),
            Shared::from(b"two"),
            Shared::from(b"three")
        ]
    );
    assert_eq!(body.length(), Some(11));
    assert_eq!(body.read_chunk().as_deref(), Some(&b"two"[..]));
    let mut replay = body.buffered();
    body.clear();
    assert!(body.chunks().is_empty());
    body.write(b"");
    assert_eq!(body.read_chunk().as_deref(), Some(&b""[..]));
    assert_eq!(replay.read_chunk().as_deref(), Some(&b"one"[..]));
    assert!(
        BufferedBody::new(std::iter::empty::<&'static [u8]>())
            .chunks()
            .is_empty()
    );
}

#[test]
fn static_bodies_exclude_trailers_and_borrowing_preserves_the_capability() {
    fn borrowed<B: ReadableBody>(mut body: B) -> bool {
        let body = &mut body;
        <&mut B as ReadableBody>::may_have_trailers(&body)
    }
    assert!(!borrowed(EmptyBody));
    assert!(!borrowed(HeadBody::new(Some(100))));
    assert!(!borrowed(BufferedBody::from(b"hello".to_vec())));
    let (body, _writer) = base_http::body::BodyReader::bounded(128, 4);
    assert!(borrowed(body));
}
