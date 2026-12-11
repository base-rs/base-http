// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! `Frame` and `Shared` as the crate's consumers use them: reading a body into
//! a reused frame, taking data a segment at a time, and sharing bytes through
//! a `BufferedBody`. The internals' unit tests cover storage, growth and
//! compaction; these cover the public surface.

use base_http::body::{BufferedBody, Frame, ReadableBody, Segment, Shared};
use base_scheduler::Cancellation;
use futures_lite::future::block_on;
use std::sync::Arc;

#[test]
fn a_frame_holds_one_given_segment_after_its_own_data() {
    // A give of at least the threshold, the read size, is held as the given
    // segment; smaller data is copied into the own buffer.
    let mut frame = Frame::with_read_size(8);
    frame.extend(b"head");
    let given = b"abcdefgh".to_vec();
    let address = given.as_ptr();
    frame.give(given);
    assert_eq!(frame.len(), 12);
    // The data is read a segment at a time, the own buffer's first.
    assert_eq!(frame.data(), b"head");
    frame.advance(4);
    assert_eq!(frame.data(), b"abcdefgh");
    assert_eq!(frame.data().as_ptr(), address);
    frame.advance(8);
    assert!(frame.is_empty());
}

#[test]
fn data_mut_gathers_both_segments_into_the_own_buffer() {
    let mut frame = Frame::with_read_size(4);
    frame.extend(b"head");
    frame.give(b"tail".to_vec());
    // Two segments before gathering.
    assert_eq!(frame.data(), b"head");
    assert_eq!(frame.data_mut(), b"headtail");
    // The gathered data is contiguous and mutable.
    frame.data_mut()[0] = b'H';
    let data = frame.data();
    assert_eq!(data, b"Headtail");
    let address = data.as_ptr();
    assert_eq!(frame.data_mut().as_ptr(), address);
}

#[test]
fn a_reused_frame_reads_several_bodies_in_turn() {
    let mut frame = Frame::new();
    for expected in [b"one".to_vec(), b"two".to_vec()] {
        let mut body = BufferedBody::from(expected.clone());
        let mut data = Vec::new();
        loop {
            block_on(body.read(&mut frame, &Cancellation::never())).unwrap();
            while !frame.is_empty() {
                let chunk = frame.data();
                data.extend_from_slice(chunk);
                frame.advance(chunk.len());
            }
            if frame.is_end() {
                break;
            }
        }
        assert_eq!(data, expected);
        // An ended frame must be reset before it reads another body.
        frame.reset();
        assert!(!frame.is_end());
    }
}

#[test]
fn give_below_the_threshold_copies_into_the_own_buffer() {
    let mut frame = Frame::with_read_size(16);
    let small = b"tiny".to_vec();
    let address = small.as_ptr();
    frame.give(small);
    // Copied into the own buffer, not held as the given segment.
    assert_ne!(frame.data().as_ptr(), address);
    assert_eq!(frame.data(), b"tiny");
    // The own buffer's data is taken as a copy, so the frame keeps its buffer.
    let segment = frame.take_segment().expect("the own buffer's data");
    assert_eq!(segment, Segment::from(b"tiny".to_vec()));
    assert!(frame.is_empty());
    assert!(frame.take_segment().is_none());
}

#[test]
fn producer_frames_and_segments_move_owned_data_without_a_copy() {
    let data = b"hello".to_vec();
    let address = data.as_ptr();
    let mut frame = Frame::from(data);
    assert_eq!(frame.data().as_ptr(), address);
    let segment = frame.take_segment().expect("the given segment");
    assert!(frame.is_empty());
    let vector = segment.into_vec();
    assert_eq!(vector.as_ptr(), address);
}

#[test]
fn shared_bytes_convert_from_their_owners_without_a_copy() {
    let vector = b"hello world".to_vec();
    let address = vector.as_ptr();
    let shared = Shared::from(vector);
    assert_eq!(shared.as_ptr(), address);
    let text = String::from("hello");
    let address = text.as_ptr();
    assert_eq!(Shared::from(text).as_ptr(), address);
    let text: &'static str = "hello";
    assert_eq!(Shared::from(text).as_ptr(), text.as_ptr());
    let slice: Arc<[u8]> = Arc::from(&b"hello"[..]);
    assert_eq!(Shared::from(Arc::clone(&slice)).as_ptr(), slice.as_ptr());
    // A shared owner of any bytes is held through `from_owner`, which shares
    // the owner rather than taking it.
    let owner = Arc::new(String::from("owned text"));
    let held = Shared::from_owner(Arc::clone(&owner));
    assert_eq!(held.as_ptr(), owner.as_ptr());
    assert_eq!(held, b"owned text".to_vec());
    assert_eq!(owner.as_str(), "owned text");
    // Static bytes and their `Shared` compare equal to the bytes.
    assert_eq!(Shared::from_static(b"hello world"), b"hello world"[..]);
    assert_eq!(
        Shared::from(&b"hello world"[..]),
        Shared::from_static(b"hello world")
    );
}

#[test]
fn a_body_gives_its_shared_chunks_to_the_frame_without_copying() {
    // A `Shared` built from an `Arc<Vec>` keeps the vector's bytes, so the
    // pointer the frame sees is the vector's pointer: no copy.
    let vector: Arc<Vec<u8>> = Arc::new(vec![7u8; Frame::READ_SIZE]);
    let address = vector.as_ptr();
    let mut body = BufferedBody::from(Shared::from(vector));
    let mut frame = Frame::new();
    block_on(body.read(&mut frame, &Cancellation::never())).unwrap();
    // The chunk is at least the frame's threshold, so it was given, not copied.
    assert_eq!(frame.data().as_ptr(), address);
    assert!(frame.is_end());
}

#[test]
fn a_borrowing_frame_holds_what_does_not_fit_as_its_given_segment() {
    let mut buffer = [0u8; 4];
    let mut frame = Frame::borrowing(&mut buffer);
    let mut body = BufferedBody::new([&b"ab"[..], b"cdefgh"]);
    let never = Cancellation::never();
    // The first chunk fits the slice, so it is copied there.
    block_on(body.read(&mut frame, &never)).unwrap();
    assert_eq!(frame.data(), b"ab");
    assert!(!frame.is_full());
    frame.advance(2);
    // The second does not, so the frame holds it and is then full.
    block_on(body.read(&mut frame, &never)).unwrap();
    assert_eq!(frame.data(), b"cdefgh");
    assert!(frame.is_full());
    assert!(frame.is_end());
}
