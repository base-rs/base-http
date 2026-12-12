// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use std::sync::Arc;

fn own_length(frame: &Frame<'_>) -> usize {
    frame.own().len()
}

#[test]
fn spare_offers_the_read_size_compacting_kept_data() {
    let mut frame = Frame::with_read_size(8).with_front(4);
    assert_eq!(frame.spare().len(), 8);
    frame.spare()[..8].copy_from_slice(b"abcdefgh");
    frame.filled(8);
    frame.advance(5);
    assert_eq!(frame.spare().len(), 8);
    assert_eq!(frame.data(), b"fgh");
    assert!(frame.prepend(b"12"));
    assert_eq!(frame.data(), b"12fgh");
    assert!(!frame.prepend(b"12345"));
    frame.advance(5);
    assert!(frame.prepend(b"xy"));
    assert_eq!(frame.data(), b"xy");
}

#[test]
fn a_new_frame_allocates_what_the_body_needs() {
    let mut frame = Frame::new();
    assert_eq!(frame.spare_up_to(100).len(), 100);
    assert_eq!(own_length(&frame), 100);
    frame.filled(100);
    frame.advance(100);
    assert_eq!(frame.spare().len(), Frame::READ_SIZE);
    assert_eq!(frame.spare_up_to(0).len(), 1);
}

#[test]
fn gives_take_large_data_after_own_data() {
    let mut frame = Frame::with_read_size(4).with_front(2);
    frame.extend(b"head");
    frame.give(b"ab".to_vec());
    assert_eq!(frame.data(), b"headab");
    frame.give_shared(Shared::from(b"shared data".to_vec()));
    assert_eq!(frame.len(), 17);
    assert_eq!(frame.data(), b"headab");
    frame.advance(7);
    assert_eq!(frame.data(), b"hared data");
    // A second given segment gathers both into the own buffer.
    frame.give_shared(b"static");
    assert_eq!(frame.data(), b"hared datastatic");
    assert_eq!(frame.data_mut(), b"hared datastatic");
    frame.advance(16);
    assert!(frame.is_empty());
    // The own buffer, grown by gathering, returns to its read size.
    assert_eq!(own_length(&frame), 6);
    assert!(frame.prepend(b"xy"));
    frame.give(b"owned!".to_vec());
    assert_eq!(frame.data(), b"xy");
    frame.advance(2);
    frame.data_mut()[0] = b'O';
    assert_eq!(frame.data(), b"Owned!");
    frame.advance(6);
    assert!(frame.is_empty());
    assert_eq!(frame.spare().len(), 4);
    frame.give(Vec::new());
    assert!(frame.is_empty());
}

#[test]
fn spare_gathers_a_given_segment() {
    let mut frame = Frame::with_read_size(4);
    frame.give(b"given".to_vec());
    frame.spare()[0] = b'!';
    frame.filled(1);
    assert_eq!(frame.data(), b"given!");
    frame.give(b"large".to_vec());
    frame.reserve(64);
    assert_eq!(frame.data(), b"given!large");
    assert!(frame.spare().len() >= 64);
}

#[test]
fn slots_close_their_gap() {
    let mut frame = Frame::new().with_front(2);
    frame.extend(b"HEAD\r\n");
    frame.slot(18);
    frame.spare()[..3].copy_from_slice(b"abc");
    frame.filled(3);
    assert!(frame.prepend(b"<>"));
    frame.fill_slot(b"3\r\n");
    assert_eq!(frame.data(), b"<>HEAD\r\n3\r\nabc");
}

#[test]
fn slots_survive_compaction() {
    let mut frame = Frame::with_read_size(8);
    frame.extend(b"HEADHEAD");
    frame.advance(4);
    frame.slot(4);
    frame.spare()[..2].copy_from_slice(b"ab");
    frame.filled(2);
    frame.fill_slot(b"2\r\n");
    assert_eq!(frame.data(), b"HEAD2\r\nab");
}

#[test]
#[should_panic(expected = "advancing with a slot open")]
fn advancing_with_a_slot_open_panics() {
    let mut frame = Frame::new();
    frame.extend(b"HEAD");
    frame.slot(4);
    frame.advance(1);
}

#[test]
#[should_panic(expected = "reading into an ended frame")]
fn reading_into_an_ended_frame_panics() {
    let mut frame = Frame::new();
    frame.end(None);
    frame.spare();
}

#[test]
#[should_panic(expected = "giving to an ended frame")]
fn giving_to_an_ended_frame_panics() {
    let mut frame = Frame::new();
    frame.end(None);
    frame.give(b"late".to_vec());
}

#[test]
fn read_limits_leave_the_buffer_alone() {
    let mut frame = Frame::with_read_size(64);
    frame.set_read_limit(4);
    assert_eq!(frame.spare().len(), 4);
    frame.set_read_limit(0);
    assert!(frame.spare().is_empty());
    frame.set_read_limit(usize::MAX);
    assert_eq!(frame.spare().len(), 64);
    frame.set_read_size(8);
    assert_eq!(frame.spare().len(), 8);
}

#[test]
fn retained_room_survives_shrinking() {
    let mut frame = Frame::with_read_size(4);
    frame.retain(100);
    frame.reserve(100);
    frame.spare()[..100].fill(1);
    frame.filled(100);
    frame.advance(100);
    frame.reset();
    assert_eq!(own_length(&frame), 100);
    frame.retain(0);
    frame.reserve(100);
    frame.reset();
    assert_eq!(own_length(&frame), 4);
}

#[test]
fn ends_carry_trailers_once() {
    let mut frame = Frame::new();
    let mut trailers = Fields::new();
    trailers.add("x-check", "1").unwrap();
    frame.end(Some(trailers));
    assert!(frame.is_end());
    assert!(frame.take_trailers().is_some());
    assert!(frame.take_trailers().is_none());
    frame.extend(b"\r\n");
    frame.reset();
    assert!(!frame.is_end() && frame.is_empty());
}

#[test]
fn producer_frames_hold_their_data_without_a_copy() {
    let data = b"produced".to_vec();
    let address = data.as_ptr();
    let mut frame = Frame::from(data);
    assert_eq!(frame.data().as_ptr(), address);
    let Some(Piece::Owned(data)) = frame.take_piece(usize::MAX) else {
        panic!("owned data");
    };
    assert_eq!(data.as_ptr(), address);
    let mut frame = Frame::from(Shared::from_static(b"shared"));
    frame.advance(2);
    let Some(Piece::Shared(rest)) = frame.take_piece(usize::MAX) else {
        panic!("shared data");
    };
    assert_eq!(rest, b"ared");
    let mut frame = Frame::from(b"owned".to_vec());
    frame.advance(1);
    let Some(Piece::Owned(rest)) = frame.take_piece(usize::MAX) else {
        panic!("owned data");
    };
    assert_eq!(rest, b"wned");
    let mut frame = Frame::new();
    frame.extend(b"own");
    assert!(frame.take_piece(usize::MAX).is_none());
}

#[test]
fn borrowed_frames_copy_what_fits_and_hold_the_rest() {
    let mut slice = [0u8; 6];
    let mut frame = Frame::borrowing(&mut slice);
    frame.spare()[..2].copy_from_slice(b"ab");
    frame.filled(2);
    frame.give_shared(b"cd");
    assert!(!frame.is_full());
    assert_eq!(frame.data(), b"abcd");
    frame.give_shared(b"efgh");
    assert!(frame.is_full());
    assert!(frame.spare().is_empty());
    assert_eq!(frame.len(), 8);
    frame.extend(b"");
    let mut slice = [0u8; 2];
    let mut frame = Frame::borrowing(&mut slice);
    frame.spare().copy_from_slice(b"xy");
    frame.filled(2);
    assert!(frame.is_full());
    frame.extend(b"z");
    assert_eq!(frame.len(), 3);
}

#[test]
fn debug_shows_both_segments() {
    let mut frame = Frame::new();
    frame.extend(b"a");
    frame.give(vec![b'b'; Frame::READ_SIZE]);
    assert!(format!("{frame:?}").starts_with("Frame { own: [97], given: [98,"));
}

#[test]
fn shared_bytes_convert_without_copying() {
    let vector = b"vector".to_vec();
    let address = vector.as_ptr();
    let shared = Shared::from(vector);
    assert_eq!(shared.as_ptr(), address);
    // Held elsewhere, the bytes are copied; held alone, the vector moves.
    let held = shared.clone();
    let copied = shared.into_vec();
    assert_ne!(copied.as_ptr(), address);
    let moved = held.into_vec();
    assert_eq!(moved.as_ptr(), address);
    let mut advanced = Shared::from(b"vector".to_vec());
    advanced.advance(2);
    assert_eq!(advanced.into_vec(), b"ctor");
    let mut advanced = Shared::from(b"vector".to_vec());
    advanced.advance(2);
    let other = advanced.clone();
    assert_eq!(advanced.into_vec(), b"ctor");
    drop(other);
    let slice: Arc<[u8]> = Arc::from(&b"slice"[..]);
    assert_eq!(Shared::from(slice).into_vec(), b"slice");
    assert_eq!(Shared::from(Arc::new(b"arc".to_vec())), b"arc");
    assert_eq!(
        Shared::from_owner(Arc::new(String::from("owner"))),
        b"owner"
    );
    assert_eq!(Shared::from("text"), b"text".to_vec());
    assert_eq!(Shared::from(String::from("text")), &b"text"[..]);
    assert_eq!(Shared::from(&b"bytes"[..]), Shared::from_static(b"bytes"));
    assert!(Shared::default().is_empty());
    assert_eq!(format!("{:?}", Shared::from("a")), "Shared([97])");
    assert_eq!(Shared::from("a").as_ref(), b"a");
    assert!(Shared::from("a") == b"a"[..]);
}

// Cases from the fifth review, which Miri runs for the cached addresses.
struct Inline([u8; 64]);

impl AsRef<[u8]> for Inline {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

struct Flip(std::sync::atomic::AtomicBool);

impl AsRef<[u8]> for Flip {
    fn as_ref(&self) -> &[u8] {
        if self.0.fetch_xor(true, std::sync::atomic::Ordering::Relaxed) {
            b"aaaa"
        } else {
            b"bbbb"
        }
    }
}

#[test]
fn owned_segments_survive_moves_and_writes() {
    let mut frame = Frame::new().with_threshold(0);
    frame.give(vec![1u8; 100]);
    assert_eq!(frame.data()[0], 1);
    let mut moved = frame;
    moved.data_mut()[0] = 9;
    assert_eq!(moved.data()[0], 9);
    moved.advance(10);
    moved.data_mut()[0] = 7;
    assert_eq!(moved.data()[0], 7);
    let frames = vec![moved];
    let mut back = frames.into_iter().next().unwrap();
    assert_eq!(back.len(), 90);
    back.extend(b"x");
    assert_eq!(back.len(), 91);
}

#[test]
fn shared_segments_survive_threads_and_changing_owners() {
    let mut frame = Frame::new().with_threshold(0);
    frame.give_shared(Shared::from_owner(Arc::new(Inline([5; 64]))));
    let mut frame = std::thread::spawn(move || {
        assert_eq!(frame.data()[63], 5);
        frame
    })
    .join()
    .unwrap();
    frame.advance(64);
    frame.give_shared(Shared::from_owner(Arc::new(Flip(false.into()))));
    let data = frame.data().to_vec();
    assert_eq!(frame.data(), &data[..]);
    frame.data_mut()[0] = b'z';
    assert_eq!(frame.data()[0], b'z');
}

#[test]
fn taken_pieces_outlive_their_frame() {
    let mut frame = Frame::from(vec![1, 2, 3, 4, 5]);
    frame.advance(3);
    let piece = frame.take_piece(usize::MAX);
    drop(frame);
    let Some(Piece::Owned(rest)) = piece else {
        panic!("owned data");
    };
    assert_eq!(rest, [4, 5]);
}

#[test]
fn larger_given_segments_are_taken_in_shared_pieces() {
    let data: Vec<u8> = (0..10).collect();
    let address = data.as_ptr();
    let mut frame = Frame::from(data);
    let Some(Piece::Shared(first)) = frame.take_piece(4) else {
        panic!("a shared piece");
    };
    assert_eq!(first.as_ptr(), address);
    assert_eq!(&first[..], [0, 1, 2, 3]);
    assert_eq!(frame.data(), [4, 5, 6, 7, 8, 9]);
    let Some(Piece::Shared(second)) = frame.take_piece(4) else {
        panic!("a shared piece");
    };
    assert_eq!(&second[..], [4, 5, 6, 7]);
    // The rest fits, and is taken whole.
    let Some(Piece::Shared(rest)) = frame.take_piece(4) else {
        panic!("a shared piece");
    };
    assert_eq!(&rest[..], [8, 9]);
    assert!(frame.is_empty());
    assert!(frame.take_piece(4).is_none());
    // A view in the middle copies on conversion; the whole vector moves.
    assert_eq!(second.into_vec(), [4, 5, 6, 7]);
    drop(first);
    drop(rest);
    let mut frame = Frame::new();
    frame.extend(b"own");
    assert!(frame.take_piece(1).is_none());
}

#[test]
fn segments_convert_without_copying_owned_bytes() {
    let data = b"segment".to_vec();
    let address = data.as_ptr();
    let segment = Segment::from(data);
    assert_eq!(&segment[..], b"segment");
    assert_eq!(segment.as_ref(), b"segment");
    let moved = segment.into_vec();
    assert_eq!(moved.as_ptr(), address);
    assert_eq!(Segment::from(Shared::from("shared")).into_vec(), b"shared");
}

#[test]
fn default_frames_are_new_frames() {
    let mut frame = Frame::default();
    assert_eq!(frame.spare().len(), Frame::READ_SIZE);
}

#[test]
fn slots_move_with_data_compacted_while_they_are_open() {
    let mut frame = Frame::with_read_size(4);
    frame.reserve(64);
    frame.extend(b"0123456789");
    frame.advance(6);
    // The slot fits after the data, so it opens without compacting.
    frame.slot(2);
    // Reading the reserved room moves the data, and the slot, to the front.
    let spare = frame.spare();
    spare[..2].copy_from_slice(b"ab");
    frame.filled(2);
    frame.fill_slot(b"!");
    assert_eq!(frame.data(), b"6789!ab");
}

#[test]
fn prepending_before_the_first_read_allocates_the_room_in_front() {
    let mut frame = Frame::new().with_front(4);
    assert!(frame.prepend(b"ab"));
    assert_eq!(frame.data(), b"ab");
}

#[test]
fn a_frame_grows_by_doubling_and_keeps_what_it_grew_when_emptied() {
    // A head in small pieces grows the buffer in few steps.
    let mut frame = Frame::new().with_front(20);
    let mut growths = 0;
    let mut length = own_length(&frame);
    for _ in 0..64 {
        frame.extend(b"name: value\r\n");
        if own_length(&frame) != length {
            growths += 1;
            length = own_length(&frame);
        }
    }
    assert!(growths <= 8, "{growths}");
    // A batch under 16 KiB, as a writer sends it once it is full, then a
    // read: emptying it keeps the buffer, so the next batch does not grow it
    // again.
    frame.advance(frame.len());
    for _ in 0..3 {
        frame.extend(&[1; 16 * 1024 - 100]);
        let n = frame.spare().len();
        frame.filled(n);
        let grown = own_length(&frame);
        frame.advance(frame.len());
        assert_eq!(own_length(&frame), grown);
    }
}

#[test]
fn segments_hold_the_own_buffers_data_then_the_given_segment() {
    let mut frame = Frame::new().with_threshold(0);
    assert_eq!(frame.segments(), [&b""[..], &b""[..]]);
    frame.extend(b"head");
    frame.give(b"body".to_vec());
    assert_eq!(frame.segments(), [&b"head"[..], &b"body"[..]]);
    frame.advance(6);
    assert_eq!(frame.segments(), [&b""[..], &b"dy"[..]]);
}

#[test]
#[should_panic(expected = "segments with a slot open")]
fn segments_with_a_slot_open_panic() {
    let mut frame = Frame::new();
    frame.extend(b"head");
    frame.slot(4);
    let _ = frame.segments();
}
