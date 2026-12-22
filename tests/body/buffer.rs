// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! `BodyBuffer`, `Read` and `End` as the crate's consumers use them: reading
//! bodies into a reused buffer, the order of given and own data, keeping data
//! beyond the buffer, and taking a body's shared chunks without a copy.
//! base-buffer's tests cover the own storage, its growth, sharing and
//! lending; these cover the buffer's use with bodies.

use base_http::{
    Fields,
    body::{BodyBuffer, BufferedBody, End, Read, ReadableBody, SharedBytes, StreamBuffer},
};
use base_scheduler::Cancellation;
use futures_lite::future::block_on;
use std::sync::Arc;

fn segments(buffer: &BodyBuffer) -> Vec<Vec<u8>> {
    buffer.segments().map(<[u8]>::to_vec).collect()
}

#[test]
fn a_reused_buffer_reads_several_bodies_in_turn() {
    let mut buffer = BodyBuffer::new();
    for expected in [b"one".to_vec(), b"two".to_vec()] {
        let mut body = BufferedBody::from(expected.clone());
        let mut data = Vec::new();
        loop {
            let read =
                block_on(body.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
            assert_eq!(read.size, buffer.len());
            while !buffer.is_empty() {
                let chunk = buffer.data();
                data.extend_from_slice(chunk);
                let n = chunk.len();
                buffer.advance(n);
            }
            if read.is_end() {
                break;
            }
        }
        assert_eq!(data, expected);
        // Between bodies, the owner clears the buffer.
        buffer.clear();
    }
}

#[test]
fn given_and_own_data_keep_their_order() {
    let mut buffer = BodyBuffer::new();
    assert!(buffer.is_empty());
    assert_eq!(buffer.data(), b"");
    assert_eq!(segments(&buffer), Vec::<Vec<u8>>::new());
    buffer.extend(b"own ");
    // A small piece is copied after the own data.
    buffer.give(SharedBytes::from_static(b"copied "));
    assert_eq!(segments(&buffer), [b"own copied ".to_vec()]);
    // Giving a larger one keeps the own data where it is, in front of it.
    static GIVEN: [u8; 2048] = [b'g'; 2048];
    buffer.give(SharedBytes::from_static(&GIVEN));
    buffer.extend(b"read");
    assert_eq!(
        segments(&buffer),
        [b"own copied ".to_vec(), GIVEN.to_vec(), b"read".to_vec()]
    );
    assert_eq!(buffer.len(), 11 + 2048 + 4);
    assert_eq!(buffer.data(), b"own copied ");
    // Advancing crosses the given segments into the own data.
    buffer.advance(13);
    assert_eq!(segments(&buffer), [GIVEN[2..].to_vec(), b"read".to_vec()]);
    buffer.advance(2047);
    assert_eq!(buffer.data(), b"ead");
    buffer.advance(3);
    assert!(buffer.is_empty());
    // A buffer's read size bounds what is copied.
    let mut buffer = BodyBuffer::with_read_size(4);
    buffer.give(SharedBytes::from_static(b"four"));
    buffer.give(SharedBytes::from_static(b"given"));
    assert_eq!(segments(&buffer), [b"four".to_vec(), b"given".to_vec()]);
}

#[test]
fn own_data_written_before_given_data_stays_in_front_of_it() {
    static GIVEN: [u8; 2048] = [b'g'; 2048];
    static MORE: [u8; 2048] = [b'm'; 2048];
    let mut buffer = BodyBuffer::new();
    buffer.extend(b"head");
    let address = buffer.data().as_ptr();
    buffer.give(SharedBytes::from_static(&GIVEN));
    // In place, a slice of its own, before the given data.
    assert_eq!(segments(&buffer), [b"head".to_vec(), GIVEN.to_vec()]);
    assert_eq!(buffer.data(), b"head");
    assert_eq!(buffer.data().as_ptr(), address);
    // Own data after given data follows it, and giving more after that
    // moves both into the list, in order.
    buffer.extend(b"tail");
    assert_eq!(
        segments(&buffer),
        [b"head".to_vec(), GIVEN.to_vec(), b"tail".to_vec()]
    );
    buffer.give(SharedBytes::from_static(&MORE));
    assert_eq!(
        segments(&buffer),
        [
            b"head".to_vec(),
            GIVEN.to_vec(),
            b"tail".to_vec(),
            MORE.to_vec()
        ]
    );
    assert_eq!(buffer.len(), 4 + 2048 + 4 + 2048);
    // Advanced and taken across the front.
    let mut buffer = BodyBuffer::new();
    buffer.extend(b"head");
    buffer.give(SharedBytes::from_static(&GIVEN));
    buffer.advance(1);
    assert_eq!(buffer.data(), b"ead");
    assert_eq!(buffer.take_front(2).unwrap(), b"ea"[..]);
    assert_eq!(buffer.take_front(100).unwrap(), b"d"[..]);
    assert_eq!(buffer.data(), GIVEN);
    buffer.extend(b"x");
    buffer.advance(2049);
    assert!(buffer.is_empty());
    // Through the front into the given data at once.
    buffer.extend(b"head");
    buffer.give(SharedBytes::from_static(&GIVEN));
    buffer.advance(6);
    assert_eq!(segments(&buffer), [GIVEN[2..].to_vec()]);
    buffer.clear();
    // Gathered with what follows into one slice, in order.
    for rest in [&b""[..], b"tail"] {
        let mut buffer = BodyBuffer::new();
        buffer.extend(b"head");
        buffer.give(SharedBytes::from_static(&GIVEN));
        buffer.extend(rest);
        let gathered = [&b"head"[..], &GIVEN, rest].concat();
        assert_eq!(buffer.data_mut(), &gathered[..]);
        assert_eq!(segments(&buffer), [gathered]);
    }
    // Reached through the own storage, the front moves into the list first,
    // so that the own storage holds only what follows the given data, and
    // what is added there follows it.
    let mut buffer = BodyBuffer::new();
    buffer.extend(b"head");
    buffer.give(SharedBytes::from_static(&GIVEN));
    assert!(buffer.own_mut().is_empty());
    buffer.own_mut().extend(b"read");
    assert_eq!(buffer.own_mut().data(), b"read");
    assert_eq!(
        segments(&buffer),
        [b"head".to_vec(), GIVEN.to_vec(), b"read".to_vec()]
    );
    assert_eq!(buffer.data(), b"head");
    // Swapped out and back, as base-http1's writer swaps its head in to read
    // a small body after it.
    let mut buffer = BodyBuffer::new();
    buffer.extend(b"head");
    buffer.give(SharedBytes::from_static(&GIVEN));
    let mut other = StreamBuffer::new();
    other.extend(b"other");
    std::mem::swap(buffer.own_mut(), &mut other);
    assert_eq!(other.data(), b"");
    buffer.give(SharedBytes::from_static(&MORE));
    std::mem::swap(buffer.own_mut(), &mut other);
    assert_eq!(
        segments(&buffer),
        [
            b"head".to_vec(),
            GIVEN.to_vec(),
            b"other".to_vec(),
            MORE.to_vec()
        ]
    );
    buffer.clear();
    assert!(buffer.is_empty());
    buffer.extend(b"again");
    assert_eq!(segments(&buffer), [b"again".to_vec()]);
}

#[test]
fn every_way_of_adding_and_consuming_keeps_the_order() {
    // Random operations, checked against the bytes they should leave.
    let block = SharedBytes::from((0..8192).map(|index| index as u8).collect::<Vec<u8>>());
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut next = |bound: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % bound as u64) as usize
    };
    for _ in 0..200 {
        let mut buffer = BodyBuffer::new();
        let mut model: Vec<u8> = Vec::new();
        for _ in 0..40 {
            match next(8) {
                0 | 1 => {
                    let bytes: Vec<u8> = (0..1 + next(12)).map(|_| next(256) as u8).collect();
                    buffer.extend(&bytes);
                    model.extend(&bytes);
                }
                2 | 3 => {
                    // Small pieces, copied, and large ones, given.
                    let length = if next(2) == 0 {
                        1 + next(1024)
                    } else {
                        1025 + next(3000)
                    };
                    let start = next(8192 - length);
                    let piece = block.range(start..start + length);
                    model.extend(&piece[..]);
                    buffer.give(piece);
                }
                4 => {
                    let n = next(model.len() + 1);
                    buffer.advance(n);
                    model.drain(..n);
                }
                5 => {
                    let limit = next(model.len() + 2);
                    match buffer.take_front(limit) {
                        Some(piece) => {
                            assert!(!piece.is_empty() && piece.len() <= limit);
                            assert_eq!(piece[..], model[..piece.len()]);
                            model.drain(..piece.len());
                        }
                        None => assert!(limit == 0 || model.is_empty()),
                    }
                }
                6 => {
                    let bytes = [next(256) as u8; 3];
                    buffer.own_mut().extend(&bytes);
                    model.extend(bytes);
                }
                _ => {
                    if next(4) == 0 {
                        assert_eq!(buffer.data_mut(), &model[..]);
                    } else {
                        buffer.clear();
                        model.clear();
                    }
                }
            }
            assert_eq!(buffer.len(), model.len());
            assert_eq!(buffer.is_empty(), model.is_empty());
            assert!(buffer.segments().all(|segment| !segment.is_empty()));
            assert_eq!(buffer.segments().next().unwrap_or(&[]), buffer.data());
            assert_eq!(segments(&buffer).concat(), model);
        }
    }
}

#[test]
#[should_panic(expected = "advancing past the data")]
fn advancing_past_the_data_panics() {
    let mut buffer = BodyBuffer::from(b"ab".to_vec());
    buffer.advance(3);
}

#[test]
fn mutable_data_gathers_given_data_into_own_storage() {
    let mut buffer = BodyBuffer::with_read_size(4);
    buffer.give(SharedBytes::from_static(b"ab"));
    buffer.extend(b"cd");
    buffer.data_mut().make_ascii_uppercase();
    assert_eq!(segments(&buffer), [b"ABCD".to_vec()]);
    // Own data alone is changed in place.
    let address = buffer.data().as_ptr();
    buffer.data_mut()[0] = b'a';
    assert_eq!(buffer.data().as_ptr(), address);
    assert_eq!(buffer.data(), b"aBCD");
}

#[test]
fn data_is_kept_beyond_the_buffer() {
    let mut buffer = BodyBuffer::new();
    assert!(buffer.take_front(usize::MAX).is_none());
    let spare = buffer.spare_up_to(4);
    spare[..4].copy_from_slice(b"kept");
    buffer.filled(4);
    assert!(buffer.take_front(0).is_none());
    let kept = buffer.take_front(usize::MAX).expect("the own data");
    assert_eq!(kept, b"kept");
    assert!(buffer.is_empty());
    // The buffer reads on without touching what was kept.
    buffer.own_mut().spare_up_to(3)[..3].copy_from_slice(b"new");
    buffer.filled(3);
    assert_eq!(kept, b"kept");
    assert_eq!(buffer.data(), b"new");
}

#[test]
fn given_data_is_taken_in_pieces_up_to_a_limit() {
    let mut buffer = BodyBuffer::from(b"hello".to_vec());
    buffer.extend(b"!");
    assert_eq!(buffer.take_front(2).unwrap(), b"he");
    assert_eq!(buffer.take_front(usize::MAX).unwrap(), b"llo");
    assert_eq!(buffer.take_front(usize::MAX).unwrap(), b"!");
    assert!(buffer.take_front(usize::MAX).is_none());
}

#[test]
fn a_body_gives_its_shared_chunks_to_the_buffer_without_copying() {
    let vector: Arc<Vec<u8>> = Arc::new(vec![7u8; StreamBuffer::READ_SIZE]);
    let address = vector.as_ptr();
    let mut body = BufferedBody::from(SharedBytes::from(vector));
    let mut buffer = BodyBuffer::new();
    let read = block_on(body.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
    assert_eq!(buffer.data().as_ptr(), address);
    assert_eq!(read, Read::last(StreamBuffer::READ_SIZE, None));
    // A given segment taken whole is handed back without a copy.
    let taken = buffer.take_front(usize::MAX).expect("the given segment");
    assert_eq!(taken.as_ptr(), address);
}

#[test]
fn a_pooled_buffer_reads_into_the_pool() {
    let pool = base_scheduler::HeapBufferPool::new(2, 64).unwrap();
    let mut buffer = BodyBuffer::with_read_size(64).with_pool(pool);
    buffer.extend(b"pooled");
    assert_eq!(buffer.data(), b"pooled");
}

#[test]
fn the_end_carries_trailers() {
    let mut trailers = Fields::new();
    trailers.add("x-checksum", "1").unwrap();
    let read = Read::last(3, Some(trailers));
    assert!(read.is_end());
    assert!(!Read::more(3).is_end());
    assert!(Read::ended().is_end());
    assert_eq!(Read::ended(), Read::last(0, None));
    assert_eq!(Read::default(), Read::more(0));
    assert!(format!("{read:?}").contains("x-checksum"));
    assert_ne!(read.end, Some(End::default()));
    assert_eq!(read.clone(), read);
}

#[test]
fn gathering_leaves_no_reservation_and_keeps_the_pool() {
    // Gathering a large given segment grows the own storage only while the
    // data is there.
    let mut buffer = BodyBuffer::with_read_size(1024);
    buffer.give(vec![1u8; 1 << 20]);
    buffer.extend(b"!");
    assert_eq!(buffer.data_mut().len(), (1 << 20) + 1);
    assert_eq!(&buffer.data()[(1 << 20) - 1..], b"\x01!");
    buffer.advance(buffer.len());
    assert_eq!(buffer.spare_up_to(usize::MAX).len(), 1024);
    // A pooled buffer gathers into its pool's slot.
    let pool = base_scheduler::HeapBufferPool::new(1, 2048).unwrap();
    let mut buffer = BodyBuffer::with_read_size(2048).with_pool(pool.clone());
    buffer.give(SharedBytes::from_static(b"given"));
    buffer.extend(b" own");
    buffer.data_mut().make_ascii_uppercase();
    assert_eq!(segments(&buffer), [b"GIVEN OWN".to_vec()]);
    assert_eq!(buffer.own_mut().capacity(), 2048);
    assert!(pool.try_acquire().is_none());
}
