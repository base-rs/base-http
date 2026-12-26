// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! base-buffer's `BufferList`, and `Read` and `End`, as the crate's
//! consumers use them: reading bodies into a reused list, keeping data beyond
//! it, and taking a body's shared chunks without a copy. base-buffer's tests
//! cover the list itself, its own storage, its order, sharing and lending;
//! these cover its use with bodies.

use base_http::{
    Fields,
    body::{BufferList, BufferedBody, End, Read, ReadableBody, SharedBuffer, StreamBuffer},
};
use base_scheduler::Cancellation;
use futures_lite::future::block_on;
use std::sync::Arc;

fn segments(buffer: &BufferList) -> Vec<Vec<u8>> {
    buffer.segments().map(<[u8]>::to_vec).collect()
}

#[test]
fn a_reused_buffer_reads_several_bodies_in_turn() {
    let mut buffer = BufferList::new();
    for expected in [b"one".to_vec(), b"two".to_vec()] {
        let mut body = BufferedBody::from(expected.clone());
        let mut data = Vec::new();
        loop {
            let read =
                block_on(body.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
            assert_eq!(read.size, buffer.len());
            while !buffer.is_empty() {
                let chunk = buffer.front().unwrap_or_default();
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
fn data_is_kept_beyond_the_buffer() {
    let mut buffer = BufferList::new();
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
    assert_eq!(buffer.front().unwrap_or_default(), b"new");
}

#[test]
fn a_body_gives_its_shared_chunks_to_the_buffer_without_copying() {
    let vector: Arc<Vec<u8>> = Arc::new(vec![7u8; StreamBuffer::READ_SIZE]);
    let address = vector.as_ptr();
    let mut body = BufferedBody::from(SharedBuffer::from(vector));
    let mut buffer = BufferList::new();
    let read = block_on(body.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
    assert_eq!(buffer.front().unwrap_or_default().as_ptr(), address);
    assert_eq!(read, Read::last(StreamBuffer::READ_SIZE, None));
    // A given segment taken whole is handed back without a copy.
    let taken = buffer.take_front(usize::MAX).expect("the given segment");
    assert_eq!(taken.as_ptr(), address);
}

#[test]
fn a_pooled_buffer_reads_into_the_pool() {
    let pool = base_scheduler::HeapBufferPool::new(2, 64).unwrap();
    let mut buffer = BufferList::with_read_size(64).with_provider(pool);
    buffer.extend(b"pooled");
    assert_eq!(buffer.front().unwrap_or_default(), b"pooled");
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
    let mut buffer = BufferList::with_read_size(1024);
    buffer.give(vec![1u8; 1 << 20]);
    buffer.extend(b"!");
    assert_eq!(buffer.make_contiguous().len(), (1 << 20) + 1);
    assert_eq!(
        &buffer.front().unwrap_or_default()[(1 << 20) - 1..],
        b"\x01!"
    );
    buffer.advance(buffer.len());
    assert_eq!(buffer.spare_up_to(usize::MAX).len(), 1024);
    // A pooled buffer gathers into its pool's slot.
    let pool = base_scheduler::HeapBufferPool::new(1, 2048).unwrap();
    let mut buffer = BufferList::with_read_size(2048).with_provider(pool.clone());
    buffer.give(SharedBuffer::from_static(b"given"));
    buffer.extend(b" own");
    buffer.make_contiguous().make_ascii_uppercase();
    assert_eq!(segments(&buffer), [b"GIVEN OWN".to_vec()]);
    assert_eq!(buffer.own_mut().capacity(), 2048);
    assert!(pool.try_acquire().is_none());
}
