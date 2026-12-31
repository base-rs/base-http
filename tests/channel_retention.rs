// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! What the channel's queue keeps alive: small writes from a producer's
//! buffer are queued as copies, so the memory the queue holds stays near its
//! size limit rather than a block of the producer's buffer per write. The
//! allocator counts each thread's live bytes and allocations, so this is its
//! own test binary, and the tests in it count only their own threads'.

use base_http::body::{BodyReader, BufferList};
use base_scheduler::Cancellation;
use futures_lite::future::block_on;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};

struct Counting;

thread_local! {
    // The bytes this thread allocated less those it freed, wrapping, since a
    // thread may free what another allocated.
    static LIVE: Cell<usize> = const { Cell::new(0) };
    // The allocations this thread made.
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

fn live() -> usize {
    LIVE.with(Cell::get)
}

fn allocations() -> usize {
    ALLOCATIONS.with(Cell::get)
}

// Count `size` bytes more, or fewer, on this thread. A thread being torn
// down counts nothing.
fn count(size: usize, more: bool) {
    let _ = LIVE.try_with(|live| {
        live.set(match more {
            true => live.get().wrapping_add(size),
            false => live.get().wrapping_sub(size),
        })
    });
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's layout is passed on unchanged.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            count(layout.size(), true);
            let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: the pointer was allocated by `alloc` with this layout.
        unsafe { System.dealloc(pointer, layout) };
        count(layout.size(), false);
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: the caller's pointer, layout and size are passed on unchanged.
        let moved = unsafe { System.realloc(pointer, layout, size) };
        if !moved.is_null() {
            count(size, true);
            count(layout.size(), false);
        }
        moved
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const LIMIT: usize = 1024;
const WRITES: usize = 16;
const PIECE: usize = 64;

#[test]
fn small_writes_keep_the_queue_near_its_size_limit() {
    block_on(async {
        let never = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(LIMIT, WRITES);
        // The producer's buffer holds its storage before the writes, as a
        // producer that reads into it does.
        let mut buffer = BufferList::new();
        buffer.spare_up_to(usize::MAX);
        let before = live();
        for _ in 0..WRITES {
            let spare = buffer.spare_up_to(PIECE);
            spare[..PIECE].fill(7);
            buffer.filled(PIECE);
            writer.write(&mut buffer, None, &never).await.unwrap();
        }
        let retained = live().wrapping_sub(before);
        println!("{WRITES} writes of {PIECE} bytes retain {retained} bytes");
        // The data, a small allocation per piece and the queue's own storage;
        // a block of the producer's buffer per piece would be 16 KiB each.
        assert!(retained <= 4 * LIMIT, "{retained} bytes retained");
        writer.close_write(None);
        let collected = base_http_fixtures::body::collect(&mut body, &never)
            .await
            .unwrap();
        assert_eq!(collected.data, vec![7; WRITES * PIECE]);
    });
}

#[test]
fn a_pair_never_written_allocates_only_its_channel() {
    // No queue and no list for either event, however the halves go.
    for order in 0..4 {
        let before = allocations();
        let (mut body, mut writer) = BodyReader::bounded(LIMIT, WRITES);
        match order {
            0 => drop((body, writer)),
            1 => {
                drop(writer);
                drop(body);
            }
            2 => {
                use base_http::body::ReadableBody;
                body.close(Some(base_http::body::BodyError::Cancelled));
                drop((body, writer));
            }
            _ => {
                use base_http::body::{Read, ReadableBody};
                writer.close_write(None);
                let mut buffer = BufferList::new();
                let read = body.try_read(&mut buffer, usize::MAX).unwrap();
                assert_eq!(read, Some(Read::ended()));
                drop((body, writer));
            }
        }
        assert_eq!(allocations() - before, 1, "order {order}");
    }
}
