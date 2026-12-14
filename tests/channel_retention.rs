// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! What the channel's queue keeps alive: small writes from a producer's
//! buffer are queued as copies, so the memory the queue holds stays near its
//! byte limit rather than a block of the producer's buffer per write. The
//! allocator counts live bytes, so this is its own test binary.

use base_http::body::{BodyBuffer, BodyReader};
use base_scheduler::Cancellation;
use futures_lite::future::block_on;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering},
};

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's layout is passed on unchanged.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            LIVE.fetch_add(layout.size(), Ordering::Relaxed);
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: the pointer was allocated by `alloc` with this layout.
        unsafe { System.dealloc(pointer, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: the caller's pointer, layout and size are passed on unchanged.
        let moved = unsafe { System.realloc(pointer, layout, size) };
        if !moved.is_null() {
            LIVE.fetch_add(size, Ordering::Relaxed);
            LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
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
fn small_writes_keep_the_queue_near_its_byte_limit() {
    block_on(async {
        let never = Cancellation::never();
        let (mut body, mut writer) = BodyReader::bounded(LIMIT, WRITES);
        // The producer's buffer holds its storage before the writes, as a
        // producer that reads into it does.
        let mut buffer = BodyBuffer::new();
        buffer.spare_up_to(usize::MAX);
        let before = LIVE.load(Ordering::Relaxed);
        for _ in 0..WRITES {
            let spare = buffer.spare_up_to(PIECE);
            spare[..PIECE].fill(7);
            buffer.filled(PIECE);
            writer.write(&mut buffer, None, &never).await.unwrap();
        }
        let retained = LIVE.load(Ordering::Relaxed) - before;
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
