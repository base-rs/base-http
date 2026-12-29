// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A request body written in pieces allocates nothing per write in steady
//! state: each write sends the caller's buffer through its sink's write in
//! place, and returns it emptied, for the caller to fill again. The counting
//! allocator is the whole process's, so this is its own target; it counts
//! the client's thread, where these writes run, and not its peer's or the
//! scheduler's. The transport allocates, once, when a write first blocks,
//! registering the socket for readiness, so the warm-up makes the first
//! writes block.
#[path = "client/support.rs"]
#[allow(dead_code, unused_imports)]
mod support;

use base_http::{
    Method,
    body::{BufferList, End, ReadableBody},
};
use base_http_client::{Client, Endpoint, Options};
use base_scheduler::Cancellation;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    io::{BufRead, Read, Write},
};
use support::{accept, head, peer, run_endpoint};

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

// Counts this thread's allocations, so that the peer's thread does not
// disturb the count.
struct Counting;

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.with(|count| count.set(count.get() + 1));
        unsafe { System.alloc(layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        ALLOCATIONS.with(|count| count.set(count.get() + 1));
        unsafe { System.realloc(pointer, layout, size) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn allocations() -> usize {
    ALLOCATIONS.with(Cell::get)
}

// Writes counted, after writes that warm the connection up.
const WARM: usize = 500;
const WRITES: usize = 2_000;
// The large pieces first: their warm-up, 35 MB, is more than the peer's
// socket holds while it waits, so the writes block before any is counted.
const SIZES: [usize; 2] = [70_000, 16];
// Each size is written with a cancellation that is never cancelled, and with
// one that may be, which a write that waits observes.
const REQUESTS: usize = 2 * SIZES.len();

// Write `WARM + WRITES` pieces of each of `SIZES` as one request's body,
// filling one buffer again for each, under each kind of cancellation, and
// return the allocations of the writes counted for each request.
async fn write_pieces(client: &Client<'_>) -> Vec<usize> {
    let never = Cancellation::never();
    let mut counted = Vec::new();
    for size in SIZES {
        for cancellation in [Cancellation::never(), Cancellation::new()] {
            let mut request = client.open(Method::POST, "/", &never).await.unwrap();
            let piece = vec![7; size];
            let mut buffer = BufferList::new();
            let mut before = 0;
            for write in 0..WARM + WRITES {
                if write == WARM {
                    before = allocations();
                }
                buffer.extend(&piece);
                request
                    .write(&mut buffer, None, &cancellation)
                    .await
                    .unwrap();
                assert!(buffer.is_empty());
            }
            counted.push(allocations() - before);
            request
                .write(&mut buffer, Some(End::default()), &never)
                .await
                .unwrap();
            assert!(request.finish(&never).await.unwrap().body.is_empty());
        }
    }
    counted
}

#[test]
fn http1_writes_allocate_nothing_per_write() {
    let (address, peer) = peer(|listener| {
        let mut stream = accept(&listener);
        for request in 0..REQUESTS {
            let size = SIZES[request / 2];
            assert!(head(&mut stream).starts_with("POST / HTTP/1.1\r\n"));
            if request == 0 {
                // Waiting, so that the first writes block.
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            // Each write is one chunk, discarded as it arrives.
            let mut chunk = vec![0; size];
            for _ in 0..WARM + WRITES {
                let mut line = String::new();
                stream.read_line(&mut line).unwrap();
                assert_eq!(usize::from_str_radix(line.trim(), 16).unwrap(), size);
                stream.read_exact(&mut chunk).unwrap();
                stream.read_exact(&mut [0; 2]).unwrap();
            }
            let mut last = [0; 5];
            stream.read_exact(&mut last).unwrap();
            assert_eq!(&last, b"0\r\n\r\n");
            stream
                .get_mut()
                .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
                .unwrap();
        }
    });
    let mut counted = Vec::new();
    run_endpoint(Endpoint::new(address), Options::default(), async |client| {
        counted = write_pieces(&client).await;
        client.begin_close();
    });
    peer.join().unwrap();
    assert_eq!(counted, [0; REQUESTS], "{SIZES:?} B");
}

#[cfg(feature = "http2")]
#[test]
fn http2_writes_allocate_nothing_per_write() {
    http2_writes(base_http2::Options::default());
}

// Windows larger than loopback's socket buffers, so that the client's
// writes outrun what the socket takes and its output backs up behind its
// writer, as it does on a network slower than the client, rather than
// waiting for credit.
#[cfg(feature = "http2")]
#[test]
fn http2_writes_allocate_nothing_per_write_when_the_output_backs_up() {
    http2_writes(base_http2::Options {
        stream_window_size: 16 << 20,
        connection_window_size: 16 << 20,
        ..base_http2::Options::default()
    });
}

#[cfg(feature = "http2")]
fn http2_writes(server: base_http2::Options) {
    use support::http2::{Origin, options};
    let (address, origin) = peer(move |listener| {
        let mut origin = Origin::accept(&listener, server);
        for index in 0..REQUESTS {
            origin.until(|origin| origin.requests().len() > index);
            let id = origin.requests()[index];
            origin.until(|origin| origin.ended(id));
            origin.respond(id, b"");
        }
        origin.closed();
    });
    let mut counted = Vec::new();
    run_endpoint(Endpoint::new(address), options(), async |client| {
        counted = write_pieces(&client).await;
        client.begin_close();
    });
    origin.join().unwrap();
    assert_eq!(counted, [0; REQUESTS], "{SIZES:?} B");
}
