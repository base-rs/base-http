// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A request body written in pieces allocates nothing per write in steady
//! state: each write sends the caller's buffer through its sink's write in
//! place, and returns it emptied, for the caller to fill again. The counting
//! allocator is the whole process's, so this is its own target; it counts
//! the client's thread, where these writes run, and not its peer's or the
//! scheduler's. The transport allocates, once, when a write first blocks,
//! registering the socket for readiness, so HTTP/1's warm-up makes the first
//! writes block. Over HTTP/2 a request also allocates a few times, once
//! each, as its connection's output backs up further than it has before, and
//! when that comes is timing; so each HTTP/2 request writes until `WRITES`
//! writes in a row allocate nothing, within a limit that those one-time
//! allocations cannot reach.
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
use support::{Root, accept, head, peer, run_endpoint_in};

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
// An HTTP/2 request writes until `WRITES` writes in a row allocate nothing,
// within `WRITE_LIMIT` writes; those count 0 by construction, so for HTTP/2
// this limit is the test's verdict. Besides its first write's, which fills
// the buffer, a request of the large pieces allocates at most 14 times, each
// once, as its connection's output backs up further than it has before:
// each of the output's two lists (it and the writer's swap) allocates its
// queue of segments and grows it to 4, 8 and 16 entries, 8 in all; the first
// wait for room in the output registers it, and the transport registers the
// socket for readiness when a write first blocks; the connection's queue of
// events grows when the peer's settings arrive; and the caller's buffer
// allocates a block more to reuse and, once, the box and the list of its
// records of them. A deeper backup may take a second block more, which a
// later move that finds both free gives up again, so that it can recur; this
// test has not seen it. Each starts the writes in a row again, the one-time
// ones at most once, so 15 runs of `WRITES` writes reach the quiet one, and
// the limit's 19 leave room for 4 of the second block. This assumes that
// these writes' frames keep each list's queue within 16 entries, which
// base-buffer keeps; smaller writes can take it further, and then make it
// shrink and grow again. A write that allocates each time, or an
// allocation that recurs within `WRITES` writes, never gives `WRITES` quiet
// writes, and fails at the limit.
const WRITE_LIMIT: usize = 40_000;
// The large pieces first: over HTTP/1 their warm-up, 35 MB, is more than the
// peer's socket holds while it waits, so the writes block before any is
// counted.
const SIZES: [usize; 2] = [70_000, 16];
// Each size is written with a cancellation that is never cancelled, and with
// one that may be, which a write that waits observes.
const REQUESTS: usize = 2 * SIZES.len();

// Which of a request's writes are counted.
#[derive(Clone, Copy)]
enum Warm {
    // `WRITES` after `WARM` writes, for a peer that reads a known number.
    Fixed,
    // The first `WRITES` in a row that allocate nothing, within
    // `WRITE_LIMIT` writes; only the HTTP/2 tests count these.
    #[cfg_attr(not(feature = "http2"), allow(dead_code))]
    Quiet,
}

// Write pieces of each of `SIZES` as one request's body, until the writes
// that `warm` counts are made, filling one buffer again for each, under each
// kind of cancellation, and return the allocations of the writes counted for
// each request.
async fn write_pieces(client: &Client<'_>, warm: Warm) -> Vec<usize> {
    let never = Cancellation::never();
    let mut counted = Vec::new();
    for size in SIZES {
        for cancellation in [Cancellation::never(), Cancellation::new()] {
            let mut request = client.open(Method::POST, "/", &never).await.unwrap();
            let piece = vec![7; size];
            let mut buffer = BufferList::new();
            // The writes made, those in a row that allocated nothing, and the
            // allocations before the writes counted.
            let (mut written, mut quiet, mut from) = (0, 0, allocations());
            loop {
                match warm {
                    Warm::Fixed if written == WARM => from = allocations(),
                    Warm::Fixed if written == WARM + WRITES => break,
                    Warm::Fixed => {}
                    Warm::Quiet if quiet == WRITES => break,
                    Warm::Quiet => assert!(
                        written < WRITE_LIMIT,
                        "{size} B writes allocated within every {WRITES} of {WRITE_LIMIT}"
                    ),
                }
                let before = allocations();
                buffer.extend(&piece);
                request
                    .write(&mut buffer, None, &cancellation)
                    .await
                    .unwrap();
                assert!(buffer.is_empty());
                if allocations() == before {
                    quiet += 1;
                } else {
                    quiet = 0;
                    if let Warm::Quiet = warm {
                        from = allocations();
                    }
                }
                written += 1;
            }
            counted.push(allocations() - from);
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
    run_endpoint_in(
        Root::Unbudgeted,
        Endpoint::new(address),
        Options::default(),
        async |client| {
            counted = write_pieces(&client, Warm::Fixed).await;
            client.begin_close();
        },
    );
    peer.join().unwrap();
    assert_eq!(counted, [0; REQUESTS], "{SIZES:?} B");
}

// Windows of 1 MiB, smaller than loopback's socket buffers, so that the
// client's writes wait for credit.
#[cfg(feature = "http2")]
#[test]
fn http2_writes_allocate_nothing_per_write() {
    http2_writes(base_http2::Options {
        stream_window_size: 1 << 20,
        connection_window_size: 1 << 20,
        ..base_http2::Options::default()
    });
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
    run_endpoint_in(
        Root::Unbudgeted,
        Endpoint::new(address),
        options(),
        async |client| {
            counted = write_pieces(&client, Warm::Quiet).await;
            client.begin_close();
        },
    );
    origin.join().unwrap();
    assert_eq!(counted, [0; REQUESTS], "{SIZES:?} B");
}
