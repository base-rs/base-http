// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Whole DATA frames through `Connection`, written as the driver writes them,
//! for counting with `perf stat -e instructions:u`, after the DATA write
//! path's evaluation of 2026-12-27, whose harness this follows.
//!
//! `cargo run --release --example frames -- <mode> <body> <frame size> <frames per write> <frame count>`
//!
//! - mode: `exact`, path 1: the body's size first, the header written, then
//!   the body read in place (`send_data_exact`); or `from`, path 2: the body
//!   read into a list of the sender's own, then moved after the header
//!   (`send_data_from`).
//! - body: `append`, which gives one shared chunk a read, as `BufferedBody`
//!   does; `lend`, which gives a chunk 4 bytes short and then writes 4 bytes
//!   through `own_mut`, as a read lending the list's room does; or `spare`,
//!   which reads into the list's own room with `spare_up_to` and `filled`,
//!   as HTTP/1 bodies and relays do.
//! - Each write fills up to 64 I/O slices and advances past everything, as
//!   the driver's does.
//!
//! A frame count of 0 measures the setup alone, to subtract. With
//! `VERIFY=1` every frame is received by a peer and its bytes checked. The
//! allocations a frame makes are printed to standard error.

use base_buffer::{BufferList, SharedBuffer, StreamBuffer};
use base_http::{Method, RequestMetadata};
use base_http2::{Connection, Event, Options, Role, frame::StreamId};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    hint::black_box,
    io::IoSlice,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    time::Instant,
};

static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

struct Counting;

// SAFETY: forwards to the system allocator, counting.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        // SAFETY: the caller's layout, as `GlobalAlloc::alloc` requires.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: the caller's block, as `GlobalAlloc::dealloc` requires.
        unsafe { System.dealloc(pointer, layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        // SAFETY: the caller's block, as `GlobalAlloc::realloc` requires.
        unsafe { System.realloc(pointer, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn exchange(from: &mut Connection, to: &mut Connection, now: Instant) {
    let bytes: Vec<u8> = from.output().segments().flatten().copied().collect();
    from.output().clear();
    let mut input = StreamBuffer::new();
    input.extend(&bytes);
    to.receive(&mut input, now).unwrap();
    while to.poll_event().is_some() {}
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Append,
    Lend,
    Spare,
}

struct Body {
    kind: Kind,
    chunk: SharedBuffer,
    size: usize,
    source: Vec<u8>,
}

impl Body {
    #[inline(always)]
    fn read(&mut self, list: &mut BufferList, limit: usize) {
        assert!(self.size <= limit);
        match self.kind {
            Kind::Append => list.give(self.chunk.clone()),
            Kind::Lend => {
                list.give(self.chunk.clone());
                list.own_mut().extend(black_box(b"tail"));
            }
            Kind::Spare => {
                let spare = &mut list.spare_up_to(self.size)[..self.size];
                spare.copy_from_slice(black_box(&self.source[..]));
                list.filled(self.size);
            }
        }
    }
}

#[inline(never)]
fn write(output: &mut BufferList) -> usize {
    let mut slices = [IoSlice::new(&[]); 64];
    let count = output.fill_io_slices(&mut slices);
    black_box(&slices[..count]);
    output.advance(output.len());
    count
}

#[inline(never)]
fn frame(
    exact: bool,
    client: &mut Connection,
    id: StreamId,
    body: &mut Body,
    staged: &mut BufferList,
) {
    if exact {
        let sent = client
            .send_data_exact(id, body.size, false, |list, size| {
                body.read(list, size);
                true
            })
            .unwrap();
        assert_eq!(sent, body.size);
    } else {
        if staged.is_empty() {
            body.read(staged, usize::MAX);
        }
        client.send_data_from(id, staged, false).unwrap();
    }
}

fn main() {
    let arguments: Vec<String> = std::env::args().collect();
    let exact = match arguments[1].as_str() {
        "exact" => true,
        "from" => false,
        mode => panic!("unknown mode {mode}"),
    };
    let kind = match arguments[2].as_str() {
        "append" => Kind::Append,
        "lend" => Kind::Lend,
        "spare" => Kind::Spare,
        body => panic!("unknown body {body}"),
    };
    let size: usize = arguments[3].parse().unwrap();
    let batch: usize = arguments[4].parse().unwrap();
    let count: usize = arguments[5].parse().unwrap();

    let now = Instant::now();
    let mut client = Connection::new(Role::Client, Options::default(), now);
    let mut server = Connection::new(
        Role::Server,
        Options {
            stream_window_size: (1 << 31) - 1,
            connection_window_size: (1 << 31) - 1,
            ..Options::default()
        },
        now,
    );
    let mut head = RequestMetadata::new(Method::POST);
    head.scheme = Some("https".into());
    head.authority = Some("example.com".into());
    head.path = Some("/".into());
    let id = client.open(&head, None, false).unwrap();
    for _ in 0..3 {
        exchange(&mut client, &mut server, now);
        exchange(&mut server, &mut client, now);
    }

    let chunk_size = if kind == Kind::Lend { size - 4 } else { size };
    let mut body = Body {
        kind,
        chunk: SharedBuffer::from(vec![7u8; chunk_size]),
        size,
        source: vec![9u8; size],
    };
    let mut staged = BufferList::new();
    // Warm up the lists' storage and queues.
    for _ in 0..4 {
        for _ in 0..batch {
            frame(exact, &mut client, id, &mut body, &mut staged);
        }
        write(client.output());
    }
    if std::env::var("VERIFY").as_deref() == Ok("1") {
        let mut received = 0;
        for _ in 0..count {
            frame(exact, &mut client, id, &mut body, &mut staged);
            let bytes: Vec<u8> = client.output().segments().flatten().copied().collect();
            write(client.output());
            let mut input = StreamBuffer::new();
            input.extend(&bytes);
            server.receive(&mut input, now).unwrap();
            while let Some(event) = server.poll_event() {
                if let Event::Data { data, .. } = event {
                    let expected = match kind {
                        Kind::Append => vec![7; size],
                        Kind::Lend => [vec![7; size - 4], b"tail".to_vec()].concat(),
                        Kind::Spare => vec![9; size],
                    };
                    assert_eq!(&data[..], &expected[..]);
                    received += data.len();
                }
            }
        }
        assert_eq!(received, count * size);
        eprintln!("verified {received} bytes");
        return;
    }
    let before = ALLOCATIONS.load(Relaxed);
    let mut sent = 0;
    let mut index = 0;
    while index < count {
        for _ in 0..batch {
            frame(exact, &mut client, id, &mut body, &mut staged);
            index += 1;
        }
        sent += client.output().len();
        write(client.output());
    }
    eprintln!(
        "allocations/frame {:.3}",
        (ALLOCATIONS.load(Relaxed) - before) as f64 / count.max(1) as f64
    );
    black_box(sent);
}
