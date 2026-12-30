// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Whole DATA frames through `Connection`, written as the driver writes them,
//! for counting with `perf stat -e instructions:u`, after the DATA write
//! path's evaluation of 2026-12-27, whose harness this follows.
//!
//! `cargo run --release --example frames -- <mode> <body> <read size> <frames per write> <frame count>`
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
//! - read size: the bytes each body read gives; at most 16,384, a frame,
//!   with `exact`, and sent over as many frames as it takes with `from`.
//! - Each write fills up to 64 I/O slices and advances past everything, as
//!   the driver's does.
//!
//! A frame count of 0 measures the setup alone, to subtract. With
//! `VERIFY=1` every frame is received by a peer, each byte checked against
//! the body's reads at its position in them, and the size received against
//! the size sent. The allocations a frame makes are printed to standard
//! error.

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
                // The room offered may be shorter than the read, up to the
                // list's read size: filled in as many steps as it takes.
                let mut done = 0;
                while done < self.size {
                    let spare = list.spare_up_to(self.size - done);
                    let n = spare.len().min(self.size - done);
                    spare[..n].copy_from_slice(black_box(&self.source[done..done + n]));
                    list.filled(n);
                    done += n;
                }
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
) -> usize {
    if exact {
        let sent = client
            .send_data_exact(id, body.size, false, |list, size| {
                body.read(list, size);
                true
            })
            .unwrap();
        assert_eq!(sent, body.size);
        sent
    } else {
        if staged.is_empty() {
            body.read(staged, usize::MAX);
        }
        client.send_data_from(id, staged, false).unwrap()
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
    // A read in place fills one frame.
    assert!(
        !exact || size <= 16_384,
        "an exact read longer than a frame"
    );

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

    // Bytes that differ by position, so that verifying finds data out of
    // order as well as wrong.
    let pattern = |size: usize, step: usize| -> Vec<u8> {
        (0..size).map(|index| (index * step % 251) as u8).collect()
    };
    let chunk_size = if kind == Kind::Lend { size - 4 } else { size };
    let mut body = Body {
        kind,
        chunk: SharedBuffer::from(pattern(chunk_size, 7)),
        size,
        source: pattern(size, 9),
    };
    let mut staged = BufferList::new();
    // Warm up the lists' storage and queues.
    let mut warmed = 0;
    for _ in 0..4 {
        for _ in 0..batch {
            warmed += frame(exact, &mut client, id, &mut body, &mut staged);
        }
        write(client.output());
    }
    if std::env::var("VERIFY").as_deref() == Ok("1") {
        // The body's reads, one after another, as a stream: a read longer
        // than a frame arrives in several, and a frame may end inside one.
        let read = match kind {
            Kind::Append => body.chunk.to_vec(),
            Kind::Lend => [&body.chunk[..], b"tail"].concat(),
            Kind::Spare => body.source.clone(),
        };
        let mut position = warmed;
        let mut sent = 0;
        let mut received = 0;
        for _ in 0..count {
            sent += frame(exact, &mut client, id, &mut body, &mut staged);
            let bytes: Vec<u8> = client.output().segments().flatten().copied().collect();
            write(client.output());
            let mut input = StreamBuffer::new();
            input.extend(&bytes);
            server.receive(&mut input, now).unwrap();
            while let Some(event) = server.poll_event() {
                if let Event::Data { data, .. } = event {
                    for &byte in data.iter() {
                        assert_eq!(byte, read[position % size], "byte {position}");
                        position += 1;
                    }
                    received += data.len();
                }
            }
        }
        assert_eq!(received, sent);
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
