// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! How this build sends one message to many connections: each connection has
//! an encoder and a body buffer, reused, into which `session::write_message`
//! writes an owned message's header and gives its payload without a copy,
//! or, for `copy`, the header and a copy of the payload, as `main`'s
//! applications do; [`main.patch`](../main.patch) replaces this file with
//! `main`'s way, a header and a copy of the payload in a vector for each
//! connection. Frames are gathered for one vectored write, or sent through
//! base-http1's writer, as [`fanout_http1`](crate::fanout_http1) does.

use std::{hint::black_box, io::IoSlice, os::fd::AsRawFd};

use base_http::body::BufferList;
use base_http1::RequestWriter;

use base_http_websocket::{
    session,
    wire::{Decoder, Encoder, Message, MessageKind, OwnedMessage, Role, apply_mask},
};

/// Whether this build measures `mode`.
pub fn supports(mode: &str) -> bool {
    matches!(
        mode,
        "shared" | "assembled" | "built" | "adopted" | "direct" | "copy"
    )
}

/// A server's connections, each with its encoder and its buffer.
pub struct Connections {
    connections: Vec<(Encoder, BufferList)>,
    // Each connection's base-http1 writer, when frames go through one.
    writers: Vec<RequestWriter<crate::fanout_http1::Sink>>,
    // Where frames are written, with `writev`, when they are.
    sink: Option<std::fs::File>,
    // The message sent, kept once, as a server keeps what one client sent.
    message: Option<OwnedMessage>,
}

impl Connections {
    pub fn new(recipients: usize, write: bool) -> Self {
        // With `FANOUT_PREALLOC=n`, 64 KiB and n bytes are allocated and kept
        // before anything else, as `fanout` places each case, so that the
        // blocks then taken from the heap's end lie n bytes further on than
        // at 0, as a connection's buffer and a kept message's payload are.
        // The 64 KiB, more than any block freed before, make this block come
        // from the heap's end, which a smaller one, taking a freed block,
        // would leave where it was; a small block taken from those freed
        // before, as a shared message's header-only buffer or an assembled or
        // built message's 16-byte payload is, stays where it is. The block is
        // hidden from the optimizer, which would otherwise remove it, as it
        // is never read.
        if let Ok(bytes) = std::env::var("FANOUT_PREALLOC") {
            let bytes: usize = bytes.parse().expect("bytes");
            black_box(vec![0u8; (64 << 10) + bytes]).leak();
        }
        Self {
            connections: (0..recipients)
                .map(|_| (Encoder::new(Role::Server), BufferList::new()))
                .collect(),
            writers: crate::fanout_http1::writers(recipients, write),
            sink: write.then(|| std::fs::File::create("/dev/null").expect("/dev/null")),
            message: None,
        }
    }

    /// Where the first connection's buffer puts a frame's first byte, as its
    /// own storage receives every frame's header, and where the kept
    /// message's payload lies, when a message is kept: a header written to
    /// the buffer and cleared, outside any measurement. A frame is not
    /// written as `send` writes it, as a second caller of
    /// `session::write_message` changed the code `send` compiles to.
    pub fn frame_addresses(&mut self) -> (usize, Option<usize>) {
        let payload = self
            .message
            .as_ref()
            .and_then(|message| message.payload())
            .map(|payload| payload.as_ptr() as usize);
        let (encoder, buffer) = &mut self.connections[0];
        let header = encoder.data(MessageKind::Binary, true, 0, None);
        buffer.extend(header.as_ref());
        let address = buffer
            .segments()
            .next()
            .map_or(0, |segment| segment.as_ptr() as usize);
        buffer.clear();
        (address, payload)
    }

    /// Send `payload`, as a binary message, to every connection, returning
    /// the bytes sent.
    pub fn send(&mut self, mode: &str, payload: &[u8]) -> usize {
        let direct = mode == "direct";
        if mode != "copy" && self.message.is_none() {
            self.message = Some(match mode {
                "built" => Message::Binary(payload.into()).into_owned(),
                "adopted" => OwnedMessage::binary(payload.to_vec()),
                _ => received(payload, mode == "assembled"),
            });
        }
        let message = self.message.as_ref();
        let mut sent = 0;
        let mut writers = self.writers.iter_mut();
        for (encoder, buffer) in &mut self.connections {
            if direct && let Some(message) = message {
                let kind = message.kind().expect("a data message");
                let payload = message.payload().expect("a data message");
                let header = encoder.data(kind, true, payload.len(), None);
                buffer.extend(header.as_ref());
                buffer.extend(payload);
            } else if let Some(message) = message {
                session::write_message(encoder, message, None, buffer);
            } else {
                let header = encoder.data(MessageKind::Binary, true, payload.len(), None);
                buffer.extend(header.as_ref());
                buffer.extend(payload);
            }
            sent += match writers.next() {
                Some(writer) => crate::fanout_http1::send(writer, buffer),
                None => flush(buffer, self.sink.as_ref()),
            };
        }
        sent
    }
}

// `payload` as a server receives it from a client and keeps it, to send on:
// a masked frame decoded, and the message kept with `into_owned`.
fn received(payload: &[u8], assembled: bool) -> OwnedMessage {
    const KEY: [u8; 4] = [0x12, 0x34, 0x56, 0x78];
    let mut encoder = Encoder::new(Role::Client);
    // Assembled, in four fragments, which the decoder gathers at the input's
    // front, with nothing consumed before them.
    let pieces: Vec<&[u8]> = if assembled {
        payload.chunks(payload.len().div_ceil(4).max(1)).collect()
    } else {
        vec![payload]
    };
    let mut frame = Vec::new();
    for (index, piece) in pieces.iter().enumerate() {
        let fin = index + 1 == pieces.len();
        let header = encoder.data(MessageKind::Binary, fin, piece.len(), Some(KEY));
        frame.extend(header.as_ref());
        let start = frame.len();
        frame.extend(*piece);
        apply_mask(&mut frame[start..], KEY, 0);
    }
    let mut decoder = Decoder::new(Role::Server).with_message_size_limit(usize::MAX);
    decoder.input().adopt(frame);
    let message = decoder
        .next_message()
        .expect("a valid frame")
        .expect("a message");
    message.into_owned()
}

// Gather the buffer's frame for one vectored write, write it when there is
// a sink, and clear the buffer, returning its length.
#[inline]
fn flush(buffer: &mut BufferList, sink: Option<&std::fs::File>) -> usize {
    let mut slices = [IoSlice::new(&[]); 4];
    let mut count = 0;
    let mut length = 0;
    for segment in buffer.segments() {
        slices[count] = IoSlice::new(segment);
        count += 1;
        length += segment.len();
    }
    match sink {
        Some(sink) => {
            // SAFETY: the slices are `iovec`s over live segments, as
            // `IoSlice` guarantees, and `count` of them are initialized.
            let written = unsafe {
                libc::writev(
                    sink.as_raw_fd(),
                    slices.as_ptr().cast::<libc::iovec>(),
                    count as libc::c_int,
                )
            };
            assert_eq!(written, length as isize);
        }
        None => {
            black_box(&slices[..count]);
        }
    }
    buffer.clear();
    length
}
