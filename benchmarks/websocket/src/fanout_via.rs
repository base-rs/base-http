// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! How this build sends one message to many connections: each connection has
//! an encoder and a body buffer, reused, into which `session::write_message`
//! writes an owned message's header and gives its payload without a copy,
//! or, for `copy`, the header and a copy of the payload, as `main`'s
//! applications do; [`main.patch`](../main.patch) replaces this file with
//! `main`'s way, a header and a copy of the payload in a vector for each
//! connection.

use std::{hint::black_box, io::IoSlice, os::fd::AsRawFd};

use base_http::body::BodyBuffer;
use base_http_websocket::{
    session,
    wire::{Decoder, Encoder, Message, MessageKind, OwnedMessage, Role, apply_mask},
};

/// Whether this build measures `mode`.
pub fn supports(mode: &str) -> bool {
    matches!(mode, "shared" | "assembled" | "built" | "direct" | "copy")
}

/// A server's connections, each with its encoder and its buffer.
pub struct Connections {
    connections: Vec<(Encoder, BodyBuffer)>,
    // Where frames are written, with `writev`, when they are.
    sink: Option<std::fs::File>,
    // The message sent, kept once, as a server keeps what one client sent.
    message: Option<OwnedMessage>,
}

impl Connections {
    pub fn new(recipients: usize, write: bool) -> Self {
        Self {
            connections: (0..recipients)
                .map(|_| (Encoder::new(Role::Server), BodyBuffer::new()))
                .collect(),
            sink: write.then(|| std::fs::File::create("/dev/null").expect("/dev/null")),
            message: None,
        }
    }

    /// Send `payload`, as a binary message, to every connection, returning
    /// the bytes sent.
    pub fn send(&mut self, mode: &str, payload: &[u8]) -> usize {
        let direct = mode == "direct";
        if mode != "copy" && self.message.is_none() {
            self.message = Some(match mode {
                "built" => Message::Binary(payload.into()).into_owned(),
                _ => received(payload, mode == "assembled"),
            });
        }
        let message = self.message.as_ref();
        let mut sent = 0;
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
            sent += flush(buffer, self.sink.as_ref());
        }
        sent
    }
}

// `payload` as a server receives it from a client and keeps it, to send on:
// a masked frame decoded, and the message kept with `into_owned`.
fn received(payload: &[u8], assembled: bool) -> OwnedMessage {
    const KEY: [u8; 4] = [0x12, 0x34, 0x56, 0x78];
    let mut encoder = Encoder::new(Role::Client);
    // Assembled, a first fragment of at most 100 bytes, whose header is 2
    // bytes, leaves no room before the message for the header a server sends
    // it with, so that one of more than 1 KiB is sent after the block kept
    // apart; the rest follows in three fragments.
    let pieces: Vec<&[u8]> = if assembled {
        let (first, rest) = payload.split_at(payload.len().min(100));
        std::iter::once(first)
            .chain(rest.chunks(rest.len().div_ceil(3).max(1)))
            .collect()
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
fn flush(buffer: &mut BodyBuffer, sink: Option<&std::fs::File>) -> usize {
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
