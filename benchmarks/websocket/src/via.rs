// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! How a session reads messages from its input body, with the decoder of this
//! build: the body is read into the decoder's own input, swapped in as the
//! body buffer's storage for the read, and a message kept is taken with
//! `take_payload`, shared where it arrived when it is large.
//! [`main.patch`](../main.patch) replaces this file with `main`'s way: each
//! read's data copied into a vector pushed to `main`'s decoder, and a message kept
//! copied into a vector of its own.

use std::{fmt::Debug, hint::black_box, mem};

use base_http::body::{BodyBuffer, ReadableBody};
use base_http_websocket::wire::{Decoder, Message, Role, SharedBytes};
use base_scheduler::Cancellation;

/// Whether this build's decoder can leave text unchecked.
pub const UNCHECKED: bool = true;

/// A server's session reading client frames, keeping its decoder and buffer
/// across connections.
pub struct Session {
    decoder: Decoder,
    buffer: BodyBuffer,
    // The last messages kept, as an application queueing them for another
    // task holds a few: each replaces the oldest, which is dropped then.
    kept: Vec<SharedBytes>,
    next: usize,
}

// How many messages are kept at once.
const KEPT_AT_ONCE: usize = 4;

impl Session {
    pub fn new(limit: usize, validate: bool) -> Self {
        Self {
            decoder: Decoder::new(Role::Server)
                .with_message_limit(limit)
                .with_text_validation(validate),
            buffer: BodyBuffer::new(),
            kept: Vec::new(),
            next: 0,
        }
    }

    /// Read `body` to its end, returning the data messages and their bytes;
    /// when `keep`, each is kept beyond the next read, replacing the oldest
    /// of the last four kept, which is dropped then.
    pub async fn drain<B: ReadableBody>(&mut self, body: &mut B, keep: bool) -> (u64, u64)
    where
        B::Error: Debug,
    {
        let never = Cancellation::never();
        let (mut messages, mut bytes) = (0, 0);
        loop {
            // The body reads into the decoder's input, which offers a large
            // frame room for more of it.
            let input = self.decoder.input();
            mem::swap(self.buffer.own_mut(), input);
            let read = body.read(&mut self.buffer, usize::MAX, &never).await;
            mem::swap(self.buffer.own_mut(), input);
            let read = read.unwrap();
            while self.decoder.decode_message().unwrap() {
                if keep {
                    let kept = self.decoder.take_payload().expect("a message");
                    bytes += kept.len() as u64;
                    if self.kept.len() < KEPT_AT_ONCE {
                        self.kept.push(kept);
                    } else {
                        self.kept[self.next] = kept;
                    }
                    self.next = (self.next + 1) % KEPT_AT_ONCE;
                } else {
                    bytes += match self.decoder.message().expect("a message") {
                        Message::Text(text) => black_box(text).len(),
                        Message::Binary(data) | Message::UncheckedText(data) => {
                            black_box(data).len()
                        }
                        other => panic!("{other:?}"),
                    } as u64;
                }
                messages += 1;
            }
            if read.is_end() {
                return (messages, bytes);
            }
        }
    }
}
