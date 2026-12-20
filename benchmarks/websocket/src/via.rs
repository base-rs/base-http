// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! How a session reads messages from its input body, with the decoder of this
//! build: the body is read into the decoder's own input with
//! `session::read`, which lends the input's storage to the body buffer for the
//! read, and a message kept is taken with
//! `take_payload`, shared where it arrived when it is large, or, as
//! `SESSION_KEEP` says, copied into a destination of the application's: `box`,
//! a `Box<[u8]>` of its own, as the floor keeps it; `vec`, a vector of the
//! application's for each message kept at once, reused; or `pool`, a vector
//! taken from a pool the application keeps, moved where the message goes,
//! and returned to the pool when it is dropped. With `SESSION_BATCH=1`,
//! messages are read with `decode_messages`, every whole message of a read
//! at once, a message kept taken by stopping at it.
//! [`main.patch`](../main.patch) replaces this file with `main`'s way: each
//! read's data copied into a vector pushed to `main`'s decoder, and a message kept
//! copied into a vector of its own.

use std::{fmt::Debug, hint::black_box};

use base_http::body::ReadableBody;
use base_http_websocket::{
    session,
    wire::{Decoder, Message, Role, SharedBytes},
};
use base_scheduler::Cancellation;

/// Whether this build's decoder can leave text unchecked.
pub const UNCHECKED: bool = true;

/// A server's session reading client frames, keeping its decoder across
/// connections.
pub struct Session {
    decoder: Decoder,
    // The last messages kept, as an application queueing them for another
    // task holds a few: each replaces the oldest, which is dropped then.
    kept: Vec<SharedBytes>,
    boxed: Vec<Box<[u8]>>,
    owned: Vec<Vec<u8>>,
    pool: Vec<Vec<u8>>,
    keep: Keep,
    batch: bool,
    next: usize,
}

// Where a message kept goes.
#[derive(Clone, Copy)]
enum Keep {
    Shared,
    Boxed,
    Owned,
    Pooled,
}

// How many messages are kept at once.
const KEPT_AT_ONCE: usize = 4;

impl Session {
    pub fn new(limit: usize, validate: bool) -> Self {
        Self {
            decoder: Decoder::new(Role::Server)
                .with_message_size_limit(limit)
                .with_text_validation(validate),
            kept: Vec::new(),
            boxed: Vec::new(),
            owned: Vec::new(),
            pool: Vec::new(),
            keep: match std::env::var("SESSION_KEEP").as_deref() {
                Err(_) | Ok("shared") => Keep::Shared,
                Ok("box") => Keep::Boxed,
                Ok("vec") => Keep::Owned,
                Ok("pool") => Keep::Pooled,
                Ok(other) => panic!("SESSION_KEEP={other}"),
            },
            batch: std::env::var("SESSION_BATCH").as_deref() == Ok("1"),
            next: 0,
        }
    }

    // Keep what the decoder found, as `self.keep` says, returning its length.
    fn keep(&mut self) -> usize {
        let at = self.next;
        self.next = (self.next + 1) % KEPT_AT_ONCE;
        if let Keep::Shared = self.keep {
            let kept = self.decoder.take_payload().expect("a message");
            let length = kept.len();
            if self.kept.len() < KEPT_AT_ONCE {
                self.kept.push(kept);
            } else {
                self.kept[at] = kept;
            }
            return length;
        }
        let bytes = match self.decoder.message().expect("a message") {
            Message::Text(text) => text.as_bytes(),
            Message::Binary(data) | Message::UncheckedText(data) => data,
            other => panic!("{other:?}"),
        };
        match self.keep {
            Keep::Boxed => {
                let kept: Box<[u8]> = bytes.into();
                if self.boxed.len() < KEPT_AT_ONCE {
                    self.boxed.push(kept);
                } else {
                    self.boxed[at] = kept;
                }
            }
            Keep::Owned => {
                if self.owned.len() < KEPT_AT_ONCE {
                    self.owned.push(Vec::new());
                }
                let kept = &mut self.owned[at];
                kept.clear();
                kept.extend_from_slice(bytes);
            }
            Keep::Pooled => {
                let mut kept = self.pool.pop().unwrap_or_default();
                kept.clear();
                kept.extend_from_slice(bytes);
                if self.owned.len() < KEPT_AT_ONCE {
                    self.owned.push(kept);
                } else {
                    let dropped = std::mem::replace(&mut self.owned[at], kept);
                    self.pool.push(dropped);
                }
            }
            Keep::Shared => unreachable!("kept above"),
        }
        bytes.len()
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
            let read = session::read(&mut self.decoder, body, &never)
                .await
                .unwrap();
            if self.batch {
                loop {
                    let mut length = 0;
                    let flow = self
                        .decoder
                        .decode_messages(|message| {
                            if keep {
                                return std::ops::ControlFlow::Break(());
                            }
                            length += match message {
                                Message::Text(text) => black_box(text).len(),
                                Message::Binary(data) | Message::UncheckedText(data) => {
                                    black_box(data).len()
                                }
                                other => panic!("{other:?}"),
                            } as u64;
                            messages += 1;
                            std::ops::ControlFlow::Continue(())
                        })
                        .unwrap();
                    bytes += length;
                    if flow.is_continue() {
                        break;
                    }
                    bytes += self.keep() as u64;
                    messages += 1;
                }
                if read.is_end() {
                    return (messages, bytes);
                }
                continue;
            }
            while self.decoder.decode_message().unwrap() {
                if keep {
                    bytes += self.keep() as u64;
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
