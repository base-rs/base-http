// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A differential oracle: tungstenite decodes the same input as the `wire`
//! decoder, and the two must agree on the messages delivered and on whether
//! the input violates the protocol. Tests and the fuzz target use it.
//!
//! The decoders legitimately differ in when they fail: this one fails as soon
//! as a header or a piece breaks a rule, while tungstenite reads a frame whole
//! before checking it. So a failure here may come while tungstenite still
//! waits for the rest of a frame; it must then have delivered the same
//! messages, since nothing it reads follows the frame that failed here. Tungstenite also reports a close code not allowed on
//! the wire as a close of 1002, rather than a failure, and does not allow 1014,
//! which the IANA registry assigned after RFC 6455.
use std::io::{self, Read, Write};

use tungstenite::protocol::{Role as TheirRole, WebSocket, WebSocketConfig};

use crate::wire::{CloseFrame, DEFAULT_MESSAGE_LIMIT, Decoder, Event, Message, MessageKind, Role};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Seen {
    Text(String),
    Binary(Vec<u8>),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close(Option<(u16, String)>),
}

fn close(close: Option<CloseFrame<'_>>) -> Seen {
    Seen::Close(close.map(|close| (close.code.get(), close.reason.to_owned())))
}

// What a decoder delivered, and whether it failed.
#[derive(Debug, Default)]
struct Outcome {
    seen: Vec<Seen>,
    failed: bool,
    // Whether tungstenite failed on a frame or message over its limit.
    too_big: bool,
}

/// How the `wire` decoder reads: piece by piece, message by message, or
/// switching between the two.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Reading {
    Events,
    Messages,
    Mixed,
}

// Read with `decoder`, pushing `chunks` in turn.
fn ours(mut decoder: Decoder, chunks: &[&[u8]], reading: Reading) -> Outcome {
    let mut outcome = Outcome::default();
    // Pieces read so far of an unfinished message.
    let mut pieces = Vec::new();
    let mut toggle = false;
    for chunk in chunks {
        decoder.push(chunk.to_vec());
        loop {
            toggle = !toggle;
            let by_event = match reading {
                Reading::Events => true,
                Reading::Messages => false,
                Reading::Mixed => toggle,
            };
            let result = if by_event {
                decoder.next_event().map(|event| {
                    event.map(|event| match event {
                        Event::Data(data) => {
                            pieces.extend_from_slice(data.payload.as_bytes());
                            data.message_end
                                .then(|| whole(&mut pieces, data.payload.kind()))
                        }
                        Event::Ping(payload) => Some(Seen::Ping(payload.to_vec())),
                        Event::Pong(payload) => Some(Seen::Pong(payload.to_vec())),
                        Event::Close(frame) => Some(close(frame)),
                    })
                })
            } else {
                decoder.next_message().map(|message| {
                    message.map(|message| {
                        Some(match message {
                            Message::Text(text) => {
                                pieces.extend_from_slice(text.as_bytes());
                                whole(&mut pieces, MessageKind::Text)
                            }
                            Message::Binary(bytes) => {
                                pieces.extend_from_slice(bytes);
                                whole(&mut pieces, MessageKind::Binary)
                            }
                            Message::Ping(payload) => Seen::Ping(payload.to_vec()),
                            Message::Pong(payload) => Seen::Pong(payload.to_vec()),
                            Message::Close(frame) => close(frame),
                        })
                    })
                })
            };
            match result {
                Ok(Some(seen)) => outcome.seen.extend(seen),
                Ok(None) => break,
                Err(_) => {
                    outcome.failed = true;
                    return outcome;
                }
            }
        }
    }
    outcome
}

// A finished message from the pieces read of it.
fn whole(pieces: &mut Vec<u8>, kind: MessageKind) -> Seen {
    let bytes = std::mem::take(pieces);
    match kind {
        MessageKind::Text => Seen::Text(String::from_utf8(bytes).expect("checked text")),
        MessageKind::Binary => Seen::Binary(bytes),
    }
}

// The input, read to its end; what tungstenite's pongs and closes write is
// discarded.
struct Input<'a>(&'a [u8]);

impl Read for Input<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.0.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.0.read(buffer)
    }
}

impl Write for Input<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// Read `bytes` with tungstenite, limiting data messages to `limit`.
// Tungstenite always needs a limit: it reserves a frame's announced length
// before reading the payload.
fn theirs(bytes: &[u8], role: Role, limit: usize) -> Outcome {
    let role = match role {
        Role::Client => TheirRole::Client,
        Role::Server => TheirRole::Server,
    };
    // Control frames are not limited here, as the frame limit would.
    let config = WebSocketConfig::default()
        .max_message_size(Some(limit))
        .max_frame_size(Some(limit.max(125)));
    let mut socket = WebSocket::from_raw_socket(Input(bytes), role, Some(config));
    let mut outcome = Outcome::default();
    loop {
        let seen = match socket.read() {
            Ok(tungstenite::Message::Text(text)) => Seen::Text(text.as_str().to_owned()),
            Ok(tungstenite::Message::Binary(bytes)) => Seen::Binary(bytes.to_vec()),
            Ok(tungstenite::Message::Ping(payload)) => Seen::Ping(payload.to_vec()),
            Ok(tungstenite::Message::Pong(payload)) => Seen::Pong(payload.to_vec()),
            Ok(tungstenite::Message::Close(frame)) => Seen::Close(
                frame.map(|frame| (u16::from(frame.code), frame.reason.as_str().to_owned())),
            ),
            Ok(tungstenite::Message::Frame(_)) => unreachable!("tungstenite reads no raw frames"),
            Err(tungstenite::Error::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                return outcome;
            }
            Err(error) => {
                outcome.failed = true;
                outcome.too_big = matches!(error, tungstenite::Error::Capacity(_));
                return outcome;
            }
        };
        let closed = matches!(seen, Seen::Close(_));
        outcome.seen.push(seen);
        // Nothing after the close matters; tungstenite reports what follows
        // as an error, which this decoder ignores.
        if closed {
            return outcome;
        }
    }
}

// Tungstenite's report of a close code not allowed on the wire.
fn violation() -> Seen {
    Seen::Close(Some((1002, "Protocol violation".to_owned())))
}

/// Decode `bytes`, pushed in `chunks` that together make them, with both
/// decoders, and panic if they disagree.
///
/// `limit` applies only when messages alone are read: pieces are not limited,
/// and whether a message read partly as pieces is depends on which read met
/// its header, which tungstenite cannot follow.
pub(crate) fn compare(bytes: &[u8], chunks: &[&[u8]], role: Role, reading: Reading, limit: usize) {
    let limited = matches!(reading, Reading::Messages);
    let limit = if limited {
        limit
    } else {
        DEFAULT_MESSAGE_LIMIT
    };
    let mut ours = ours(
        Decoder::new(role).with_message_limit(limit),
        chunks,
        reading,
    );
    let mut theirs = theirs(bytes, role, limit);
    // Unlimited pieces of a frame over tungstenite's limit, which input this
    // short never completes.
    if !limited && theirs.too_big && !ours.failed {
        theirs.failed = false;
    }
    // The close codes the decoders allow differently.
    if let Some(Seen::Close(Some((1014, _)))) = ours.seen.last() {
        *ours.seen.last_mut().unwrap() = violation();
    }
    if ours.failed
        && theirs.seen.len() == ours.seen.len() + 1
        && theirs.seen.last() == Some(&violation())
    {
        ours.seen.push(violation());
        ours.failed = false;
    }
    let agreed = if ours.failed {
        // This decoder failed no later than tungstenite, which delivered the
        // same messages.
        theirs.seen == ours.seen
    } else {
        !theirs.failed && theirs.seen == ours.seen
    };
    assert!(
        agreed,
        "the decoders disagree on {bytes:?} in {} chunks, {reading:?} as {role:?} limited to {limit:?}:\nours {ours:?}\ntheirs {theirs:?}",
        chunks.len()
    );
}

/// Compare the decoders on input the fuzzer chose: its first byte chooses the
/// role, the reading and the limit, its second how the rest is split into
/// chunks.
pub(crate) fn fuzz(input: &[u8]) {
    let [choice, seed, bytes @ ..] = input else {
        return;
    };
    let role = if choice & 1 == 0 {
        Role::Server
    } else {
        Role::Client
    };
    let reading = match (choice >> 1) % 3 {
        0 => Reading::Events,
        1 => Reading::Messages,
        _ => Reading::Mixed,
    };
    let limit = match choice >> 4 {
        0 => DEFAULT_MESSAGE_LIMIT,
        limit => usize::from(limit) * 4,
    };
    let mut chunks = Vec::new();
    let (mut rest, mut state) = (bytes, u32::from(*seed) | 1);
    while !rest.is_empty() {
        state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        let size = (state >> 16) as usize % (usize::from(*seed) + 2);
        let (chunk, after) = rest.split_at(size.min(rest.len()));
        chunks.push(chunk);
        rest = after;
    }
    compare(bytes, &chunks, role, reading, limit);
}

#[cfg(test)]
mod tests {
    use super::*;

    // A frame with first byte `first`, masked when sent to a server.
    fn frame(role: Role, first: u8, payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![first];
        let masked = role == Role::Server;
        let length = payload.len();
        let mask_bit = if masked { 0x80 } else { 0 };
        if length < 126 {
            frame.push(mask_bit | length as u8);
        } else {
            frame.push(mask_bit | 126);
            frame.extend((length as u16).to_be_bytes());
        }
        let mut payload = payload.to_vec();
        if masked {
            let key = [3, 141, 59, 26];
            frame.extend(key);
            crate::wire::apply_mask(&mut payload, key, 0);
        }
        frame.extend(payload);
        frame
    }

    // Compare whole, at every split, and a byte at a time, in every reading.
    fn agree(role: Role, bytes: &[u8], limit: usize) {
        for reading in [Reading::Events, Reading::Messages, Reading::Mixed] {
            compare(bytes, &[bytes], role, reading, limit);
            for split in 0..=bytes.len() {
                let (head, tail) = bytes.split_at(split);
                compare(bytes, &[head, tail], role, reading, limit);
            }
            let singles: Vec<&[u8]> = bytes.chunks(1).collect();
            compare(bytes, &singles, role, reading, limit);
        }
    }

    fn stream(role: Role, frames: &[(u8, &[u8])]) -> Vec<u8> {
        frames
            .iter()
            .flat_map(|(first, payload)| frame(role, *first, payload))
            .collect()
    }

    const LIMIT: usize = DEFAULT_MESSAGE_LIMIT;

    #[test]
    fn the_decoders_agree_on_valid_conversations() {
        for role in [Role::Server, Role::Client] {
            let bytes = stream(
                role,
                &[
                    (0x01, b"a\xe2"),
                    (0x89, b"ping"),
                    (0x00, b"\x82\xac"),
                    (0x80, "ü".as_bytes()),
                    (0x82, &[7; 200]),
                    (0x8a, b""),
                    (0x81, b""),
                    (0x88, b"\x03\xe8bye"),
                    (0x81, b"after"),
                ],
            );
            agree(role, &bytes, LIMIT);
        }
    }

    #[test]
    fn the_decoders_agree_on_violations() {
        let role = Role::Client;
        for frames in [
            // Invalid text, with a ping before the message would end.
            &[(0x01, &b"ok\xff"[..]), (0x89, b""), (0x80, b"!")][..],
            &[(0x81, b"a\xe2\x82")],
            &[(0xc1, b"reserved bit")],
            &[(0x83, b"reserved opcode")],
            &[(0x09, b"fragmented ping")],
            &[(0x80, b"continuation alone")],
            &[(0x01, b"a"), (0x82, b"b")],
            &[(0x88, b"\x03")],
            &[(0x88, b"\x03\xe8\xff")],
            &[(0x88, b"\x03\xed")],
            &[(0x88, b"\x03\xf6")],
            &[(0x88, b"\x0b\xb8app")],
        ] {
            agree(role, &stream(role, frames), LIMIT);
        }
        // A masked frame to a client, and an unmasked one to a server.
        agree(Role::Client, &frame(Role::Server, 0x81, b"masked"), LIMIT);
        agree(Role::Server, &frame(Role::Client, 0x81, b"plain"), LIMIT);
    }

    #[test]
    fn the_decoders_agree_on_limits() {
        let role = Role::Client;
        agree(
            role,
            &stream(role, &[(0x82, &[1; 12]), (0x89, &[2; 100])]),
            8,
        );
        agree(role, &stream(role, &[(0x02, &[1; 6]), (0x80, &[2; 6])]), 10);
        agree(role, &stream(role, &[(0x81, &[b'a'; 10])]), 10);
        // A frame announcing more than tungstenite could hold, read as pieces
        // too.
        let mut huge = stream(role, &[(0x89, b"before")]);
        huge.extend([0x82, 127, 0, 0, 0x7f, 0xff, 0, 0, 0, 0, 1, 2]);
        agree(role, &huge, LIMIT);
    }

    #[test]
    fn fuzz_input_is_split_and_compared() {
        let bytes = stream(Role::Client, &[(0x81, b"hello"), (0x89, b"")]);
        for choice in [0u8, 1, 3, 5, 0x21, 0xf3] {
            for seed in [0u8, 1, 7, 255] {
                fuzz(&[&[choice, seed][..], &bytes].concat());
            }
        }
        fuzz(&[0]);
    }
}
