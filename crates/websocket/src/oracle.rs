// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A differential oracle for the `wire` decoder. Tests and the fuzz target use
//! it.
//!
//! A reference model decodes the whole input frame by frame, as RFC 6455
//! states the rules, with none of the decoder's chunks, pieces or fast paths.
//! The decoder must agree with it exactly: on the messages delivered, and on
//! the close code of a failure, or on there being none. It checks a frame's
//! header in the decoder's order, since a frame can break more than one rule.
//!
//! Tungstenite, an independent implementation, checks the model in turn. It
//! differs in ways allowed for here: it checks a frame only once the frame is
//! whole, so the model can fail on a frame that tungstenite still waits for;
//! it checks a frame's length against its limit before any other rule of the
//! header; it reports a close code not allowed on the wire as a close of 1002,
//! rather than a failure; and it does not allow 1014, which the IANA registry
//! assigned after RFC 6455. It must always be given a limit, without which it
//! reserves a frame's announced length before reading it, and aborts on a
//! large one.
use std::{
    io::{self, Read, Write},
    ops::ControlFlow,
    str,
};

use base_http::body::{BodyBuffer, Read as BodyRead, ReadableBody, StreamBuffer};
use base_scheduler::Cancellation;
use tungstenite::protocol::{Role as TheirRole, WebSocket, WebSocketConfig};

use crate::{
    session,
    wire::{
        Bytes, CloseFrame, DEFAULT_MESSAGE_SIZE_LIMIT, Decoder, Encoder, Event, Message,
        MessageKind, OwnedMessage, Payload, Role, Sendable, Text,
    },
};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Seen {
    Text(String),
    // Text read without checking.
    UncheckedText(Vec<u8>),
    Binary(Vec<u8>),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close(Option<(u16, String)>),
}

fn close(close: Option<&CloseFrame<'_>>) -> Seen {
    Seen::Close(close.map(|close| (close.code.get(), utf8(close.reason).to_owned())))
}

// Messages kept with `into_owned`, each with the payload it had when it was
// found, which it must keep however the decoder reads on: a payload shared
// where it arrived is never written again while it is kept.
#[derive(Default)]
struct Kept(Vec<(OwnedMessage, Option<Vec<u8>>)>);

thread_local! {
    // Messages kept by sharing their payload where it arrived: with no
    // header before it, short enough to be copied when sent; with the header
    // written before it; sent after the header and first bytes kept apart;
    // and, never, both.
    static SHARED: std::cell::Cell<[usize; 4]> = const { std::cell::Cell::new([0; 4]) };
}

impl Kept {
    // Keep `message`, found with `payload`, checking it kept the same bytes,
    // and that sent, borrowed and kept, it is received as it was.
    fn keep(&mut self, message: Message<'_>, payload: Option<Vec<u8>>) {
        sent(&message, message);
        let owned = message.into_owned();
        assert_eq!(owned.payload().map(<[u8]>::to_vec), payload);
        assert_eq!(owned, message);
        sent(&owned, message);
        // Built again from its own bytes, as an application builds what it
        // broadcasts: equal, received as it was, and, large, held with the
        // header a server sends it with, so that it is sent as one piece.
        if let Some(bytes) = &payload {
            let built = match message {
                Message::Text(_) => Message::Text(Text::from(utf8(
                    str::from_utf8(bytes).expect("checked text"),
                ))),
                Message::UncheckedText(_) => Message::UncheckedText(Bytes::from(&bytes[..])),
                Message::Binary(_) => Message::Binary(Bytes::from(&bytes[..])),
                // Control frames, copied when kept however they were made.
                other => other,
            };
            let built = built.into_owned();
            assert_eq!(built, message);
            sent(&built, message);
            // And adopted, as an application adopts its own buffer.
            let adopted = match message {
                Message::Text(_) => Some(OwnedMessage::text(
                    String::from_utf8(bytes.clone()).expect("checked text"),
                )),
                Message::Binary(_) => Some(OwnedMessage::binary(bytes.clone())),
                _ => None,
            };
            if let Some(adopted) = adopted {
                assert_eq!(adopted, message);
                sent(&adopted, message);
                let kind = adopted.kind().expect("a data message");
                assert_eq!(
                    adopted.apart(kind).is_some(),
                    bytes.len() > crate::session::GIVEN_COPIED
                );
            }
            let framed = built.shared().1 != 0;
            assert_eq!(
                framed,
                built.kind().is_some() && bytes.len() > crate::session::GIVEN_COPIED
            );
        }
        // Counted when shared where it arrived, with the header before it
        // or kept apart, so that tests can tell the oracle reached sharing.
        let at = |payload: Option<&[u8]>| {
            payload
                .filter(|bytes| !bytes.is_empty())
                .map(<[u8]>::as_ptr)
        };
        if at(owned.payload()).is_some() && at(owned.payload()) == at(message.payload()) {
            let (_, framed) = owned.shared();
            let apart = owned.kind().and_then(|kind| owned.apart(kind)).is_some();
            SHARED.with(|shared| {
                let mut counts = shared.get();
                counts[usize::from(framed != 0) + 2 * usize::from(apart)] += 1;
                shared.set(counts);
            });
        }
        // Once in a while, the oldest goes, as an application drops what it
        // kept, so that the input's storage is reclaimed.
        if self.0.len() >= 8 {
            self.0.remove(0);
        }
        self.0.push((owned, payload));
        self.check();
    }

    // Whether every message kept still holds what it was found with.
    fn check(&self) {
        for (message, payload) in &self.0 {
            assert_eq!(message.payload().map(<[u8]>::to_vec), *payload);
            if let Message::Text(text) = message.as_message() {
                utf8(&text);
            }
            // A clone shares the same bytes.
            assert_eq!(
                message.clone().payload().map(<[u8]>::as_ptr),
                message.payload().map(<[u8]>::as_ptr)
            );
        }
    }
}

// Send `message` as a server, with `session::write_message`, and as a
// client, masked, and check that a decoder at the other end receives it as
// it was.
fn sent(message: &impl Sendable, borrowed: Message<'_>) {
    for (from, to, mask) in [
        (Role::Server, Role::Client, None),
        (Role::Client, Role::Server, Some([7, 1, 8, 2])),
    ] {
        let mut buffer = BodyBuffer::new();
        session::write_message(&mut Encoder::new(from), message, mask, &mut buffer);
        let wire: Vec<u8> = buffer.segments().flatten().copied().collect();
        let mut decoder = Decoder::new(to)
            .with_message_size_limit(usize::MAX)
            .with_text_validation(!matches!(borrowed, Message::UncheckedText(_)));
        decoder.input().extend(&wire);
        let received = decoder.next_message().expect("a valid frame");
        // Unchecked text is sent as text, and received checked when it is.
        match (borrowed, received) {
            (Message::UncheckedText(sent), Some(Message::UncheckedText(got))) => {
                assert_eq!(sent, got);
            }
            (Message::Close(sent), Some(Message::Close(got))) => {
                let cut = |close: Option<&CloseFrame<'_>>| {
                    close.map(|close| {
                        let payload = crate::wire::ClosePayload::new(close.code, close.reason);
                        payload.as_ref().to_vec()
                    })
                };
                assert_eq!(cut(sent.as_ref()), cut(got.as_ref()));
            }
            (sent, got) => assert_eq!(Some(sent), got),
        }
    }
}

// A message's payload, owned, as the oracle compares it.
fn payload_of(message: &Message<'_>) -> Option<Vec<u8>> {
    message.payload().map(<[u8]>::to_vec)
}

// What a decoder delivered, and the close code with which it failed, if it
// did.
#[derive(Debug, Default, PartialEq, Eq)]
struct Outcome {
    seen: Vec<Seen>,
    failure: Option<u16>,
}

// How the model's failure, if any, came about, for comparing tungstenite.
#[derive(Debug, Default)]
struct Failure {
    // The failing frame was all in the input.
    whole: bool,
    // The failure was a close code not allowed on the wire.
    close_code: bool,
    // The failing close frame's reason was not text either.
    bad_reason: bool,
}

/// How the `wire` decoder reads: piece by piece, message by message, or
/// switching between the two, by piece when the pattern's next bit is set.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Reading {
    Events,
    Messages,
    Mixed(u8),
    // Every whole message at once, with `decode_messages`.
    Batches,
}

/// How the `wire` decoder is used besides: whether it checks text, whether
/// messages it finds are kept with `Message::into_owned`, after
/// `decode_message` and inside `decode_messages`'s closure, and checked
/// until the end, whether input is read into
/// `input`'s spare room rather than added to it, whether input added is an
/// owned vector, which the input adopts when it holds nothing unread, or
/// borrowed bytes, which it copies, whether the next chunk is added as soon
/// as something is found, before what was found is read, and whether input
/// comes through the session layer, from a body that gives each chunk or
/// reads it, as the chunk's length is odd or even.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Use {
    pub validate: bool,
    pub take: bool,
    pub read: bool,
    pub owned: bool,
    pub early: bool,
    pub session: bool,
}

impl Use {
    #[cfg(test)]
    pub(crate) const PLAIN: Self = Self {
        validate: true,
        take: false,
        read: false,
        owned: false,
        early: false,
        session: false,
    };
}

// A body holding one chunk, which it gives, as a channel does, or reads into
// the buffer's own storage, as a connection does, doing `harm` to the buffer
// afterwards, and waiting once first when `waits`.
struct Fed {
    bytes: Vec<u8>,
    gives: bool,
    harm: Harm,
    waits: bool,
}

// What a hostile body does to the buffer it is handed, after adding its data.
#[derive(Clone, Copy, Debug)]
enum Harm {
    None,
    Change(usize),
    Advance(usize),
    Clear,
    Swap,
}

impl Fed {
    fn fill(&mut self, buffer: &mut BodyBuffer) -> BodyRead {
        let bytes = std::mem::take(&mut self.bytes);
        let size = bytes.len();
        if self.gives {
            buffer.give(bytes);
        } else {
            buffer.extend(&bytes);
        }
        match self.harm {
            Harm::None => {}
            Harm::Change(index) => {
                let data = buffer.data_mut();
                if !data.is_empty() {
                    let index = index % data.len();
                    data[index] ^= 0xc0;
                }
            }
            Harm::Advance(n) => buffer.advance(n.min(buffer.len())),
            Harm::Clear => buffer.clear(),
            Harm::Swap => {
                let mut other = StreamBuffer::from(vec![0xc3; 3]);
                std::mem::swap(buffer.own_mut(), &mut other);
            }
        }
        BodyRead { size, end: None }
    }
}

impl ReadableBody for Fed {
    type Error = io::Error;

    fn close(&mut self, _: Option<io::Error>) {}

    async fn read(
        &mut self,
        buffer: &mut BodyBuffer,
        _: usize,
        _: &Cancellation,
    ) -> Result<BodyRead, io::Error> {
        if std::mem::take(&mut self.waits) {
            let mut waited = false;
            std::future::poll_fn(|_| {
                if std::mem::replace(&mut waited, true) {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
        }
        Ok(self.fill(buffer))
    }

    fn try_read(
        &mut self,
        buffer: &mut BodyBuffer,
        _: usize,
    ) -> Result<Option<BodyRead>, io::Error> {
        Ok(Some(self.fill(buffer)))
    }
}

// Text the decoder offered, which must be UTF-8 as every `&str` must:
// checked again here rather than trusted, since the decoder makes it without
// a check of its own.
fn utf8(text: &str) -> &str {
    assert!(
        str::from_utf8(text.as_bytes()).is_ok(),
        "text that is not UTF-8"
    );
    text
}

// Give `decoder` a chunk as `uses` says: read into its input's spare room,
// adopted as an owned vector, copied, or read from a body by the session
// layer.
fn give(decoder: &mut Decoder, chunk: &[u8], uses: Use) {
    if uses.session {
        let mut body = Fed {
            bytes: chunk.to_vec(),
            gives: chunk.len() % 2 == 1,
            harm: Harm::None,
            waits: false,
        };
        session::try_read(decoder, &mut body).expect("read");
    } else if uses.read {
        // Into the input's spare room, as much as it offers at a time.
        let mut rest = chunk;
        while !rest.is_empty() && !decoder.is_closed() {
            let mut input = decoder.input();
            let spare = input.spare_up_to(rest.len());
            let n = spare.len();
            spare.copy_from_slice(&rest[..n]);
            input.filled(n);
            rest = &rest[n..];
        }
    } else if uses.owned {
        decoder.input().adopt(chunk.to_vec());
    } else {
        decoder.input().extend(chunk);
    }
}

// Whether `bytes` are text, or the start of it.
fn text_prefix(bytes: &[u8]) -> bool {
    match str::from_utf8(bytes) {
        Ok(_) => true,
        Err(error) => error.error_len().is_none(),
    }
}

// Decode `bytes` as `role` receives them, limiting data messages to `limit`,
// and checking text when `validate`.
fn model(bytes: &[u8], role: Role, limit: Option<u64>, validate: bool) -> (Outcome, Failure) {
    let mut outcome = Outcome::default();
    let mut failure = Failure::default();
    // The data message in progress: whether it is text, and its data.
    let mut message: Option<(bool, Vec<u8>)> = None;
    let mut announced = 0u64;
    let mut rest = bytes;
    let mut fail = |code: u16, whole: bool, close_code: bool| {
        failure.whole = whole;
        failure.close_code = close_code;
        Some(code)
    };
    outcome.failure = loop {
        let [first, second, ..] = *rest else {
            break None;
        };
        let masked = second & 0x80 != 0;
        let extended = match second & 0x7f {
            126 => 2,
            127 => 8,
            _ => 0,
        };
        let size = 2 + extended + if masked { 4 } else { 0 };
        if rest.len() < size {
            break None;
        }
        let length = match extended {
            2 => u64::from(u16::from_be_bytes([rest[2], rest[3]])),
            8 => u64::from_be_bytes(rest[2..10].try_into().unwrap()),
            _ => u64::from(second & 0x7f),
        };
        let available = &rest[size..];
        let whole = available.len() as u64 >= length;
        let (fin, opcode) = (first & 0x80 != 0, first & 0xf);
        let control = opcode >= 8;
        if length >> 63 != 0
            || first & 0x70 != 0
            || masked != (role == Role::Server)
            || !matches!(opcode, 0..=2 | 8..=10)
            || (opcode == 0 && message.is_none())
            || (matches!(opcode, 1 | 2) && message.is_some())
            || (control && (!fin || length > 125))
        {
            break fail(1002, whole, false);
        }
        if !control {
            if opcode != 0 {
                announced = 0;
            }
            announced = announced.saturating_add(length);
            if limit.is_some_and(|limit| announced > limit) {
                break fail(1009, whole, false);
            }
        }
        let mut payload = available[..available.len().min(length as usize)].to_vec();
        if masked {
            for (index, byte) in payload.iter_mut().enumerate() {
                *byte ^= rest[size - 4 + index % 4];
            }
        }
        if !control {
            let (text, data) = message.get_or_insert((opcode == 1, Vec::new()));
            data.extend(payload);
            // Text fails at the first byte that no continuation can make text.
            if validate && *text && !text_prefix(data) {
                break fail(1007, whole, false);
            }
            if !whole {
                break None;
            }
            if fin {
                let (text, data) = message.take().unwrap();
                outcome.seen.push(if text && !validate {
                    Seen::UncheckedText(data)
                } else if text {
                    match String::from_utf8(data) {
                        Ok(text) => Seen::Text(text),
                        Err(_) => break fail(1007, true, false),
                    }
                } else {
                    Seen::Binary(data)
                });
            }
        } else {
            if !whole {
                break None;
            }
            match (opcode, payload.as_slice()) {
                (9, _) => outcome.seen.push(Seen::Ping(payload)),
                (10, _) => outcome.seen.push(Seen::Pong(payload)),
                (_, []) => {
                    outcome.seen.push(Seen::Close(None));
                    break None;
                }
                (_, [_]) => break fail(1002, true, false),
                (_, [high, low, reason @ ..]) => {
                    let code = u16::from_be_bytes([*high, *low]);
                    if !matches!(code, 1000..=1003 | 1007..=1014 | 3000..=4999) {
                        failure.bad_reason = str::from_utf8(reason).is_err();
                        break fail(1002, true, true);
                    }
                    let Ok(reason) = str::from_utf8(reason) else {
                        break fail(1007, true, false);
                    };
                    outcome
                        .seen
                        .push(Seen::Close(Some((code, reason.to_owned()))));
                    break None;
                }
            }
        }
        rest = &rest[size + length as usize..];
    };
    (outcome, failure)
}

// Read with `decoder`, giving it `chunks` in turn, and check that it keeps its
// contract: it reads all it was given before returning `None`, a failure
// lasts, and a close ends reading.
fn ours(mut decoder: Decoder, chunks: &[&[u8]], reading: Reading, uses: Use) -> Outcome {
    let mut outcome = Outcome::default();
    let mut kept = Kept::default();
    // Pieces read so far of an unfinished message.
    let mut pieces = Vec::new();
    let mut turn = 0u32;
    // The variant of the pieces read so far of an unfinished message.
    let mut variant = None;
    // The next chunk to give.
    let mut next = 0;
    while next < chunks.len() {
        give(&mut decoder, chunks[next], uses);
        next += 1;
        loop {
            if let Reading::Batches = reading {
                match batch(&mut decoder, uses, &mut outcome, &mut kept, &mut turn) {
                    Some(true) => continue,
                    Some(false) => break,
                    None => return outcome,
                }
            }
            let by_event = match reading {
                Reading::Events => true,
                Reading::Messages | Reading::Batches => false,
                Reading::Mixed(pattern) => pattern.rotate_right(turn) & 1 != 0,
            };
            turn += 1;
            let validate = uses.validate;
            let result = if by_event {
                decoder.decode_event().map(|found| {
                    found.then(|| {
                        // Adding input while what was found is to be read
                        // must not change it.
                        if uses.early && next < chunks.len() {
                            give(&mut decoder, chunks[next], uses);
                            next += 1;
                        }
                        // What the event holds, owned.
                        let (bytes, data, seen) = match decoder.event().expect("an event found") {
                            Event::Data(data) => {
                                // Every piece of a message is of the same
                                // variant, text only when it is checked.
                                let piece = match data.payload {
                                    Payload::Text(text) => {
                                        utf8(text);
                                        0
                                    }
                                    Payload::UncheckedText(_) => 1,
                                    Payload::Binary(_) => 2,
                                };
                                assert_ne!(piece, if validate { 1 } else { 0 });
                                assert_eq!(*variant.get_or_insert(piece), piece);
                                if data.message_end {
                                    variant = None;
                                }
                                (
                                    data.payload.as_bytes().to_vec(),
                                    Some((data.message_end, data.payload.kind())),
                                    None,
                                )
                            }
                            Event::Ping(payload) => {
                                (payload.to_vec(), None, Some(Seen::Ping(payload.to_vec())))
                            }
                            Event::Pong(payload) => {
                                (payload.to_vec(), None, Some(Seen::Pong(payload.to_vec())))
                            }
                            Event::Close(frame) => (Vec::new(), None, Some(close(frame.as_ref()))),
                        };
                        // A piece is not a message; a control frame is.
                        assert_eq!(decoder.message().is_none(), data.is_some());
                        match data {
                            Some((message_end, kind)) => {
                                pieces.extend_from_slice(&bytes);
                                message_end.then(|| whole(&mut pieces, kind, validate))
                            }
                            None => seen,
                        }
                    })
                })
            } else {
                decoder.decode_message().map(|found| {
                    found.then(|| {
                        if uses.early && next < chunks.len() {
                            give(&mut decoder, chunks[next], uses);
                            next += 1;
                        }
                        let message = decoder.message().expect("a message found");
                        // A data message ends any pieces read of it before.
                        if !matches!(
                            message,
                            Message::Ping(_) | Message::Pong(_) | Message::Close(_)
                        ) {
                            variant = None;
                        }
                        // The bytes this read found, which pieces read before
                        // it do not include.
                        let found = payload_of(&message);
                        let seen = match &message {
                            Message::Text(text) => {
                                pieces.extend_from_slice(utf8(text).as_bytes());
                                whole(&mut pieces, MessageKind::Text, validate)
                            }
                            Message::Binary(bytes) => {
                                pieces.extend_from_slice(bytes);
                                whole(&mut pieces, MessageKind::Binary, validate)
                            }
                            Message::UncheckedText(bytes) => {
                                pieces.extend_from_slice(bytes);
                                whole(&mut pieces, MessageKind::Text, validate)
                            }
                            Message::Ping(payload) => Seen::Ping(payload.to_vec()),
                            Message::Pong(payload) => Seen::Pong(payload.to_vec()),
                            Message::Close(frame) => close(frame.as_ref()),
                        };
                        if uses.take {
                            kept.keep(message, found);
                        }
                        Some(seen)
                    })
                })
            };
            match result {
                Ok(Some(seen)) => outcome.seen.extend(seen),
                Ok(None) => {
                    assert!(decoder.needs_input() || decoder.is_closed());
                    // What the input keeps is bounded by what it holds of a
                    // message, however much was consumed between fragments.
                    assert!(decoder.retains_little(), "the input grew: {decoder:?}");
                    kept.check();
                    break;
                }
                Err(error) => {
                    assert_eq!(decoder.next_message(), Err(error));
                    assert_eq!(decoder.next_event(), Err(error));
                    outcome.failure = Some(error.code().get());
                    return outcome;
                }
            }
            if let Some(Seen::Close(_)) = outcome.seen.last() {
                assert!(decoder.is_closed());
            }
        }
    }
    kept.check();
    outcome
}

// Read every whole message the input holds with `decode_messages`, keeping
// data messages with `into_owned` when `uses` keeps what is found, by turns
// inside the closure and after stopping at one, and check its contract as
// `ours` does: whether to read on, `Some(true)`, or wait for more input,
// `Some(false)`; `None` once the decoder failed.
fn batch(
    decoder: &mut Decoder,
    uses: Use,
    outcome: &mut Outcome,
    kept: &mut Kept,
    turn: &mut u32,
) -> Option<bool> {
    let mut found = None;
    let result = decoder.decode_messages(|message| {
        let seen = match &message {
            Message::Text(text) => Seen::Text(utf8(text).to_owned()),
            Message::Binary(bytes) => Seen::Binary(bytes.to_vec()),
            Message::UncheckedText(bytes) => Seen::UncheckedText(bytes.to_vec()),
            Message::Ping(payload) => Seen::Ping(payload.to_vec()),
            Message::Pong(payload) => Seen::Pong(payload.to_vec()),
            Message::Close(frame) => close(frame.as_ref()),
        };
        outcome.seen.push(seen);
        if !uses.take || message.kind().is_none() {
            return ControlFlow::Continue(());
        }
        *turn += 1;
        let payload = payload_of(&message);
        if turn.is_multiple_of(3) {
            // Stopped at, to keep after.
            found = payload;
            ControlFlow::Break(())
        } else {
            kept.keep(message, payload);
            ControlFlow::Continue(())
        }
    });
    match result {
        Ok(ControlFlow::Break(())) => {
            // Stopped at a data message, which stays found.
            let message = decoder.message().expect("the message stopped at");
            assert_eq!(payload_of(&message), found);
            kept.keep(message, found);
            Some(true)
        }
        Ok(ControlFlow::Continue(())) => {
            assert!(decoder.needs_input() || decoder.is_closed());
            assert!(decoder.retains_little(), "the input grew: {decoder:?}");
            kept.check();
            Some(false)
        }
        Err(error) => {
            assert_eq!(decoder.next_message(), Err(error));
            outcome.failure = Some(error.code().get());
            None
        }
    }
}

// A finished message from the pieces read of it.
fn whole(pieces: &mut Vec<u8>, kind: MessageKind, validate: bool) -> Seen {
    let bytes = std::mem::take(pieces);
    match kind {
        MessageKind::Text if validate => {
            Seen::Text(String::from_utf8(bytes).expect("checked text"))
        }
        MessageKind::Text => Seen::UncheckedText(bytes),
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

// Read `bytes` with tungstenite, limiting data messages to `limit`, and
// report its failure as the close code it stands for.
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
                // Its protocol errors, and others, which input in memory
                // does not cause, as 1002.
                outcome.failure = Some(match error {
                    tungstenite::Error::Utf8(_) => 1007,
                    tungstenite::Error::Capacity(_) => 1009,
                    _ => 1002,
                });
                return outcome;
            }
        };
        let closed = matches!(seen, Seen::Close(_));
        outcome.seen.push(seen);
        // Nothing after the close matters; tungstenite reports what follows
        // as an error, which the decoders ignore.
        if closed {
            return outcome;
        }
    }
}

// Tungstenite's report of a close code not allowed on the wire.
fn violation() -> Seen {
    Seen::Close(Some((1002, "Protocol violation".to_owned())))
}

/// Decode `bytes`, given in `chunks` that together make them, with the
/// decoder, the model and tungstenite, and panic if they disagree.
///
/// `limit` applies only when messages alone are read: pieces are not limited,
/// and whether a message read partly as pieces is depends on which read met
/// its header.
pub(crate) fn compare(
    bytes: &[u8],
    chunks: &[&[u8]],
    role: Role,
    reading: Reading,
    limit: usize,
    uses: Use,
) {
    let limited = matches!(reading, Reading::Messages | Reading::Batches);
    let decoder = Decoder::new(role)
        .with_message_size_limit(if limited { limit } else { usize::MAX })
        .with_text_validation(uses.validate)
        .with_read_size(64);
    let ours = ours(decoder, chunks, reading, uses);
    let (model, failure) = model(bytes, role, limited.then_some(limit as u64), uses.validate);
    assert_eq!(
        ours,
        model,
        "the decoder disagrees with the model on {bytes:?} in {} chunks, {reading:?} as {role:?} limited to {limit}, {uses:?}",
        chunks.len()
    );
    // Tungstenite always checks text.
    if !uses.validate {
        return;
    }
    // Tungstenite must be limited, so read as pieces it may fail on a frame
    // longer than it allows that the model waits for.
    let theirs = theirs(
        bytes,
        role,
        if limited {
            limit
        } else {
            DEFAULT_MESSAGE_SIZE_LIMIT
        },
    );
    let mut expected = model.seen;
    if let Some(Seen::Close(Some((1014, _)))) = expected.last() {
        *expected.last_mut().unwrap() = violation();
    }
    let agreed = match (model.failure, theirs.failure) {
        // A bad close code is a close for tungstenite.
        (Some(_), None) if failure.close_code => {
            expected.push(violation());
            theirs.seen == expected
        }
        // Tungstenite checks a frame only once it is whole.
        (Some(_), None) => !failure.whole && theirs.seen == expected,
        (None, None) => theirs.seen == expected,
        // Tungstenite checks a frame's length before its other rules, and a
        // close frame's reason before its code.
        (Some(_), Some(1009)) => theirs.seen == expected,
        (Some(_), Some(1007)) if failure.bad_reason => theirs.seen == expected,
        (Some(code), Some(their_code)) => code == their_code && theirs.seen == expected,
        // Pieces are not limited, but tungstenite is; it fails otherwise only
        // where the model does.
        (None, Some(their_code)) => their_code == 1009 && !limited && theirs.seen == expected,
    };
    assert!(
        agreed,
        "tungstenite disagrees with the model on {bytes:?}, {reading:?} as {role:?} limited to {limit}:\nmodel {expected:?} {:?} {failure:?}\ntheirs {theirs:?}",
        model.failure
    );
}

/// Compare the decoders on input the fuzzer chose: its first byte chooses the
/// role, the reading, whether the second is the limit, and whether the
/// decoder checks text, keeps what it finds, reads into its input and is
/// given owned chunks, its third how the rest is split into chunks, 255
/// meaning not at all, its bit 0x40 also whether the next chunk is given as
/// soon as something is found, and its fourth when mixed reading reads
/// pieces.
pub(crate) fn fuzz(input: &[u8]) {
    let [choice, limit, seed, pattern, bytes @ ..] = input else {
        return;
    };
    let role = if choice & 1 == 0 {
        Role::Server
    } else {
        Role::Client
    };
    let reading = match (choice >> 1) & 3 {
        0 => Reading::Events,
        1 => Reading::Messages,
        2 => Reading::Mixed(*pattern),
        _ => Reading::Batches,
    };
    let uses = Use {
        validate: choice & 0x20 == 0,
        take: choice & 0x40 != 0,
        read: choice & 0x80 != 0,
        owned: choice & 0x08 != 0,
        early: seed & 0x40 != 0,
        session: seed & 0x20 != 0,
    };
    let limit = if choice & 0x10 != 0 {
        usize::from(*limit)
    } else {
        DEFAULT_MESSAGE_SIZE_LIMIT
    };
    let mut chunks = Vec::new();
    if *seed == 255 {
        chunks.push(bytes);
    } else {
        let (mut rest, mut state) = (bytes, u32::from(*seed) | 1);
        while !rest.is_empty() {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            let size = (state >> 16) as usize % (usize::from(*seed) * 16 + 2);
            let (chunk, after) = rest.split_at(size.min(rest.len()));
            chunks.push(chunk);
            rest = after;
        }
    }
    compare(bytes, &chunks, role, reading, limit, uses);
}

// Poll a read of `body` into `decoder` once, waiting, and leak it, as
// `mem::forget` leaves it, neither completed nor dropped. Its memory is freed
// without dropping it, so that the fuzzer's memory does not grow with each
// input; the read's loan stays with the decoder, which drops it at the next
// read.
#[allow(unsafe_code)]
fn leak(decoder: &mut Decoder, body: &mut Fed) {
    use std::{alloc::Layout, mem::ManuallyDrop, pin::Pin};
    let never = Cancellation::never();
    let mut read = ManuallyDrop::new(Box::pin(session::read(decoder, body, &never)));
    let waker = std::task::Waker::noop();
    let poll = read
        .as_mut()
        .poll(&mut std::task::Context::from_waker(waker));
    assert!(poll.is_pending());
    let layout = Layout::for_value(&**read);
    // SAFETY: the box is never used again; its contents are not dropped, as
    // a leak leaves them.
    let memory = Box::into_raw(unsafe { Pin::into_inner_unchecked(ManuallyDrop::take(&mut read)) })
        .cast::<u8>();
    // SAFETY: allocated by the box with this layout, and not freed since.
    unsafe { std::alloc::dealloc(memory, layout) };
}

// What a hostile run saw: the code it failed with, if it did, and the text
// messages it decoded with checking in effect.
#[derive(Debug, Default)]
pub(crate) struct Hostile {
    pub failed: Option<crate::wire::CloseCode>,
    pub checked: usize,
}

/// Feed a decoder through the session layer from bodies that misbehave as the
/// fuzzer chooses, checking that whatever they do, the decoder fails with a
/// protocol error at most, never panics, and offers only UTF-8 as text. The
/// first byte chooses the role, the reading, whether every message is read
/// at once with `decode_messages`, and whether messages found are kept with
/// `into_owned`, and checked to keep their bytes; then each read is a byte
/// choosing what its body does, a byte giving
/// its length, at most what is left, and that many bytes: it reads or gives
/// them, and then changes a byte of the buffer it is handed, consumes some of
/// it, clears it or swaps its storage for other bytes, or waits, and is
/// leaked, never returning the storage it was lent.
pub(crate) fn hostile(input: &[u8]) -> Hostile {
    let mut run = Hostile::default();
    let [choice, rest @ ..] = input else {
        return run;
    };
    let mut rest: &[u8] = rest;
    let role = if choice & 1 == 0 {
        Role::Server
    } else {
        Role::Client
    };
    let mut decoder = Decoder::new(role).with_read_size(64);
    let mut turn = 0u32;
    // Messages kept with `into_owned`, which hold their bytes whatever the
    // bodies do after.
    let mut kept = Kept::default();
    let keeps = choice & 0x80 != 0;
    while let [action, length, after @ ..] = rest {
        let (bytes, after) = after.split_at(usize::from(*length).min(after.len()));
        rest = after;
        let mut body = Fed {
            bytes: bytes.to_vec(),
            gives: action & 0x08 != 0,
            harm: match action & 7 {
                1 => Harm::Change(usize::from(action >> 4)),
                2 => Harm::Advance(usize::from(action >> 4)),
                3 => Harm::Clear,
                4 => Harm::Swap,
                // 5 waits, and 6 and 7 turn checking on and off.
                _ => Harm::None,
            },
            waits: action & 7 == 5,
        };
        // Checking turned on, or off, between reads, whatever was found or
        // is in progress: no text that arrived unchecked is offered checked.
        match action & 7 {
            6 => decoder = decoder.with_text_validation(true),
            7 => decoder = decoder.with_text_validation(false),
            _ => {}
        }
        // A read only adds after the input's data, whatever the body does
        // with its buffer, and a leaked read adds nothing.
        let before = decoder.storage().0.data().to_vec();
        if body.waits {
            leak(&mut decoder, &mut body);
            assert_eq!(decoder.storage().0.data(), before);
        } else {
            session::try_read(&mut decoder, &mut body).expect("read");
            assert!(decoder.storage().0.data().starts_with(&before));
        }
        // Checking starts only once nothing of a message is found or held,
        // so that once it has, before a decode, nothing it offers is text
        // left unchecked.
        let checking = decoder.checks_text_now();
        if choice & 0x40 != 0 {
            // Every whole message at once.
            let result = decoder.decode_messages(|message| {
                assert!(!checking || !matches!(message, Message::UncheckedText(_)));
                if let Message::Text(text) = &message {
                    utf8(text);
                    run.checked += usize::from(checking);
                }
                if keeps {
                    let payload = payload_of(&message);
                    kept.keep(message, payload);
                }
                ControlFlow::<()>::Continue(())
            });
            if let Err(error) = result {
                run.failed = Some(error.code());
                return run;
            }
            kept.check();
            continue;
        }
        loop {
            let by_event = choice.rotate_right(turn) & 2 != 0;
            turn += 1;
            let checking = decoder.checks_text_now();
            let found = if by_event {
                decoder.decode_event()
            } else {
                decoder.decode_message()
            };
            match found {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    run.failed = Some(error.code());
                    return run;
                }
            }
            if let Some(Event::Data(data)) = decoder.event() {
                assert!(!checking || !matches!(data.payload, Payload::UncheckedText(_)));
                if let Payload::Text(text) = data.payload {
                    utf8(text);
                }
            }
            if let Some(message) = decoder.message() {
                assert!(!checking || !matches!(message, Message::UncheckedText(_)));
                if let Message::Text(text) = &message {
                    utf8(text);
                    run.checked += usize::from(checking);
                }
                if keeps {
                    let payload = payload_of(&message);
                    kept.keep(message, payload);
                }
            }
        }
        kept.check();
    }
    run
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
        agree_by(role, bytes, limit, SPLITS, 1);
    }

    // As `agree`, splitting at every `splits`th byte, and reading `chunk`
    // bytes at a time.
    fn agree_by(role: Role, bytes: &[u8], limit: usize, splits: usize, chunk: usize) {
        for reading in [
            Reading::Events,
            Reading::Messages,
            Reading::Mixed(0b0101_0101),
            Reading::Mixed(0b0011_1001),
            Reading::Batches,
        ] {
            for uses in [
                Use::PLAIN,
                Use {
                    validate: false,
                    take: true,
                    read: true,
                    owned: false,
                    early: true,
                    session: false,
                },
                Use {
                    validate: true,
                    take: true,
                    read: false,
                    owned: true,
                    early: false,
                    session: false,
                },
                Use {
                    validate: true,
                    take: false,
                    read: false,
                    owned: true,
                    early: true,
                    session: false,
                },
                Use {
                    validate: true,
                    take: true,
                    read: false,
                    owned: false,
                    early: true,
                    session: true,
                },
            ] {
                compare(bytes, &[bytes], role, reading, limit, uses);
                for split in (0..=bytes.len()).step_by(splits) {
                    let (head, tail) = bytes.split_at(split);
                    compare(bytes, &[head, tail], role, reading, limit, uses);
                }
                let chunks: Vec<&[u8]> = bytes.chunks(chunk).collect();
                compare(bytes, &chunks, role, reading, limit, uses);
            }
        }
    }

    fn stream(role: Role, frames: &[(u8, &[u8])]) -> Vec<u8> {
        frames
            .iter()
            .flat_map(|(first, payload)| frame(role, *first, payload))
            .collect()
    }

    const LIMIT: usize = DEFAULT_MESSAGE_SIZE_LIMIT;

    // Every split, or, under Miri, a sample of them.
    #[cfg(not(miri))]
    const SPLITS: usize = 1;
    #[cfg(miri)]
    const SPLITS: usize = 7;
    // For messages large enough to be shared, a sample of splits, and
    // reads of a byte, or, under Miri, of more.
    #[cfg(not(miri))]
    const LARGE_SPLITS: usize = 37;
    #[cfg(miri)]
    const LARGE_SPLITS: usize = 1999;
    #[cfg(not(miri))]
    const LARGE_CHUNK: usize = 1;
    #[cfg(miri)]
    const LARGE_CHUNK: usize = 97;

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
                    (0x88, b"\x03\xf2gateway"),
                    (0x81, b"after"),
                ],
            );
            agree(role, &bytes, LIMIT);
        }
        // A close of 1002 with tungstenite's own reason, and none at all.
        let role = Role::Client;
        agree(
            role,
            &stream(role, &[(0x88, b"\x03\xeaProtocol violation")]),
            LIMIT,
        );
        agree(role, &stream(role, &[(0x88, b"")]), LIMIT);
    }

    #[test]
    fn a_large_message_assembled_at_the_front_is_kept_and_sent() {
        // In fragments with nothing before them, so that kept, its payload is
        // shared without a header before it, and sent with its header and
        // first bytes kept apart; then again after a message, which leaves
        // room for the header before it.
        let payload: Vec<u8> = (0..2048).map(|index| (index % 251) as u8).collect();
        let pieces: Vec<&[u8]> = payload.chunks(512).collect();
        let fragments = [
            (0x02, pieces[0]),
            (0x00, pieces[1]),
            (0x00, pieces[2]),
            (0x80, pieces[3]),
        ];
        let after = [&[(0x81u8, &b"first"[..])][..], &fragments].concat();
        for frames in [&fragments[..], &after] {
            let bytes = stream(Role::Client, frames);
            // Kept after `decode_message` and inside `decode_messages`'
            // closure, read as one chunk and split.
            for choice in [0x43u8, 0x47, 0x4b, 0x4f] {
                for seed in [255u8, 7] {
                    let mut input = vec![choice, 0, seed, 0];
                    input.extend(&bytes);
                    fuzz(&input);
                }
            }
        }
    }

    #[test]
    fn the_decoders_agree_on_large_messages_and_share_them() {
        // The oracle reaches every way of sharing a kept message: without the
        // header before it, as a message assembled at the input's front is,
        // and short enough to be copied when sent; with the header written
        // before it; and sent after a block of the header and first bytes
        // kept apart, which a message of up to 2049 bytes is whole in.
        SHARED.with(|shared| shared.set([0; 4]));
        // Messages large enough to be fenced, and so shared where they
        // arrived when kept: in one frame, and in fragments with a ping
        // between them and a character split between two.
        let text = "€ab".repeat(400);
        let (first, rest) = text.as_bytes().split_at(1001);
        let binary: Vec<u8> = (0..3000).map(|index| (index % 251) as u8).collect();
        for role in [Role::Server, Role::Client] {
            let bytes = stream(
                role,
                &[
                    (0x82, &binary),
                    (0x01, first),
                    (0x89, b"between"),
                    (0x80, rest),
                    (0x81, b"after"),
                    (0x02, &binary[..700]),
                    (0x80, &binary[700..]),
                ],
            );
            agree_by(role, &bytes, LIMIT, LARGE_SPLITS, LARGE_CHUNK);
            // Assembled at the input's front: 800 bytes, and 1500.
            for length in [800, 1500] {
                let bytes = stream(
                    role,
                    &[
                        (0x02, &binary[..300]),
                        (0x89, b""),
                        (0x80, &binary[300..length]),
                    ],
                );
                agree_by(role, &bytes, LIMIT, LARGE_SPLITS, LARGE_CHUNK);
            }
        }
        a_large_message_assembled_at_the_front_is_kept_and_sent();
        let counts = SHARED.with(|shared| shared.get());
        assert!(
            counts[0] > 0 && counts[1] > 0 && counts[2] > 0,
            "{counts:?}"
        );
        assert_eq!(counts[3], 0);
    }

    #[test]
    fn hostile_seeds_turn_checking_on_and_share_large_messages() {
        // The hostile target's seeds that turn checking on during a message
        // and keep messages large enough to be shared, as the fuzzer starts:
        // what arrived unchecked stays so, what follows is checked, failing
        // on text that is not UTF-8, and large messages kept are shared with
        // the header before them, or after the block kept apart.
        use crate::wire::CloseCode;
        let seeds: [(&[u8], Option<CloseCode>, bool, usize); 5] = [
            (
                include_bytes!("../fuzz/seeds/hostile/checking-turned-on-during-a-message"),
                Some(CloseCode::INVALID_DATA),
                false,
                4,
            ),
            (
                include_bytes!("../fuzz/seeds/hostile/checking-turned-on-after-batches"),
                Some(CloseCode::INVALID_DATA),
                false,
                4,
            ),
            (
                include_bytes!("../fuzz/seeds/hostile/large-kept-checking-turned-on"),
                None,
                true,
                1,
            ),
            (
                include_bytes!("../fuzz/seeds/hostile/large-kept"),
                None,
                true,
                1,
            ),
            (
                include_bytes!("../fuzz/seeds/hostile/large-kept-at-the-front"),
                None,
                false,
                2,
            ),
        ];
        for (seed, failed, checked, shared) in seeds {
            SHARED.with(|counts| counts.set([0; 4]));
            let run = hostile(seed);
            let counts = SHARED.with(|counts| counts.get());
            assert_eq!(run.failed, failed, "{run:?}");
            assert_eq!(run.checked > 0, checked, "{run:?}");
            if shared < 4 {
                assert!(counts[shared] > 0, "{counts:?}");
            }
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
            &[(0x89, &[0; 126])],
            &[(0x80, b"continuation alone")],
            &[(0x01, b"a"), (0x82, b"b")],
            &[(0x88, b"\x03")],
            &[(0x88, b"\x03\xe8\xff")],
            &[(0x88, b"\x03\xed")],
            &[(0x88, b"\x03\xf6")],
            &[(0x88, b"\x0b\xb8app")],
            // A bad code and a reason that is not text.
            &[(0x88, b"\x00\x00\x8a")],
            // The first code after the allowed ones.
            &[(0x88, b"\x03\xf7")],
            // A fragment ending in the start of a surrogate, which no
            // continuation makes text, before a ping.
            &[(0x01, b"\xed\xa0"), (0x89, b"")],
        ] {
            agree(role, &stream(role, frames), LIMIT);
        }
        // A masked frame to a client, and an unmasked one to a server.
        agree(Role::Client, &frame(Role::Server, 0x81, b"masked"), LIMIT);
        agree(Role::Server, &frame(Role::Client, 0x81, b"plain"), LIMIT);
        // A length with its top bit set, and text no continuation can mend in
        // a frame that has not all arrived.
        agree(role, &[0x82, 127, 0x80, 0, 0, 0, 0, 0, 0, 1], LIMIT);
        agree(role, &[0x81, 10, b'a', 0xff], LIMIT);
    }

    #[test]
    fn the_decoders_agree_on_unfinished_input() {
        let role = Role::Client;
        // A header that ends within its length, and a ping that ends early.
        agree(role, &[0x82, 126, 0], LIMIT);
        agree(role, &[0x89, 5, 1, 2], LIMIT);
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
        // A frame announcing more than tungstenite allows, read as pieces too.
        let mut huge = stream(role, &[(0x89, b"before")]);
        huge.extend([0x82, 127, 0, 0, 0x7f, 0xff, 0, 0, 0, 0, 1, 2]);
        agree(role, &huge, LIMIT);
    }

    #[test]
    fn hostile_bodies_change_no_text() {
        // A text message in fragments, characters split between them and
        // between reads, pings between them, then a binary and a text
        // message, as a server sends them.
        let text = "héllo wörld, ünïcödé ✓ and ascii".as_bytes();
        let mut wire = Vec::new();
        let pieces: Vec<&[u8]> = text.chunks(5).collect();
        for (index, piece) in pieces.iter().enumerate() {
            let opcode = if index == 0 { 0x01 } else { 0x00 };
            let fin = if index + 1 == pieces.len() { 0x80 } else { 0 };
            wire.extend(frame(Role::Client, opcode | fin, piece));
            wire.extend(frame(Role::Client, 0x89, b"!"));
        }
        wire.extend(frame(Role::Client, 0x82, &[7; 200]));
        wire.extend(frame(Role::Client, 0x81, "ünïcödé".as_bytes()));
        for step in [3, 11, 64] {
            let chunks: Vec<&[u8]> = wire.chunks(step).collect();
            for harmed in (0..chunks.len()).step_by(SPLITS) {
                for action in (0u8..48).step_by(SPLITS) {
                    for choice in [0x00, 0x01, 0x03, 0x83, 0x55, 0xc1] {
                        let mut input = vec![choice];
                        for (index, chunk) in chunks.iter().enumerate() {
                            // Every other chunk given; the one harmed as the
                            // action says.
                            let action = if index == harmed {
                                action
                            } else {
                                (index as u8 & 1) << 3
                            };
                            input.extend([action, chunk.len() as u8]);
                            input.extend(*chunk);
                        }
                        hostile(&input);
                    }
                }
            }
        }
        // Input cut short, before a read's length and within its bytes, and
        // a change to an empty buffer.
        hostile(&[]);
        hostile(&[0x01, 0]);
        hostile(&[0x01, 0, 9, 0x81]);
        hostile(&[0x01, 1, 0]);
        // Text in fragments, a read leaked while a fragment is held, then
        // more: found by the fuzzer when its leak skipped handing out the
        // input.
        {
            hostile(&[
                3, 0, 7, 1, 5, 104, 195, 169, 55, 108, 0, 7, 137, 1, 33, 0, 5, 111, 32, 0, 7, 119,
                195, 182, 137, 1, 33, 0, 5, 7, 5, 114, 108, 100, 44, 32, 137, 0, 7, 1, 0, 0, 175,
            ]);
        }
    }

    #[test]
    fn a_hostile_body_that_waits_reads_once_woken() {
        let mut body = Fed {
            bytes: frame(Role::Client, 0x81, b"woken"),
            gives: false,
            harm: Harm::None,
            waits: true,
        };
        let mut decoder = Decoder::new(Role::Client);
        let never = Cancellation::never();
        let waker = std::task::Waker::noop();
        let mut context = std::task::Context::from_waker(waker);
        {
            let mut read = Box::pin(session::read(&mut decoder, &mut body, &never));
            assert!(read.as_mut().poll(&mut context).is_pending());
            assert!(read.as_mut().poll(&mut context).is_ready());
        }
        assert_eq!(
            decoder.next_message(),
            Ok(Some(Message::Text("woken".into())))
        );
        // Read again, without waiting.
        body.bytes = frame(Role::Client, 0x81, b"again");
        {
            let mut read = Box::pin(session::read(&mut decoder, &mut body, &never));
            assert!(read.as_mut().poll(&mut context).is_ready());
        }
        assert_eq!(
            decoder.next_message(),
            Ok(Some(Message::Text("again".into())))
        );
        body.close(None);
    }

    #[test]
    fn fuzz_input_is_split_and_compared() {
        let bytes = stream(Role::Client, &[(0x81, b"hello"), (0x89, b"")]);
        for choice in [0u8, 1, 3, 5, 7, 0x0b, 0x13, 0x21, 0x43, 0x4d, 0x85, 0xf3] {
            for seed in [0u8, 1, 7, 255] {
                fuzz(&[&[choice, 3, seed, 0b1010_0110][..], &bytes].concat());
            }
        }
        fuzz(&[0]);
    }
}
