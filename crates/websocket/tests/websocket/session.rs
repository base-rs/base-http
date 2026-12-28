// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Reading Base HTTP bodies into the decoder: bodies that read into the
//! input's storage, bodies that give their data, reads dropped while they
//! wait, and reads that do not wait.
use super::support::{BINARY, FIN, payload, plain};
use std::{future::Future, io, pin::pin, task::Poll};

use base_http::body::{BufferList, BufferedBody, End, Read, ReadableBody, SharedBuffer};
use base_http_websocket::{
    session,
    wire::{Decoder, Message, Role, apply_mask},
};
use base_scheduler::Cancellation;
use futures_lite::future::{block_on, poll_fn};

// A body reading `bytes` into the buffer's own storage, at most `step` bytes
// a read, as a socket's body does; it waits once before each read when
// `waits`.
struct Stream {
    bytes: Vec<u8>,
    at: usize,
    step: usize,
    waits: bool,
}

impl Stream {
    fn new(bytes: Vec<u8>, step: usize) -> Self {
        Self {
            bytes,
            at: 0,
            step,
            waits: false,
        }
    }

    fn fill(&mut self, buffer: &mut BufferList, limit: usize) -> Read {
        let rest = &self.bytes[self.at..];
        let spare = buffer.spare_up_to(limit.min(self.step).min(rest.len()));
        let n = spare.len();
        spare.copy_from_slice(&rest[..n]);
        buffer.filled(n);
        self.at += n;
        Read {
            size: n,
            end: (self.at == self.bytes.len()).then(End::default),
        }
    }
}

impl ReadableBody for Stream {
    type Error = io::Error;

    fn close(&mut self, _: Option<io::Error>) {}

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        _: &Cancellation,
    ) -> Result<Read, io::Error> {
        if self.waits {
            let mut waited = false;
            poll_fn(|context| {
                if waited {
                    Poll::Ready(())
                } else {
                    waited = true;
                    context.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
        }
        Ok(self.fill(buffer, limit))
    }

    fn try_read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
    ) -> Result<Option<Read>, io::Error> {
        Ok((!self.waits).then(|| self.fill(buffer, limit)))
    }
}

// Read `body` into the decoder until it ends, returning the messages.
fn drain<B: ReadableBody>(decoder: &mut Decoder, body: &mut B) -> Vec<Vec<u8>>
where
    B::Error: std::fmt::Debug,
{
    let never = Cancellation::never();
    let mut messages = Vec::new();
    loop {
        let read = block_on(session::read(decoder, body, &never)).unwrap();
        while let Some(message) = decoder.next_message().unwrap() {
            let Message::Binary(bytes) = message else {
                panic!("{message:?}");
            };
            messages.push(bytes.to_vec());
        }
        if read.end.is_some() {
            return messages;
        }
    }
}

#[test]
fn a_body_reads_into_the_input() {
    let lengths = [0, 5, 125, 70_000, 600_000];
    let wire: Vec<u8> = lengths
        .iter()
        .flat_map(|&length| plain(FIN | BINARY, &payload(length)))
        .collect();
    for step in [7, 4096, usize::MAX] {
        let mut decoder = Decoder::new(Role::Client);
        let messages = drain(&mut decoder, &mut Stream::new(wire.clone(), step));
        let expected: Vec<Vec<u8>> = lengths.iter().map(|&length| payload(length)).collect();
        assert_eq!(messages, expected, "step {step}");
    }
}

#[test]
fn a_large_frame_read_from_a_body_is_borrowed_where_it_arrived() {
    let mut decoder = Decoder::new(Role::Client);
    let mut body = Stream::new(plain(FIN | BINARY, &payload(600_000)), usize::MAX);
    let never = Cancellation::never();
    loop {
        block_on(session::read(&mut decoder, &mut body, &never)).unwrap();
        if decoder.decode_message().unwrap() {
            break;
        }
    }
    // Kept without a copy: the input grew for the frame as it arrived.
    let Some(Message::Binary(bytes)) = decoder.message() else {
        panic!("a message");
    };
    let address = bytes.as_ptr();
    let owned = decoder.message().unwrap().into_owned();
    let kept = owned.payload().unwrap();
    assert_eq!(kept.as_ptr(), address);
    assert_eq!(kept, payload(600_000));
}

#[test]
fn given_data_follows_the_input_in_order() {
    // Part of a frame is in the input when a body gives the rest, in pieces
    // large enough to be given rather than copied.
    let wire: Vec<u8> = [
        plain(FIN | BINARY, &payload(3000)),
        plain(FIN | BINARY, &payload(5000)),
        plain(FIN | BINARY, b"end"),
    ]
    .concat();
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&wire[..100]);
    assert_eq!(decoder.next_message().unwrap(), None);
    let pieces: Vec<SharedBuffer> = wire[100..]
        .chunks(2048)
        .map(|piece| SharedBuffer::from(piece.to_vec()))
        .collect();
    let mut body = BufferedBody::new(pieces);
    let messages = drain(&mut decoder, &mut body);
    assert_eq!(messages, [payload(3000), payload(5000), b"end".to_vec()]);
}

#[test]
fn a_read_dropped_while_it_waits_loses_nothing() {
    let wire: Vec<u8> = [
        plain(FIN | BINARY, &payload(300)),
        plain(FIN | BINARY, b"next"),
    ]
    .concat();
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&wire[..100]);
    assert_eq!(decoder.next_message().unwrap(), None);
    let mut body = Stream::new(wire[100..].to_vec(), usize::MAX);
    body.waits = true;
    let never = Cancellation::never();
    {
        let mut read = pin!(session::read(&mut decoder, &mut body, &never));
        let waker =
            futures_lite::future::block_on(poll_fn(|context| Poll::Ready(context.waker().clone())));
        let mut context = std::task::Context::from_waker(&waker);
        assert!(read.as_mut().poll(&mut context).is_pending());
    }
    // Nothing was read, and the input still holds the frame's start; a body
    // that does not wait has nothing ready for a read that does not wait.
    assert_eq!(session::try_read(&mut decoder, &mut body).unwrap(), None);
    assert_eq!(decoder.next_message().unwrap(), None);
    body.waits = false;
    let messages = drain(&mut decoder, &mut body);
    assert_eq!(messages, [payload(300), b"next".to_vec()]);
}

#[test]
fn a_read_that_does_not_wait_takes_what_is_ready() {
    let wire = plain(FIN | BINARY, b"ready");
    let mut decoder = Decoder::new(Role::Client);
    let mut body = Stream::new(wire.clone(), usize::MAX);
    let read = session::try_read(&mut decoder, &mut body).unwrap().unwrap();
    assert_eq!(read.size, wire.len());
    assert!(read.end.is_some());
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Binary(b"ready".into()))
    );
}

// What a hostile body does to the buffer it is handed, after adding its
// data.
#[derive(Clone, Copy, Debug)]
enum Harm {
    Flip(usize),
    Advance(usize),
    Clear,
    Swap,
}

// A body reading `bytes` in pieces of `step`, harming the buffer after the
// read `at`.
struct Hostile {
    stream: Stream,
    harm: Harm,
    at: usize,
    reads: usize,
}

impl ReadableBody for Hostile {
    type Error = io::Error;

    fn close(&mut self, _: Option<io::Error>) {}

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        _: &Cancellation,
    ) -> Result<Read, io::Error> {
        let read = self.stream.fill(buffer, limit);
        if self.reads == self.at {
            match self.harm {
                Harm::Flip(index) => {
                    let data = buffer.make_contiguous();
                    if !data.is_empty() {
                        let index = index % data.len();
                        data[index] = 0xff;
                    }
                }
                Harm::Advance(n) => buffer.advance(n.min(buffer.len())),
                Harm::Clear => buffer.clear(),
                Harm::Swap => {
                    let mut other = base_http::body::StreamBuffer::from(vec![0xff; 7]);
                    std::mem::swap(buffer.own_mut(), &mut other);
                }
            }
        }
        self.reads += 1;
        Ok(read)
    }
}

// Every text the decoder offers is UTF-8, which a `&str` must be; checked
// explicitly, rather than trusted, since the decoder makes it without a check
// of its own.
fn utf8(text: &str) -> &str {
    assert!(
        std::str::from_utf8(text.as_bytes()).is_ok(),
        "text that is not UTF-8"
    );
    text
}

// A text message in fragments, a character split between them and between
// reads, with pings between, and a binary message.
fn conversation() -> Vec<u8> {
    let text = "héllo wörld, ünïcödé ✓".as_bytes();
    let mut wire = Vec::new();
    for (index, piece) in text.chunks(5).enumerate() {
        let first = index == 0;
        let last = (index + 1) * 5 >= text.len();
        let opcode = if first { 0x01 } else { 0x00 };
        wire.push(opcode | if last { 0x80 } else { 0 });
        wire.push(piece.len() as u8);
        wire.extend(piece);
        if !last {
            wire.extend([0x89, 1, b'!']);
        }
    }
    wire.extend(plain(FIN | BINARY, &payload(300)));
    wire.extend([0x81, 3]);
    wire.extend("end".as_bytes());
    wire
}

// Every read harmed, or, under Miri, a sample of them.
#[cfg(not(miri))]
const SAMPLE: usize = 1;
#[cfg(miri)]
const SAMPLE: usize = 5;

#[test]
fn a_hostile_body_cannot_change_checked_text() {
    let wire = conversation();
    let never = Cancellation::never();
    let harms = [
        Harm::Flip(0),
        Harm::Flip(1),
        Harm::Flip(2),
        Harm::Flip(5),
        Harm::Flip(11),
        Harm::Advance(1),
        Harm::Advance(3),
        Harm::Advance(9),
        Harm::Clear,
        Harm::Swap,
    ];
    for step in [3, 7, 16] {
        for at in (0..wire.len().div_ceil(step)).step_by(SAMPLE) {
            for harm in harms {
                for by_message in [true, false] {
                    let mut decoder = Decoder::new(Role::Client);
                    let mut body = Hostile {
                        stream: Stream::new(wire.clone(), step),
                        harm,
                        at,
                        reads: 0,
                    };
                    'reading: loop {
                        // A read only adds after the input's data, whatever
                        // the body does with its buffer.
                        let before = decoder.input().data().to_vec();
                        let read =
                            block_on(session::read(&mut decoder, &mut body, &never)).unwrap();
                        assert!(decoder.input().data().starts_with(&before));
                        loop {
                            let found = if by_message {
                                decoder.decode_message()
                            } else {
                                decoder.decode_event()
                            };
                            match found {
                                Ok(true) => {}
                                Ok(false) => break,
                                // A protocol error, at most.
                                Err(_) => break 'reading,
                            }
                            if let Some(Message::Text(text)) = decoder.message() {
                                utf8(&text);
                            }
                            if let Some(base_http_websocket::wire::Event::Data(data)) =
                                decoder.event()
                                && let base_http_websocket::wire::Payload::Text(text) = data.payload
                            {
                                utf8(text);
                            }
                        }
                        if read.end.is_some() {
                            break;
                        }
                    }
                }
            }
        }
    }
}

// Poll `read` once, which must wait, then leak it, as `mem::forget` would
// leave it, its memory freed without dropping it, so that nothing reports
// the leak.
fn leak<F: Future>(read: F) {
    use std::{alloc::Layout, pin::Pin};
    let mut read = std::mem::ManuallyDrop::new(Box::pin(read));
    let waker = std::task::Waker::noop();
    assert!(
        read.as_mut()
            .poll(&mut std::task::Context::from_waker(waker))
            .is_pending()
    );
    let layout = Layout::for_value(&**read);
    // SAFETY: the box is never used again; its memory is freed with its own
    // layout, and its contents are not dropped, as a leak leaves them.
    let memory = Box::into_raw(unsafe {
        Pin::into_inner_unchecked(std::mem::ManuallyDrop::take(&mut read))
    })
    .cast::<u8>();
    // SAFETY: allocated by the box with this layout, and not freed since.
    unsafe { std::alloc::dealloc(memory, layout) };
}

#[test]
fn a_leaked_read_commits_nothing() {
    // The first fragment's text is found and checked, a character split
    // after it; a read is leaked while the second fragment arrives.
    let wire = [&[0x01, 3][..], b"ab\xc3", &[0x80, 3], b"\xa9cd"].concat();
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&wire[..7]);
    assert_eq!(
        decoder.next_event().unwrap().map(|event| match event {
            base_http_websocket::wire::Event::Data(data) => data.payload.as_bytes().to_vec(),
            other => panic!("{other:?}"),
        }),
        Some(b"ab".to_vec())
    );
    assert_eq!(decoder.next_event().unwrap(), None);
    let held = decoder.input().data().to_vec();
    let mut body = Stream::new(wire[7..].to_vec(), usize::MAX);
    body.waits = true;
    let never = Cancellation::never();
    leak(session::read(&mut decoder, &mut body, &never));
    // Nothing was committed: the decoder holds what it held, and reads on
    // once the rest arrives otherwise.
    assert_eq!(decoder.input().data(), held);
    assert_eq!(decoder.next_event().unwrap(), None);
    decoder.input().extend(&wire[7..]);
    let Some(base_http_websocket::wire::Event::Data(data)) = decoder.next_event().unwrap() else {
        panic!("a piece");
    };
    assert_eq!(
        data.payload,
        base_http_websocket::wire::Payload::Text("\u{e9}cd")
    );
    assert!(data.message_end);
}

// A body that adds bytes, given or read, and then waits for ever.
struct Stalls {
    gives: bool,
}

impl ReadableBody for Stalls {
    type Error = io::Error;

    fn close(&mut self, _: Option<io::Error>) {}

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, io::Error> {
        if self.gives {
            buffer.give(SharedBuffer::from(vec![0xff; 4096]));
        } else {
            buffer.extend(&[0xff; 16]);
        }
        std::future::pending().await
    }

    fn try_read(&mut self, _: &mut BufferList, _: usize) -> Result<Option<Read>, io::Error> {
        Ok(None)
    }
}

#[test]
fn what_a_leaked_read_added_is_dropped_by_the_next() {
    let never = Cancellation::never();
    for gives in [false, true] {
        let mut decoder = Decoder::new(Role::Client);
        decoder.input().extend(&[0x81, 2, b'h']);
        leak(session::read(&mut decoder, &mut Stalls { gives }, &never));
        assert_eq!(decoder.input().data(), [0x81, 2, b'h']);
        // The next read adds only what it reads.
        let mut body = Stream::new(b"i".to_vec(), usize::MAX);
        session::try_read(&mut decoder, &mut body).unwrap();
        assert_eq!(
            decoder.next_message().unwrap(),
            Some(Message::Text("hi".into()))
        );
        assert_eq!(decoder.next_message().unwrap(), None);
    }
}

#[test]
fn a_giving_body_adds_only_what_each_read_gives() {
    // A frame held in the input while a body gives the rest in pieces: the
    // input is copied once, at the first piece given, and each later piece
    // is added after it, so the input's data stays where it is.
    let wire = plain(FIN | BINARY, &payload(12_000));
    let mut decoder = Decoder::new(Role::Client).with_read_size(64 * 1024);
    decoder.input().extend(&wire[..100]);
    assert_eq!(decoder.next_message().unwrap(), None);
    let pieces: Vec<SharedBuffer> = wire[100..]
        .chunks(2048)
        .map(|piece| SharedBuffer::from(piece.to_vec()))
        .collect();
    let mut body = BufferedBody::new(pieces);
    let never = Cancellation::never();
    block_on(session::read(&mut decoder, &mut body, &never)).unwrap();
    let address = decoder.input().data().as_ptr();
    loop {
        let read = block_on(session::read(&mut decoder, &mut body, &never)).unwrap();
        if read.end.is_some() {
            break;
        }
        assert_eq!(decoder.input().data().as_ptr(), address);
    }
    let Some(Message::Binary(bytes)) = decoder.next_message().unwrap() else {
        panic!("a message");
    };
    assert_eq!(bytes, payload(12_000));
}

// A body that gives `first`, shared rather than copied, and then reads the
// rest of `stream`.
struct GivesThenReads {
    first: Option<SharedBuffer>,
    stream: Stream,
}

impl ReadableBody for GivesThenReads {
    type Error = io::Error;

    fn close(&mut self, _: Option<io::Error>) {}

    async fn read(
        &mut self,
        buffer: &mut BufferList,
        limit: usize,
        _: &Cancellation,
    ) -> Result<Read, io::Error> {
        Ok(match self.first.take() {
            Some(first) => {
                let size = first.len();
                buffer.give(first);
                Read { size, end: None }
            }
            None => self.stream.fill(buffer, limit),
        })
    }

    fn try_read(&mut self, _: &mut BufferList, _: usize) -> Result<Option<Read>, io::Error> {
        Ok(None)
    }
}

#[test]
fn a_16_kib_message_is_read_once_by_default() {
    // A read into the input's lent room, and one into the body buffer's own
    // storage after a body gave, are each offered room for the frame of a
    // 16 KiB message with its header, so that it takes one read.
    // A server reads a client's frame, whose header is 8 bytes; a client, a
    // server's, of 4.
    let never = Cancellation::never();
    for role in [Role::Server, Role::Client] {
        let frame = binary(role, &payload(16 * 1024));
        let mut decoder = Decoder::new(role);
        let mut body = Stream::new(frame.clone(), usize::MAX);
        let read = block_on(session::read(&mut decoder, &mut body, &never)).unwrap();
        assert_eq!(read.size, frame.len());
        assert_eq!(
            decoder.next_message().unwrap(),
            Some(Message::Binary(payload(16 * 1024)[..].into()))
        );
        let mut decoder = Decoder::new(role);
        let mut body = GivesThenReads {
            first: Some(SharedBuffer::from(binary(role, &payload(2000)))),
            stream: Stream::new(frame.clone(), usize::MAX),
        };
        block_on(session::read(&mut decoder, &mut body, &never)).unwrap();
        assert_eq!(
            decoder.next_message().unwrap(),
            Some(Message::Binary(payload(2000)[..].into()))
        );
        let read = block_on(session::read(&mut decoder, &mut body, &never)).unwrap();
        assert_eq!(read.size, frame.len());
        assert_eq!(
            decoder.next_message().unwrap(),
            Some(Message::Binary(payload(16 * 1024)[..].into()))
        );
    }
}

// A whole binary frame of `payload`, of 126 to 65,535 bytes, as `role`
// receives it: masked from a client, with an 8-byte header, and plain from a
// server, with a 4-byte one.
fn binary(role: Role, payload: &[u8]) -> Vec<u8> {
    if role == Role::Client {
        return plain(FIN | BINARY, payload);
    }
    let length = u16::try_from(payload.len()).unwrap();
    assert!(length >= 126);
    let key = [1, 2, 3, 4];
    let mut frame = vec![FIN | BINARY, 0x80 | 126];
    frame.extend(length.to_be_bytes());
    frame.extend(key);
    let start = frame.len();
    frame.extend(payload);
    apply_mask(&mut frame[start..], key, 0);
    frame
}
