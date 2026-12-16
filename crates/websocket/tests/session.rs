// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Reading Base HTTP bodies into the decoder: bodies that read into the
//! input's storage, bodies that give their data, reads dropped while they
//! wait, and reads that do not wait.
use std::{future::Future, io, pin::pin, task::Poll};

use base_http::body::{BodyBuffer, BufferedBody, End, Read, ReadableBody, SharedBytes};
use base_http_websocket::{
    session,
    wire::{Decoder, Message, Role},
};
use base_scheduler::Cancellation;
use futures_lite::future::{block_on, poll_fn};

// A server's frame of `payload`, unmasked, as a client receives it.
fn frame(payload: &[u8]) -> Vec<u8> {
    let mut bytes = vec![0x82];
    match payload.len() {
        length @ 0..=125 => bytes.push(length as u8),
        length @ 126..=65_535 => {
            bytes.push(126);
            bytes.extend((length as u16).to_be_bytes());
        }
        length => {
            bytes.push(127);
            bytes.extend((length as u64).to_be_bytes());
        }
    }
    bytes.extend(payload);
    bytes
}

fn payload(length: usize) -> Vec<u8> {
    (0..length).map(|i| (i % 251) as u8).collect()
}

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

    fn fill(&mut self, buffer: &mut BodyBuffer, limit: usize) -> Read {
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
        buffer: &mut BodyBuffer,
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
        buffer: &mut BodyBuffer,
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
        .flat_map(|&length| frame(&payload(length)))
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
    let mut body = Stream::new(frame(&payload(600_000)), usize::MAX);
    let never = Cancellation::never();
    loop {
        block_on(session::read(&mut decoder, &mut body, &never)).unwrap();
        if decoder.decode_message().unwrap() {
            break;
        }
    }
    // Taken without a copy: the input grew for the frame as it arrived.
    let Some(Message::Binary(bytes)) = decoder.message() else {
        panic!("a message");
    };
    let address = bytes.as_ptr();
    let kept = decoder.take_payload().unwrap();
    assert_eq!(kept.as_ptr(), address);
    assert_eq!(kept, payload(600_000));
}

#[test]
fn given_data_follows_the_input_in_order() {
    // Part of a frame is in the input when a body gives the rest, in pieces
    // large enough to be given rather than copied.
    let wire: Vec<u8> = [frame(&payload(3000)), frame(&payload(5000)), frame(b"end")].concat();
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&wire[..100]);
    assert_eq!(decoder.next_message().unwrap(), None);
    let pieces: Vec<SharedBytes> = wire[100..]
        .chunks(2048)
        .map(|piece| SharedBytes::from(piece.to_vec()))
        .collect();
    let mut body = BufferedBody::new(pieces);
    let messages = drain(&mut decoder, &mut body);
    assert_eq!(messages, [payload(3000), payload(5000), b"end".to_vec()]);
}

#[test]
fn a_read_dropped_while_it_waits_loses_nothing() {
    let wire: Vec<u8> = [frame(&payload(300)), frame(b"next")].concat();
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
    let wire = frame(b"ready");
    let mut decoder = Decoder::new(Role::Client);
    let mut body = Stream::new(wire.clone(), usize::MAX);
    let read = session::try_read(&mut decoder, &mut body).unwrap().unwrap();
    assert_eq!(read.size, wire.len());
    assert!(read.end.is_some());
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Binary(b"ready"))
    );
}
