// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A prototype of the decoder's input for the fourth step, on base-buffer's
//! `StreamBuffer`: reads fill the buffer's spare room through a closure,
//! frame headers are parsed where they are, payloads are unmasked and their
//! text checked in place as they arrive, room for a frame is reserved in
//! bounded steps, and a whole frame leaves the buffer with `take_front`,
//! shared when large. It frames single frames only, which is all the
//! interface question needs; assembling messages stays the decoder's. It
//! neither checks text across continuation frames nor checks masking against
//! the role, so it matches the decoder in framing and in header errors only.

use super::{
    ProtocolError,
    frame::{Header, TEXT},
    mask::apply_mask,
    utf8,
};
use base_buffer::{SharedBytes, StreamBuffer};

// The most room reserved past the input received, so that a header alone
// commits no more memory than this.
const STEP: usize = 256 * 1024;

// A whole frame, its payload unmasked.
struct Frame {
    fin: bool,
    opcode: u8,
    payload: SharedBytes,
}

struct Input {
    buffer: StreamBuffer,
    // Of the frame at the front: how much of its payload is unmasked, and how
    // much of that is checked as text, ending on a character boundary.
    unmasked: usize,
    checked: usize,
}

impl Input {
    fn new(read_size: usize) -> Self {
        Self {
            buffer: StreamBuffer::with_read_size(read_size),
            unmasked: 0,
            checked: 0,
        }
    }

    // The bytes the frame at the front still needs, when its header is
    // whole.
    fn wanted(&self) -> usize {
        match Header::parse(self.buffer.data()) {
            Ok(Some((header, size))) => {
                let total =
                    size.saturating_add(usize::try_from(header.length).unwrap_or(usize::MAX));
                total.saturating_sub(self.buffer.len())
            }
            _ => 0,
        }
    }

    // Reserve room for the rest of the frame at the front, at most a step,
    // so that it arrives contiguous after its header without committing
    // memory for a length only announced.
    fn reserve(&mut self) {
        let wanted = self.wanted();
        self.buffer.reserve(wanted.min(STEP));
    }

    // Read once from a source that does not wait.
    fn read_with(&mut self, read: impl FnOnce(&mut [u8]) -> usize) -> usize {
        self.reserve();
        self.buffer
            .try_read_from(usize::MAX, |spare| Ok::<_, ()>(read(spare)))
            .unwrap()
    }

    // Read once from a source that may wait, as a session reads its input.
    async fn read_from(&mut self, source: &mut Source) -> usize {
        self.reserve();
        self.buffer
            .read_from(usize::MAX, async |spare| {
                Ok::<_, ()>(source.read(spare).await)
            })
            .await
            .unwrap()
    }

    // The frame at the front once it is whole. Payload that has arrived is
    // unmasked in place and, for text, checked as it arrives, so invalid text
    // fails before the frame is whole.
    fn next(&mut self) -> Result<Option<Frame>, ProtocolError> {
        let Some((header, size)) = Header::parse(self.buffer.data())? else {
            return Ok(None);
        };
        let length = usize::try_from(header.length).expect("a frame length fits in memory");
        let available = (self.buffer.len() - size).min(length);
        if self.unmasked < available {
            let payload = &mut self.buffer.data_mut()[size..size + available];
            if let Some(key) = header.mask {
                apply_mask(&mut payload[self.unmasked..], key, self.unmasked);
            }
            self.unmasked = available;
            if header.opcode == TEXT {
                let Some((text, _)) = utf8::split(&payload[self.checked..]) else {
                    return Err(ProtocolError::invalid_text());
                };
                self.checked += text.len();
            }
        }
        if available < length {
            return Ok(None);
        }
        if header.opcode == TEXT && header.fin && self.checked != length {
            return Err(ProtocolError::invalid_text());
        }
        let mut payload = self.buffer.take_front(size + length);
        payload.advance(size);
        self.unmasked = 0;
        self.checked = 0;
        Ok(Some(Frame {
            fin: header.fin,
            opcode: header.opcode,
            payload,
        }))
    }
}

// A source handing out `bytes` at most `step` at a time, waiting once before
// each read.
struct Source {
    bytes: Vec<u8>,
    at: usize,
    step: usize,
}

impl Source {
    async fn read(&mut self, spare: &mut [u8]) -> usize {
        futures_lite::future::yield_now().await;
        let n = spare.len().min(self.step).min(self.bytes.len() - self.at);
        spare[..n].copy_from_slice(&self.bytes[self.at..self.at + n]);
        self.at += n;
        n
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{Encoder, MessageKind, Role};

    // A client's frame: its header, then its payload masked with `key`.
    fn frame(kind: MessageKind, payload: &[u8], key: [u8; 4]) -> Vec<u8> {
        let mut encoder = Encoder::new(Role::Client);
        let header = encoder.data(kind, true, payload.len(), Some(key));
        let mut bytes = header.as_ref().to_vec();
        let mut masked = payload.to_vec();
        apply_mask(&mut masked, key, 0);
        bytes.extend(masked);
        bytes
    }

    fn payload(length: usize) -> Vec<u8> {
        (0..length).map(|i| (i % 251) as u8).collect()
    }

    #[test]
    fn frames_of_every_size_arrive_whole_however_they_are_read() {
        let lengths = [0, 1, 125, 126, 65_535, 65_536, 1 << 20];
        let mut wire = Vec::new();
        for (index, &length) in lengths.iter().enumerate() {
            wire.extend(frame(
                MessageKind::Binary,
                &payload(length),
                [index as u8, 2, 3, 4],
            ));
        }
        for step in [1, 7, 4096, usize::MAX] {
            let mut input = Input::new(16 * 1024);
            let mut at = 0;
            let mut frames = Vec::new();
            while frames.len() < lengths.len() {
                if let Some(frame) = input.next().unwrap() {
                    frames.push(frame);
                    continue;
                }
                at += input.read_with(|spare| {
                    let n = spare.len().min(step).min(wire.len() - at);
                    spare[..n].copy_from_slice(&wire[at..at + n]);
                    n
                });
            }
            for (frame, &length) in frames.iter().zip(&lengths) {
                assert!(frame.fin && frame.opcode == 2);
                assert_eq!(frame.payload, payload(length), "step {step}");
            }
        }
    }

    #[test]
    fn a_large_frame_is_kept_without_a_copy() {
        let length = 1 << 20;
        let wire = frame(MessageKind::Binary, &payload(length), [9, 8, 7, 6]);
        let mut input = Input::new(16 * 1024);
        let mut at = 0;
        let frame = loop {
            at += input.read_with(|spare| {
                let n = spare.len().min(wire.len() - at);
                spare[..n].copy_from_slice(&wire[at..at + n]);
                n
            });
            // The payload is unmasked where it arrived as it arrives, and
            // keeping the whole frame shares it.
            let start = input.buffer.data().as_ptr();
            if let Some(frame) = input.next().unwrap() {
                assert_eq!(
                    frame.payload.as_ptr(),
                    start.wrapping_add(wire.len() - length)
                );
                break frame;
            }
        };
        assert_eq!(at, wire.len());
        assert_eq!(frame.payload, payload(length));
        // Reserving in steps commits storage in proportion to the frame, and
        // clearing the buffer gives it back, however long base-buffer keeps
        // it once emptied.
        assert!(input.buffer.capacity() <= 2 * wire.len());
        input.buffer.clear();
        assert!(input.buffer.capacity() <= 16 * 1024);
    }

    #[test]
    fn a_header_alone_commits_at_most_a_step() {
        let mut encoder = Encoder::new(Role::Client);
        let header = encoder.data(MessageKind::Binary, true, 1 << 40, Some([1, 2, 3, 4]));
        let mut input = Input::new(16 * 1024);
        input.read_with(|spare| {
            spare[..header.as_ref().len()].copy_from_slice(header.as_ref());
            header.as_ref().len()
        });
        assert!(input.next().unwrap().is_none());
        input.read_with(|spare| {
            spare[..1].fill(0);
            1
        });
        assert!(input.buffer.capacity() <= 2 * STEP);
    }

    #[test]
    fn invalid_text_fails_before_its_frame_is_whole() {
        let mut text = "valid ".repeat(1000).into_bytes();
        text.extend(b"\xff");
        text.extend(vec![b'a'; 100_000]);
        let wire = frame(MessageKind::Text, &text, [1, 2, 3, 4]);
        let mut input = Input::new(16 * 1024);
        let mut at = 0;
        let error = loop {
            match input.next() {
                Err(error) => break error,
                Ok(frame) => assert!(frame.is_none(), "invalid text accepted"),
            }
            at += input.read_with(|spare| {
                let n = spare.len().min(8192).min(wire.len() - at);
                spare[..n].copy_from_slice(&wire[at..at + n]);
                n
            });
        };
        assert_eq!(error, ProtocolError::invalid_text());
        assert!(
            at < wire.len() / 2,
            "failed after {at} of {} bytes",
            wire.len()
        );
        // Text split within a character across reads is valid once whole.
        let text = "é".repeat(5000);
        let wire = frame(MessageKind::Text, text.as_bytes(), [5, 6, 7, 8]);
        let mut input = Input::new(16 * 1024);
        let mut at = 0;
        let frame = loop {
            if let Some(frame) = input.next().unwrap() {
                break frame;
            }
            at += input.read_with(|spare| {
                let n = spare.len().min(3).min(wire.len() - at);
                spare[..n].copy_from_slice(&wire[at..at + n]);
                n
            });
        };
        assert_eq!(frame.payload, text.as_bytes());
    }

    #[test]
    fn a_session_reads_through_an_async_closure() {
        let wire = frame(MessageKind::Binary, &payload(100_000), [4, 3, 2, 1]);
        let mut source = Source {
            bytes: wire,
            at: 0,
            step: 10_000,
        };
        let mut input = Input::new(16 * 1024);
        let frame = futures_lite::future::block_on(async {
            loop {
                if let Some(frame) = input.next().unwrap() {
                    break frame;
                }
                assert_ne!(input.read_from(&mut source).await, 0);
            }
        });
        assert_eq!(frame.payload, payload(100_000));
    }

    // Read all of `wire` into a new input, then take what it frames next.
    fn whole(wire: &[u8]) -> Result<Option<Frame>, ProtocolError> {
        let mut input = Input::new(16 * 1024);
        input.read_with(|spare| {
            spare[..wire.len()].copy_from_slice(wire);
            wire.len()
        });
        input.next()
    }

    #[test]
    // Framing and header errors only: text across frames and masking against
    // the role are not checked here.
    fn unmasked_frames_and_header_errors_are_framed_as_the_decoder_does() {
        // A server's frame is not masked.
        let mut encoder = Encoder::new(Role::Server);
        let header = encoder.data(MessageKind::Binary, true, 3, None);
        let mut wire = header.as_ref().to_vec();
        wire.extend(b"abc");
        assert_eq!(whole(&wire).unwrap().unwrap().payload, b"abc");
        // A length with its most significant bit set fails at the header.
        let mut wire = vec![0x82, 127];
        wire.extend(u64::MAX.to_be_bytes());
        assert!(whole(&wire).is_err());
        // Text that ends within a character fails once its frame is whole.
        let wire = frame(
            MessageKind::Text,
            "aé".as_bytes()[..2].as_ref(),
            [1, 1, 1, 1],
        );
        assert_eq!(whole(&wire).err(), Some(ProtocolError::invalid_text()));
    }
}
