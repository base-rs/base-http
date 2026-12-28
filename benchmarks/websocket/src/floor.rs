// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The floor: the least work a server reading the session benchmark's input
//! can do, over a plain buffer, a pointer and a length, with no buffer
//! abstraction, reference counts or bookkeeping beyond what correctness
//! needs. It reads the input as the session does, at most 256 KiB a read and
//! 16 KiB and 16 bytes unless a frame in progress needs more, into one
//! reusable vector it compacts as it goes; parses and checks each frame
//! header as RFC 6455 requires of a server; unmasks each payload in place
//! once its frame is whole, checking text as UTF-8 in the same pass for
//! ASCII, as the decoder does, and with `str::from_utf8` otherwise; borrows a
//! message in one frame where it is, and assembles a fragmented one into one
//! reusable vector, checking it once whole. A message kept is copied into a
//! `Box<[u8]>` of its own, the cheapest owned copy, one allocation of exactly
//! its length, and the last four kept are held, as the session holds them.

use std::hint::black_box;

// The most a read returns, as the session's transport, unless limited.
const STEP: usize = 256 * 1024;
// The room a read is offered unless a frame needs more: the session's,
// 16 KiB and 16 bytes, room for a frame header's largest size.
const READ_SIZE: usize = 16 * 1024 + 16;
// Text frames unmasked in two passes after one found not to be ASCII, as the
// decoder does.
const PLAIN_RUN: u8 = 64;
const KEPT_AT_ONCE: usize = 4;

pub struct Floor {
    limit: usize,
    read_limit: usize,
    validate: bool,
    // The input read so far: `start..end` unread.
    buffer: Vec<u8>,
    start: usize,
    // A fragmented message's payload, its kind, and whether it is all ASCII.
    assembly: Vec<u8>,
    text: Option<bool>,
    ascii: bool,
    plain: u8,
    kept: Vec<Box<[u8]>>,
    next: usize,
}

/// Why the input is not a valid conversation, as the decoder would fail it.
#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    Protocol,
    InvalidText,
    TooBig,
}

impl Floor {
    pub fn new(limit: usize, validate: bool) -> Self {
        Self {
            limit,
            read_limit: STEP,
            validate,
            buffer: Vec::new(),
            start: 0,
            assembly: Vec::new(),
            text: None,
            ascii: true,
            plain: 0,
            kept: Vec::new(),
            next: 0,
        }
    }

    /// Read at most `read_limit` bytes a read, as the session's transport.
    pub fn with_read_limit(mut self, read_limit: usize) -> Self {
        self.read_limit = read_limit;
        self
    }

    /// Read `input` to its end, returning the data messages and their bytes,
    /// each kept beyond the next read when `keep`; `observe` sees each.
    pub fn drain(
        &mut self,
        input: &[u8],
        keep: bool,
        mut observe: impl FnMut(&[u8]),
    ) -> Result<(u64, u64), Failure> {
        self.buffer.clear();
        self.start = 0;
        let (mut messages, mut bytes) = (0u64, 0u64);
        let mut at = 0;
        let mut want = READ_SIZE;
        loop {
            // One read, of the room wanted, into the room after the data.
            let n = want.min(self.read_limit).min(input.len() - at);
            if n == 0 {
                return if self.start == self.buffer.len() {
                    Ok((messages, bytes))
                } else {
                    Err(Failure::Protocol)
                };
            }
            if self.buffer.capacity() - self.buffer.len() < n {
                self.buffer.drain(..self.start);
                self.start = 0;
                self.buffer.reserve(n);
            }
            self.buffer.extend_from_slice(&input[at..at + n]);
            at += n;
            // Every whole frame read.
            want = loop {
                match self.frame(keep, &mut observe)? {
                    Step::Message(length) => {
                        messages += 1;
                        bytes += length as u64;
                    }
                    Step::More => {}
                    Step::Read(needed) => break needed.max(READ_SIZE),
                }
            };
        }
    }

    // Decode the next frame, if whole.
    #[inline]
    fn frame(&mut self, keep: bool, observe: &mut impl FnMut(&[u8])) -> Result<Step, Failure> {
        let data = &mut self.buffer[self.start..];
        if data.len() < 2 {
            return Ok(Step::Read(2 - data.len()));
        }
        let (first, second) = (data[0], data[1]);
        let fin = first & 0x80 != 0;
        let opcode = first & 0x0f;
        if first & 0x70 != 0 || second & 0x80 == 0 {
            // Reserved bits, or a client's frame unmasked.
            return Err(Failure::Protocol);
        }
        let (length, size) = match second & 0x7f {
            126 if data.len() >= 4 => (u16::from_be_bytes([data[2], data[3]]) as u64, 4),
            127 if data.len() >= 10 => {
                let length = u64::from_be_bytes(data[2..10].try_into().unwrap());
                if length >> 63 != 0 {
                    return Err(Failure::Protocol);
                }
                (length, 10)
            }
            126 | 127 => return Ok(Step::Read(10 - data.len())),
            length => (length as u64, 2),
        };
        let header = size + 4;
        match opcode {
            0 if self.text.is_none() => return Err(Failure::Protocol),
            1 | 2 if self.text.is_some() => return Err(Failure::Protocol),
            0..=2 => {}
            8..=10 if !fin || length > 125 => return Err(Failure::Protocol),
            8..=10 => {}
            _ => return Err(Failure::Protocol),
        }
        if opcode < 8 && self.assembly.len() as u64 + length > self.limit as u64 {
            return Err(Failure::TooBig);
        }
        let total = header as u64 + length;
        if (data.len() as u64) < total {
            return Ok(Step::Read((total - data.len() as u64) as usize));
        }
        let length = length as usize;
        let key: [u8; 4] = data[size..header].try_into().unwrap();
        self.start += header + length;
        let payload = &mut data[header..header + length];
        if opcode >= 8 {
            // Control frames: unmasked; the benchmark sends none.
            apply_mask(payload, key);
            return Ok(Step::More);
        }
        let text = match opcode {
            1 => true,
            2 => false,
            _ => self.text.expect("a message in progress"),
        };
        let checking = text && self.validate;
        let fuse = checking && self.plain == 0;
        let ascii = if fuse {
            unmask_ascii(payload, key)
        } else {
            apply_mask(payload, key);
            false
        };
        if checking {
            self.plain = match (fuse, ascii) {
                (true, true) => 0,
                (true, false) => PLAIN_RUN,
                (false, _) => self.plain - 1,
            };
        }
        if fin && self.text.is_none() {
            // A message in one frame, where it is.
            if checking && !ascii && std::str::from_utf8(payload).is_err() {
                return Err(Failure::InvalidText);
            }
            deliver(payload, keep, &mut self.kept, &mut self.next, observe);
            return Ok(Step::Message(length));
        }
        // A fragment, assembled.
        if self.text.is_none() {
            self.text = Some(text);
            self.ascii = true;
        }
        self.ascii &= ascii;
        self.assembly.extend_from_slice(payload);
        if !fin {
            return Ok(Step::More);
        }
        self.text = None;
        if checking && !self.ascii && std::str::from_utf8(&self.assembly).is_err() {
            return Err(Failure::InvalidText);
        }
        let length = self.assembly.len();
        deliver(
            &self.assembly,
            keep,
            &mut self.kept,
            &mut self.next,
            observe,
        );
        self.assembly.clear();
        Ok(Step::Message(length))
    }
}

enum Step {
    Message(usize),
    More,
    Read(usize),
}

// Hand a message to the application: read where it is, or kept, copied into
// a box of its own, replacing the oldest of the last four kept.
#[inline]
fn deliver(
    payload: &[u8],
    keep: bool,
    kept: &mut Vec<Box<[u8]>>,
    next: &mut usize,
    observe: &mut impl FnMut(&[u8]),
) {
    observe(payload);
    if keep {
        let owned: Box<[u8]> = payload.into();
        if kept.len() < KEPT_AT_ONCE {
            kept.push(owned);
        } else {
            kept[*next] = owned;
        }
        *next = (*next + 1) % KEPT_AT_ONCE;
    } else {
        black_box(payload.len());
    }
}

// Unmask in 32-byte blocks, then words, then bytes, as the decoder does.
#[inline]
fn apply_mask(data: &mut [u8], key: [u8; 4]) {
    let mut block = [0; 32];
    for (index, byte) in block.iter_mut().enumerate() {
        *byte = key[index % 4];
    }
    let (blocks, rest) = data.as_chunks_mut::<32>();
    for bytes in blocks {
        for (byte, key) in bytes.iter_mut().zip(block) {
            *byte ^= key;
        }
    }
    let word = u32::from_ne_bytes(key);
    let (words, rest) = rest.as_chunks_mut::<4>();
    for bytes in words {
        *bytes = (u32::from_ne_bytes(*bytes) ^ word).to_ne_bytes();
    }
    for (byte, key) in rest.iter_mut().zip(key) {
        *byte ^= key;
    }
}

// Unmask, returning whether the result is all ASCII, in one pass.
#[inline]
fn unmask_ascii(data: &mut [u8], key: [u8; 4]) -> bool {
    let mut block = [0; 32];
    for (index, byte) in block.iter_mut().enumerate() {
        *byte = key[index % 4];
    }
    let mut seen = [0u8; 32];
    let (blocks, rest) = data.as_chunks_mut::<32>();
    for bytes in blocks {
        for ((byte, key), seen) in bytes.iter_mut().zip(block).zip(seen.iter_mut()) {
            *byte ^= key;
            *seen |= *byte;
        }
    }
    let mut any = seen.iter().fold(0, |any, byte| any | byte);
    let word = u32::from_ne_bytes(key);
    let (words, rest) = rest.as_chunks_mut::<4>();
    for bytes in words {
        let unmasked = u32::from_ne_bytes(*bytes) ^ word;
        *bytes = unmasked.to_ne_bytes();
        any |= unmasked
            .to_ne_bytes()
            .iter()
            .fold(0, |any, byte| any | byte);
    }
    for (byte, key) in rest.iter_mut().zip(key) {
        *byte ^= key;
        any |= *byte;
    }
    any & 0x80 == 0
}
