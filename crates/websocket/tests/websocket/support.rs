// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

#[path = "../support/mod.rs"]
mod shared;

#[path = "../support/echoing.rs"]
mod echoing;

pub use echoing::{Echoing, open};
pub use shared::{KEY, frame};

pub const FIN: u8 = 0x80;
pub const CONTINUATION: u8 = 0x0;
pub const TEXT: u8 = 0x1;
pub const BINARY: u8 = 0x2;
pub const CLOSE: u8 = 0x8;
pub const PING: u8 = 0x9;
pub const PONG: u8 = 0xa;

pub fn payload(length: usize) -> Vec<u8> {
    (0..length).map(|index| (index % 251) as u8).collect()
}

// A frame with first byte `first`, masked with `mask` if given.
pub fn raw(first: u8, payload: &[u8], mask: Option<[u8; 4]>) -> Vec<u8> {
    let mut frame = vec![first];
    let masked = if mask.is_some() { 0x80 } else { 0 };
    match payload.len() {
        length if length < 126 => frame.push(masked | length as u8),
        length if length <= 0xffff => {
            frame.push(masked | 126);
            frame.extend((length as u16).to_be_bytes());
        }
        length => {
            frame.push(masked | 127);
            frame.extend((length as u64).to_be_bytes());
        }
    }
    let mut payload = payload.to_vec();
    if let Some(key) = mask {
        frame.extend(key);
        for (index, byte) in payload.iter_mut().enumerate() {
            *byte ^= key[index % 4];
        }
    }
    frame.extend(payload);
    frame
}

// A server's frame, unmasked, as a client receives it.
pub fn plain(first: u8, payload: &[u8]) -> Vec<u8> {
    raw(first, payload, None)
}
