// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Frame header layout, RFC 6455 section 5.2.

use super::ProtocolError;

pub(crate) const CONTINUATION: u8 = 0x0;
pub(crate) const TEXT: u8 = 0x1;
pub(crate) const BINARY: u8 = 0x2;
pub(crate) const CLOSE: u8 = 0x8;
pub(crate) const PING: u8 = 0x9;
pub(crate) const PONG: u8 = 0xa;

// Two bytes, eight of extended length and four of mask key.
pub(crate) const HEADER_SIZE_LIMIT: usize = 14;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Header {
    pub fin: bool,
    pub reserved: u8,
    pub opcode: u8,
    pub mask: Option<[u8; 4]>,
    pub length: u64,
}

impl Header {
    // Parse the header at the start of `bytes`, and its size, or `None` until
    // all of it is there.
    pub fn parse(bytes: &[u8]) -> Result<Option<(Self, usize)>, ProtocolError> {
        let [first, second, ..] = *bytes else {
            return Ok(None);
        };
        let masked = second & 0x80 != 0;
        let extended = match second & 0x7f {
            126 => 2,
            127 => 8,
            _ => 0,
        };
        let size = 2 + extended + if masked { 4 } else { 0 };
        if bytes.len() < size {
            return Ok(None);
        }
        let length = match extended {
            2 => u64::from(u16::from_be_bytes([bytes[2], bytes[3]])),
            8 => {
                let mut length = [0; 8];
                length.copy_from_slice(&bytes[2..10]);
                let length = u64::from_be_bytes(length);
                if length >> 63 != 0 {
                    return Err(ProtocolError::protocol(
                        "frame length has its most significant bit set",
                    ));
                }
                length
            }
            _ => u64::from(second & 0x7f),
        };
        let mask = masked.then(|| {
            let mut key = [0; 4];
            key.copy_from_slice(&bytes[size - 4..size]);
            key
        });
        let header = Self {
            fin: first & 0x80 != 0,
            reserved: (first >> 4) & 0x7,
            opcode: first & 0xf,
            mask,
            length,
        };
        Ok(Some((header, size)))
    }
}
