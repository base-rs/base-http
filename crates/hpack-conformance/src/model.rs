// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The suite's own HPACK decoder, written from RFC 7541's text, which
//! judges the header blocks an encoder under test makes. It favours being
//! plainly correct over being fast.

mod tables;

pub use tables::{HUFFMAN_CODE, STATIC_TABLE};

use crate::Field;
use std::collections::VecDeque;
use std::fmt;
use std::sync::OnceLock;

/// The size a dynamic table entry adds beyond its name and value (RFC 7541 §4.1).
pub const ENTRY_OVERHEAD: usize = 32;

/// The largest integer the model decodes: RFC 7541 §5.1 lets a decoder
/// refuse integers beyond its limits, and none it uses is larger.
pub const INTEGER_LIMIT: u64 = u32::MAX as u64;

/// Why a header block cannot be decoded: a decoding error, which HTTP/2
/// treats as a connection error of type `COMPRESSION_ERROR`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodeError(pub &'static str);

impl fmt::Display for DecodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl std::error::Error for DecodeError {}

/// A decoding context (RFC 7541 §2.2): the dynamic table, its maximum size
/// as the encoder set it, and the limit the decoder's settings place on it.
/// It accepts any number of size updates at a block's start, though §4.2
/// leads an encoder to send at most two.
#[derive(Clone, Debug)]
pub struct Decoder {
    // The newest entry first, as the dynamic table's indexes count.
    table: VecDeque<Field>,
    size: usize,
    capacity: usize,
    limit: usize,
    // The smallest limit set since the last block that fell below the
    // table's maximum size, when one did: the next block must begin with a
    // size update to it or below (RFC 7541 §4.2).
    smallest: Option<usize>,
}

impl Decoder {
    /// A context whose table's maximum size starts at `limit`, as HTTP/2's
    /// starts at the initial `SETTINGS_HEADER_TABLE_SIZE`.
    pub fn new(limit: usize) -> Self {
        Self {
            table: VecDeque::new(),
            size: 0,
            capacity: limit,
            limit,
            smallest: None,
        }
    }

    /// Apply a new limit, once the encoder has acknowledged it. A limit
    /// below the table's maximum size requires the encoder to lower it, to
    /// the smallest limit set since its last block, at the start of its
    /// next block.
    pub fn set_limit(&mut self, limit: usize) {
        self.limit = limit;
        if limit < self.capacity {
            self.smallest = Some(self.smallest.map_or(limit, |smallest| smallest.min(limit)));
        }
    }

    /// Decode one header block, in this context.
    ///
    /// # Errors
    ///
    /// A decoding error, after which the context is no longer usable, as
    /// HTTP/2 ends the connection.
    pub fn decode(&mut self, block: &[u8]) -> Result<Vec<Field>, DecodeError> {
        let mut input = Input(block);
        let mut fields = Vec::new();
        while let Some(first) = input.peek() {
            // A first octet of 001 begins a dynamic table size update (RFC 7541
            // §6.3).
            if first & 0xE0 == 0x20 {
                // Updates come at the start of a block (§4.2).
                if !fields.is_empty() {
                    return Err(DecodeError(
                        "a dynamic table size update after a header field",
                    ));
                }
                let size = input.integer(5)? as usize;
                if size > self.limit {
                    return Err(DecodeError("a dynamic table size update above the limit"));
                }
                // The first update must signal the smallest limit.
                if self.smallest.take().is_some_and(|smallest| size > smallest) {
                    return Err(DecodeError(
                        "a dynamic table size update above the smallest limit since the last block",
                    ));
                }
                self.capacity = size;
                self.evict();
                continue;
            }
            if self.smallest.is_some() {
                return Err(DecodeError(
                    "a block without the size update its lowered limit requires",
                ));
            }
            let field = if first & 0x80 != 0 {
                // A first bit of 1 begins an indexed header field (§6.1).
                let index = input.integer(7)?;
                self.entry(index)?.clone()
            } else {
                // A literal with incremental indexing has a 6-bit prefix
                // (§6.2.1); one without indexing (§6.2.2) or never indexed
                // (§6.2.3) has a 4-bit one.
                let indexed = first & 0xC0 == 0x40;
                let index = input.integer(if indexed { 6 } else { 4 })?;
                let name = match index {
                    0 => input.string()?,
                    index => self.entry(index)?.name.clone(),
                };
                let field = Field {
                    name,
                    value: input.string()?,
                };
                if indexed {
                    self.insert(field.clone());
                }
                field
            };
            fields.push(field);
        }
        if self.smallest.is_some() {
            return Err(DecodeError(
                "a block without the size update its lowered limit requires",
            ));
        }
        Ok(fields)
    }

    // Index 0 and indexes beyond both tables are errors (RFC 7541 §2.3.3).
    fn entry(&self, index: u64) -> Result<&Field, DecodeError> {
        let index = index as usize;
        if index == 0 {
            return Err(DecodeError("index 0"));
        }
        if index <= STATIC_TABLE.len() {
            return Ok(&static_fields()[index - 1]);
        }
        self.table
            .get(index - STATIC_TABLE.len() - 1)
            .ok_or(DecodeError("an index beyond both tables"))
    }

    // An entry larger than the table empties it and is not added, which is
    // not an error (RFC 7541 §4.4).
    fn insert(&mut self, field: Field) {
        let size = entry_size(&field);
        if size > self.capacity {
            self.table.clear();
            self.size = 0;
            return;
        }
        self.size += size;
        self.table.push_front(field);
        self.evict();
    }

    // The oldest entries are evicted until the table fits (RFC 7541 §4.3).
    fn evict(&mut self) {
        while self.size > self.capacity {
            let oldest = self
                .table
                .pop_back()
                .expect("a table over its size has entries");
            self.size -= entry_size(&oldest);
        }
    }
}

/// An entry's size (RFC 7541 §4.1).
pub fn entry_size(field: &Field) -> usize {
    field.name.len() + field.value.len() + ENTRY_OVERHEAD
}

fn static_fields() -> &'static [Field] {
    static FIELDS: OnceLock<Vec<Field>> = OnceLock::new();
    FIELDS.get_or_init(|| {
        STATIC_TABLE
            .iter()
            .map(|(name, value)| Field::new(*name, *value))
            .collect()
    })
}

// The part of a block that remains to be decoded.
struct Input<'a>(&'a [u8]);

impl Input<'_> {
    fn peek(&self) -> Option<u8> {
        self.0.first().copied()
    }

    fn next(&mut self) -> Result<u8, DecodeError> {
        let (&first, rest) = self
            .0
            .split_first()
            .ok_or(DecodeError("a representation cut short"))?;
        self.0 = rest;
        Ok(first)
    }

    // An integer is held in the low `prefix` bits of the first octet and
    // continued in 7-bit groups, the least significant first (RFC 7541
    // §5.1).
    fn integer(&mut self, prefix: u32) -> Result<u64, DecodeError> {
        let mask = (1u8 << prefix) - 1;
        let first = self.next()? & mask;
        if first < mask {
            return Ok(u64::from(first));
        }
        let mut value = u64::from(mask);
        let mut shift = 0;
        loop {
            let byte = self.next()?;
            // Beyond five continuation octets, an integer exceeds the
            // model's limit in octet length; within them, no bits are
            // shifted out of the value.
            if shift > 28 {
                return Err(DecodeError("an integer beyond the model's limit"));
            }
            value += u64::from(byte & 0x7F) << shift;
            if value > INTEGER_LIMIT {
                return Err(DecodeError("an integer beyond the model's limit"));
            }
            if byte & 0x80 == 0 {
                return Ok(value);
            }
            shift += 7;
        }
    }

    // A string literal is Huffman-coded when its first bit is set (RFC
    // 7541 §5.2).
    fn string(&mut self) -> Result<Vec<u8>, DecodeError> {
        let huffman = self.peek().is_some_and(|first| first & 0x80 != 0);
        let size = self.integer(7)? as usize;
        if size > self.0.len() {
            return Err(DecodeError("a string beyond the block"));
        }
        let (bytes, rest) = self.0.split_at(size);
        self.0 = rest;
        if huffman {
            huffman_decode(bytes)
        } else {
            Ok(bytes.to_vec())
        }
    }
}

// A node of the Huffman code's tree: its children for a 0 and a 1 bit,
// each another node or a symbol.
#[derive(Clone, Copy)]
enum Child {
    Node(usize),
    Symbol(u16),
    None,
}

fn huffman_tree() -> &'static [[Child; 2]] {
    static TREE: OnceLock<Vec<[Child; 2]>> = OnceLock::new();
    TREE.get_or_init(|| {
        let mut tree = vec![[Child::None; 2]];
        for (symbol, &(code, length)) in HUFFMAN_CODE.iter().enumerate() {
            let mut node = 0;
            for at in (0..length).rev() {
                let bit = ((code >> at) & 1) as usize;
                if at == 0 {
                    tree[node][bit] = Child::Symbol(symbol as u16);
                } else {
                    node = match tree[node][bit] {
                        Child::Node(next) => next,
                        _ => {
                            tree.push([Child::None; 2]);
                            tree[node][bit] = Child::Node(tree.len() - 1);
                            tree.len() - 1
                        }
                    };
                }
            }
        }
        tree
    })
}

// Decodes a string by Appendix B's code. EOS within the string, padding
// longer than 7 bits, and padding other than EOS's most significant bits,
// which are all ones, are decoding errors (RFC 7541 §5.2).
fn huffman_decode(bytes: &[u8]) -> Result<Vec<u8>, DecodeError> {
    let tree = huffman_tree();
    let mut decoded = Vec::new();
    let mut node = 0;
    // The bits read since the last symbol, and whether all were ones.
    let mut pending = 0;
    let mut ones = true;
    for &byte in bytes {
        for at in (0..8).rev() {
            let bit = (byte >> at) & 1;
            pending += 1;
            ones &= bit == 1;
            match tree[node][bit as usize] {
                Child::Node(next) => node = next,
                Child::Symbol(256) => return Err(DecodeError("EOS within a string")),
                Child::Symbol(symbol) => {
                    decoded.push(symbol as u8);
                    node = 0;
                    pending = 0;
                    ones = true;
                }
                Child::None => unreachable!("the code is complete"),
            }
        }
    }
    if pending > 7 {
        return Err(DecodeError("Huffman padding longer than 7 bits"));
    }
    if !ones {
        return Err(DecodeError("Huffman padding other than EOS's prefix"));
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_code_is_a_complete_prefix_code() {
        // Kraft's sum of a complete prefix code is exactly one.
        let sum: u64 = HUFFMAN_CODE
            .iter()
            .map(|&(_, length)| 1u64 << (30 - length))
            .sum();
        assert_eq!(sum, 1 << 30);
    }
}
