// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! permessage-deflate's transformation of a message's payload ([RFC 7692 §7.2](https://www.rfc-editor.org/rfc/rfc7692.html#section-7.2)): the model's own DEFLATE decoder ([RFC 1951](https://www.rfc-editor.org/rfc/rfc1951.html)), which checks that what the implementation compressed refers back only within the LZ77 sliding window and the context the agreed parameters allow, and the peer's compressor, which keeps to the window the implementation asked for.
//!
//! The decoder is the model's own, so that it shares no code with zlib or the libraries implementations use. The compressor is miniz_oxide's for a window of 15 bits, the default, whose blocks are those common compressors write, and the model's own for a smaller window, which miniz_oxide cannot keep to: LZ77 matches within the window, in blocks with the fixed Huffman codes.

use miniz_oxide::deflate::core::{
    CompressorOxide, TDEFLFlush, TDEFLStatus, compress, create_comp_flags_from_zip_params,
};

/// The bytes that RFC 7692 §7.2.1 removes from the end of a compressed message and §7.2.2 appends before decompressing it: the length and its complement of an empty DEFLATE block with no compression.
pub const TAIL: [u8; 4] = [0x00, 0x00, 0xFF, 0xFF];

/// The base-2 logarithm of the largest LZ77 sliding window, of 32,768 bytes, which is also the default.
pub const MAXIMUM_WINDOW_BITS: u8 = 15;

/// Why a compressed message does not decompress.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InflateError {
    /// The data ends inside a block: what the sender compressed, with the appended tail, does not end with an empty block with no compression.
    Truncated,
    /// The data, as sent, already ends with the tail: the sender did not remove it (RFC 7692 §7.2.1, step 3).
    Untrimmed,
    /// The data ends with a block whose `BFINAL` bit is set, without an empty block with no compression starting at the byte boundary after it, which the tail completes (RFC 7692 §7.2.1, step 2).
    NoEmptyBlock,
    /// A block whose `BFINAL` bit is set is padded to a byte boundary with bits that are not all 0 (RFC 7692 §7.2.1).
    Padding,
    /// A block of the reserved type 11.
    ReservedBlockType,
    /// A block with no compression whose length's complement is wrong.
    StoredLength,
    /// A dynamic block's counts of codes are beyond the most RFC 1951 allows.
    Counts,
    /// A dynamic block's code lengths repeat a length before there is one, or run past the counts.
    Lengths,
    /// A dynamic block's code lengths do not form a prefix code: over-subscribed, or incomplete beyond a single code of one bit.
    Code,
    /// A dynamic block without a code for the end of the block.
    NoEndOfBlock,
    /// A literal/length symbol of 286 or 287, or a distance symbol of 30 or 31, which RFC 1951 reserves.
    Symbol,
    /// A back-reference further than the LZ77 sliding window the agreed parameters allow.
    BeyondWindow,
    /// A back-reference before the start of the message's context: to an earlier message, when the agreed parameters forbid context takeover, or before the first.
    BeyondContext,
    /// The message decompresses to more than the decoder's limit.
    TooLarge,
}

impl InflateError {
    /// The error as a reason gives it.
    pub fn describe(self) -> &'static str {
        match self {
            Self::Truncated => {
                "its compressed data ends inside a DEFLATE block, though RFC 7692 §7.2.1 says it ends where an empty block with no compression would follow"
            }
            Self::Untrimmed => {
                "its compressed data ends with the octets 00 00 FF FF, which RFC 7692 §7.2.1 says the sender removes"
            }
            Self::NoEmptyBlock => {
                "its compressed data ends with a DEFLATE block whose BFINAL bit is set, without the empty block with no compression, at the byte boundary after it, that RFC 7692 §7.2.1 says the sender appends"
            }
            Self::Padding => {
                "its compressed data pads a DEFLATE block whose BFINAL bit is set with bits that are not 0, as RFC 7692 §7.2.1 says it must not"
            }
            Self::ReservedBlockType => {
                "its compressed data has a DEFLATE block of the reserved type"
            }
            Self::StoredLength => {
                "its compressed data has a DEFLATE block with no compression whose length's complement is wrong"
            }
            Self::Counts => "its compressed data has a dynamic DEFLATE block with too many codes",
            Self::Lengths => {
                "its compressed data has a dynamic DEFLATE block whose code lengths repeat a missing length or run past their count"
            }
            Self::Code => {
                "its compressed data has a dynamic DEFLATE block whose code lengths are not a prefix code"
            }
            Self::NoEndOfBlock => {
                "its compressed data has a dynamic DEFLATE block with no end-of-block code"
            }
            Self::Symbol => "its compressed data has a DEFLATE symbol RFC 1951 reserves",
            Self::BeyondWindow => {
                "its compressed data refers back further than the LZ77 sliding window the agreed parameters allow"
            }
            Self::BeyondContext => {
                "its compressed data refers back before its context: to an earlier message without context takeover, or before the first"
            }
            Self::TooLarge => "it decompresses to more than the suite's limit",
        }
    }
}

/// The base of each length symbol from 257, and its extra bits ([RFC 1951 §3.2.5](https://www.rfc-editor.org/rfc/rfc1951.html#section-3.2.5)).
const LENGTH_BASE: [u16; 29] = [
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131,
    163, 195, 227, 258,
];
const LENGTH_EXTRA: [u8; 29] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
];
/// The base of each distance symbol, and its extra bits.
const DISTANCE_BASE: [u16; 30] = [
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537,
    2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577,
];
const DISTANCE_EXTRA: [u8; 30] = [
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13,
    13,
];
/// The order in which a dynamic block gives the code lengths of its code length code.
const ORDER: [usize; 19] = [
    16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15,
];

/// Reads bits from the front of compressed data, least significant first, as DEFLATE packs them.
struct Reader<'a> {
    input: &'a [u8],
    /// The next byte of `input` not yet in `buffer`.
    next: usize,
    buffer: u64,
    /// How many bits `buffer` holds.
    count: u32,
}

impl<'a> Reader<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self {
            input,
            next: 0,
            buffer: 0,
            count: 0,
        }
    }

    fn refill(&mut self) {
        while self.count <= 56 {
            let Some(&byte) = self.input.get(self.next) else {
                break;
            };
            self.buffer |= u64::from(byte) << self.count;
            self.count += 8;
            self.next += 1;
        }
    }

    /// The next `count` bits, at most 16, as a number.
    fn bits(&mut self, count: u32) -> Result<u32, InflateError> {
        if self.count < count {
            self.refill();
            if self.count < count {
                return Err(InflateError::Truncated);
            }
        }
        let value = (self.buffer & ((1 << count) - 1)) as u32;
        self.buffer >>= count;
        self.count -= count;
        Ok(value)
    }

    /// Up to the next 16 bits, without consuming them, with how many there are.
    fn peek(&mut self) -> (u32, u32) {
        if self.count < 16 {
            self.refill();
        }
        ((self.buffer & 0xFFFF) as u32, self.count)
    }

    fn consume(&mut self, count: u32) {
        self.buffer >>= count;
        self.count -= count;
    }

    /// Skips to the next byte boundary.
    fn align(&mut self) {
        self.consume(self.count % 8);
    }

    /// Skips to the next byte boundary, giving the bits skipped.
    fn padding(&mut self) -> u32 {
        let count = self.count % 8;
        let bits = (self.buffer & ((1 << count) - 1)) as u32;
        self.consume(count);
        bits
    }

    /// How many bytes have been read, at a byte boundary.
    fn position(&self) -> usize {
        self.next - (self.count / 8) as usize
    }

    /// Whether every bit has been read.
    fn at_end(&self) -> bool {
        self.count == 0 && self.next == self.input.len()
    }

    /// Appends the next `length` bytes, read at a byte boundary, to `output`.
    fn copy(&mut self, length: usize, output: &mut Vec<u8>) -> Result<(), InflateError> {
        // The bytes the buffer holds come first.
        let buffered = (self.count / 8) as usize;
        let from_buffer = buffered.min(length);
        for _ in 0..from_buffer {
            output.push(self.buffer as u8);
            self.consume(8);
        }
        let rest = length - from_buffer;
        let bytes = self
            .input
            .get(self.next..self.next + rest)
            .ok_or(InflateError::Truncated)?;
        output.extend_from_slice(bytes);
        self.next += rest;
        Ok(())
    }
}

/// The most the compressor writes at a time.
const OUTPUT: usize = 1 << 16;

/// How many bits the fast table of a Huffman code looks up at once.
const FAST: u32 = 10;

/// A canonical Huffman code ([RFC 1951 §3.2.2](https://www.rfc-editor.org/rfc/rfc1951.html#section-3.2.2)), decoded a bit at a time, as zlib's `puff` does, with a table for its shorter codes.
struct Huffman {
    /// How many codes there are of each length.
    counts: [u16; 16],
    /// The symbols in the order of their codes.
    symbols: Vec<u16>,
    /// For each value of the next `FAST` bits, the symbol whose code they begin with and the code's length, or 0 when the code is longer.
    fast: Vec<u32>,
}

impl Huffman {
    /// The code with these code lengths, of which 0 means no code, and whether it is complete.
    fn new(lengths: &[u8]) -> Result<(Self, bool), InflateError> {
        let mut counts = [0u16; 16];
        for &length in lengths {
            counts[usize::from(length)] += 1;
        }
        // Every code length uses up a share of the codes; more than all of them is no prefix code.
        let mut left: i32 = 1;
        for &count in &counts[1..] {
            left = (left << 1) - i32::from(count);
            if left < 0 {
                return Err(InflateError::Code);
            }
        }
        let mut offsets = [0u16; 16];
        for length in 1..15 {
            offsets[length + 1] = offsets[length] + counts[length];
        }
        let mut symbols = vec![0; lengths.len()];
        for (symbol, &length) in lengths.iter().enumerate() {
            if length != 0 {
                let offset = &mut offsets[usize::from(length)];
                symbols[usize::from(*offset)] = symbol as u16;
                *offset += 1;
            }
        }
        // Each code of up to `FAST` bits fills the entries that begin with it, read least significant bit first.
        let mut fast = vec![0; 1 << FAST];
        let mut code: u32 = 0;
        let mut index = 0;
        for length in 1..=FAST {
            for _ in 0..counts[length as usize] {
                let reversed = code.reverse_bits() >> (32 - length);
                let entry = u32::from(symbols[index]) << 4 | length;
                for filled in (reversed..1 << FAST).step_by(1 << length) {
                    fast[filled as usize] = entry;
                }
                code += 1;
                index += 1;
            }
            code <<= 1;
        }
        Ok((
            Self {
                counts,
                symbols,
                fast,
            },
            left == 0,
        ))
    }

    /// Decodes the next symbol.
    fn decode(&self, reader: &mut Reader<'_>) -> Result<u16, InflateError> {
        let (bits, available) = reader.peek();
        let entry = self.fast[(bits & ((1 << FAST) - 1)) as usize];
        let length = entry & 0xF;
        if length != 0 && length <= available {
            reader.consume(length);
            return Ok((entry >> 4) as u16);
        }
        // A longer code, or one cut short by the end of the input, a bit at a time.
        let mut code: i32 = 0;
        let mut first: i32 = 0;
        let mut index: i32 = 0;
        for length in 1..16 {
            code |= reader.bits(1)? as i32;
            let count = i32::from(self.counts[length]);
            if code - first < count {
                return Ok(self.symbols[(index + code - first) as usize]);
            }
            index += count;
            first = (first + count) << 1;
            code <<= 1;
        }
        // Only an incomplete code, a single code of one bit, leaves values that are no code.
        Err(InflateError::Code)
    }
}

/// The fixed codes of a block compressed with them ([RFC 1951 §3.2.6](https://www.rfc-editor.org/rfc/rfc1951.html#section-3.2.6)), with literal/length symbols 286 and 287 and distance symbols 30 and 31, which the decoder refuses.
fn fixed() -> (&'static Huffman, &'static Huffman) {
    static FIXED: std::sync::OnceLock<(Huffman, Huffman)> = std::sync::OnceLock::new();
    let (literals, distances) = FIXED.get_or_init(|| {
        let mut lengths = [0u8; 288];
        lengths[..144].fill(8);
        lengths[144..256].fill(9);
        lengths[256..280].fill(7);
        lengths[280..].fill(8);
        let literals = Huffman::new(&lengths)
            .expect("the fixed codes are complete")
            .0;
        let distances = Huffman::new(&[5; 32])
            .expect("the fixed codes are complete")
            .0;
        (literals, distances)
    });
    (literals, distances)
}

/// Decompresses each message the implementation compresses, as RFC 7692 §7.2.2 describes, with the LZ77 sliding window the agreed parameters allow it.
#[derive(Debug)]
pub struct Inflater {
    /// The base-2 logarithm of the window the implementation may use.
    window_bits: u8,
    /// Whether the implementation may take over the window from one message to the next.
    takeover: bool,
    /// The most a message may decompress to.
    limit: usize,
    /// What the messages decompressed to, as far back as the window reaches, which the next message may refer to.
    history: Vec<u8>,
}

impl Inflater {
    /// A decoder for messages compressed with a window of at most 2^`window_bits` bytes, taking over the window from one message to the next when `takeover`, each decompressing to at most `limit` bytes.
    pub fn new(window_bits: u8, takeover: bool, limit: usize) -> Self {
        Self {
            window_bits,
            takeover,
            limit,
            history: Vec::new(),
        }
    }

    /// Decompresses `payload`, the concatenated payloads of a compressed message's frames, with the tail RFC 7692 §7.2.2 appends. Every block is decoded, whether its `BFINAL` bit is set or not, as §7.2.1 allows a message to use both, until the data ends after a block with no compression, the empty one the tail completes.
    ///
    /// Data that decodes without the tail appended, and so already ended with it, is the sender's not removing it.
    pub fn message(&mut self, payload: &[u8]) -> Result<Vec<u8>, InflateError> {
        let mut output = std::mem::take(&mut self.history);
        let start = output.len();
        let mut result = self.decode(&[payload, &TAIL].concat(), &mut output, start);
        if matches!(
            result,
            Err(InflateError::Truncated | InflateError::NoEmptyBlock)
        ) && payload.ends_with(&TAIL)
        {
            // The retry starts the message afresh, so that what the first attempt decoded counts against no limit.
            output.truncate(start);
            if self.decode(payload, &mut output, start).is_ok() {
                result = Err(InflateError::Untrimmed);
            }
        }
        let message = output.split_off(start);
        // A message that fails leaves no history, so no later message decodes against it: the case fails at the first.
        if self.takeover && result.is_ok() {
            let window = 1 << self.window_bits;
            output.extend_from_slice(&message[message.len().saturating_sub(window)..]);
            output.drain(..output.len().saturating_sub(window));
            self.history = output;
        }
        result.map(|()| message)
    }

    /// Decodes `input`, which must end with an empty block with no compression, appending to `output`, whose message starts at `start`.
    fn decode(&self, input: &[u8], output: &mut Vec<u8>, start: usize) -> Result<(), InflateError> {
        self.blocks(&mut Reader::new(input), output, start)
    }

    fn blocks(
        &self,
        reader: &mut Reader<'_>,
        output: &mut Vec<u8>,
        start: usize,
    ) -> Result<(), InflateError> {
        loop {
            // `BFINAL` does not end the message; the block is padded to a byte boundary, and the next follows it (RFC 7692 §7.2.1).
            let last = reader.bits(1)? == 1;
            match reader.bits(2)? {
                0 => {
                    reader.align();
                    let length = reader.bits(16)?;
                    if reader.bits(16)? != !length & 0xFFFF {
                        return Err(InflateError::StoredLength);
                    }
                    self.room(output, start, length as usize)?;
                    reader.copy(length as usize, output)?;
                    // Only an empty block ends the data: the tail completes it, and is no part of another's data.
                    if length == 0 && reader.at_end() {
                        return Ok(());
                    }
                }
                1 => {
                    let (literals, distances) = fixed();
                    self.codes(reader, output, start, literals, distances)?;
                }
                2 => {
                    let (literals, distances) = dynamic(reader)?;
                    self.codes(reader, output, start, &literals, &distances)?;
                }
                _ => return Err(InflateError::ReservedBlockType),
            }
            if last {
                if reader.padding() != 0 {
                    return Err(InflateError::Padding);
                }
                // Only the tail follows: the sender did not append an empty stored block after the final one.
                if reader.position() + TAIL.len() == reader.input.len() {
                    return Err(InflateError::NoEmptyBlock);
                }
            }
        }
    }

    /// Fails when `length` more bytes would make the message larger than the limit.
    fn room(&self, output: &[u8], start: usize, length: usize) -> Result<(), InflateError> {
        if output.len() - start + length > self.limit {
            return Err(InflateError::TooLarge);
        }
        Ok(())
    }

    /// Decodes a compressed block's symbols until its end.
    fn codes(
        &self,
        reader: &mut Reader<'_>,
        output: &mut Vec<u8>,
        start: usize,
        literals: &Huffman,
        distances: &Huffman,
    ) -> Result<(), InflateError> {
        loop {
            match literals.decode(reader)? {
                256 => return Ok(()),
                symbol @ 0..=255 => {
                    self.room(output, start, 1)?;
                    output.push(symbol as u8);
                }
                symbol @ 257..=285 => {
                    let index = usize::from(symbol - 257);
                    let length = usize::from(LENGTH_BASE[index])
                        + reader.bits(u32::from(LENGTH_EXTRA[index]))? as usize;
                    let symbol = usize::from(distances.decode(reader)?);
                    if symbol >= DISTANCE_BASE.len() {
                        return Err(InflateError::Symbol);
                    }
                    let distance = usize::from(DISTANCE_BASE[symbol])
                        + reader.bits(u32::from(DISTANCE_EXTRA[symbol]))? as usize;
                    if distance > 1 << self.window_bits {
                        return Err(InflateError::BeyondWindow);
                    }
                    if distance > output.len() {
                        return Err(InflateError::BeyondContext);
                    }
                    self.room(output, start, length)?;
                    let from = output.len() - distance;
                    for index in from..from + length {
                        output.push(output[index]);
                    }
                }
                _ => return Err(InflateError::Symbol),
            }
        }
    }
}

/// Reads a dynamic block's codes ([RFC 1951 §3.2.7](https://www.rfc-editor.org/rfc/rfc1951.html#section-3.2.7)).
fn dynamic(reader: &mut Reader<'_>) -> Result<(Huffman, Huffman), InflateError> {
    let literal_count = reader.bits(5)? as usize + 257;
    let distance_count = reader.bits(5)? as usize + 1;
    let length_count = reader.bits(4)? as usize + 4;
    if literal_count > 286 || distance_count > 30 {
        return Err(InflateError::Counts);
    }
    let mut lengths = [0u8; 19];
    for &index in &ORDER[..length_count] {
        lengths[index] = reader.bits(3)? as u8;
    }
    let (code, complete) = Huffman::new(&lengths)?;
    if !complete {
        return Err(InflateError::Code);
    }
    let total = literal_count + distance_count;
    let mut lengths = Vec::with_capacity(total);
    while lengths.len() < total {
        let (length, repeat) = match code.decode(reader)? {
            symbol @ 0..=15 => (symbol as u8, 1),
            16 => (
                *lengths.last().ok_or(InflateError::Lengths)?,
                3 + reader.bits(2)?,
            ),
            17 => (0, 3 + reader.bits(3)?),
            _ => (0, 11 + reader.bits(7)?),
        };
        if lengths.len() + repeat as usize > total {
            return Err(InflateError::Lengths);
        }
        lengths.extend(std::iter::repeat_n(length, repeat as usize));
    }
    if lengths[256] == 0 {
        return Err(InflateError::NoEndOfBlock);
    }
    let (literals, distances) = lengths.split_at(literal_count);
    // An incomplete code is allowed only as a single code of one bit, or, for distances, none, as zlib's `puff` allows.
    let code = |lengths: &[u8]| {
        let (code, complete) = Huffman::new(lengths)?;
        if !complete && lengths.iter().any(|&length| length > 1) {
            return Err(InflateError::Code);
        }
        Ok(code)
    };
    Ok((code(literals)?, code(distances)?))
}

/// Writes bits, least significant first, as DEFLATE packs them.
#[derive(Default)]
pub(crate) struct Writer {
    pub(crate) output: Vec<u8>,
    buffer: u64,
    count: u32,
}

impl Writer {
    /// Writes the `count` low bits of `value`.
    pub(crate) fn bits(&mut self, value: u32, count: u32) {
        self.buffer |= u64::from(value) << self.count;
        self.count += count;
        while self.count >= 8 {
            self.output.push(self.buffer as u8);
            self.buffer >>= 8;
            self.count -= 8;
        }
    }

    /// Writes a Huffman code of `length` bits, most significant first.
    fn code(&mut self, code: u32, length: u32) {
        self.bits(code.reverse_bits() >> (32 - length), length);
    }

    /// Pads to a byte boundary with zeros.
    pub(crate) fn align(&mut self) {
        if self.count > 0 {
            self.bits(0, 8 - self.count);
        }
    }
}

/// Compresses each message the peer sends, as RFC 7692 §7.2.1 describes, with the LZ77 sliding window the agreed parameters allow the peer.
pub struct Compressor {
    window_bits: u8,
    takeover: bool,
    engine: Engine,
}

impl std::fmt::Debug for Compressor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Compressor")
            .field("window_bits", &self.window_bits)
            .field("takeover", &self.takeover)
            .finish_non_exhaustive()
    }
}

enum Engine {
    /// miniz_oxide's compressor, at zlib's default level, for the default window.
    Miniz(Box<CompressorOxide>),
    /// The model's own, for a smaller window: what earlier messages compressed, as far back as the window reaches.
    Fixed(Vec<u8>),
}

impl Compressor {
    /// A compressor using a window of at most 2^`window_bits` bytes, taking over the window from one message to the next when `takeover`.
    pub fn new(window_bits: u8, takeover: bool) -> Self {
        let engine = if window_bits == MAXIMUM_WINDOW_BITS {
            // A negative window gives raw DEFLATE, without zlib's header.
            Engine::Miniz(Box::new(CompressorOxide::new(
                create_comp_flags_from_zip_params(6, -15, 0),
            )))
        } else {
            Engine::Fixed(Vec::new())
        };
        Self {
            window_bits,
            takeover,
            engine,
        }
    }

    /// The compressed payload of a message of `payload`: its blocks, flushed with an empty block with no compression, without the last four bytes of that block.
    pub fn message(&mut self, payload: &[u8]) -> Vec<u8> {
        let mut output = match &mut self.engine {
            Engine::Miniz(compressor) => {
                if !self.takeover {
                    compressor.reset();
                }
                let mut output = Vec::with_capacity(payload.len() / 2 + 64);
                // The output is written a part at a time, so that a large message needs no buffer as large.
                let mut buffer = vec![0; OUTPUT.min(payload.len() + 64)];
                let mut input = payload;
                loop {
                    let (status, read, written) =
                        compress(compressor, input, &mut buffer, TDEFLFlush::Sync);
                    output.extend_from_slice(&buffer[..written]);
                    input = &input[read..];
                    // A status other than `Okay` leaves the output without its flush, which is found below.
                    if status != TDEFLStatus::Okay || input.is_empty() && written < buffer.len() {
                        break output;
                    }
                }
            }
            Engine::Fixed(history) => {
                if !self.takeover {
                    history.clear();
                }
                fixed_block(history, payload, self.window_bits)
            }
        };
        let length = output
            .strip_suffix(&TAIL)
            .expect("a flush ends with an empty block with no compression")
            .len();
        output.truncate(length);
        output
    }
}

/// How many matches the fixed compressor tries at each position.
const CHAIN: usize = 32;

/// Compresses `payload` into a block with the fixed codes, with matches within 2^`window_bits` bytes, into `history` and `payload`, then flushes with an empty block with no compression. `history` becomes what the next message may refer to.
fn fixed_block(history: &mut Vec<u8>, payload: &[u8], window_bits: u8) -> Vec<u8> {
    let window = 1usize << window_bits;
    let start = history.len();
    history.extend_from_slice(payload);
    let data = &history[..];
    let hash = |index: usize| {
        (usize::from(data[index]) << 10
            ^ usize::from(data[index + 1]) << 5
            ^ usize::from(data[index + 2]))
            & 0x7FFF
    };
    let mut heads = vec![usize::MAX; 1 << 15];
    let mut previous = vec![usize::MAX; data.len()];
    let insert = |index: usize, heads: &mut Vec<usize>, previous: &mut Vec<usize>| {
        if index + 3 <= data.len() {
            let key = hash(index);
            previous[index] = heads[key];
            heads[key] = index;
        }
    };
    for index in 0..start {
        insert(index, &mut heads, &mut previous);
    }
    let mut writer = Writer::default();
    // Not final, and compressed with the fixed codes.
    writer.bits(0b010, 3);
    let mut index = start;
    while index < data.len() {
        let mut best = (0, 0);
        if index + 3 <= data.len() {
            let mut candidate = heads[hash(index)];
            let longest = 258.min(data.len() - index);
            for _ in 0..CHAIN {
                if candidate == usize::MAX || index - candidate > window {
                    break;
                }
                let length = data[candidate..]
                    .iter()
                    .zip(&data[index..index + longest])
                    .take_while(|(a, b)| a == b)
                    .count();
                if length > best.0 {
                    best = (length, index - candidate);
                }
                candidate = previous[candidate];
            }
        }
        let advance = if best.0 >= 3 {
            let (length, distance) = best;
            let symbol = LENGTH_BASE
                .iter()
                .rposition(|&base| usize::from(base) <= length)
                .unwrap();
            literal(&mut writer, 257 + symbol as u32);
            writer.bits(
                (length - usize::from(LENGTH_BASE[symbol])) as u32,
                u32::from(LENGTH_EXTRA[symbol]),
            );
            let symbol = DISTANCE_BASE
                .iter()
                .rposition(|&base| usize::from(base) <= distance)
                .unwrap();
            writer.code(symbol as u32, 5);
            writer.bits(
                (distance - usize::from(DISTANCE_BASE[symbol])) as u32,
                u32::from(DISTANCE_EXTRA[symbol]),
            );
            length
        } else {
            literal(&mut writer, u32::from(data[index]));
            1
        };
        for inserted in index..index + advance {
            insert(inserted, &mut heads, &mut previous);
        }
        index += advance;
    }
    literal(&mut writer, 256);
    // The flush: an empty block with no compression, not final.
    writer.bits(0b000, 3);
    writer.align();
    writer.output.extend_from_slice(&TAIL);
    history.drain(..history.len().saturating_sub(window));
    writer.output
}

/// Writes a literal/length symbol with the fixed codes.
fn literal(writer: &mut Writer, symbol: u32) {
    match symbol {
        0..=143 => writer.code(0x30 + symbol, 8),
        144..=255 => writer.code(0x190 + symbol - 144, 9),
        256..=279 => writer.code(symbol - 256, 7),
        _ => writer.code(0xC0 + symbol - 280, 8),
    }
}

#[cfg(test)]
mod tests;
