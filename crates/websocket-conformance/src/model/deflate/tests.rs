// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{Compressor, InflateError, Inflater, TAIL, Writer};
use miniz_oxide::inflate::stream::{InflateState, inflate};
use miniz_oxide::{DataFormat, MZFlush, MZStatus};

const LIMIT: usize = 1 << 20;

fn inflate_one(payload: &[u8]) -> Result<Vec<u8>, InflateError> {
    Inflater::new(15, true, LIMIT).message(payload)
}

/// Decompresses `messages` with miniz_oxide, which shares no code with the model's decoder, taking over its window from one to the next.
fn miniz_inflate(messages: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut state = InflateState::new_boxed(DataFormat::Raw);
    messages
        .iter()
        .map(|payload| {
            let mut input = payload.clone();
            input.extend_from_slice(&TAIL);
            let mut output = vec![0; 1 << 20];
            let result = inflate(&mut state, &input, &mut output, MZFlush::Sync);
            assert_eq!(result.status, Ok(MZStatus::Ok));
            assert_eq!(result.bytes_consumed, input.len());
            output.truncate(result.bytes_written);
            output
        })
        .collect()
}

/// Text in which some words recur, so that matches are found, near and far.
fn sample(length: usize, seed: u32) -> Vec<u8> {
    let words: [&[u8]; 8] = [
        b"deflate ",
        b"window ",
        b"context ",
        b"takeover ",
        b"message ",
        b"\xce\xba\xe1\xbd\xb9 ",
        b"frame ",
        b"42 ",
    ];
    let mut state = seed | 1;
    let mut output = Vec::with_capacity(length);
    while output.len() < length {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        if state.is_multiple_of(5) {
            output.push(state as u8);
        } else {
            output.extend_from_slice(words[(state >> 8) as usize % words.len()]);
        }
    }
    output.truncate(length);
    output
}

#[test]
fn decompresses_rfc_7692_s_examples() {
    // §7.2.3.1: "Hello" in one block with the fixed codes.
    let hello = [0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00];
    assert_eq!(inflate_one(&hello).unwrap(), b"Hello");
    // §7.2.3.2: the same message again, referring back to the first, with context takeover.
    let mut inflater = Inflater::new(15, true, LIMIT);
    assert_eq!(inflater.message(&hello).unwrap(), b"Hello");
    assert_eq!(
        inflater.message(&[0xf2, 0x00, 0x11, 0x00, 0x00]).unwrap(),
        b"Hello"
    );
    // Without context takeover, the second refers back before its context.
    let mut inflater = Inflater::new(15, false, LIMIT);
    assert_eq!(inflater.message(&hello).unwrap(), b"Hello");
    assert_eq!(
        inflater.message(&[0xf2, 0x00, 0x11, 0x00, 0x00]),
        Err(InflateError::BeyondContext)
    );
    assert_eq!(inflater.message(&hello).unwrap(), b"Hello");
    // §7.2.3.3: a block with no compression.
    assert_eq!(
        inflate_one(&[
            0x00, 0x05, 0x00, 0xfa, 0xff, 0x48, 0x65, 0x6c, 0x6c, 0x6f, 0x00
        ])
        .unwrap(),
        b"Hello"
    );
    // §7.2.3.4: a block with `BFINAL` set, which does not end the message.
    assert_eq!(
        inflate_one(&[0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00, 0x00]).unwrap(),
        b"Hello"
    );
    // §7.2.3.5: two blocks, flushed between them.
    assert_eq!(
        inflate_one(&[
            0xf2, 0x48, 0x05, 0x00, 0x00, 0x00, 0xff, 0xff, 0xca, 0xc9, 0xc9, 0x07, 0x00
        ])
        .unwrap(),
        b"Hello"
    );
    // §7.2.3.6: an empty message.
    assert_eq!(inflate_one(&[0x00]).unwrap(), b"");
}

#[test]
fn compresses_with_miniz_oxide_for_the_default_window() {
    for takeover in [true, false] {
        let mut compressor = Compressor::new(15, takeover);
        let mut inflater = Inflater::new(15, takeover, LIMIT);
        let messages: Vec<Vec<u8>> = (0..4).map(|seed| sample(70_000, seed)).collect();
        let compressed: Vec<Vec<u8>> = messages
            .iter()
            .map(|message| compressor.message(message))
            .collect();
        for (message, payload) in messages.iter().zip(&compressed) {
            assert!(payload.len() < message.len() / 2);
            assert_eq!(&inflater.message(payload).unwrap(), message);
        }
        if takeover {
            assert_eq!(miniz_inflate(&compressed), messages);
        }
    }
    // A message larger than the compressor's first output buffer, of bytes that do not compress.
    let mut state = 7u32;
    let noise: Vec<u8> = (0..200_000)
        .map(|_| {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (state >> 16) as u8
        })
        .collect();
    let payload = Compressor::new(15, true).message(&noise);
    assert!(payload.len() > noise.len());
    assert_eq!(inflate_one(&payload).unwrap(), noise);
    assert_eq!(
        inflate_one(&Compressor::new(15, false).message(b"")).unwrap(),
        b""
    );
    assert_eq!(
        format!("{:?}", Compressor::new(15, false)),
        "Compressor { window_bits: 15, takeover: false, .. }"
    );
}

#[test]
fn compresses_within_a_smaller_window() {
    for bits in 8..15 {
        for takeover in [true, false] {
            let mut compressor = Compressor::new(bits, takeover);
            // The model's decoder checks each distance against the window.
            let mut inflater = Inflater::new(bits, takeover, LIMIT);
            let messages: Vec<Vec<u8>> = (0..3).map(|seed| sample(5_000, seed)).collect();
            let compressed: Vec<Vec<u8>> = messages
                .iter()
                .map(|message| compressor.message(message))
                .collect();
            for (message, payload) in messages.iter().zip(&compressed) {
                assert!(payload.len() < message.len(), "{bits} {takeover}");
                assert_eq!(&inflater.message(payload).unwrap(), message);
            }
            if takeover {
                assert_eq!(miniz_inflate(&compressed), messages);
            }
        }
    }
    // Runs of every length a match may have.
    let mut message = Vec::new();
    for length in 3..=258 {
        message.extend_from_slice(&sample(length, length as u32));
        message.extend_from_within(message.len() - length..);
    }
    let payload = Compressor::new(14, false).message(&message);
    assert_eq!(inflate_one(&payload).unwrap(), message);
    assert_eq!(miniz_inflate(&[payload]), [message]);
    assert_eq!(Compressor::new(9, false).message(b""), [0x02, 0x00]);
}

#[test]
fn refers_back_as_far_as_the_window() {
    // Bytes without repetition, sent twice: the second message matches the first only as far back as the window.
    let mut state: u32 = 0x9E37_79B9;
    for bits in 8..15 {
        let message: Vec<u8> = (0..1usize << bits)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect();
        let mut compressor = Compressor::new(bits, true);
        let first = compressor.message(&message);
        let second = compressor.message(&message);
        assert!(second.len() < message.len() / 8, "{bits}: {}", second.len());
        let mut inflater = Inflater::new(bits, true, LIMIT);
        assert_eq!(inflater.message(&first).unwrap(), message, "{bits}");
        assert_eq!(inflater.message(&second).unwrap(), message, "{bits}");
        // A decoder of a window half as large refuses the second, which refers back further, whatever it keeps of the first.
        let mut smaller = Inflater::new(bits - 1, true, LIMIT);
        assert_eq!(
            smaller.message(&second),
            Err(InflateError::BeyondWindow),
            "{bits}"
        );
    }
}

/// Bits for a hand-made block.
fn block(write: impl FnOnce(&mut Writer)) -> Vec<u8> {
    let mut writer = Writer::default();
    write(&mut writer);
    writer.align();
    writer.output
}

/// Writes a code of `length` bits, most significant first.
fn code(writer: &mut Writer, code: u32, length: u32) {
    writer.bits(code.reverse_bits() >> (32 - length), length);
}

/// The header of a dynamic block, not final, with these counts of codes, and a code length code in which each of 0 to 12 and 16 to 18 has a code of four bits.
fn header(writer: &mut Writer, literals: usize, distances: usize) {
    writer.bits(0b100, 3);
    writer.bits(literals as u32 - 257, 5);
    writer.bits(distances as u32 - 1, 5);
    writer.bits(19 - 4, 4);
    for index in super::ORDER {
        writer.bits(if matches!(index, 13..=15) { 0 } else { 4 }, 3);
    }
}

/// Writes a symbol of the header's code length code, with the extra bits of a repeat.
fn length(writer: &mut Writer, symbol: u32, extra: u32) {
    code(writer, if symbol >= 16 { symbol - 3 } else { symbol }, 4);
    match symbol {
        16 => writer.bits(extra, 2),
        17 => writer.bits(extra, 3),
        18 => writer.bits(extra, 7),
        _ => {}
    }
}

/// A dynamic block's header with `literals` and `distances` as its code lengths, each written as it is.
fn dynamic(writer: &mut Writer, literals: &[u8], distances: &[u8]) {
    header(writer, literals.len(), distances.len());
    for &value in literals.iter().chain(distances) {
        length(writer, u32::from(value), 0);
    }
}

/// Code lengths for a complete literal/length code with codes of 1 to 12 bits: `a` of one bit, the end of the block of two, `b` to `i` of 3 to 10, the length 3 of 11, and `k` and `l` of 12.
fn long_codes() -> Vec<u8> {
    let mut lengths = vec![0u8; 258];
    lengths[usize::from(b'a')] = 1;
    lengths[256] = 2;
    for (offset, length) in (3..=10).enumerate() {
        lengths[usize::from(b'b') + offset] = length;
    }
    lengths[257] = 11;
    lengths[usize::from(b'k')] = 12;
    lengths[usize::from(b'l')] = 12;
    lengths
}

/// Writes a symbol of `long_codes`, with codes assigned as RFC 1951 §3.2.2 does.
fn long_symbol(writer: &mut Writer, symbol: u16) {
    let (value, length) = match symbol {
        97 => (0b0, 1),
        256 => (0b10, 2),
        98..=105 => {
            let length = u32::from(symbol - 98) + 3;
            ((1 << length) - 2, length)
        }
        257 => (0b111_1111_1110, 11),
        107 => (0b1111_1111_1110, 12),
        _ => (0b1111_1111_1111, 12),
    };
    code(writer, value, length);
}

#[test]
fn decompresses_dynamic_blocks_with_long_codes() {
    let lengths = long_codes();
    let payload = block(|writer| {
        // A single distance code of one bit, which RFC 1951 allows incomplete.
        dynamic(writer, &lengths, &[1]);
        for symbol in [107, 108, 97, 105, 257] {
            long_symbol(writer, symbol);
        }
        // Distance symbol 0, of one bit 0: a distance of 1.
        writer.bits(0, 1);
        long_symbol(writer, 256);
        writer.bits(0, 3);
    });
    assert_eq!(inflate_one(&payload).unwrap(), b"klaiiii");
    // The unused distance code is no code.
    let payload = block(|writer| {
        dynamic(writer, &lengths, &[1]);
        long_symbol(writer, 97);
        long_symbol(writer, 257);
        writer.bits(0x7FFF, 15);
    });
    assert_eq!(inflate_one(&payload), Err(InflateError::Code));
    // No distance codes at all, for data of literals only.
    let payload = block(|writer| {
        dynamic(writer, &lengths, &[0]);
        long_symbol(writer, 98);
        long_symbol(writer, 256);
        writer.bits(0, 3);
    });
    assert_eq!(inflate_one(&payload).unwrap(), b"b");
}

#[test]
fn decompresses_repeated_code_lengths() {
    // `w` to `z` of three bits, given by a 3 and a repeat of it, and the end of the block of one, with zeros given by codes 18 and 17.
    let payload = block(|writer| {
        header(writer, 257, 1);
        length(writer, 18, 119 - 11);
        length(writer, 3, 0);
        length(writer, 16, 0);
        length(writer, 18, 130 - 11);
        length(writer, 17, 0);
        length(writer, 1, 0);
        length(writer, 0, 0);
        for symbol in 4..8 {
            code(writer, symbol, 3);
        }
        code(writer, 0, 1);
        writer.bits(0, 3);
    });
    assert_eq!(inflate_one(&payload).unwrap(), b"wxyz");
    // Zeros that run past the counts.
    let payload = block(|writer| {
        header(writer, 257, 1);
        length(writer, 18, 119 - 11);
        length(writer, 3, 0);
        length(writer, 16, 0);
        length(writer, 18, 130 - 11);
        length(writer, 17, 0);
        length(writer, 1, 0);
        length(writer, 17, 0);
    });
    assert_eq!(inflate_one(&payload), Err(InflateError::Lengths));
    // No code for the end of the block.
    let payload = block(|writer| {
        header(writer, 257, 1);
        length(writer, 18, 119 - 11);
        length(writer, 2, 0);
        length(writer, 16, 0);
        length(writer, 18, 130 - 11);
        length(writer, 17, 1);
        length(writer, 0, 0);
    });
    assert_eq!(inflate_one(&payload), Err(InflateError::NoEndOfBlock));
    // A repeat with no length before it.
    let payload = block(|writer| {
        header(writer, 257, 1);
        length(writer, 16, 0);
    });
    assert_eq!(inflate_one(&payload), Err(InflateError::Lengths));
}

#[test]
fn refuses_invalid_dynamic_blocks() {
    let lengths = long_codes();
    // More than 286 literal/length codes, and more than 30 distance codes.
    for (literals, distances) in [(30, 0), (0, 30)] {
        let payload = block(|writer| {
            writer.bits(0b100, 3);
            writer.bits(literals, 5);
            writer.bits(distances, 5);
            writer.bits(0, 4);
        });
        assert_eq!(inflate_one(&payload), Err(InflateError::Counts));
    }
    // A code length code that is over-subscribed, and one that is incomplete.
    for lengths in [[1, 1, 1, 0], [1, 0, 0, 0]] {
        let payload = block(|writer| {
            writer.bits(0b100, 3);
            writer.bits(0, 5);
            writer.bits(0, 5);
            writer.bits(0, 4);
            for length in lengths {
                writer.bits(length, 3);
            }
        });
        assert_eq!(
            inflate_one(&payload),
            Err(InflateError::Code),
            "{lengths:?}"
        );
    }
    // A literal/length code that is over-subscribed, and one that is incomplete with codes longer than one bit.
    for (symbol, length) in [(usize::from(b'k'), 11), (usize::from(b'l'), 0)] {
        let mut lengths = lengths.clone();
        lengths[symbol] = length;
        let payload = block(|writer| dynamic(writer, &lengths, &[1]));
        assert_eq!(inflate_one(&payload), Err(InflateError::Code), "{length}");
    }
    // A distance code that is over-subscribed.
    let payload = block(|writer| dynamic(writer, &lengths, &[1, 1, 1]));
    assert_eq!(inflate_one(&payload), Err(InflateError::Code));
}

/// A message compressed with each kind of block: dynamic blocks from miniz_oxide at several levels, whose matches have lengths and distances with extra bits, stored blocks from it at level 0, and fixed blocks from the suite's compressor.
fn streams() -> Vec<(Vec<u8>, Vec<u8>)> {
    let message = sample(3_000, 3);
    let mut streams = Vec::new();
    for level in [0, 1, 6, 9] {
        let payload = miniz_oxide::deflate::compress_to_vec(&message, level);
        // A final block followed by an empty stored one, which the tail ends.
        streams.push((message.clone(), [&payload[..], &[0]].concat()));
    }
    streams.push((message.clone(), Compressor::new(9, false).message(&message)));
    streams
}

#[test]
fn refuses_data_cut_short() {
    for (message, payload) in streams() {
        assert_eq!(inflate_one(&payload).unwrap(), message);
        let mut truncated = 0;
        for length in 0..payload.len() {
            // A message cut short fails, mostly for its end, or, cut where the tail completes an empty stored block, reads as the part before it.
            match inflate_one(&payload[..length]) {
                Ok(output) => assert_ne!(output, message, "{length}"),
                Err(InflateError::Truncated) => truncated += 1,
                Err(_) => {}
            }
        }
        assert!(
            truncated > payload.len() / 2,
            "{truncated} of {}",
            payload.len()
        );
    }
    // A message ended as zlib's Z_FINISH ends it, with a final block alone, without the empty stored block after it.
    for level in [0, 1, 6, 9] {
        let payload = miniz_oxide::deflate::compress_to_vec(&sample(3_000, 3), level);
        assert_eq!(
            inflate_one(&payload),
            Err(InflateError::NoEmptyBlock),
            "{level}"
        );
    }
}

#[test]
fn refuses_data_cut_at_any_bit() {
    let message = sample(3_000, 3);
    let inflater = Inflater::new(15, true, LIMIT);
    let cut = |input: &[u8]| {
        let mut output = Vec::new();
        inflater.blocks(&mut super::Reader::new(input), &mut output, 0)
    };
    // A stored block, which begins at a byte, cut in its header or its data.
    let stored = [0x00, 0x05, 0x00, 0xfa, 0xff, b'H'];
    for length in 0..stored.len() {
        assert_eq!(
            cut(&stored[..length]),
            Err(InflateError::Truncated),
            "{length}"
        );
    }
    for level in [1, 6, 9] {
        let deflated = miniz_oxide::deflate::compress_to_vec(&message, level);
        // A fixed block of `shift` literals of nine bits each moves the data after it by a bit for each, so that the input can end at each bit of each part of the data.
        for shift in 0..8 {
            let mut writer = Writer::default();
            writer.bits(0b010, 3);
            for _ in 0..shift {
                code(&mut writer, 0b1_1111_1111, 9);
            }
            code(&mut writer, 0, 7);
            for &byte in &deflated {
                writer.bits(u32::from(byte), 8);
            }
            writer.align();
            let input = writer.output;
            // Without the tail, the whole fails at the block after the final one, and each part of it before it ends.
            for length in 0..=input.len() {
                assert_eq!(
                    cut(&input[..length]),
                    Err(InflateError::Truncated),
                    "level {level}, shift {shift}, {length} bytes"
                );
            }
            // With it, the whole decodes, once an empty stored block begins after the final one: in a byte of its own, or in the padding miniz_oxide wrote, when that is a byte of the input.
            let expected = [&vec![0xFF; shift][..], &message].concat();
            let stored = [&input[..], &[0]].concat();
            assert!(
                [&input, &stored]
                    .iter()
                    .any(|whole| inflate_one(whole).as_ref() == Ok(&expected)),
                "level {level}, shift {shift}"
            );
        }
    }
}

#[test]
fn refuses_invalid_blocks() {
    // The reserved block type.
    assert_eq!(inflate_one(&[0b110]), Err(InflateError::ReservedBlockType));
    // A stored block whose length's complement is wrong.
    assert_eq!(
        inflate_one(&[0x00, 0x05, 0x00, 0xfb, 0xff, b'H']),
        Err(InflateError::StoredLength)
    );
    // A stored block longer than the data.
    assert_eq!(
        inflate_one(&[0x00, 0x20, 0x00, 0xdf, 0xff, b'H']),
        Err(InflateError::Truncated)
    );
    // A payload sent with its tail, which then begins a stored block of 65,280 bytes, and which decodes without the tail appended.
    assert_eq!(
        inflate_one(&[
            0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00, 0x00, 0x00, 0xff, 0xff
        ]),
        Err(InflateError::Untrimmed)
    );
    // A payload sent with its tail after an empty stored block whose BFINAL bit is set, as miniz_oxide ends empty data at level 0.
    assert_eq!(
        inflate_one(&[
            0x00, 0x01, 0x00, 0xfe, 0xff, b'H', 0x01, 0x00, 0x00, 0xff, 0xff
        ]),
        Err(InflateError::Untrimmed)
    );
    assert_eq!(
        inflate_one(&miniz_oxide::deflate::compress_to_vec(b"", 0)),
        Err(InflateError::Untrimmed)
    );
    // A stored block that the tail would complete: the sender appended no empty block.
    assert_eq!(
        inflate_one(&[0x00, 0x05, 0x00, 0xfa, 0xff, b'H']),
        Err(InflateError::Truncated)
    );
    // The bits after a stored block's header, up to the byte boundary, are ignored (RFC 1951 §3.2.4).
    assert_eq!(inflate_one(&[0xf8]), Ok(vec![]));
    // A payload that ends with its tail, but is cut short before it.
    assert_eq!(
        inflate_one(&[0xf2, 0x48, 0x00, 0x00, 0xff, 0xff]),
        Err(InflateError::Truncated)
    );
    // RFC 7692 §7.2.3.4's message without its last octet: a final block, with no empty stored block after it.
    assert_eq!(
        inflate_one(&[0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00]),
        Err(InflateError::NoEmptyBlock)
    );
    // The same message, with its final block padded with bits of 1.
    assert_eq!(
        inflate_one(&[0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0xfc, 0x00]),
        Err(InflateError::Padding)
    );
    // An empty payload has no flush.
    assert_eq!(inflate_one(&[]), Err(InflateError::Truncated));
    // The reserved literal/length symbols, and distance symbols, of the fixed codes.
    for symbol in [286, 287] {
        let payload = block(|writer| {
            writer.bits(0b010, 3);
            code(writer, 0xC0 + symbol - 280, 8);
        });
        assert_eq!(inflate_one(&payload), Err(InflateError::Symbol), "{symbol}");
    }
    for symbol in [30, 31] {
        let payload = block(|writer| {
            writer.bits(0b010, 3);
            code(writer, 0x30 + u32::from(b'a'), 8);
            code(writer, 1, 7);
            code(writer, symbol, 5);
        });
        assert_eq!(inflate_one(&payload), Err(InflateError::Symbol), "{symbol}");
    }
}

/// A fixed block of `literal` then a copy of `length` from `distance` back, flushed.
fn copy(literals: &[u8], length: u32, distance: u32) -> Vec<u8> {
    block(|writer| {
        writer.bits(0b010, 3);
        for &byte in literals {
            super::literal(writer, u32::from(byte));
        }
        let symbol = super::LENGTH_BASE
            .iter()
            .rposition(|&base| u32::from(base) <= length)
            .unwrap();
        super::literal(writer, 257 + symbol as u32);
        writer.bits(
            length - u32::from(super::LENGTH_BASE[symbol]),
            u32::from(super::LENGTH_EXTRA[symbol]),
        );
        let symbol = super::DISTANCE_BASE
            .iter()
            .rposition(|&base| u32::from(base) <= distance)
            .unwrap();
        code(writer, symbol as u32, 5);
        writer.bits(
            distance - u32::from(super::DISTANCE_BASE[symbol]),
            u32::from(super::DISTANCE_EXTRA[symbol]),
        );
        super::literal(writer, 256);
        writer.bits(0, 3);
    })
}

#[test]
fn checks_distances_against_the_window_and_the_context() {
    let literals = vec![b'w'; 600];
    // 512 bytes back is beyond a window of 8 bits, within one of 9; 257 is the nearest beyond 8 bits.
    assert_eq!(
        Inflater::new(8, true, LIMIT).message(&copy(&literals, 10, 512)),
        Err(InflateError::BeyondWindow)
    );
    assert_eq!(
        Inflater::new(8, true, LIMIT).message(&copy(&literals, 10, 257)),
        Err(InflateError::BeyondWindow)
    );
    assert_eq!(
        Inflater::new(8, true, LIMIT)
            .message(&copy(&literals, 10, 256))
            .unwrap()
            .len(),
        610
    );
    let message = Inflater::new(9, true, LIMIT)
        .message(&copy(&literals, 10, 512))
        .unwrap();
    assert_eq!(message.len(), 610);
    // Further back than what was decompressed.
    assert_eq!(
        Inflater::new(15, true, LIMIT).message(&copy(b"ab", 3, 3)),
        Err(InflateError::BeyondContext)
    );
    // With context takeover, the window reaches into earlier messages, as far as its size.
    let mut inflater = Inflater::new(8, true, LIMIT);
    inflater.message(&copy(&literals, 3, 1)).unwrap();
    assert_eq!(inflater.history.len(), 256);
    assert_eq!(inflater.message(&copy(b"", 4, 256)).unwrap(), b"wwww");
    // A failed message leaves no context.
    assert_eq!(
        inflater.message(&copy(b"", 3, 300)),
        Err(InflateError::BeyondWindow)
    );
    assert_eq!(
        inflater.message(&copy(b"", 3, 1)),
        Err(InflateError::BeyondContext)
    );
}

#[test]
fn limits_what_a_message_decompresses_to() {
    let mut inflater = Inflater::new(15, true, 8);
    // A stored block, literals and a copy, each beyond the limit.
    assert_eq!(
        inflater.message(&[
            0x00, 0x09, 0x00, 0xf6, 0xff, 1, 2, 3, 4, 5, 6, 7, 8, 9, 0x00
        ]),
        Err(InflateError::TooLarge)
    );
    assert_eq!(
        inflater.message(&copy(b"123456789", 3, 1)),
        Err(InflateError::TooLarge)
    );
    assert_eq!(
        inflater.message(&copy(b"1234", 5, 1)),
        Err(InflateError::TooLarge)
    );
    assert_eq!(inflater.message(&copy(b"1234", 4, 1)).unwrap(), b"12344444");
}

#[test]
fn describes_each_error() {
    let errors = [
        InflateError::Truncated,
        InflateError::Untrimmed,
        InflateError::NoEmptyBlock,
        InflateError::Padding,
        InflateError::ReservedBlockType,
        InflateError::StoredLength,
        InflateError::Counts,
        InflateError::Lengths,
        InflateError::Code,
        InflateError::NoEndOfBlock,
        InflateError::Symbol,
        InflateError::BeyondWindow,
        InflateError::BeyondContext,
        InflateError::TooLarge,
    ];
    let described: std::collections::HashSet<&str> =
        errors.iter().map(|error| error.describe()).collect();
    assert_eq!(described.len(), errors.len());
    assert!(described.iter().all(|text| text.starts_with("it")));
}
