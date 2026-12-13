// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;

/// A not-indexed literal with a literal name and a plain value whose length takes continuation bytes.
fn long_literal(value_length: usize) -> Vec<u8> {
    let mut representation = vec![0x00, 6];
    representation.extend_from_slice(b"x-long");
    integer::encode(&mut representation, 0x00, 7, value_length);
    representation.extend(std::iter::repeat_n(b'v', value_length));
    representation
}

#[test]
fn a_large_fragment_after_a_split_field_is_not_kept() {
    let split = long_literal(200);
    // The next fragment completes the split field, then carries 16 KiB of indexed fields and the start of another field.
    let mut next = split[3..].to_vec();
    next.extend(std::iter::repeat_n(0x82, 16 * 1024));
    let tail = long_literal(300);
    next.extend_from_slice(&tail[..5]);

    let mut decoder = Decoder::new(DecoderOptions {
        field_count_limit: usize::MAX,
        section_size_limit: usize::MAX,
        ..DecoderOptions::default()
    });
    let mut fields = 0;
    decoder.decode(&split[..3], |_| fields += 1).unwrap();
    assert_eq!(decoder.pending(), &split[..3]);
    decoder.decode(&next, |_| fields += 1).unwrap();
    assert_eq!(fields, 1 + 16 * 1024);
    // Only the new incomplete field's start is kept, and the buffer never grew past the split field.
    assert_eq!(decoder.pending(), &tail[..5]);
    assert!(decoder.pending().capacity() <= 2 * split.len());
    decoder.decode(&tail[5..], |_| fields += 1).unwrap();
    assert!(decoder.pending().is_empty());
    assert_eq!(decoder.finish().unwrap().field_count(), 2 + 16 * 1024);
}

#[test]
fn a_split_field_is_completed_a_few_bytes_at_a_time() {
    let representation = long_literal(200);
    let mut block = representation.clone();
    block.extend([0x82; 20]);
    let mut decoder = Decoder::default();
    let mut fields = Vec::new();
    // The integers and string lengths read so far bound the bytes taken from each fragment, so only the split field's bytes are kept.
    for chunk in block.chunks(7) {
        decoder
            .decode(chunk, |field| fields.push(field.value().len()))
            .unwrap();
        assert!(representation.starts_with(decoder.pending()));
    }
    assert_eq!(fields.len(), 21);
    assert_eq!(fields[0], 200);
    assert!(decoder.pending().is_empty());
}
