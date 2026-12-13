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

/// A decoder whose section limits admit fields of any size.
fn unlimited_section() -> Decoder {
    Decoder::new(DecoderOptions {
        section_size_limit: usize::MAX,
        ..DecoderOptions::default()
    })
}

/// A not-indexed literal with a literal name and value, each sent plain or Huffman coded.
fn literal(name: &[u8], value: &[u8], huffman: bool) -> Vec<u8> {
    let mut representation = vec![0x00];
    for string in [name, value] {
        let mut bytes = Vec::new();
        if huffman {
            huffman::encode(string, &mut bytes);
        } else {
            bytes.extend_from_slice(string);
        }
        integer::encode(
            &mut representation,
            if huffman { 0x80 } else { 0 },
            7,
            bytes.len(),
        );
        representation.extend_from_slice(&bytes);
    }
    representation
}

#[test]
fn a_field_split_into_many_fragments_keeps_no_more_capacity_than_it_needs() {
    let limit = DecoderOptions::default().string_length_limit;
    let representation = literal(&vec![b'n'; limit], &vec![b'v'; limit], false);
    let mut decoder = unlimited_section();
    let mut fields = 0;
    for chunk in representation.chunks(16 * 1024 - 7) {
        decoder.decode(chunk, |_| fields += 1).unwrap();
        assert!(decoder.pending().capacity() <= representation.len());
    }
    assert_eq!(fields, 1);
    assert!(decoder.pending().is_empty());
}

#[test]
fn huffman_decoding_keeps_no_more_capacity_than_its_bound() {
    // Every `a` has a five bit code, so each string decodes to almost eight fifths of its encoded length.
    let limit = DecoderOptions::default().string_length_limit;
    let name = vec![b'a'; limit / 5 * 8];
    let value = vec![b'a'; 1000];
    let representation = literal(&name, &value, true);
    let encoded = |length: usize| length.div_ceil(8) * 5;
    let bound = (encoded(name.len()) / 5 * 8 + 8) + (encoded(value.len()) / 5 * 8 + 8);
    let mut decoder = unlimited_section();
    let mut lengths = Vec::new();
    decoder
        .decode(&representation, |field| {
            lengths.push((field.name().len(), field.value().len()))
        })
        .unwrap();
    assert_eq!(lengths, [(name.len(), value.len())]);
    assert!(decoder.scratch().capacity() <= bound);
}

#[test]
fn an_incremental_field_copying_its_table_name_reserves_only_the_name() {
    let mut decoder = Decoder::default();
    let name = vec![b'n'; 100];
    let mut block = vec![0x40];
    block.extend_from_slice(&literal(&name, b"v", false)[1..]);
    decoder.decode_block(&block, |_| {}).unwrap();
    // An incremental field naming entry 62 whose value is too large to keep the table: the name is copied to `scratch` first.
    let value = vec![b'v'; 4096];
    let mut block = vec![0x7e];
    integer::encode(&mut block, 0, 7, value.len());
    block.extend_from_slice(&value);
    let mut names = Vec::new();
    decoder
        .decode_block(&block, |field| names.push(field.name().to_vec()))
        .unwrap();
    assert_eq!(names, std::slice::from_ref(&name));
    assert!(decoder.table().is_empty());
    assert!(decoder.scratch().capacity() <= name.len());
}
