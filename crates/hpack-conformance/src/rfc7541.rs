// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The cases written from RFC 7541's text: its examples of header blocks,
//! decoded, and of requests encoded; and the decoding errors it requires.
//! Each cites the normative text its case checks, quoted; a case whose
//! requirement follows from the text rather than being stated in it says
//! so.

mod examples;

pub use examples::{EXAMPLES, Example};

use crate::{Field, Frame, Hpack, List, Pattern, encoding};
use base_conformance::{Case, Level, Section, Step, expect, send};

fn section(number: &'static str) -> Section {
    Section::new("RFC 7541", number)
}

/// A block, from hexadecimal digits.
pub fn hex(text: &str) -> Vec<u8> {
    assert!(text.len().is_multiple_of(2), "an even count of digits");
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hexadecimal digits"))
        .collect()
}

// An example's decoded header list.
fn fields(example: &Example) -> Vec<Field> {
    example
        .3
        .iter()
        .map(|&(name, value)| Field::new(name, value))
        .collect()
}

// An example's block, sent, and its header list, expected.
fn decoded(example: &Example) -> [Step<Hpack>; 2] {
    [
        send(Frame::Block(hex(example.2))),
        expect(Pattern::Decodes(fields(example))),
    ]
}

// The normative text each of Appendix C.2's examples illustrates.
const REPRESENTATIONS: [(&str, &str); 4] = [
    (
        "6.2.1",
        "A literal header field with incremental indexing representation results in appending a header field to the decoded header list and inserting it as a new entry into the dynamic table.",
    ),
    (
        "6.2.2",
        "A literal header field without indexing representation results in appending a header field to the decoded header list without altering the dynamic table.",
    ),
    (
        "6.2.3",
        "A literal header field never-indexed representation results in appending a header field to the decoded header list without altering the dynamic table.",
    ),
    (
        "6.1",
        "An indexed header field representation causes a header field to be added to the decoded header list, as described in Section 3.2.",
    ),
];

/// One of Appendix C.2's examples of a single representation, decoded.
pub fn example(identifier: &'static str, index: usize) -> Case<Hpack> {
    let (number, requirement) = REPRESENTATIONS[index];
    Case::server(identifier)
        .reference(section(number), Level::Must, requirement)
        .steps(decoded(&EXAMPLES[index]))
}

/// Three consecutive examples of Appendix C.3 to C.6, from `index`, decoded
/// in one context, whose table starts at `initial` when given.
pub fn examples(identifier: &'static str, index: usize, initial: Option<usize>) -> Case<Hpack> {
    let initial = initial.map(|size| send(Frame::InitialTableSize(size)));
    let steps = initial
        .into_iter()
        .chain(EXAMPLES[index..index + 3].iter().flat_map(decoded));
    Case::server(identifier)
        .reference(
            section("2.2"),
            Level::Must,
            "To decompress header blocks, a decoder only needs to maintain a dynamic table (see Section 2.3.2) as a decoding context.",
        )
        .steps(steps)
}

// A block in hexadecimal, and the header list it decodes to, or `None` for
// a decoding error.
type Block<'a> = (&'a str, Option<&'a [(&'a str, &'a str)]>);

// What a block is expected to decode to.
fn pattern(fields: Option<&[(&str, &str)]>) -> Pattern {
    match fields {
        Some(fields) => Pattern::Decodes(
            fields
                .iter()
                .map(|&(name, value)| Field::new(name, value))
                .collect(),
        ),
        None => Pattern::Fails,
    }
}

// A case that acknowledges `limits` in turn, then expects each block, in
// turn, to decode to its list or to be a decoding error.
fn blocks_after(
    identifier: &'static str,
    number: &'static str,
    requirement: &'static str,
    limits: &[usize],
    blocks: &[Block<'_>],
) -> Case<Hpack> {
    let limits = limits
        .iter()
        .map(|&limit| send(Frame::TableSizeLimit(limit)));
    let blocks = blocks
        .iter()
        .flat_map(|&(block, fields)| [send(Frame::Block(hex(block))), expect(pattern(fields))]);
    Case::server(identifier)
        .reference(section(number), Level::Must, requirement)
        .steps(limits.chain(blocks).collect::<Vec<_>>())
}

// A case that expects each block, in turn, to decode to its list or to be a
// decoding error.
fn blocks(
    identifier: &'static str,
    number: &'static str,
    requirement: &'static str,
    blocks: &[Block<'_>],
) -> Case<Hpack> {
    blocks_after(identifier, number, requirement, &[], blocks)
}

const INDEX_BEYOND: &str = "Indices strictly greater than the sum of the lengths of both tables MUST be treated as a decoding error.";

/// An indexed field of index 0.
pub fn index_0() -> Case<Hpack> {
    blocks(
        "index_0",
        "6.1",
        "The index value of 0 is not used. It MUST be treated as a decoding error if found in an indexed header field representation.",
        &[("80", None)],
    )
}

/// An indexed field of index 62, with an empty dynamic table.
pub fn index_beyond_both_tables() -> Case<Hpack> {
    blocks(
        "index_beyond_both_tables",
        "2.3.3",
        INDEX_BEYOND,
        &[("be", None)],
    )
}

/// A literal whose name is index 62, with an empty dynamic table.
pub fn name_index_beyond_both_tables() -> Case<Hpack> {
    blocks(
        "name_index_beyond_both_tables",
        "2.3.3",
        INDEX_BEYOND,
        &[("0f2f00", None)],
    )
}

/// A never-indexed literal whose name is the static table's `:path`, which
/// leaves the dynamic table empty.
pub fn never_indexed_field_with_an_indexed_name() -> Case<Hpack> {
    blocks(
        "never_indexed_field_with_an_indexed_name",
        "6.2.3",
        "A literal header field never-indexed representation results in appending a header field to the decoded header list without altering the dynamic table.",
        &[
            (
                "140c2f73616d706c652f70617468",
                Some(&[(":path", "/sample/path")]),
            ),
            ("be", None),
        ],
    )
}

/// In a table of 40 octets, an entry of 33 octets, then one of 55, which
/// empties the table rather than being added.
pub fn entry_larger_than_the_table() -> Case<Hpack> {
    blocks(
        "entry_larger_than_the_table",
        "4.4",
        "It is not an error to attempt to add an entry that is larger than the maximum size; an attempt to add an entry larger than the maximum size causes the table to be emptied of all existing entries and results in an empty table.",
        &[
            (
                "3f0940016100400a637573746f6d2d6b65790d637573746f6d2d686561646572",
                Some(&[("a", ""), ("custom-key", "custom-header")]),
            ),
            ("be", None),
        ],
    )
}

/// Three entries of 34 octets, added to a table of 68, evict the oldest.
pub fn eviction_of_the_oldest_entries() -> Case<Hpack> {
    blocks(
        "eviction_of_the_oldest_entries",
        "4.4",
        "Before a new entry is added to the dynamic table, entries are evicted from the end of the dynamic table until the size of the dynamic table is less than or equal to (maximum size - new entry size) or until the table is empty.",
        &[
            (
                "3f25400161013140016201324001630133",
                Some(&[("a", "1"), ("b", "2"), ("c", "3")]),
            ),
            ("bebf", Some(&[("c", "3"), ("b", "2")])),
            ("c0", None),
        ],
    )
}

/// Two size updates at a block's start, to 0 and back to 4,096, the first
/// emptying the table.
pub fn two_size_updates_at_the_start() -> Case<Hpack> {
    blocks(
        "two_size_updates_at_the_start",
        "4.2",
        "Multiple updates to the maximum table size can occur between the transmission of two header blocks. In the case that this size is changed more than once in this interval, the smallest maximum table size that occurs in that interval MUST be signaled in a dynamic table size update. The final maximum size is always signaled, resulting in at most two dynamic table size updates.",
        &[
            (
                "400a637573746f6d2d6b65790d637573746f6d2d686561646572",
                Some(&[("custom-key", "custom-header")]),
            ),
            ("203fe11f82", Some(&[(":method", "GET")])),
            ("be", None),
        ],
    )
}

/// A size update after a field. RFC 7541 places the update at a block's
/// beginning without naming one elsewhere a decoding error; the suite
/// treats it as one, as decoders do.
pub fn size_update_after_a_field() -> Case<Hpack> {
    blocks(
        "size_update_after_a_field",
        "4.2",
        "Derived: This dynamic table size update MUST occur at the beginning of the first header block following the change to the dynamic table size.",
        &[("8220", None)],
    )
}

const ABOVE_THE_LIMIT: &str = "The new maximum size MUST be lower than or equal to the limit determined by the protocol using HPACK. A value that exceeds this limit MUST be treated as a decoding error.";

/// A size update to 4,097, above the limit of 4,096.
pub fn size_update_above_the_limit() -> Case<Hpack> {
    blocks(
        "size_update_above_the_limit",
        "6.3",
        ABOVE_THE_LIMIT,
        &[("3fe21f", None)],
    )
}

/// A size update to 2,000, after the limit is lowered to 1,000.
pub fn size_update_above_a_lowered_limit() -> Case<Hpack> {
    blocks_after(
        "size_update_above_a_lowered_limit",
        "6.3",
        ABOVE_THE_LIMIT,
        &[1000],
        &[("3fb10f82", None)],
    )
}

const REQUIRED_UPDATE: &str = "A change in the maximum size of the dynamic table is signaled via a dynamic table size update (see Section 6.3). This dynamic table size update MUST occur at the beginning of the first header block following the change to the dynamic table size.";

// The encoder's duty, of which a block that breaks it is the decoder's
// error.
const REQUIRED_UPDATE_MISSING: &str = "Derived: A change in the maximum size of the dynamic table is signaled via a dynamic table size update (see Section 6.3). This dynamic table size update MUST occur at the beginning of the first header block following the change to the dynamic table size.";

/// A size update to 0, after the limit is lowered to 0, and a field.
pub fn size_update_after_the_limit_is_lowered() -> Case<Hpack> {
    blocks_after(
        "size_update_after_the_limit_is_lowered",
        "4.2",
        REQUIRED_UPDATE,
        &[0],
        &[("2082", Some(&[(":method", "GET")]))],
    )
}

/// A field, after the limit is lowered to 1,000, without the size update.
pub fn field_without_the_required_size_update() -> Case<Hpack> {
    blocks_after(
        "field_without_the_required_size_update",
        "4.2",
        REQUIRED_UPDATE_MISSING,
        &[1000],
        &[("82", None)],
    )
}

/// An empty block, after the limit is lowered to 0, without the size
/// update.
pub fn empty_block_without_the_required_size_update() -> Case<Hpack> {
    blocks_after(
        "empty_block_without_the_required_size_update",
        "4.2",
        REQUIRED_UPDATE_MISSING,
        &[0],
        &[("", None)],
    )
}

const SMALLEST_UPDATE: &str = "In the case that this size is changed more than once in this interval, the smallest maximum table size that occurs in that interval MUST be signaled in a dynamic table size update. The final maximum size is always signaled, resulting in at most two dynamic table size updates.";

// The encoder's duty, of which a block that breaks it is the decoder's
// error.
const SMALLEST_UPDATE_MISSING: &str = "Derived: In the case that this size is changed more than once in this interval, the smallest maximum table size that occurs in that interval MUST be signaled in a dynamic table size update.";

/// The limit lowered to 1,000 and raised to 4,096, then size updates to
/// both, and a field.
pub fn smallest_and_final_size_updates() -> Case<Hpack> {
    blocks_after(
        "smallest_and_final_size_updates",
        "4.2",
        SMALLEST_UPDATE,
        &[1000, 4096],
        &[("3fc9073fe11f82", Some(&[(":method", "GET")]))],
    )
}

/// The limit lowered to 1,000 and raised to 4,096, then a size update to
/// 4,096 alone.
pub fn final_size_update_without_the_smallest() -> Case<Hpack> {
    blocks_after(
        "final_size_update_without_the_smallest",
        "4.2",
        SMALLEST_UPDATE_MISSING,
        &[1000, 4096],
        &[("3fe11f82", None)],
    )
}

/// The limit lowered to 1,000 and then to 2,000, then a size update to
/// 2,000, the last of the limits but not the smallest.
pub fn size_update_to_the_last_lowered_limit_only() -> Case<Hpack> {
    blocks_after(
        "size_update_to_the_last_lowered_limit_only",
        "4.2",
        SMALLEST_UPDATE_MISSING,
        &[1000, 2000],
        &[("3fb10f82", None)],
    )
}

/// The limit raised to 8,192, then a size update to it, and a field.
pub fn size_update_to_a_raised_limit() -> Case<Hpack> {
    blocks_after(
        "size_update_to_a_raised_limit",
        "6.3",
        ABOVE_THE_LIMIT,
        &[8192],
        &[("3fe13f82", Some(&[(":method", "GET")]))],
    )
}

const INTEGER_LIMITS: &str = "Integer encodings that exceed implementation limits -- in value or octet length -- MUST be treated as decoding errors.";

/// An index of more than 64 bits.
pub fn integer_beyond_any_limit() -> Case<Hpack> {
    blocks(
        "integer_beyond_any_limit",
        "5.1",
        INTEGER_LIMITS,
        &[("ffffffffffffffffffffff7f", None)],
    )
}

/// A size update of 2^64 + 31, which a decoder that shifts bits out of a
/// 64-bit integer reads as 31. The model refuses it for its octet length,
/// and any decoder for its value, which exceeds the limit.
pub fn integer_wrapping_past_64_bits() -> Case<Hpack> {
    blocks(
        "integer_wrapping_past_64_bits",
        "5.1",
        INTEGER_LIMITS,
        &[("3f80808080808080808002", None)],
    )
}

const CUT_SHORT: &str = "Derived: An integer representation always finishes at the end of an octet, the first whose most significant bit is unset after a full prefix; a block that ends before it holds no complete representation.";

/// An index whose continuation the block's end cuts short.
pub fn integer_cut_short() -> Case<Hpack> {
    blocks("integer_cut_short", "5.1", CUT_SHORT, &[("ff", None)])
}

/// A size update whose continuation the block's end cuts short.
pub fn size_update_cut_short() -> Case<Hpack> {
    blocks("size_update_cut_short", "5.1", CUT_SHORT, &[("3f", None)])
}

/// A literal's name index whose continuation the block's end cuts short.
pub fn name_index_cut_short() -> Case<Hpack> {
    blocks("name_index_cut_short", "5.1", CUT_SHORT, &[("0f", None)])
}

const STRING_CUT_SHORT: &str = "Derived: A string literal's octets follow its length, which counts them; a block that ends before them holds no complete representation.";

/// A name of 5 octets, of which the block has 1.
pub fn string_beyond_the_block() -> Case<Hpack> {
    blocks(
        "string_beyond_the_block",
        "5.2",
        STRING_CUT_SHORT,
        &[("000561", None)],
    )
}

/// A literal with the name `a`, whose value the block's end leaves out.
pub fn value_cut_short() -> Case<Hpack> {
    blocks(
        "value_cut_short",
        "6.2.2",
        "Derived: A literal header field representation's name is followed by its value, which a block that ends after the name lacks.",
        &[("000161", None)],
    )
}

/// A Huffman-coded name of 32 ones, which hold EOS's code.
pub fn huffman_string_with_eos() -> Case<Hpack> {
    blocks(
        "huffman_string_with_eos",
        "5.2",
        "A Huffman-encoded string literal containing the EOS symbol MUST be treated as a decoding error.",
        &[("0084ffffffff0161", None)],
    )
}

const PADDING_LENGTH: &str =
    "A padding strictly longer than 7 bits MUST be treated as a decoding error.";

/// A Huffman-coded name of `a`, padded with 11 ones.
pub fn huffman_padding_longer_than_7_bits() -> Case<Hpack> {
    blocks(
        "huffman_padding_longer_than_7_bits",
        "5.2",
        PADDING_LENGTH,
        &[("00821fff0161", None)],
    )
}

/// A Huffman-coded name of `00 `, whose codes end at an octet's end,
/// padded with a whole octet of ones.
pub fn huffman_padding_of_a_whole_octet() -> Case<Hpack> {
    blocks(
        "huffman_padding_of_a_whole_octet",
        "5.2",
        PADDING_LENGTH,
        &[("00830014ff0161", None)],
    )
}

/// A Huffman-coded name of `a`, padded with 3 zeros.
pub fn huffman_padding_of_zeros() -> Case<Hpack> {
    blocks(
        "huffman_padding_of_zeros",
        "5.2",
        "A padding not corresponding to the most significant bits of the code for the EOS symbol MUST be treated as a decoding error.",
        &[("0081180161", None)],
    )
}

const RECONSTRUCTED: &str =
    "A decoder processes a header block sequentially to reconstruct the original header list.";

// Appendix C.3's three requests, as lists to encode.
fn requests() -> Vec<Vec<Field>> {
    EXAMPLES[4..7].iter().map(fields).collect()
}

/// Appendix C.3's three requests, encoded in one context.
pub fn encoding_requests() -> Case<Hpack> {
    let lists = requests().into_iter().map(List::new).collect();
    Case::server("encoding_requests")
        .reference(section("3.1"), Level::Must, RECONSTRUCTED)
        .steps(encoding(4096, lists))
}

/// Appendix C.5's three responses, encoded in one context whose table holds
/// 256 octets, as the appendix's does, so that the encoder evicts; then a
/// small field, a field of 337 octets, larger than the whole table, the
/// small field again and the large field again. Adding the large field
/// empties the table and adds nothing (RFC 7541 §4.4), so neither the
/// second small field nor the second large one can refer to an entry.
pub fn encoding_into_a_small_table() -> Case<Hpack> {
    let small = Field::new("x-small", "a");
    let large = Field::new("x-large", "v".repeat(298));
    let mut lists: Vec<List> = EXAMPLES[10..13]
        .iter()
        .map(|example| List::new(fields(example)))
        .collect();
    lists.extend(
        [
            vec![small.clone()],
            vec![large.clone()],
            vec![small],
            vec![large],
        ]
        .map(List::new),
    );
    let steps = std::iter::once(send(Frame::InitialTableSize(256))).chain(encoding(256, lists));
    Case::server("encoding_into_a_small_table")
        .reference(
            section("4.4"),
            Level::Must,
            "An attempt to add an entry larger than the maximum size causes the table to be emptied of all existing entries and results in an empty table.",
        )
        .steps(steps)
}

/// Appendix C.3's three requests, encoded in one context, the limit
/// lowered to 0 and raised to 4,096 again before the second, which needs
/// both size updates, and lowered to 2,000 before the third.
pub fn encoding_requests_as_the_limit_changes() -> Case<Hpack> {
    let limits = [vec![], vec![0, 4096], vec![2000]];
    let lists = requests()
        .into_iter()
        .zip(limits)
        .map(|(fields, limits)| List { limits, fields })
        .collect();
    Case::server("encoding_requests_as_the_limit_changes")
        .reference(section("4.2"), Level::Must, SMALLEST_UPDATE)
        .steps(encoding(4096, lists))
}
