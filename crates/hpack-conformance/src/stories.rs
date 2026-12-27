// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! hpack-test-case's stories as cases, as its readme, at the vendored
//! revision, defines them:
//!
//! > Each json in story-#{n}.json is story case and shares compression
//! > context. […] header_table_size: the header table size sent in
//! > SETTINGS_HEADER_TABLE_SIZE and ACKed just before this case. […] If
//! > omitted, the default value, 4,096, is used.
//! >
//! > To test the decoder implementation, for each story file, for each case
//! > in `cases` in the order they appear, decode compressed header block in
//! > `wire` and verify the result against the header set in `headers`.
//! >
//! > To test the encoder implementation, generate json story files by
//! > encoding header sets in `headers`. Using json files in `raw-data` is
//! > handy. Then use your decoder to verify that it can successfully decode
//! > the compressed header block.
//!
//! So an implementation's encoded story is decoded, block by block, each
//! `header_table_size` acknowledged as a limit just before its block; and a
//! `raw-data` story, the lists alone, is encoded by the encoder under test,
//! and its blocks decoded by the suite's model.

use crate::{Field, Frame, Hpack, List, Pattern, encoding, rfc7541::hex};
use base_conformance::{Case, CorpusFile, Level, Origin, Section, Step, expect, send};
use serde_json::Value;

/// The limit on the dynamic table's size that a story assumes before its
/// first `header_table_size`, as HTTP/2's initial setting is.
pub const DEFAULT_TABLE_SIZE: usize = 4096;

/// One story of a corpus file, by its path.
pub fn story(file: CorpusFile) -> Case<Hpack> {
    let story: Value = serde_json::from_str(file.contents).expect("a story is JSON");
    let cases = story["cases"].as_array().expect("a story has cases");
    let path = file.path.strip_suffix(".json").unwrap_or(file.path);
    let case = Case::server(file.identifier).origin(Origin::upstream("hpack-test-case", path));
    if path.starts_with("raw-data/") {
        let lists = cases.iter().map(|case| List::new(fields(case))).collect();
        return case
            .reference(
                Section::new("RFC 7541", "3.1"),
                Level::Must,
                "A decoder processes a header block sequentially to reconstruct the original header list.",
            )
            .steps(encoding(DEFAULT_TABLE_SIZE, lists));
    }
    let steps = cases.iter().flat_map(|case| {
        // swift-nio's stories write `null` for an unchanged size.
        let limit = case["header_table_size"]
            .as_u64()
            .map(|size| send(Frame::TableSizeLimit(size as usize)));
        let wire = case["wire"]
            .as_str()
            .expect("an encoded story's case has its wire");
        let decoded: [Step<Hpack>; 2] = [
            send(Frame::Block(hex(wire))),
            expect(Pattern::Decodes(fields(case))),
        ];
        limit.into_iter().chain(decoded)
    });
    case.reference(
        Section::new("RFC 7541", "2.2"),
        Level::Must,
        "To decompress header blocks, a decoder only needs to maintain a dynamic table (see Section 2.3.2) as a decoding context.",
    )
    .steps(steps.collect::<Vec<_>>())
}

// A story case's header list: objects of one name and its value each.
fn fields(case: &Value) -> Vec<Field> {
    case["headers"]
        .as_array()
        .expect("a case has headers")
        .iter()
        .flat_map(|header| header.as_object().expect("a header is an object"))
        .map(|(name, value)| {
            Field::new(name.as_str(), value.as_str().expect("a value is a string"))
        })
        .collect()
}
