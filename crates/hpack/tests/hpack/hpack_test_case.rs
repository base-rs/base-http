// Released under the MIT License.
// Copyright, 2014, by Kaoru Maeda.
// Copyright, 2014-2016, by Ilya Grigorik.
// Copyright, 2015, by Tamir Duberstein.
// Copyright, 2016, by Kien Nguyen Trung.
// Copyright, 2018-2026, by Samuel Williams.

//! hpack-test-case's raw stories 00, 01, 03 and 15, as `protocol-hpack`'s `test/protocol/hpack/external.rb` encodes them: each with every encoder configuration, decoded again by this decoder and by `fluke-hpack`. The conformance suite, `tests/hpack/conformance.rs`, decodes every implementation's stories and encodes the raw ones with the default configuration.

use super::support;

use base_conformance::CorpusFile;
use base_http_hpack::{
    Decoder, DecoderOptions, Encoder, EncoderOptions, HuffmanUse, Indexing, TableUse,
};
use base_http_hpack_conformance::hpack_test_case::FILES;
use serde_json::Value;
use support::*;

// A raw story's header lists.
fn lists(file: &CorpusFile) -> Vec<Vec<Field>> {
    let story: Value = serde_json::from_str(file.contents).unwrap();
    story["cases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|case| {
            case["headers"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|header| {
                    header
                        .as_object()
                        .unwrap()
                        .iter()
                        .map(|(name, value)| field(name, value.as_str().unwrap()))
                })
                .collect()
        })
        .collect()
}

/// Encodes a raw story with one configuration, decoding every block with this decoder and with `fluke-hpack`.
fn encode_story(
    file: &CorpusFile,
    tables: TableUse,
    huffman: HuffmanUse,
    table_size_limit: usize,
) -> usize {
    let mut encoder = Encoder::new(EncoderOptions {
        table_size_limit,
        huffman,
        tables,
        ..EncoderOptions::default()
    });
    let mut decoder = Decoder::new(DecoderOptions {
        section_size_limit: usize::MAX,
        field_count_limit: usize::MAX,
        ..DecoderOptions::default()
    });
    let mut oracle = fluke_hpack::Decoder::new();
    let mut bytes = 0;
    for (seqno, headers) in lists(file).iter().enumerate() {
        let context = format!(
            "{} case {seqno} with {tables:?}, {huffman:?} and {table_size_limit}",
            file.path
        );
        let block = encode(&mut encoder, headers, Indexing::Incremental);
        assert_eq!(&decode(&mut decoder, &block).unwrap(), headers, "{context}");
        assert_eq!(
            table(decoder.table().iter()),
            table(encoder.table().iter()),
            "{context}"
        );
        let oracle_fields: Vec<Field> = oracle
            .decode(&block)
            .unwrap_or_else(|error| panic!("{context}: {error:?}"));
        assert_eq!(&oracle_fields, headers, "{context}");
        bytes += block.len();
    }
    bytes
}

#[test]
fn encodes_raw_stories_with_every_configuration() {
    // Four stories keep the 18 configurations quick; the suite encodes
    // every story with the default one.
    let raw = FILES.iter().filter(|file| {
        ["00", "01", "03", "15"]
            .iter()
            .any(|number| file.path == format!("raw-data/story_{number}.json"))
    });
    let mut count = 0;
    for file in raw {
        for tables in [TableUse::None, TableUse::Static, TableUse::All] {
            let mut sizes = Vec::new();
            for huffman in [HuffmanUse::Never, HuffmanUse::Always, HuffmanUse::Shorter] {
                for table_size_limit in [4096, 512] {
                    sizes.push(encode_story(file, tables, huffman, table_size_limit));
                }
            }
            // Choosing the shorter string is never longer than either fixed choice.
            assert!(
                sizes[4] <= sizes[0] && sizes[4] <= sizes[2],
                "{} {tables:?} {sizes:?}",
                file.path
            );
        }
        count += 1;
    }
    assert_eq!(count, 4);
}
