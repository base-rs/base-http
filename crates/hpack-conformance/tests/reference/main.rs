// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Self-tests of the suite: every case against the reference codec, whose
//! decoder is the suite's model, so that RFC 7541's examples and every
//! implementation's stories check the model; each decoding error case
//! refused for the reason its requirement gives; and every case against
//! codecs that each break one requirement, which only that requirement's
//! cases may fail.

mod implementation;

use base_conformance::{Case, CaseRun, Protocol, Role, VerdictKind};
use base_http_hpack_conformance::{Hpack, cases};
use implementation::{Codec, Faults};
use std::collections::HashMap;

// Each case's identifier and verdict, for a codec with `faults`.
fn verdicts(faults: Faults) -> Vec<(String, VerdictKind)> {
    cases()
        .into_iter()
        .map(|case| {
            let identifier = case.identifier().to_owned();
            let outcome = CaseRun::new(case, Vec::new())
                .run(&mut Codec::new(faults))
                .into_outcome();
            (identifier, outcome.verdict.kind())
        })
        .collect()
}

// The cases that fail, for a codec with `faults`.
fn failing(faults: Faults) -> Vec<String> {
    verdicts(faults)
        .into_iter()
        .filter(|(_, verdict)| *verdict != VerdictKind::Pass)
        .map(|(identifier, verdict)| {
            assert_eq!(verdict, VerdictKind::Fail, "{identifier}");
            identifier
        })
        .collect()
}

// The cases whose blocks are decoding errors, in the suite's order, each
// with the reason the model refuses its block for, which ties the case to
// its requirement.
const DECODING_ERRORS: [(&str, &str); 25] = [
    ("index_0", "index 0"),
    ("index_beyond_both_tables", "an index beyond both tables"),
    (
        "name_index_beyond_both_tables",
        "an index beyond both tables",
    ),
    (
        "never_indexed_field_with_an_indexed_name",
        "an index beyond both tables",
    ),
    ("entry_larger_than_the_table", "an index beyond both tables"),
    (
        "eviction_of_the_oldest_entries",
        "an index beyond both tables",
    ),
    (
        "two_size_updates_at_the_start",
        "an index beyond both tables",
    ),
    (
        "size_update_after_a_field",
        "a dynamic table size update after a header field",
    ),
    (
        "size_update_above_the_limit",
        "a dynamic table size update above the limit",
    ),
    (
        "size_update_above_a_lowered_limit",
        "a dynamic table size update above the limit",
    ),
    (
        "field_without_the_required_size_update",
        "a block without the size update its lowered limit requires",
    ),
    (
        "empty_block_without_the_required_size_update",
        "a block without the size update its lowered limit requires",
    ),
    (
        "final_size_update_without_the_smallest",
        "a dynamic table size update above the smallest limit since the last block",
    ),
    (
        "size_update_to_the_last_lowered_limit_only",
        "a dynamic table size update above the smallest limit since the last block",
    ),
    ("size_update_cut_short", "a representation cut short"),
    (
        "integer_beyond_any_limit",
        "an integer beyond the model's limit",
    ),
    (
        "integer_wrapping_past_64_bits",
        "an integer beyond the model's limit",
    ),
    ("integer_cut_short", "a representation cut short"),
    ("name_index_cut_short", "a representation cut short"),
    ("string_beyond_the_block", "a string beyond the block"),
    ("value_cut_short", "a representation cut short"),
    ("huffman_string_with_eos", "EOS within a string"),
    (
        "huffman_padding_longer_than_7_bits",
        "Huffman padding longer than 7 bits",
    ),
    (
        "huffman_padding_of_a_whole_octet",
        "Huffman padding longer than 7 bits",
    ),
    (
        "huffman_padding_of_zeros",
        "Huffman padding other than EOS's prefix",
    ),
];

fn is_encoding(identifier: &str) -> bool {
    identifier.starts_with("encoding_") || identifier.starts_with("raw_data_")
}

#[test]
fn the_suite_has_rfc_7541s_cases_and_every_story() {
    let identifiers: Vec<String> = cases()
        .iter()
        .map(|case| case.identifier().to_owned())
        .collect();
    let mut unique = identifiers.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), identifiers.len());
    assert_eq!(identifiers.len(), 39 + 478);
    assert_eq!(identifiers.iter().filter(|id| is_encoding(id)).count(), 35);
}

#[test]
fn a_codec_has_no_connection_to_open() {
    assert!(Hpack::handshake(&(), Role::Server, &[]).is_empty());
}

#[test]
fn the_reference_passes_every_case() {
    assert_eq!(failing(Faults::default()), Vec::<String>::new());
}

#[test]
fn each_decoding_error_is_refused_for_its_requirements_reason() {
    let mut all: HashMap<String, Case<Hpack>> = cases()
        .into_iter()
        .map(|case| (case.identifier().to_owned(), case))
        .collect();
    for (identifier, reason) in DECODING_ERRORS {
        let case = all.remove(identifier).expect("the case exists");
        let mut codec = Codec::new(Faults::default());
        let outcome = CaseRun::new(case, Vec::new())
            .run(&mut codec)
            .into_outcome();
        assert_eq!(outcome.verdict.kind(), VerdictKind::Pass, "{identifier}");
        assert_eq!(codec.failures(), [reason], "{identifier}");
    }
}

#[test]
fn a_lenient_decoder_fails_exactly_the_decoding_errors() {
    let faults = Faults {
        lenient: true,
        ..Faults::default()
    };
    let expected: Vec<&str> = DECODING_ERRORS
        .iter()
        .map(|(identifier, _)| *identifier)
        .collect();
    assert_eq!(failing(faults), expected);
}

#[test]
fn a_decoder_that_ignores_limits_fails_the_cases_that_change_them() {
    let faults = Faults {
        ignores_limits: true,
        ..Faults::default()
    };
    assert_eq!(
        failing(faults),
        [
            "size_update_above_a_lowered_limit",
            "field_without_the_required_size_update",
            "empty_block_without_the_required_size_update",
            "final_size_update_without_the_smallest",
            "size_update_to_the_last_lowered_limit_only",
            "size_update_to_a_raised_limit",
        ]
    );
}

#[test]
fn a_decoder_that_clamps_limits_fails_the_case_that_raises_one() {
    let faults = Faults {
        clamps_limits: true,
        ..Faults::default()
    };
    assert_eq!(failing(faults), ["size_update_to_a_raised_limit"]);
}

#[test]
fn a_decoder_that_forgets_its_table_fails_the_stories_that_use_it() {
    let faults = Faults {
        forgetful: true,
        ..Faults::default()
    };
    let failing = failing(faults);
    // Most stories of the encoders that use the dynamic table.
    assert!(failing.len() > 250, "{}", failing.len());
    for identifier in [
        "requests_without_huffman_coding",
        "requests_with_huffman_coding",
        "responses_without_huffman_coding",
        "responses_with_huffman_coding",
        "eviction_of_the_oldest_entries",
        "nghttp2_story_01",
    ] {
        assert!(failing.iter().any(|id| id == identifier), "{identifier}");
    }
    // Neither single representations, nor stories encoded with the static
    // table only, nor encoding, depend on the decoder's table.
    for identifier in &failing {
        assert!(
            !identifier.starts_with("literal_")
                && !identifier.contains("haskell_http2_static")
                && !is_encoding(identifier),
            "{identifier}"
        );
    }
}

#[test]
fn an_encoder_that_drops_a_field_or_refers_to_missing_entries_fails_every_encoding_case() {
    for faults in [
        Faults {
            drops_last_field: true,
            ..Faults::default()
        },
        Faults {
            refers_to_missing_entries: true,
            ..Faults::default()
        },
    ] {
        let failing = failing(faults);
        assert_eq!(failing.len(), 35, "{faults:?}");
        assert!(failing.iter().all(|id| is_encoding(id)), "{faults:?}");
    }
}

#[test]
fn an_encoder_that_skips_size_updates_fails_the_case_that_changes_the_limit() {
    let faults = Faults {
        skips_size_updates: true,
        ..Faults::default()
    };
    assert_eq!(failing(faults), ["encoding_requests_as_the_limit_changes"]);
}

#[test]
fn an_encoder_that_keeps_its_entries_past_an_oversized_one_fails_the_small_table_case() {
    let faults = Faults {
        keeps_entries_past_an_oversized_entry: true,
        ..Faults::default()
    };
    assert_eq!(failing(faults), ["encoding_into_a_small_table"]);
}

#[test]
fn an_encoder_that_sends_only_the_final_size_update_fails_the_case_that_needs_both() {
    let faults = Faults {
        only_final_update: true,
        ..Faults::default()
    };
    assert_eq!(failing(faults), ["encoding_requests_as_the_limit_changes"]);
}

#[test]
fn a_codec_that_answers_nothing_or_closes_fails_every_case() {
    for faults in [
        Faults {
            silent: true,
            ..Faults::default()
        },
        Faults {
            hangs_up: true,
            ..Faults::default()
        },
    ] {
        assert_eq!(failing(faults).len(), cases().len(), "{faults:?}");
    }
}

#[test]
fn an_encoding_pattern_without_lists_reports_no_next_list() {
    let case = Case::server("encodes_nothing")
        .reference(
            base_conformance::Section::new("RFC 7541", "3.1"),
            base_conformance::Level::Must,
            "A decoder processes a header block sequentially to reconstruct the original header list.",
        )
        .steps([base_conformance::expect(
        base_http_hpack_conformance::Pattern::Encodes {
            limit: 4096,
            lists: Vec::new(),
        },
    )]);
    let faults = Faults {
        silent: true,
        ..Faults::default()
    };
    let outcome = CaseRun::new(case, Vec::new())
        .run(&mut Codec::new(faults))
        .into_outcome();
    assert_eq!(outcome.verdict.kind(), VerdictKind::Fail);
    let reason = outcome.verdict.reason().expect("a failure has a reason");
    let reason = reason.to_string();
    assert!(reason.contains("0 of 0 blocks encoded"), "{reason}");
    assert!(!reason.contains("a block for"), "{reason}");
}
