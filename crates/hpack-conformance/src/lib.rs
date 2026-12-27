// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! An HPACK conformance suite: the cases of [RFC 7541](https://www.rfc-editor.org/rfc/rfc7541.html)
//! and the whole of [hpack-test-case](https://github.com/http2jp/hpack-test-case),
//! run against an HPACK decoder and encoder in process, with the suite's own
//! reference decoder.
//!
//! An implementation runs the suite from its own tests, with an
//! [`Exchange`](base_conformance::Exchange) that hands each [`Frame`] to its
//! codec and returns what it made of it as an [`Observation`]:
//!
//! ```text
//! fn run(case: CaseRun<Hpack>) -> Completed<Hpack> {
//!     case.run(&mut Codec::new())
//! }
//!
//! base_http_hpack_conformance::tests! { run: run }
//! ```
//!
//! A decoding case sends header blocks and expects each one's header list,
//! or a decoding error; an encoding case sends header lists and expects
//! blocks that the suite's model decodes, in one context, to those lists,
//! applying each limit acknowledged between them.

// The suite's macros reach the scaffolding through the suite, as
// `$crate::__base_conformance`.
#[doc(hidden)]
pub use base_conformance as __base_conformance;

pub mod hpack_test_case;
pub mod model;
pub mod rfc7541;
pub mod stories;

use base_conformance::{
    Captures, Event, NoFeature, Pattern as PatternTrait, Progress, Reason, Role, Step, expect, send,
};
use std::fmt;
use std::time::Duration;

/// The HPACK protocol, as the suite's cases speak it to a codec.
#[derive(Debug)]
pub enum Hpack {}

impl base_conformance::Protocol for Hpack {
    const NAME: &'static str = "hpack";
    // A codec answers at once, in process.
    const TIMEOUT: Duration = Duration::from_secs(1);
    type Feature = NoFeature;
    type Handshake = ();
    type Frame = Frame;
    type Observation = Observation;
    type Report = ();
    type Pattern = Pattern;

    // A codec has no connection to open.
    fn handshake(_: &(), _: Role, _: &[NoFeature]) -> Vec<Step<Self>> {
        Vec::new()
    }
}

/// A header field: a name and a value, each a sequence of octets (RFC 7541 §1.3).
#[derive(Clone, PartialEq, Eq)]
pub struct Field {
    pub name: Vec<u8>,
    pub value: Vec<u8>,
}

impl Field {
    pub fn new(name: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }
}

impl fmt::Debug for Field {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, formatter)
    }
}

impl fmt::Display for Field {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}: {}",
            self.name.escape_ascii(),
            self.value.escape_ascii()
        )
    }
}

/// What the test peer hands the codec under test.
#[derive(Debug)]
pub enum Frame {
    /// The dynamic table's initial maximum size and limit, as both ends
    /// agreed before any block, in place of HTTP/2's 4,096: sent before the
    /// first block, it starts the codec's contexts afresh.
    InitialTableSize(usize),
    /// The limit on the dynamic table's size that `SETTINGS_HEADER_TABLE_SIZE`
    /// sets, acknowledged before the next block: the decoder's limit, and
    /// the encoder's.
    TableSizeLimit(usize),
    /// A header block, for the decoder under test to decode.
    Block(Vec<u8>),
    /// A header list, for the encoder under test to encode as one block.
    Fields(Vec<Field>),
}

/// What the codec under test made of a frame.
#[derive(Debug)]
pub enum Observation {
    /// The decoder decoded a block to this header list.
    Decoded(Vec<Field>),
    /// The decoder refused a block as a decoding error, described.
    Failed(String),
    /// The encoder encoded a header list as this block.
    Encoded(Vec<u8>),
}

/// What a case expects of the codec under test.
#[derive(Debug)]
pub enum Pattern {
    /// The block decodes to this header list.
    Decodes(Vec<Field>),
    /// The block is a decoding error.
    Fails,
    /// The encoder's blocks, one for each list, decode in order, by the
    /// suite's model in one context whose limit starts at `limit`, to these
    /// lists, each after the limits acknowledged before it.
    Encodes { limit: usize, lists: Vec<List> },
}

/// A header list to encode, and the limits acknowledged, in order, before
/// it is.
#[derive(Clone, Debug)]
pub struct List {
    pub limits: Vec<usize>,
    pub fields: Vec<Field>,
}

impl List {
    /// A list encoded with the limit unchanged.
    pub fn new(fields: Vec<Field>) -> Self {
        Self {
            limits: Vec::new(),
            fields,
        }
    }
}

/// The steps of an encoding case: each list's limits and the list, sent,
/// then blocks expected that decode to the lists, in a context whose limit
/// starts at `limit`.
///
/// # Panics
///
/// Without a list, which would leave nothing to expect.
pub fn encoding(limit: usize, lists: Vec<List>) -> Vec<Step<Hpack>> {
    assert!(!lists.is_empty(), "an encoding case has a list");
    let mut steps: Vec<Step<Hpack>> = Vec::new();
    for list in &lists {
        steps.extend(
            list.limits
                .iter()
                .map(|&limit| send(Frame::TableSizeLimit(limit))),
        );
        steps.push(send(Frame::Fields(list.fields.clone())));
    }
    steps.push(expect(Pattern::Encodes { limit, lists }));
    steps
}

impl fmt::Display for Pattern {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Decodes(fields) => write!(formatter, "the header list {fields:?}"),
            Self::Fails => formatter.write_str("a decoding error"),
            Self::Encodes { lists, .. } => write!(
                formatter,
                "{} blocks that decode to the header lists encoded",
                lists.len()
            ),
        }
    }
}

/// What a [`Pattern::Encodes`] remembers while it waits: the model's
/// context and the blocks it has decoded.
#[derive(Default)]
pub struct Encoding {
    model: Option<model::Decoder>,
    count: usize,
}

impl PatternTrait<Hpack> for Pattern {
    type State = Encoding;

    fn observe(&self, state: &mut Encoding, event: &Event<Hpack>, _: &Captures) -> Progress {
        let mismatched = |observed: &dyn fmt::Debug| {
            Progress::Mismatched(
                Reason::new(self.to_string()).with_observed(format!("{observed:?}")),
            )
        };
        let Event::Observed(observation) = event else {
            return mismatched(event);
        };
        match (self, observation) {
            (Self::Decodes(expected), Observation::Decoded(fields)) if fields == expected => {
                Progress::Matched(None)
            }
            (Self::Fails, Observation::Failed(_)) => Progress::Matched(None),
            (Self::Encodes { limit, lists }, Observation::Encoded(block)) => {
                let model = state
                    .model
                    .get_or_insert_with(|| model::Decoder::new(*limit));
                let List {
                    limits,
                    fields: expected,
                } = &lists[state.count];
                for &limit in limits {
                    model.set_limit(limit);
                }
                let reason =
                    || Reason::new(format!("block {} decodes to {expected:?}", state.count));
                match model.decode(block) {
                    Ok(fields) if &fields == expected => {
                        state.count += 1;
                        if state.count == lists.len() {
                            Progress::Matched(None)
                        } else {
                            Progress::Pending
                        }
                    }
                    Ok(fields) => {
                        Progress::Mismatched(reason().with_observed(format!("{fields:?}")))
                    }
                    Err(error) => Progress::Mismatched(
                        reason().with_observed(format!("{error}, in {}", block.escape_ascii())),
                    ),
                }
            }
            (_, observation) => mismatched(observation),
        }
    }

    fn missing(&self, state: &Encoding) -> Option<Reason> {
        match self {
            Self::Encodes { lists, .. } => {
                let mut missing =
                    Reason::new(format!("{} of {} blocks encoded", state.count, lists.len()));
                // A pattern built without lists has no next one to name.
                if let Some(next) = lists.get(state.count) {
                    missing = missing.with_expected(format!("a block for {:?}", next.fields));
                }
                Some(missing)
            }
            _ => None,
        }
    }
}

// The suite's case list, its sections in order: RFC 7541's, then
// hpack-test-case's, which its generated macro appends.
#[doc(hidden)]
#[macro_export]
macro_rules! __hpack_cases {
    ($($mode:tt)*) => {
        $crate::__hpack_test_case_corpus! { ($crate::__base_conformance::expand_cases) ($($mode)*) protocol: $crate::Hpack;
            rfc7541 {
                literal_field_with_indexing => $crate::rfc7541::example("literal_field_with_indexing", 0),
                literal_field_without_indexing => $crate::rfc7541::example("literal_field_without_indexing", 1),
                literal_field_never_indexed => $crate::rfc7541::example("literal_field_never_indexed", 2),
                indexed_field => $crate::rfc7541::example("indexed_field", 3),
                requests_without_huffman_coding => $crate::rfc7541::examples("requests_without_huffman_coding", 4, None),
                requests_with_huffman_coding => $crate::rfc7541::examples("requests_with_huffman_coding", 7, None),
                responses_without_huffman_coding => $crate::rfc7541::examples("responses_without_huffman_coding", 10, Some(256)),
                responses_with_huffman_coding => $crate::rfc7541::examples("responses_with_huffman_coding", 13, Some(256)),
                index_0 => $crate::rfc7541::index_0(),
                index_beyond_both_tables => $crate::rfc7541::index_beyond_both_tables(),
                name_index_beyond_both_tables => $crate::rfc7541::name_index_beyond_both_tables(),
                never_indexed_field_with_an_indexed_name => $crate::rfc7541::never_indexed_field_with_an_indexed_name(),
                entry_larger_than_the_table => $crate::rfc7541::entry_larger_than_the_table(),
                eviction_of_the_oldest_entries => $crate::rfc7541::eviction_of_the_oldest_entries(),
                two_size_updates_at_the_start => $crate::rfc7541::two_size_updates_at_the_start(),
                size_update_after_a_field => $crate::rfc7541::size_update_after_a_field(),
                size_update_above_the_limit => $crate::rfc7541::size_update_above_the_limit(),
                size_update_above_a_lowered_limit => $crate::rfc7541::size_update_above_a_lowered_limit(),
                size_update_after_the_limit_is_lowered => $crate::rfc7541::size_update_after_the_limit_is_lowered(),
                field_without_the_required_size_update => $crate::rfc7541::field_without_the_required_size_update(),
                empty_block_without_the_required_size_update => $crate::rfc7541::empty_block_without_the_required_size_update(),
                smallest_and_final_size_updates => $crate::rfc7541::smallest_and_final_size_updates(),
                final_size_update_without_the_smallest => $crate::rfc7541::final_size_update_without_the_smallest(),
                size_update_to_the_last_lowered_limit_only => $crate::rfc7541::size_update_to_the_last_lowered_limit_only(),
                size_update_to_a_raised_limit => $crate::rfc7541::size_update_to_a_raised_limit(),
                size_update_cut_short => $crate::rfc7541::size_update_cut_short(),
                integer_beyond_any_limit => $crate::rfc7541::integer_beyond_any_limit(),
                integer_wrapping_past_64_bits => $crate::rfc7541::integer_wrapping_past_64_bits(),
                integer_cut_short => $crate::rfc7541::integer_cut_short(),
                name_index_cut_short => $crate::rfc7541::name_index_cut_short(),
                string_beyond_the_block => $crate::rfc7541::string_beyond_the_block(),
                value_cut_short => $crate::rfc7541::value_cut_short(),
                huffman_string_with_eos => $crate::rfc7541::huffman_string_with_eos(),
                huffman_padding_longer_than_7_bits => $crate::rfc7541::huffman_padding_longer_than_7_bits(),
                huffman_padding_of_a_whole_octet => $crate::rfc7541::huffman_padding_of_a_whole_octet(),
                huffman_padding_of_zeros => $crate::rfc7541::huffman_padding_of_zeros(),
                encoding_requests => $crate::rfc7541::encoding_requests(),
                encoding_requests_as_the_limit_changes => $crate::rfc7541::encoding_requests_as_the_limit_changes(),
                encoding_into_a_small_table => $crate::rfc7541::encoding_into_a_small_table(),
            }
        }
    };
}

/// Generates a test for each case, run by `run`, a function from
/// [`CaseRun<Hpack>`](base_conformance::CaseRun) to
/// [`Completed<Hpack>`](base_conformance::Completed) that runs the case
/// against a fresh codec. `expect` lists the cases the codec is known not to
/// pass, each `non_strict("reason")` or `failing("reason")`.
#[macro_export]
macro_rules! tests {
    (run: $($run:tt)::+ $(, expect: { $($expect:tt)* })? $(,)?) => {
        $crate::__hpack_cases! { tests { run: $($run)::+, features: [], expect: { $($($expect)*)? } } }
    };
}

/// Every case, in order.
pub fn cases() -> Vec<base_conformance::Case<Hpack>> {
    __hpack_cases!(list)
}
