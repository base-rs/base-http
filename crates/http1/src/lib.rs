// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! HTTP/1 framing over independently owned scheduler I/O lanes.
//! No runtime, tasks or transport ownership are hidden inside this crate.
#![doc = include_str!("../readme.md")]
#![forbid(unsafe_code)]

mod client;
mod error;
mod input;
mod lent;
#[cfg(any(test, fuzzing))]
mod oracle;
mod output;
mod parse;
mod wire;

pub use client::{RequestWriter, ResponseReader};
pub use error::Error;
pub use input::{DetachedBody, Exchange, IncomingBody, RequestReader};
pub use lent::{LentBody, LentInput};
pub use output::{InterimWriter, ResponseWriter, SwitchedOutput};

/// Compare the request head parser with the previous httparse pipeline,
/// panicking when they disagree. Only fuzz targets build this.
#[cfg(fuzzing)]
#[doc(hidden)]
pub fn fuzz_request_head(bytes: &[u8]) {
    oracle::compare(bytes, 8);
}

/// Compare the response head parser with the previous httparse pipeline.
#[cfg(fuzzing)]
#[doc(hidden)]
pub fn fuzz_response_head(bytes: &[u8]) {
    oracle::compare_response(bytes, 8);
}

/// Compare the trailer section parser with the previous line reader.
#[cfg(fuzzing)]
#[doc(hidden)]
pub fn fuzz_trailers(bytes: &[u8]) {
    oracle::compare_trailers(bytes, 8);
}

/// Bounds apply before allocating or accepting an entire wire section.
#[derive(Clone, Debug)]
pub struct Options {
    pub head_size_limit: usize,
    /// The most fields accepted in one section: a request head, a response head
    /// or a trailer section. Every field line counts, including Host, framing
    /// and connection fields. Defaults to 1,024. The parser counts down as it
    /// scans and allocates nothing in proportion to this limit, so a high limit
    /// costs nothing up front; it bounds the per-field work that
    /// `head_size_limit` alone would not, since 32 KiB of tiny fields could hold
    /// thousands of them.
    pub field_count_limit: usize,
    pub chunk_line_length_limit: usize,
    pub read_size: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            head_size_limit: 32 * 1024,
            field_count_limit: 1024,
            chunk_line_length_limit: 4096,
            read_size: 16 * 1024,
        }
    }
}

impl Options {
    pub fn validate(&self) -> Result<(), Error> {
        if self.head_size_limit < 4
            || self.field_count_limit == 0
            || self.chunk_line_length_limit < 2
            || self.read_size == 0
        {
            return Err(Error::Invalid("invalid HTTP/1 limits"));
        }
        Ok(())
    }
}
