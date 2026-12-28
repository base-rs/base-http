// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! WebSocket ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html)) over Base HTTP bodies. The [`wire`] module is the protocol without I/O: a frame decoder and encoder that any I/O model can drive. The [`session`] module reads Base HTTP bodies into the decoder.
#![doc = include_str!("../readme.md")]
// One function makes a `&str` of text the decoder checked as it arrived,
// without checking it twice; nothing else in the library is unsafe, and the
// oracle, built only for tests and fuzzing, allows it once more, to leak a
// read on purpose.
#![deny(unsafe_code)]

#[cfg(feature = "client")]
pub mod client;
mod duplex;
pub mod server;
pub mod session;
mod websocket;
pub mod wire;

pub use duplex::{Reader, Sender};
pub use websocket::{Error, Options, WebSocket};

#[cfg(any(test, fuzzing))]
mod oracle;

/// Compare the decoder with tungstenite on input the fuzzer chose, panicking
/// when they disagree. Only fuzz targets build this.
#[cfg(fuzzing)]
#[doc(hidden)]
pub fn fuzz_decode(input: &[u8]) {
    oracle::fuzz(input);
}

/// Feed the decoder from bodies that misbehave as the fuzzer chose, panicking
/// when text it offers is not UTF-8 or it panics. Only fuzz targets build
/// this.
#[cfg(fuzzing)]
#[doc(hidden)]
pub fn fuzz_hostile(input: &[u8]) {
    oracle::hostile(input);
}
