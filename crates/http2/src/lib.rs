// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! HTTP/2 ([RFC 9113](https://www.rfc-editor.org/rfc/rfc9113.html)) for Base. The [`frame`] module reads and writes frames, and a [`Connection`] keeps one connection's state, flow control and header compression; neither performs I/O.
#![doc = include_str!("../readme.md")]
#![forbid(unsafe_code)]

mod bucket;
pub mod connection;
pub mod driver;
mod encode;
mod error;
pub mod frame;
mod options;
mod output;
mod section;
mod stream_map;

pub use connection::{Connection, Event, Role, SendError};
pub use driver::{Answer, Driver, Error, Incoming, IncomingBody, StreamOutput};
pub use error::{ConnectionError, ErrorCode};
pub use options::{Budget, Options};
