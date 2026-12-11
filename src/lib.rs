// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

#![doc = include_str!("../readme.md")]
// Unsafe code is allowed only in the body frame's module, `body::frame`.
#![deny(unsafe_code)]

pub mod body;
pub mod fields;
pub mod handler;
pub mod headers;
pub mod interim;
pub mod method;
pub mod peer;
pub mod protocol;
pub mod request;
pub mod response;
pub mod status;
pub mod target;
pub mod version;

mod future;
mod syntax;

pub use fields::{Field, FieldError, Fields};
pub use handler::{
    ClientContext, Handler, HandlerContext, RequestOptions, ServerContext, call_send,
};
pub use headers::HttpHeaders;
pub use interim::{
    InterimError, InterimHandler, InterimRelay, InterimRelayError, InterimResponses, InterimSender,
};
pub use method::Method;
pub use peer::Peer;
pub use protocol::Protocol;
pub use request::{Request, RequestMetadata};
pub use response::{Response, ResponseMetadata};
pub use status::Status;
pub use target::{Authority, Path, Scheme};
pub use version::Version;
