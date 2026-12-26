// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_http::{
    Request, Response, Status,
    body::{BufferedBody, ReadableBody},
};
use base_http_server::{Handler, ServerContext};
use base_scheduler::Cancellation;
use std::io;

// Shared with the `closing` target.
#[path = "../support/mod.rs"]
mod shared;

pub use shared::*;

pub struct Hello;
impl<'h> Handler<'h, ServerContext> for Hello {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        _: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, io::Error> {
        Ok(Response::new(
            Status::OK,
            BufferedBody::from(b"hello".to_vec()),
        ))
    }
}
