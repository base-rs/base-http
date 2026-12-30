// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The server h2spec runs against: run with `cargo run --release --example
//! h2spec --features http2 -- --prior-knowledge` from base-http-server, then
//! `h2spec -h 127.0.0.1 -p 8080`. It answers as the `http2` example does, but
//! only once it has read each request's body to its end. The `http2` example
//! answers a GET or HEAD at once, and the server then resets the rest of its
//! body with NO_ERROR (RFC 9113 §8.1) and ignores the stream's late frames
//! (§5.1); h2spec's cases that send frames after such a request's HEADERS
//! would then pass or fail by whether those frames come before the answer.
//! Reading first keeps the stream open for them, so that the protocol decides
//! each case.
#[path = "support/http2_server.rs"]
mod http2_server;

use base_http::{Method, Request, Response, body::BufferedBody, body::ReadableBody};
use base_http_server::{Handler, ServerContext};
use base_scheduler::Cancellation;
use std::convert::Infallible;

struct ReadFirst;

impl<'h> Handler<'h, ServerContext> for ReadFirst {
    type Error = Infallible;
    type Body<B: ReadableBody + 'h> = BufferedBody;

    async fn call<B: ReadableBody + 'h>(
        &self,
        mut request: Request<B>,
        _: &mut ServerContext,
        cancellation: &Cancellation,
    ) -> Result<Response<Self::Body<B>>, Infallible> {
        let echo = http2_server::echo(&mut request.body, cancellation).await;
        if request.method == Method::GET || request.method == Method::HEAD {
            return Ok(http2_server::greeting());
        }
        Ok(echo)
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    http2_server::serve(&ReadFirst)
}
