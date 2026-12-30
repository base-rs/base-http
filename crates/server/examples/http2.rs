// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Run with `cargo run --example http2 --features http2` from base-http-server.
//! Serves plain TCP connections, detecting the HTTP/2 preface and otherwise
//! speaking HTTP/1: GET answers with a greeting, and other methods echo the
//! request body. `BASE_HTTP_ADDRESS` sets the address, by default
//! 127.0.0.1:8080, and `--prior-knowledge` serves HTTP/2 only.
#[path = "support/http2_server.rs"]
mod http2_server;

use base_http::{Method, Request, Response, body::BufferedBody, body::ReadableBody};
use base_http_server::{Handler, ServerContext};
use base_scheduler::Cancellation;
use std::convert::Infallible;

struct Demo;

impl<'h> Handler<'h, ServerContext> for Demo {
    type Error = Infallible;
    type Body<B: ReadableBody + 'h> = BufferedBody;

    async fn call<B: ReadableBody + 'h>(
        &self,
        mut request: Request<B>,
        _: &mut ServerContext,
        cancellation: &Cancellation,
    ) -> Result<Response<Self::Body<B>>, Infallible> {
        if request.method == Method::GET || request.method == Method::HEAD {
            return Ok(http2_server::greeting());
        }
        // Echo the request body once it is all read.
        Ok(http2_server::echo(&mut request.body, cancellation).await)
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    http2_server::serve(&Demo)
}
