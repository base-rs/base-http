// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Run with `cargo run --example http2 --features http2` from base-http-server.
//! Serves plain TCP connections, detecting the HTTP/2 preface and otherwise
//! speaking HTTP/1: GET answers with a greeting, and other methods echo the
//! request body. `BASE_HTTP_ADDRESS` sets the address, by default
//! 127.0.0.1:8080, and `--prior-knowledge` serves HTTP/2 only.
use base_http::{
    Method, Request, Response, Status,
    body::{BufferList, BufferedBody, ReadableBody},
};
use base_http_protocol::{HttpProtocol, HttpProtocols, Plaintext};
use base_http_server::{Endpoint, Handler, Options, Server, ServerContext};
use base_scheduler::{Cancellation, SocketLocalAddress};
use base_scheduler_native::{NativeOptions, NativeScheduler};
use futures_lite::future::block_on;
use std::{convert::Infallible, net::SocketAddr};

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
            let body = BufferedBody::from(b"Hello from Base HTTP/2!\n".as_slice());
            return Ok(Response::new(Status::OK, body));
        }
        // Echo the request body once it is all read.
        let mut buffer = BufferList::new();
        loop {
            match request
                .body
                .read(&mut buffer, usize::MAX, cancellation)
                .await
            {
                Ok(read) if read.is_end() => break,
                Ok(_) => {}
                Err(_) => return Ok(Response::new(Status::BAD_REQUEST, BufferedBody::default())),
            }
        }
        let echo: Vec<u8> = buffer.segments().flatten().copied().collect();
        Ok(Response::new(Status::OK, BufferedBody::from(echo)))
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let scheduler = NativeScheduler::with_options(NativeOptions {
        worker_count: 1,
        ..Default::default()
    })?;
    let prior_knowledge = std::env::args().any(|arg| arg == "--prior-knowledge");
    let options = Options {
        protocols: HttpProtocols {
            enabled: vec![HttpProtocol::Http2, HttpProtocol::Http1],
            plaintext: if prior_knowledge {
                Plaintext::Http2
            } else {
                Plaintext::Detect
            },
            require_alpn: false,
        },
        ..Options::default()
    };
    let result = block_on(async {
        let address: SocketAddr = std::env::var("BASE_HTTP_ADDRESS")
            .unwrap_or_else(|_| "127.0.0.1:8080".to_owned())
            .parse()?;
        let endpoint = Endpoint::bind(&scheduler, address).await?;
        eprintln!(
            "Listening on http://{}",
            scheduler.socket_local_address(endpoint.listener())?
        );
        Server::new(&Demo, endpoint, &options)
            .run(&scheduler, &Cancellation::never())
            .await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    });
    block_on(scheduler.shutdown());
    result
}
