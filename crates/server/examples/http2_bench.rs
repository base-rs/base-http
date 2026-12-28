// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Run with `cargo run --release --example http2_bench --features http2` from
//! base-http-server. An HTTP/2 prior-knowledge server on one worker, for
//! h2load: `/large` answers 64 KiB, and any other path "Hello, world!", both
//! as one shared chunk. It prints its address, on a port of its own.
use base_http::{
    Request, Response, Status,
    body::{BufferedBody, ReadableBody, SharedBuffer},
};
use base_http_protocol::{HttpProtocol, HttpProtocols, Plaintext};
use base_http_server::{Endpoint, Handler, Options, Server, ServerContext};
use base_scheduler::{Cancellation, SocketLocalAddress};
use base_scheduler_native::{NativeOptions, NativeScheduler};
use futures_lite::future::block_on;
use std::{convert::Infallible, io::Write, net::SocketAddr, sync::OnceLock};

static LARGE: OnceLock<SharedBuffer> = OnceLock::new();

struct Bench;

impl<'h> Handler<'h, ServerContext> for Bench {
    type Error = Infallible;
    type Body<B: ReadableBody + 'h> = BufferedBody;

    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<Self::Body<B>>, Infallible> {
        let large = request.path.as_deref() == Some("/large");
        drop(request);
        let body = if large {
            BufferedBody::from(LARGE.get().expect("set").clone())
        } else {
            BufferedBody::from(b"Hello, world!".as_slice())
        };
        let mut response = Response::new(Status::OK, body);
        response.fields.add("Content-Type", "text/plain").unwrap();
        Ok(response)
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    LARGE.set(SharedBuffer::from(vec![b'x'; 64 << 10])).unwrap();
    let scheduler = NativeScheduler::with_options(NativeOptions {
        worker_count: 1,
        ..Default::default()
    })?;
    let options = Options {
        protocols: HttpProtocols {
            enabled: vec![HttpProtocol::Http2],
            plaintext: Plaintext::Http2,
            require_alpn: false,
        },
        ..Options::default()
    };
    let result = block_on(async {
        let address: SocketAddr = "127.0.0.1:0".parse()?;
        let endpoint = Endpoint::bind(&scheduler, address).await?;
        println!("{}", scheduler.socket_local_address(endpoint.listener())?);
        std::io::stdout().flush()?;
        Server::new(&Bench, endpoint, &options)
            .run(&scheduler, &Cancellation::never())
            .await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    });
    block_on(scheduler.shutdown());
    result
}
