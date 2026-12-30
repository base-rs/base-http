// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! What the HTTP/2 examples share: serving a handler on plain TCP, detecting
//! the HTTP/2 preface and otherwise speaking HTTP/1, and their answers.
//! `BASE_HTTP_ADDRESS` sets the address, by default 127.0.0.1:8080, and
//! `--prior-knowledge` serves HTTP/2 only.
use base_http::{
    Response, Status,
    body::{BufferList, BufferedBody, ReadableBody},
};
use base_http_protocol::{HttpProtocol, HttpProtocols, Plaintext};
use base_http_server::{Endpoint, Handler, Options, Server, ServerContext};
use base_scheduler::{Cancellation, SocketLocalAddress};
use base_scheduler_native::{NativeOptions, NativeScheduler};
use futures_lite::future::block_on;
use std::net::SocketAddr;

/// The answer to GET and HEAD.
pub fn greeting() -> Response<BufferedBody> {
    Response::new(
        Status::OK,
        BufferedBody::from(b"Hello from Base HTTP/2!\n".as_slice()),
    )
}

/// Read `body` to its end and answer with it, or with 400 Bad Request if it
/// fails.
pub async fn echo<B: ReadableBody>(
    body: &mut B,
    cancellation: &Cancellation,
) -> Response<BufferedBody> {
    let mut buffer = BufferList::new();
    loop {
        match body.read(&mut buffer, usize::MAX, cancellation).await {
            Ok(read) if read.is_end() => break,
            Ok(_) => {}
            Err(_) => return Response::new(Status::BAD_REQUEST, BufferedBody::default()),
        }
    }
    let echo: Vec<u8> = buffer.segments().flatten().copied().collect();
    Response::new(Status::OK, BufferedBody::from(echo))
}

/// Serve `handler` from one worker until the process ends, or return the
/// error if binding or serving fails.
pub fn serve<H>(handler: &H) -> Result<(), Box<dyn std::error::Error>>
where
    H: for<'h> Handler<'h, ServerContext> + Sync,
{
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
        Server::new(handler, endpoint, &options)
            .run(&scheduler, &Cancellation::never())
            .await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    });
    block_on(scheduler.shutdown());
    result
}
