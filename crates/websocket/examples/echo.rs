// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A WebSocket echo server, for Autobahn's fuzzingclient and the echo
//! benchmark: every text and binary message is sent back as it arrived. At
//! `/duplex`, the session runs full duplex, its reader handing each message
//! to its sender. It selects the subprotocol `echo` when offered.
//! `BASE_HTTP_ADDRESS` sets the address, 127.0.0.1:9001 by default, and
//! `--spawned` runs each connection as its own task.
use base_http::{
    Request, Response, Status,
    body::{EmptyBody, ReadableBody, WritableBody},
};
use base_http_server::{Endpoint, Handler, Options, Server, ServerContext};
use base_http_websocket::{
    Error, WebSocket,
    server::{AcceptOptions, Accepted, Application, OriginPolicy, Session, accept},
    wire::Message,
};
use base_scheduler::{Cancellation, Clock, Parent, SocketLocalAddress, Spawn, SpawnScoped};
use base_scheduler_native::{NativeOptions, NativeScheduler};
use std::{convert::Infallible, net::SocketAddr, sync::Arc};

/// Sends every text and binary message back, full duplex when set.
struct Echo {
    duplex: bool,
}

impl Application for Echo {
    async fn run<I: ReadableBody, O: WritableBody, C: Clock + ?Sized>(
        self,
        websocket: &mut WebSocket<'_, I, O, C>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        if self.duplex {
            return websocket
                .duplex(
                    async |reader, sender| loop {
                        match reader.read(cancellation).await? {
                            message @ (Message::Text(_) | Message::Binary(_)) => {
                                // Queued for the run's writer, which sends
                                // it while the reader reads on.
                                let message = message.into_owned();
                                sender.write(&message, cancellation).await?;
                            }
                            Message::Close(_) => return Ok(()),
                            _ => {}
                        }
                    },
                    cancellation,
                )
                .await;
        }
        loop {
            match websocket.read(cancellation).await? {
                message @ (Message::Text(_) | Message::Binary(_)) => {
                    // Kept past the next read: shared where it arrived when
                    // large, copied when small.
                    let message = message.into_owned();
                    websocket.send(&message, cancellation).await?;
                }
                Message::Close(_) => return Ok(()),
                _ => {}
            }
        }
    }
}

/// The body of a response: the session, or nothing.
enum Body<B: ReadableBody> {
    Session(Session<B, Echo>),
    Empty(EmptyBody),
}

impl<B: ReadableBody> ReadableBody for Body<B> {
    type Error = std::io::Error;

    fn close(&mut self, error: Option<std::io::Error>) {
        if let Self::Session(session) = self {
            session.close(error);
        }
    }

    async fn read(
        &mut self,
        buffer: &mut base_http::body::BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> std::io::Result<base_http::body::Read> {
        match self {
            Self::Session(session) => session.read(buffer, limit, cancellation).await,
            Self::Empty(empty) => Ok(empty.read(buffer, limit, cancellation).await.unwrap()),
        }
    }

    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty(_))
    }

    fn length(&self) -> Option<u64> {
        match self {
            Self::Session(_) => None,
            Self::Empty(_) => Some(0),
        }
    }

    fn take_streamable(&mut self) -> Option<impl base_http::body::Streamable + use<B>> {
        match self {
            Self::Session(session) => session.take_streamable(),
            Self::Empty(_) => None,
        }
    }
}

struct Server_ {
    options: AcceptOptions,
}

impl<'h> Handler<'h, ServerContext> for Server_ {
    type Error = Infallible;
    type Body<B: ReadableBody + 'h> = Body<B>;

    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<Body<B>>, Infallible> {
        let duplex = request
            .path
            .as_ref()
            .is_some_and(|path| path.as_str() == "/duplex");
        Ok(match accept(request, &self.options) {
            Accepted::Upgrade(upgrade) => upgrade.respond(Echo { duplex }).map_body(Body::Session),
            Accepted::Declined(response) => response.map_body(Body::Empty),
            Accepted::Ordinary(_) => Response::new(Status::NOT_FOUND, Body::Empty(EmptyBody)),
        })
    }
}

async fn serve<'p, P>(parent: P, handler: &'p Server_, options: &'p Options) -> Result<(), String>
where
    P: Parent<'p, Scheduler = NativeScheduler> + 'p,
{
    let scheduler = parent.scheduler();
    let address: SocketAddr = std::env::var("BASE_HTTP_ADDRESS")
        .unwrap_or_else(|_| "127.0.0.1:9001".to_owned())
        .parse()
        .map_err(|error: std::net::AddrParseError| error.to_string())?;
    let endpoint = Endpoint::bind(scheduler, address)
        .await
        .map_err(|error| error.to_string())?;
    let local = scheduler
        .socket_local_address(endpoint.listener())
        .map_err(|error| error.to_string())?;
    eprintln!("Listening on ws://{local}");
    Server::new(handler, endpoint, options)
        .run(parent, &Cancellation::never())
        .await
        .map(drop)
        .map_err(|error| error.to_string())
}

fn handler() -> Server_ {
    let mut options = AcceptOptions::default();
    options.origin = OriginPolicy::Any;
    options.protocols = vec!["echo".to_owned()];
    Server_ { options }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let workers = std::env::var("BASE_HTTP_WORKERS")
        .ok()
        .and_then(|workers| workers.parse().ok())
        .unwrap_or(1);
    let scheduler = Arc::new(NativeScheduler::with_options(NativeOptions {
        worker_count: workers,
        ..Default::default()
    })?);
    if std::env::args().any(|arg| arg == "--spawned") {
        // Each connection is a task of its own, on the workers.
        let handler = handler();
        let server_options = Options::default();
        let result = scheduler.scope(async |scope| serve(scope, &handler, &server_options).await);
        scheduler.block_on(scheduler.shutdown());
        return Ok(result?);
    }
    // The server runs on a worker rather than this thread, so that a
    // connection's wakeups stay on the worker's thread.
    let shared = Arc::clone(&scheduler);
    let server = scheduler.spawn(async move {
        let handler = handler();
        let server_options = Options::default();
        serve(shared.as_ref(), &handler, &server_options).await
    })?;
    let result = scheduler.block_on(server);
    scheduler.block_on(scheduler.shutdown());
    result??;
    Ok(())
}
