// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The WebSocket conformance suite: its RFC 6455 and Autobahn cases, run
//! against a fresh echo server for each server case, sequential and full
//! duplex, and against an echo client for each client case.
use std::{net::SocketAddr, sync::mpsc, thread};

use base_conformance::{Completed, network::ServerCase};
use base_http::{
    Request, Response, Status,
    body::{BufferList, EmptyBody, ReadableBody, WritableBody},
};
use base_http_server::{Endpoint, Handler, Options, Server, ServerContext};
use base_http_websocket::{
    Error, WebSocket,
    server::{AcceptOptions, Accepted, Application, OriginPolicy, Session, accept},
    wire::Message,
};
use base_http_websocket_conformance::WebSocket as Suite;
use base_scheduler::{Cancellation, Clock, SocketLocalAddress};
use base_scheduler_native::{NativeOptions, NativeScheduler};
use futures_lite::future::block_on;

/// Sends every text and binary message back, full duplex when `duplex`, as
/// the echo example does for Autobahn's fuzzing client.
#[derive(Clone, Copy)]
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
                    let message = message.into_owned();
                    websocket.send(&message, cancellation).await?;
                }
                Message::Close(_) => return Ok(()),
                _ => {}
            }
        }
    }
}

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
        buffer: &mut BufferList,
        limit: usize,
        cancellation: &Cancellation,
    ) -> std::io::Result<base_http::body::Read> {
        match self {
            Self::Session(session) => session.read(buffer, limit, cancellation).await,
            // Cancelled when the test stops the server, which may be while it still
            // reads a declined response's empty body.
            Self::Empty(empty) => empty
                .read(buffer, limit, cancellation)
                .await
                .map_err(std::io::Error::other),
        }
    }

    fn take_streamable(&mut self) -> Option<impl base_http::body::Streamable + use<B>> {
        match self {
            Self::Session(session) => session.take_streamable(),
            Self::Empty(_) => None,
        }
    }
}

struct Echoing {
    echo: Echo,
    options: AcceptOptions,
}

impl<'h> Handler<'h, ServerContext> for Echoing {
    type Error = std::convert::Infallible;
    type Body<B: ReadableBody + 'h> = Body<B>;

    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<Body<B>>, Self::Error> {
        Ok(match accept(request, &self.options) {
            Accepted::Upgrade(upgrade) => upgrade.respond(self.echo).map_body(Body::Session),
            Accepted::Declined(response) => response.map_body(Body::Empty),
            Accepted::Ordinary(_) => Response::new(Status::NOT_FOUND, Body::Empty(EmptyBody)),
        })
    }
}

/// Runs `case` against a fresh echo server on a scheduler of its own, with
/// one worker, as the echo example runs for Autobahn.
fn serve(case: ServerCase<Suite>, echo: Echo) -> Completed<Suite> {
    let (addresses, address) = mpsc::channel::<SocketAddr>();
    let cancellation = Cancellation::new();
    let server = {
        let cancellation = cancellation.clone();
        thread::spawn(move || {
            let scheduler = NativeScheduler::with_options(NativeOptions {
                worker_count: 1,
                ..Default::default()
            })
            .unwrap();
            let mut options = AcceptOptions::default();
            options.origin = OriginPolicy::Any;
            let handler = Echoing { echo, options };
            let server_options = Options::default();
            block_on(async {
                let endpoint = Endpoint::bind(&scheduler, "127.0.0.1:0".parse().unwrap())
                    .await
                    .unwrap();
                addresses
                    .send(scheduler.socket_local_address(endpoint.listener()).unwrap())
                    .unwrap();
                Server::new(&handler, endpoint, &server_options)
                    .run(&scheduler, &cancellation)
                    .await
                    .unwrap();
            });
            block_on(scheduler.shutdown());
        })
    };
    let completed = case.run(address.recv().unwrap());
    cancellation.cancel();
    server.join().unwrap();
    completed
}

mod sequential {
    fn run(case: super::ServerCase<super::Suite>) -> super::Completed<super::Suite> {
        super::serve(case, super::Echo { duplex: false })
    }

    base_http_websocket_conformance::server_tests! { run: run }
}

mod duplex {
    fn run(case: super::ServerCase<super::Suite>) -> super::Completed<super::Suite> {
        super::serve(case, super::Echo { duplex: true })
    }

    base_http_websocket_conformance::server_tests! { run: run }
}

#[cfg(feature = "client")]
mod client {
    use super::{Completed, Message, Suite};
    use base_conformance::network::ClientCase;
    use base_http::{Method, RequestMetadata};
    use base_http_client::{Client, Endpoint, Options};
    use base_http_websocket::client::{ConnectOptions, connect};
    use base_scheduler::Cancellation;
    use base_scheduler_native::NativeScheduler;
    use futures_lite::future::{block_on, zip};

    /// Connects to `url` and echoes every text and binary message until the
    /// session closes or fails, as the Autobahn client does.
    fn echo(url: &str) {
        let rest = url.strip_prefix("ws://").unwrap();
        let (authority, path) = rest.split_at(rest.find('/').unwrap());
        let address = authority.parse().unwrap();
        let scheduler = NativeScheduler::new().unwrap();
        let lifetime = Cancellation::new();
        let (client, driver) =
            Client::new(&scheduler, Endpoint::new(address), Options::default()).unwrap();
        let application = async {
            let never = Cancellation::never();
            let mut request = RequestMetadata::new(Method::GET);
            request.path = Some(path.to_owned().into());
            if let Ok(connected) = connect(
                &client,
                request,
                &scheduler,
                &ConnectOptions::default(),
                &never,
            )
            .await
            {
                let mut websocket = connected.websocket;
                while let Ok(message) = websocket.read(&never).await {
                    match message {
                        message @ (Message::Text(_) | Message::Binary(_)) => {
                            let message = message.into_owned();
                            if websocket.send(&message, &never).await.is_err() {
                                break;
                            }
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
            }
            client.begin_close();
        };
        let (driven, ()) = block_on(zip(driver.run(&scheduler, &lifetime), application));
        driven.unwrap();
        block_on(scheduler.shutdown());
    }

    fn run(case: ClientCase<Suite>) -> Completed<Suite> {
        case.run(echo)
    }

    base_http_websocket_conformance::client_tests! { run: run }
}
