// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A server application the `websocket` suite shares with the `closing` target.

use base_http::{
    Request, Response, Status,
    body::{BufferList, EmptyBody, ReadableBody, WritableBody},
};
use base_http_fixtures::RawPeer;
use base_http_server::{Handler, ServerContext};
use base_http_websocket::{
    Error, WebSocket,
    server::{AcceptOptions, Accepted, Application, Session, accept},
    wire::{CloseCode, Message},
};
use base_scheduler::{Cancellation, Clock};

// A server over the fixture's endpoint: an echo, or an application that
// returns early or fails, by path.
pub struct Echoing;

pub enum Body<B: ReadableBody> {
    Session(Session<B, Run>),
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
            // Cancelled if the test stops the server while it still reads a
            // declined response's empty body.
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

#[derive(Clone, Copy)]
pub enum Run {
    Echo,
    Return,
    Fail,
    // Start closing, and return once the close is sent, before the peer's,
    // which the session then waits for.
    Abandon,
    // Echo full duplex, through a duplex run.
    Duplex,
    // Echo until the session fails, then wait for the server to stop.
    Hold,
}

impl Application for Run {
    async fn run<I: ReadableBody, O: WritableBody, C: Clock + ?Sized>(
        self,
        websocket: &mut WebSocket<'_, I, O, C>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        match self {
            Run::Echo => loop {
                match websocket.read(cancellation).await? {
                    message @ (Message::Text(_) | Message::Binary(_)) => {
                        let owned = message.into_owned();
                        websocket.send(&owned, cancellation).await?;
                    }
                    Message::Close(_) => return Ok(()),
                    _ => {}
                }
            },
            Run::Duplex => {
                websocket
                    .duplex(
                        async |reader, sender| loop {
                            match reader.read(cancellation).await? {
                                message @ (Message::Text(_) | Message::Binary(_)) => {
                                    let owned = message.into_owned();
                                    sender.send(&owned, cancellation).await?;
                                }
                                Message::Close(_) => return Ok(()),
                                _ => {}
                            }
                        },
                        cancellation,
                    )
                    .await
            }
            Run::Hold => loop {
                match websocket.read(cancellation).await {
                    Ok(message @ (Message::Text(_) | Message::Binary(_))) => {
                        let owned = message.into_owned();
                        websocket.send(&owned, cancellation).await?;
                    }
                    Ok(_) => {}
                    Err(_) => std::future::pending().await,
                }
            },
            Run::Return => Ok(()),
            Run::Fail => Err(Error::Closed),
            // A duplex run returns once its sender's close is written.
            Run::Abandon => {
                websocket
                    .duplex(
                        async |_, sender| {
                            sender.close(CloseCode::GOING_AWAY, "", cancellation).await
                        },
                        cancellation,
                    )
                    .await
            }
        }
    }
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
        let run = match request.path.as_deref() {
            Some("/return") => Run::Return,
            Some("/fail") => Run::Fail,
            Some("/abandon") => Run::Abandon,
            Some("/duplex") => Run::Duplex,
            Some("/hold") => Run::Hold,
            _ => Run::Echo,
        };
        let mut options = AcceptOptions::default();
        options.protocols = vec!["chat".into()];
        // Short, so that a test whose peer never answers a close is quick.
        options.session.close_timeout = std::time::Duration::from_millis(300);
        Ok(match accept(request, &options) {
            Accepted::Upgrade(upgrade) => upgrade.respond(run).map_body(Body::Session),
            Accepted::Declined(response) => response.map_body(Body::Empty),
            Accepted::Ordinary(_) => Response::new(Status::NOT_FOUND, Body::Empty(EmptyBody)),
        })
    }
}

/// The key of the handshakes `open` writes.
const KEY: &str = "dGhlIHNhbXBsZSBub25jZQ==";

/// Opens a session at `path` of the fixture's server, checking the switching response's accept value.
pub fn open(peer: &mut RawPeer, path: &str) {
    peer.write(format!(
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {KEY}\r\nSec-WebSocket-Version: 13\r\n\r\n"
    ));
    let head = peer.read_head();
    assert_eq!(head.status(), 101);
    assert_eq!(
        head.get("sec-websocket-accept"),
        Some("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
    );
}
