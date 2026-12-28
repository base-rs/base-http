// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A WebSocket echo server, for the end-to-end echo benchmark: every text
//! and binary message is sent back as it arrived, one connection's messages
//! in turn, on one thread.
//!
//! `echo-server SUBJECT ADDRESS`, where the subject is:
//!
//! - `base`: `base-http-websocket`'s session as the switching response's
//!   body of base-http-server, on base-scheduler-native with one worker,
//!   keeping each message with `into_owned`, which shares one over 1 KiB
//!   where it arrived, and sending it with `send`, which writes and flushes.
//! - `base-duplex`: the same, with the session run full duplex: the
//!   application reads with the run's `Reader` and queues each message with
//!   its `Sender`'s `write`, which the run's writer sends, flushing once its
//!   queue is empty.
//! - `tungstenite`: tokio-tungstenite 0.30 on tokio's current-thread
//!   runtime, sending each message with `send`, which writes and flushes.
//! - `fastwebsockets`: fastwebsockets 0.10 on tokio's current-thread
//!   runtime, its handshake answered by hand, as it leaves to hyper, with a
//!   `FragmentCollector`, automatic pongs and closes, sending each message
//!   with `write_frame`, which writes it.
//!
//! It prints the address it bound on its first line.
use std::{convert::Infallible, net::SocketAddr};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    let subject = arguments.next().ok_or("a subject")?;
    let address: SocketAddr = arguments
        .next()
        .unwrap_or_else(|| "127.0.0.1:0".to_owned())
        .parse()?;
    match subject.as_str() {
        "base" => base::run(address, false),
        "base-duplex" => base::run(address, true),
        "tungstenite" => tungstenite::run(address),
        "fastwebsockets" => fast::run(address),
        other => Err(format!("unknown subject {other}").into()),
    }
}

mod base {
    use super::*;
    use base_http::{
        Request, Response, Status,
        body::{BufferList, EmptyBody, Read, ReadableBody, Streamable, WritableBody},
    };
    use base_http_server::{Endpoint, Handler, Options, Server, ServerContext};
    use base_http_websocket::{
        Error, WebSocket,
        server::{AcceptOptions, Accepted, Application, OriginPolicy, Session, accept},
        wire::Message,
    };
    use base_scheduler::Spawn;
    use base_scheduler::{Cancellation, Clock, SocketLocalAddress};
    use base_scheduler_native::{NativeOptions, NativeScheduler};
    use std::sync::Arc;

    struct Echo(bool);

    impl Application for Echo {
        async fn run<I: ReadableBody, O: WritableBody, C: Clock + ?Sized>(
            self,
            websocket: &mut WebSocket<'_, I, O, C>,
            cancellation: &Cancellation,
        ) -> Result<(), Error> {
            if self.0 {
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
        Empty,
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
        ) -> std::io::Result<Read> {
            match self {
                Self::Session(session) => session.read(buffer, limit, cancellation).await,
                Self::Empty => Ok(EmptyBody.read(buffer, limit, cancellation).await.unwrap()),
            }
        }

        fn is_empty(&self) -> bool {
            matches!(self, Self::Empty)
        }

        fn length(&self) -> Option<u64> {
            match self {
                Self::Session(_) => None,
                Self::Empty => Some(0),
            }
        }

        fn take_streamable(&mut self) -> Option<impl Streamable + use<B>> {
            match self {
                Self::Session(session) => session.take_streamable(),
                Self::Empty => None,
            }
        }
    }

    struct Echoing(AcceptOptions, bool);

    impl<'h> Handler<'h, ServerContext> for Echoing {
        type Error = Infallible;
        type Body<B: ReadableBody + 'h> = Body<B>;

        async fn call<B: ReadableBody + 'h>(
            &self,
            request: Request<B>,
            _: &mut ServerContext,
            _: &Cancellation,
        ) -> Result<Response<Body<B>>, Infallible> {
            Ok(match accept(request, &self.0) {
                Accepted::Upgrade(upgrade) => upgrade.respond(Echo(self.1)).map_body(Body::Session),
                Accepted::Declined(response) => response.map_body(|_| Body::Empty),
                Accepted::Ordinary(_) => Response::new(Status::NOT_FOUND, Body::Empty),
            })
        }
    }

    pub fn run(address: SocketAddr, duplex: bool) -> Result<(), Box<dyn std::error::Error>> {
        let scheduler = Arc::new(NativeScheduler::with_options(NativeOptions {
            worker_count: 1,
            ..Default::default()
        })?);
        // The server runs on the scheduler's worker, as the hello
        // benchmark's base-native does, so that a connection's wakeups stay
        // on its thread.
        let shared = Arc::clone(&scheduler);
        let server = scheduler.spawn(async move {
            let scheduler = shared.as_ref();
            let mut options = AcceptOptions::default();
            options.origin = OriginPolicy::Any;
            let handler = Echoing(options, duplex);
            let server_options = Options::default();
            let endpoint = Endpoint::bind(scheduler, address)
                .await
                .map_err(|error| error.to_string())?;
            println!(
                "{}",
                scheduler
                    .socket_local_address(endpoint.listener())
                    .map_err(|error| error.to_string())?
            );
            Server::new(&handler, endpoint, &server_options)
                .run(scheduler, &Cancellation::never())
                .await
                .map_err(|error| error.to_string())
        })?;
        let result = scheduler.block_on(server);
        scheduler.block_on(scheduler.shutdown());
        result.map_err(|error| error.to_string())??;
        Ok(())
    }
}

mod tungstenite {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;

    pub fn run(address: SocketAddr) -> Result<(), Box<dyn std::error::Error>> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(async {
            let listener = TcpListener::bind(address).await?;
            println!("{}", listener.local_addr()?);
            loop {
                let (stream, _) = listener.accept().await?;
                stream.set_nodelay(true)?;
                tokio::spawn(async move {
                    let Ok(mut websocket) = tokio_tungstenite::accept_async(stream).await else {
                        return;
                    };
                    while let Some(Ok(message)) = websocket.next().await {
                        if (message.is_text() || message.is_binary())
                            && websocket.send(message).await.is_err()
                        {
                            return;
                        }
                    }
                });
            }
        })
    }
}

mod fast {
    use super::*;
    use fastwebsockets::{FragmentCollector, Frame, OpCode, Role, WebSocket};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    // Answer the upgrade request by hand, as fastwebsockets leaves it to
    // hyper; the key is the only field read.
    async fn handshake(stream: &mut TcpStream) -> std::io::Result<()> {
        let mut head = Vec::with_capacity(1024);
        let mut byte = [0; 512];
        while !head.ends_with(b"\r\n\r\n") {
            let read = stream.read(&mut byte).await?;
            if read == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            head.extend_from_slice(&byte[..read]);
        }
        let head = std::str::from_utf8(&head).map_err(std::io::Error::other)?;
        let key = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| value.trim())
            })
            .ok_or_else(|| std::io::Error::other("no key"))?;
        let accept = base_http_websocket::wire::Key::parse(key.as_bytes())
            .ok_or_else(|| std::io::Error::other("bad key"))?
            .accept();
        let response = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
            accept.as_str()
        );
        stream.write_all(response.as_bytes()).await
    }

    pub fn run(address: SocketAddr) -> Result<(), Box<dyn std::error::Error>> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(async {
            let listener = TcpListener::bind(address).await?;
            println!("{}", listener.local_addr()?);
            loop {
                let (mut stream, _) = listener.accept().await?;
                stream.set_nodelay(true)?;
                tokio::spawn(async move {
                    if handshake(&mut stream).await.is_err() {
                        return;
                    }
                    let mut websocket = WebSocket::after_handshake(stream, Role::Server);
                    websocket.set_auto_close(true);
                    websocket.set_auto_pong(true);
                    let mut websocket = FragmentCollector::new(websocket);
                    while let Ok(frame) = websocket.read_frame().await {
                        match frame.opcode {
                            OpCode::Text | OpCode::Binary => {
                                let frame = Frame::new(true, frame.opcode, None, frame.payload);
                                if websocket.write_frame(frame).await.is_err() {
                                    return;
                                }
                            }
                            OpCode::Close => return,
                            _ => {}
                        }
                    }
                });
            }
        })
    }
}
