// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::support::configs;
use base_endpoint::{
    AddressEndpoint, BindEndpoint, BindOptions,
    tls::{Acceptor, Connector},
};
use base_http::{
    Method, Request, Response, Status,
    body::{BufferList, BufferedBody, EmptyBody, ReadableBody},
};
use base_http_client::{Client, Endpoint, Error, Options, Tls};
use base_http_fixtures::socket::wait_acknowledged;
use base_http_server::{Handler, ServerContext};
use base_scheduler::{Cancellation, Clock, SocketLocalAddress};
use base_scheduler_native::NativeScheduler;
use futures_lite::future::{block_on, zip};
use rustls::ServerConfig;
use std::{
    convert::Infallible,
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::Arc,
    time::Duration,
};

async fn payload(body: &mut impl ReadableBody) -> Vec<u8> {
    let mut output = Vec::new();
    let mut buffer = BufferList::new();
    loop {
        let next = body
            .read(&mut buffer, usize::MAX, &Cancellation::never())
            .await
            .unwrap();
        while !buffer.is_empty() {
            let data = buffer.front().unwrap_or_default();
            output.extend_from_slice(data);
            buffer.advance(data.len());
        }
        if next.is_end() {
            return output;
        }
    }
}
struct Echo;
impl<'h> Handler<'h, ServerContext> for Echo {
    type Error = Infallible;
    type Body<B: ReadableBody + 'h> = B;
    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<B>, Infallible> {
        assert_eq!(request.scheme.as_deref(), Some("https"));
        Ok(Response::new(Status::OK, request.body))
    }
}

#[test]
fn https_echo_reuses_connections_and_accepts_during_another_handshake() {
    let scheduler = NativeScheduler::new().unwrap();
    block_on(async {
        for tls12 in [false, true] {
            scheduler
                .timeout(Duration::from_secs(15), async {
                    let (client_config, server_config) = configs(tls12);
                    let endpoint = AddressEndpoint::new("127.0.0.1:0".parse().unwrap());
                    let listener = endpoint
                        .bind(&scheduler, BindOptions::default(), &Cancellation::never())
                        .await
                        .unwrap()
                        .remove(0);
                    let address = scheduler.socket_local_address(&listener).unwrap();
                    // This peer never begins TLS. A valid peer must still progress.
                    let stalled = TcpStream::connect(address).unwrap();
                    let stop = Cancellation::new();
                    let lifetime = Cancellation::new();
                    let endpoint = Endpoint::new(address)
                        .with_tls(Connector::from_rustls(client_config), "localhost");
                    assert_eq!(endpoint.scheme(), "https");
                    let options = Options {
                        protocols: base_http_protocol::HttpProtocols {
                            require_alpn: true,
                            ..Default::default()
                        },
                        ..Options::default()
                    };
                    let (client, driver) = Client::new(&scheduler, endpoint, options).unwrap();
                    let server_options = Default::default();
                    let server = base_http_server::Server::new(
                        &Echo,
                        base_http_server::Endpoint::new(listener)
                            .with_tls(Acceptor::from_rustls(server_config)),
                        &server_options,
                    )
                    .run(&scheduler, &stop);
                    let application = async {
                        for index in 0..2 {
                            let bytes = vec![b'x'; 1024 * 1024];
                            let mut request = Request::new(
                                Method::POST,
                                "/upload",
                                BufferedBody::from(bytes.clone()),
                            );
                            request.persistent = Some(index == 0);
                            let mut response = client.call(request, &lifetime).await.unwrap();
                            assert_eq!(response.status, Status::OK);
                            assert_eq!(payload(&mut response.body).await, bytes);
                        }
                        client.begin_close();
                    };
                    let client_work = async {
                        let (driven, ()) =
                            zip(driver.run(&scheduler, &lifetime), application).await;
                        stop.cancel();
                        driven.unwrap();
                        assert_eq!(client.pool_stats().total(), 0);
                    };
                    let (served, ()) = zip(server, client_work).await;
                    let statistics = served.unwrap();
                    assert_eq!(statistics.connections, 2);
                    assert_eq!(statistics.requests, 2);
                    drop(stalled);
                })
                .await
                .unwrap();
        }
        scheduler.shutdown().await;
    });
}

#[test]
fn https_client_applies_missing_alpn_policy_before_pool_publication() {
    let scheduler = NativeScheduler::new().unwrap();
    block_on(async {
        for required in [false, true] {
            let (client_config, server_config) = configs(false);
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let peer = std::thread::spawn(move || {
                let (socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                socket
                    .set_write_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                let mut stream = rustls::StreamOwned::new(
                    rustls::ServerConnection::new(server_config).unwrap(),
                    socket,
                );
                let mut request = Vec::new();
                let mut byte = [0];
                loop {
                    match stream.read(&mut byte) {
                        Ok(0) => {
                            assert!(required);
                            break;
                        }
                        Ok(_) => {
                            request.push(byte[0]);
                            if request.ends_with(b"\r\n\r\n") {
                                break;
                            }
                        }
                        Err(_) if required => break,
                        Err(error) => panic!("request: {error}"),
                    }
                }
                if !required {
                    assert!(request.starts_with(b"GET / HTTP/1.1\r\n"));
                    stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                        )
                        .unwrap();
                    stream.conn.send_close_notify();
                    stream.flush().unwrap();
                    let _ = stream.read(&mut byte);
                } else {
                    assert!(request.is_empty());
                }
            });
            scheduler
                .timeout(Duration::from_secs(15), async {
                    let endpoint = Endpoint::new(address)
                        .with_tls(Connector::from_rustls(client_config), "localhost");
                    let options = Options {
                        protocols: base_http_protocol::HttpProtocols {
                            require_alpn: required,
                            ..Default::default()
                        },
                        ..Options::default()
                    };
                    let (client, driver) = Client::new(&scheduler, endpoint, options).unwrap();
                    let application = async {
                        let result = client
                            .call(
                                Request::new(Method::GET, "/", EmptyBody),
                                &Cancellation::never(),
                            )
                            .await;
                        if required {
                            assert!(matches!(
                                result,
                                Err(Error::Negotiation(
                                    base_http_protocol::NegotiationError::Missing
                                ))
                            ));
                        } else {
                            assert_eq!(payload(&mut result.unwrap().body).await, b"ok");
                        }
                        client.begin_close();
                    };
                    let (driven, ()) =
                        zip(driver.run(&scheduler, &Cancellation::never()), application).await;
                    driven.unwrap();
                    assert_eq!(client.pool_stats().total(), 0);
                })
                .await
                .unwrap();
            peer.join().unwrap();
        }
        scheduler.shutdown().await;
    });
}

// The runtime choice reaches the same connector setup: the peer sees the enabled protocols offered, and a client requiring ALPN proceeds.
#[test]
fn optional_tls_offers_the_enabled_protocols() {
    let scheduler = NativeScheduler::new().unwrap();
    let (client_config, mut server_config) = configs(false);
    Arc::make_mut(&mut server_config).alpn_protocols = vec![b"http/1.1".to_vec()];
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let peer = std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut stream = rustls::StreamOwned::new(
            rustls::ServerConnection::new(server_config).unwrap(),
            socket,
        );
        let request = tls_head(&mut stream).unwrap();
        assert!(request.starts_with(b"GET / HTTP/1.1\r\n"));
        assert_eq!(stream.conn.alpn_protocol(), Some(b"http/1.1".as_slice()));
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .unwrap();
        stream.conn.send_close_notify();
        stream.flush().unwrap();
    });
    block_on(async {
        scheduler
            .timeout(Duration::from_secs(15), async {
                let tls = Tls::new(Connector::from_rustls(client_config), "localhost");
                let endpoint = Endpoint::new(address).with_optional_tls(Some(tls));
                let options = Options {
                    protocols: base_http_protocol::HttpProtocols {
                        require_alpn: true,
                        ..Default::default()
                    },
                    ..Options::default()
                };
                let (client, driver) = Client::new(&scheduler, endpoint, options).unwrap();
                let application = async {
                    let mut response = client
                        .call(
                            Request::new(Method::GET, "/", EmptyBody),
                            &Cancellation::never(),
                        )
                        .await
                        .unwrap();
                    assert_eq!(payload(&mut response.body).await, b"ok");
                    client.begin_close();
                };
                let (driven, ()) =
                    zip(driver.run(&scheduler, &Cancellation::never()), application).await;
                driven.unwrap();
            })
            .await
            .unwrap();
        scheduler.shutdown().await;
    });
    peer.join().unwrap();
}

#[test]
fn https_upload_progresses_while_response_consumption_is_paused() {
    let scheduler = NativeScheduler::new().unwrap();
    let (client_config, mut server_config) = configs(false);
    Arc::make_mut(&mut server_config).alpn_protocols = vec![b"http/1.1".to_vec()];
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (uploaded, complete) = futures_channel::oneshot::channel();
    let peer = std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut stream = rustls::StreamOwned::new(
            rustls::ServerConnection::new(server_config).unwrap(),
            socket,
        );
        let mut request = Vec::new();
        let mut byte = [0];
        while !request.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            request.push(byte[0]);
        }
        assert!(
            String::from_utf8(request)
                .unwrap()
                .to_ascii_lowercase()
                .contains("content-length: 1048576\r\n")
        );
        // A response that closed the connection would stop the upload (RFC
        // 9112 §9.5).
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 65536\r\n\r\n")
            .unwrap();
        stream.write_all(&vec![b'r'; 65536]).unwrap();
        stream.flush().unwrap();
        let mut upload = vec![0; 1024 * 1024];
        stream.read_exact(&mut upload).unwrap();
        assert!(upload.iter().all(|byte| *byte == b'u'));
        uploaded.send(()).unwrap();
        assert_eq!(stream.read(&mut byte).unwrap(), 0);
        stream.conn.send_close_notify();
        stream.flush().unwrap();
    });
    block_on(async {
        scheduler
            .timeout(Duration::from_secs(15), async {
                let endpoint = Endpoint::new(address)
                    .with_tls(Connector::from_rustls(client_config), "localhost");
                let (client, driver) =
                    Client::new(&scheduler, endpoint, Options::default()).unwrap();
                let application = async {
                    let request = Request::new(
                        Method::POST,
                        "/upload",
                        BufferedBody::from(vec![b'u'; 1024 * 1024]),
                    );
                    let mut response = client.call(request, &Cancellation::never()).await.unwrap();
                    complete.await.unwrap();
                    assert_eq!(payload(&mut response.body).await, vec![b'r'; 65536]);
                    client.begin_close();
                };
                let (result, ()) =
                    zip(driver.run(&scheduler, &Cancellation::never()), application).await;
                result.unwrap();
                assert_eq!(client.pool_stats().total(), 0);
            })
            .await
            .unwrap();
        scheduler.shutdown().await;
    });
    peer.join().unwrap();
}

#[test]
fn https_server_interoperates_with_an_independent_http_client() {
    let scheduler = NativeScheduler::new().unwrap();
    block_on(async {
        let (mut client_config, server_config) = configs(false);
        Arc::make_mut(&mut client_config).alpn_protocols = vec![b"http/1.1".to_vec()];
        let listener = AddressEndpoint::new("127.0.0.1:0".parse().unwrap())
            .bind(&scheduler, BindOptions::default(), &Cancellation::never())
            .await
            .unwrap()
            .remove(0);
        let address = scheduler.socket_local_address(&listener).unwrap();
        let stop = Cancellation::new();
        let stopped = stop.clone();
        let peer = std::thread::spawn(move || {
            let socket = TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            socket
                .set_write_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let connection = rustls::ClientConnection::new(
                client_config,
                rustls::pki_types::ServerName::try_from("localhost").unwrap(),
            )
            .unwrap();
            let mut stream = rustls::StreamOwned::new(connection, socket);
            stream.write_all(b"POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello").unwrap();
            stream.flush().unwrap();
            let mut response = Vec::new();
            // read_to_end requires authenticated TLS closure, not a bare TCP EOF.
            stream.read_to_end(&mut response).unwrap();
            assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
            assert!(response.ends_with(b"\r\n\r\nhello"));
            assert_eq!(stream.conn.alpn_protocol(), Some(b"http/1.1".as_slice()));
            stopped.cancel();
        });
        let options = Default::default();
        let statistics = scheduler
            .timeout(
                Duration::from_secs(15),
                base_http_server::Server::new(
                    &Echo,
                    base_http_server::Endpoint::new(listener)
                        .with_tls(Acceptor::from_rustls(server_config)),
                    &options,
                )
                .run(&scheduler, &stop),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(statistics.requests, 1);
        assert_eq!(statistics.failed_connections, 0);
        peer.join().unwrap();
        scheduler.shutdown().await;
    });
}

#[test]
fn https_client_does_not_send_http_after_server_identity_verification_fails() {
    let scheduler = NativeScheduler::new().unwrap();
    let (client_config, mut server_config) = configs(false);
    Arc::make_mut(&mut server_config).alpn_protocols = vec![b"http/1.1".to_vec()];
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let peer = std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut stream = rustls::StreamOwned::new(
            rustls::ServerConnection::new(server_config).unwrap(),
            socket,
        );
        let mut data = [0];
        assert!(stream.read(&mut data).is_err());
    });
    block_on(async {
        scheduler
            .timeout(Duration::from_secs(15), async {
                let endpoint = Endpoint::new(address)
                    .with_tls(Connector::from_rustls(client_config), "wrong.invalid");
                let (client, driver) =
                    Client::new(&scheduler, endpoint, Options::default()).unwrap();
                let application = async {
                    let result = client
                        .call(
                            Request::new(Method::GET, "/", EmptyBody),
                            &Cancellation::never(),
                        )
                        .await;
                    // Verification fails during establishment, before HTTP.
                    assert!(matches!(result, Err(Error::Connect { .. })));
                    assert_eq!(client.pool_stats().total(), 0);
                    client.begin_close();
                };
                let (result, ()) =
                    zip(driver.run(&scheduler, &Cancellation::never()), application).await;
                result.unwrap();
            })
            .await
            .unwrap();
        scheduler.shutdown().await;
    });
    peer.join().unwrap();
}

// Read one request head through TLS, returning `None` at EOF.
fn tls_head(stream: &mut impl Read) -> Option<Vec<u8>> {
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read(&mut byte).ok()? == 0 {
            return None;
        }
        head.push(byte[0]);
    }
    Some(head)
}

fn tls_accept(
    listener: &TcpListener,
    config: &Arc<ServerConfig>,
) -> rustls::StreamOwned<rustls::ServerConnection, TcpStream> {
    let (socket, _) = listener.accept().unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    rustls::StreamOwned::new(
        rustls::ServerConnection::new(config.clone()).unwrap(),
        socket,
    )
}

fn tls_respond(stream: &mut rustls::StreamOwned<rustls::ServerConnection, TcpStream>, path: &str) {
    let head = tls_head(stream).unwrap();
    assert!(head.starts_with(format!("GET {path} HTTP/1.1\r\n").as_bytes()));
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{path}",
        path.len()
    )
    .unwrap();
    stream.flush().unwrap();
}

#[derive(Clone, Copy, Debug)]
enum Idle {
    CloseNotify,
    Abrupt,
    KeyUpdate,
}

// The server acts on the idle connection after `/first`. A closed connection is
// retired before reuse, while a key update carries no plaintext and keeps it.
#[test]
fn https_idle_connections_are_probed_through_tls_before_reuse() {
    let scheduler = NativeScheduler::new().unwrap();
    block_on(async {
        for idle in [Idle::CloseNotify, Idle::Abrupt, Idle::KeyUpdate] {
            let (client_config, server_config) = configs(false);
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let (idled, wait) = std::sync::mpsc::channel();
            let wait = std::sync::Mutex::new(wait);
            let peer = std::thread::spawn(move || {
                let mut stream = tls_accept(&listener, &server_config);
                tls_respond(&mut stream, "/first");
                // Signal only once the client's kernel holds what the server sent, so its probe observes it.
                match idle {
                    Idle::CloseNotify => {
                        stream.conn.send_close_notify();
                        stream.flush().unwrap();
                        wait_acknowledged(stream.get_ref());
                        idled.send(()).unwrap();
                        assert!(tls_head(&mut stream).is_none());
                    }
                    Idle::Abrupt => {
                        stream.get_ref().shutdown(Shutdown::Write).unwrap();
                        wait_acknowledged(stream.get_ref());
                        drop(stream);
                        idled.send(()).unwrap();
                    }
                    Idle::KeyUpdate => {
                        stream.conn.refresh_traffic_keys().unwrap();
                        stream.flush().unwrap();
                        wait_acknowledged(stream.get_ref());
                        idled.send(()).unwrap();
                        tls_respond(&mut stream, "/next");
                        assert!(tls_head(&mut stream).is_none());
                        return;
                    }
                }
                let mut stream = tls_accept(&listener, &server_config);
                tls_respond(&mut stream, "/next");
                assert!(tls_head(&mut stream).is_none());
            });
            scheduler
                .timeout(Duration::from_secs(15), async {
                    let endpoint = Endpoint::new(address)
                        .with_tls(Connector::from_rustls(client_config), "localhost");
                    let (client, driver) =
                        Client::new(&scheduler, endpoint, Options::default()).unwrap();
                    let application = async {
                        for path in ["/first", "/next"] {
                            if path == "/next" {
                                wait.lock().unwrap().recv().unwrap();
                            }
                            let mut response = client
                                .call(
                                    Request::new(Method::GET, path, EmptyBody),
                                    &Cancellation::never(),
                                )
                                .await
                                .unwrap_or_else(|error| panic!("{idle:?} {path}: {error}"));
                            assert_eq!(payload(&mut response.body).await, path.as_bytes());
                        }
                        client.begin_close();
                    };
                    let (driven, ()) =
                        zip(driver.run(&scheduler, &Cancellation::never()), application).await;
                    driven.unwrap();
                    assert_eq!(client.pool_stats().total(), 0);
                })
                .await
                .unwrap();
            peer.join().unwrap();
        }
        scheduler.shutdown().await;
    });
}
