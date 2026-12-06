// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

#![cfg(feature = "rustls")]
use base_endpoint::tls::{TlsAcceptor, rustls::RustlsAcceptor};
use base_http::{
    Request, Response, Status,
    body::{BufferedBody, ReadableBody},
};
use base_http_protocol::{HttpProtocols, NegotiationError};
use base_http_server::{Error, Handler, Options, ServerContext};
use base_scheduler::{Cancellation, SocketAccept, SocketClose};
use futures_lite::future::block_on;
use rustls::{
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, StreamOwned,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{
    io::{self, BufReader, Read, Write},
    net::TcpStream,
    sync::Arc,
    time::{Duration, Instant},
};

mod support;
use support::*;

// A fixed self-signed identity for `localhost`, valid from 2026 until 2126.
const CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----
MIIBljCCATygAwIBAgIUAO/XbmZ+owyWoSE4TWZKstkfpjowCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MDEwMTAwMDAwMFoYDzIxMjYwMTAx
MDAwMDAwWjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAQhX1uZCLbVkz07BDBiB0XAww/P8Py3NfEPtuvU9sSW8xh0hghwu/Mo
4yw4X66HHBFcbV0t82Tn9Joeg2FEY1coo2owaDAdBgNVHQ4EFgQUMnX6feDhfc11
pTKQt/9yRHM6is4wDAYDVR0TAQH/BAIwADAUBgNVHREEDTALgglsb2NhbGhvc3Qw
DgYDVR0PAQH/BAQDAgeAMBMGA1UdJQQMMAoGCCsGAQUFBwMBMAoGCCqGSM49BAMC
A0gAMEUCIQC6pOXK8IC7h5Are9PQhyVoSPXEw6v8Q2+iEhhi6QileAIgch0brvvw
U3MGwFZgYTuE5aSl7XypIT84TAiPpxEoLbU=
-----END CERTIFICATE-----
";

const PRIVATE_KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgOmzuHrKbm9iurYfL
MYXhHbI9MTwEhIB1FhDYIDdEp1qhRANCAAQhX1uZCLbVkz07BDBiB0XAww/P8Py3
NfEPtuvU9sSW8xh0hghwu/Mo4yw4X66HHBFcbV0t82Tn9Joeg2FEY1co
-----END PRIVATE KEY-----
";

type Peer = StreamOwned<ClientConnection, TcpStream>;

fn server_config(alpn: Vec<Vec<u8>>) -> Arc<ServerConfig> {
    let certificate = CertificateDer::from_pem_slice(CERTIFICATE.as_bytes()).unwrap();
    let key = PrivateKeyDer::from_pem_slice(PRIVATE_KEY.as_bytes()).unwrap();
    let mut config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();
    config.alpn_protocols = alpn;
    Arc::new(config)
}

// Connect and complete a handshake offering the given application protocols.
fn handshake(address: std::net::SocketAddr, alpn: Vec<Vec<u8>>) -> Peer {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(CERTIFICATE.as_bytes()).unwrap())
        .unwrap();
    let mut config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = alpn;
    let connection =
        ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap();
    let mut peer = StreamOwned::new(connection, connect(address).into_inner());
    while peer.conn.is_handshaking() {
        peer.conn.complete_io(&mut peer.sock).unwrap();
    }
    peer
}

// Accept one TLS connection and serve it directly, with the server configured by the caller.
fn tls_connection<T: Send + 'static>(
    config: Arc<ServerConfig>,
    options: Options,
    client_alpn: Vec<Vec<u8>>,
    peer: impl FnOnce(Peer) -> T + Send + 'static,
) -> (Result<u64, Error>, T) {
    let scheduler = scheduler();
    let result = block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let cancellation = Cancellation::new();
        let peer = std::thread::spawn(move || peer(handshake(address, client_alpn)));
        let (socket, _) = scheduler
            .socket_accept(&listener, &cancellation)
            .await
            .unwrap();
        scheduler.socket_close(listener).await.unwrap();
        let connection = RustlsAcceptor::new(config)
            .accept(&scheduler, socket, &cancellation)
            .await
            .unwrap();
        let served = base_http_server::serve_tls_connection(
            &scheduler,
            connection,
            &Hello,
            &options,
            &cancellation,
        )
        .await;
        (served, peer.join().unwrap())
    });
    block_on(scheduler.shutdown());
    result
}

// A rejected connection is aborted after the handshake without HTTP output.
fn rejected(mut peer: Peer) {
    let mut received = Vec::new();
    let _ = peer.read_to_end(&mut received);
    assert!(received.is_empty(), "{received:?}");
}

struct Hello;
impl<'h> Handler<'h, ServerContext> for Hello {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        request: Request<B>,
        context: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, io::Error> {
        let scheme = request
            .scheme
            .as_deref()
            .unwrap_or_default()
            .as_bytes()
            .to_vec();
        let mut response = Response::new(Status::OK, BufferedBody::from(scheme));
        let peer = context.peer();
        let address = peer.address().unwrap().to_string();
        response.fields.add("x-peer", address.as_str()).unwrap();
        let encrypted = peer.is_encrypted().to_string();
        response
            .fields
            .add("x-encrypted", encrypted.as_str())
            .unwrap();
        let protocol = peer.application_protocol().unwrap_or(b"none");
        response.fields.add("x-protocol", protocol).unwrap();
        Ok(response)
    }
}

#[test]
fn negotiated_http1_serves_https_requests_on_an_accepted_connection() {
    let protocols = HttpProtocols {
        require_alpn: true,
        ..Default::default()
    };
    let options = Options {
        protocols: protocols.clone(),
        ..Default::default()
    };
    let (served, (negotiated, response)) = tls_connection(
        server_config(protocols.alpn_protocols()),
        options,
        protocols.alpn_protocols(),
        |mut peer| {
            let negotiated = peer.conn.alpn_protocol().map(<[u8]>::to_vec);
            let local = peer.sock.local_addr().unwrap().to_string();
            peer.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .unwrap();
            let mut peer = BufReader::new(peer);
            let response = head(&mut peer);
            assert_eq!(response.status, 200);
            // The handler's context reports this connection.
            assert_eq!(response.get("x-peer"), Some(local.as_str()));
            assert_eq!(response.get("x-encrypted"), Some("true"));
            assert_eq!(response.get("x-protocol"), Some("http/1.1"));
            let (data, _) = body(&mut peer, &response);
            assert_eq!(peer.read(&mut [0]).unwrap(), 0);
            (negotiated, data)
        },
    );
    assert_eq!(served.unwrap(), 1);
    assert_eq!(negotiated.as_deref(), Some(b"http/1.1".as_slice()));
    assert_eq!(response, b"https");
}

#[test]
fn missing_alpn_is_rejected_when_negotiation_is_required() {
    let protocols = HttpProtocols {
        require_alpn: true,
        ..Default::default()
    };
    let options = Options {
        protocols: protocols.clone(),
        ..Default::default()
    };
    let (served, ()) = tls_connection(
        server_config(protocols.alpn_protocols()),
        options,
        Vec::new(),
        rejected,
    );
    let error = served.unwrap_err();
    assert!(matches!(
        error,
        Error::Negotiation(NegotiationError::Missing)
    ));
    assert_eq!(
        error.to_string(),
        "HTTP application protocol was not negotiated"
    );
}

#[test]
fn unsupported_negotiated_protocol_is_never_served_as_http1() {
    let (served, ()) = tls_connection(
        server_config(vec![b"h2".to_vec()]),
        Options::default(),
        vec![b"h2".to_vec()],
        rejected,
    );
    let error = served.unwrap_err();
    assert!(matches!(
        &error,
        Error::Negotiation(NegotiationError::Unsupported(name)) if name == b"h2"
    ));
    assert_eq!(
        error.to_string(),
        "unsupported HTTP application protocol: \"h2\""
    );
}

#[test]
fn invalid_http1_options_reject_a_negotiated_connection() {
    let options = Options {
        http1: base_http1::Options {
            read_size: 0,
            ..Default::default()
        },
        ..Default::default()
    };
    let (served, ()) = tls_connection(
        server_config(HttpProtocols::default().alpn_protocols()),
        options,
        HttpProtocols::default().alpn_protocols(),
        rejected,
    );
    assert!(matches!(
        served,
        Err(Error::Protocol(base_http_protocol::ProtocolError::Http1(
            base_http1::Error::Invalid(_)
        )))
    ));
}

#[test]
fn listener_counts_a_connection_without_required_alpn_as_failed() {
    let scheduler = scheduler();
    block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let cancellation = Cancellation::new();
        let peer_cancel = cancellation.clone();
        let peer = std::thread::spawn(move || {
            let result = std::panic::catch_unwind(|| {
                rejected(handshake(address, Vec::new()));
                let mut peer = handshake(address, HttpProtocols::default().alpn_protocols());
                peer.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .unwrap();
                let mut peer = BufReader::new(peer);
                let response = head(&mut peer);
                assert_eq!(body(&mut peer, &response).0, b"https");
                assert_eq!(peer.read(&mut [0]).unwrap(), 0);
            });
            peer_cancel.cancel();
            result
        });
        let options = Options {
            protocols: HttpProtocols {
                require_alpn: true,
                ..Default::default()
            },
            ..Default::default()
        };
        // The listener replaces any configured ALPN list with the enabled protocols.
        let statistics = base_http_server::Server::new(
            &Hello,
            base_http_server::Endpoint::new(listener).with_tls(server_config(vec![b"h2".to_vec()])),
            &options,
        )
        .run(&scheduler, &cancellation)
        .await
        .unwrap();
        peer.join().unwrap().unwrap();
        assert_eq!(statistics.connections, 2);
        assert_eq!(statistics.requests, 1);
        assert_eq!(statistics.failed_connections, 1);
    });
    block_on(scheduler.shutdown());
}

// Reports that a request has started, then answers once `release` is cancelled.
struct Gated {
    started: std::sync::Mutex<std::sync::mpsc::Sender<()>>,
    release: Cancellation,
}

impl<'h> Handler<'h, ServerContext> for Gated {
    type Error = io::Error;
    type Body<B: ReadableBody + 'h> = BufferedBody;
    async fn call<B: ReadableBody + 'h>(
        &self,
        _: Request<B>,
        _: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, io::Error> {
        self.started.lock().unwrap().send(()).unwrap();
        self.release.cancelled().await;
        Ok(Response::new(
            Status::OK,
            BufferedBody::from(b"done".to_vec()),
        ))
    }
}

#[test]
fn a_stop_finishes_an_https_exchange_in_progress_and_closes_idle_connections_with_close_notify() {
    let scheduler = scheduler();
    let (started, started_receiver) = std::sync::mpsc::channel();
    let handler = Gated {
        started: std::sync::Mutex::new(started),
        release: Cancellation::new(),
    };
    block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let cancellation = Cancellation::new();
        let peer = {
            let (cancellation, release) = (cancellation.clone(), handler.release.clone());
            std::thread::spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let alpn = HttpProtocols::default().alpn_protocols();
                    let mut idle = handshake(address, alpn.clone());
                    let mut slow = handshake(address, alpn);
                    slow.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                        .unwrap();
                    started_receiver.recv().unwrap();
                    assert!(cancellation.cancel_by(Some(Instant::now() + Duration::from_secs(10))));
                    // A clean close, with close_notify, reads as the end of the stream.
                    assert_eq!(idle.read(&mut [0]).unwrap(), 0);
                    release.cancel();
                    let mut slow = BufReader::new(slow);
                    let response = head(&mut slow);
                    assert_eq!(response.get("connection"), Some("close"));
                    assert_eq!(body(&mut slow, &response).0, b"done");
                    assert_eq!(slow.read(&mut [0]).unwrap(), 0);
                }));
                // A failing peer forces the server and releases the handler, so the test fails rather than waits.
                if result.is_err() {
                    cancellation.cancel();
                    release.cancel();
                }
                result
            })
        };
        let options = Options::default();
        let statistics = base_http_server::Server::new(
            &handler,
            base_http_server::Endpoint::new(listener).with_tls(server_config(Vec::new())),
            &options,
        )
        .run(&scheduler, &cancellation)
        .await
        .unwrap();
        peer.join()
            .unwrap()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        assert_eq!(statistics.requests, 1);
        assert_eq!(statistics.failed_connections, 0);
        assert_eq!(statistics.forced_connections, 0);
    });
    block_on(scheduler.shutdown());
}

#[test]
fn a_request_already_sent_over_tls_when_the_stop_arrives_is_served() {
    let scheduler = scheduler();
    block_on(async {
        let (listener, address) = listener(&scheduler).await;
        let (sent, sent_receiver) = std::sync::mpsc::channel();
        let peer = std::thread::spawn(move || {
            let mut peer = handshake(address, HttpProtocols::default().alpn_protocols());
            peer.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .unwrap();
            sent.send(()).unwrap();
            let mut peer = BufReader::new(peer);
            let response = head(&mut peer);
            assert_eq!(response.get("connection"), Some("close"));
            assert_eq!(body(&mut peer, &response).0, b"https");
            assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        });
        let never = Cancellation::never();
        let (socket, _) = scheduler.socket_accept(&listener, &never).await.unwrap();
        scheduler.socket_close(listener).await.unwrap();
        let connection =
            RustlsAcceptor::new(server_config(HttpProtocols::default().alpn_protocols()))
                .accept(&scheduler, socket, &never)
                .await
                .unwrap();
        sent_receiver.recv().unwrap();
        // Loopback delivers a write before it returns; the pause only guards a loaded host.
        std::thread::sleep(Duration::from_millis(20));
        // The request is in the transport, unread, when the stop is requested.
        let cancellation = Cancellation::new();
        cancellation.cancel_by(None);
        let served = base_http_server::serve_tls_connection(
            &scheduler,
            connection,
            &Hello,
            &Options::default(),
            &cancellation,
        )
        .await;
        assert_eq!(served.unwrap(), 1);
        peer.join().unwrap();
    });
    block_on(scheduler.shutdown());
}
