// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The `h2` crate's client against a Base server.

use base_endpoint::tls::{Acceptor, Configuration};
use base_http::{
    Request, Response, Status,
    body::{BufferedBody, ReadableBody},
};
use base_http_protocol::{HttpProtocol, HttpProtocols, Plaintext};
use base_http_server::{Endpoint, Handler, Options, Server, ServerContext};
use base_scheduler::{Cancellation, SocketLocalAddress};
use base_scheduler_native::{NativeOptions, NativeScheduler};
use bytes::Bytes;
use rcgen::{CertifiedKey, KeyPair};
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use std::{
    convert::Infallible,
    net::SocketAddr,
    sync::{Arc, mpsc},
};
use tokio_rustls::TlsConnector;

/// Echoes every request's body as it arrives, flow control and all.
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
        Ok(Response::new(Status::OK, request.body))
    }
}

/// Answers every request with the application protocol its connection
/// negotiated, the server's end of ALPN.
struct Negotiated;

impl<'h> Handler<'h, ServerContext> for Negotiated {
    type Error = Infallible;
    type Body<B: ReadableBody + 'h> = BufferedBody;

    async fn call<B: ReadableBody + 'h>(
        &self,
        _: Request<B>,
        context: &mut ServerContext,
        _: &Cancellation,
    ) -> Result<Response<BufferedBody>, Infallible> {
        let protocol = context.peer().application_protocol().unwrap_or_default();
        Ok(Response::new(
            Status::OK,
            BufferedBody::from(protocol.to_vec()),
        ))
    }
}

/// The crypto provider of the `h2` peer's rustls: aws-lc-rs, which
/// base-endpoint also uses, named rather than taken from the process default.
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// Run a Base server with prior knowledge on its own thread until `stop`.
fn server(stop: Cancellation) -> (SocketAddr, std::thread::JoinHandle<()>) {
    let (sender, address) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let scheduler = NativeScheduler::with_options(NativeOptions {
            worker_count: 1,
            ..Default::default()
        })
        .unwrap();
        let options = Options {
            protocols: HttpProtocols {
                enabled: vec![HttpProtocol::Http2],
                plaintext: Plaintext::Http2,
                require_alpn: false,
            },
            ..Options::default()
        };
        futures_lite::future::block_on(async {
            let endpoint = Endpoint::bind(&scheduler, "127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            sender
                .send(scheduler.socket_local_address(endpoint.listener()).unwrap())
                .unwrap();
            Server::new(&Echo, endpoint, &options)
                .run(&scheduler, &stop)
                .await
                .unwrap();
        });
        futures_lite::future::block_on(scheduler.shutdown());
    });
    (address.recv().unwrap(), thread)
}

/// Run a Base server over TLS with `identity` on its own thread until
/// `stop`, offering `h2`, then `http/1.1`, and requiring ALPN.
fn tls_server(
    stop: Cancellation,
    identity: &CertifiedKey<KeyPair>,
) -> (SocketAddr, std::thread::JoinHandle<()>) {
    let identity = base_endpoint::tls::Identity::parse_pem(
        identity.cert.pem().as_bytes(),
        identity.signing_key.serialize_pem().as_bytes(),
    )
    .unwrap();
    let acceptor = Acceptor::new(&Configuration::new().with_identity(identity)).unwrap();
    let (sender, address) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let scheduler = NativeScheduler::with_options(NativeOptions {
            worker_count: 1,
            ..Default::default()
        })
        .unwrap();
        let options = Options {
            protocols: HttpProtocols {
                enabled: vec![HttpProtocol::Http2, HttpProtocol::Http1],
                plaintext: Plaintext::Http1,
                require_alpn: true,
            },
            ..Options::default()
        };
        futures_lite::future::block_on(async {
            let endpoint = Endpoint::bind(&scheduler, "127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            sender
                .send(scheduler.socket_local_address(endpoint.listener()).unwrap())
                .unwrap();
            Server::new(&Negotiated, endpoint.with_tls(acceptor), &options)
                .run(&scheduler, &stop)
                .await
                .unwrap();
        });
        futures_lite::future::block_on(scheduler.shutdown());
    });
    (address.recv().unwrap(), thread)
}

const ECHO: &str = "http://localhost/echo";

/// A client, and its connection's task, which ends with the connection.
async fn client(
    address: SocketAddr,
) -> (
    h2::client::SendRequest<Bytes>,
    tokio::task::JoinHandle<Result<(), h2::Error>>,
) {
    let socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let (client, connection) = h2::client::handshake(socket).await.unwrap();
    (client, tokio::spawn(connection))
}

async fn exchange(
    client: &mut h2::client::SendRequest<Bytes>,
    method: http::Method,
    uri: &str,
    body: Option<Bytes>,
) -> (http::StatusCode, Vec<u8>) {
    let request = http::Request::builder()
        .method(method)
        .uri(uri)
        .body(())
        .unwrap();
    let mut client = client.clone().ready().await.unwrap();
    let (response, mut stream) = client.send_request(request, body.is_none()).unwrap();
    let sending = async {
        let Some(mut body) = body else { return };
        // Send as the server's windows allow.
        while !body.is_empty() {
            stream.reserve_capacity(body.len());
            let capacity = std::future::poll_fn(|context| stream.poll_capacity(context))
                .await
                .unwrap()
                .unwrap();
            let chunk = body.split_to(capacity.min(body.len()));
            stream.send_data(chunk, body.is_empty()).unwrap();
        }
    };
    let receiving = async {
        let response = response.await.unwrap();
        let status = response.status();
        let mut body = response.into_body();
        let mut received = Vec::new();
        while let Some(chunk) = body.data().await {
            let chunk = chunk.unwrap();
            body.flow_control().release_capacity(chunk.len()).unwrap();
            received.extend_from_slice(&chunk);
        }
        (status, received)
    };
    let ((), result) = tokio::join!(sending, receiving);
    result
}

#[test]
fn an_h2_client_exchanges_with_a_base_server() {
    let stop = Cancellation::new();
    let (address, thread) = server(stop.clone());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (mut client, connection) = client(address).await;
        let (status, body) = exchange(&mut client, http::Method::GET, ECHO, None).await;
        assert_eq!((status, body.len()), (http::StatusCode::OK, 0));
        // A body larger than every window, echoed as it streams.
        let upload: Bytes = (0..(1 << 20) as u32).map(|i| (i % 251) as u8).collect();
        let (status, body) =
            exchange(&mut client, http::Method::POST, ECHO, Some(upload.clone())).await;
        assert_eq!(status, http::StatusCode::OK);
        assert_eq!(body, upload);
        // Many concurrent streams on one connection.
        let exchanges = (0..64u8).map(|i| {
            let mut client = client.clone();
            async move {
                let body = Bytes::from(vec![i; 1000 + usize::from(i)]);
                let echoed =
                    exchange(&mut client, http::Method::POST, ECHO, Some(body.clone())).await;
                assert_eq!(echoed, (http::StatusCode::OK, body.to_vec()));
            }
        });
        let tasks: Vec<_> = exchanges.map(tokio::spawn).collect();
        for task in tasks {
            task.await.unwrap();
        }
        // A graceful stop: the client answers the drain's PING, so the
        // connection ends well before the drain timeout, without error.
        let started = std::time::Instant::now();
        stop.cancel_by(None);
        drop(client);
        connection.await.unwrap().unwrap();
        assert!(started.elapsed() < std::time::Duration::from_millis(500));
    });
    thread.join().unwrap();
}

#[test]
fn an_h2_client_negotiates_h2_with_a_base_server_over_tls() {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let stop = Cancellation::new();
    let (address, thread) = tls_server(stop.clone(), &identity);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut roots = RootCertStore::empty();
        roots.add(identity.cert.der().clone()).unwrap();
        let mut config = ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        // Only `h2`, so that the server must select it or refuse the client.
        config.alpn_protocols = vec![b"h2".to_vec()];
        let socket = tokio::net::TcpStream::connect(address).await.unwrap();
        let tls = TlsConnector::from(Arc::new(config))
            .connect(ServerName::try_from("localhost").unwrap(), socket)
            .await
            .unwrap();
        // The client's end of the negotiation.
        assert_eq!(tls.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
        let (mut client, connection) = h2::client::handshake(tls).await.unwrap();
        let connection = tokio::spawn(connection);
        let (status, body) = exchange(
            &mut client,
            http::Method::GET,
            "https://localhost/negotiated",
            None,
        )
        .await;
        // The server's end: the protocol its connection negotiated.
        assert_eq!((status, body), (http::StatusCode::OK, b"h2".to_vec()));
        stop.cancel_by(None);
        drop(client);
        connection.await.unwrap().unwrap();
    });
    thread.join().unwrap();
}
