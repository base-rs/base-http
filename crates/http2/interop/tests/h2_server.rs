// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A Base client against the `h2` crate's server.

use base_endpoint::tls::{Configuration, Connector, TrustStore};
use base_http::{
    Method, Request, Status, Version,
    body::{BufferedBody, EmptyBody, ReadableBody},
};
use base_http_client::{Client, Endpoint, Options, SecurityFor};
use base_http_fixtures::body::collect;
use base_http_protocol::{HttpProtocol, HttpProtocols, Plaintext};
use base_scheduler::{Cancellation, Clock};
use base_scheduler_native::NativeScheduler;
use bytes::Bytes;
use futures_lite::future::{block_on, zip};
use rcgen::{CertifiedKey, KeyPair};
use rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};
use tokio_rustls::TlsAcceptor;

/// What the server saw: the most streams open at once.
#[derive(Default)]
struct Seen {
    open: AtomicUsize,
    most: AtomicUsize,
}

/// The crypto provider of the `h2` peer's rustls: aws-lc-rs, which
/// base-endpoint also uses, named rather than taken from the process default.
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// Run an `h2` server for one connection on its own thread. It answers each
/// request with its path, then its body, echoed as it arrives, then the
/// trailer `x-echo: done`.
fn server(
    concurrent_stream_count_limit: u32,
    seen: Arc<Seen>,
) -> (SocketAddr, std::thread::JoinHandle<()>) {
    let (sender, address) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            sender.send(listener.local_addr().unwrap()).unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            let mut connection = h2::server::Builder::new()
                .max_concurrent_streams(concurrent_stream_count_limit)
                .handshake::<_, Bytes>(socket)
                .await
                .unwrap();
            let mut tasks = Vec::new();
            // Accepting also drives the connection, until the client goes away.
            while let Some(accepted) = connection.accept().await {
                let (request, respond) = accepted.unwrap();
                tasks.push(tokio::spawn(echo(request, respond, seen.clone())));
            }
            for task in tasks {
                task.await.unwrap();
            }
        });
    });
    (address.recv().unwrap(), thread)
}

/// Run an `h2` server over TLS with `identity` for one connection on its own
/// thread, offering only `h2`, so that the client must select it or be
/// refused. It sends the application protocol its end negotiated, then
/// answers as [`server`]'s does.
fn tls_server(
    identity: &CertifiedKey<KeyPair>,
) -> (
    SocketAddr,
    mpsc::Receiver<Option<Vec<u8>>>,
    std::thread::JoinHandle<()>,
) {
    let mut config = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![identity.cert.der().clone()],
            PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der()).into(),
        )
        .unwrap();
    config.alpn_protocols = vec![b"h2".to_vec()];
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let (sender, address) = mpsc::channel();
    let (negotiated, received) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            sender.send(listener.local_addr().unwrap()).unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            let tls = acceptor.accept(socket).await.unwrap();
            // The server's end of the negotiation.
            negotiated
                .send(tls.get_ref().1.alpn_protocol().map(<[u8]>::to_vec))
                .unwrap();
            let mut connection = h2::server::handshake(tls).await.unwrap();
            let mut tasks = Vec::new();
            while let Some(accepted) = connection.accept().await {
                let (request, respond) = accepted.unwrap();
                tasks.push(tokio::spawn(echo(request, respond, Arc::default())));
            }
            for task in tasks {
                task.await.unwrap();
            }
        });
    });
    (address.recv().unwrap(), received, thread)
}

async fn echo(
    request: http::Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
    seen: Arc<Seen>,
) {
    let open = seen.open.fetch_add(1, Ordering::SeqCst) + 1;
    seen.most.fetch_max(open, Ordering::SeqCst);
    // Hold the stream open a while, so that concurrent requests overlap.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let (head, mut body) = request.into_parts();
    let response = http::Response::builder().status(200).body(()).unwrap();
    let mut sending = respond.send_response(response, false).unwrap();
    sending
        .send_data(Bytes::from(head.uri.path().to_owned()), false)
        .unwrap();
    while let Some(data) = body.data().await {
        let data = data.unwrap();
        body.flow_control().release_capacity(data.len()).unwrap();
        sending.send_data(data, false).unwrap();
    }
    let mut trailers = http::HeaderMap::new();
    trailers.insert("x-echo", "done".parse().unwrap());
    sending.send_trailers(trailers).unwrap();
    seen.open.fetch_sub(1, Ordering::SeqCst);
}

/// Run `application` with a client speaking HTTP/2 by prior knowledge, with
/// at most `connections` connections, then close the client, which drains
/// them. The pool opens another connection once the server's limit on
/// concurrent streams fills one; these servers accept only one.
fn run(
    address: SocketAddr,
    connections: usize,
    application: impl for<'scope> AsyncFnOnce(&Client<'scope>),
) {
    let options = Options {
        protocols: HttpProtocols {
            enabled: vec![HttpProtocol::Http2],
            plaintext: Plaintext::Http2,
            require_alpn: false,
        },
        pool: base_pool::Options {
            resource_count_limit: connections,
            ..Default::default()
        },
        ..Options::default()
    };
    run_with(Endpoint::new(address), options, application);
}

/// Run `application` as [`run`] does, with a client of `endpoint` and
/// `options`.
fn run_with<Security: SecurityFor<NativeScheduler> + 'static>(
    endpoint: Endpoint<Security>,
    options: Options,
    application: impl for<'scope> AsyncFnOnce(&Client<'scope>),
) {
    let scheduler = NativeScheduler::new().unwrap();
    block_on(async {
        let (client, driver) = Client::new(&scheduler, endpoint, options).unwrap();
        let lifetime = Cancellation::new();
        let application = async {
            application(&client).await;
            client.begin_close();
        };
        let finished = scheduler
            .timeout_local(
                Duration::from_secs(15),
                zip(driver.run(&scheduler, &lifetime), application),
            )
            .await;
        scheduler.shutdown().await;
        let (driven, ()) = finished.expect("the client did not finish within 15 s");
        driven.unwrap();
    });
}

// Send `body` to `path`, returning the echo and its trailer.
async fn exchange(
    client: &Client<'_>,
    path: &str,
    body: impl ReadableBody + 'static,
) -> (Vec<u8>, Option<String>) {
    let request = Request::new(Method::POST, path, body);
    let mut response = client.call(request, &Cancellation::never()).await.unwrap();
    assert_eq!(response.metadata.status, Status::OK);
    let collected = collect(&mut response.body, &Cancellation::never())
        .await
        .unwrap();
    let trailer = collected
        .trailers
        .and_then(|trailers| trailers.values("x-echo").next().map(<[u8]>::to_vec))
        .map(|value| String::from_utf8(value).unwrap());
    (collected.data, trailer)
}

#[test]
fn requests_are_multiplexed_and_echoed_with_trailers() {
    let seen = Arc::new(Seen::default());
    let (address, server) = server(100, seen.clone());
    run(address, 32, async |client| {
        let paths: Vec<String> = (0..6).map(|index| format!("/{index}")).collect();
        let exchanges = paths.iter().map(|path| {
            let body = BufferedBody::from(format!(" body of {path}"));
            exchange(client, path, body)
        });
        let echoes = futures_util::future::join_all(exchanges).await;
        for (path, (data, trailer)) in paths.iter().zip(echoes) {
            assert_eq!(data, format!("{path} body of {path}").into_bytes());
            assert_eq!(trailer.as_deref(), Some("done"));
        }
        assert_eq!(client.pool_stats().total(), 1);
    });
    server.join().unwrap();
    assert!(seen.most.load(Ordering::SeqCst) > 1);
}

#[test]
fn bodies_larger_than_the_windows_flow_both_ways() {
    let (address, server) = server(100, Arc::default());
    // Several times the initial windows of 65,535 bytes, in both directions.
    let data: Vec<u8> = (0..400_000u32).map(|index| index as u8).collect();
    let expected = [&b"/large"[..], &data].concat();
    run(address, 32, async |client| {
        let (echo, trailer) = exchange(client, "/large", BufferedBody::from(data.clone())).await;
        assert_eq!(echo.len(), expected.len());
        assert!(echo == expected);
        assert_eq!(trailer.as_deref(), Some("done"));
    });
    server.join().unwrap();
}

#[test]
fn admission_follows_the_servers_limit_on_concurrent_streams() {
    let seen = Arc::new(Seen::default());
    let (address, server) = server(2, seen.clone());
    let get = async |client: &Client<'_>, path: &str| {
        let request = Request::new(Method::GET, path, EmptyBody);
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        collect(&mut response.body, &Cancellation::never())
            .await
            .unwrap()
            .data
    };
    run(address, 1, async |client| {
        // The first response follows the server's SETTINGS, so the client
        // knows the limit before the others.
        assert_eq!(get(client, "/first").await, b"/first");
        let paths: Vec<String> = (0..6).map(|index| format!("/{index}")).collect();
        let exchanges = paths.iter().map(|path| get(client, path));
        let echoes = futures_util::future::join_all(exchanges).await;
        for (path, data) in paths.iter().zip(echoes) {
            assert_eq!(data, path.as_bytes());
        }
        assert_eq!(client.pool_stats().total(), 1);
    });
    server.join().unwrap();
    assert_eq!(seen.most.load(Ordering::SeqCst), 2);
}

#[test]
fn a_base_client_negotiates_h2_with_an_h2_server_over_tls() {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let (address, negotiated, server) = tls_server(&identity);
    let trust = TrustStore::parse_pem(identity.cert.pem().as_bytes()).unwrap();
    let connector = Connector::new(&Configuration::new().with_trust_store(trust)).unwrap();
    // Offering `h2`, then `http/1.1`, and requiring ALPN, the client speaks
    // HTTP/2 only when ALPN selects `h2`: `http/1.1` would select HTTP/1,
    // and no protocol would fail the connection.
    let options = Options {
        protocols: HttpProtocols {
            enabled: vec![HttpProtocol::Http2, HttpProtocol::Http1],
            plaintext: Plaintext::Http1,
            require_alpn: true,
        },
        ..Options::default()
    };
    let endpoint = Endpoint::new(address).with_tls(connector, "localhost");
    run_with(endpoint, options, async |client| {
        let request = Request::new(Method::GET, "/negotiated", EmptyBody);
        let mut response = client.call(request, &Cancellation::never()).await.unwrap();
        // The client's end: the engine its negotiation selected.
        assert_eq!(response.metadata.version, Some(Version::Http2));
        let collected = collect(&mut response.body, &Cancellation::never())
            .await
            .unwrap();
        assert_eq!(collected.data, b"/negotiated");
    });
    server.join().unwrap();
    // The server's end of the negotiation.
    assert_eq!(negotiated.recv().unwrap().as_deref(), Some(&b"h2"[..]));
}
