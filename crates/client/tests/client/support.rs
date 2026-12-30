// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// A server scripted from the sans-I/O HTTP/2 connection, named by its path so
// that the `allocations` target, which includes this file by its path, finds it.
#[cfg(feature = "http2")]
#[path = "support/http2.rs"]
pub mod http2;

use base_http_client::{Client, Endpoint, Options, SecurityFor};
use base_scheduler::{Cancellation, Clock};
use base_scheduler_native::NativeScheduler;
use futures_lite::future::{block_on, zip};
use std::{
    io::{BufRead, BufReader, Read},
    net::{SocketAddr, TcpListener, TcpStream},
    thread,
    time::Duration,
};

pub fn peer(
    work: impl FnOnce(TcpListener) + Send + 'static,
) -> (SocketAddr, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    (address, thread::spawn(move || work(listener)))
}

pub fn head(stream: &mut impl BufRead) -> String {
    let mut fields = String::new();
    loop {
        let mut line = String::new();
        assert_ne!(
            stream.read_line(&mut line).unwrap(),
            0,
            "EOF before request fields"
        );
        fields.push_str(&line);
        if line == "\r\n" {
            return fields;
        }
    }
}

/// Accept the client's connection, failing after 10 s rather than waiting for
/// one that never comes.
pub fn accept(listener: &TcpListener) -> BufReader<TcpStream> {
    listener.set_nonblocking(true).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let stream = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out accepting client"
                );
                thread::sleep(Duration::from_millis(1));
            }
            Err(error) => panic!("accept: {error}"),
        }
    };
    stream.set_nonblocking(false).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    BufReader::new(stream)
}

/// Read until the client closes its side of the connection.
pub fn remainder(stream: &mut impl Read) -> Vec<u8> {
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).unwrap();
    bytes
}

pub use base_http_fixtures::{body::payload, error_chain as chain};

/// Keep polling `work`, such as a call, which makes progress only while it is
/// polled, until `point` is reached, such as the peer receiving its request.
/// Panics if `work` finishes first.
pub async fn drive_until<W, T>(work: &mut W, point: impl std::future::Future<Output = T>) -> T
where
    W: std::future::Future + Unpin,
{
    let mut point = std::pin::pin!(point);
    std::future::poll_fn(|cx| {
        if std::pin::Pin::new(&mut *work).poll(cx).is_ready() {
            panic!("the work finished before the point was reached");
        }
        point.as_mut().poll(cx)
    })
    .await
}

/// Run a client with a single pooled connection beside its driver, then require that every connection was retired.
pub fn run_endpoint<Sec: SecurityFor<NativeScheduler> + 'static>(
    endpoint: Endpoint<Sec>,
    options: Options,
    application: impl for<'scope> AsyncFnOnce(Client<'scope>),
) {
    run_endpoint_in(Root::Native, endpoint, options, application);
}

/// What polls a test's client and its driver.
pub enum Root {
    /// `NativeScheduler::block_on`, which gives each of their polls the scheduler's budget, as a task's are.
    Native,
    /// `futures_lite::future::block_on`, which sets no budget: for the allocation tests, since `NativeScheduler::block_on` allocates each time its root waits, as base-scheduler-native 0.10.0 does. Only the `allocations` target, which includes this file by its path, uses it.
    #[allow(dead_code)]
    Unbudgeted,
}

/// As [`run_endpoint`], with the client and its driver polled by `root`.
pub fn run_endpoint_in<Sec: SecurityFor<NativeScheduler> + 'static>(
    root: Root,
    endpoint: Endpoint<Sec>,
    options: Options,
    application: impl for<'scope> AsyncFnOnce(Client<'scope>),
) {
    let scheduler = NativeScheduler::new().unwrap();
    let run = async {
        let lifetime = Cancellation::new();
        let options = Options {
            pool: base_pool::Options {
                resource_count_limit: 1,
                ..Default::default()
            },
            ..options
        };
        let (client, driver) = Client::new(&scheduler, endpoint, options).unwrap();
        let stats = client.clone();
        // Bound a broken test: on expiry the driver and the application are dropped, closing their connections, and the scheduler still shuts down before the test fails.
        let finished = scheduler
            .timeout_local(
                Duration::from_secs(15),
                zip(driver.run(&scheduler, &lifetime), application(client)),
            )
            .await;
        scheduler.shutdown().await;
        let (driven, ()) = finished.expect("the client and its driver did not finish within 15 s");
        driven.unwrap();
        assert_eq!(stats.pool_stats().total(), 0);
    };
    match root {
        Root::Native => scheduler.block_on(run),
        Root::Unbudgeted => block_on(run),
    }
}

/// Run a client that never dials. Its driver is dropped without being polled.
pub fn unconnected(application: impl for<'scope> AsyncFnOnce(Client<'scope>)) {
    let scheduler = NativeScheduler::new().unwrap();
    block_on(async {
        let endpoint = Endpoint::new("127.0.0.1:1".parse().unwrap());
        let (client, driver) = Client::new(&scheduler, endpoint, Options::default()).unwrap();
        application(client).await;
        drop(driver);
        scheduler.shutdown().await;
    });
}

// The tests' crypto provider, named rather than taken from the process, whose
// default a build with two providers' features cannot choose.
pub fn provider() -> std::sync::Arc<rustls::crypto::CryptoProvider> {
    std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

// A client and a server TLS configuration for `localhost` that only negotiate
// TLS 1.2 (when `tls12` is true) or TLS 1.3.
pub fn configs(
    tls12: bool,
) -> (
    std::sync::Arc<rustls::ClientConfig>,
    std::sync::Arc<rustls::ServerConfig>,
) {
    use rustls::{ClientConfig, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};
    use std::sync::Arc;
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert = identity.cert.der().clone();
    let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
    let mut roots = RootCertStore::empty();
    roots.add(cert.clone()).unwrap();
    let versions = if tls12 {
        &[&rustls::version::TLS12][..]
    } else {
        &[&rustls::version::TLS13][..]
    };
    let client = ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let server = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(versions)
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key.into())
        .unwrap();
    (Arc::new(client), Arc::new(server))
}
