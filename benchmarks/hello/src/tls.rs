// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The HTTPS backends. Base and Hyper share one rustls configuration: TLS 1.3
//! only, ALPN `http/1.1`, the ring provider named explicitly rather than taken
//! from the process, and a fixed ECDSA P-256 identity for `localhost`, so that
//! clients can verify it.

use base_endpoint::tls::Acceptor;
use base_http_server::{Endpoint, Server};
use base_scheduler::{
    Cancellation, Clock, Parent, SocketAccept, SocketClose, SocketLocalAddress, SocketPeerAddress,
    SocketRegistration, SocketSetOption, SocketStreamReading, SocketStreamWriting, TcpNoDelay,
};
use rustls::{
    ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{net::TcpListener, sync::Arc};

use crate::{Hello, Result, ready};

/// A self-signed certificate for `localhost`, valid from 2026 until 2126.
pub const CERTIFICATE: &str = include_str!("localhost.pem");

const PRIVATE_KEY: &str = include_str!("localhost.key");

/// The servers' configuration, hand-written so that every tree measured serves the same TLS.
pub fn server_config() -> Arc<ServerConfig> {
    let certificate = CertificateDer::from_pem_slice(CERTIFICATE.as_bytes()).unwrap();
    let key = PrivateKeyDer::from_pem_slice(PRIVATE_KEY.as_bytes()).unwrap();
    // Deprecated for lacking post-quantum key exchange; kept so that results compare with earlier ring measurements.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let mut config = ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();
    // Base replaces this with its enabled protocols, the same list.
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Arc::new(config)
}

// As `base_server`, encrypting every connection.
pub async fn base_server<'p, P, S>(parent: P, options: &'p base_http_server::Options) -> Result<()>
where
    P: Parent<'p, Scheduler = S>,
    S: SocketRegistration
        + SocketAccept
        + Clock
        + SocketSetOption<TcpNoDelay>
        + SocketStreamReading
        + SocketStreamWriting
        + SocketClose
        + SocketPeerAddress
        + SocketLocalAddress
        + Sync
        + 'p,
    S::Socket: Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0")?;
    ready(&listener)?;
    let listener = parent.scheduler().register_listener(listener)?;
    let endpoint = Endpoint::new(listener).with_tls(Acceptor::from_rustls(server_config()));
    Server::new(&Hello, endpoint, options)
        .run(parent, &Cancellation::never())
        .await?;
    Ok(())
}
