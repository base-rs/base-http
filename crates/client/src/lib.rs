// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Endpoint-scoped clients with explicit, supervised protocol progress.
#![doc = include_str!("../readme.md")]
#![forbid(unsafe_code)]

mod call;
mod connection;
mod driver;
mod error;
mod observer;
mod reuse;
mod sink;
mod writable;
pub use writable::{PendingResponse, RequestBodyWriter, StreamingResponseBody, WritableRequest};

use connection::Connection;
pub use connection::SecurityFor;
pub use driver::Driver;

/// The HTTP engines this client is built with, which its [`Options::protocols`]
/// select among: HTTP/1 always, and HTTP/2 with the `http2` feature.
pub const ENGINES: &[base_http_protocol::HttpProtocol] = &[
    base_http_protocol::HttpProtocol::Http1,
    #[cfg(feature = "http2")]
    base_http_protocol::HttpProtocol::Http2,
];
pub use error::Error;

use base_http::{Authority, Scheme};
use base_pool::MultiplexPool;
use base_scheduler::{
    Clock, SocketClose, SocketConnect, SocketOpen, SocketSetOption, SocketStreamReading,
    SocketStreamWriting, TcpNoDelay,
};
use driver::Queue;
use std::{
    net::SocketAddr,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

/// A resolved HTTP endpoint. Its HTTP policy is independent of TLS identity and the address used to establish the underlying transport. Its security is [`Plaintext`] until [`with_tls`](Endpoint::with_tls) makes it [`Tls`], or [`with_optional_tls`](Endpoint::with_optional_tls) chooses at runtime.
#[derive(Clone, Debug)]
pub struct Endpoint<Security = Plaintext> {
    pub address: SocketAddr,
    pub authority: Authority,
    security: Security,
}

/// An [`Endpoint`]'s security when it connects unencrypted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Plaintext;

/// An [`Endpoint`]'s security when it encrypts each connection with its connector, such as base-endpoint's `tls::Connector`, verifying the server as `server_name`.
#[derive(Clone, Debug)]
pub struct Tls<C> {
    connector: C,
    server_name: String,
}
impl<C> Tls<C> {
    /// Encrypt with `connector`, any `Clone` implementation of base-endpoint's `TlsConnect` and `TlsAlpn`, verifying the server as `server_name`. The client replaces the connector's ALPN protocols with those of [`Options::protocols`], once, and each connection clones the result.
    pub fn new(connector: C, server_name: impl Into<String>) -> Self {
        Self {
            connector,
            server_name: server_name.into(),
        }
    }
}

impl Endpoint {
    pub fn new(address: SocketAddr) -> Self {
        Self {
            address,
            authority: address.to_string().into(),
            security: Plaintext,
        }
    }
    /// Enable HTTPS through `connector`, verifying the server as `server_name`, as [`Tls::new`] describes.
    pub fn with_tls<C>(self, connector: C, server_name: impl Into<String>) -> Endpoint<Tls<C>> {
        self.with_security(Tls::new(connector, server_name))
    }
    /// Choose at runtime: `Some` enables HTTPS as [`with_tls`](Self::with_tls) does, and `None` keeps plaintext, with one endpoint type either way.
    pub fn with_optional_tls<C>(self, tls: Option<Tls<C>>) -> Endpoint<Option<Tls<C>>> {
        self.with_security(tls)
    }
    fn with_security<Security>(self, security: Security) -> Endpoint<Security> {
        Endpoint {
            address: self.address,
            authority: self.authority,
            security,
        }
    }
}
impl<Sec: Security> Endpoint<Sec> {
    /// `"https"` when the endpoint's security encrypts, otherwise `"http"`.
    pub fn scheme(&self) -> &'static str {
        scheme(self.security.encrypted())
    }
}

fn scheme(encrypted: bool) -> &'static str {
    if encrypted { "https" } else { "http" }
}

// The scheme constant, so requests need not convert the text.
fn request_scheme(encrypted: bool) -> Scheme {
    if encrypted {
        Scheme::HTTPS
    } else {
        Scheme::HTTP
    }
}

// `SecurityFor` needs no seal of its own: its hidden `establish` takes an `Establishment`, which no other crate can name. Keep `Establishment` unexported, or seal `SecurityFor` over the scheduler as the server's is.
mod sealed {
    pub trait Sealed {}
}
impl sealed::Sealed for Plaintext {}
impl<C> sealed::Sealed for Tls<C> {}
impl<C> sealed::Sealed for Option<Tls<C>> {}

/// An [`Endpoint`]'s security: [`Plaintext`], [`Tls`], or `Option<Tls<C>>`, whose `Some` or `None` is chosen at runtime. It gives the endpoint's scheme without a scheduler.
///
/// Sealed: only these three implement it; other crates can use it in bounds but not implement it.
pub trait Security: sealed::Sealed + Clone + Send + Sync {
    #[doc(hidden)]
    fn encrypted(&self) -> bool;
}
impl Security for Plaintext {
    fn encrypted(&self) -> bool {
        false
    }
}
impl<C: Clone + Send + Sync> Security for Tls<C> {
    fn encrypted(&self) -> bool {
        true
    }
}
impl<C: Clone + Send + Sync> Security for Option<Tls<C>> {
    fn encrypted(&self) -> bool {
        self.is_some()
    }
}

#[derive(Clone, Debug)]
pub struct Options {
    pub pool: base_pool::Options,
    pub http1: base_http1::Options,
    /// HTTP/2 connections' settings and limits.
    #[cfg(feature = "http2")]
    pub http2: base_http2::Options,
    /// HTTP engine selection, shared by plain and encrypted establishment.
    pub protocols: base_http_protocol::HttpProtocols,
    /// Bound accepted requests, including those still uploading and unread
    /// responses.
    pub request_count_limit: usize,
    /// Disable Nagle's algorithm on each TCP connection, so small writes such
    /// as streamed frames are not held back waiting for acknowledgement. This
    /// is a best-effort latency hint: a socket that rejects it remains usable.
    pub tcp_nodelay: bool,
    /// How long closing a connection may take: the client ends its output,
    /// over TLS with `close_notify`, so the server reads the end of the
    /// stream, for at most this long, then closes. When it passes, output the
    /// socket has not accepted is discarded; `close_notify` is a courtesy, not
    /// a requirement. Every close the client makes is bounded by it, whether
    /// the connection retires, is closed with the client, or is stopped
    /// gracefully, so a server that has stopped reading cannot hold it. Unlike
    /// the server, the client does not read and discard input before closing.
    ///
    /// Zero is a hard close: ending the output gets one attempt, then the rest
    /// is discarded. Over TLS that sends no `close_notify` in practice, since
    /// the attempt queues it and the close discards it before the transport
    /// can send it; over plain TCP the FIN still goes out. A time too large
    /// for the scheduler's clock waits until the output ends, or a stop is
    /// forced. Forcing a stop ends a close at once.
    ///
    /// A connection whose request was cut short, as by an abandoned or failed
    /// exchange, closes at once without ending its output, whatever this is.
    /// HTTP/1 requests are never close-delimited, so their framing already
    /// shows the server a truncated body; over TLS, closing at once sends no
    /// `close_notify` and waits for nothing.
    pub close_time: Duration,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            pool: base_pool::Options::default(),
            http1: base_http1::Options::default(),
            #[cfg(feature = "http2")]
            http2: base_http2::Options::default(),
            protocols: base_http_protocol::HttpProtocols::default(),
            request_count_limit: 1024,
            tcp_nodelay: true,
            close_time: Duration::from_secs(2),
        }
    }
}
impl Options {
    pub fn validate(&self) -> Result<(), Error> {
        self.pool.validate()?;
        self.http1.validate()?;
        if self.request_count_limit == 0 {
            return Err(Error::InvalidOptions);
        }
        Ok(())
    }
}

/// Durable remote-server interface. Clones share connection admission and
/// supervision. `call` sends a request with a body to pull from; `open` lends
/// direct HTTP/1 directions for writing one imperatively. Both run in the
/// calling task.
/// Neither operation chooses a process-global scheduler.
///
/// `'scope` is the scheduler borrow, and it also bounds the request bodies and interim observers that calls queue for the driver. The client and its driver share that queue, so neither can outlive the scheduler. The type is invariant over `'scope`: shortening it would let a call queue a body that borrows shorter-lived data for a driver that keeps running after the data is gone.
///
/// To keep a client for longer, give the scheduler a longer life. Create it at the application root and store the client in a struct generic over `'scope`, or use a scheduler that lives for `'static`, whose `Client<'static>` can be stored anywhere.
pub struct Client<'scope> {
    address: SocketAddr,
    authority: Authority,
    encrypted: bool,
    queue: Arc<Queue<'scope>>,
    pool: MultiplexPool<Connection<'scope>>,
    context: Arc<driver::Context<'scope>>,
}
impl<'scope> Client<'scope> {
    /// Construct without dialing. Poll the returned driver concurrently with calls, choosing where its connections run when it is run. Bodies may borrow for the driver's scope. The endpoint's security moves into the driver, so the client's type does not depend on it; a TLS connector's ALPN protocols are set here, once, from [`Options::protocols`], and a connector that refuses them is [`Error::Alpn`].
    pub fn new<S, Sec>(
        scheduler: &'scope S,
        endpoint: Endpoint<Sec>,
        options: Options,
    ) -> Result<(Self, Driver<'scope>), Error>
    where
        S: SocketOpen
            + SocketConnect
            + SocketClose
            + SocketSetOption<TcpNoDelay>
            + SocketStreamReading
            + SocketStreamWriting
            + Clock
            + 'scope,
        S::Socket: 'static,
        Sec: SecurityFor<S> + 'scope,
    {
        options.validate()?;
        // Only the engines this client is built with are offered.
        let protocols = options.protocols.alpn_protocols(ENGINES);
        let protocols: Vec<&[u8]> = protocols.iter().map(Vec::as_slice).collect();
        let security = endpoint
            .security
            .with_alpn_protocols(&protocols)
            .map_err(|error| Error::Alpn(Arc::new(error)))?;
        let (address, authority) = (endpoint.address, endpoint.authority);
        let encrypted = security.encrypted();
        let driver::ClientParts {
            queue,
            pool,
            driver,
            context,
        } = driver::make(
            scheduler,
            Endpoint {
                address,
                authority: authority.clone(),
                security,
            },
            options,
        );
        Ok((
            Self {
                address,
                authority,
                encrypted,
                queue,
                pool,
                context,
            },
            driver,
        ))
    }
    /// The address the client connects to.
    pub fn address(&self) -> SocketAddr {
        self.address
    }
    /// The authority requests use when they give none.
    pub fn authority(&self) -> &Authority {
        &self.authority
    }
    /// `https` when the endpoint's connections are encrypted, otherwise `http`.
    pub fn scheme(&self) -> &'static str {
        scheme(self.encrypted)
    }
    // The scheme constant, so requests need not convert the text.
    pub(crate) fn request_scheme(&self) -> Scheme {
        request_scheme(self.encrypted)
    }
    pub fn pool_stats(&self) -> base_pool::Stats {
        self.pool.stats()
    }
    /// Reject new submissions, finish accepted calls, then retire connections.
    /// To stop gracefully with a deadline, request a stop of the cancellation
    /// given to [`Driver::run`] with
    /// [`Cancellation::cancel_by`](base_scheduler::Cancellation::cancel_by); cancel it to
    /// force active calls down at once.
    pub fn begin_close(&self) {
        self.queue.begin_close();
    }
}
impl Clone for Client<'_> {
    fn clone(&self) -> Self {
        self.queue.handles.fetch_add(1, Ordering::Relaxed);
        Self {
            address: self.address,
            authority: self.authority.clone(),
            encrypted: self.encrypted,
            queue: self.queue.clone(),
            pool: self.pool.clone(),
            context: self.context.clone(),
        }
    }
}
impl Drop for Client<'_> {
    fn drop(&mut self) {
        if self.queue.handles.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.queue.begin_close();
        }
    }
}
