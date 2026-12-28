// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Opening a WebSocket with base-http-client's direct path: the request's
//! writer becomes the session's output and its response body the session's
//! input, both in the caller's futures.

use std::fmt;

use base_http::{RequestMetadata, Response, ResponseMetadata, Status, Version, body::ReadableBody};
use base_http_client::{Client, Error as ClientError, RequestBodyWriter, StreamingResponseBody};
use base_scheduler::{Cancellation, Clock};

use crate::{
    Options, WebSocket,
    wire::{Key, Role, VERSION, is_token, tokens},
};

/// How [`connect`] opens a WebSocket.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectOptions {
    /// The subprotocols offered, in the client's order of preference. None
    /// by default.
    pub protocols: Vec<String>,
    /// The session's options.
    pub session: Options,
}

/// A client's session: its input is the response body, and its output the
/// request's writer.
pub type ClientWebSocket<'scope, 'c, C> =
    WebSocket<'c, StreamingResponseBody<'scope>, RequestBodyWriter<'scope>, C>;

/// A WebSocket [`connect`] opened, with the server's response.
#[non_exhaustive]
pub struct Connected<'scope, 'c, C: ?Sized> {
    /// The session.
    pub websocket: ClientWebSocket<'scope, 'c, C>,
    /// The switching response's head.
    pub response: ResponseMetadata,
    /// The subprotocol the server selected, one of those offered.
    pub protocol: Option<String>,
}

impl<C: ?Sized> fmt::Debug for Connected<'_, '_, C> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Connected")
            .field("status", &self.response.status)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

/// Why [`connect`] did not open a WebSocket.
#[non_exhaustive]
pub enum ConnectError<'scope> {
    /// The client failed to send the request or read the response.
    Client(ClientError),
    /// The server answered without switching, with this response, whose body
    /// can be read or dropped.
    Declined(Box<Response<StreamingResponseBody<'scope>>>),
    /// The server switched with a response RFC 6455 §4.1 requires the client
    /// to fail: the reason says how.
    Handshake(&'static str),
}

impl fmt::Debug for ConnectError<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Client(error) => formatter.debug_tuple("Client").field(error).finish(),
            Self::Declined(response) => formatter
                .debug_tuple("Declined")
                .field(&response.status)
                .finish(),
            Self::Handshake(reason) => formatter.debug_tuple("Handshake").field(reason).finish(),
        }
    }
}

impl fmt::Display for ConnectError<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Client(_) => formatter.write_str("WebSocket request failed"),
            Self::Declined(response) => {
                write!(formatter, "WebSocket declined with {}", response.status)
            }
            Self::Handshake(reason) => write!(formatter, "WebSocket handshake failed: {reason}"),
        }
    }
}

impl std::error::Error for ConnectError<'_> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Client(error) => Some(error),
            _ => None,
        }
    }
}

impl From<ClientError> for ConnectError<'_> {
    fn from(error: ClientError) -> Self {
        Self::Client(error)
    }
}

/// Open a WebSocket with `request`, a request for its path, through
/// `client`'s direct path, with `options`, the session's timers on `clock`.
///
/// The request is sent with `protocol` set to `websocket`, as
/// [RFC 6455 §4.1] and, over HTTP/2 and HTTP/3, [RFC 8441 §4] require, with
/// `Sec-WebSocket-Version: 13`, a fresh `Sec-WebSocket-Key`, since the
/// version is chosen only once the client admits the request to a
/// connection, and the subprotocols offered. Over HTTP/1, the server must
/// switch with 101 and a `Sec-WebSocket-Accept` of the key; over HTTP/2 and
/// HTTP/3, with 2xx. A subprotocol not offered, or any extension, since this
/// client offers none, fails the open; a response that does not switch is
/// returned as [`ConnectError::Declined`]. No frame is written before these
/// checks. The client opens tunnels over HTTP/1 only, so far: over an HTTP/2
/// connection the open fails with [`ConnectError::Client`] wrapping
/// `Error::Unsupported("tunnels over HTTP/2")`.
///
/// [RFC 6455 §4.1]: https://www.rfc-editor.org/rfc/rfc6455.html#section-4.1
/// [RFC 8441 §4]: https://www.rfc-editor.org/rfc/rfc8441.html#section-4
pub async fn connect<'scope, 'c, C: Clock + ?Sized>(
    client: &Client<'scope>,
    mut request: RequestMetadata,
    clock: &'c C,
    options: &ConnectOptions,
    cancellation: &Cancellation,
) -> Result<Connected<'scope, 'c, C>, ConnectError<'scope>> {
    request.protocol = Some(base_http::Protocol::new("websocket").expect("a valid protocol"));
    let mut random = [0; 16];
    getrandom::fill(&mut random).expect("the system's random source is available");
    let key = Key::new(random);
    let fields = &mut request.fields;
    fields
        .add("Sec-WebSocket-Version", VERSION)
        .expect("a version is a valid field");
    fields
        .add("Sec-WebSocket-Key", key.as_str())
        .expect("a key is a valid field");
    if !options.protocols.is_empty() {
        // RFC 6455 §4.1: each subprotocol offered is a token.
        if !options
            .protocols
            .iter()
            .all(|protocol| !protocol.is_empty() && protocol.bytes().all(is_token))
        {
            return Err(ConnectError::Handshake(
                "an offered subprotocol is not a token",
            ));
        }
        fields
            .add("Sec-WebSocket-Protocol", options.protocols.join(", "))
            .expect("tokens are a valid field");
    }
    let opened = client.open_request(request, cancellation).await?;
    let (writer, pending) = opened.split();
    let response = match pending.await {
        Ok(response) => response,
        Err(error) => {
            let mut writer = writer;
            writer.abort();
            return Err(error.into());
        }
    };
    let http1 = matches!(
        response.version,
        Some(Version::Http10 | Version::Http11) | None
    );
    let mut writer = writer;
    if !switched(&response.metadata, http1) {
        writer.abort();
        return Err(ConnectError::Declined(Box::new(response)));
    }
    let checked = check(&response.metadata, &key, http1, &options.protocols);
    let (metadata, mut body) = response.into_parts();
    let protocol = match checked {
        Ok(protocol) => protocol,
        Err(reason) => {
            writer.abort();
            body.close(None);
            return Err(ConnectError::Handshake(reason));
        }
    };
    Ok(Connected {
        websocket: WebSocket::new(Role::Client, body, writer, clock, options.session.clone()),
        response: metadata,
        protocol,
    })
}

// Whether `response` switched to WebSocket: over HTTP/1 with 101, and over
// HTTP/2 and HTTP/3 with 2xx (RFC 8441 §5), naming the protocol.
fn switched(response: &ResponseMetadata, http1: bool) -> bool {
    let named = response
        .protocol
        .as_ref()
        .is_some_and(|protocol| protocol.as_str().eq_ignore_ascii_case("websocket"));
    named
        && if http1 {
            response.status == Status::SWITCHING_PROTOCOLS
        } else {
            response.status.is_success()
        }
}

// Check a switching response as RFC 6455 §4.1 requires: the accept value,
// over HTTP/1, the subprotocol, which must be one offered, and no extension.
fn check(
    response: &ResponseMetadata,
    key: &Key,
    http1: bool,
    offered: &[String],
) -> Result<Option<String>, &'static str> {
    let fields = &response.fields;
    if http1 {
        let mut accepts = fields.values("sec-websocket-accept");
        let accept = accepts.next().ok_or("no Sec-WebSocket-Accept")?;
        if accepts.next().is_some() || !key.accept().matches(accept) {
            return Err("Sec-WebSocket-Accept does not match the key");
        }
    }
    if fields.values("sec-websocket-extensions").next().is_some() {
        return Err("an extension was selected, and none was offered");
    }
    let mut selected = tokens(fields.values("sec-websocket-protocol"));
    let protocol = match selected.next() {
        None => None,
        Some(Err(_)) => return Err("Sec-WebSocket-Protocol is not a token"),
        Some(Ok(protocol)) => {
            if selected.next().is_some() {
                return Err("more than one subprotocol was selected");
            }
            if !offered.iter().any(|offered| offered == protocol) {
                return Err("a subprotocol was selected that was not offered");
            }
            Some(protocol.to_owned())
        }
    };
    Ok(protocol)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response(status: Status) -> ResponseMetadata {
        let mut response = ResponseMetadata::new(status);
        response.protocol = Some(base_http::Protocol::new("websocket").unwrap());
        response
    }

    // The client's open path is HTTP/1 only, so the other versions' rules
    // are checked here.
    #[test]
    fn http2_and_http3_switch_with_2xx_and_need_no_accept() {
        assert!(switched(&response(Status::OK), false));
        assert!(!switched(&response(Status::SWITCHING_PROTOCOLS), false));
        assert!(!switched(&response(Status::OK), true));
        assert!(!switched(&ResponseMetadata::new(Status::OK), false));
        let key = Key::new([0; 16]);
        assert_eq!(check(&response(Status::OK), &key, false, &[]), Ok(None));
    }
}
