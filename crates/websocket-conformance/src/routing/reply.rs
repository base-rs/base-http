// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::WebSocket;
use crate::autobahn::CLOSE_TIMEOUT;
use crate::model::frame::{Accept, Response, opcode};
use crate::model::{Codec, Frame, Head, Observation, encode};
use crate::pattern::opening;
use base_conformance::network::{Codec as _, Connection};
use base_conformance::{Captures, Encoder, Progress, Protocol, Reason, Role, Value};
use std::time::Instant;

/// The most the routing reads of a client's reply to its close: far more than a close frame, and than the echo of the longest list of cases, of some 60 KiB, which a client may send first.
const CLOSE_LIMIT: usize = 1024 * 1024;

/// An answer of the routing's own, built with the suite's codec, as the peer's frames are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Reply {
    /// An HTTP response that switches no protocol: `status`, with its reason phrase, and a body of `content_type`.
    Http {
        status: u16,
        reason: &'static str,
        /// Whether it names the WebSocket version the routing speaks, `Sec-WebSocket-Version: 13`, as a refusal of an opening handshake for its version must ([RFC 6455 §4.2.2](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2.2)).
        versions: bool,
        content_type: &'static str,
        body: String,
    },
    /// The opening handshake whose key is `key`, accepted, declining every extension, then `message` as one text message, if any, then a close with `close` as its payload. Without a close, the connection closes at once after the handshake, as Autobahn's `/stopServer` leaves it.
    WebSocket {
        key: Vec<u8>,
        message: Option<String>,
        close: Option<Vec<u8>>,
    },
}

impl Reply {
    /// A refusal with `status` and its reason phrase, before any upgrade, saying why in plain text.
    pub(crate) fn refusal(status: u16, reason: &'static str, why: impl Into<String>) -> Self {
        Self::refusing(status, reason, why, false)
    }

    /// A refusal, as [`Self::refusal`] gives, naming the WebSocket version the routing speaks if `versions`.
    fn refusing(status: u16, reason: &'static str, why: impl Into<String>, versions: bool) -> Self {
        let mut body = why.into();
        body.push('\n');
        Self::Http {
            status,
            reason,
            versions,
            content_type: "text/plain; charset=utf-8",
            body,
        }
    }

    /// 404: what the request names is not a route, or a case the run does not offer.
    pub(crate) fn not_found(why: impl Into<String>) -> Self {
        Self::refusal(404, "Not Found", why)
    }

    /// 409: the case the request names has run, and runs once.
    pub(crate) fn conflict(identifier: &str) -> Self {
        Self::refusal(
            409,
            "Conflict",
            format!("the case `{identifier}` has run, and runs only once"),
        )
    }

    /// 200 with `body` as JSON.
    pub(crate) fn json(body: String) -> Self {
        Self::Http {
            status: 200,
            reason: "OK",
            versions: false,
            content_type: "application/json",
            body,
        }
    }

    /// The key of `head`, a client's opening handshake, by which the reply accepts it; or else 400, before any upgrade, saying what is wrong with it, and, when it is the version, naming the version the routing speaks.
    pub(crate) fn opening_key(head: &Head) -> Result<Vec<u8>, Self> {
        match opening(head) {
            Progress::Matched(Some(Value::Bytes(key))) => Ok(key),
            Progress::Mismatched(reason) => Err(Self::refusing(
                400,
                "Bad Request",
                format!("a WebSocket opening handshake was expected: {reason}"),
                reason.subject() == "`Sec-WebSocket-Version`",
            )),
            progress => unreachable!("an opening handshake yields its key: {progress:?}"),
        }
    }

    /// The status, reason phrase and why of the reply, when it refuses the request, with a status of 400 or more.
    pub(crate) fn refused(&self) -> Option<String> {
        match self {
            Self::Http {
                status,
                reason,
                body,
                ..
            } if *status >= 400 => Some(format!("{status} {reason}: {}", body.trim_end())),
            _ => None,
        }
    }

    /// The reply's bytes.
    pub(crate) fn bytes(&self) -> Vec<u8> {
        let mut codec = Codec::new(Role::Client);
        let mut captures = Captures::new();
        let mut output = Vec::new();
        let response = match self {
            Self::Http {
                status,
                reason,
                versions,
                content_type,
                body,
            } => {
                let response = Response::accepting()
                    .status(*status, reason)
                    .without("Upgrade")
                    .without("Connection")
                    .accept(Accept::Omitted);
                let response = if *versions {
                    response.field("Sec-WebSocket-Version", "13")
                } else {
                    response
                };
                response
                    .field("Content-Type", *content_type)
                    .field("Content-Length", body.len().to_string())
                    .field("Connection", "close")
            }
            Self::WebSocket { key, .. } => {
                captures.set("key", Value::Bytes(key.clone()));
                Response::accepting()
            }
        };
        codec
            .encode(&Frame::Response(response), &captures, &mut output)
            .expect("a response without permessage-deflate encodes once its key is captured");
        match self {
            Self::Http { body, .. } => output.extend_from_slice(body.as_bytes()),
            Self::WebSocket { message, close, .. } => {
                if let Some(message) = message {
                    output.extend(encode(&Frame::text(message.clone()), Role::Client));
                }
                if let Some(close) = close {
                    output.extend(encode(&Frame::close_with(close.clone()), Role::Client));
                }
            }
        }
        output
    }

    /// Sends the reply on `connection` and closes it, having waited, after a close, for the client's reply to it, or for the client to close the connection, for Autobahn's close timeout, so that the close's bytes reach the client before the connection ends.
    ///
    /// # Errors
    ///
    /// When the client does not take the reply within the protocol's timeout, or writing fails; the connection is closed all the same.
    pub(crate) fn send(&self, mut connection: Connection) -> Result<(), Reason> {
        let written = connection.write_all(&self.bytes(), Instant::now() + WebSocket::TIMEOUT);
        if written.is_ok() && matches!(self, Self::WebSocket { close: Some(_), .. }) {
            // What the client sends in reply is not judged: a client that does not answer the close only waits the longer.
            let _ = connection.read_until(closes, CLOSE_LIMIT, Instant::now() + CLOSE_TIMEOUT);
        }
        connection.close();
        written
    }
}

/// Whether what a client sent, its opening handshake and the frames after it, holds a close frame.
fn closes(read: &[u8]) -> bool {
    let mut codec = Codec::new(Role::Client);
    let mut input = read;
    while let Some((observation, used)) = codec.decode(input) {
        if matches!(observation, Observation::Frame(frame) if frame.opcode == opcode::CLOSE) {
            return true;
        }
        // A codec always uses some of what it decodes, never more than it was given.
        input = &input[used.clamp(1, input.len())..];
    }
    false
}

#[cfg(test)]
mod tests {
    use super::{Reply, closes};
    use crate::model::{Frame, Head, encode};
    use base_conformance::Role;

    fn head(text: &str) -> Head {
        Head::parse(text.as_bytes())
    }

    const OPENING: &str = "GET /cases HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13";

    #[test]
    fn writes_a_refusal_with_its_reason() {
        let reply = Reply::not_found("no such route");
        assert_eq!(
            String::from_utf8(reply.bytes()).unwrap(),
            "HTTP/1.1 404 Not Found\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 14\r\nConnection: close\r\n\r\nno such route\n"
        );
        let why = "the case `ping` has run, and runs only once\n";
        assert_eq!(
            String::from_utf8(Reply::conflict("ping").bytes()).unwrap(),
            format!(
                "HTTP/1.1 409 Conflict\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{why}",
                why.len()
            )
        );
    }

    #[test]
    fn says_why_it_refuses() {
        assert_eq!(
            Reply::not_found("no such route").refused().as_deref(),
            Some("404 Not Found: no such route")
        );
        assert_eq!(Reply::json("[]".into()).refused(), None);
        let accepted = Reply::WebSocket {
            key: Vec::new(),
            message: None,
            close: None,
        };
        assert_eq!(accepted.refused(), None);
    }

    #[test]
    fn writes_json() {
        assert_eq!(
            String::from_utf8(Reply::json("[]".into()).bytes()).unwrap(),
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]"
        );
    }

    #[test]
    fn accepts_the_opening_handshake_then_sends_a_message_and_a_close() {
        let key = Reply::opening_key(&head(OPENING)).unwrap();
        assert_eq!(key, b"dGhlIHNhbXBsZSBub25jZQ==");
        let reply = Reply::WebSocket {
            key: key.clone(),
            message: Some("3".into()),
            close: Some(vec![3, 232]),
        };
        let mut expected = b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n".to_vec();
        expected.extend([0x81, 1, b'3', 0x88, 2, 3, 232]);
        assert_eq!(reply.bytes(), expected);
        let bare = Reply::WebSocket {
            key,
            message: None,
            close: None,
        };
        assert!(bare.bytes().ends_with(b"xOo=\r\n\r\n"));
    }

    #[test]
    fn refuses_what_is_not_an_opening_handshake() {
        let reply =
            Reply::opening_key(&head("GET /cases HTTP/1.1\r\nHost: localhost")).unwrap_err();
        let text = String::from_utf8(reply.bytes()).unwrap();
        assert!(text.starts_with("HTTP/1.1 400 Bad Request\r\n"), "{text}");
        assert!(
            text.ends_with("a WebSocket opening handshake was expected: `Upgrade`: expected websocket, observed none\n"),
            "{text}"
        );
        assert!(!text.contains("Sec-WebSocket-Version"), "{text}");
    }

    #[test]
    fn names_the_version_it_speaks_when_it_refuses_a_version() {
        for version in [
            "",
            "\r\nSec-WebSocket-Version: 8",
            "\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Version: 13",
        ] {
            let request = format!(
                "GET /cases HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ=={version}"
            );
            let text = String::from_utf8(Reply::opening_key(&head(&request)).unwrap_err().bytes())
                .unwrap();
            assert!(
                text.starts_with(
                    "HTTP/1.1 400 Bad Request\r\nSec-WebSocket-Version: 13\r\nContent-Type: "
                ),
                "{text}"
            );
        }
        // Not for another fault of a request with version 13.
        let text = String::from_utf8(
            Reply::opening_key(&head("GET /cases HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: x"))
                .unwrap_err()
                .bytes(),
        )
        .unwrap();
        assert!(
            text.ends_with("`Sec-WebSocket-Key`: expected 16 bytes in base64, observed [\"x\"]\n"),
            "{text}"
        );
        assert!(!text.contains("Sec-WebSocket-Version"), "{text}");
    }

    #[test]
    fn finds_the_client_s_close() {
        let mut read = format!("{OPENING}\r\n\r\n").into_bytes();
        assert!(!closes(&read));
        read.extend(encode(&Frame::ping("x"), Role::Server));
        assert!(!closes(&read));
        // Half of a close.
        let close = encode(&Frame::close(1000, ""), Role::Server);
        read.extend(&close[..3]);
        assert!(!closes(&read));
        read.extend(&close[3..]);
        assert!(closes(&read));
    }
}
