// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The opening handshake ([RFC 6455 §4](https://www.rfc-editor.org/rfc/rfc6455.html#section-4)): what a server accepts and refuses ([§4.2](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2)), and which responses a client accepts ([§4.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.1)). Autobahn has no such cases, since its fuzzers only ever send a valid handshake; these are written from the RFC's text.

use crate::autobahn::{NORMAL, Script, text};
use crate::model::base64;
use crate::model::frame::{Accept, Request, Response, Text};
use crate::{Frame, Pattern, WebSocket};
use base_conformance::{
    Case, Level, Origin, Protocol as _, Role, Section, Step, capture, expect, on, proceed, send,
    within,
};
use std::borrow::Cow;
use std::time::Duration;

const CASE_INSENSITIVE: &str = "header field names are case-insensitive, and the |Upgrade| header field's value \"websocket\" and the |Connection| header field's token \"Upgrade\" are each treated as an ASCII case-insensitive value";
const EXTENSIONS: &str = "extensions not listed by the client MUST NOT be listed, and a server lists only the extensions it accepts, of which an extension unknown to it is not one";
const MALFORMED: &str = "if the server finds that the client did not send a handshake that matches the description, the server MUST stop processing the client's handshake and return an HTTP response with an appropriate error code (such as 400 Bad Request)";
const VERSION: &str = "if the |Sec-WebSocket-Version| does not match a version understood by the server, the server MUST abort the WebSocket handshake and instead send an appropriate HTTP error code (such as 426 Upgrade Required) and a |Sec-WebSocket-Version| header field indicating the version(s) the server is capable of understanding";
const RESPONSE: &str = "the client MUST _Fail the WebSocket Connection_ if the response lacks an |Upgrade| header field for \"websocket\", a |Connection| header field with the token \"Upgrade\", or the |Sec-WebSocket-Accept| value for its key, or if it indicates an extension or a subprotocol not present in the client's handshake";

const SECOND: Duration = Duration::from_secs(1);

/// A case written from RFC 6455's section `section`.
fn case(
    role: Role,
    identifier: &'static str,
    section: &'static str,
    level: Level,
    text: &'static str,
) -> Case<WebSocket> {
    Case::new(identifier, role)
        .reference(Section::new("RFC 6455", section), level, text)
        .origin(Origin::Specification)
}

fn fields<V: From<&'static str>>(
    fields: &[(&'static str, &'static str)],
) -> Vec<(Cow<'static, str>, V)> {
    fields
        .iter()
        .map(|(name, value)| (Cow::Borrowed(*name), V::from(*value)))
        .collect()
}

/// The opening handshake `request`, which the server must accept.
fn accepted(request: Request) -> [Step<WebSocket>; 2] {
    [send(Frame::Request(request)), expect(Pattern::Accepted)]
}

/// An opening handshake the server accepts, echoing a text message after it, until the peer closes.
fn echoes_after(
    role: Role,
    handshake: impl IntoIterator<Item = Step<WebSocket>>,
) -> Vec<Step<WebSocket>> {
    Script::connected(role, handshake)
        .send([Frame::text("Hello, world!")])
        .closed_by_peer(SECOND, [text("Hello, world!")], &[NORMAL])
}

/// The opening handshake `request`, which the server must refuse, with a `Sec-WebSocket-Version` field when `versions`.
fn refused(request: Request, versions: bool) -> Vec<Step<WebSocket>> {
    Script::connected(Role::Server, [send(Frame::Request(request))])
        .steps([within(
            WebSocket::TIMEOUT,
            [on(Pattern::Refused { versions }, proceed())],
        )])
        .into_steps()
}

/// A request whose field names are lower case, with `Upgrade: WebSocket` and the upgrade token among others in `Connection`.
pub fn request_in_another_case(role: Role) -> Case<WebSocket> {
    // The server's authority, under a lower-case name.
    let mut fields = vec![(Cow::Borrowed("host"), Text::Authority)];
    fields.extend(self::fields(&[
        ("upgrade", "WebSocket"),
        ("connection", "keep-alive, upgrade"),
        ("sec-websocket-key", crate::model::frame::KEY),
        ("sec-websocket-version", "13"),
    ]));
    let request = Request {
        fields,
        ..Request::opening()
    };
    case(
        role,
        "request_in_another_case",
        "4.2.1",
        Level::Must,
        CASE_INSENSITIVE,
    )
    .steps(echoes_after(role, accepted(request)))
}

/// A request offering an extension no server knows, which the server accepts without it.
pub fn request_with_unknown_extension(role: Role) -> Case<WebSocket> {
    let request =
        Request::opening().field("Sec-WebSocket-Extensions", "x-base-unknown; parameter=1");
    case(
        role,
        "request_with_unknown_extension",
        "4.2.2",
        Level::Must,
        EXTENSIONS,
    )
    .steps(echoes_after(role, accepted(request)))
}

/// A request with the method POST, which the server refuses.
pub fn request_with_post(role: Role) -> Case<WebSocket> {
    case(role, "request_with_post", "4.2.1", Level::Must, MALFORMED).steps(refused(
        Request::opening()
            .method("POST")
            .field("Content-Length", "0"),
        false,
    ))
}

/// A request without `Sec-WebSocket-Key`, which the server refuses.
pub fn request_without_key(role: Role) -> Case<WebSocket> {
    case(role, "request_without_key", "4.2.1", Level::Must, MALFORMED).steps(refused(
        Request::opening().without("Sec-WebSocket-Key"),
        false,
    ))
}

/// A request whose `Sec-WebSocket-Key` decodes to 15 bytes rather than 16, which the server refuses.
pub fn request_with_short_key(role: Role) -> Case<WebSocket> {
    let request = Request::opening().field("Sec-WebSocket-Key", base64(b"fifteen bytes!!"));
    case(
        role,
        "request_with_short_key",
        "4.2.1",
        Level::Must,
        MALFORMED,
    )
    .steps(refused(request, false))
}

/// A request without `Sec-WebSocket-Version`, which the server refuses.
pub fn request_without_version(role: Role) -> Case<WebSocket> {
    case(
        role,
        "request_without_version",
        "4.2.1",
        Level::Must,
        MALFORMED,
    )
    .steps(refused(
        Request::opening().without("Sec-WebSocket-Version"),
        false,
    ))
}

/// A request for version 8, which the server refuses, naming version 13.
pub fn request_with_version_8(role: Role) -> Case<WebSocket> {
    case(
        role,
        "request_with_version_8",
        "4.2.2",
        Level::Must,
        VERSION,
    )
    .steps(refused(
        Request::opening().field("Sec-WebSocket-Version", "8"),
        true,
    ))
}

/// The client's opening handshake, answered with `response`.
fn responded(response: Response) -> [Step<WebSocket>; 2] {
    [
        capture("key", Pattern::Opening),
        send(Frame::Response(response)),
    ]
}

/// A response whose field names are lower case, with `Upgrade: WebSocket` and the upgrade token among others in `Connection`, which the client accepts.
pub fn response_in_another_case(role: Role) -> Case<WebSocket> {
    let response = Response {
        fields: fields(&[
            ("upgrade", "WebSocket"),
            ("connection", "keep-alive, upgrade"),
        ]),
        ..Response::accepting()
    };
    case(
        role,
        "response_in_another_case",
        "4.1",
        Level::Must,
        CASE_INSENSITIVE,
    )
    .steps(echoes_after(role, responded(response)))
}

/// A response the client must refuse, followed by a text message, which the client must not echo: it must close the TCP connection, without a close frame, since the connection was never established ([§7.1.7](https://www.rfc-editor.org/rfc/rfc6455.html#section-7.1.7)).
fn invalid_response(role: Role, identifier: &'static str, response: Response) -> Case<WebSocket> {
    let script = Script::connected(role, responded(response)).send([Frame::text("Hello, world!")]);
    case(role, identifier, "4.1", Level::Must, RESPONSE).steps(
        script
            .steps([within(
                SECOND,
                [on(Pattern::Dropped(Vec::new()), proceed())],
            )])
            .into_steps(),
    )
}

/// A response without `Upgrade`.
pub fn response_without_upgrade(role: Role) -> Case<WebSocket> {
    invalid_response(
        role,
        "response_without_upgrade",
        Response::accepting().without("Upgrade"),
    )
}

/// A response whose `Upgrade` names another protocol.
pub fn response_upgrading_to_another_protocol(role: Role) -> Case<WebSocket> {
    invalid_response(
        role,
        "response_upgrading_to_another_protocol",
        Response::accepting().field("Upgrade", "h2c"),
    )
}

/// A response without `Connection`.
pub fn response_without_connection(role: Role) -> Case<WebSocket> {
    invalid_response(
        role,
        "response_without_connection",
        Response::accepting().without("Connection"),
    )
}

/// A response without `Sec-WebSocket-Accept`.
pub fn response_without_accept(role: Role) -> Case<WebSocket> {
    invalid_response(
        role,
        "response_without_accept",
        Response::accepting().accept(Accept::Omitted),
    )
}

/// A response whose `Sec-WebSocket-Accept` is the value for another key.
pub fn response_with_wrong_accept(role: Role) -> Case<WebSocket> {
    // The digest of nothing any key gives.
    invalid_response(
        role,
        "response_with_wrong_accept",
        Response::accepting().accept(Accept::Literal(base64(&[0; 20]).into())),
    )
}

/// A response selecting an extension the client did not offer.
pub fn response_with_extension_not_offered(role: Role) -> Case<WebSocket> {
    invalid_response(
        role,
        "response_with_extension_not_offered",
        Response::accepting().field("Sec-WebSocket-Extensions", "x-base-unknown"),
    )
}

/// A response selecting a subprotocol the client did not offer.
pub fn response_with_protocol_not_offered(role: Role) -> Case<WebSocket> {
    invalid_response(
        role,
        "response_with_protocol_not_offered",
        Response::accepting().field("Sec-WebSocket-Protocol", "chat"),
    )
}
