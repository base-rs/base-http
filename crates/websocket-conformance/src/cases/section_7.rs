// Released under the Apache License 2.0.
// Copyright, 2011-2025, by typedef int GmbH.
// Copyright, 2026, by Samuel Williams.

// Ported from Autobahn|Testsuite, Copyright (c) typedef int GmbH, and modified by Samuel Williams in 2026, as `license-autobahn.md` lists.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License in `license-autobahn.md`, or at http://www.apache.org/licenses/LICENSE-2.0. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

//! Closing the connection ([RFC 6455 §7](https://www.rfc-editor.org/rfc/rfc6455.html#section-7)), with the close frame ([§5.5.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5.1)) and its status codes ([§7.4](https://www.rfc-editor.org/rfc/rfc6455.html#section-7.4)): Autobahn's section 7.

use crate::autobahn::{
    INVALID_PAYLOAD, NORMAL, PROTOCOL_ERROR, Script, case, informational, ok, text,
};
use crate::model::Bytes;
use crate::{Frame, WebSocket};
use base_conformance::{Case, Level, Role};
use std::time::Duration;

const REPLY: &str = "if an endpoint receives a Close frame and did not previously send a Close frame, the endpoint MUST send a Close frame in response";
const AFTER_CLOSE: &str = "after sending a Close frame, an endpoint MUST NOT send any further data frames, and it discards what follows the Close frame it receives";
const CLOSE_PAYLOAD: &str = "a Close frame's body, if any, begins with a two-byte status code, followed by a UTF-8 reason, and as a control frame's is at most 125 bytes; an endpoint that receives one that is not MUST Fail the WebSocket Connection";
const VALID_CODE: &str = "an endpoint that receives a Close frame with a status code that is defined, or reserved for libraries, frameworks, applications or private use, replies with a Close frame, echoing that code or with 1000";
const INVALID_CODE: &str = "status codes below 1000, the codes 1004, 1005, 1006 and 1015, the undefined codes from 1012, and those up to 2999 MUST NOT be sent, and an endpoint that receives one MUST Fail the WebSocket Connection";

const SECOND: Duration = Duration::from_secs(1);

/// Autobahn's 7.1.1: a text message, echoed, then the peer's close, answered.
pub fn close_after_text(role: Role) -> Case<WebSocket> {
    let script = Script::new(role).send([Frame::text("Hello World!")]);
    case(
        role,
        "close_after_text",
        "7.1.1",
        "5.5.1",
        Level::Must,
        REPLY,
    )
    .steps(script.closed_by_peer(SECOND, [text("Hello World!")], &[NORMAL]))
}

/// Autobahn's 7.1.2 to 7.1.5: the peer's close, followed by `frames`, which the implementation discards, or, when `before` is given, preceded by it.
pub fn frames_after_close(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    before: Option<Frame>,
    frames: Vec<Frame>,
) -> Case<WebSocket> {
    let sent = before
        .into_iter()
        .chain([Frame::close(NORMAL, "")])
        .chain(frames);
    let script = Script::new(role).send(sent);
    case(
        role,
        identifier,
        autobahn,
        "5.5.1",
        Level::Must,
        AFTER_CLOSE,
    )
    .steps(script.closed_after_sending(SECOND, &[ok([])], &[NORMAL], true))
}

/// Autobahn's 7.1.6: a large text message, a small one, the peer's close and a ping, together. Whether the messages are echoed before the close is answered is the implementation's to choose.
pub fn close_behind_messages(role: Role) -> Case<WebSocket> {
    let large = Bytes::repeat(b"BAsd7&jh23", 256 << 10);
    let script = Script::new(role).send([
        Frame::text(large.clone()),
        Frame::text("Hello World!"),
        Frame::close(NORMAL, ""),
        Frame::ping(""),
    ]);
    let outcomes = [
        ok([text(large.clone()), text("Hello World!")]),
        ok([text(large)]),
        ok([]),
    ];
    informational(role, "close_behind_messages", "7.1.6").steps(script.closed_after_sending(
        SECOND,
        &outcomes,
        &[NORMAL],
        true,
    ))
}

/// Autobahn's 7.3.1 and 7.3.3 to 7.3.5: the peer's close with this payload, answered.
pub fn close_payload(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    payload: impl Into<Bytes>,
) -> Case<WebSocket> {
    let script = Script::new(role).send([Frame::close_with(payload)]);
    case(role, identifier, autobahn, "5.5.1", Level::Must, REPLY)
        .steps(script.closed_after_sending(SECOND, &[ok([])], &[NORMAL], true))
}

/// Autobahn's 7.3.2, 7.3.6 and 7.5.1: the peer's close with an invalid payload, which fails the connection with one of `codes`.
pub fn invalid_close_payload(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    payload: impl Into<Bytes>,
    codes: &[u16],
) -> Case<WebSocket> {
    let script = Script::new(role).send([Frame::close_with(payload)]);
    case(
        role,
        identifier,
        autobahn,
        "5.5.1",
        Level::Must,
        CLOSE_PAYLOAD,
    )
    .steps(script.closed_after_sending(SECOND, &[ok([])], codes, false))
}

/// Autobahn's 7.3.6: a close of 126 bytes.
pub fn close_of_126_bytes(role: Role) -> Case<WebSocket> {
    let mut payload = NORMAL.to_be_bytes().to_vec();
    payload.extend_from_slice(&[b'*'; 124]);
    invalid_close_payload(
        role,
        "close_of_126_bytes",
        "7.3.6",
        payload,
        &[PROTOCOL_ERROR],
    )
}

/// Autobahn's 7.5.1: a close whose reason is not valid UTF-8.
pub fn close_with_invalid_utf8_reason(role: Role) -> Case<WebSocket> {
    let mut payload = NORMAL.to_be_bytes().to_vec();
    payload.extend_from_slice(
        b"\xce\xba\xe1\xbd\xb9\xcf\x83\xce\xbc\xce\xb5\xed\xa0\x80\x65\x64\x69\x74\x65\x64",
    );
    invalid_close_payload(
        role,
        "close_with_invalid_utf8_reason",
        "7.5.1",
        payload,
        &[PROTOCOL_ERROR, INVALID_PAYLOAD],
    )
}

/// Autobahn's 7.7.x: the peer's close with the valid `code`, answered with it or with 1000.
pub fn valid_code(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    code: u16,
) -> Case<WebSocket> {
    let script = Script::new(role).send([Frame::close(code, "")]);
    case(role, identifier, autobahn, "7.4", Level::Must, VALID_CODE)
        .steps(script.closed_after_sending(SECOND, &[ok([])], &[NORMAL, code], true))
}

/// Autobahn's 7.9.x: the peer's close with the invalid `code`, which fails the connection.
pub fn invalid_code(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    code: u16,
) -> Case<WebSocket> {
    let script = Script::new(role).send([Frame::close(code, "")]);
    case(
        role,
        identifier,
        autobahn,
        "7.4.1",
        Level::Must,
        INVALID_CODE,
    )
    .steps(script.closed_after_sending(SECOND, &[ok([])], &[PROTOCOL_ERROR], false))
}

/// Autobahn's 7.13.x: the peer's close with `code`, beyond those RFC 6455 defines, whose handling it leaves undefined.
pub fn undefined_code(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    code: u16,
) -> Case<WebSocket> {
    let script = Script::new(role).send([Frame::close(code, "")]);
    informational(role, identifier, autobahn).steps(script.closed_after_sending(
        SECOND,
        &[ok([])],
        &[NORMAL, code, PROTOCOL_ERROR],
        false,
    ))
}
