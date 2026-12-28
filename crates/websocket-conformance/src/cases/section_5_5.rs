// Released under the Apache License 2.0.
// Copyright, 2011-2025, by typedef int GmbH.
// Copyright, 2026, by Samuel Williams.

// Ported from Autobahn|Testsuite, Copyright (c) typedef int GmbH, and modified by Samuel Williams in 2026, as `license-autobahn.md` lists.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License in `license-autobahn.md`, or at http://www.apache.org/licenses/LICENSE-2.0. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

//! Control frames: ping and pong ([RFC 6455 §5.5](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5), [§5.5.2](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5.2), [§5.5.3](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5.3)): Autobahn's section 2.

use crate::Frame;
use crate::WebSocket;
use crate::autobahn::{NORMAL, PROTOCOL_ERROR, Script, case, ok, pong};
use crate::model::Bytes;
use base_conformance::{Case, Level, Role};
use std::time::Duration;

const PONG: &str = "upon receipt of a Ping frame, an endpoint MUST send a Pong frame in response, with the same application data";
const CONTROL_LENGTH: &str = "all control frames MUST have a payload length of 125 bytes or less";
const UNSOLICITED: &str = "a Pong frame MAY be sent unsolicited, and a response to an unsolicited Pong frame is not expected";
const EACH_PING: &str = "an endpoint MAY send a Pong frame only for the most recently processed of several Ping frames it has not yet answered; Autobahn expects one for each";

const SECOND: Duration = Duration::from_secs(1);

/// Autobahn's 2.1 to 2.4: a ping with `payload`, answered with a pong.
pub fn ping(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    payload: impl Into<Bytes>,
) -> Case<WebSocket> {
    let payload = payload.into();
    let script = Script::new(role).send([Frame::ping(payload.clone())]);
    case(role, identifier, autobahn, "5.5.2", Level::Must, PONG).steps(script.closed_by_peer(
        SECOND,
        [pong(payload)],
        &[NORMAL],
    ))
}

/// Autobahn's 2.5: a ping of 126 bytes, which fails the connection.
pub fn ping_of_126_bytes(role: Role) -> Case<WebSocket> {
    let script = Script::new(role).send([Frame::ping(Bytes::repeat(b"\xfe", 126))]);
    case(
        role,
        "ping_of_126_bytes",
        "2.5",
        "5.5",
        Level::Must,
        CONTROL_LENGTH,
    )
    .steps(script.failed(SECOND, &[ok([])], &[PROTOCOL_ERROR], false))
}

/// Autobahn's 2.6: a ping of 125 bytes written a byte at a time.
pub fn ping_in_1_byte_writes(role: Role) -> Case<WebSocket> {
    let payload = Bytes::repeat(b"\xfe", 125);
    let script = Script::new(role).chop([Frame::ping(payload.clone())], 1);
    case(
        role,
        "ping_in_1_byte_writes",
        "2.6",
        "5.5.2",
        Level::Must,
        PONG,
    )
    .steps(script.closed_by_peer(Duration::from_secs(2), [pong(payload)], &[NORMAL]))
}

/// Autobahn's 2.7 and 2.8: an unsolicited pong with `payload`, then a close, which the implementation answers without a pong.
pub fn unsolicited_pong(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    payload: &'static str,
) -> Case<WebSocket> {
    let script = Script::new(role).send([Frame::pong(payload), Frame::close(NORMAL, "")]);
    case(
        role,
        identifier,
        autobahn,
        "5.5.3",
        Level::Must,
        UNSOLICITED,
    )
    .steps(script.closed_after_sending(SECOND, &[ok([])], &[NORMAL], true))
}

/// Autobahn's 2.9: an unsolicited pong, then a ping, of which only the ping is answered.
pub fn unsolicited_pong_then_ping(role: Role) -> Case<WebSocket> {
    let script = Script::new(role).send([
        Frame::pong("unsolicited pong payload"),
        Frame::ping("ping payload"),
    ]);
    case(
        role,
        "unsolicited_pong_then_ping",
        "2.9",
        "5.5.3",
        Level::Must,
        UNSOLICITED,
    )
    .steps(script.closed_by_peer(SECOND, [pong("ping payload")], &[NORMAL]))
}

/// Autobahn's 2.10 and 2.11: ten pings, written together, or each a byte at a time, each answered.
pub fn ten_pings(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    chop: Option<usize>,
) -> Case<WebSocket> {
    let payloads: Vec<String> = (0..10).map(|index| format!("payload-{index}")).collect();
    let frames = payloads.iter().map(|payload| Frame::ping(payload.clone()));
    let script = match chop {
        Some(size) => Script::new(role).chop(frames, size),
        None => Script::new(role).send(frames),
    };
    let pongs = payloads.into_iter().map(pong);
    // RFC 6455 allows a pong for only the last of the pings, which Autobahn fails; the suite records it as the `MAY` it is.
    case(role, identifier, autobahn, "5.5.3", Level::May, EACH_PING).steps(script.closed_by_peer(
        Duration::from_secs(3),
        pongs,
        &[NORMAL],
    ))
}
