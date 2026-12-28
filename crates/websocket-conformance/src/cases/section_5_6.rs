// Released under the Apache License 2.0.
// Copyright, 2011-2025, by typedef int GmbH.
// Copyright, 2026, by Samuel Williams.

// Ported from Autobahn|Testsuite, Copyright (c) typedef int GmbH, and modified by Samuel Williams in 2026, as `license-autobahn.md` lists.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License in `license-autobahn.md`, or at http://www.apache.org/licenses/LICENSE-2.0. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

//! Data frames ([RFC 6455 §5.6](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.6)), with their payload lengths ([§5.2](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.2)) and fragments ([§5.4](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.4)): Autobahn's sections 1, 9 and 10, whose messages the implementation echoes.

use crate::autobahn::{NORMAL, Script, binary, case, fragments, text};
use crate::model::Bytes;
use crate::model::frame::opcode;
use crate::{Frame, Record, WebSocket};
use base_conformance::{Case, Level, Role, Step, on, proceed, within};
use std::time::Duration;

const LENGTHS: &str = "the payload length is encoded in 7 bits, 7 and 16 bits, or 7 and 64 bits, in the fewest; an endpoint receives a payload whatever the size of its encoding";
const SEGMENTS: &str = "an endpoint receives a frame however the transport segments it";
const FRAGMENTED: &str = "the fragments of a message are delivered as the one message they form";
const ROUND_TRIPS: &str = "an endpoint receives one message after another on one connection";

/// Autobahn's 1.1.x and 1.2.x: a text or binary message of `length` bytes, in one frame, written in pieces of `chop` bytes when given.
pub fn message_of_length(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    binary_message: bool,
    length: usize,
    chop: Option<usize>,
) -> Case<WebSocket> {
    let (code, payload, record) = if binary_message {
        let payload = Bytes::repeat(b"\xfe", length);
        (opcode::BINARY, payload.clone(), binary(payload))
    } else {
        let payload = Bytes::repeat(b"*", length);
        (opcode::TEXT, payload.clone(), text(payload))
    };
    let frame = Frame::new(code, payload);
    let script = match chop {
        Some(size) => Script::new(role).chop([frame], size),
        None => Script::new(role).send([frame]),
    };
    // Autobahn waits 10 s for the larger messages, and 1 s for the others.
    let time = Duration::from_secs(if length >= 0xFFFF { 10 } else { 1 });
    let requirement = if chop.is_some() { SEGMENTS } else { LENGTHS };
    case(role, identifier, autobahn, "5.2", Level::Must, requirement).steps(script.closed_by_peer(
        time,
        [record],
        &[NORMAL],
    ))
}

/// Autobahn's 9.1.x and 9.2.x: a large text or binary message, its payload `pattern` repeated to `length` bytes, in one frame, within `seconds`.
pub fn large_message(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    code: u8,
    pattern: &'static [u8],
    length: usize,
    seconds: u64,
) -> Case<WebSocket> {
    let payload = Bytes::repeat(pattern, length);
    let script = Script::new(role).send([Frame::new(code, payload.clone())]);
    case(role, identifier, autobahn, "5.2", Level::Must, LENGTHS).steps(script.closed_by_peer(
        Duration::from_secs(seconds),
        [record(code, payload)],
        &[NORMAL],
    ))
}

/// Autobahn's 9.3.x and 9.4.x: a message of 4 MiB in fragments of `size` bytes.
pub fn fragmented_message(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    code: u8,
    pattern: &'static [u8],
    size: usize,
) -> Case<WebSocket> {
    let payload = Bytes::repeat(pattern, 4 << 20);
    let script = Script::new(role).send(fragments(code, payload.clone(), size));
    case(role, identifier, autobahn, "5.4", Level::Must, FRAGMENTED).steps(script.closed_by_peer(
        Duration::from_secs(100),
        [record(code, payload)],
        &[NORMAL],
    ))
}

/// Autobahn's 9.5.x and 9.6.x: a message of 1 MiB in one frame, written in pieces of `chop` bytes.
pub fn chopped_message(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    code: u8,
    pattern: &'static [u8],
    chop: usize,
) -> Case<WebSocket> {
    let payload = Bytes::repeat(pattern, 1 << 20);
    let script = Script::new(role).chop([Frame::new(code, payload.clone())], chop);
    case(role, identifier, autobahn, "5.2", Level::Must, SEGMENTS).steps(script.closed_by_peer(
        Duration::from_secs(1000),
        [record(code, payload)],
        &[NORMAL],
    ))
}

/// Autobahn's 9.7.x and 9.8.x: 1000 messages of `length` bytes, each sent once the last has been echoed, each echo awaited for the case's `seconds`.
pub fn round_trips(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    code: u8,
    length: usize,
    seconds: u64,
) -> Case<WebSocket> {
    let pattern: &'static [u8] = if code == opcode::BINARY {
        b"\xfe"
    } else {
        b"*"
    };
    let payload = Bytes::repeat(pattern, length);
    let time = Duration::from_secs(seconds);
    let frame = Frame::new(code, payload.clone());
    let mut steps: Vec<Step<WebSocket>> = Vec::with_capacity(2000);
    for _ in 1..1000 {
        steps.push(base_conformance::send(frame.clone()));
        steps.push(within(
            time,
            [on(
                crate::Pattern::Records(vec![record(code, payload.clone())]),
                proceed(),
            )],
        ));
    }
    let script = Script::new(role).steps(steps).send([frame]);
    case(role, identifier, autobahn, "5.6", Level::Must, ROUND_TRIPS).steps(script.closed_by_peer(
        time,
        [record(code, payload)],
        &[NORMAL],
    ))
}

/// Autobahn's 10.1.1: a text message of 64 KiB in fragments of 1300 bytes, as its fuzzer's automatic fragmentation sends it.
pub fn text_in_1300_byte_fragments(role: Role) -> Case<WebSocket> {
    let payload = Bytes::repeat(b"*", 65536);
    let script = Script::new(role).send(fragments(opcode::TEXT, payload.clone(), 1300));
    case(
        role,
        "text_in_1300_byte_fragments",
        "10.1.1",
        "5.4",
        Level::Must,
        FRAGMENTED,
    )
    .steps(script.closed_by_peer(Duration::from_secs(10), [text(payload)], &[NORMAL]))
}

fn record(code: u8, payload: Bytes) -> Record {
    if code == opcode::BINARY {
        binary(payload)
    } else {
        text(payload)
    }
}
