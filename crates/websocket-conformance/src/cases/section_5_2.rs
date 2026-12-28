// Released under the Apache License 2.0.
// Copyright, 2011-2025, by typedef int GmbH.
// Copyright, 2026, by Samuel Williams.

// Ported from Autobahn|Testsuite, Copyright (c) typedef int GmbH, and modified by Samuel Williams in 2026, as `license-autobahn.md` lists.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License in `license-autobahn.md`, or at http://www.apache.org/licenses/LICENSE-2.0. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

//! The base framing protocol's reserved bits and opcodes ([RFC 6455 §5.2](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.2)): Autobahn's sections 3 and 4.

use crate::autobahn::{
    Outcome, PROTOCOL_ERROR, Script, Writes, case, lockstep, non_strict, ok, text,
};
use crate::{Frame, WebSocket};
use base_conformance::{Case, Level, Role};
use std::time::Duration;

const RESERVED_BITS: &str = "RSV1, RSV2 and RSV3 MUST be 0 unless an extension is negotiated that defines meanings for non-zero values; if a non-zero value is received and none of the negotiated extensions defines its meaning, the receiving endpoint MUST Fail the WebSocket Connection";
const RESERVED_OPCODE: &str =
    "if an unknown opcode is received, the receiving endpoint MUST Fail the WebSocket Connection";

const HELLO: &str = "Hello, world!";

/// The outcomes when a valid text message precedes the invalid frame: echoed, or, non-strictly, failed before it is.
fn after_text() -> [Outcome; 2] {
    [ok([text(HELLO)]), unechoed()]
}

/// A connection failed before the valid text message that preceded the invalid frame was echoed.
fn unechoed() -> Outcome {
    non_strict(
        [],
        "the implementation failed the connection before echoing the valid message that preceded the invalid frame",
    )
}

/// `frames`, a valid text message and then invalid frames, after which the implementation must fail the connection: in lockstep when written a byte at a time, waiting for the message's echo before the invalid frames, as [`lockstep`] says.
fn failed_after_text(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    requirement: &'static str,
    mut frames: Vec<Frame>,
    writes: Writes,
) -> Case<WebSocket> {
    if writes != Writes::Bytes {
        return failed(
            role,
            identifier,
            autobahn,
            requirement,
            frames,
            writes,
            &after_text(),
        );
    }
    let message = frames.remove(0);
    let case = case(role, identifier, autobahn, "5.2", Level::Must, requirement);
    lockstep(
        case,
        message,
        text(HELLO),
        frames,
        Duration::from_secs(1),
        unechoed(),
        &[PROTOCOL_ERROR],
    )
}

fn failed(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    requirement: &'static str,
    frames: Vec<Frame>,
    writes: Writes,
    outcomes: &[Outcome],
) -> Case<WebSocket> {
    case(role, identifier, autobahn, "5.2", Level::Must, requirement).steps(
        Script::new(role).write(frames, writes).failed(
            Duration::from_secs(1),
            outcomes,
            &[PROTOCOL_ERROR],
            false,
        ),
    )
}

/// Autobahn's 3.1, 3.5, 3.6 and 3.7: `frame` with the reserved bits `rsv`, alone.
pub fn reserved_bits(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    frame: Frame,
    rsv: u8,
) -> Case<WebSocket> {
    failed(
        role,
        identifier,
        autobahn,
        RESERVED_BITS,
        vec![frame.rsv(rsv)],
        Writes::Together,
        &[ok([])],
    )
}

/// Autobahn's 3.2 to 3.4: a text message, then a text message with the reserved bits `rsv`, then a ping, which is not answered; 3.4, written a byte at a time, in lockstep.
pub fn reserved_bits_after_text(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    rsv: u8,
    writes: Writes,
) -> Case<WebSocket> {
    let frames = vec![
        Frame::text(HELLO),
        Frame::text(HELLO).rsv(rsv),
        Frame::ping(""),
    ];
    failed_after_text(role, identifier, autobahn, RESERVED_BITS, frames, writes)
}

/// Autobahn's 4.1.1, 4.1.2, 4.2.1 and 4.2.2: a frame of the reserved `opcode`, alone, with a payload when `payload`.
pub fn reserved_opcode(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    opcode: u8,
    payload: bool,
) -> Case<WebSocket> {
    let payload = if payload {
        "reserved opcode payload"
    } else {
        ""
    };
    failed(
        role,
        identifier,
        autobahn,
        RESERVED_OPCODE,
        vec![Frame::new(opcode, payload)],
        Writes::Together,
        &[ok([])],
    )
}

/// Autobahn's 4.1.3 to 4.1.5 and 4.2.3 to 4.2.5: a text message, then a frame of the reserved `opcode`, with a payload when `payload`, then a ping, which is not answered; 4.1.5 and 4.2.5, written a byte at a time, in lockstep.
pub fn reserved_opcode_after_text(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    opcode: u8,
    payload: bool,
    writes: Writes,
) -> Case<WebSocket> {
    let payload = if payload { HELLO } else { "" };
    let frames = vec![
        Frame::text(HELLO),
        Frame::new(opcode, payload),
        Frame::ping(""),
    ];
    failed_after_text(role, identifier, autobahn, RESERVED_OPCODE, frames, writes)
}
