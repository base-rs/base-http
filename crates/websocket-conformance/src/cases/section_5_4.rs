// Released under the Apache License 2.0.
// Copyright, 2011-2025, by typedef int GmbH.
// Copyright, 2026, by Samuel Williams.

// Ported from Autobahn|Testsuite, Copyright (c) typedef int GmbH, and modified by Samuel Williams in 2026, as `license-autobahn.md` lists.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License in `license-autobahn.md`, or at http://www.apache.org/licenses/LICENSE-2.0. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

//! Fragmentation ([RFC 6455 §5.4](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.4)): Autobahn's section 5.

use crate::autobahn::{NORMAL, PROTOCOL_ERROR, Script, Writes, case, non_strict, ok, pong, text};
use crate::{Frame, WebSocket};
use base_conformance::{Case, Level, Role};
use std::time::Duration;

const CONTROL_FRAGMENTS: &str = "control frames MUST NOT be fragmented";
const FRAGMENTED: &str = "a fragmented message consists of a frame with the FIN bit clear and an opcode other than 0, followed by zero or more frames with the FIN bit clear and the opcode 0, terminated by a frame with the FIN bit set and the opcode 0; its fragments are delivered as one message";
const INTERLEAVED: &str = "control frames MAY be injected in the middle of a fragmented message, and an endpoint MUST be capable of handling them there";
const ORDER: &str = "the fragments of one message MUST NOT be interleaved with those of another; a continuation frame continues a message, and a message is begun only once the last has ended, or the endpoint MUST Fail the WebSocket Connection";

const SECOND: Duration = Duration::from_secs(1);

/// Autobahn's 5.1 and 5.2: a ping or pong of `opcode` in two fragments, which fails the connection.
pub fn fragmented_control(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    opcode: u8,
) -> Case<WebSocket> {
    let frames = vec![
        Frame::new(opcode, "fragment1").fin(false),
        Frame::continuation("fragment2"),
    ];
    case(
        role,
        identifier,
        autobahn,
        "5.5",
        Level::Must,
        CONTROL_FRAGMENTS,
    )
    .steps(Script::new(role).write(frames, Writes::Together).failed(
        SECOND,
        &[ok([])],
        &[PROTOCOL_ERROR],
        false,
    ))
}

/// Autobahn's 5.3 to 5.5: a text message in two fragments.
pub fn text_in_two_fragments(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    writes: Writes,
) -> Case<WebSocket> {
    let frames = vec![
        Frame::text("fragment1").fin(false),
        Frame::continuation("fragment2"),
    ];
    case(role, identifier, autobahn, "5.4", Level::Must, FRAGMENTED).steps(
        Script::new(role).write(frames, writes).closed_by_peer(
            SECOND,
            [text("fragment1fragment2")],
            &[NORMAL],
        ),
    )
}

/// Autobahn's 5.6 to 5.8: a text message in two fragments, with a ping between them, answered before the message is echoed.
pub fn ping_between_fragments(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    writes: Writes,
) -> Case<WebSocket> {
    let frames = vec![
        Frame::text("fragment1").fin(false),
        Frame::ping("ping payload"),
        Frame::continuation("fragment2"),
    ];
    let records = [pong("ping payload"), text("fragment1fragment2")];
    case(role, identifier, autobahn, "5.4", Level::Must, INTERLEAVED).steps(
        Script::new(role)
            .write(frames, writes)
            .closed_by_peer(SECOND, records, &[NORMAL]),
    )
}

/// Autobahn's 5.9 to 5.14: a continuation frame, final when `fin`, continuing no message, then a text message.
pub fn continuation_first(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    fin: bool,
    writes: Writes,
) -> Case<WebSocket> {
    let frames = vec![
        Frame::continuation("non-continuation payload").fin(fin),
        Frame::text("Hello, world!"),
    ];
    case(role, identifier, autobahn, "5.4", Level::Must, ORDER).steps(
        Script::new(role)
            .write(frames, writes)
            .failed(SECOND, &[ok([])], &[PROTOCOL_ERROR], false),
    )
}

/// Autobahn's 5.15: a text message in two fragments, then a continuation frame continuing no message, then a text frame.
pub fn continuation_after_message(role: Role) -> Case<WebSocket> {
    let frames = vec![
        Frame::text("fragment1").fin(false),
        Frame::continuation("fragment2"),
        Frame::continuation("fragment3").fin(false),
        Frame::text("fragment4"),
    ];
    let outcomes = [
        ok([text("fragment1fragment2")]),
        non_strict(
            [],
            "the implementation failed the connection before echoing the valid message that preceded the invalid frames",
        ),
    ];
    case(
        role,
        "continuation_after_message",
        "5.15",
        "5.4",
        Level::Must,
        ORDER,
    )
    .steps(Script::new(role).write(frames, Writes::Together).failed(
        SECOND,
        &outcomes,
        &[PROTOCOL_ERROR],
        false,
    ))
}

/// Autobahn's 5.16 and 5.17: twice, a continuation frame, final when `fin`, continuing no message, then a text message in two fragments.
pub fn continuations_around_text(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    fin: bool,
) -> Case<WebSocket> {
    let frames: Vec<Frame> = (0..2)
        .flat_map(|_| {
            [
                Frame::continuation("fragment1").fin(fin),
                Frame::text("fragment2").fin(false),
                Frame::continuation("fragment3"),
            ]
        })
        .collect();
    case(role, identifier, autobahn, "5.4", Level::Must, ORDER).steps(
        Script::new(role).write(frames, Writes::Together).failed(
            SECOND,
            &[ok([])],
            &[PROTOCOL_ERROR],
            false,
        ),
    )
}

/// Autobahn's 5.18: a text frame that is not final, then another text frame, beginning a second message before the first has ended.
pub fn text_within_text(role: Role) -> Case<WebSocket> {
    let frames = vec![
        Frame::text("fragment1").fin(false),
        Frame::text("fragment2"),
    ];
    case(role, "text_within_text", "5.18", "5.4", Level::Must, ORDER).steps(
        Script::new(role).write(frames, Writes::Together).failed(
            SECOND,
            &[ok([])],
            &[PROTOCOL_ERROR],
            false,
        ),
    )
}

/// Autobahn's 5.19 and 5.20: a text message in five fragments, with a ping after the second and after the fourth, sent in two parts a second apart.
pub fn pings_between_fragments_over_time(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    writes: Writes,
) -> Case<WebSocket> {
    let first = vec![
        Frame::text("fragment1").fin(false),
        Frame::continuation("fragment2").fin(false),
        Frame::ping("pongme 1!"),
    ];
    let second = vec![
        Frame::continuation("fragment3").fin(false),
        Frame::continuation("fragment4").fin(false),
        Frame::ping("pongme 2!"),
        Frame::continuation("fragment5"),
    ];
    let script = Script::new(role)
        .write(first, writes)
        .wait(SECOND)
        .write(second, writes);
    let records = [
        pong("pongme 1!"),
        pong("pongme 2!"),
        text("fragment1fragment2fragment3fragment4fragment5"),
    ];
    case(role, identifier, autobahn, "5.4", Level::Must, INTERLEAVED).steps(script.closed_by_peer(
        SECOND,
        records,
        &[NORMAL],
    ))
}
