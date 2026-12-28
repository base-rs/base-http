// Released under the Apache License 2.0.
// Copyright, 2011-2025, by typedef int GmbH.
// Copyright, 2026, by Samuel Williams.

// Ported from Autobahn|Testsuite, Copyright (c) typedef int GmbH, and modified by Samuel Williams in 2026, as `license-autobahn.md` lists.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License in `license-autobahn.md`, or at http://www.apache.org/licenses/LICENSE-2.0. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

//! The permessage-deflate extension ([RFC 7692](https://www.rfc-editor.org/rfc/rfc7692.html)): Autobahn's sections 12 and 13, in which the implementation echoes a thousand compressed messages, one after another, taken in turn from a set of data, with the default parameters in section 12, and in section 13 with each of the parameters Autobahn negotiates.
//!
//! Each case needs the feature `permessage-deflate`. The peer offers a server permessage-deflate as Autobahn's fuzzing client does, and accepts a client's offer as its fuzzing server's accept function for the case does; a server that declines an offer RFC 7692 lets it decline, or a client whose offers the response cannot accept as the case asks, earns the verdict its negotiation gives, in place of Autobahn's `UNIMPLEMENTED`.

use crate::autobahn::{NORMAL, Script, binary, text};
use crate::model::data::Data;
use crate::model::extension::{Parameters, Request};
use crate::model::frame::opcode;
use crate::{Allowed, Feature, Frame, Negotiation, Offer, Pattern, WebSocket};
use base_conformance::{Case, Level, Origin, Role, Section, Step, on, proceed, send, within};
use std::time::Duration;

const MESSAGES: &str = "an endpoint decompresses the concatenated compressed data of a message's frames, with the tail appended, to the message its peer compressed, one message after another, with context taken over unless the agreed parameters forbid it";
const PARAMETERS: &str = "each endpoint compresses within the LZ77 sliding window, and with or without context takeover, as the agreed parameters of the accepted offer say";

/// How many messages a case sends.
const COUNT: usize = 1000;

/// The parameters Autobahn negotiates in a case: its default in section 12, and in section 13 each pair of its client's offers and its server's accept function.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Negotiated {
    /// 12 and 13.1: the default offer, `accept1`.
    Default,
    /// 13.2: `server_no_context_takeover`, `accept2`, asking the client not to take over context.
    NoContextTakeover,
    /// 13.3: `server_max_window_bits=9`, `accept3`, asking the client for a window of 9 bits.
    Window9,
    /// 13.4: `server_max_window_bits=15`, `accept4`, asking the client for a window of 15 bits.
    Window15,
    /// 13.5: both of 13.2 and 13.3, `accept5`.
    Window9NoContextTakeover,
    /// 13.6: both of 13.2 and 13.4, `accept6`.
    Window15NoContextTakeover,
    /// 13.7: the offers of 13.5, 13.2 and 13.1, in order, and `accept7`, which tries the requests of 13.5, 13.2 and 13.1 in turn.
    Fallback,
}

const DECLINED_CONTEXT: &str = "the server declined an offer with server_no_context_takeover, which RFC 7692 §7.1.1.1 recommends it support";
const DECLINED_WINDOW: &str = "the server declined an offer with server_max_window_bits, which RFC 7692 §7.1.2.1 lets it decline";
const DECLINED_WINDOW_NO_CONTEXT_TAKEOVER: &str = "the server declined an offer with server_max_window_bits and server_no_context_takeover, either of which it may lack: RFC 7692 §7.1.2.1 lets it decline the window, and §7.1.1.1 only recommends it support server_no_context_takeover";
const UNACCEPTABLE: &str = "the client offered permessage-deflate without client_max_window_bits, so the response cannot ask it for a smaller window, which RFC 7692 §7.1.2.2 leaves to the client";

impl Negotiated {
    /// The peer's offers and requests, and what declining earns.
    pub fn negotiation(self) -> Negotiation {
        let request = |no_context_takeover, max_window_bits| Request {
            no_context_takeover,
            max_window_bits,
        };
        let (pairs, declined, unacceptable) = match self {
            Self::Default => (vec![(false, 0)], None, None),
            Self::NoContextTakeover => (
                vec![(true, 0)],
                Some(Allowed::NonStrict(DECLINED_CONTEXT)),
                None,
            ),
            Self::Window9 => (
                vec![(false, 9)],
                Some(Allowed::Informational(DECLINED_WINDOW)),
                Some(Allowed::Informational(UNACCEPTABLE)),
            ),
            Self::Window15 => (
                vec![(false, 15)],
                Some(Allowed::Informational(DECLINED_WINDOW)),
                Some(Allowed::Informational(UNACCEPTABLE)),
            ),
            Self::Window9NoContextTakeover => (
                vec![(true, 9)],
                Some(Allowed::Informational(DECLINED_WINDOW_NO_CONTEXT_TAKEOVER)),
                Some(Allowed::Informational(UNACCEPTABLE)),
            ),
            Self::Window15NoContextTakeover => (
                vec![(true, 15)],
                Some(Allowed::Informational(DECLINED_WINDOW_NO_CONTEXT_TAKEOVER)),
                Some(Allowed::Informational(UNACCEPTABLE)),
            ),
            // The last offer is the default, which a server that declares the feature accepts.
            Self::Fallback => (vec![(true, 9), (true, 0), (false, 0)], None, None),
        };
        Negotiation {
            offers: pairs
                .iter()
                .map(|&(no_context_takeover, bits)| {
                    Parameters::autobahn_offer(no_context_takeover, bits)
                })
                .collect(),
            requests: pairs
                .iter()
                .map(|&(no_context_takeover, bits)| request(no_context_takeover, bits))
                .collect(),
            declined,
            unacceptable,
        }
    }
}

/// Autobahn's 12.x.y and 13.x.y: a thousand messages of `length` characters of text or bytes, taken in turn from `data`, each compressed, in fragments of `fragment` bytes of its compressed payload when not 0, and sent once the last has been echoed, each echo awaited for the case's `seconds`.
#[allow(clippy::too_many_arguments)]
pub fn compressed_messages(
    role: Role,
    identifier: &'static str,
    autobahn: &'static str,
    data: Data,
    length: usize,
    fragment: usize,
    seconds: u64,
    negotiated: Negotiated,
) -> Case<WebSocket> {
    let (section, requirement) = if negotiated == Negotiated::Default {
        ("7.2", MESSAGES)
    } else {
        ("7.1", PARAMETERS)
    };
    let code = if data.is_text() {
        opcode::TEXT
    } else {
        opcode::BINARY
    };
    let record = |payload: &crate::Bytes| {
        if data.is_text() {
            text(payload.clone())
        } else {
            binary(payload.clone())
        }
    };
    let messages = data.messages(length, COUNT);
    let time = Duration::from_secs(seconds);
    let (last, earlier) = messages.split_last().expect("a case sends messages");
    let mut steps: Vec<Step<WebSocket>> = Vec::with_capacity(2 * COUNT);
    for message in earlier {
        steps.push(send(Frame::compressed(code, message.clone(), fragment)));
        steps.push(within(
            time,
            [on(Pattern::Records(vec![record(message)]), proceed())],
        ));
    }
    let script = Script::opened(role, Offer::Deflate(negotiated.negotiation()))
        .steps(steps)
        .send([Frame::compressed(code, last.clone(), fragment)]);
    Case::new(identifier, role)
        .origin(Origin::upstream("Autobahn", autobahn))
        .reference(Section::new("RFC 7692", section), Level::Must, requirement)
        .feature(Feature::PermessageDeflate)
        .steps(script.closed_by_peer(time, [record(last)], &[NORMAL]))
}
