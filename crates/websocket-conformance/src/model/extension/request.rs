// Released under the Apache License 2.0.
// Copyright, 2011-2025, by typedef int GmbH.
// Copyright, 2013-2015, by Tavendo GmbH.
// Copyright, 2026, by Samuel Williams.

// Ported from Autobahn|Testsuite, Copyright (c) typedef int GmbH, and modified by Samuel Williams in 2026, as `license-autobahn.md` lists.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License in `license-autobahn.md`, or at http://www.apache.org/licenses/LICENSE-2.0. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.
//
// The request's arguments, and the rule that a request for the client's window applies only to an offer with `client_max_window_bits`, are ported from Autobahn|Python's `autobahn/websocket/compress_deflate.py`, version 0.10.9, Copyright (c) Tavendo GmbH, under the MIT License, whose terms `license.md` gives.

//! What Autobahn's server asks of a client's permessage-deflate offers, and how it accepts one, as the accept functions of its `case/case12_x_x.py`, `accept1` to `accept7`, do.

use super::Parameters;

/// What the response of Autobahn's server asks of the client, one of its accept functions' `PerMessageDeflateOfferAccept` arguments: no context takeover, and a window of `max_window_bits` when not 0.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request {
    pub no_context_takeover: bool,
    pub max_window_bits: u8,
}

/// The response that accepts the first of `offers` that one of `requests` applies to, trying each request in turn, as Autobahn's accept functions do: a request for a window applies to an offer with `client_max_window_bits`, and any other to every offer, since every client supports `client_no_context_takeover` (RFC 7692 §7.1.1.2). The response keeps the offer's requests of the server, as Autobahn's does, and gives the index of the offer it accepts.
pub fn accept(requests: &[Request], offers: &[Parameters]) -> Option<(usize, Parameters)> {
    requests.iter().find_map(|request| {
        let index = offers
            .iter()
            .position(|offer| request.max_window_bits == 0 || offer.client_max_window_bits)?;
        let offer = &offers[index];
        let bits = (request.max_window_bits != 0).then_some(request.max_window_bits);
        Some((
            index,
            Parameters {
                server_no_context_takeover: offer.server_no_context_takeover,
                client_no_context_takeover: request.no_context_takeover,
                server_max_window_bits: offer.server_max_window_bits,
                client_max_window_bits: bits.is_some(),
                client_window_bits: bits,
            },
        ))
    })
}
