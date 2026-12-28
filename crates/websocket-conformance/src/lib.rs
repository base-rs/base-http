// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A WebSocket conformance suite: the cases of [RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html) and of [Autobahn|Testsuite](https://github.com/crossbario/autobahn-testsuite), run at the wire by a test peer with its own reference model, against a server or a client under test.
//!
//! An implementation runs the suite from its own tests, with a runner function that starts the implementation for each case:
//!
//! ```text
//! fn run(case: ServerCase<WebSocket>) -> Completed<WebSocket> {
//!     let server = start_echo_server();
//!     case.run(server.address())
//! }
//!
//! base_http_websocket_conformance::server_tests! { run: run }
//! ```
//!
//! A server under test echoes every message it receives, as Autobahn's fuzzing client expects; a client under test connects to the URL it is given and echoes every message, as Autobahn's fuzzing server expects.

// The suite's macros reach the scaffolding through the suite, as `$crate::__base_conformance`.
#[doc(hidden)]
pub use base_conformance as __base_conformance;

pub mod autobahn;
pub mod cases;
mod list;
pub mod model;
pub mod pattern;
#[cfg(feature = "runner")]
pub mod routing;
#[cfg(feature = "runner")]
pub mod runner;

pub use list::{AUTOBAHN, case};

pub use model::{Bytes, Frame, Observation};
pub use pattern::{Pattern, Record};

use base_conformance::{
    Alternative, Expected, Role, Step, capture, end, expect, on, proceed, send, within,
};
use model::frame::{Request, Response};
use std::time::Duration;

/// The WebSocket protocol, as the suite models it.
#[derive(Debug)]
pub struct WebSocket;

/// The optional features an implementation may declare.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Feature {
    /// The permessage-deflate extension ([RFC 7692](https://www.rfc-editor.org/rfc/rfc7692.html)), which Autobahn's sections 12 and 13 need.
    PermessageDeflate,
}

impl base_conformance::Feature for Feature {
    const ALL: &'static [Self] = &[Self::PermessageDeflate];

    fn name(&self) -> &'static str {
        match self {
            Self::PermessageDeflate => "permessage-deflate",
        }
    }
}

/// What the peer's opening handshake offers, or accepts of a client's offers: no subprotocol, and no extension or permessage-deflate.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Default, PartialEq, Eq)]
pub enum Offer {
    /// No extension.
    #[default]
    None,
    /// permessage-deflate, as Autobahn's sections 12 and 13 negotiate it.
    Deflate(Negotiation),
}

/// How the peer negotiates permessage-deflate: the offers it makes a server, and the response it makes a client, as one of Autobahn's cases makes them in each role.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Negotiation {
    /// The peer's offers to a server under test, in order of preference.
    pub offers: Vec<model::extension::Parameters>,
    /// What the peer's response asks of a client under test: the first of these that applies to one of its offers.
    pub requests: Vec<model::extension::Request>,
    /// What a server earns by declining every offer, when RFC 7692 lets it; otherwise declining fails, for a server that declares permessage-deflate supports its default.
    pub declined: Option<Allowed>,
    /// What a client earns whose offers none of the requests applies to, when RFC 7692 lets it make them; otherwise such offers fail.
    pub unacceptable: Option<Allowed>,
}

/// A verdict for what RFC 7692 allows but does not prefer, or leaves to an implementation.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Allowed {
    /// What a `SHOULD` or `RECOMMENDED` prefers otherwise, for this reason.
    NonStrict(&'static str),
    /// What a `MAY` leaves open, for this reason.
    Informational(&'static str),
}

impl Allowed {
    fn verdict(self) -> base_conformance::Verdict {
        match self {
            Self::NonStrict(reason) => base_conformance::Verdict::non_strict(reason),
            Self::Informational(reason) => base_conformance::Verdict::informational(reason),
        }
    }
}

/// Shows the offer as a case's listing names its `open` step: "open with the suite's opening handshake, offering no extension".
impl std::fmt::Debug for Offer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => {
                formatter.write_str("the suite's opening handshake, offering no extension")
            }
            Self::Deflate(negotiation) => {
                let offers: Vec<String> = negotiation
                    .offers
                    .iter()
                    .map(|offer| offer.offer())
                    .collect();
                write!(
                    formatter,
                    "the suite's opening handshake, offering a server `{}`, or accepting a client's offer of permessage-deflate",
                    offers.join(", ")
                )
            }
        }
    }
}

impl base_conformance::Protocol for WebSocket {
    const NAME: &'static str = "websocket";
    /// Autobahn's opening handshake timeout.
    const TIMEOUT: Duration = Duration::from_secs(5);

    type Feature = Feature;
    type Handshake = Offer;
    type Frame = Frame;
    type Observation = Observation;
    type Report = ();
    type Pattern = Pattern;

    fn handshake(offer: &Offer, role: Role, _features: &[Feature]) -> Vec<Step<Self>> {
        let negotiation = match offer {
            Offer::None => {
                return match role {
                    Role::Server => vec![
                        send(Frame::Request(Request::opening())),
                        expect(Pattern::Accepted),
                    ],
                    Role::Client => vec![
                        capture("key", Pattern::Opening),
                        send(Frame::Response(Response::accepting())),
                    ],
                };
            }
            Offer::Deflate(negotiation) => negotiation,
        };
        match role {
            Role::Server => {
                let offers: Vec<String> = negotiation
                    .offers
                    .iter()
                    .map(|offer| offer.offer())
                    .collect();
                let mut alternatives = vec![on(
                    Pattern::Deflated {
                        offers: negotiation.offers.clone(),
                    },
                    proceed(),
                )];
                alternatives.extend(
                    negotiation
                        .declined
                        .map(|allowed| on(Pattern::Declined, end(allowed.verdict()))),
                );
                vec![
                    send(Frame::Request(
                        Request::opening().field("Sec-WebSocket-Extensions", offers.join(", ")),
                    )),
                    within(Self::TIMEOUT, alternatives),
                ]
            }
            Role::Client => {
                let offering = |acceptable| {
                    Expected::Pattern(Pattern::Offering {
                        requests: negotiation.requests.clone(),
                        acceptable,
                    })
                };
                let mut alternatives = vec![Alternative {
                    expected: offering(true),
                    then: proceed(),
                    capture: Some("key"),
                }];
                alternatives.extend(negotiation.unacceptable.map(|allowed| Alternative {
                    expected: offering(false),
                    then: end(allowed.verdict()),
                    capture: None,
                }));
                vec![
                    within(Self::TIMEOUT, alternatives),
                    send(Frame::Response(
                        Response::accepting().deflate(negotiation.requests.clone()),
                    )),
                ]
            }
        }
    }
}

impl base_conformance::network::WireProtocol for WebSocket {
    type Codec = model::Codec;

    /// `ws` and `wss`, as RFC 6455 §3 defines them.
    const SCHEMES: &'static [base_conformance::network::Scheme] = &[
        base_conformance::network::Scheme {
            name: "ws",
            port: 80,
            tls: false,
        },
        base_conformance::network::Scheme {
            name: "wss",
            port: 443,
            tls: true,
        },
    ];

    fn server_codec(url: &base_conformance::network::ServerUrl) -> model::Codec {
        model::Codec::server(url)
    }

    fn client_codec() -> model::Codec {
        model::Codec::new(Role::Client)
    }

    /// The native routing's URL for a case, `/cases/{id}`, on the case's own port.
    fn client_url(
        address: std::net::SocketAddr,
        tls: bool,
        case: &base_conformance::Case<Self>,
    ) -> String {
        let scheme = if tls { "wss" } else { "ws" };
        format!("{scheme}://{address}/cases/{}", case.identifier())
    }
}

/// Generates a test for each server case, run by `run`, a function from [`ServerCase<WebSocket>`](base_conformance::network::ServerCase) to [`Completed<WebSocket>`](base_conformance::Completed) that starts the server under test for the case. `features` lists the features the server declares, and `expect` the cases it is known not to pass, each `non_strict("reason")` or `failing("reason")`.
#[macro_export]
macro_rules! server_tests {
	(run: $($run:tt)::+ $(, features: [$($feature:ident),* $(,)?])? $(, expect: { $($expect:tt)* })? $(,)?) => {
		$crate::__websocket_server_cases! { tests { run: $($run)::+, features: [$($($crate::Feature::$feature),*)?], expect: { $($($expect)*)? } } }
	};
}

/// Generates a test for each client case, run by `run`, a function from [`ClientCase<WebSocket>`](base_conformance::network::ClientCase) to [`Completed<WebSocket>`](base_conformance::Completed) that runs the client under test against the case's URL, as [`server_tests!`] does for servers.
#[macro_export]
macro_rules! client_tests {
	(run: $($run:tt)::+ $(, features: [$($feature:ident),* $(,)?])? $(, expect: { $($expect:tt)* })? $(,)?) => {
		$crate::__websocket_client_cases! { tests { run: $($run)::+, features: [$($($crate::Feature::$feature),*)?], expect: { $($($expect)*)? } } }
	};
}

/// Every server case, in order.
pub fn server_cases() -> Vec<base_conformance::Case<WebSocket>> {
    __websocket_server_cases!(list)
}

/// Every client case, in order.
pub fn client_cases() -> Vec<base_conformance::Case<WebSocket>> {
    __websocket_client_cases!(list)
}

/// Every case: the server cases, then the client cases, as the runner takes them.
pub fn server_and_client_cases() -> Vec<base_conformance::Case<WebSocket>> {
    let mut cases = server_cases();
    cases.extend(client_cases());
    cases
}

#[cfg(test)]
mod tests {
    use super::{Feature, WebSocket};
    use base_conformance::Feature as _;
    use base_conformance::network::WireProtocol;

    #[test]
    fn shows_the_offer() {
        assert_eq!(
            format!("{:?}", super::Offer::None),
            "the suite's opening handshake, offering no extension"
        );
    }

    #[test]
    fn names_every_case_once_in_its_role() {
        // The lists are built once: the thousand round trips of sections 9.7, 9.8, 12 and 13 make them large.
        let cases = super::server_and_client_cases();
        let servers = cases
            .iter()
            .filter(|case| case.metadata().role == base_conformance::Role::Server)
            .count();
        assert_eq!((servers, cases.len() - servers), (524, 525));
        assert!(
            cases[..servers]
                .iter()
                .all(|case| case.metadata().role == base_conformance::Role::Server)
        );
        let names: std::collections::HashSet<_> = cases
            .iter()
            .map(|case| (case.metadata().role, case.identifier()))
            .collect();
        assert_eq!(names.len(), cases.len());
        // A case ported from Autobahn has one identifier in both roles, and only they share one.
        let identifiers: std::collections::HashSet<&str> =
            cases.iter().map(|case| case.identifier()).collect();
        assert_eq!(identifiers.len(), cases.len() - super::AUTOBAHN.len());
    }

    #[test]
    fn negotiates_permessage_deflate_in_the_opening_handshake() {
        use crate::cases::permessage_deflate::Negotiated;
        use base_conformance::{Expect, Protocol, Role, Step, Then, Verdict, VerdictKind};
        // What each alternative of the handshake's expectation does: continue, or end with a verdict.
        let alternatives = |steps: &[Step<WebSocket>]| -> Vec<Option<VerdictKind>> {
            let expect: &Expect<WebSocket> = steps
                .iter()
                .find_map(|step| match step {
                    Step::Expect(expect) => Some(expect),
                    _ => None,
                })
                .unwrap();
            expect
                .alternatives
                .iter()
                .map(|alternative| match &alternative.then {
                    Then::Continue(Verdict::Pass) => None,
                    Then::Continue(verdict) | Then::End(verdict) => Some(verdict.kind()),
                })
                .collect()
        };
        for (negotiated, server, client) in [
            (Negotiated::Default, vec![None], vec![None]),
            (
                Negotiated::NoContextTakeover,
                vec![None, Some(VerdictKind::NonStrict)],
                vec![None],
            ),
            (
                Negotiated::Window9,
                vec![None, Some(VerdictKind::Informational)],
                vec![None, Some(VerdictKind::Informational)],
            ),
            (Negotiated::Fallback, vec![None], vec![None]),
        ] {
            let offer = super::Offer::Deflate(negotiated.negotiation());
            let steps = WebSocket::handshake(&offer, Role::Server, &[]);
            assert_eq!(alternatives(&steps), server, "{negotiated:?}");
            let steps = WebSocket::handshake(&offer, Role::Client, &[]);
            assert_eq!(alternatives(&steps), client, "{negotiated:?}");
        }
        let offer = super::Offer::Deflate(Negotiated::Fallback.negotiation());
        assert_eq!(
            format!("{offer:?}"),
            "the suite's opening handshake, offering a server `permessage-deflate; client_no_context_takeover; client_max_window_bits; server_no_context_takeover; server_max_window_bits=9, permessage-deflate; client_no_context_takeover; client_max_window_bits; server_no_context_takeover, permessage-deflate; client_no_context_takeover; client_max_window_bits`, or accepting a client's offer of permessage-deflate"
        );
        for negotiated in [
            Negotiated::Window15,
            Negotiated::Window9NoContextTakeover,
            Negotiated::Window15NoContextTakeover,
        ] {
            let negotiation = negotiated.negotiation();
            assert_eq!(negotiation.offers.len(), 1);
            assert!(negotiation.offers[0].server_max_window_bits.is_some());
            assert!(negotiation.unacceptable.is_some());
        }
    }

    #[test]
    fn builds_each_case_alone() {
        for case in super::server_and_client_cases() {
            let role = case.metadata().role;
            let alone = super::case(role, case.identifier()).unwrap();
            assert_eq!(
                (
                    alone.identifier(),
                    alone.metadata().role,
                    alone.metadata().origin.to_string()
                ),
                (case.identifier(), role, case.metadata().origin.to_string())
            );
        }
        assert!(super::case(base_conformance::Role::Server, "response_without_accept").is_none());
        assert!(super::case(base_conformance::Role::Client, "request_with_post").is_none());
    }

    #[test]
    fn names_features() {
        assert_eq!(Feature::PermessageDeflate.name(), "permessage-deflate");
        assert_eq!(Feature::ALL, [Feature::PermessageDeflate]);
    }

    #[test]
    fn gives_a_client_autobahn_s_url() {
        let case = base_conformance::Case::client("empty_ping");
        let address = "127.0.0.1:9001".parse().unwrap();
        assert_eq!(
            WebSocket::client_url(address, false, &case),
            "ws://127.0.0.1:9001/cases/empty_ping"
        );
        assert_eq!(
            WebSocket::client_url(address, true, &case),
            "wss://127.0.0.1:9001/cases/empty_ping"
        );
    }
}
