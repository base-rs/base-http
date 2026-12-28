// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Autobahn's routing, as its fuzzing server's `onConnect` and `onOpen` route a client ([`fuzzing.py`](https://github.com/crossbario/autobahn-testsuite/blob/9afe7cf359/autobahntestsuite/autobahntestsuite/fuzzing.py#L296-L330), [`fuzzing.py`](https://github.com/crossbario/autobahn-testsuite/blob/9afe7cf359/autobahntestsuite/autobahntestsuite/fuzzing.py#L1065-L1135)), in the same order: the opening handshake, as Autobahn's server checks it first, of any path, `/runCase` too, then the path, then the parameters, then what the route needs of them. A request Autobahn refuses by raising in `onConnect` is refused as it is, with 500, the body saying what Autobahn raises, which Autobahn's server does not send, but where the design says otherwise: `/updateReports` ends the run, whatever `shutdownOnComplete` says, and `/stopServer` writes the report, any other path is answered 404, whatever its parameters, a case out of range, or a `casetuple` the run does not offer, is answered 404, a case that has run is refused with 409, and `/getCaseStatus` for a case not run is answered 404.
//!
//! A request that is not an opening handshake is refused in the order Autobahn 0.10.9's server checks it, with its status page off, as `"options": {"webStatus": false}` turns it off (`autobahn/websocket/protocol.py`, lines 2798 to 2799 and 2865 to 2902), but not byte for byte as it refuses it: a method other than `GET` with 405, then a `GET` without `Upgrade` with 426, then an opening handshake the suite's own check finds invalid with 400, saying what is wrong as that check finds it, and, for its `Sec-WebSocket-Version`, missing or other than 13, naming the version the routing speaks, `Sec-WebSocket-Version: 13`, as RFC 6455 §4.2.2 requires, where Autobahn's server names `13,8,0` only for a version it reads but does not speak. Speaking version 13 alone is the suite's choice as well as RFC 6455's: Autobahn's server also accepts version 8, the last draft before RFC 6455, and a handshake naming version 0 with Hixie-76's keys, which the routing refuses as any version other than 13. Autobahn's server makes checks of its own, in an order and with reasons of its own, some between the method and `Upgrade`. With its status page on, its default, Autobahn's server answers a `GET` without `Upgrade` with a page instead. As a `/runCase` that is not a valid opening handshake is refused before its parameters are read, its case does not run.
//!
//! The cases are numbered from 1 as Autobahn numbers them, in the order of their Autobahn numbers, `1.1.1` before `1.1.2` and `9.1.1` before `10.1.1`, and the suite's own cases after them, in the suite's order, so that `case=N` is Autobahn's case N for each of Autobahn's cases the run offers before the first it does not.

use super::Route;
use super::reply::Reply;
use super::request::{Target, parameters};
use crate::WebSocket;
use crate::model::Head;
use crate::runner::behavior;
use base_conformance::runner::{CaseState, ClientRun};
use base_conformance::{Metadata, Origin};
use serde::Serialize;

/// The paths Autobahn answers itself, each over WebSocket. `/runCase` is not one: it runs a case.
const CONTROL: [&str; 5] = [
    "/getCaseCount",
    "/getCaseInfo",
    "/getCaseStatus",
    "/updateReports",
    "/stopServer",
];

/// The characters Python 2's `str.strip` strips, as Autobahn strips a `casetuple`, and `int` a `case`.
const WHITESPACE: [char; 6] = [' ', '\t', '\n', '\r', '\u{b}', '\u{c}'];

/// What `/getCaseInfo` answers.
#[derive(Serialize)]
struct Info<'r> {
    id: &'r str,
    description: String,
}

/// What `/getCaseStatus` answers.
#[derive(Serialize)]
struct Status {
    behavior: &'static str,
}

/// A refusal as Autobahn refuses a request in `onConnect`, by raising: 500, with what it raises.
fn raised(why: impl Into<String>) -> Reply {
    Reply::refusal(500, "Internal Server Error", why)
}

/// Autobahn's identifier for `case`, its origin's, or the suite's own for a case Autobahn does not have.
fn identifier<F>(case: &Metadata<F>) -> &str {
    match &case.origin {
        Origin::Upstream {
            upstream,
            identifier,
        } if upstream == "Autobahn" => identifier,
        _ => &case.identifier,
    }
}

/// The Autobahn number of `case`, as the tuple of integers by which Autobahn orders its cases, if it is one of Autobahn's.
fn number<F>(case: &Metadata<F>) -> Option<Vec<u32>> {
    match &case.origin {
        Origin::Upstream {
            upstream,
            identifier,
        } if upstream == "Autobahn" => Some(
            identifier
                .split('.')
                .map(|part| part.parse().unwrap_or(u32::MAX))
                .collect(),
        ),
        _ => None,
    }
}

/// The cases `run` offers, in the order Autobahn numbers them: Autobahn's, by their numbers, then the suite's own, in the suite's order.
fn numbered(run: &ClientRun<WebSocket>) -> Vec<&Metadata<crate::Feature>> {
    let mut cases: Vec<_> = run.cases().collect();
    // A stable sort, which keeps the suite's own cases in its order.
    cases.sort_by_key(|case| number(case).map_or((1, Vec::new()), |number| (0, number)));
    cases
}

/// The integer `text` is as Python 2's `int` reads it, of any size: whitespace around it, a sign or not, whitespace again, and decimal digits. Its value when it fits 64 bits, or else its text as Python writes it, its sign, if negative, and its digits without leading zeros; none when it is not an integer.
fn integer(text: &str) -> Option<Result<i64, String>> {
    let text = text.trim_matches(WHITESPACE);
    let (sign, rest) = match text.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", text.strip_prefix('+').unwrap_or(text)),
    };
    let digits = rest.trim_start_matches(WHITESPACE);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let digits = digits.trim_start_matches('0');
    let written = format!("{sign}{}", if digits.is_empty() { "0" } else { digits });
    Some(match written.parse() {
        Ok(value) => Ok(value),
        Err(_) => Err(written),
    })
}

/// The request's parameters, as Autobahn's `onConnect` reads them.
struct Parameters {
    agent: Option<String>,
    /// The case, from 1, in the order the run offers its cases.
    case: Option<usize>,
}

impl Parameters {
    /// Reads `query` as Autobahn does, against the cases the run offers, `cases`.
    fn read(query: &str, cases: &[&Metadata<crate::Feature>]) -> Result<Self, Reply> {
        let pairs = parameters(query);
        let single = |name: &str, plural: &str| match pairs
            .iter()
            .filter(|(given, _)| given == name)
            .map(|(_, value)| value.as_str())
            .collect::<Vec<_>>()[..]
        {
            [] => Ok(None),
            [value] => Ok(Some(value)),
            _ => Err(raised(format!("multiple {plural} specified"))),
        };
        let agent = single("agent", "agents")?.map(str::to_owned);
        let mut case = None;
        if let Some(tuple) = single("casetuple", "test cases")? {
            let tuple = tuple.trim_matches(WHITESPACE);
            let position = cases
                .iter()
                .position(|case| {
                    matches!(&case.origin, Origin::Upstream { upstream, identifier } if upstream == "Autobahn" && identifier == tuple)
                })
                .ok_or_else(|| {
                    Reply::not_found(format!(
                        "the run offers no case of Autobahn's {tuple}: `/getCaseCount` counts the cases it offers"
                    ))
                })?;
            case = Some(Ok(
                i64::try_from(position + 1).expect("a case's place fits in 64 bits")
            ));
        }
        let out_of_range = |number: &str| {
            Reply::not_found(format!(
                "case {number} not found: the run offers cases 1 to {}, which `/getCaseCount` counts",
                cases.len()
            ))
        };
        // A case beyond 64 bits, which Python reads all the same, is out of range.
        if let Some(number) = single("case", "test cases")? {
            case = Some(
                integer(number).ok_or_else(|| raised(format!("invalid test case ID {number}")))?,
            );
        }
        single("shutdownOnComplete", "values")
            .map_err(|_| raised("shutdownOnComplete only supports a single Boolean value"))?;
        // Autobahn checks the case's range once it has read every parameter, and reads a case of 0 as none.
        let case = match case {
            None | Some(Ok(0)) => None,
            Some(Ok(number)) => Some(
                usize::try_from(number)
                    .ok()
                    .filter(|number| (1..=cases.len()).contains(number))
                    .ok_or_else(|| out_of_range(&number.to_string()))?,
            ),
            Some(Err(beyond)) => return Err(out_of_range(&beyond)),
        };
        Ok(Self { agent, case })
    }
}

/// Routes the request `head` as Autobahn's fuzzing server does.
pub(super) fn route(head: &Head, run: &ClientRun<WebSocket>) -> Route {
    let target = Target::of(head);
    // Autobahn's server checks the opening handshake before it reads the path or the parameters, of any path: the method, then `Upgrade`, then the rest, which the suite's own check of an opening handshake judges here.
    if target.method != "GET" {
        return Route::Reply(Reply::refusal(
            405,
            "Method Not Allowed",
            format!("HTTP method '{}' not allowed", target.method),
        ));
    }
    if head.values("upgrade").next().is_none() {
        return Route::Reply(Reply::refusal(
            426,
            "Upgrade Required",
            "HTTP Upgrade header missing",
        ));
    }
    let key = match Reply::opening_key(head) {
        Ok(key) => key,
        Err(refusal) => return Route::Reply(refusal),
    };
    if target.path != "/runCase" && !CONTROL.contains(&target.path) {
        return Route::Reply(Reply::not_found(format!(
            "`{}` is not one of Autobahn's routes: `/getCaseCount`, `/runCase`, `/getCaseInfo`, `/getCaseStatus`, `/updateReports` and `/stopServer`",
            target.path
        )));
    }
    let cases = numbered(run);
    route_parameters(target, key, &cases, run).unwrap_or_else(Route::Reply)
}

fn route_parameters(
    target: Target<'_>,
    key: Vec<u8>,
    cases: &[&Metadata<crate::Feature>],
    run: &ClientRun<WebSocket>,
) -> Result<Route, Reply> {
    let Parameters { agent, case } = Parameters::read(target.query, cases)?;
    let needs_case = |missing: &str| {
        case.map(|number| cases[number - 1])
            .ok_or_else(|| raised(missing))
    };
    let needs_agent = |missing: &str| agent.is_some().then_some(()).ok_or_else(|| raised(missing));
    // Autobahn sends its replies' closes without a code.
    let reply = |message: Option<String>| Reply::WebSocket {
        key: key.clone(),
        message,
        close: Some(Vec::new()),
    };
    Ok(match target.path {
        "/runCase" => {
            let case = needs_case("need case to run")?;
            needs_agent("need agent to run case")?;
            match run.state(&case.identifier) {
                CaseState::Pending => Route::Case(case.identifier.to_string()),
                _ => Route::Reply(Reply::conflict(&case.identifier)),
            }
        }
        "/updateReports" => {
            needs_agent("need agent to update reports for")?;
            Route::End(reply(None))
        }
        "/getCaseCount" => Route::Reply(reply(Some(cases.len().to_string()))),
        "/getCaseInfo" => {
            let case = needs_case("need case to get info")?;
            let info = Info {
                id: identifier(case),
                description: case.heading(),
            };
            Route::Reply(reply(Some(
                serde_json::to_string(&info).expect("a case's information serialises"),
            )))
        }
        "/getCaseStatus" => {
            let case = needs_case("need case to get status")?;
            needs_agent("need agent to get status")?;
            let CaseState::Ran(verdict) = run.state(&case.identifier) else {
                return Err(Reply::not_found(format!(
                    "the case {} has not run, so it has no status yet",
                    identifier(case)
                )));
            };
            let status = Status {
                behavior: behavior(verdict.kind()),
            };
            Route::Reply(reply(Some(
                serde_json::to_string(&status).expect("a status serialises"),
            )))
        }
        // Autobahn's server stops at once, leaving the connection without a close.
        "/stopServer" => Route::End(Reply::WebSocket {
            key,
            message: None,
            close: None,
        }),
        path => unreachable!("`route` answers any other path than Autobahn's routes: {path}"),
    })
}
