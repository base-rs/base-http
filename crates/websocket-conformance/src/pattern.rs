// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! What the test peer accepts.

use crate::WebSocket;
use crate::model::extension::{self, Kind, PERMESSAGE_DEFLATE, Parameters, Request};
use crate::model::frame::{KEY, opcode};
use crate::model::{Bytes, Head, Observation, Observed, Shown, accept, base64_decode};
use base_conformance::{Captures, Event, Progress, Reason, Value};
use std::fmt;

/// What the implementation sent that the peer accepts.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Pattern {
    /// A server's acceptance of the peer's opening handshake, with the key [`KEY`], selecting no extension and no subprotocol, as the peer offers none a server could know ([§4.2.2](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2.2), [§4.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.1)).
    Accepted,
    /// A server's acceptance of the peer's opening handshake, which offered permessage-deflate with `offers`, accepting one of them ([RFC 7692 §5](https://www.rfc-editor.org/rfc/rfc7692.html#section-5), [§7.1](https://www.rfc-editor.org/rfc/rfc7692.html#section-7.1)).
    Deflated { offers: Vec<Parameters> },
    /// A server's acceptance of the peer's opening handshake declining every extension offered: with no `Sec-WebSocket-Extensions` field ([RFC 7692 §5](https://www.rfc-editor.org/rfc/rfc7692.html#section-5)).
    Declined,
    /// A client's opening handshake ([§4.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.1)), yielding its key.
    Opening,
    /// A client's opening handshake offering permessage-deflate with valid parameters ([RFC 7692 §7.1](https://www.rfc-editor.org/rfc/rfc7692.html#section-7.1)), yielding its key: when `acceptable`, an offer one of `requests` applies to, as the peer's response accepts it, and otherwise offers none of them applies to.
    Offering {
        requests: Vec<Request>,
        acceptable: bool,
    },
    /// A server's refusal of an opening handshake: a response with a client error status, and, when `versions`, a `Sec-WebSocket-Version` field naming version 13 ([§4.2.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2.1), [§4.4](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.4)).
    Refused { versions: bool },
    /// These records, in order: messages, assembled from their fragments, pings and pongs, as Autobahn's `expected` lists them.
    Records(Vec<Record>),
    /// These records, then a close frame with one of `codes` or with no code, as Autobahn's `expectedClose` accepts one, yielding the code's two bytes, or none, for the peer's reply.
    Closing {
        records: Vec<Record>,
        codes: Vec<u16>,
    },
    /// These records, then the transport closing without a close frame, as Autobahn's `requireClean: false` allows a connection to be failed.
    Dropped(Vec<Record>),
}

/// What Autobahn records of what it receives.
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Record {
    Text(Bytes),
    Binary(Bytes),
    Ping(Bytes),
    Pong(Bytes),
}

impl Record {
    fn received(opcode: u8, payload: &[u8]) -> Received<'_> {
        Received { opcode, payload }
    }

    fn matches(&self, received: &Received<'_>) -> bool {
        match (self, received.opcode) {
            (Self::Text(bytes), opcode::TEXT)
            | (Self::Binary(bytes), opcode::BINARY)
            | (Self::Ping(bytes), opcode::PING)
            | (Self::Pong(bytes), opcode::PONG) => bytes.matches(received.payload),
            _ => false,
        }
    }
}

impl fmt::Display for Record {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text(bytes) => write!(formatter, "a text message {bytes}"),
            Self::Binary(bytes) => write!(formatter, "a binary message {bytes}"),
            Self::Ping(bytes) => write!(formatter, "a ping {bytes}"),
            Self::Pong(bytes) => write!(formatter, "a pong {bytes}"),
        }
    }
}

/// A record as it arrived.
struct Received<'a> {
    opcode: u8,
    payload: &'a [u8],
}

impl fmt::Display for Received<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self.opcode {
            opcode::TEXT => "a text message",
            opcode::BINARY => "a binary message",
            opcode::PING => "a ping",
            _ => "a pong",
        };
        write!(formatter, "{name} {}", Shown(self.payload))
    }
}

impl fmt::Display for Pattern {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Accepted => formatter.write_str("the server accepting the opening handshake"),
            Self::Deflated { .. } => formatter.write_str(
                "the server accepting the opening handshake and one of its permessage-deflate offers",
            ),
            Self::Declined => formatter.write_str(
                "the server accepting the opening handshake, declining permessage-deflate",
            ),
            Self::Opening => formatter.write_str("the client's opening handshake"),
            Self::Offering {
                acceptable: true, ..
            } => formatter.write_str(
                "the client's opening handshake, offering permessage-deflate as the response can accept it",
            ),
            Self::Offering {
                acceptable: false, ..
            } => formatter.write_str(
                "the client's opening handshake, offering permessage-deflate only as the response cannot accept it",
            ),
            Self::Refused { versions: false } => {
                formatter.write_str("the server refusing the opening handshake with a client error")
            }
            Self::Refused { versions: true } => formatter.write_str(
                "the server refusing the opening handshake with a client error naming version 13",
            ),
            Self::Records(records) => write!(formatter, "{}", Listed(records)),
            Self::Closing { records, codes } => {
                if !records.is_empty() {
                    write!(formatter, "{}, then ", Listed(records))?;
                }
                write!(formatter, "a close with {} or no code", Codes(codes))
            }
            Self::Dropped(records) => {
                if !records.is_empty() {
                    write!(formatter, "{}, then ", Listed(records))?;
                }
                formatter.write_str("the transport closing")
            }
        }
    }
}

struct Listed<'a>(&'a [Record]);

impl fmt::Display for Listed<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let records: Vec<String> = self.0.iter().map(ToString::to_string).collect();
        if records.is_empty() {
            formatter.write_str("nothing")
        } else {
            formatter.write_str(&records.join(", "))
        }
    }
}

struct Codes<'a>(&'a [u16]);

impl fmt::Display for Codes<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let codes: Vec<String> = self.0.iter().map(ToString::to_string).collect();
        write!(formatter, "the code {}", codes.join(" or "))
    }
}

/// What a pattern remembers while an expectation waits.
#[derive(Debug, Default)]
pub struct State {
    /// How many records have arrived.
    records: usize,
    /// The message being assembled: its opcode and what has arrived of it.
    message: Option<(u8, Vec<u8>)>,
}

fn mismatch(subject: &str, expected: impl fmt::Display, observed: impl fmt::Display) -> Progress {
    Progress::Mismatched(
        Reason::new(subject.to_owned())
            .with_expected(expected)
            .with_observed(observed),
    )
}

/// Records that differ from every expected list fail the case as Autobahn grades it.
fn failed(expected: impl fmt::Display, observed: impl fmt::Display) -> Progress {
    Progress::Mismatched(
        Reason::new("the records")
            .with_expected(expected)
            .with_observed(observed)
            .with_upstream_grade("FAILED"),
    )
}

/// Describes an event for a reason.
struct Described<'a>(&'a Event<WebSocket>);

impl fmt::Display for Described<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Event::Observed(Observation::Head(head)) => {
                write!(formatter, "the head {:?}", head.start)
            }
            Event::Observed(Observation::Body(body)) => write!(formatter, "a body {}", Shown(body)),
            Event::Observed(Observation::Frame(frame)) => write!(formatter, "the frame {frame:?}"),
            Event::Observed(Observation::Truncated(bytes)) => write!(
                formatter,
                "{} cut short by the transport closing",
                Shown(bytes)
            ),
            Event::Closed(closure) => write!(formatter, "{closure}"),
            Event::Report(()) => formatter.write_str("a report"),
        }
    }
}

impl base_conformance::Pattern<WebSocket> for Pattern {
    type State = State;

    fn observe(
        &self,
        state: &mut State,
        event: &Event<WebSocket>,
        _captures: &Captures,
    ) -> Progress {
        match self {
            Self::Accepted => match head(event) {
                Ok(head) => accepted(head, Offered::Nothing),
                Err(observed) => mismatch("the opening handshake", self, observed),
            },
            Self::Deflated { offers } => match head(event) {
                Ok(head) => accepted(head, Offered::Deflate(offers)),
                Err(observed) => mismatch("the opening handshake", self, observed),
            },
            Self::Declined => match head(event) {
                Ok(head) => accepted(head, Offered::Declined),
                Err(observed) => mismatch("the opening handshake", self, observed),
            },
            Self::Opening => match head(event) {
                Ok(head) => opening(head),
                Err(observed) => mismatch("the opening handshake", self, observed),
            },
            Self::Offering {
                requests,
                acceptable,
            } => match head(event) {
                Ok(head) => match opening(head) {
                    Progress::Matched(key) => offering(head, requests, *acceptable)
                        .map_or(Progress::Matched(key), Progress::Mismatched),
                    progress => progress,
                },
                Err(observed) => mismatch("the opening handshake", self, observed),
            },
            Self::Refused { versions } => match head(event) {
                Ok(head) => refused(head, *versions),
                Err(observed) => mismatch("the opening handshake", self, observed),
            },
            Self::Records(records) => self.records(state, records, Ending::None, event),
            Self::Closing { records, codes } => {
                self.records(state, records, Ending::Close(codes), event)
            }
            Self::Dropped(records) => self.records(state, records, Ending::Dropped, event),
        }
    }

    fn missing(&self, state: &State) -> Option<Reason> {
        let records = match self {
            Self::Records(records) | Self::Closing { records, .. } | Self::Dropped(records) => {
                records
            }
            _ => return None,
        };
        let mut reason = Reason::new(format!(
            "received {} of {} records",
            state.records.min(records.len()),
            records.len()
        ));
        if let Some((_, partial)) = &state.message {
            reason.push(Reason::new(format!("and {} of a message", Shown(partial))));
        }
        Some(reason)
    }
}

/// What follows a pattern's records.
#[derive(Clone, Copy)]
enum Ending<'a> {
    /// Nothing: the pattern matches once the records have arrived.
    None,
    /// A close frame with one of these codes, or none.
    Close(&'a [u16]),
    /// The transport closing.
    Dropped,
}

impl Pattern {
    /// Judges an event against records, then what `ending` says follows them.
    fn records(
        &self,
        state: &mut State,
        records: &[Record],
        ending: Ending<'_>,
        event: &Event<WebSocket>,
    ) -> Progress {
        let done = state.records == records.len() && state.message.is_none();
        let frame = match event {
            Event::Observed(Observation::Frame(frame)) => frame,
            Event::Closed(_) if done && matches!(ending, Ending::Dropped) => {
                return Progress::Matched(None);
            }
            _ => return self.unexpected(state, records, event),
        };
        if let Some(violation) = frame.violation() {
            return Progress::Mismatched(
                Reason::new("a frame")
                    .with_expected("a valid frame")
                    .with_observed(format!("{frame:?}: {violation}"))
                    .with_upstream_grade("FAILED"),
            );
        }
        if frame.opcode == opcode::CLOSE {
            return match ending {
                Ending::Close(codes) if done => closed(frame, codes),
                _ => self.unexpected(state, records, event),
            };
        }
        let received = match (frame.opcode, &mut state.message) {
            (opcode::PING | opcode::PONG, _) => Record::received(frame.opcode, &frame.payload),
            (opcode::TEXT | opcode::BINARY, Some(_)) => {
                return Progress::Mismatched(
                    Reason::new("a fragmented message")
                        .with_expected("a continuation frame")
                        .with_observed(format!(
                            "{frame:?}, beginning a message before the last ended"
                        ))
                        .with_upstream_grade("FAILED"),
                );
            }
            (opcode::CONTINUATION, None) => {
                return Progress::Mismatched(
                    Reason::new("a message")
                        .with_expected("a text or binary frame to begin it")
                        .with_observed(format!("{frame:?}, continuing no message"))
                        .with_upstream_grade("FAILED"),
                );
            }
            (code, message) => {
                let (code, mut payload) = match message.take() {
                    Some((code, mut partial)) => {
                        partial.extend_from_slice(&frame.payload);
                        (code, partial)
                    }
                    None => (code, frame.payload.clone()),
                };
                if !frame.fin {
                    *message = Some((code, std::mem::take(&mut payload)));
                    return Progress::Pending;
                }
                return self.record(state, records, ending, &Record::received(code, &payload));
            }
        };
        self.record(state, records, ending, &received)
    }

    fn record(
        &self,
        state: &mut State,
        records: &[Record],
        ending: Ending<'_>,
        received: &Received<'_>,
    ) -> Progress {
        match records.get(state.records) {
            Some(record) if record.matches(received) => {
                state.records += 1;
                if state.records == records.len() && matches!(ending, Ending::None) {
                    Progress::Matched(None)
                } else {
                    Progress::Pending
                }
            }
            Some(record) => failed(record, received),
            None => failed(self.next(state, records), received),
        }
    }

    fn unexpected(&self, state: &State, records: &[Record], event: &Event<WebSocket>) -> Progress {
        failed(self.next(state, records), Described(event))
    }

    /// What the pattern waits for next.
    fn next(&self, state: &State, records: &[Record]) -> String {
        match (records.get(state.records), self) {
            (Some(record), _) => record.to_string(),
            (None, Self::Closing { codes, .. }) => Self::Closing {
                records: Vec::new(),
                codes: codes.clone(),
            }
            .to_string(),
            (None, Self::Dropped(_)) => Self::Dropped(Vec::new()).to_string(),
            (None, _) => "nothing more".to_owned(),
        }
    }
}

/// Judges a close frame against the accepted codes: no code, or a valid code in `codes` with a UTF-8 reason ([§5.5.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5.1), [§7.4](https://www.rfc-editor.org/rfc/rfc6455.html#section-7.4)).
fn closed(frame: &Observed, codes: &[u16]) -> Progress {
    match frame.payload.as_slice() {
        [] => Progress::Matched(Some(Value::Bytes(Vec::new()))),
        [_] => Progress::Mismatched(
            Reason::new("the close")
                .with_expected("a code of two bytes, or no payload")
                .with_observed(format!("{frame:?}"))
                .with_upstream_grade("FAILED"),
        ),
        [high, low, reason @ ..] => {
            let code = u16::from_be_bytes([*high, *low]);
            if std::str::from_utf8(reason).is_err() {
                return Progress::Mismatched(
                    Reason::new("the close reason")
                        .with_expected("UTF-8")
                        .with_observed(Shown(reason))
                        .with_upstream_grade("FAILED"),
                );
            }
            if codes.contains(&code) {
                Progress::Matched(Some(Value::Bytes(vec![*high, *low])))
            } else {
                Progress::Mismatched(
                    Reason::new("the close code")
                        .with_expected(Codes(codes))
                        .with_observed(code)
                        .with_upstream_grade("WRONG CODE"),
                )
            }
        }
    }
}

fn head(event: &Event<WebSocket>) -> Result<&Head, String> {
    match event {
        Event::Observed(Observation::Head(head)) => Ok(head),
        event => Err(Described(event).to_string()),
    }
}

fn field(head: &Head, name: &str, expected: impl fmt::Display) -> Reason {
    let observed: Vec<&str> = head.values(name).collect();
    let observed = if observed.is_empty() {
        "none".to_owned()
    } else {
        format!("{observed:?}")
    };
    Reason::new(format!("`{name}`"))
        .with_expected(expected)
        .with_observed(observed)
}

/// What the peer's opening handshake offered a server, and what its response must then say of extensions.
#[derive(Clone, Copy)]
enum Offered<'a> {
    /// No extension: the response selects none.
    Nothing,
    /// permessage-deflate, which the response declines.
    Declined,
    /// permessage-deflate with these offers, one of which the response accepts.
    Deflate(&'a [Parameters]),
}

fn accepted(head: &Head, offered: Offered<'_>) -> Progress {
    if head.status() != Some(101) {
        return mismatch(
            "the opening handshake",
            "status 101",
            format!("{:?}", head.start),
        );
    }
    let expected = accept(KEY.as_bytes());
    let problem = if !head.has_token("Upgrade", "websocket") {
        Some(field(head, "Upgrade", "websocket"))
    } else if !head.has_token("Connection", "upgrade") {
        Some(field(head, "Connection", "the token upgrade"))
    } else if head.value("Sec-WebSocket-Accept") != Some(expected.as_str()) {
        Some(field(head, "Sec-WebSocket-Accept", &expected))
    } else if head.values("Sec-WebSocket-Protocol").next().is_some() {
        Some(field(
            head,
            "Sec-WebSocket-Protocol",
            "none, since none was offered",
        ))
    } else {
        match offered {
            Offered::Deflate(offers) => deflated(head, offers),
            Offered::Nothing | Offered::Declined
                if head.values("Sec-WebSocket-Extensions").next().is_some() =>
            {
                let expected = if matches!(offered, Offered::Nothing) {
                    "none, since the peer offered none the server could know"
                } else {
                    "none, declining permessage-deflate, as RFC 7692 §5 says a server declining it does"
                };
                Some(field(head, "Sec-WebSocket-Extensions", expected))
            }
            Offered::Nothing | Offered::Declined => None,
        }
    };
    problem.map_or(Progress::Matched(None), Progress::Mismatched)
}

/// What is wrong with a server's acceptance of one of `offers`, if anything: it must give permessage-deflate alone, with the parameters RFC 7692 §7.1 defines for a response, keeping the requests of an offer.
fn deflated(head: &Head, offers: &[Parameters]) -> Option<Reason> {
    let name = "Sec-WebSocket-Extensions";
    let values: Vec<&str> = head.values(name).collect();
    if values.is_empty() {
        return Some(field(
            head,
            name,
            "permessage-deflate, accepting one of the offers",
        ));
    }
    let subject = || Reason::new(format!("`{name}`"));
    let elements = match extension::parse(values.iter().copied()) {
        Ok(elements) => elements,
        Err(error) => {
            return Some(
                subject()
                    .with_expected("an extension list, as RFC 6455 §9.1 gives its grammar")
                    .with_observed(format!("{values:?}: {error}")),
            );
        }
    };
    let element = match elements.as_slice() {
        [element] if element.name.eq_ignore_ascii_case(PERMESSAGE_DEFLATE) => element,
        _ => {
            return Some(field(
                head,
                name,
                "permessage-deflate alone, the only extension offered",
            ));
        }
    };
    let response = match Parameters::parse(element, Kind::Response) {
        Ok(response) => response,
        Err(error) => {
            return Some(
                subject()
                    .with_expected("the parameters RFC 7692 §7.1 defines for a response, as it says a client requires")
                    .with_observed(format!("{values:?}: {error}")),
            );
        }
    };
    // Nothing is wrong once the response answers one offer; otherwise, what is wrong with it as an answer to each.
    let errors: Vec<String> = offers
        .iter()
        .map(|offer| {
            response
                .answers(offer)
                .err()
                .map(|error| format!("to `{}`, {error}", offer.offer()))
        })
        .collect::<Option<_>>()?;
    Some(
        subject()
            .with_expected("an acceptance of one of the offers")
            .with_observed(format!("{values:?}: {}", errors.join("; "))),
    )
}

/// What is wrong with a client's opening handshake as an offer of permessage-deflate, if anything: its extensions must be a valid list, with permessage-deflate offered with valid parameters, and the offers must be as `acceptable` says of `requests`.
fn offering(head: &Head, requests: &[Request], acceptable: bool) -> Option<Reason> {
    let name = "Sec-WebSocket-Extensions";
    let values: Vec<&str> = head.values(name).collect();
    let elements = if values.is_empty() {
        Vec::new()
    } else {
        match extension::parse(values.iter().copied()) {
            Ok(elements) => elements,
            Err(error) => {
                return Some(
                    Reason::new(format!("`{name}`"))
                        .with_expected("an extension list, as RFC 6455 §9.1 gives its grammar")
                        .with_observed(format!("{values:?}: {error}")),
                );
            }
        }
    };
    // An invalid offer is one the response declines; a valid one after it may still be accepted. A window whose value is not digits breaks the grammar the client must keep to.
    let (offers, invalid) = match extension::offers(&elements) {
        Ok(offers) => offers,
        Err(error) => {
            return Some(
                Reason::new(format!("`{name}`"))
                    .with_expected(
                        "window parameters whose values are digits, as RFC 7692 §7.1.2 requires",
                    )
                    .with_observed(format!("{values:?}: {error}")),
            );
        }
    };
    if offers.is_empty() && !invalid.is_empty() {
        return Some(
            Reason::new(format!("`{name}`"))
                .with_expected("the parameters RFC 7692 §7.1 defines for an offer")
                .with_observed(format!("{values:?}: {}", invalid.join("; "))),
        );
    }
    if offers.is_empty() {
        return Some(field(
            head,
            name,
            "an offer of permessage-deflate, which the client declares",
        ));
    }
    if extension::accept(requests, &offers).is_some() == acceptable {
        return None;
    }
    let expected = if acceptable {
        "an offer with client_max_window_bits, so that the response can ask for a smaller window"
    } else {
        "offers without client_max_window_bits"
    };
    Some(field(head, name, expected))
}

/// Whether `head` is a client's opening handshake, yielding its key ([§4.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.1)).
pub(crate) fn opening(head: &Head) -> Progress {
    let mut parts = head.start.split(' ');
    let (method, target, version) = (parts.next().unwrap_or_default(), parts.next(), parts.next());
    let problem = if method != "GET"
        || target.is_none()
        || version != Some("HTTP/1.1")
        || parts.next().is_some()
    {
        Some(
            Reason::new("the request line")
                .with_expected("GET, a target and HTTP/1.1")
                .with_observed(format!("{:?}", head.start)),
        )
    } else if head.value("Host").is_none() {
        Some(field(head, "Host", "one"))
    } else if !head.has_token("Upgrade", "websocket") {
        Some(field(head, "Upgrade", "websocket"))
    } else if !head.has_token("Connection", "upgrade") {
        Some(field(head, "Connection", "the token upgrade"))
    } else if head.value("Sec-WebSocket-Version") != Some("13") {
        Some(field(head, "Sec-WebSocket-Version", "13"))
    } else {
        match head.value("Sec-WebSocket-Key") {
            Some(key) if base64_decode(key.as_bytes()).is_some_and(|nonce| nonce.len() == 16) => {
                return Progress::Matched(Some(Value::Bytes(key.as_bytes().to_vec())));
            }
            _ => Some(field(head, "Sec-WebSocket-Key", "16 bytes in base64")),
        }
    };
    Progress::Mismatched(problem.expect("a request that is not an opening handshake has a problem"))
}

fn refused(head: &Head, versions: bool) -> Progress {
    match head.status() {
        Some(status @ 400..=499) => {
            if versions
                && !head
                    .values("Sec-WebSocket-Version")
                    .flat_map(|value| value.split(','))
                    .any(|version| version.trim() == "13")
            {
                Progress::Mismatched(field(head, "Sec-WebSocket-Version", "a list naming 13"))
            } else {
                Progress::Matched(Some(Value::Integer(u64::from(status))))
            }
        }
        _ => mismatch(
            "the opening handshake",
            "a refusal with a client error status",
            format!("{:?}", head.start),
        ),
    }
}

#[cfg(test)]
mod tests;
