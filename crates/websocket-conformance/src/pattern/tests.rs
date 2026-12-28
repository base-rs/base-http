// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{Pattern, Record, State};
use crate::WebSocket;
use crate::model::{Bytes, Head, Observation, Observed, fails_at_every_write};
use base_conformance::{Captures, Closure, Event, Pattern as _, Progress, Value};

fn head(text: &str) -> Event<WebSocket> {
    Event::Observed(Observation::Head(Head::parse(text.as_bytes())))
}

fn frame(fin: bool, opcode: u8, payload: &[u8]) -> Event<WebSocket> {
    Event::Observed(Observation::Frame(Observed {
        fin,
        rsv: 0,
        opcode,
        mask: None,
        payload: payload.to_vec(),
        compressed: None,
        problem: None,
    }))
}

fn text(payload: &'static str) -> Record {
    Record::Text(Bytes::from(payload))
}

/// What `pattern` makes of each of `events` in turn, as a mismatch's reason, rendered, or the progress.
fn observe(pattern: &Pattern, events: &[Event<WebSocket>]) -> Vec<String> {
    let mut state = State::default();
    let captures = Captures::new();
    events
        .iter()
        .map(
            |event| match pattern.observe(&mut state, event, &captures) {
                Progress::Mismatched(reason) => reason.to_string(),
                progress => format!("{progress:?}"),
            },
        )
        .collect()
}

/// What `pattern` makes of `event`, after none other.
fn first(pattern: &Pattern, event: Event<WebSocket>) -> String {
    observe(pattern, &[event]).remove(0)
}

const ACCEPTING: &str = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=";
const OPENING: &str = "GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13";

#[test]
fn judges_a_server_s_acceptance() {
    assert_eq!(first(&Pattern::Accepted, head(ACCEPTING)), "Matched(None)");
    assert_eq!(
        first(&Pattern::Accepted, frame(true, 1, b"a")),
        "the opening handshake: expected the server accepting the opening handshake, observed the frame text 0x1 \"a\""
    );
    assert_eq!(
        first(&Pattern::Accepted, head("HTTP/1.1 200 OK")),
        "the opening handshake: expected status 101, observed \"HTTP/1.1 200 OK\""
    );
    let without = |name: &str| {
        ACCEPTING
            .split("\r\n")
            .filter(|line| !line.starts_with(name))
            .collect::<Vec<_>>()
            .join("\r\n")
    };
    assert_eq!(
        first(&Pattern::Accepted, head(&without("Upgrade"))),
        "`Upgrade`: expected websocket, observed none"
    );
    assert_eq!(
        first(&Pattern::Accepted, head(&without("Connection"))),
        "`Connection`: expected the token upgrade, observed none"
    );
    assert_eq!(
        first(
            &Pattern::Accepted,
            head(&format!("{ACCEPTING}\r\nSec-WebSocket-Protocol: chat"))
        ),
        "`Sec-WebSocket-Protocol`: expected none, since none was offered, observed [\"chat\"]"
    );
}

#[test]
fn judges_a_client_s_opening_handshake() {
    assert_eq!(
        first(&Pattern::Opening, head(OPENING)),
        format!(
            "{:?}",
            Progress::Matched(Some(Value::Bytes(b"dGhlIHNhbXBsZSBub25jZQ==".to_vec())))
        )
    );
    assert_eq!(
        first(&Pattern::Opening, Event::Closed(Closure::Finished)),
        "the opening handshake: expected the client's opening handshake, observed the transport closed"
    );
    let edited = |from: &str, to: &str| head(&OPENING.replacen(from, to, 1));
    for (from, to, reason) in [
        (
            "GET",
            "POST",
            "the request line: expected GET, a target and HTTP/1.1, observed \"POST / HTTP/1.1\"",
        ),
        (
            "GET /",
            "GET",
            "the request line: expected GET, a target and HTTP/1.1, observed \"GET HTTP/1.1\"",
        ),
        (
            "HTTP/1.1",
            "HTTP/1.1 x",
            "the request line: expected GET, a target and HTTP/1.1, observed \"GET / HTTP/1.1 x\"",
        ),
        (
            "Host: localhost\r\n",
            "",
            "`Host`: expected one, observed none",
        ),
        (
            "Upgrade: websocket",
            "Upgrade: h2c",
            "`Upgrade`: expected websocket, observed [\"h2c\"]",
        ),
        (
            "Connection: Upgrade",
            "Connection: close",
            "`Connection`: expected the token upgrade, observed [\"close\"]",
        ),
        (
            "Version: 13",
            "Version: 8",
            "`Sec-WebSocket-Version`: expected 13, observed [\"8\"]",
        ),
        (
            "dGhlIHNhbXBsZSBub25jZQ==",
            "c2hvcnQ=",
            "`Sec-WebSocket-Key`: expected 16 bytes in base64, observed [\"c2hvcnQ=\"]",
        ),
    ] {
        assert_eq!(
            first(&Pattern::Opening, edited(from, to)),
            reason,
            "{from} to {to}"
        );
    }
}

#[test]
fn judges_a_server_s_answer_to_permessage_deflate() {
    use crate::model::extension::Parameters;
    let offers = vec![
        Parameters::autobahn_offer(true, 9),
        Parameters::autobahn_offer(true, 0),
    ];
    let deflated = Pattern::Deflated {
        offers: offers.clone(),
    };
    let with = |value: &str| head(&format!("{ACCEPTING}\r\nSec-WebSocket-Extensions: {value}"));
    // Accepting the second offer, or the first with a smaller window, in fields split as a list may be.
    assert_eq!(
        first(
            &deflated,
            with("permessage-deflate; server_no_context_takeover")
        ),
        "Matched(None)"
    );
    assert_eq!(
        first(
            &deflated,
            head(&format!(
                "{ACCEPTING}\r\nSec-WebSocket-Extensions: ,\r\nSec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; server_max_window_bits=8; client_max_window_bits=10"
            ))
        ),
        "Matched(None)"
    );
    for (value, reason) in [
        (
            None,
            "`Sec-WebSocket-Extensions`: expected permessage-deflate, accepting one of the offers, observed none",
        ),
        (
            Some("permessage-deflate;"),
            "`Sec-WebSocket-Extensions`: expected an extension list, as RFC 6455 §9.1 gives its grammar, observed [\"permessage-deflate;\"]: a parameter's name is not a token",
        ),
        (
            Some("x-foo"),
            "`Sec-WebSocket-Extensions`: expected permessage-deflate alone, the only extension offered, observed [\"x-foo\"]",
        ),
        (
            Some("permessage-deflate, permessage-deflate"),
            "`Sec-WebSocket-Extensions`: expected permessage-deflate alone, the only extension offered, observed [\"permessage-deflate, permessage-deflate\"]",
        ),
        (
            Some("permessage-deflate; client_max_window_bits"),
            "`Sec-WebSocket-Extensions`: expected the parameters RFC 7692 §7.1 defines for a response, as it says a client requires, observed [\"permessage-deflate; client_max_window_bits\"]: the parameter client_max_window_bits has no value",
        ),
        (
            Some("permessage-deflate"),
            "`Sec-WebSocket-Extensions`: expected an acceptance of one of the offers, observed [\"permessage-deflate\"]: to `permessage-deflate; client_no_context_takeover; client_max_window_bits; server_no_context_takeover; server_max_window_bits=9`, it omits server_no_context_takeover, which the offer requests, as RFC 7692 §7.1.1.1 says it must not; to `permessage-deflate; client_no_context_takeover; client_max_window_bits; server_no_context_takeover`, it omits server_no_context_takeover, which the offer requests, as RFC 7692 §7.1.1.1 says it must not",
        ),
    ] {
        let event = value.map_or_else(|| head(ACCEPTING), with);
        assert_eq!(first(&deflated, event), reason, "{value:?}");
    }
    // The handshake's other fields are judged first.
    assert_eq!(
        first(&deflated, head("HTTP/1.1 200 OK")),
        "the opening handshake: expected status 101, observed \"HTTP/1.1 200 OK\""
    );
    assert_eq!(
        first(&deflated, frame(true, 1, b"a")),
        "the opening handshake: expected the server accepting the opening handshake and one of its permessage-deflate offers, observed the frame text 0x1 \"a\""
    );
    // Declining is accepting the handshake without an extension.
    assert_eq!(first(&Pattern::Declined, head(ACCEPTING)), "Matched(None)");
    assert_eq!(
        first(&Pattern::Declined, with("x-foo")),
        "`Sec-WebSocket-Extensions`: expected none, declining permessage-deflate, as RFC 7692 §5 says a server declining it does, observed [\"x-foo\"]"
    );
    assert_eq!(
        first(&Pattern::Accepted, with("x-foo")),
        "`Sec-WebSocket-Extensions`: expected none, since the peer offered none the server could know, observed [\"x-foo\"]"
    );
    assert!(
        first(&Pattern::Declined, frame(true, 1, b"a")).contains("declining permessage-deflate")
    );
}

#[test]
fn judges_a_client_s_offer_of_permessage_deflate() {
    use crate::model::extension::Request;
    let windowed = vec![Request {
        no_context_takeover: false,
        max_window_bits: 9,
    }];
    let offering = |acceptable| Pattern::Offering {
        requests: windowed.clone(),
        acceptable,
    };
    let key = format!(
        "{:?}",
        Progress::Matched(Some(Value::Bytes(b"dGhlIHNhbXBsZSBub25jZQ==".to_vec())))
    );
    let with = |value: &str| head(&format!("{OPENING}\r\nSec-WebSocket-Extensions: {value}"));
    assert_eq!(
        first(
            &offering(true),
            with("x-foo, permessage-deflate; client_max_window_bits")
        ),
        key
    );
    assert_eq!(first(&offering(false), with("permessage-deflate")), key);
    // An invalid offer is declined, and a valid one after it judged.
    assert_eq!(
        first(
            &offering(true),
            with("permessage-deflate; x-unknown, permessage-deflate; client_max_window_bits")
        ),
        key
    );
    for (pattern, event, reason) in [
        (
            offering(true),
            with("permessage-deflate"),
            "`Sec-WebSocket-Extensions`: expected an offer with client_max_window_bits, so that the response can ask for a smaller window, observed [\"permessage-deflate\"]",
        ),
        (
            offering(false),
            with("permessage-deflate; client_max_window_bits"),
            "`Sec-WebSocket-Extensions`: expected offers without client_max_window_bits, observed [\"permessage-deflate; client_max_window_bits\"]",
        ),
        (
            offering(true),
            head(OPENING),
            "`Sec-WebSocket-Extensions`: expected an offer of permessage-deflate, which the client declares, observed none",
        ),
        (
            offering(true),
            with("x-foo"),
            "`Sec-WebSocket-Extensions`: expected an offer of permessage-deflate, which the client declares, observed [\"x-foo\"]",
        ),
        (
            offering(true),
            with("permessage-deflate; client_max_window_bits=7"),
            "`Sec-WebSocket-Extensions`: expected the parameters RFC 7692 §7.1 defines for an offer, observed [\"permessage-deflate; client_max_window_bits=7\"]: the parameter client_max_window_bits has the value \"7\", which is not an integer from 8 to 15 without leading zeros",
        ),
        (
            offering(true),
            with("permessage-deflate; a, permessage-deflate; client_max_window_bits=16"),
            "`Sec-WebSocket-Extensions`: expected the parameters RFC 7692 §7.1 defines for an offer, observed [\"permessage-deflate; a, permessage-deflate; client_max_window_bits=16\"]: the parameter a is not one RFC 7692 defines; the parameter client_max_window_bits has the value \"16\", which is not an integer from 8 to 15 without leading zeros",
        ),
        (
            offering(true),
            with("permessage-deflate; client_max_window_bits=-1, permessage-deflate"),
            "`Sec-WebSocket-Extensions`: expected window parameters whose values are digits, as RFC 7692 §7.1.2 requires, observed [\"permessage-deflate; client_max_window_bits=-1, permessage-deflate\"]: the parameter client_max_window_bits has the value \"-1\", though RFC 7692 §7.1.2 says it must be digits",
        ),
        (
            offering(true),
            with("permessage-deflate x"),
            "`Sec-WebSocket-Extensions`: expected an extension list, as RFC 6455 §9.1 gives its grammar, observed [\"permessage-deflate x\"]: \"x\" follows an element",
        ),
        (
            offering(true),
            head(&OPENING.replacen("Version: 13", "Version: 8", 1)),
            "`Sec-WebSocket-Version`: expected 13, observed [\"8\"]",
        ),
        (
            offering(false),
            Event::Closed(Closure::Finished),
            "the opening handshake: expected the client's opening handshake, offering permessage-deflate only as the response cannot accept it, observed the transport closed",
        ),
    ] {
        assert_eq!(first(&pattern, event), reason);
    }
}

#[test]
fn judges_a_server_s_refusal() {
    let refused = Pattern::Refused { versions: false };
    let naming = Pattern::Refused { versions: true };
    assert_eq!(
        first(&refused, head("HTTP/1.1 400 Bad Request")),
        format!("{:?}", Progress::Matched(Some(Value::Integer(400))))
    );
    assert_eq!(
        first(&refused, head(ACCEPTING)),
        "the opening handshake: expected a refusal with a client error status, observed \"HTTP/1.1 101 Switching Protocols\""
    );
    assert_eq!(
        first(&refused, Event::Report(())),
        "the opening handshake: expected the server refusing the opening handshake with a client error, observed a report"
    );
    assert_eq!(
        first(&naming, head("HTTP/1.1 426 Upgrade Required")),
        "`Sec-WebSocket-Version`: expected a list naming 13, observed none"
    );
    assert_eq!(
        first(
            &naming,
            head("HTTP/1.1 426 Upgrade Required\r\nSec-WebSocket-Version: 8, 13")
        ),
        format!("{:?}", Progress::Matched(Some(Value::Integer(426))))
    );
    assert!(first(&naming, Event::Closed(Closure::Reset)).ends_with("expected the server refusing the opening handshake with a client error naming version 13, observed the transport was reset"));
}

#[test]
fn assembles_fragmented_messages() {
    let pattern = Pattern::Records(vec![text("Hello"), Record::Ping(Bytes::from("p"))]);
    // A ping may arrive between a message's fragments, as it is recorded.
    let events = [frame(false, 1, b"Hel"), frame(true, 9, b"p")];
    assert_eq!(
        observe(&pattern, &events),
        [
            "Pending",
            "the records: expected a text message \"Hello\", observed a ping \"p\""
        ]
    );
    let pattern = Pattern::Records(vec![text("Hello")]);
    assert_eq!(
        observe(
            &pattern,
            &[
                frame(false, 1, b"He"),
                frame(false, 0, b"l"),
                frame(true, 0, b"lo")
            ]
        ),
        ["Pending", "Pending", "Matched(None)"]
    );
    assert_eq!(
        observe(&pattern, &[frame(false, 1, b"Hel"), frame(true, 2, b"x")])
            .pop()
            .unwrap(),
        "a fragmented message: expected a continuation frame, observed binary 0x2 \"x\", beginning a message before the last ended"
    );
    assert_eq!(
        first(&pattern, frame(true, 0, b"x")),
        "a message: expected a text or binary frame to begin it, observed continuation 0x0 \"x\", continuing no message"
    );
}

#[test]
fn says_what_is_missing() {
    let pattern = Pattern::Records(vec![text("Hello")]);
    let mut state = State::default();
    let _ = pattern.observe(&mut state, &frame(false, 1, b"Hel"), &Captures::new());
    assert_eq!(
        pattern.missing(&state).unwrap().to_string(),
        "received 0 of 1 records\n  and \"Hel\" of a message"
    );
    assert_eq!(Pattern::Accepted.missing(&State::default()), None);
}

#[test]
fn names_what_was_expected_next() {
    let binary = Pattern::Records(vec![Record::Binary(Bytes::from("b"))]);
    assert_eq!(
        first(&binary, frame(true, 2, b"c")),
        "the records: expected a binary message \"b\", observed a binary message \"c\""
    );
    assert_eq!(
        first(&binary, Event::Closed(Closure::Finished)),
        "the records: expected a binary message \"b\", observed the transport closed"
    );
    assert_eq!(
        first(&Pattern::Records(Vec::new()), frame(true, 1, b"a")),
        "the records: expected nothing more, observed a text message \"a\""
    );
    let closing = Pattern::Closing {
        records: Vec::new(),
        codes: vec![1000],
    };
    assert_eq!(
        first(&closing, frame(true, 9, b"p")),
        "the records: expected a close with the code 1000 or no code, observed a ping \"p\""
    );
    assert_eq!(
        first(&Pattern::Dropped(Vec::new()), head("HTTP/1.1 200 OK")),
        "the records: expected the transport closing, observed the head \"HTTP/1.1 200 OK\""
    );
    assert_eq!(
        first(&closing, Event::Observed(Observation::Body(b"x".to_vec()))),
        "the records: expected a close with the code 1000 or no code, observed a body \"x\""
    );
    assert_eq!(
        first(
            &closing,
            Event::Observed(Observation::Truncated(b"\x81".to_vec()))
        ),
        "the records: expected a close with the code 1000 or no code, observed \"\\x81\" cut short by the transport closing"
    );
}

#[test]
fn judges_close_frames() {
    let closing = Pattern::Closing {
        records: Vec::new(),
        codes: vec![1002],
    };
    assert_eq!(
        first(&closing, frame(true, 8, b"")),
        format!("{:?}", Progress::Matched(Some(Value::Bytes(Vec::new()))))
    );
    assert_eq!(
        first(&closing, frame(true, 8, b"\x03\xea")),
        format!("{:?}", Progress::Matched(Some(Value::Bytes(vec![3, 0xea]))))
    );
    assert_eq!(
        first(&closing, frame(true, 8, b"\x03")),
        "the close: expected a code of two bytes, or no payload, observed close 0x8 \"\\u{3}\""
    );
    assert_eq!(
        first(&closing, frame(true, 8, b"\x03\xea\xff")),
        "the close reason: expected UTF-8, observed \"\\xff\""
    );
    assert_eq!(
        first(&closing, frame(true, 8, b"\x03\xe8")),
        "the close code: expected the code 1002, observed 1000"
    );
}

#[test]
fn describes_patterns() {
    let records = vec![
        text("a"),
        Record::Binary(Bytes::from("b")),
        Record::Ping(Bytes::from("c")),
        Record::Pong(Bytes::from("d")),
    ];
    assert_eq!(
        Pattern::Records(records.clone()).to_string(),
        "a text message \"a\", a binary message \"b\", a ping \"c\", a pong \"d\""
    );
    assert_eq!(Pattern::Records(Vec::new()).to_string(), "nothing");
    let closing = Pattern::Closing {
        records: records.clone(),
        codes: vec![1000, 1002],
    };
    assert_eq!(
        closing.to_string(),
        "a text message \"a\", a binary message \"b\", a ping \"c\", a pong \"d\", then a close with the code 1000 or 1002 or no code"
    );
    assert_eq!(
        Pattern::Dropped(vec![text("a")]).to_string(),
        "a text message \"a\", then the transport closing"
    );
    assert_eq!(
        Pattern::Opening.to_string(),
        "the client's opening handshake"
    );
    assert_eq!(
        Pattern::Offering {
            requests: Vec::new(),
            acceptable: true
        }
        .to_string(),
        "the client's opening handshake, offering permessage-deflate as the response can accept it"
    );
    for pattern in [closing, Pattern::Dropped(records)] {
        fails_at_every_write(&pattern);
    }
}
