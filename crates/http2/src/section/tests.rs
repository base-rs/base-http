// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use base_http_hpack::{Decoder, Encoder, Indexing};

// A block of literal fields without indexing whose names are literals too,
// so the decoder reports no static index (RFC 7541 §6.2.2).
fn literal_block(fields: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut block = Vec::new();
    for (name, value) in fields {
        block.push(0);
        block.push(name.len() as u8);
        block.extend(*name);
        block.push(value.len() as u8);
        block.extend(*value);
    }
    block
}

fn indexed_block(fields: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut block = Vec::new();
    let mut encoder = Encoder::default();
    let mut fields_encoder = encoder.begin_block(&mut block);
    for (name, value) in fields {
        fields_encoder.encode(name, value, Indexing::NotIndexed);
    }
    block
}

fn decode(kind: Kind, block: &[u8], connect_protocol: bool) -> Result<String, &'static str> {
    let mut section = Section::new(kind);
    Decoder::default()
        .decode_block(block, |field| section.field(field))
        .unwrap();
    let mut events = VecDeque::new();
    let finished = section.finish(StreamId::new(1), false, connect_protocol, &mut events);
    // A malformed section queues nothing, and a valid one its event.
    assert_eq!(events.len(), usize::from(finished.is_ok()));
    finished.map(|()| format!("{:?}", events[0]))
}

// The section's result, which must be the same whether names are indexed or
// literal.
fn check(
    kind: Kind,
    fields: &[(&str, &str)],
    connect_protocol: bool,
) -> Result<String, &'static str> {
    let fields: Vec<(&[u8], &[u8])> = fields
        .iter()
        .map(|(name, value)| (name.as_bytes(), value.as_bytes()))
        .collect();
    let indexed = decode(kind, &indexed_block(&fields), connect_protocol);
    let literal = decode(kind, &literal_block(&fields), connect_protocol);
    assert_eq!(indexed, literal, "{fields:?}");
    indexed
}

fn request(extra: &[(&'static str, &'static str)]) -> Vec<(&'static str, &'static str)> {
    let mut fields = vec![
        (":method", "GET"),
        (":scheme", "https"),
        (":authority", "example.com"),
        (":path", "/"),
    ];
    fields.extend(extra);
    fields
}

#[test]
fn requests_map_into_metadata() {
    let head = check(Kind::Request, &request(&[("accept", "*/*")]), false).unwrap();
    assert!(head.contains("method: Method(\"GET\")"), "{head}");
    assert!(head.contains("example.com"), "{head}");
    assert!(head.contains("Http2"), "{head}");
    assert!(head.contains("accept"), "{head}");
    // Host stands in for :authority, and is not a field.
    let fields = [
        (":method", "POST"),
        (":scheme", "http"),
        (":path", "/a"),
        ("host", "Example.org"),
    ];
    let head = check(Kind::Request, &fields, false).unwrap();
    assert!(head.contains("example.org"), "{head}");
    assert!(!head.contains("\"host\""), "{head}");
    // Host may repeat :authority, in another case.
    check(Kind::Request, &request(&[("host", "EXAMPLE.com")]), false).unwrap();
    let head = check(
        Kind::Request,
        &request(&[("content-length", "7"), ("content-length", "7")]),
        false,
    )
    .unwrap();
    assert!(head.contains("content_length: Some(7)"), "{head}");
    assert!(!head.contains("\"content-length\""), "{head}");
    check(Kind::Request, &request(&[("te", "Trailers")]), false).unwrap();
    for method in [
        "GET", "POST", "HEAD", "PUT", "DELETE", "OPTIONS", "PATCH", "QUERY",
    ] {
        let mut fields = request(&[]);
        fields[0].1 = method;
        let head = check(Kind::Request, &fields, false).unwrap();
        assert!(head.contains(&format!("Method(\"{method}\")")), "{head}");
    }
    // A scheme other than the two matched as bytes is taken as text, which
    // the scheme lowercases.
    for (scheme, taken) in [("HTTPS", "https"), ("ftp", "ftp")] {
        let mut fields = request(&[]);
        fields[1].1 = scheme;
        let head = check(Kind::Request, &fields, false).unwrap();
        assert!(head.contains(&format!("Scheme(\"{taken}\")")), "{head}");
    }
}

#[test]
fn connect_requests() {
    let head = check(
        Kind::Request,
        &[(":method", "CONNECT"), (":authority", "example.com:443")],
        false,
    )
    .unwrap();
    assert!(head.contains("path: None"), "{head}");
    let extended = request(&[(":protocol", "websocket")]);
    let mut extended = extended.clone();
    extended[0].1 = "CONNECT";
    let head = check(Kind::Request, &extended, true).unwrap();
    assert!(head.contains("websocket"), "{head}");
    assert_eq!(
        check(Kind::Request, &extended, false),
        Err("extended CONNECT was not advertised")
    );
    let cases: &[(&[(&str, &str)], &str)] = &[
        (&[(":method", "CONNECT")], "CONNECT without :authority"),
        (
            &[(":method", "CONNECT"), (":authority", "a"), (":path", "/")],
            "CONNECT with :scheme or :path",
        ),
        (
            &[
                (":method", "CONNECT"),
                (":authority", "a"),
                (":scheme", "https"),
            ],
            "CONNECT with :scheme or :path",
        ),
        (
            &[
                (":method", "GET"),
                (":protocol", "websocket"),
                (":scheme", "https"),
                (":path", "/"),
            ],
            ":protocol without CONNECT",
        ),
        (
            &[
                (":method", "CONNECT"),
                (":protocol", "websocket"),
                (":scheme", "https"),
                (":path", "/"),
            ],
            "incomplete extended CONNECT",
        ),
        (
            &[
                (":method", "CONNECT"),
                (":protocol", "websocket"),
                (":authority", "a"),
                (":path", "/"),
            ],
            "incomplete extended CONNECT",
        ),
        (
            &[
                (":method", "CONNECT"),
                (":protocol", "websocket"),
                (":authority", "a"),
                (":scheme", "https"),
            ],
            "incomplete extended CONNECT",
        ),
    ];
    for (fields, reason) in cases {
        assert_eq!(
            check(Kind::Request, fields, true),
            Err(*reason),
            "{fields:?}"
        );
    }
}

#[test]
fn malformed_requests() {
    let cases: &[(&[(&str, &str)], &str)] = &[
        (&[(":scheme", "https"), (":path", "/")], "missing :method"),
        (&[(":method", "GET"), (":path", "/")], "missing :scheme"),
        (&[(":method", "GET"), (":scheme", "https")], "missing :path"),
        (
            &[(":method", "GET"), (":scheme", "https"), (":path", "")],
            "empty :path",
        ),
        (
            &[(":method", "G T"), (":scheme", "https"), (":path", "/")],
            ":method is not a token",
        ),
        (
            &[(":method", "GET"), (":method", "GET")],
            "repeated pseudo-header field",
        ),
        (
            &[(":method", "GET"), (":foo", "x")],
            "unknown pseudo-header field",
        ),
        (
            &[("accept", "*/*"), (":method", "GET")],
            "pseudo-header field after a regular field",
        ),
        (&[(":status", "200")], ":status in a request"),
        (
            &[(":method", "CONNECT"), (":protocol", "a b")],
            ":protocol is not a token",
        ),
        (
            &[(":path", " /")],
            "field value begins or ends with whitespace",
        ),
        (&[(":path", "/\r")], "field value contains NUL, CR or LF"),
    ];
    for (fields, reason) in cases {
        assert_eq!(
            check(Kind::Request, fields, true),
            Err(*reason),
            "{fields:?}"
        );
    }
    let cases: &[(&str, &str, &str)] = &[
        ("connection", "close", "connection-specific field"),
        ("keep-alive", "1", "connection-specific field"),
        ("proxy-connection", "1", "connection-specific field"),
        ("transfer-encoding", "chunked", "connection-specific field"),
        ("upgrade", "websocket", "connection-specific field"),
        ("te", "gzip", "te other than trailers"),
        ("content-length", "1x", "invalid content-length"),
        ("content-length", "", "invalid content-length"),
        (
            "content-length",
            "99999999999999999999999",
            "invalid content-length",
        ),
        ("Accept", "*/*", "uppercase field name"),
        ("x-a b", "1", "invalid field name"),
        ("accept", "a\0b", "field value contains NUL, CR or LF"),
        ("accept", "a\nb", "field value contains NUL, CR or LF"),
        ("accept", "a ", "field value begins or ends with whitespace"),
        (
            "accept",
            "\ta",
            "field value begins or ends with whitespace",
        ),
        ("host", "other.example", ":authority and host differ"),
    ];
    for &(name, value, reason) in cases {
        assert_eq!(
            check(Kind::Request, &request(&[(name, value)]), false),
            Err(reason),
            "{name}: {value:?}"
        );
    }
    assert_eq!(
        check(
            Kind::Request,
            &request(&[("content-length", "1"), ("content-length", "2")]),
            false
        ),
        Err("conflicting content-length")
    );
    assert_eq!(
        check(
            Kind::Request,
            &request(&[("host", "a"), ("host", "a")]),
            false
        ),
        Err("repeated host")
    );
    // A malformed section stops interpreting later fields.
    assert_eq!(
        check(
            Kind::Request,
            &request(&[("Upper", "1"), ("connection", "close")]),
            false
        ),
        Err("uppercase field name")
    );
}

#[test]
fn values_that_are_not_text() {
    let cases: &[(&[u8], &str)] = &[
        (b":authority", "pseudo-header field is not text"),
        (b":method", "pseudo-header field is not text"),
        (b":path", "pseudo-header field is not text"),
        (b":protocol", "pseudo-header field is not text"),
        (b":scheme", "pseudo-header field is not text"),
        (b"host", "host is not text"),
    ];
    for (name, reason) in cases {
        // The request carries the other fields it needs, but no second copy
        // of the one tested.
        let others: [(&[u8], &[u8]); 2] = [(b":method", b"GET"), (b":scheme", b"https")];
        let mut fields: Vec<(&[u8], &[u8])> = others
            .into_iter()
            .filter(|(other, _)| other != name)
            .collect();
        fields.push((name, b"\xff"));
        assert_eq!(
            decode(Kind::Request, &literal_block(&fields), false),
            Err(*reason)
        );
        assert_eq!(
            decode(Kind::Request, &indexed_block(&fields), false),
            Err(*reason)
        );
    }
    // A name that is not text is not a token.
    let fields: Vec<(&[u8], &[u8])> = vec![(b":method", b"GET"), (b"x-\xff", b"1")];
    assert_eq!(
        decode(Kind::Request, &literal_block(&fields), false),
        Err("invalid field name")
    );
}

#[test]
fn responses_and_trailers() {
    let head = check(
        Kind::Response,
        &[
            (":status", "404"),
            ("content-length", "3"),
            ("host", "kept"),
        ],
        false,
    )
    .unwrap();
    assert!(head.contains("404"), "{head}");
    assert!(head.contains("content_length: Some(3)"), "{head}");
    assert!(head.contains("\"host\""), "{head}");
    for status in ["200", "204", "206", "304", "400", "500", "103"] {
        check(Kind::Response, &[(":status", status)], false).unwrap();
    }
    let cases: &[(&[(&str, &str)], &str)] = &[
        (&[], "missing :status"),
        (&[(":status", "20")], "invalid :status"),
        (&[(":status", "2x0")], "invalid :status"),
        (&[(":status", "099")], "invalid :status"),
        (
            &[(":status", "200"), (":status", "200")],
            "repeated pseudo-header field",
        ),
        (
            &[(":status", "200"), (":path", "/")],
            "request pseudo-header field in a response",
        ),
    ];
    for (fields, reason) in cases {
        assert_eq!(
            check(Kind::Response, fields, false),
            Err(*reason),
            "{fields:?}"
        );
    }
    let head = check(
        Kind::Trailers,
        &[("x-checksum", "1"), ("content-length", "1")],
        false,
    )
    .unwrap();
    assert!(head.contains("content-length"), "{head}");
    assert_eq!(
        check(Kind::Trailers, &[(":status", "200")], false),
        Err("pseudo-header field in trailers")
    );
}

#[test]
fn decimal_digits_only() {
    assert_eq!(decimal(b"0"), Some(0));
    assert_eq!(decimal(b"18446744073709551615"), Some(u64::MAX));
    assert_eq!(decimal(b"18446744073709551616"), None);
    assert_eq!(decimal(b"+1"), None);
    assert_eq!(decimal(b""), None);
}
