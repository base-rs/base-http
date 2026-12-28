// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use base_http::{Authority, Path, Scheme};
use base_http_hpack::Decoder;

fn get() -> RequestMetadata {
    let mut head = RequestMetadata::new(Method::GET);
    head.scheme = Some(Scheme::HTTPS);
    head.authority = Some(Authority::from("example.com"));
    head.path = Some(Path::from("/"));
    head
}

// The block's fields and how each was indexed.
fn decode(block: &[u8]) -> Vec<(String, String, Indexing)> {
    let mut fields = Vec::new();
    Decoder::default()
        .decode_block(block, |field| {
            fields.push((
                String::from_utf8(field.name().to_vec()).unwrap(),
                String::from_utf8(field.value().to_vec()).unwrap(),
                field.indexing(),
            ))
        })
        .unwrap();
    fields
}

fn names(block: &[u8]) -> Vec<String> {
    decode(block).into_iter().map(|(name, ..)| name).collect()
}

fn encode_request(
    head: &RequestMetadata,
    content_length: Option<u64>,
) -> Result<Vec<u8>, &'static str> {
    let form = request_form(head)?;
    let mut block = Vec::new();
    SectionEncoder::default().request(
        &mut Encoder::default(),
        &mut block,
        head,
        form,
        content_length,
    )?;
    Ok(block)
}

#[test]
fn request_forms() {
    assert_eq!(request_form(&get()), Ok(RequestForm::Ordinary));
    let mut head = get();
    head.protocol = Some(Protocol::new("websocket").unwrap());
    assert_eq!(request_form(&head), Ok(RequestForm::ExtendedConnect));
    head.method = Method::POST;
    assert_eq!(
        request_form(&head),
        Err("protocol switch with a method other than GET or CONNECT")
    );
    head.method = Method::CONNECT;
    assert_eq!(request_form(&head), Ok(RequestForm::ExtendedConnect));
    head.authority = None;
    assert_eq!(
        request_form(&head),
        Err("extended CONNECT without an authority")
    );
    // An offer without an extended CONNECT mapping, such as h2c, is
    // dropped.
    let mut head = get();
    head.protocol = Some(Protocol::new("h2c").unwrap());
    assert_eq!(request_form(&head), Ok(RequestForm::Ordinary));
    let block = encode_request(&head, None).unwrap();
    assert!(!names(&block).contains(&":protocol".to_string()));

    let mut connect = RequestMetadata::new(Method::CONNECT);
    assert_eq!(request_form(&connect), Err("CONNECT without an authority"));
    connect.authority = Some(Authority::from("example.com:443"));
    assert_eq!(request_form(&connect), Ok(RequestForm::Connect));
    connect.path = Some(Path::from("/"));
    assert_eq!(request_form(&connect), Err("CONNECT with a path"));

    let mut head = get();
    head.scheme = None;
    assert_eq!(request_form(&head), Err("request without a scheme"));
    let mut head = get();
    head.path = Some(Path::from(""));
    assert_eq!(request_form(&head), Err("request without a path"));
    // Host must agree with the authority whatever the form.
    let mut connect = RequestMetadata::new(Method::CONNECT);
    connect.authority = Some(Authority::from("example.com:443"));
    connect.fields.add("host", "other").unwrap();
    assert_eq!(request_form(&connect), Err("authority and host differ"));
    let mut head = get();
    head.protocol = Some(Protocol::new("websocket").unwrap());
    head.fields.add("host", "other").unwrap();
    assert_eq!(request_form(&head), Err("authority and host differ"));
    // A request may have no authority at all.
    let mut head = get();
    head.authority = None;
    assert_eq!(
        names(&encode_request(&head, None).unwrap()),
        [":method", ":scheme", ":path"]
    );
    // Host stands in for a missing authority.
    let mut head = get();
    head.authority = None;
    head.fields.add("Host", "example.org").unwrap();
    head.protocol = Some(Protocol::new("websocket").unwrap());
    assert_eq!(request_form(&head), Ok(RequestForm::ExtendedConnect));
}

#[test]
fn requests_encode_pseudo_fields_first_and_lowercase() {
    let mut head = get();
    head.fields.add("Accept", "*/*").unwrap();
    head.fields.add("host", "EXAMPLE.com").unwrap();
    head.fields.add("authorization", "Bearer secret").unwrap();
    head.fields.add("cookie", "a=1").unwrap();
    head.fields
        .add("cookie", "session=0123456789abcdefghij")
        .unwrap();
    let block = encode_request(&head, Some(5)).unwrap();
    let fields = decode(&block);
    let summary: Vec<(&str, &str, Indexing)> = fields
        .iter()
        .map(|(name, value, indexing)| (name.as_str(), value.as_str(), *indexing))
        .collect();
    assert_eq!(
        summary,
        [
            (":method", "GET", Indexing::Incremental),
            (":scheme", "https", Indexing::Incremental),
            (":authority", "example.com", Indexing::Incremental),
            (":path", "/", Indexing::Incremental),
            ("accept", "*/*", Indexing::Incremental),
            ("authorization", "Bearer secret", Indexing::NeverIndexed),
            ("cookie", "a=1", Indexing::NeverIndexed),
            (
                "cookie",
                "session=0123456789abcdefghij",
                Indexing::Incremental
            ),
            ("content-length", "5", Indexing::Incremental),
        ]
    );
    // A path with a query is not indexed; a declared content-length is
    // not repeated.
    let mut head = get();
    head.path = Some(Path::from("/search?q=1"));
    head.fields.add("Content-Length", "5").unwrap();
    let fields = decode(&encode_request(&head, Some(5)).unwrap());
    assert_eq!(fields[3].2, Indexing::NotIndexed);
    assert_eq!(
        fields
            .iter()
            .filter(|(name, ..)| name == "content-length")
            .count(),
        1
    );
    // Host alone becomes :authority.
    let mut head = get();
    head.authority = None;
    head.fields.add("host", "example.org").unwrap();
    let fields = decode(&encode_request(&head, None).unwrap());
    assert_eq!(fields[2].1, "example.org");
    assert_eq!(fields.len(), 4);
    // CONNECT has :method and :authority only, and extended CONNECT
    // :protocol after the rest.
    let mut connect = RequestMetadata::new(Method::CONNECT);
    connect.authority = Some(Authority::from("example.com:443"));
    assert_eq!(
        names(&encode_request(&connect, None).unwrap()),
        [":method", ":authority"]
    );
    let mut head = get();
    head.protocol = Some(Protocol::new("websocket").unwrap());
    let fields = decode(&encode_request(&head, None).unwrap());
    assert_eq!(fields[0].1, "CONNECT");
    assert_eq!(fields[4].0, ":protocol");
}

#[test]
fn invalid_requests_are_refused_before_encoding() {
    let cases: &[(&str, &str, &str)] = &[
        ("connection", "close", "connection-specific field"),
        ("Keep-Alive", "1", "connection-specific field"),
        ("proxy-connection", "1", "connection-specific field"),
        ("transfer-encoding", "chunked", "connection-specific field"),
        ("upgrade", "h2c", "connection-specific field"),
        ("te", "gzip", "te other than trailers"),
        ("content-length", "x", "invalid content-length"),
        (
            "content-length",
            "4",
            "content-length differs from the declared length",
        ),
        ("accept", "a\r\nb", "field value contains NUL, CR or LF"),
        ("accept", " a", "field value begins or ends with whitespace"),
        (
            "accept",
            "a\t",
            "field value begins or ends with whitespace",
        ),
        ("host", "other.example", "authority and host differ"),
    ];
    for &(name, value, reason) in cases {
        let mut head = get();
        head.fields.add(name, value).unwrap();
        let mut encoder = Encoder::default();
        let mut block = Vec::new();
        assert_eq!(
            SectionEncoder::default().request(
                &mut encoder,
                &mut block,
                &head,
                RequestForm::Ordinary,
                Some(5)
            ),
            Err(reason),
            "{name}"
        );
        assert!(block.is_empty());
        assert_eq!(encoder.table().len(), 0);
    }
    let mut head = get();
    head.fields.add("host", "a").unwrap();
    head.fields.add("host", "a").unwrap();
    assert_eq!(encode_request(&head, None), Err("repeated host"));
    // te: trailers is allowed.
    let mut head = get();
    head.fields.add("TE", "Trailers").unwrap();
    encode_request(&head, None).unwrap();
}

#[test]
fn response_statuses() {
    let websocket = Protocol::new("websocket").unwrap();
    let other = Protocol::new("other").unwrap();
    let mut head = ResponseMetadata::new(Status::OK);
    assert_eq!(response_status(&head, None), Ok(Status::OK));
    assert_eq!(
        response_status(&head, Some(&websocket)),
        Err("2xx without the protocol to an extended CONNECT")
    );
    head.status = Status::NOT_FOUND;
    // A refusal of the switch.
    assert_eq!(
        response_status(&head, Some(&websocket)),
        Ok(Status::NOT_FOUND)
    );
    head.protocol = Some(websocket.clone());
    assert_eq!(
        response_status(&head, Some(&websocket)),
        Err("protocol on a response that is neither 101 nor 2xx")
    );
    assert_eq!(
        response_status(&head, None),
        Err("protocol on a response to a request without one")
    );
    assert_eq!(
        response_status(&head, Some(&other)),
        Err("response protocol differs from the request's")
    );
    head.status = Status::SWITCHING_PROTOCOLS;
    assert_eq!(response_status(&head, Some(&websocket)), Ok(Status::OK));
    head.status = Status::OK;
    assert_eq!(response_status(&head, Some(&websocket)), Ok(Status::OK));
    head.protocol = None;
    head.status = Status::SWITCHING_PROTOCOLS;
    assert_eq!(response_status(&head, None), Err("101 response"));
}

#[test]
fn responses_and_trailers_encode() {
    let mut sections = SectionEncoder::default();
    let mut encoder = Encoder::default();
    let mut head = ResponseMetadata::new(Status::new(418).unwrap());
    head.fields.add("X-Teapot", "short and stout").unwrap();
    let mut block = Vec::new();
    sections
        .response(&mut encoder, &mut block, &head, head.status, Some(0))
        .unwrap();
    let fields = decode(&block);
    assert_eq!(fields[0].1, "418");
    assert_eq!(fields[1].0, "x-teapot");
    assert_eq!(
        fields[2],
        ("content-length".into(), "0".into(), Indexing::Incremental)
    );
    let mut bad = ResponseMetadata::new(Status::OK);
    bad.fields.add("upgrade", "h2c").unwrap();
    assert_eq!(
        sections.response(&mut encoder, &mut Vec::new(), &bad, bad.status, None),
        Err("connection-specific field")
    );
    let mut trailers = Fields::new();
    trailers.add("X-Checksum", "1").unwrap();
    let mut block = Vec::new();
    sections
        .trailers(&mut Encoder::default(), &mut block, &trailers)
        .unwrap();
    assert_eq!(names(&block), ["x-checksum"]);
    trailers.add("te", "x").unwrap();
    assert_eq!(
        sections.trailers(&mut encoder, &mut Vec::new(), &trailers),
        Err("te other than trailers")
    );
}

#[test]
fn decimal_formats_every_digit() {
    let mut digits = [0; 20];
    assert_eq!(decimal(0, &mut digits), b"0");
    assert_eq!(decimal(10, &mut digits), b"10");
    assert_eq!(decimal(u64::MAX, &mut digits), b"18446744073709551615");
}
