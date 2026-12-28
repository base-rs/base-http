// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Accepting a WebSocket: which requests are handshakes, which are declined
//! and why, the subprotocol and origin policies, the switching response,
//! and the session running as its body on a real server.
use std::io::Read as _;

use base_http::{
    Method, Protocol, Request, Response, Status, Version,
    body::{BodyReader, BufferList, EmptyBody, End, ReadableBody, Streamable, WritableBody},
};
use base_http_fixtures::ServerFixture;
use base_http_websocket::{
    Error, WebSocket,
    server::{AcceptOptions, Accepted, Application, OriginPolicy, accept},
    wire::Key,
};
use base_scheduler::{Cancellation, Clock};

use crate::support::{Echoing, open};

const KEY: &str = "dGhlIHNhbXBsZSBub25jZQ==";

// A valid HTTP/1.1 handshake for host `example.com`.
fn handshake() -> Request<EmptyBody> {
    handshake_with(EmptyBody)
}

fn handshake_with<B>(body: B) -> Request<B> {
    let mut request = Request::new(Method::GET, "/chat", body);
    request.version = Some(Version::Http11);
    request.protocol = Some(Protocol::new("websocket").unwrap());
    request.fields.add("Host", "example.com").unwrap();
    request.fields.add("Sec-WebSocket-Key", KEY).unwrap();
    request.fields.add("Sec-WebSocket-Version", "13").unwrap();
    request
}

fn with(mut request: Request<EmptyBody>, name: &str, value: &str) -> Request<EmptyBody> {
    request.fields.add(name, value).unwrap();
    request
}

fn declined(accepted: Accepted<EmptyBody>) -> Response<EmptyBody> {
    match accepted {
        Accepted::Declined(response) => response,
        other => panic!("not declined: {other:?}"),
    }
}

fn upgrade<B: ReadableBody>(accepted: Accepted<B>) -> base_http_websocket::server::Upgrade<B> {
    match accepted {
        Accepted::Upgrade(upgrade) => upgrade,
        other => panic!("not an upgrade: {other:?}"),
    }
}

fn field<'a>(response: &'a Response<impl Sized>, name: &'a str) -> Option<&'a [u8]> {
    response.fields.values(name).next()
}

struct Nothing;

impl Application for Nothing {
    async fn run<I: ReadableBody, O: WritableBody, C: Clock + ?Sized>(
        self,
        _: &mut WebSocket<'_, I, O, C>,
        _: &Cancellation,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[test]
fn a_handshake_is_accepted_with_its_accept_value() {
    let options = AcceptOptions::default();
    let upgrade = upgrade(accept(handshake(), &options));
    assert_eq!(upgrade.request().path.as_deref(), Some("/chat"));
    assert_eq!(upgrade.origin(), None);
    assert_eq!(upgrade.protocol(), None);
    assert!(format!("{upgrade:?}").contains("/chat"));
    let mut response = upgrade.respond(Nothing);
    assert_eq!(response.status, Status::SWITCHING_PROTOCOLS);
    assert_eq!(
        response.protocol.as_ref().map(|p| p.as_str()),
        Some("websocket")
    );
    assert_eq!(
        field(&response, "sec-websocket-accept"),
        Some(
            Key::parse(KEY.as_bytes())
                .unwrap()
                .accept()
                .as_str()
                .as_bytes()
        )
    );
    assert_eq!(field(&response, "sec-websocket-protocol"), None);
    // The body is streamed, once, and never read.
    assert!(format!("{:?}", response.body).contains("Session"));
    let mut buffer = BufferList::new();
    assert!(
        futures_lite::future::block_on(response.body.read(
            &mut buffer,
            usize::MAX,
            &Cancellation::never()
        ))
        .is_err()
    );
    assert!(response.body.take_streamable().is_some());
    assert!(response.body.take_streamable().is_none());
    response.body.close(None);
}

#[test]
fn a_session_given_no_input_runs_over_its_request_body() {
    // As over HTTP/2 and HTTP/3, where the request body is the stream.
    let clock = base_scheduler_native::NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    let (body, mut peer) = BodyReader::bounded(1024, 4);
    let (mut sent, output) = BodyReader::bounded(1024, 4);
    let upgrade = upgrade(accept(handshake_with(body), &AcceptOptions::default()));
    let mut response = upgrade.respond(Nothing);
    // The peer's close, masked with a zero key, code 1000.
    let mut close = BufferList::new();
    close.extend(&[0x88, 0x82, 0, 0, 0, 0, 0x03, 0xe8][..]);
    futures_lite::future::block_on(async {
        peer.write(&mut close, None, &never).await.unwrap();
        let streamable = response.body.take_streamable().unwrap();
        streamable
            .stream(None::<EmptyBody>, output, &clock, &never)
            .await
            .unwrap();
        let mut buffer = BufferList::new();
        sent.read(&mut buffer, usize::MAX, &never).await.unwrap();
        // The session answered with its own close, 1000.
        assert_eq!(
            buffer.front().map(|front| front[..2].to_vec()),
            Some(vec![0x88, 0x02])
        );
    });
}

#[test]
fn requests_for_other_protocols_are_ordinary() {
    let options = AcceptOptions::default();
    let mut request = handshake();
    request.protocol = None;
    assert!(matches!(accept(request, &options), Accepted::Ordinary(_)));
    let mut request = handshake();
    request.protocol = Some(Protocol::new("h2c").unwrap());
    let accepted = accept(request, &options);
    assert_eq!(format!("{accepted:?}"), "Ordinary");
    // The protocol's name is compared case-insensitively.
    let mut request = handshake();
    request.protocol = Some(Protocol::new("WebSocket").unwrap());
    let accepted = accept(request, &options);
    assert!(format!("{accepted:?}").starts_with("Upgrade("));
    assert!(matches!(accepted, Accepted::Upgrade(_)));
}

#[test]
fn invalid_handshakes_are_declined_with_400() {
    let options = AcceptOptions::default();
    let cases: Vec<Request<EmptyBody>> = vec![
        {
            let mut request = handshake();
            request.method = Method::POST;
            request
        },
        {
            let mut request = handshake();
            request.version = Some(Version::Http10);
            request
        },
        {
            let mut request = handshake();
            request.fields.remove("sec-websocket-key");
            request
        },
        {
            let mut request = handshake();
            request.fields.remove("sec-websocket-key");
            with(request, "Sec-WebSocket-Key", "short")
        },
        with(handshake(), "Sec-WebSocket-Key", KEY),
        with(handshake(), "Sec-WebSocket-Protocol", "chat, bad token"),
    ];
    for request in cases {
        let response = declined(accept(request, &options));
        assert_eq!(response.status, Status::BAD_REQUEST);
        assert_eq!(field(&response, "sec-websocket-version"), None);
    }
}

#[test]
fn a_wrong_version_is_declined_naming_this_one() {
    let options = AcceptOptions::default();
    for version in [Some("8"), None, Some("13, 13")] {
        let mut request = handshake();
        request.fields.remove("sec-websocket-version");
        if let Some(version) = version {
            request
                .fields
                .add("Sec-WebSocket-Version", version)
                .unwrap();
        }
        let accepted = accept(request, &options);
        assert!(format!("{accepted:?}").contains("400"));
        let response = declined(accepted);
        assert_eq!(response.status, Status::BAD_REQUEST);
        assert_eq!(field(&response, "sec-websocket-version"), Some(&b"13"[..]));
    }
}

#[test]
fn over_http2_and_http3_an_extended_connect_is_declined_with_501() {
    // base-http-server doesn't stream a session over either yet, so a 200
    // would be reset after it; a 501 tells the peer plainly.
    let options = AcceptOptions::default();
    for version in [Version::Http2, Version::Http3] {
        let mut request = Request::new(Method::CONNECT, "/chat", EmptyBody);
        request.version = Some(version);
        request.protocol = Some(Protocol::new("websocket").unwrap());
        request.authority = Some("example.com".into());
        request.scheme = Some("https".into());
        request.fields.add("Sec-WebSocket-Version", "13").unwrap();
        let request = with(request, "Origin", "https://example.com");
        let response = declined(accept(request, &options));
        assert_eq!(response.status, Status::NOT_IMPLEMENTED, "{version:?}");
        assert_eq!(field(&response, "sec-websocket-accept"), None);
    }
}

// Reads one message, returning when the session fails.
struct ReadsOne;

impl Application for ReadsOne {
    async fn run<I: ReadableBody, O: WritableBody, C: Clock + ?Sized>(
        self,
        websocket: &mut WebSocket<'_, I, O, C>,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        websocket.read(cancellation).await.map(drop)
    }
}

#[test]
fn a_session_given_no_input_fails_on_an_unmasked_frame_in_its_request_body() {
    // A session given no input reads the request's body, as HTTP/2 and
    // HTTP/3 will give it, where RFC 8441 runs RFC 6455 unchanged, so a
    // client's frames are masked there too, and a server-role session fails
    // one that is not, with 1002, as over the connection's input.
    let clock = base_scheduler_native::NativeScheduler::new().unwrap();
    let never = Cancellation::never();
    {
        let (body, mut peer) = BodyReader::bounded(1024, 4);
        let (mut sent, output) = BodyReader::bounded(1024, 4);
        let upgrade = upgrade(accept(handshake_with(body), &AcceptOptions::default()));
        let mut response = upgrade.respond(ReadsOne);
        // A text frame, "hi", unmasked, after which the peer ends its
        // stream, so that the failed session lingers no longer.
        let mut frame = BufferList::new();
        frame.extend(&[0x81, 0x02, b'h', b'i'][..]);
        futures_lite::future::block_on(async {
            peer.write(&mut frame, Some(End::default()), &never)
                .await
                .unwrap();
            let streamable = response.body.take_streamable().unwrap();
            // The request body is the stream: no input is given.
            let error = streamable
                .stream(None::<EmptyBody>, output, &clock, &never)
                .await
                .unwrap_err();
            assert!(
                format!("{error:?}").contains("unmasked frame from a client"),
                "{error:?}"
            );
            let mut buffer = BufferList::new();
            sent.read(&mut buffer, usize::MAX, &never).await.unwrap();
            // The session's close, 1002, protocol error, with its reason.
            let close = buffer.front().expect("the session's close").to_vec();
            assert_eq!((close[0], &close[2..4]), (0x88, &[0x03, 0xea][..]));
        });
    }
}

#[test]
fn the_servers_most_preferred_offered_protocol_is_selected() {
    let mut options = AcceptOptions::default();
    options.protocols = vec!["v2.chat".into(), "v1.chat".into()];
    let request = with(handshake(), "Sec-WebSocket-Protocol", "v1.chat, other");
    let request = with(request, "Sec-WebSocket-Protocol", "v2.chat");
    let upgrade = upgrade(accept(request, &options));
    assert_eq!(upgrade.protocol(), Some("v2.chat"));
    assert_eq!(
        upgrade.offered_protocols().collect::<Vec<_>>(),
        ["v1.chat", "other", "v2.chat"]
    );
    let response = upgrade.respond(Nothing);
    assert_eq!(
        field(&response, "sec-websocket-protocol"),
        Some(&b"v2.chat"[..])
    );
    // None supported: none selected.
    let request = with(handshake(), "Sec-WebSocket-Protocol", "other");
    assert_eq!(upgrade_protocol(accept(request, &options)), None);
    let request = with(handshake(), "Sec-WebSocket-Protocol", "v1.chat");
    assert_eq!(
        upgrade_protocol(accept(request, &options)).as_deref(),
        Some("v1.chat")
    );
}

fn upgrade_protocol(accepted: Accepted<EmptyBody>) -> Option<String> {
    upgrade(accepted).protocol().map(str::to_owned)
}

#[test]
fn origins_are_checked_against_the_policy() {
    let same = AcceptOptions::default();
    let admitted = |options: &AcceptOptions, host: &str, origins: &[&str]| {
        let mut request = handshake();
        request.fields.remove("host");
        request.fields.add("Host", host).unwrap();
        for origin in origins {
            request.fields.add("Origin", *origin).unwrap();
        }
        match accept(request, options) {
            Accepted::Upgrade(_) => true,
            Accepted::Declined(response) => {
                assert_eq!(response.status, Status::FORBIDDEN);
                false
            }
            Accepted::Ordinary(_) => unreachable!(),
        }
    };
    // Same host and port, by the origin's scheme's default port.
    assert!(admitted(&same, "example.com", &[]));
    assert!(admitted(&same, "example.com", &["http://example.com"]));
    assert!(admitted(&same, "EXAMPLE.com", &["https://example.COM"]));
    assert!(admitted(
        &same,
        "example.com:8080",
        &["http://example.com:8080"]
    ));
    assert!(admitted(&same, "example.com:80", &["http://example.com"]));
    assert!(admitted(&same, "[::1]:8080", &["http://[::1]:8080"]));
    assert!(!admitted(
        &same,
        "example.com",
        &["http://example.com:8080"]
    ));
    assert!(!admitted(&same, "example.com", &["https://evil.example"]));
    assert!(!admitted(&same, "example.com", &["null"]));
    assert!(!admitted(
        &same,
        "example.com",
        &["chrome-extension://example.com"]
    ));
    assert!(!admitted(
        &same,
        "example.com",
        &["http://example.com/path"]
    ));
    assert!(!admitted(&same, "example.com", &["http://"]));
    assert!(!admitted(&same, "example.com", &["http://\u{e9}"]));
    // A request in absolute form carries its authority, which the check
    // prefers to `Host`, and the server gives its scheme, whose default port
    // the authority's lack of one means.
    let from_authority = |origin: &str| {
        let mut request = with(handshake(), "Origin", origin);
        request.fields.remove("host");
        request.fields.add("Host", "other.example").unwrap();
        request.authority = Some("example.com".into());
        request.scheme = Some("https".into());
        matches!(accept(request, &same), Accepted::Upgrade(_))
    };
    assert!(from_authority("https://example.com"));
    assert!(from_authority("https://example.com:443"));
    assert!(!from_authority("http://example.com"));
    // An origin that is not UTF-8 is not one.
    let mut request = handshake();
    request.fields.add("Origin", &b"http://\xff"[..]).unwrap();
    assert!(matches!(accept(request, &same), Accepted::Declined(_)));
    assert!(!admitted(
        &same,
        "example.com",
        &["http://example.com", "http://example.com"]
    ));

    let mut allow = AcceptOptions::default();
    allow.origin = OriginPolicy::Allow(vec!["https://app.example".into()]);
    assert!(admitted(&allow, "api.example", &["https://APP.example"]));
    assert!(admitted(&allow, "api.example", &[]));
    assert!(!admitted(&allow, "api.example", &["https://api.example"]));

    let mut any = AcceptOptions::default();
    any.origin = OriginPolicy::Any;
    assert!(admitted(&any, "example.com", &["null"]));
    assert!(admitted(&any, "example.com", &["null", "http://a"]));
}

#[test]
fn an_upgrade_can_be_declined() {
    let upgrade = upgrade(accept(handshake(), &AcceptOptions::default()));
    assert_eq!(upgrade.decline(Status::NOT_FOUND).status, Status::NOT_FOUND);
}

#[test]
fn the_session_runs_as_the_switching_responses_body() {
    ServerFixture::new().handler(Echoing).run(async |context| {
        context
            .raw(|mut peer| {
                open(&mut peer, "/");
                // Masked with a zero key.
                peer.write([0x81, 0x82, 0, 0, 0, 0, b'h', b'i']);
                let mut reply = [0; 4];
                peer.read_exact(&mut reply).unwrap();
                assert_eq!(reply, [0x81, 2, b'h', b'i']);
                peer.write([0x88, 0x82, 0, 0, 0, 0, 0x03, 0xe8]);
                let mut close = [0; 4];
                peer.read_exact(&mut close).unwrap();
                assert_eq!(close, [0x88, 2, 0x03, 0xe8]);
                peer.expect_closed();
            })
            .await;
    });
}

#[test]
fn a_declined_handshake_is_answered_over_the_server() {
    ServerFixture::new().handler(Echoing).run(async |context| {
        context
            .raw(|mut peer| {
                peer.write(
                    "GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n\r\n",
                );
                let (head, _) = peer.read_message();
                assert_eq!(head.status(), 400);
                peer.write("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");
                let (head, _) = peer.read_message();
                assert_eq!(head.status(), 404);
            })
            .await;
    });
}
