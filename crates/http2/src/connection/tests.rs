// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use crate::frame::SettingId;
use crate::options::Budget;
use base_http::{Authority, Path, Protocol, Scheme};
use base_http_hpack::Indexing;
use std::time::Duration;

const S0: StreamId = StreamId::ZERO;
const S1: StreamId = StreamId::new(1);
const S3: StreamId = StreamId::new(3);
const S5: StreamId = StreamId::new(5);

// A peer's view: frames to send and the connection's frames to read.
struct Peer {
    encoder: Encoder,
    decoder: Decoder,
}

impl Peer {
    fn new() -> Self {
        Self {
            encoder: Encoder::default(),
            decoder: Decoder::default(),
        }
    }

    fn block(&mut self, fields: &[(&str, &str)]) -> Vec<u8> {
        let mut block = Vec::new();
        let mut encoder = self.encoder.begin_block(&mut block);
        for (name, value) in fields {
            encoder.encode(name.as_bytes(), value.as_bytes(), Indexing::Incremental);
        }
        block
    }

    fn headers(&mut self, stream: u32, fields: &[(&str, &str)], end_stream: bool) -> Vec<u8> {
        let block = self.block(fields);
        raw(
            FrameType::HEADERS,
            Flags::END_HEADERS.with(Flags::END_STREAM, end_stream),
            stream,
            &block,
        )
    }

    fn decode(&mut self, block: &[u8]) -> Vec<(String, String)> {
        let mut fields = Vec::new();
        self.decoder
            .decode_block(block, |field| {
                fields.push((
                    String::from_utf8(field.name().to_vec()).unwrap(),
                    String::from_utf8(field.value().to_vec()).unwrap(),
                ))
            })
            .unwrap();
        fields
    }
}

fn raw(kind: FrameType, flags: Flags, stream: u32, payload: &[u8]) -> Vec<u8> {
    let mut frame = FrameHeader {
        payload_size: payload.len() as u32,
        kind,
        flags,
        stream: StreamId::new(stream),
    }
    .encode()
    .to_vec();
    frame.extend(payload);
    frame
}

fn settings(values: &[(SettingId, u32)]) -> Vec<u8> {
    let mut payload = Vec::new();
    for &(id, value) in values {
        payload.extend(Setting { id, value }.encode());
    }
    raw(FrameType::SETTINGS, Flags::NONE, 0, &payload)
}

fn ack() -> Vec<u8> {
    frame::settings_ack().to_vec()
}

fn data(stream: u32, bytes: &[u8], end_stream: bool) -> Vec<u8> {
    raw(
        FrameType::DATA,
        Flags::NONE.with(Flags::END_STREAM, end_stream),
        stream,
        bytes,
    )
}

fn word(kind: FrameType, stream: u32, word: u32) -> Vec<u8> {
    raw(kind, Flags::NONE, stream, &word.to_be_bytes())
}

// A frame the connection wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Out {
    kind: FrameType,
    flags: Flags,
    stream: u32,
    payload: Vec<u8>,
}

impl Out {
    fn code(&self) -> ErrorCode {
        let at = if self.kind == FrameType::GOAWAY { 4 } else { 0 };
        ErrorCode(u32::from_be_bytes(
            self.payload[at..at + 4].try_into().unwrap(),
        ))
    }

    fn word(&self) -> u32 {
        u32::from_be_bytes(self.payload[..4].try_into().unwrap())
    }
}

fn frames(mut bytes: &[u8]) -> Vec<Out> {
    if bytes.starts_with(PREFACE) {
        bytes = &bytes[PREFACE.len()..];
    }
    let mut frames = Vec::new();
    while !bytes.is_empty() {
        let header = FrameHeader::parse(bytes[..HEADER_SIZE].try_into().unwrap());
        let end = HEADER_SIZE + header.payload_size as usize;
        frames.push(Out {
            kind: header.kind,
            flags: header.flags,
            stream: header.stream.get(),
            payload: bytes[HEADER_SIZE..end].to_vec(),
        });
        bytes = &bytes[end..];
    }
    frames
}

use crate::frame::HEADER_SIZE;

// A connection under test, with its clock.
struct Test {
    connection: Connection,
    now: Instant,
    input: StreamBuffer,
    byte_by_byte: bool,
}

impl Test {
    fn new(role: Role, options: Options, byte_by_byte: bool) -> Self {
        let now = Instant::now();
        Self {
            connection: Connection::new(role, options, now),
            now,
            input: StreamBuffer::new(),
            byte_by_byte,
        }
    }

    // Feed bytes, returning the result of the last receive.
    fn feed(&mut self, bytes: &[u8]) -> Result<(), ConnectionError> {
        if self.byte_by_byte {
            for byte in bytes {
                self.input.extend(&[*byte]);
                self.connection.receive(&mut self.input, self.now)?;
            }
            Ok(())
        } else {
            self.input.extend(bytes);
            self.connection.receive(&mut self.input, self.now)
        }
    }

    fn take_output(&mut self) -> Vec<Out> {
        let output = self.connection.output();
        let bytes: Vec<u8> = output.segments().flatten().copied().collect();
        output.clear();
        frames(&bytes)
    }

    fn events(&mut self) -> Vec<Event> {
        std::iter::from_fn(|| self.connection.poll_event()).collect()
    }
}

// Run `scenario` delivering input byte by byte and coalesced, checking
// that both see the same events and output.
fn both(role: Role, options: Options, scenario: impl Fn(&mut Test) -> String) {
    let coalesced = scenario(&mut Test::new(role, options.clone(), false));
    let split = scenario(&mut Test::new(role, options, true));
    assert_eq!(coalesced, split);
}

const REQUEST: &[(&str, &str)] = &[
    (":method", "GET"),
    (":scheme", "https"),
    (":authority", "example.com"),
    (":path", "/"),
];

fn post(content_length: Option<&str>) -> Vec<(&'static str, String)> {
    let mut fields = vec![
        (":method", "POST".to_string()),
        (":scheme", "https".to_string()),
        (":authority", "example.com".to_string()),
        (":path", "/upload".to_string()),
    ];
    if let Some(content_length) = content_length {
        fields.push(("content-length", content_length.to_string()));
    }
    fields
}

fn refs<'a>(fields: &'a [(&'static str, String)]) -> Vec<(&'static str, &'a str)> {
    fields
        .iter()
        .map(|(name, value)| (*name, value.as_str()))
        .collect()
}

// A server past its handshake, its output and events taken.
fn server(test: &mut Test) {
    let mut bytes = PREFACE.to_vec();
    bytes.extend(settings(&[]));
    bytes.extend(ack());
    test.feed(&bytes).unwrap();
    test.take_output();
    test.events();
}

fn client(test: &mut Test) {
    let mut bytes = settings(&[]);
    bytes.extend(ack());
    test.feed(&bytes).unwrap();
    test.take_output();
    test.events();
}

fn goaway(test: &mut Test) -> (ErrorCode, String) {
    let output = test.take_output();
    let frame = output
        .iter()
        .find(|frame| frame.kind == FrameType::GOAWAY)
        .expect("a GOAWAY");
    (
        frame.code(),
        String::from_utf8(frame.payload[8..].to_vec()).unwrap(),
    )
}

#[test]
fn a_server_advertises_its_limits_and_acknowledges_the_clients() {
    both(Role::Server, Options::default(), |test| {
        let output = test.take_output();
        assert_eq!(output[0].kind, FrameType::SETTINGS);
        let advertised: Vec<Setting> = SettingsIter::new(&output[0].payload).collect();
        let expect = |id, value| Setting { id, value };
        assert_eq!(
            advertised,
            [
                expect(SettingId::CONCURRENT_STREAM_COUNT_LIMIT, 100),
                expect(SettingId::INITIAL_WINDOW_SIZE, 8 << 20),
                expect(SettingId::HEADER_LIST_SIZE_LIMIT, 32 << 10),
                expect(SettingId::NO_RFC7540_PRIORITIES, 1),
            ]
        );
        assert_eq!(
            (output[1].kind, output[1].word()),
            (FrameType::WINDOW_UPDATE, (8 << 20) - 65_535)
        );
        assert!(test.connection.deadline().is_some());
        let mut bytes = PREFACE.to_vec();
        bytes.extend(settings(&[(SettingId::FRAME_SIZE_LIMIT, 1 << 20)]));
        test.feed(&bytes).unwrap();
        let output = test.take_output();
        assert_eq!(output[0].kind, FrameType::SETTINGS);
        assert_eq!(output[0].flags, Flags::ACK);
        assert_eq!(test.connection.remote_settings().frame_size_limit, 1 << 20);
        assert!(matches!(test.events()[..], [Event::Settings]));
        test.feed(&ack()).unwrap();
        assert_eq!(test.connection.deadline(), None);
        assert_eq!(test.connection.role(), Role::Server);
        assert!(test.connection.is_idle());
        format!("{:?}", test.connection)
    });
}

#[test]
fn a_server_advertises_extended_connect_only_when_turned_on() {
    let advertised = |options: Options| {
        let mut test = Test::new(Role::Server, options, false);
        let output = test.take_output();
        assert_eq!(output[0].kind, FrameType::SETTINGS);
        SettingsIter::new(&output[0].payload)
            .filter(|setting| setting.id == SettingId::ENABLE_CONNECT_PROTOCOL)
            .map(|setting| setting.value)
            .collect::<Vec<_>>()
    };
    assert_eq!(advertised(Options::default()), []);
    let options = Options {
        connect_protocol: true,
        ..Options::default()
    };
    assert_eq!(advertised(options), [1]);
}

#[test]
fn a_client_sends_the_preface_and_disables_push() {
    let mut test = Test::new(Role::Client, Options::default(), false);
    let bytes: Vec<u8> = test
        .connection
        .output()
        .segments()
        .flatten()
        .copied()
        .collect();
    assert!(bytes.starts_with(PREFACE));
    let output = test.take_output();
    let advertised: Vec<Setting> = SettingsIter::new(&output[0].payload).collect();
    assert_eq!(
        advertised[0],
        Setting {
            id: SettingId::ENABLE_PUSH,
            value: 0
        }
    );
    assert!(
        !advertised
            .iter()
            .any(|setting| setting.id == SettingId::ENABLE_CONNECT_PROTOCOL)
    );
    // A server may not enable push.
    assert_eq!(
        test.feed(&settings(&[(SettingId::ENABLE_PUSH, 1)])),
        Err(ConnectionError::protocol("server enabled push"))
    );
    // A failed connection stays failed, and sends nothing more.
    assert_eq!(goaway(&mut test).0, ErrorCode::PROTOCOL_ERROR);
    assert!(test.feed(&ack()).is_err());
    assert!(test.connection.expire(test.now).is_err());
    assert!(test.connection.error().is_some());
    test.connection.ping([0; 8]);
    test.connection.go_away(ErrorCode::NO_ERROR);
    test.connection.release(StreamId::new(1), 10);
    assert!(test.take_output().is_empty());
}

#[test]
fn the_preface_and_first_settings_are_required() {
    both(Role::Server, Options::default(), |test| {
        let result = test.feed(b"PRI * HTTP/1.1\r\n");
        assert_eq!(result.unwrap_err().reason(), "invalid connection preface");
        String::new()
    });
    both(Role::Server, Options::default(), |test| {
        let mut bytes = PREFACE.to_vec();
        bytes.extend(frame::ping(false, [0; 8]));
        let result = test.feed(&bytes);
        assert_eq!(
            result.unwrap_err().reason(),
            "the first frame is not SETTINGS"
        );
        String::new()
    });
    both(Role::Client, Options::default(), |test| {
        let result = test.feed(&ack());
        assert_eq!(
            result.unwrap_err().reason(),
            "the first frame is not SETTINGS"
        );
        String::new()
    });
}

#[test]
fn a_peer_that_never_speaks_or_never_acknowledges_is_closed() {
    let options = Options {
        preface_timeout: Duration::from_secs(1),
        settings_timeout: Duration::from_secs(2),
        ..Options::default()
    };
    let mut test = Test::new(Role::Server, options.clone(), false);
    let start = test.now;
    assert_eq!(
        test.connection.deadline(),
        Some(start + Duration::from_secs(1))
    );
    assert!(test.connection.expire(start).is_ok());
    let error = test
        .connection
        .expire(start + Duration::from_secs(1))
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::PROTOCOL_ERROR);

    let mut test = Test::new(Role::Server, options, false);
    let start = test.now;
    let mut bytes = PREFACE.to_vec();
    bytes.extend(settings(&[]));
    test.feed(&bytes).unwrap();
    assert_eq!(
        test.connection.deadline(),
        Some(start + Duration::from_secs(2))
    );
    let error = test
        .connection
        .expire(start + Duration::from_secs(2))
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::SETTINGS_TIMEOUT);
    assert_eq!(goaway(&mut test).0, ErrorCode::SETTINGS_TIMEOUT);
}

#[test]
fn an_unexpected_acknowledgment_is_a_protocol_error() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        assert_eq!(
            test.feed(&ack()).unwrap_err().reason(),
            "unexpected SETTINGS acknowledgment"
        );
        String::new()
    });
}

#[test]
fn a_request_and_its_response() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        test.feed(&peer.headers(1, REQUEST, true)).unwrap();
        let events = test.events();
        let Event::Request {
            stream,
            head,
            end_stream: true,
        } = &events[0]
        else {
            panic!("{events:?}");
        };
        assert_eq!(*stream, StreamId::new(1));
        assert_eq!(head.method, Method::GET);
        assert_eq!(head.scheme, Some(Scheme::HTTPS));
        assert_eq!(head.authority, Some(Authority::from("example.com")));
        assert_eq!(head.path.as_ref().map(Path::as_str), Some("/"));
        let mut response = ResponseMetadata::new(Status::OK);
        response.fields.add("Content-Type", "text/plain").unwrap();
        test.connection
            .respond(*stream, &response, Some(5), false)
            .unwrap();
        let sent = test
            .connection
            .send_data_exact(*stream, 5, true, |list, size| {
                assert_eq!(size, 5);
                list.extend(b"hello");
                true
            })
            .unwrap();
        assert_eq!(sent, 5);
        assert!(test.connection.is_idle());
        let output = test.take_output();
        assert_eq!(output[0].kind, FrameType::HEADERS);
        assert_eq!(output[0].flags, Flags::END_HEADERS);
        assert_eq!(
            peer.decode(&output[0].payload),
            [
                (":status".into(), "200".into()),
                ("content-type".into(), "text/plain".into()),
                ("content-length".into(), "5".into()),
            ]
        );
        assert_eq!(output[1].kind, FrameType::DATA);
        assert_eq!(output[1].flags, Flags::END_STREAM);
        assert_eq!(output[1].payload, b"hello");
        // The stream is gone.
        assert_eq!(
            test.connection.respond(*stream, &response, None, true),
            Err(SendError::Closed)
        );
        format!("{events:?}")
    });
}

#[test]
fn request_data_and_its_credit() {
    let options = Options {
        stream_window_size: 65_535,
        connection_window_size: 65_535,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(Some("40000"));
        let mut bytes = peer.headers(1, &refs(&head), false);
        bytes.extend(data(1, &[1; 10000], false));
        bytes.extend(data(1, &[2; 10000], false));
        bytes.extend(data(1, &[3; 10000], false));
        bytes.extend(data(1, &[4; 10000], true));
        test.feed(&bytes).unwrap();
        let events = test.events();
        assert!(matches!(
            &events[..],
            [
                Event::Request {
                    end_stream: false,
                    ..
                },
                Event::Data {
                    end_stream: false,
                    ..
                },
                Event::Data { .. },
                Event::Data { .. },
                Event::Data {
                    end_stream: true,
                    ..
                }
            ]
        ));
        let Event::Request { head, .. } = &events[0] else {
            unreachable!()
        };
        assert_eq!(head.content_length, Some(40000));
        assert!(!head.fields.contains("content-length"));
        // No credit returns before the data is read.
        assert!(test.take_output().is_empty());
        test.connection.release(StreamId::new(1), 20000);
        assert!(test.take_output().is_empty());
        // Half the connection window read returns it; the stream has ended.
        test.connection.release(StreamId::new(1), 20000);
        let output = test.take_output();
        assert_eq!(output.len(), 1);
        assert_eq!((output[0].stream, output[0].word()), (0, 40000));
        format!("{events:?}")
    });
}

#[test]
fn stream_credit_returns_at_half_the_window() {
    // Windows of 1 MiB, of which half is 32 frames of 16 KiB.
    let options = Options {
        stream_window_size: 1 << 20,
        connection_window_size: 1 << 20,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        test.feed(&peer.headers(1, &refs(&head), false)).unwrap();
        for _ in 0..33 {
            test.feed(&data(1, &[0; 16384], false)).unwrap();
        }
        test.events();
        test.connection.release(StreamId::new(1), 16384 * 32);
        let output = test.take_output();
        let updates: Vec<(u32, u32)> = output
            .iter()
            .map(|frame| (frame.stream, frame.word()))
            .collect();
        assert_eq!(updates, [(1, 16384 * 32), (0, 16384 * 32)]);
        format!("{updates:?}")
    });
}

#[test]
fn padding_is_credited_at_once() {
    let options = Options {
        stream_window_size: 100,
        connection_window_size: 65_535,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        test.feed(&peer.headers(1, &refs(&head), false)).unwrap();
        // Two bytes of data and 60 of padding, with its length byte.
        let mut payload = vec![60, b'h', b'i'];
        payload.extend([0; 60]);
        test.feed(&raw(FrameType::DATA, Flags::PADDED, 1, &payload))
            .unwrap();
        let output = test.take_output();
        assert_eq!(
            output
                .iter()
                .map(|frame| (frame.stream, frame.word()))
                .collect::<Vec<_>>(),
            [(1, 61)]
        );
        let events = test.events();
        let Event::Data { data, .. } = &events[1] else {
            panic!("{events:?}")
        };
        assert_eq!(&data[..], b"hi");
        format!("{events:?}")
    });
}

#[test]
fn data_beyond_a_window_is_a_flow_control_error_of_its_scope() {
    let options = Options {
        stream_window_size: 100,
        connection_window_size: 65_535,
        ..Options::default()
    };
    both(Role::Server, options.clone(), |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        test.feed(&peer.headers(1, &refs(&head), false)).unwrap();
        // The lowered window applies once acknowledged, which `server` did.
        test.feed(&data(1, &[0; 101], false)).unwrap();
        let output = test.take_output();
        assert_eq!(
            (output[0].kind, output[0].code()),
            (FrameType::RST_STREAM, ErrorCode::FLOW_CONTROL_ERROR)
        );
        // The discarded data's credit returned when the connection window
        // reached half of what it was.
        let events = test.events();
        assert!(matches!(
            &events[..],
            [
                Event::Request { .. },
                Event::Reset {
                    code: ErrorCode::FLOW_CONTROL_ERROR,
                    remote: false,
                    ..
                }
            ]
        ));
        format!("{events:?}")
    });
    let options = Options {
        connection_window_size: 65_535,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        let mut bytes = peer.headers(1, &refs(&head), false);
        // Credit is not returned while the data is unread.
        for _ in 0..5 {
            bytes.extend(data(1, &[0; 16000], false));
        }
        let error = test.feed(&bytes).unwrap_err();
        assert_eq!(error.code(), ErrorCode::FLOW_CONTROL_ERROR);
        String::new()
    });
}

#[test]
fn data_against_the_previous_window_is_accepted_until_acknowledged() {
    let options = Options {
        stream_window_size: 100,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        let mut peer = Peer::new();
        let mut bytes = PREFACE.to_vec();
        bytes.extend(settings(&[]));
        let head = post(None);
        bytes.extend(peer.headers(1, &refs(&head), false));
        bytes.extend(data(1, &[0; 1000], false));
        test.feed(&bytes).unwrap();
        // Acknowledged, the window is 100 less what was sent: overdrawn.
        test.feed(&ack()).unwrap();
        test.take_output();
        test.feed(&data(1, &[0; 1], false)).unwrap();
        let output = test.take_output();
        assert_eq!(output[0].code(), ErrorCode::FLOW_CONTROL_ERROR);
        format!("{:?}", test.events())
    });
}

#[test]
fn a_block_continues_across_continuation_frames() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        let block = peer.block(REQUEST);
        let (first, rest) = block.split_at(3);
        let (second, third) = rest.split_at(2);
        let mut bytes = raw(FrameType::HEADERS, Flags::END_STREAM, 1, first);
        bytes.extend(raw(FrameType::CONTINUATION, Flags::NONE, 1, second));
        bytes.extend(raw(FrameType::CONTINUATION, Flags::END_HEADERS, 1, third));
        test.feed(&bytes).unwrap();
        let events = test.events();
        assert!(matches!(
            &events[..],
            [Event::Request {
                end_stream: true,
                ..
            }]
        ));
        format!("{events:?}")
    });
}

#[test]
fn block_rules_are_connection_errors() {
    let options = Options {
        continuation_count_limit: 2,
        header_block_size_limit: 64,
        ..Options::default()
    };
    type Case = (
        &'static str,
        Box<dyn Fn(&mut Peer) -> Vec<u8>>,
        ErrorCode,
        Role,
    );
    let cases: Vec<Case> = vec![
        (
            "frame interrupted a header block",
            Box::new(|peer| {
                let block = peer.block(REQUEST);
                let mut bytes = raw(FrameType::HEADERS, Flags::NONE, 1, &block);
                bytes.extend(frame::ping(false, [0; 8]));
                bytes
            }),
            ErrorCode::PROTOCOL_ERROR,
            Role::Server,
        ),
        // h2spec 6.10 #2: DATA on the block's own stream.
        (
            "frame interrupted a header block",
            Box::new(|peer| {
                let block = peer.block(REQUEST);
                let mut bytes = raw(FrameType::HEADERS, Flags::NONE, 1, &block[..2]);
                bytes.extend(raw(FrameType::CONTINUATION, Flags::NONE, 1, &block[2..]));
                bytes.extend(data(1, b"test", true));
                bytes
            }),
            ErrorCode::PROTOCOL_ERROR,
            Role::Server,
        ),
        (
            "frame interrupted a header block",
            Box::new(|peer| {
                let block = peer.block(REQUEST);
                let mut bytes = raw(FrameType::HEADERS, Flags::NONE, 1, &block);
                bytes.extend(raw(FrameType::CONTINUATION, Flags::END_HEADERS, 3, &[]));
                bytes
            }),
            ErrorCode::PROTOCOL_ERROR,
            Role::Server,
        ),
        (
            "CONTINUATION outside a header block",
            Box::new(|_| raw(FrameType::CONTINUATION, Flags::END_HEADERS, 1, &[])),
            ErrorCode::PROTOCOL_ERROR,
            Role::Server,
        ),
        (
            "too many CONTINUATION frames",
            Box::new(|_| {
                let mut bytes = raw(FrameType::HEADERS, Flags::NONE, 1, &[]);
                for _ in 0..3 {
                    bytes.extend(raw(FrameType::CONTINUATION, Flags::NONE, 1, &[]));
                }
                bytes
            }),
            ErrorCode::ENHANCE_YOUR_CALM,
            Role::Server,
        ),
        (
            "header block too large",
            Box::new(|_| {
                let mut bytes = raw(FrameType::HEADERS, Flags::NONE, 1, &[0x82; 40]);
                bytes.extend(raw(FrameType::CONTINUATION, Flags::NONE, 1, &[0x82; 40]));
                bytes
            }),
            ErrorCode::ENHANCE_YOUR_CALM,
            Role::Server,
        ),
        (
            "invalid header block",
            Box::new(|_| raw(FrameType::HEADERS, Flags::END_HEADERS, 1, &[0x80])),
            ErrorCode::COMPRESSION_ERROR,
            Role::Server,
        ),
        (
            "invalid header block",
            // Truncated: an indexed name without its value.
            Box::new(|_| raw(FrameType::HEADERS, Flags::END_HEADERS, 1, &[0x41])),
            ErrorCode::COMPRESSION_ERROR,
            Role::Server,
        ),
        (
            "PUSH_PROMISE received",
            Box::new(|_| {
                raw(
                    FrameType::PUSH_PROMISE,
                    Flags::END_HEADERS,
                    1,
                    &2u32.to_be_bytes(),
                )
            }),
            ErrorCode::PROTOCOL_ERROR,
            Role::Server,
        ),
        (
            "HEADERS on a server stream",
            Box::new(|peer| peer.headers(2, REQUEST, true)),
            ErrorCode::PROTOCOL_ERROR,
            Role::Client,
        ),
        (
            "HEADERS on an idle stream",
            Box::new(|peer| peer.headers(2, REQUEST, true)),
            ErrorCode::PROTOCOL_ERROR,
            Role::Server,
        ),
    ];
    for (reason, bytes, code, role) in &cases {
        let role = *role;
        both(role, options.clone(), |test| {
            if role == Role::Server {
                server(test);
            } else {
                client(test);
            }
            let error = test.feed(&bytes(&mut Peer::new())).unwrap_err();
            assert_eq!((error.reason(), error.code()), (*reason, *code));
            assert_eq!(goaway(test), (*code, reason.to_string()));
            String::new()
        });
    }
}

#[test]
fn malformed_requests_reset_their_stream_and_the_connection_continues() {
    let cases: &[(&[(&str, &str)], &str)] = &[
        (&[(":method", "GET"), (":path", "/")], "missing :scheme"),
        (
            &[
                (":method", "GET"),
                (":scheme", "https"),
                (":path", "/"),
                ("Upper", "x"),
            ],
            "uppercase field name",
        ),
        (
            &[
                (":method", "GET"),
                (":scheme", "https"),
                (":path", "/"),
                ("connection", "close"),
            ],
            "connection-specific field",
        ),
        (
            &[
                (":method", "GET"),
                (":scheme", "https"),
                (":path", "/"),
                (":status", "200"),
            ],
            ":status in a request",
        ),
    ];
    for (fields, reason) in cases {
        both(Role::Server, Options::default(), |test| {
            server(test);
            let mut peer = Peer::new();
            test.feed(&peer.headers(1, fields, true)).unwrap();
            let output = test.take_output();
            assert_eq!(
                (output[0].kind, output[0].stream, output[0].code()),
                (FrameType::RST_STREAM, 1, ErrorCode::PROTOCOL_ERROR),
                "{reason}"
            );
            // The application never saw the stream.
            assert!(test.events().is_empty());
            // The table stayed in step: the next request decodes.
            test.feed(&peer.headers(3, REQUEST, true)).unwrap();
            assert!(matches!(&test.events()[..], [Event::Request { .. }]));
            String::new()
        });
    }
}

// What follows a request head declaring three bytes.
enum After {
    Data(&'static [u8], bool),
    Trailers,
}

#[test]
fn size_rules_on_received_data() {
    let cases = [
        (
            vec![After::Data(b"toolong", false)],
            "data contradicts its content-length",
        ),
        (
            vec![After::Data(b"ab", true)],
            "data contradicts its content-length",
        ),
        (
            vec![After::Data(b"ab", false), After::Trailers],
            "data shorter than its content-length",
        ),
    ];
    for (after, reason) in &cases {
        both(Role::Server, Options::default(), |test| {
            server(test);
            let mut peer = Peer::new();
            let head = post(Some("3"));
            let mut bytes = peer.headers(1, &refs(&head), false);
            for frame in after {
                bytes.extend(match frame {
                    After::Data(chunk, end_stream) => data(1, chunk, *end_stream),
                    After::Trailers => peer.headers(1, &[("x-checksum", "1")], true),
                });
            }
            test.feed(&bytes).unwrap();
            let events = test.events();
            assert!(
                matches!(
                    &events[..],
                    [.., Event::Reset { code: ErrorCode::PROTOCOL_ERROR, reason: r, .. }] if r == reason
                ),
                "{events:?}"
            );
            // Refused trailers are not queued before the reset.
            assert!(
                !events
                    .iter()
                    .any(|event| matches!(event, Event::Trailers { .. })),
                "{events:?}"
            );
            format!("{events:?}")
        });
    }
    // A head ending the stream with a nonzero content length is refused before the
    // application sees it.
    both(Role::Server, Options::default(), |test| {
        server(test);
        let head = post(Some("3"));
        test.feed(&Peer::new().headers(1, &refs(&head), true))
            .unwrap();
        assert!(test.events().is_empty());
        assert_eq!(test.take_output()[0].code(), ErrorCode::PROTOCOL_ERROR);
        String::new()
    });
}

#[test]
fn trailers_end_a_request() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(Some("2"));
        let mut bytes = peer.headers(1, &refs(&head), false);
        bytes.extend(data(1, b"ok", false));
        bytes.extend(peer.headers(1, &[("x-checksum", "1")], true));
        test.feed(&bytes).unwrap();
        let events = test.events();
        let Event::Trailers { fields, .. } = &events[2] else {
            panic!("{events:?}")
        };
        assert_eq!(fields.values("x-checksum").next(), Some(&b"1"[..]));
        // Trailers without END_STREAM are malformed.
        let mut bytes = peer.headers(3, &refs(&head), false);
        bytes.extend(peer.headers(3, &[("x-checksum", "1")], false));
        test.feed(&bytes).unwrap();
        let output = test.take_output();
        assert_eq!(
            (output[0].stream, output[0].code()),
            (3, ErrorCode::PROTOCOL_ERROR)
        );
        format!("{events:?}")
    });
}

#[test]
fn a_block_on_a_stream_reset_before_its_last_continuation_is_decoded_for_the_table() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        test.feed(&peer.headers(1, &refs(&head), false)).unwrap();
        // The trailers' block indexes a field the next request refers to.
        let block = peer.block(&[("x-checksum", "1")]);
        let (first, rest) = block.split_at(2);
        test.feed(&raw(FrameType::HEADERS, Flags::END_STREAM, 1, first))
            .unwrap();
        // This endpoint resets the stream between the block's frames.
        test.connection.cancel(S1, ErrorCode::CANCEL);
        test.feed(&raw(FrameType::CONTINUATION, Flags::END_HEADERS, 1, rest))
            .unwrap();
        let mut fields = REQUEST.to_vec();
        fields.push(("x-checksum", "1"));
        test.feed(&peer.headers(3, &fields, true)).unwrap();
        let events = test.events();
        let [Event::Request { .. }, Event::Request { stream, head, .. }] = &events[..] else {
            panic!("{events:?}")
        };
        assert_eq!(*stream, S3);
        assert_eq!(head.fields.values("x-checksum").next(), Some(&b"1"[..]));
        let output = test.take_output();
        assert_eq!(
            (output.len(), output[0].stream, output[0].code()),
            (1, 1, ErrorCode::CANCEL)
        );
        format!("{events:?}")
    });
}

#[test]
fn frames_on_a_half_closed_stream_are_stream_errors() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        test.feed(&peer.headers(1, REQUEST, true)).unwrap();
        test.feed(&data(1, b"late", false)).unwrap();
        test.feed(&peer.headers(3, REQUEST, true)).unwrap();
        test.feed(&peer.headers(3, &[("x", "y")], true)).unwrap();
        let output = test.take_output();
        assert_eq!(
            output
                .iter()
                .map(|frame| (frame.kind, frame.stream, frame.code()))
                .collect::<Vec<_>>(),
            [
                (FrameType::RST_STREAM, 1, ErrorCode::STREAM_CLOSED),
                (FrameType::RST_STREAM, 3, ErrorCode::STREAM_CLOSED),
            ]
        );
        let events = test.events();
        assert!(matches!(
            &events[..],
            [
                Event::Request { .. },
                Event::Reset {
                    reason: "DATA after END_STREAM",
                    ..
                },
                Event::Request { .. },
                Event::Reset {
                    reason: "HEADERS after END_STREAM",
                    ..
                },
            ]
        ));
        format!("{events:?}")
    });
}

#[test]
fn frames_on_closed_streams_are_discarded_with_the_table_and_window_intact() {
    let options = Options {
        connection_window_size: 65_535,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        test.feed(&peer.headers(3, &refs(&head), false)).unwrap();
        test.connection.cancel(StreamId::new(3), ErrorCode::CANCEL);
        // Cancelling again sends nothing.
        test.connection.cancel(StreamId::new(3), ErrorCode::CANCEL);
        let output = test.take_output();
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].code(), ErrorCode::CANCEL);
        // Late data and trailers on the reset stream are discarded.
        let mut bytes = data(3, &[0; 16000], false);
        bytes.extend(data(3, &[0; 16000], false));
        bytes.extend(data(3, &[0; 8000], false));
        bytes.extend(peer.headers(3, &[("x-late", "1")], true));
        bytes.extend(word(FrameType::WINDOW_UPDATE, 3, 1));
        bytes.extend(word(FrameType::RST_STREAM, 3, 0));
        test.feed(&bytes).unwrap();
        // The data's credit returned.
        let output = test.take_output();
        assert_eq!(
            output
                .iter()
                .map(|frame| (frame.kind, frame.stream, frame.word()))
                .collect::<Vec<_>>(),
            [(FrameType::WINDOW_UPDATE, 0, 40000)]
        );
        let events = test.events();
        assert!(matches!(&events[..], [Event::Request { .. }]));
        // The table is intact.
        test.feed(&peer.headers(5, REQUEST, true)).unwrap();
        assert!(matches!(&test.events()[..], [Event::Request { .. }]));
        format!("{events:?}")
    });
}

#[test]
fn headers_on_a_closed_stream_not_reset_here_are_connection_errors() {
    // A skipped identifier, a stream closed both ways, and one the peer
    // reset.
    let scenarios: [fn(&mut Test, &mut Peer) -> u32; 3] = [
        |test, peer| {
            test.feed(&peer.headers(5, REQUEST, true)).unwrap();
            3
        },
        |test, peer| {
            test.feed(&peer.headers(1, REQUEST, true)).unwrap();
            test.connection
                .respond(S1, &ResponseMetadata::new(Status::OK), Some(0), true)
                .unwrap();
            assert!(test.connection.is_idle());
            1
        },
        |test, peer| {
            test.feed(&peer.headers(1, &refs(&post(None)), false))
                .unwrap();
            test.feed(&word(FrameType::RST_STREAM, 1, 8)).unwrap();
            1
        },
    ];
    for scenario in scenarios {
        both(Role::Server, Options::default(), |test| {
            server(test);
            let mut peer = Peer::new();
            let stream = scenario(test, &mut peer);
            let error = test
                .feed(&peer.headers(stream, &[("x-late", "1")], true))
                .unwrap_err();
            assert_eq!(
                (error.code(), error.reason()),
                (ErrorCode::PROTOCOL_ERROR, "HEADERS on a closed stream")
            );
            String::new()
        });
    }
}

#[test]
fn data_on_a_closed_stream_not_reset_here_resets_it_once() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        // Stream 1 closes both ways; the peer resets stream 3.
        test.feed(&peer.headers(1, REQUEST, true)).unwrap();
        test.connection
            .respond(S1, &ResponseMetadata::new(Status::OK), Some(0), true)
            .unwrap();
        test.feed(&peer.headers(3, &refs(&post(None)), false))
            .unwrap();
        test.feed(&word(FrameType::RST_STREAM, 3, 8)).unwrap();
        test.take_output();
        let mut bytes = data(1, b"late", false);
        bytes.extend(data(3, b"late", false));
        test.feed(&bytes).unwrap();
        let output = test.take_output();
        assert_eq!(
            output
                .iter()
                .map(|frame| (frame.kind, frame.stream, frame.code()))
                .collect::<Vec<_>>(),
            [
                (FrameType::RST_STREAM, 1, ErrorCode::STREAM_CLOSED),
                (FrameType::RST_STREAM, 3, ErrorCode::STREAM_CLOSED),
            ]
        );
        // The resets are recorded, so the streams' later frames are ignored,
        // trailers decoded for the table only.
        let mut bytes = data(1, b"later", true);
        bytes.extend(data(3, b"later", false));
        bytes.extend(peer.headers(3, &[("x-late", "1")], true));
        test.feed(&bytes).unwrap();
        assert!(test.take_output().is_empty());
        test.feed(&peer.headers(5, REQUEST, true)).unwrap();
        let events = test.events();
        assert!(matches!(
            &events[..],
            [
                Event::Request { .. },
                Event::Request { .. },
                Event::Reset { remote: true, .. },
                Event::Request { .. },
            ]
        ));
        format!("{events:?}")
    });
}

#[test]
fn every_reset_of_a_peer_stream_is_recorded() {
    let refusing = Options {
        concurrent_stream_count_limit: 1,
        ..Options::default()
    };
    let small = Options {
        header_list_size_limit: 200,
        ..Options::default()
    };
    let long = "v".repeat(200);
    // Each resets stream 3, by: a refusal for the stream limit, a 431 to a
    // request still open, abandoned input once the response is complete,
    // HEADERS after END_STREAM, and DATA after END_STREAM.
    type Scenario = fn(&mut Test, &mut Peer, &str);
    let scenarios: [(Options, Scenario); 5] = [
        (refusing, |test, peer, _| {
            test.feed(&peer.headers(1, &refs(&post(None)), false))
                .unwrap();
            test.feed(&peer.headers(3, &refs(&post(None)), false))
                .unwrap();
        }),
        (small, |test, peer, long| {
            let head = post(None);
            let mut fields = refs(&head);
            fields.push(("x-long", long));
            test.feed(&peer.headers(3, &fields, false)).unwrap();
        }),
        (Options::default(), |test, peer, _| {
            test.feed(&peer.headers(3, &refs(&post(None)), false))
                .unwrap();
            test.connection.abandon(S3);
            test.connection
                .respond(S3, &ResponseMetadata::new(Status::OK), Some(0), true)
                .unwrap();
        }),
        (Options::default(), |test, peer, _| {
            test.feed(&peer.headers(3, REQUEST, true)).unwrap();
            test.feed(&peer.headers(3, &[("x", "y")], true)).unwrap();
        }),
        (Options::default(), |test, peer, _| {
            test.feed(&peer.headers(3, REQUEST, true)).unwrap();
            test.feed(&data(3, b"late", false)).unwrap();
        }),
    ];
    for (options, scenario) in scenarios {
        both(Role::Server, options, |test| {
            server(test);
            let mut peer = Peer::new();
            scenario(test, &mut peer, &long);
            let output = test.take_output();
            assert_eq!(
                output
                    .iter()
                    .filter(|frame| frame.kind == FrameType::RST_STREAM)
                    .map(|frame| frame.stream)
                    .collect::<Vec<_>>(),
                [3]
            );
            // The stream's late frames are ignored.
            let mut bytes = data(3, b"late", false);
            bytes.extend(data(3, b"late", false));
            bytes.extend(peer.headers(3, &[("x-late", "1")], true));
            test.feed(&bytes).unwrap();
            assert!(test.take_output().is_empty());
            String::new()
        });
    }
}

#[test]
fn the_reset_record_forgets_its_oldest_stream_first() {
    // Twice 10 concurrent streams is below the record's least length, 50.
    let options = Options {
        concurrent_stream_count_limit: 10,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        for stream in (1..=101).step_by(2) {
            test.feed(&peer.headers(stream, &refs(&head), false))
                .unwrap();
            test.connection
                .cancel(StreamId::new(stream), ErrorCode::CANCEL);
        }
        assert_eq!(test.take_output().len(), 51);
        // Stream 3's data is ignored; stream 1 is forgotten, so its data is
        // the peer's error, whose reset is recorded in turn.
        let mut bytes = data(3, b"late", false);
        bytes.extend(data(1, b"late", false));
        test.feed(&bytes).unwrap();
        let output = test.take_output();
        assert_eq!(
            output
                .iter()
                .map(|frame| (frame.kind, frame.stream, frame.code()))
                .collect::<Vec<_>>(),
            [(FrameType::RST_STREAM, 1, ErrorCode::STREAM_CLOSED)]
        );
        let events = test.events();
        assert_eq!(events.len(), 51);
        format!("{events:?}")
    });
}

#[test]
fn frames_on_idle_streams_are_protocol_errors() {
    let cases = [
        (data(1, b"x", false), "DATA on an idle stream"),
        (
            word(FrameType::RST_STREAM, 1, 0),
            "RST_STREAM on an idle stream",
        ),
        (
            word(FrameType::WINDOW_UPDATE, 1, 1),
            "WINDOW_UPDATE on an idle stream",
        ),
    ];
    for (bytes, reason) in cases {
        both(Role::Server, Options::default(), |test| {
            server(test);
            let error = test.feed(&bytes).unwrap_err();
            assert_eq!(
                (error.code(), error.reason()),
                (ErrorCode::PROTOCOL_ERROR, reason)
            );
            String::new()
        });
    }
}

#[test]
fn window_updates_of_zero_or_overflowing_are_errors_of_their_scope() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        test.feed(&peer.headers(1, &refs(&head), false)).unwrap();
        test.feed(&peer.headers(3, &refs(&head), false)).unwrap();
        test.feed(&word(FrameType::WINDOW_UPDATE, 1, 0)).unwrap();
        test.feed(&word(FrameType::WINDOW_UPDATE, 3, WINDOW_SIZE_LIMIT))
            .unwrap();
        let output = test.take_output();
        assert_eq!(
            output
                .iter()
                .map(|frame| (frame.stream, frame.code()))
                .collect::<Vec<_>>(),
            [
                (1, ErrorCode::PROTOCOL_ERROR),
                (3, ErrorCode::FLOW_CONTROL_ERROR)
            ]
        );
        test.feed(&peer.headers(5, &refs(&head), false)).unwrap();
        test.feed(&word(FrameType::WINDOW_UPDATE, 5, 10)).unwrap();
        test.feed(&word(FrameType::WINDOW_UPDATE, 0, 10)).unwrap();
        let events = test.events();
        assert!(matches!(
            &events[events.len() - 2..],
            [
                Event::WindowUpdate { stream: S5 },
                Event::WindowUpdate { stream: S0 },
            ]
        ));
        assert_eq!(test.connection.send_capacity(StreamId::new(5)), 0);
        // A reset stream has nothing left to send.
        assert_eq!(test.connection.send_remaining(StreamId::new(1)), None);
        format!("{events:?}")
    });
    for (increment, code) in [
        (0, ErrorCode::PROTOCOL_ERROR),
        (WINDOW_SIZE_LIMIT, ErrorCode::FLOW_CONTROL_ERROR),
    ] {
        both(Role::Server, Options::default(), |test| {
            server(test);
            let error = test
                .feed(&word(FrameType::WINDOW_UPDATE, 0, increment))
                .unwrap_err();
            assert_eq!(error.code(), code);
            String::new()
        });
    }
}

#[test]
fn a_change_of_initial_window_adjusts_open_streams() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        test.feed(&peer.headers(1, &refs(&head), false)).unwrap();
        test.connection
            .respond(
                StreamId::new(1),
                &ResponseMetadata::new(Status::OK),
                None,
                false,
            )
            .unwrap();
        assert_eq!(test.connection.send_capacity(StreamId::new(1)), 65_535);
        test.feed(&settings(&[(SettingId::INITIAL_WINDOW_SIZE, 100)]))
            .unwrap();
        assert_eq!(test.connection.send_capacity(StreamId::new(1)), 100);
        test.feed(&settings(&[(SettingId::INITIAL_WINDOW_SIZE, 1000)]))
            .unwrap();
        let events = test.events();
        assert!(
            events
                .iter()
                .any(|event| matches!(event, Event::WindowUpdate { stream: S1 }))
        );
        test.feed(&word(FrameType::WINDOW_UPDATE, 1, WINDOW_SIZE_LIMIT - 1000))
            .unwrap();
        let error = test
            .feed(&settings(&[(SettingId::INITIAL_WINDOW_SIZE, 1001)]))
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::FLOW_CONTROL_ERROR);
        String::new()
    });
}

#[test]
fn settings_change_the_encoders_table_and_frame_size() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        test.feed(&settings(&[
            (SettingId::HEADER_TABLE_SIZE, 0),
            (SettingId::FRAME_SIZE_LIMIT, 1 << 14),
        ]))
        .unwrap();
        test.feed(&peer.headers(1, REQUEST, true)).unwrap();
        test.take_output();
        let mut response = ResponseMetadata::new(Status::OK);
        response.fields.add("x-large", "a".repeat(30000)).unwrap();
        test.connection
            .respond(StreamId::new(1), &response, None, true)
            .unwrap();
        let output = test.take_output();
        assert_eq!(
            output
                .iter()
                .map(|frame| (frame.kind, frame.flags, frame.payload.len()))
                .collect::<Vec<_>>()
                .len(),
            2
        );
        assert_eq!(output[0].kind, FrameType::HEADERS);
        assert_eq!(output[0].flags, Flags::END_STREAM);
        assert_eq!(output[1].kind, FrameType::CONTINUATION);
        assert_eq!(output[1].flags, Flags::END_HEADERS);
        let mut block = output[0].payload.clone();
        block.extend(&output[1].payload);
        // The block begins with a table size update to zero.
        assert_eq!(block[0], 0x20);
        peer.decoder.set_table_size_limit(0);
        assert_eq!(peer.decode(&block)[1].1.len(), 30000);
        String::new()
    });
}

#[test]
fn too_many_settings_or_control_frames_enhance_calm() {
    let options = Options {
        settings_count_limit: 2,
        glitch_budget: Budget {
            capacity: 3,
            refill_rate: 1,
        },
        ..Options::default()
    };
    both(Role::Server, options.clone(), |test| {
        server(test);
        let error = test
            .feed(&settings(&[
                (SettingId::FRAME_SIZE_LIMIT, 1 << 14),
                (SettingId::FRAME_SIZE_LIMIT, 1 << 14),
                (SettingId::FRAME_SIZE_LIMIT, 1 << 14),
            ]))
            .unwrap_err();
        assert_eq!(error.reason(), "too many settings");
        String::new()
    });
    let glitches = [
        settings(&[]),
        frame::ping(false, [0; 8]).to_vec(),
        raw(FrameType::PRIORITY, Flags::NONE, 1, &[0, 0, 0, 3, 0]),
        raw(FrameType::PRIORITY, Flags::NONE, 1, &[0, 0, 0, 3]),
        raw(FrameType(0xfa), Flags::NONE, 0, b"unknown"),
        raw(
            FrameType::PRIORITY_UPDATE,
            Flags::NONE,
            0,
            &[0, 0, 0, 1, b'u'],
        ),
    ];
    for glitch in glitches {
        both(Role::Server, options.clone(), |test| {
            // `server` spent one token, on its SETTINGS.
            server(test);
            let mut bytes = glitch.clone();
            bytes.extend(&glitch);
            test.feed(&bytes).unwrap();
            let error = test.feed(&glitch).unwrap_err();
            assert_eq!(error.code(), ErrorCode::ENHANCE_YOUR_CALM);
            String::new()
        });
    }
    // Empty DATA without END_STREAM is a glitch, and delivers nothing.
    both(Role::Server, options.clone(), |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        test.feed(&peer.headers(1, &refs(&head), false)).unwrap();
        test.feed(&data(1, b"", false)).unwrap();
        test.feed(&data(1, b"", false)).unwrap();
        assert_eq!(test.events().len(), 1);
        let error = test.feed(&data(1, b"", false)).unwrap_err();
        assert_eq!(error.reason(), "too many control frames");
        String::new()
    });
    // So it is on a closed stream, whether its reset is recorded or not:
    // the first resets the stream, recording it, and the second is ignored.
    both(Role::Server, options.clone(), |test| {
        server(test);
        let mut peer = Peer::new();
        test.feed(&peer.headers(1, REQUEST, true)).unwrap();
        test.connection
            .respond(S1, &ResponseMetadata::new(Status::OK), Some(0), true)
            .unwrap();
        test.take_output();
        test.feed(&data(1, b"", false)).unwrap();
        let output = test.take_output();
        assert_eq!(
            output
                .iter()
                .map(|frame| (frame.kind, frame.stream, frame.code()))
                .collect::<Vec<_>>(),
            [(FrameType::RST_STREAM, 1, ErrorCode::STREAM_CLOSED)]
        );
        test.feed(&data(1, b"", false)).unwrap();
        assert!(test.take_output().is_empty());
        let error = test.feed(&data(1, b"", false)).unwrap_err();
        assert_eq!(error.reason(), "too many control frames");
        String::new()
    });
    // Queued acknowledgments are bounded until the output drains.
    let options = Options {
        queued_control_count_limit: 3,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        let ping = frame::ping(false, [7; 8]);
        test.feed(&[ping, ping, ping].concat()).unwrap();
        test.take_output();
        test.feed(&[ping, ping, ping].concat()).unwrap();
        let error = test.feed(&ping).unwrap_err();
        assert_eq!(error.reason(), "too many control frames queued");
        String::new()
    });
}

#[test]
fn pings_are_acknowledged_and_pongs_reported() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        test.feed(&frame::ping(false, *b"12345678")).unwrap();
        let output = test.take_output();
        assert_eq!(
            (output[0].flags, &output[0].payload[..]),
            (Flags::ACK, &b"12345678"[..])
        );
        test.connection.ping(*b"abcdefgh");
        assert_eq!(test.take_output()[0].flags, Flags::NONE);
        test.feed(&frame::ping(true, *b"abcdefgh")).unwrap();
        let events = test.events();
        assert!(matches!(&events[..], [Event::Pong { data }] if data == b"abcdefgh"));
        format!("{events:?}")
    });
}

#[test]
fn priority_rules() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        // PRIORITY on an idle stream is allowed; on itself it is a stream
        // error, also in HEADERS.
        test.feed(&raw(FrameType::PRIORITY, Flags::NONE, 9, &[0, 0, 0, 1, 0]))
            .unwrap();
        test.feed(&raw(FrameType::PRIORITY, Flags::NONE, 3, &[0, 0, 0, 3, 0]))
            .unwrap();
        test.feed(&raw(FrameType::PRIORITY, Flags::NONE, 5, &[0, 0, 0, 3]))
            .unwrap();
        let block = peer.block(REQUEST);
        let mut payload = vec![0, 0, 0, 1, 0];
        payload.extend(&block);
        test.feed(&raw(
            FrameType::HEADERS,
            Flags::END_HEADERS | Flags::END_STREAM | Flags::PRIORITY,
            1,
            &payload,
        ))
        .unwrap();
        let output = test.take_output();
        assert_eq!(
            output
                .iter()
                .map(|frame| (frame.stream, frame.code()))
                .collect::<Vec<_>>(),
            [
                (3, ErrorCode::PROTOCOL_ERROR),
                (5, ErrorCode::FRAME_SIZE_ERROR),
                (1, ErrorCode::PROTOCOL_ERROR)
            ]
        );
        assert!(test.events().is_empty());
        String::new()
    });
    both(Role::Client, Options::default(), |test| {
        client(test);
        let error = test
            .feed(&raw(
                FrameType::PRIORITY_UPDATE,
                Flags::NONE,
                0,
                &[0, 0, 0, 1],
            ))
            .unwrap_err();
        assert_eq!(error.reason(), "PRIORITY_UPDATE to a client");
        String::new()
    });
}

#[test]
fn streams_over_the_limit_are_refused_and_resets_are_budgeted() {
    let options = Options {
        concurrent_stream_count_limit: 1,
        reset_budget: Budget {
            capacity: 2,
            refill_rate: 1,
        },
        ..Options::default()
    };
    both(Role::Server, options.clone(), |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        test.feed(&peer.headers(1, &refs(&head), false)).unwrap();
        test.feed(&peer.headers(3, REQUEST, true)).unwrap();
        let output = test.take_output();
        assert_eq!(
            (output[0].stream, output[0].code()),
            (3, ErrorCode::REFUSED_STREAM)
        );
        // The connection stays usable.
        test.feed(&data(1, b"x", true)).unwrap();
        test.connection
            .respond(
                StreamId::new(1),
                &ResponseMetadata::new(Status::OK),
                None,
                true,
            )
            .unwrap();
        test.feed(&peer.headers(5, REQUEST, true)).unwrap();
        let events = test.events();
        assert!(matches!(
            &events[..],
            [
                Event::Request { .. },
                Event::Data { .. },
                Event::Request { .. }
            ]
        ));
        // A refusal took a token; a peer reset takes the last.
        test.feed(&word(FrameType::RST_STREAM, 5, 8)).unwrap();
        assert!(matches!(
            &test.events()[..],
            [Event::Reset {
                code: ErrorCode::CANCEL,
                remote: true,
                ..
            }]
        ));
        let error = test.feed(&peer.headers(7, &refs(&head), false));
        assert!(error.is_ok());
        let error = test.feed(&word(FrameType::RST_STREAM, 7, 8)).unwrap_err();
        assert_eq!(error.reason(), "too many streams reset");
        String::new()
    });
    // Local resets for the peer's errors are budgeted too.
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        test.feed(&peer.headers(1, &[(":method", "GET")], true))
            .unwrap();
        test.feed(&peer.headers(3, &[(":method", "GET")], true))
            .unwrap();
        let error = test
            .feed(&peer.headers(5, &[(":method", "GET")], true))
            .unwrap_err();
        assert_eq!(error.reason(), "too many streams reset");
        String::new()
    });
}

#[test]
fn an_oversized_request_section_is_answered_with_431() {
    let options = Options {
        header_list_size_limit: 200,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        let mut fields = REQUEST.to_vec();
        let long = "v".repeat(200);
        fields.push(("x-long", &long));
        test.feed(&peer.headers(1, &fields, true)).unwrap();
        let output = test.take_output();
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].flags, Flags::END_HEADERS | Flags::END_STREAM);
        assert_eq!(peer.decode(&output[0].payload)[0].1, "431");
        // With the request still open, the stream is also reset.
        let head = post(None);
        let mut fields = refs(&head);
        fields.push(("x-long", &long));
        test.feed(&peer.headers(3, &fields, false)).unwrap();
        let output = test.take_output();
        assert_eq!(
            (output[1].kind, output[1].code()),
            (FrameType::RST_STREAM, ErrorCode::NO_ERROR)
        );
        assert!(test.connection.is_idle());
        // The table stays in step.
        test.feed(&peer.headers(5, REQUEST, true)).unwrap();
        assert!(matches!(&test.events()[..], [Event::Request { .. }]));
        String::new()
    });
}

// Oversized trailers, though they arrive before the response's head, reset
// the stream, as the application already has its request.
#[test]
fn oversized_trailers_reset_the_stream_the_application_has() {
    let options = Options {
        header_list_size_limit: 200,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        test.feed(&peer.headers(1, &refs(&head), false)).unwrap();
        let long = "v".repeat(200);
        test.feed(&peer.headers(1, &[("x-long", &long)], true))
            .unwrap();
        let output = test.take_output();
        assert_eq!(
            output
                .iter()
                .map(|frame| (frame.kind, frame.stream))
                .collect::<Vec<_>>(),
            [(FrameType::RST_STREAM, 1)]
        );
        assert_eq!(output[0].code(), ErrorCode::PROTOCOL_ERROR);
        let events = test.events();
        assert!(
            matches!(
                &events[..],
                [
                    Event::Request { .. },
                    Event::Reset {
                        code: ErrorCode::PROTOCOL_ERROR,
                        remote: false,
                        ..
                    }
                ]
            ),
            "{events:?}"
        );
        assert!(test.connection.is_idle());
        format!("{events:?}")
    });
}

// Trailers that depend on their own stream are a stream error, as a
// request's head is.
#[test]
fn self_dependent_trailers_reset_their_stream() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        test.feed(&peer.headers(1, &refs(&head), false)).unwrap();
        let mut payload = vec![0, 0, 0, 1, 0];
        payload.extend(&peer.block(&[("x-trailer", "v")]));
        test.feed(&raw(
            FrameType::HEADERS,
            Flags::END_HEADERS | Flags::END_STREAM | Flags::PRIORITY,
            1,
            &payload,
        ))
        .unwrap();
        let output = test.take_output();
        assert_eq!(
            output
                .iter()
                .map(|frame| (frame.kind, frame.stream, frame.code()))
                .collect::<Vec<_>>(),
            [(FrameType::RST_STREAM, 1, ErrorCode::PROTOCOL_ERROR)]
        );
        let events = test.events();
        assert!(
            matches!(
                &events[..],
                [
                    Event::Request { .. },
                    Event::Reset {
                        code: ErrorCode::PROTOCOL_ERROR,
                        remote: false,
                        ..
                    }
                ]
            ),
            "{events:?}"
        );
        format!("{events:?}")
    });
}

#[test]
fn a_local_goaway_ignores_later_streams() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        test.feed(&peer.headers(1, REQUEST, true)).unwrap();
        test.connection.go_away(ErrorCode::NO_ERROR);
        test.connection.go_away(ErrorCode::NO_ERROR);
        let output = test.take_output();
        assert_eq!(output.len(), 1);
        assert_eq!(
            (output[0].word(), output[0].code()),
            (1, ErrorCode::NO_ERROR)
        );
        // Streams above the GOAWAY's last are ignored, their data and
        // trailers included.
        test.feed(&peer.headers(3, &refs(&post(None)), false))
            .unwrap();
        let mut bytes = data(3, b"ignored", false);
        bytes.extend(peer.headers(3, &[("x-late", "1")], true));
        test.feed(&bytes).unwrap();
        let events = test.events();
        assert_eq!(events.len(), 1);
        assert!(test.take_output().is_empty());
        format!("{events:?}")
    });
}

#[test]
fn graceful_shutdown_sends_two_goaways_around_a_ping() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        assert!(!test.connection.is_draining());
        test.feed(&peer.headers(1, REQUEST, false)).unwrap();
        test.connection.drain(test.now);
        test.connection.drain(test.now);
        assert!(test.connection.is_draining());
        let output = test.take_output();
        assert_eq!(output.len(), 2);
        assert_eq!(
            (output[0].kind, output[0].word(), output[0].code()),
            (FrameType::GOAWAY, StreamId::MAX.get(), ErrorCode::NO_ERROR)
        );
        assert_eq!(
            (output[1].kind, &output[1].payload[..]),
            (FrameType::PING, &DRAIN_PING[..])
        );
        assert_eq!(
            test.connection.deadline(),
            Some(test.now + Duration::from_secs(1))
        );
        // A stream opened before the peer saw the first GOAWAY is processed.
        test.feed(&peer.headers(3, REQUEST, true)).unwrap();
        // The acknowledgment sends the second, naming the last stream.
        test.feed(&frame::ping(true, DRAIN_PING)).unwrap();
        let output = test.take_output();
        assert_eq!((output[0].kind, output[0].word()), (FrameType::GOAWAY, 3));
        assert_eq!(test.connection.deadline(), None);
        test.feed(&peer.headers(5, REQUEST, true)).unwrap();
        let events = test.events();
        assert_eq!(events.len(), 2);
        // A PING of its own is still reported.
        test.feed(&frame::ping(true, DRAIN_PING)).unwrap();
        assert!(matches!(test.events()[..], [Event::Pong { .. }]));
        format!("{events:?}")
    });
}

#[test]
fn graceful_shutdown_goes_on_without_an_acknowledgment() {
    let mut test = Test::new(Role::Server, Options::default(), false);
    server(&mut test);
    test.connection.drain(test.now);
    test.take_output();
    test.connection.expire(test.now).unwrap();
    assert!(test.take_output().is_empty());
    test.connection
        .expire(test.now + Duration::from_secs(1))
        .unwrap();
    let output = test.take_output();
    assert_eq!((output[0].kind, output[0].word()), (FrameType::GOAWAY, 0));
    // A client goes away at once, with stream 0, and a closed connection not at all.
    let mut test = Test::new(Role::Client, Options::default(), false);
    client(&mut test);
    assert!(!test.connection.is_gone());
    test.connection.drain(test.now);
    let output = test.take_output();
    assert_eq!((output.len(), output[0].word()), (1, 0));
    assert_eq!(test.connection.deadline(), None);
    test.feed(&raw(FrameType::GOAWAY, Flags::NONE, 0, &[0; 8]))
        .unwrap();
    assert!(test.connection.is_gone());
    assert!(test.feed(&data(1, b"", false)).is_err());
    test.take_output();
    let mut test2 = Test::new(Role::Server, Options::default(), false);
    server(&mut test2);
    test2.feed(&ack()).unwrap_err();
    test2.take_output();
    test2.connection.drain(test2.now);
    assert!(test2.take_output().is_empty());
}

// The client's side.

fn get() -> RequestMetadata {
    let mut head = RequestMetadata::new(Method::GET);
    head.scheme = Some(Scheme::HTTPS);
    head.authority = Some(Authority::from("example.com"));
    head.path = Some(Path::from("/"));
    head
}

// A response's block on a stream the client abandons between its frames is
// decoded for the table, and the next response refers to what it added.
#[test]
fn a_response_block_on_a_stream_abandoned_before_its_last_continuation_is_decoded_for_the_table() {
    both(Role::Client, Options::default(), |test| {
        client(test);
        let mut peer = Peer::new();
        test.connection.open(&get(), None, true).unwrap();
        let block = peer.block(&[(":status", "200"), ("x-cached", "1")]);
        let (first, rest) = block.split_at(2);
        test.feed(&raw(FrameType::HEADERS, Flags::NONE, 1, first))
            .unwrap();
        test.connection.abandon(S1);
        test.feed(&raw(FrameType::CONTINUATION, Flags::END_HEADERS, 1, rest))
            .unwrap();
        test.connection.open(&get(), None, true).unwrap();
        test.feed(&peer.headers(3, &[(":status", "200"), ("x-cached", "1")], true))
            .unwrap();
        let events = test.events();
        let [Event::Response { stream, head, .. }] = &events[..] else {
            panic!("{events:?}")
        };
        assert_eq!(*stream, S3);
        assert_eq!(head.fields.values("x-cached").next(), Some(&b"1"[..]));
        let resets: Vec<_> = test
            .take_output()
            .into_iter()
            .filter(|frame| frame.kind == FrameType::RST_STREAM)
            .map(|frame| frame.stream)
            .collect();
        assert_eq!(resets, [1]);
        format!("{events:?}")
    });
}

#[test]
fn a_client_opens_streams_and_receives_responses() {
    both(Role::Client, Options::default(), |test| {
        client(test);
        let mut peer = Peer::new();
        let first = test.connection.open(&get(), None, true).unwrap();
        assert_eq!(first, StreamId::new(1));
        let output = test.take_output();
        assert_eq!(
            peer.decode(&output[0].payload),
            [
                (":method".into(), "GET".into()),
                (":scheme".into(), "https".into()),
                (":authority".into(), "example.com".into()),
                (":path".into(), "/".into()),
            ]
        );
        assert_eq!(output[0].flags, Flags::END_HEADERS | Flags::END_STREAM);
        let mut bytes = peer.headers(1, &[(":status", "103"), ("link", "</a>")], false);
        bytes.extend(peer.headers(1, &[(":status", "200"), ("content-length", "2")], false));
        bytes.extend(data(1, b"ok", false));
        bytes.extend(peer.headers(1, &[("x-trailer", "t")], true));
        test.feed(&bytes).unwrap();
        let events = test.events();
        assert!(matches!(
            &events[..],
            [
                Event::Interim { .. },
                Event::Response {
                    end_stream: false,
                    ..
                },
                Event::Data { .. },
                Event::Trailers { .. }
            ]
        ));
        assert!(test.connection.is_idle());
        // Late frames for a completed stream of a client's are discarded.
        let mut bytes = peer.headers(1, &[("x", "y")], true);
        bytes.extend(data(1, b"late", false));
        test.feed(&bytes).unwrap();
        assert!(test.events().is_empty());
        assert!(
            test.take_output()
                .iter()
                .all(|frame| frame.kind != FrameType::RST_STREAM)
        );
        format!("{events:?}")
    });
}

#[test]
fn a_client_checks_responses() {
    type Case<'a> = (&'a [(&'a str, &'a str)], bool, &'a str);
    let cases: &[Case] = &[
        (
            &[(":status", "100")],
            true,
            "interim response with END_STREAM",
        ),
        (&[(":status", "101")], false, "101 response"),
        (
            &[(":status", "200"), ("content-length", "1")],
            true,
            "data shorter than its content-length",
        ),
        (
            &[(":method", "GET")],
            true,
            "request pseudo-header field in a response",
        ),
    ];
    for &(fields, end_stream, reason) in cases {
        both(Role::Client, Options::default(), |test| {
            client(test);
            let mut peer = Peer::new();
            test.connection.open(&get(), None, true).unwrap();
            test.take_output();
            test.feed(&peer.headers(1, fields, end_stream)).unwrap();
            let events = test.events();
            assert!(
                matches!(
                    &events[..],
                    [Event::Reset {
                        code: ErrorCode::PROTOCOL_ERROR,
                        remote: false,
                        reason: r,
                        ..
                    }] if *r == reason
                ),
                "{events:?}"
            );
            format!("{events:?}")
        });
    }
}

#[test]
fn a_head_or_304_response_declares_a_size_without_data() {
    both(Role::Client, Options::default(), |test| {
        client(test);
        let mut peer = Peer::new();
        let mut head = get();
        head.method = Method::HEAD;
        test.connection.open(&head, None, true).unwrap();
        test.connection.open(&get(), None, true).unwrap();
        let mut bytes = peer.headers(1, &[(":status", "200"), ("content-length", "10")], true);
        bytes.extend(peer.headers(3, &[(":status", "304"), ("content-length", "10")], true));
        test.feed(&bytes).unwrap();
        let events = test.events();
        assert!(matches!(
            &events[..],
            [Event::Response { .. }, Event::Response { .. }]
        ));
        let Event::Response { head, .. } = &events[0] else {
            unreachable!()
        };
        assert_eq!(head.content_length, Some(10));
        format!("{events:?}")
    });
}

#[test]
fn a_client_section_over_the_limit_resets_the_stream() {
    let options = Options {
        field_count_limit: 2,
        ..Options::default()
    };
    both(Role::Client, options, |test| {
        client(test);
        let mut peer = Peer::new();
        test.connection.open(&get(), None, true).unwrap();
        test.take_output();
        test.feed(&peer.headers(1, &[(":status", "200"), ("a", "1"), ("b", "2")], true))
            .unwrap();
        let output = test.take_output();
        assert_eq!(output[0].code(), ErrorCode::PROTOCOL_ERROR);
        let events = test.events();
        assert!(matches!(
            &events[..],
            [Event::Reset {
                reason: "field section too large",
                ..
            }]
        ));
        format!("{events:?}")
    });
}

#[test]
fn a_client_respects_the_peers_stream_limit_and_goaway() {
    both(Role::Client, Options::default(), |test| {
        test.feed(&settings(&[(SettingId::CONCURRENT_STREAM_COUNT_LIMIT, 2)]))
            .unwrap();
        let mut head = get();
        head.method = Method::POST;
        let first = test.connection.open(&head, Some(3), false).unwrap();
        let second = test.connection.open(&get(), None, true).unwrap();
        assert!(!test.connection.can_open());
        assert_eq!(
            test.connection.open(&get(), None, true),
            Err(SendError::Unavailable)
        );
        assert_eq!(test.connection.send_capacity(first), 3);
        assert_eq!(test.connection.send_capacity(second), 0);
        test.events();
        let mut payload = 1u32.to_be_bytes().to_vec();
        payload.extend(ErrorCode::NO_ERROR.0.to_be_bytes());
        payload.extend(b"bye");
        test.feed(&raw(FrameType::GOAWAY, Flags::NONE, 0, &payload))
            .unwrap();
        let events = test.events();
        assert!(matches!(
            &events[..],
            [
                Event::Reset {
                    stream: S3,
                    code: ErrorCode::REFUSED_STREAM,
                    ..
                },
                Event::GoAway {
                    last_stream: S1,
                    code: ErrorCode::NO_ERROR
                }
            ]
        ));
        assert!(!test.connection.can_open());
        format!("{events:?}")
    });
}

#[test]
fn a_data_frame_is_sized_first_and_clamped_to_the_window() {
    let mut test = Test::new(Role::Client, Options::default(), false);
    let mut bytes = settings(&[(SettingId::INITIAL_WINDOW_SIZE, 10)]);
    bytes.extend(ack());
    test.feed(&bytes).unwrap();
    test.take_output();
    let mut head = get();
    head.method = Method::POST;
    let stream = test.connection.open(&head, None, false).unwrap();
    test.take_output();
    // More than the window: the window's worth, without the end.
    let sent = test
        .connection
        .send_data_exact(stream, 16, true, |list, size| {
            list.extend(&[b'a'; 16][..size]);
            true
        })
        .unwrap();
    assert_eq!(sent, 10);
    // No credit: nothing written, and the write not called.
    assert_eq!(
        test.connection
            .send_data_exact(stream, 6, true, |_, _| unreachable!()),
        Ok(0)
    );
    // An empty end needs no credit.
    assert_eq!(
        test.connection
            .send_data_exact(stream, 0, true, |_, _| true),
        Ok(0)
    );
    let output = test.take_output();
    assert_eq!(
        output
            .iter()
            .map(|frame| (frame.kind, frame.flags, frame.payload.len()))
            .collect::<Vec<_>>(),
        [
            (FrameType::DATA, Flags::NONE, 10),
            (FrameType::DATA, Flags::END_STREAM, 0)
        ]
    );
}

#[test]
fn a_write_that_breaks_its_promise_is_removed_and_resets_its_stream() {
    let mut test = Test::new(Role::Client, Options::default(), false);
    client(&mut test);
    let mut head = get();
    head.method = Method::POST;
    let first = test.connection.open(&head, None, false).unwrap();
    let second = test.connection.open(&head, None, false).unwrap();
    let third = test.connection.open(&head, None, false).unwrap();
    test.take_output();
    let capacity = test.connection.send_capacity(second);
    // A write that fails, after appending, as one that appends another
    // size: shared data, and own data moved out of place by `own_mut`; and
    // one that removes part of its own frame's header.
    type Write = fn(&mut BufferList, usize) -> bool;
    let failures: [(&str, Write); 3] = [
        ("fails", |list, _| {
            list.extend(b"partial");
            false
        }),
        ("short", |list, size| {
            list.give(SharedBuffer::from(vec![b's'; 4096]));
            list.own_mut().extend(&vec![b'o'; size - 4097]);
            true
        }),
        ("shrinks", |list, _| {
            list.truncate(list.len() - 3);
            true
        }),
    ];
    for (stream, (name, write)) in [first, second, third].into_iter().zip(failures) {
        test.connection.output().extend(b"before");
        assert_eq!(
            test.connection.send_data_exact(stream, 8192, true, write),
            Err(SendError::Promise),
            "{name}"
        );
        let output = test.connection.output();
        let bytes: Vec<u8> = output.segments().flatten().copied().collect();
        assert!(bytes.starts_with(b"before"), "{name}");
        output.advance(6);
        let output = test.take_output();
        assert_eq!(
            output
                .iter()
                .map(|frame| (frame.kind, frame.code()))
                .collect::<Vec<_>>(),
            [(FrameType::RST_STREAM, ErrorCode::INTERNAL_ERROR)],
            "{name}"
        );
    }
    // Nothing was counted against the connection's window.
    let fourth = test.connection.open(&head, None, false).unwrap();
    assert_eq!(test.connection.send_capacity(fourth), capacity);
}

#[test]
fn a_write_that_panics_leaves_no_partial_frame() {
    let mut test = Test::new(Role::Client, Options::default(), false);
    client(&mut test);
    let mut head = get();
    head.method = Method::POST;
    let stream = test.connection.open(&head, None, false).unwrap();
    test.take_output();
    let connection = &mut test.connection;
    let panicked = std::panic::catch_unwind(AssertUnwindSafe(|| {
        connection.send_data_exact(stream, 10, false, |list, _| {
            list.extend(b"abcde");
            panic!("a read under the lock");
        })
    }));
    assert!(panicked.is_err());
    // Whole frames remain, and the stream was reset.
    let output = test.take_output();
    assert_eq!(
        output
            .iter()
            .map(|frame| (frame.kind, frame.code()))
            .collect::<Vec<_>>(),
        [(FrameType::RST_STREAM, ErrorCode::INTERNAL_ERROR)]
    );
    assert!(test.connection.error().is_none());
}

#[test]
fn a_write_that_removes_earlier_output_fails_the_connection() {
    let mut test = Test::new(Role::Client, Options::default(), false);
    client(&mut test);
    let mut head = get();
    head.method = Method::POST;
    let stream = test.connection.open(&head, None, false).unwrap();
    test.take_output();
    test.connection.output().extend(b"before");
    assert_eq!(
        test.connection
            .send_data_exact(stream, 10, false, |list, _| {
                list.clear();
                true
            }),
        Err(SendError::Promise)
    );
    let error = test.connection.error().expect("the connection failed");
    assert_eq!(error.code(), ErrorCode::INTERNAL_ERROR);
    let output = test.take_output();
    assert_eq!(
        output.last().map(|frame| frame.kind),
        Some(FrameType::GOAWAY)
    );
    assert_eq!(
        test.connection.send_data_exact(stream, 1, true, |list, _| {
            list.extend(b"x");
            true
        }),
        Err(SendError::Closed)
    );
    // Once failed, a broken write changes nothing more.
    test.connection.output().extend(b"after");
    test.connection.break_frame(stream, HEADER_SIZE + 100);
    assert_eq!(test.connection.output().len(), 5);
}

#[test]
fn data_moves_from_a_list_in_frames_after_their_headers() {
    let mut test = Test::new(Role::Client, Options::default(), false);
    client(&mut test);
    let mut head = get();
    head.method = Method::POST;
    let stream = test.connection.open(&head, Some(20_000), false).unwrap();
    test.take_output();
    let payload = SharedBuffer::from(vec![b'p'; 20_000]);
    let mut data = BufferList::new();
    data.give(payload.clone());
    // A frame's worth, then the rest, ending the stream.
    assert_eq!(
        test.connection.send_data_from(stream, &mut data, true),
        Ok(16_384)
    );
    let output = test.connection.output();
    assert_eq!(output.segments().nth(1).unwrap().as_ptr(), payload.as_ptr());
    assert_eq!(
        test.connection.send_data_from(stream, &mut data, true),
        Ok(3616)
    );
    assert!(data.is_empty());
    let output = test.take_output();
    assert_eq!(
        output
            .iter()
            .map(|frame| (frame.kind, frame.flags, frame.payload.len()))
            .collect::<Vec<_>>(),
        [
            (FrameType::DATA, Flags::NONE, 16_384),
            (FrameType::DATA, Flags::END_STREAM, 3616)
        ]
    );
}

#[test]
fn own_data_a_frame_would_cut_is_shared_whole_rather_than_copied() {
    let mut test = Test::new(Role::Client, Options::default(), false);
    client(&mut test);
    let mut head = get();
    head.method = Method::POST;
    let stream = test.connection.open(&head, Some(40_000), false).unwrap();
    test.take_output();
    let mut data = BufferList::new();
    data.extend(&[b'q'; 40_000]);
    let address = data.front().unwrap().as_ptr();
    assert_eq!(
        test.connection.send_data_from(stream, &mut data, false),
        Ok(16_384)
    );
    assert_eq!(
        test.connection.send_data_from(stream, &mut data, false),
        Ok(16_384)
    );
    // Each frame's payload, after its header, is a range of the list's own
    // storage, not a copy of it.
    let payloads: Vec<*const u8> = test
        .connection
        .output()
        .segments()
        .skip(1)
        .step_by(2)
        .map(<[u8]>::as_ptr)
        .collect();
    assert_eq!(payloads, [address, address.wrapping_add(16_384)]);
    assert_eq!(
        test.connection.send_data_from(stream, &mut data, true),
        Ok(7232)
    );
    assert!(data.is_empty());
    let output = test.take_output();
    assert_eq!(
        output
            .iter()
            .map(|frame| (frame.kind, frame.flags, frame.payload.len()))
            .collect::<Vec<_>>(),
        [
            (FrameType::DATA, Flags::NONE, 16_384),
            (FrameType::DATA, Flags::NONE, 16_384),
            (FrameType::DATA, Flags::END_STREAM, 7232)
        ]
    );
    assert!(
        output
            .iter()
            .all(|frame| frame.payload.iter().all(|&byte| byte == b'q'))
    );
}

#[test]
fn own_data_in_storage_that_may_not_be_shared_is_copied() {
    let mut test = Test::new(Role::Client, Options::default(), false);
    client(&mut test);
    let mut head = get();
    head.method = Method::POST;
    let stream = test.connection.open(&head, None, false).unwrap();
    test.take_output();
    // Own data written into another buffer's lent room, whose pieces are
    // never shared: the frame copies what it takes.
    let mut lender = StreamBuffer::new();
    lender.reserve(32_768);
    let mut data = BufferList::new();
    lender.lend_to(data.own_mut());
    data.extend(&[b'r'; 20_000]);
    let address = data.front().unwrap().as_ptr();
    assert_eq!(
        test.connection.send_data_from(stream, &mut data, false),
        Ok(16_384)
    );
    assert_eq!(test.connection.output().segments().len(), 1);
    assert_eq!(data.len(), 3616);
    assert_eq!(data.front().unwrap().as_ptr(), address.wrapping_add(16_384));
    let output = test.take_output();
    assert_eq!(output.len(), 1);
    assert!(output[0].payload.iter().all(|&byte| byte == b'r'));
}

#[test]
fn own_data_before_shared_data_stays_where_it_is_when_a_frame_cuts_it() {
    let mut test = Test::new(Role::Client, Options::default(), false);
    let mut bytes = settings(&[(SettingId::INITIAL_WINDOW_SIZE, 2)]);
    bytes.extend(ack());
    test.feed(&bytes).unwrap();
    test.take_output();
    let mut head = get();
    head.method = Method::POST;
    let stream = test.connection.open(&head, None, false).unwrap();
    test.take_output();
    let mut data = BufferList::new();
    data.extend(b"head");
    data.give(SharedBuffer::from(vec![b's'; 20_000]));
    let address = data.front().unwrap().as_ptr();
    assert_eq!(
        test.connection.send_data_from(stream, &mut data, false),
        Ok(2)
    );
    // The rest of the own data is still in the list's own storage, not
    // moved into a segment of its own.
    assert_eq!(data.front(), Some(&b"ad"[..]));
    assert_eq!(data.front().unwrap().as_ptr(), address.wrapping_add(2));
    assert_eq!(test.take_output()[0].payload, b"he");
}

#[test]
fn a_list_holding_shared_data_is_framed_as_it_is() {
    let mut test = Test::new(Role::Client, Options::default(), false);
    client(&mut test);
    let mut head = get();
    head.method = Method::POST;
    let stream = test.connection.open(&head, None, false).unwrap();
    test.take_output();
    let payload = SharedBuffer::from(vec![b's'; 20_000]);
    let mut data = BufferList::new();
    data.extend(b"head");
    data.give(payload.clone());
    assert_eq!(
        test.connection.send_data_from(stream, &mut data, false),
        Ok(16_384)
    );
    // The own bytes are copied after the frame's header; the shared ones
    // follow as a handle on the payload.
    let output = test.connection.output();
    assert_eq!(output.segments().nth(1).unwrap().as_ptr(), payload.as_ptr());
    assert_eq!(data.len(), 3620);
    let output = test.take_output();
    assert_eq!(&output[0].payload[..4], b"head");
}

#[test]
fn sent_data_must_match_its_declared_size() {
    let mut test = Test::new(Role::Client, Options::default(), false);
    client(&mut test);
    let mut head = get();
    head.method = Method::POST;
    let stream = test.connection.open(&head, Some(4), false).unwrap();
    test.take_output();
    // Nothing to send sends nothing, and writes nothing.
    assert_eq!(
        test.connection
            .send_data_exact(stream, 0, false, |_, _| unreachable!()),
        Ok(0)
    );
    let mut empty = BufferList::new();
    assert_eq!(
        test.connection.send_data_from(stream, &mut empty, false),
        Ok(0)
    );
    assert!(test.take_output().is_empty());
    assert_eq!(test.connection.send_capacity(stream), 4);
    test.connection
        .send_data_exact(stream, 2, false, |list, size| {
            assert_eq!(size, 2);
            list.extend(b"ab");
            true
        })
        .unwrap();
    assert_eq!(
        test.connection.send_data_exact(stream, 1, true, |list, _| {
            list.extend(b"c");
            true
        }),
        Err(SendError::DeclaredSize)
    );
    let output = test.take_output();
    assert_eq!(
        output
            .iter()
            .map(|frame| (frame.kind, frame.flags))
            .collect::<Vec<_>>(),
        [
            (FrameType::DATA, Flags::NONE),
            (FrameType::DATA, Flags::NONE),
            (FrameType::RST_STREAM, Flags::NONE)
        ]
    );
    assert_eq!(output[2].code(), ErrorCode::INTERNAL_ERROR);
    assert_eq!(
        test.connection
            .send_data_exact(stream, 0, true, |_, _| true),
        Err(SendError::Closed)
    );
    // Trailers check the declared size too.
    let stream = test.connection.open(&head, Some(1), false).unwrap();
    assert_eq!(
        test.connection.trailers(stream, &Fields::new()),
        Err(SendError::DeclaredSize)
    );
    assert_eq!(
        test.connection.trailers(stream, &Fields::new()),
        Err(SendError::Closed)
    );
    let stream = test.connection.open(&head, None, false).unwrap();
    test.take_output();
    let mut trailers = Fields::new();
    trailers.add("x-checksum", "1").unwrap();
    test.connection.trailers(stream, &trailers).unwrap();
    let output = test.take_output();
    assert_eq!(output[0].flags, Flags::END_HEADERS | Flags::END_STREAM);
    let mut bad = Fields::new();
    bad.add("connection", "close").unwrap();
    let stream = test.connection.open(&head, None, false).unwrap();
    assert_eq!(
        test.connection.trailers(stream, &bad),
        Err(SendError::Invalid("connection-specific field"))
    );
}

#[test]
fn sending_checks_roles_and_messages() {
    let mut test = Test::new(Role::Server, Options::default(), false);
    server(&mut test);
    assert_eq!(
        test.connection.open(&get(), None, true),
        Err(SendError::Invalid("a server cannot open a stream"))
    );
    let mut peer = Peer::new();
    test.feed(&peer.headers(1, REQUEST, false)).unwrap();
    let stream = StreamId::new(1);
    let interim = ResponseMetadata::new(Status::EARLY_HINTS);
    assert_eq!(
        test.connection.respond(stream, &interim, None, true),
        Err(SendError::Invalid("interim response ending the stream"))
    );
    assert_eq!(
        test.connection.respond(
            stream,
            &ResponseMetadata::new(Status::SWITCHING_PROTOCOLS),
            None,
            false
        ),
        Err(SendError::Invalid("101 response"))
    );
    test.connection
        .respond(stream, &interim, None, false)
        .unwrap();
    assert_eq!(
        test.connection.trailers(stream, &Fields::new()),
        Err(SendError::Closed)
    );
    assert_eq!(
        test.connection
            .send_data_exact(stream, 0, true, |_, _| true),
        Err(SendError::Closed)
    );
    assert_eq!(test.connection.send_capacity(stream), 0);
    test.connection
        .respond(
            stream,
            &ResponseMetadata::new(Status::NO_CONTENT),
            None,
            true,
        )
        .unwrap();
    assert_eq!(
        test.connection.trailers(StreamId::new(9), &Fields::new()),
        Err(SendError::Closed)
    );
    assert_eq!(
        test.connection
            .send_data_exact(StreamId::new(9), 0, true, |_, _| true),
        Err(SendError::Closed)
    );
    let mut request = get();
    request.path = None;
    let mut client = Test::new(Role::Client, Options::default(), false);
    assert_eq!(
        client.connection.open(&request, None, true),
        Err(SendError::Invalid("request without a path"))
    );
    let mut request = get();
    request.fields.add("te", "gzip").unwrap();
    assert_eq!(
        client.connection.open(&request, None, true),
        Err(SendError::Invalid("te other than trailers"))
    );
    for error in [
        SendError::Closed,
        SendError::Unavailable,
        SendError::Invalid("x"),
        SendError::DeclaredSize,
    ] {
        assert!(!error.to_string().is_empty());
    }
}

#[test]
fn extended_connect_is_accepted_once_advertised() {
    let connect: &[(&str, &str)] = &[
        (":method", "CONNECT"),
        (":protocol", "websocket"),
        (":scheme", "https"),
        (":authority", "example.com"),
        (":path", "/chat"),
    ];
    let options = Options {
        connect_protocol: true,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        test.feed(&peer.headers(1, connect, false)).unwrap();
        let events = test.events();
        let Event::Request { head, .. } = &events[0] else {
            panic!("{events:?}")
        };
        assert_eq!(head.protocol, Some(Protocol::new("websocket").unwrap()));
        let mut response = ResponseMetadata::new(Status::SWITCHING_PROTOCOLS);
        response.protocol = head.protocol.clone();
        test.connection
            .respond(StreamId::new(1), &response, None, false)
            .unwrap();
        let output = test.take_output();
        assert_eq!(peer.decode(&output[0].payload)[0].1, "200");
        format!("{events:?}")
    });
    // Not advertised, as by default, extended CONNECT is malformed.
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        test.feed(&peer.headers(1, connect, false)).unwrap();
        assert_eq!(test.take_output()[0].code(), ErrorCode::PROTOCOL_ERROR);
        String::new()
    });
}

#[test]
fn a_client_sends_extended_connect_only_once_the_peer_enables_it() {
    let mut connect = get();
    connect.method = Method::CONNECT;
    connect.protocol = Some(Protocol::new("websocket").unwrap());
    // A GET with a mapped protocol is sent as extended CONNECT too.
    let mut upgrade = get();
    upgrade.protocol = Some(Protocol::new("websocket").unwrap());
    let refused = Err(SendError::Invalid(
        "extended CONNECT to a peer that has not enabled it",
    ));
    // Before the peer's first SETTINGS, and after one that does not enable
    // it, nothing of the request is sent, and it takes no identifier.
    for first in [None, Some(settings(&[]))] {
        both(Role::Client, Options::default(), |test| {
            test.take_output();
            if let Some(bytes) = &first {
                test.feed(bytes).unwrap();
                test.take_output();
                test.events();
            }
            assert_eq!(test.connection.has_remote_settings(), first.is_some());
            for head in [&connect, &upgrade] {
                assert_eq!(test.connection.open(head, None, false), refused);
            }
            assert!(test.take_output().is_empty());
            // Nor did it change the encoder's table: a decoder that has
            // seen none of it decodes the next request.
            assert_eq!(test.connection.open(&get(), None, true), Ok(S1));
            let output = test.take_output();
            let fields = Peer::new().decode(&output[0].payload);
            assert!(fields.contains(&(":method".into(), "GET".into())));
            String::new()
        });
    }
    both(Role::Client, Options::default(), |test| {
        let bytes = settings(&[(SettingId::ENABLE_CONNECT_PROTOCOL, 1)]);
        test.feed(&bytes).unwrap();
        test.take_output();
        test.events();
        assert!(test.connection.has_remote_settings());
        let mut peer = Peer::new();
        for (head, id) in [(&connect, S1), (&upgrade, StreamId::new(3))] {
            assert_eq!(test.connection.open(head, None, false), Ok(id));
            let output = test.take_output();
            let fields = peer.decode(&output[0].payload);
            assert!(fields.contains(&(":method".into(), "CONNECT".into())));
            assert!(fields.contains(&(":protocol".into(), "websocket".into())));
        }
        String::new()
    });
}

#[test]
fn a_client_lowering_its_window_applies_it_on_acknowledgment() {
    let options = Options {
        stream_window_size: 10,
        ..Options::default()
    };
    both(Role::Client, options, |test| {
        let mut peer = Peer::new();
        test.connection.open(&get(), None, true).unwrap();
        let mut bytes = settings(&[]);
        bytes.extend(peer.headers(1, &[(":status", "200")], false));
        bytes.extend(data(1, &[0; 100], false));
        bytes.extend(ack());
        bytes.extend(data(1, &[0; 1], false));
        test.feed(&bytes).unwrap();
        let events = test.events();
        assert!(matches!(
            &events[..],
            [
                Event::Settings,
                Event::Response { .. },
                Event::Data { .. },
                Event::Reset {
                    code: ErrorCode::FLOW_CONTROL_ERROR,
                    ..
                }
            ]
        ));
        format!("{events:?}")
    });
}

#[test]
fn frame_and_setting_errors_close_the_connection() {
    let cases = [
        (
            FrameHeader {
                payload_size: (1 << 14) + 1,
                kind: FrameType::DATA,
                flags: Flags::NONE,
                stream: S1,
            }
            .encode()
            .to_vec(),
            ErrorCode::FRAME_SIZE_ERROR,
        ),
        (
            settings(&[(SettingId::FRAME_SIZE_LIMIT, 0)]),
            ErrorCode::PROTOCOL_ERROR,
        ),
    ];
    for (bytes, code) in cases {
        both(Role::Server, Options::default(), |test| {
            server(test);
            assert_eq!(test.feed(&bytes).unwrap_err().code(), code);
            String::new()
        });
    }
}

#[test]
fn queued_resets_and_acknowledgments_are_bounded() {
    let options = Options {
        queued_control_count_limit: 1,
        ..Options::default()
    };
    both(Role::Server, options.clone(), |test| {
        server(test);
        let mut peer = Peer::new();
        test.feed(&frame::ping(false, [0; 8])).unwrap();
        let error = test
            .feed(&peer.headers(1, &[(":method", "GET")], true))
            .unwrap_err();
        assert_eq!(error.reason(), "too many control frames queued");
        String::new()
    });
    both(Role::Server, options, |test| {
        server(test);
        test.feed(&settings(&[])).unwrap();
        let error = test.feed(&settings(&[])).unwrap_err();
        assert_eq!(error.reason(), "too many control frames queued");
        String::new()
    });
}

#[test]
fn a_client_rejects_data_before_a_response() {
    both(Role::Client, Options::default(), |test| {
        client(test);
        let stream = test.connection.open(&get(), None, true).unwrap();
        test.take_output();
        test.feed(&data(1, b"early", false)).unwrap();
        let events = test.events();
        assert!(matches!(
            &events[..],
            [Event::Reset {
                code: ErrorCode::STREAM_CLOSED,
                reason: "DATA before HEADERS",
                ..
            }]
        ));
        assert!(!test.connection.is_idle() || test.connection.send_capacity(stream) == 0);
        format!("{events:?}")
    });
}

#[test]
fn a_smaller_table_applies_once_acknowledged() {
    let options = Options {
        header_table_size: 0,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        // The peer's block lacks the update the smaller table requires.
        let mut peer = Peer::new();
        let error = test.feed(&peer.headers(1, REQUEST, true)).unwrap_err();
        assert_eq!(error.code(), ErrorCode::COMPRESSION_ERROR);
        String::new()
    });
}

#[test]
fn the_lowest_goaway_counts() {
    both(Role::Client, Options::default(), |test| {
        client(test);
        let goaway = |last: u32| {
            let mut payload = last.to_be_bytes().to_vec();
            payload.extend(0u32.to_be_bytes());
            raw(FrameType::GOAWAY, Flags::NONE, 0, &payload)
        };
        test.connection.open(&get(), None, true).unwrap();
        test.connection.open(&get(), None, true).unwrap();
        test.feed(&goaway(3)).unwrap();
        test.feed(&goaway(5)).unwrap();
        test.feed(&goaway(1)).unwrap();
        let events = test.events();
        let resets = events
            .iter()
            .filter(|event| matches!(event, Event::Reset { .. }))
            .count();
        assert_eq!(resets, 1);
        format!("{events:?}")
    });
}

#[test]
fn responses_check_their_state_and_fields() {
    let mut test = Test::new(Role::Server, Options::default(), false);
    server(&mut test);
    let mut peer = Peer::new();
    let mut head = REQUEST.to_vec();
    head[0].1 = "HEAD";
    test.feed(&peer.headers(1, &head, true)).unwrap();
    test.feed(&peer.headers(3, REQUEST, true)).unwrap();
    let mut bad = ResponseMetadata::new(Status::OK);
    bad.fields.add("keep-alive", "1").unwrap();
    assert_eq!(
        test.connection.respond(S3, &bad, None, true),
        Err(SendError::Invalid("connection-specific field"))
    );
    // A response to HEAD declares a size and sends no data.
    test.connection
        .respond(S1, &ResponseMetadata::new(Status::OK), Some(10), false)
        .unwrap();
    assert_eq!(test.connection.send_capacity(S1), 0);
    test.connection
        .send_data_exact(S1, 0, true, |_, size| {
            assert_eq!(size, 0);
            true
        })
        .unwrap();
    let output = test.take_output();
    assert_eq!(peer.decode(&output[0].payload)[1].1, "10");
    assert_eq!(
        (output[1].kind, output[1].flags),
        (FrameType::DATA, Flags::END_STREAM)
    );
    // Once the connection fails, nothing is sent.
    assert!(test.feed(&data(9, b"x", false)).is_err());
    assert_eq!(
        test.connection
            .respond(S3, &ResponseMetadata::new(Status::OK), None, true),
        Err(SendError::Closed)
    );
    assert_eq!(test.connection.send_capacity(S3), 0);
}

#[test]
fn credit_below_half_a_window_waits() {
    both(Role::Server, Options::default(), |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        test.feed(&peer.headers(1, &refs(&head), false)).unwrap();
        test.feed(&data(1, &[0; 1000], false)).unwrap();
        test.connection.release(S1, 1000);
        assert!(test.take_output().is_empty());
        format!("{:?}", test.events())
    });
}

const CONNECT: &[(&str, &str)] = &[(":method", "CONNECT"), (":authority", "example.com:443")];

#[test]
fn a_server_switches_only_a_connect_and_only_with_a_2xx() {
    let options = Options {
        connect_protocol: true,
        ..Options::default()
    };
    let extended: &[(&str, &str)] = &[
        (":method", "CONNECT"),
        (":protocol", "websocket"),
        (":scheme", "https"),
        (":authority", "example.com"),
        (":path", "/chat"),
    ];
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        let mut bytes = peer.headers(1, REQUEST, false);
        bytes.extend(peer.headers(3, CONNECT, false));
        bytes.extend(peer.headers(5, extended, false));
        test.feed(&bytes).unwrap();
        test.events();
        let ok = ResponseMetadata::new(Status::OK);
        let refused = |reason| Err(SendError::Invalid(reason));
        // Only a CONNECT switches, and only with a 2xx, without a declared
        // length; each refusal leaves the stream to answer otherwise.
        assert_eq!(
            test.connection.switch(S1, &ok),
            refused("switch on a request other than CONNECT")
        );
        let not_found = ResponseMetadata::new(Status::NOT_FOUND);
        assert_eq!(
            test.connection.switch(S3, &not_found),
            refused("switch with a status other than 2xx")
        );
        let switching = ResponseMetadata::new(Status::SWITCHING_PROTOCOLS);
        assert_eq!(
            test.connection.switch(S3, &switching),
            refused("101 response")
        );
        let mut declared = ok.clone();
        declared.fields.add("content-length", "5").unwrap();
        assert_eq!(
            test.connection.switch(S3, &declared),
            refused("content-length on a switch")
        );
        assert!(test.take_output().is_empty());
        assert!(test.connection.is_awaiting_head(S3));
        // A 2xx switches a classic CONNECT, and its head neither ends the
        // stream nor declares a length, even when the metadata does.
        let mut sized = ok.clone();
        sized.content_length = Some(5);
        test.connection.switch(S3, &sized).unwrap();
        // A 101 accepting an extended CONNECT's protocol goes as a 200
        // (RFC 8441 §5).
        let mut accepted = switching.clone();
        accepted.protocol = Some(Protocol::new("websocket").unwrap());
        test.connection.switch(S5, &accepted).unwrap();
        let output = test.take_output();
        assert_eq!(output.len(), 2);
        for frame in &output {
            assert_eq!(frame.kind, FrameType::HEADERS);
            assert!(!frame.flags.contains(Flags::END_STREAM));
            assert_eq!(
                peer.decode(&frame.payload),
                [(":status".into(), "200".into())]
            );
        }
        assert!(!test.connection.is_awaiting_head(S3));
        assert!(test.connection.is_switched_open(S3));
        // The peer's END_STREAM leaves the stream open only for sending,
        // and no longer receiving.
        test.feed(&data(3, b"", true)).unwrap();
        assert!(test.take_output().is_empty());
        assert!(!test.connection.is_switched_open(S3));
        assert!(test.connection.is_sending(S3));
        // A switched stream is not switched again, and an unknown one is
        // closed.
        assert_eq!(test.connection.switch(S3, &ok), Err(SendError::Closed));
        assert_eq!(
            test.connection.switch(StreamId::new(7), &ok),
            Err(SendError::Closed)
        );
        assert!(!test.connection.is_switched_open(S1));
        format!("{:?}", test.events())
    });
}

#[test]
fn a_switched_stream_s_abandoned_input_returns_its_credit_and_awaits_its_end() {
    let options = Options {
        stream_window_size: 65_535,
        connection_window_size: 65_535,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        let mut bytes = peer.headers(1, CONNECT, false);
        bytes.extend(data(1, &[1; 10000], false));
        test.feed(&bytes).unwrap();
        test.events();
        test.connection
            .switch(S1, &ResponseMetadata::new(Status::OK))
            .unwrap();
        test.take_output();
        test.connection.release(S1, 10000);
        test.connection.abandon(S1);
        // The discarded data returns the stream's credit as well as the
        // connection's, once half of each window has been read.
        let mut bytes = data(1, &[2; 16000], false);
        bytes.extend(data(1, &[2; 16000], false));
        test.feed(&bytes).unwrap();
        assert!(test.events().is_empty());
        let output = test.take_output();
        let mut updates: Vec<_> = output
            .iter()
            .map(|frame| (frame.kind, frame.stream, frame.word()))
            .collect();
        updates.sort_by_key(|&(_, stream, _)| stream);
        assert_eq!(
            updates,
            [
                (FrameType::WINDOW_UPDATE, 0, 42000),
                (FrameType::WINDOW_UPDATE, 1, 42000)
            ]
        );
        // Ending the output does not reset the stream, which still awaits
        // its peer's end.
        test.connection
            .send_data_exact(S1, 0, true, |_, _| true)
            .unwrap();
        let output = test.take_output();
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].kind, FrameType::DATA);
        assert!(output[0].flags.contains(Flags::END_STREAM));
        assert!(test.connection.is_switched_open(S1));
        assert!(!test.connection.is_idle());
        // The peer's end closes it, without a reset.
        test.feed(&data(1, b"bye", true)).unwrap();
        assert!(test.take_output().is_empty());
        assert!(!test.connection.is_switched_open(S1));
        assert!(test.connection.is_idle());
        format!("{:?}", test.events())
    });
}

#[test]
fn abandoned_input_is_discarded_and_reset_once_the_response_is_complete() {
    let options = Options {
        connection_window_size: 65_535,
        ..Options::default()
    };
    both(Role::Server, options, |test| {
        server(test);
        let mut peer = Peer::new();
        let head = post(None);
        let mut bytes = peer.headers(1, &refs(&head), false);
        bytes.extend(data(1, &[1; 10000], false));
        bytes.extend(data(1, &[1; 10000], false));
        test.feed(&bytes).unwrap();
        let events = test.events();
        // Unread data's credit is returned, then the input abandoned: later
        // data returns connection credit but no stream credit.
        test.connection.release(S1, 20000);
        test.connection.abandon(S1);
        assert!(test.take_output().is_empty());
        let mut bytes = data(1, &[2; 10000], false);
        bytes.extend(data(1, &[2; 10000], false));
        test.feed(&bytes).unwrap();
        let output = test.take_output();
        assert_eq!(output.len(), 1);
        assert_eq!((output[0].stream, output[0].word()), (0, 40000));
        // An empty frame still counts as a glitch, and trailers are dropped.
        test.feed(&data(1, &[], false)).unwrap();
        let trailers = peer.headers(1, &[("x-checksum", "1")], true);
        test.feed(&trailers).unwrap();
        assert!(test.events().is_empty());
        // The request ended, so its response closes the stream without a reset.
        let response = ResponseMetadata::new(Status::OK);
        test.connection.respond(S1, &response, None, true).unwrap();
        let output = test.take_output();
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].kind, FrameType::HEADERS);
        assert!(test.connection.is_idle());
        // A second request, abandoned while its body is still arriving.
        test.feed(&peer.headers(3, &refs(&head), false)).unwrap();
        test.events();
        test.connection.abandon(S3);
        test.connection.respond(S3, &response, None, false).unwrap();
        test.connection
            .send_data_exact(S3, 4, true, |list, _| {
                list.extend(b"done");
                true
            })
            .unwrap();
        let output = test.take_output();
        assert_eq!(output.last().unwrap().kind, FrameType::RST_STREAM);
        assert_eq!(output.last().unwrap().code(), ErrorCode::NO_ERROR);
        assert!(test.connection.is_idle());
        // Abandoning after the response resets at once.
        test.feed(&peer.headers(5, &refs(&head), false)).unwrap();
        test.events();
        test.connection
            .respond(S5, &response, Some(0), true)
            .unwrap();
        test.take_output();
        test.connection.abandon(S5);
        let output = test.take_output();
        assert_eq!(
            (output[0].kind, output[0].stream),
            (FrameType::RST_STREAM, 5)
        );
        // Unknown and ended streams are left alone.
        test.connection.abandon(StreamId::new(7));
        test.feed(&peer.headers(7, REQUEST, true)).unwrap();
        test.events();
        test.connection.abandon(StreamId::new(7));
        assert!(test.take_output().is_empty());
        format!("{events:?}")
    });
}

#[test]
fn a_client_abandoning_a_response_cancels_it() {
    both(Role::Client, Options::default(), |test| {
        client(test);
        let mut peer = Peer::new();
        let id = test.connection.open(&get(), None, true).unwrap();
        test.take_output();
        test.feed(&peer.headers(1, &[(":status", "200")], false))
            .unwrap();
        test.events();
        test.connection.abandon(id);
        let output = test.take_output();
        assert_eq!(
            (output[0].kind, output[0].code()),
            (FrameType::RST_STREAM, ErrorCode::CANCEL)
        );
        assert!(test.connection.is_idle());
        String::new()
    });
}
