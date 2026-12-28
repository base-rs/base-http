// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;

const LIMIT: u32 = INITIAL_FRAME_SIZE_LIMIT;

fn frame(kind: FrameType, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let mut bytes = FrameHeader {
        payload_size: payload.len() as u32,
        kind,
        flags: Flags(flags),
        stream: StreamId::new(stream),
    }
    .encode()
    .to_vec();
    bytes.extend_from_slice(payload);
    bytes
}

// Decode a whole frame, checking that every shorter prefix decodes nothing
// and that bytes after the frame are left alone.
fn decoded(bytes: &[u8]) -> Result<Frame<'_>, ConnectionError> {
    for end in 0..bytes.len() {
        match decode(&bytes[..end], LIMIT) {
            Ok(None) => {}
            // A frame over the limit fails from its header alone.
            Err(error) if end >= HEADER_SIZE => return Err(error),
            other => panic!("prefix of {end} bytes decoded {other:?}"),
        }
    }
    let mut coalesced = bytes.to_vec();
    coalesced.extend_from_slice(&ping(false, [7; 8]));
    let (_, size) = decode(&coalesced, LIMIT)?.expect("a whole frame");
    assert_eq!(size, bytes.len());
    decode(bytes, LIMIT).map(|frame| frame.unwrap().0)
}

fn connection_error(bytes: &[u8]) -> (ErrorCode, &'static str) {
    let error = decoded(bytes).unwrap_err();
    (error.code(), error.reason())
}

#[test]
fn headers_round_trip_and_ignore_the_reserved_bit() {
    let header = FrameHeader {
        // The largest the 24-bit Length field expresses.
        payload_size: (1 << 24) - 1,
        kind: FrameType(0xfe),
        flags: Flags(0xff),
        stream: StreamId::MAX,
    };
    assert_eq!(FrameHeader::parse(&header.encode()), header);
    let mut bytes = header.encode();
    bytes[5] |= 0x80;
    assert_eq!(FrameHeader::parse(&bytes).stream, StreamId::MAX);
    assert_eq!(StreamId::new(u32::MAX), StreamId::MAX);
    assert!(StreamId::new(1).is_client_initiated());
    assert!(!StreamId::new(2).is_client_initiated());
    assert!(StreamId::ZERO.is_zero());
    assert_eq!(format!("{:?}", StreamId::new(3)), "StreamId(3)");
    assert_eq!(
        FrameHeader::data(StreamId::new(3), 7, false).encode(),
        [0, 0, 7, 0, 0, 0, 0, 0, 3]
    );
}

#[test]
fn types_and_flags_describe_themselves() {
    let names: Vec<_> = (0..=10)
        .map(|kind| format!("{:?}", FrameType(kind)))
        .collect();
    assert_eq!(
        names,
        [
            "DATA",
            "HEADERS",
            "PRIORITY",
            "RST_STREAM",
            "SETTINGS",
            "PUSH_PROMISE",
            "PING",
            "GOAWAY",
            "WINDOW_UPDATE",
            "CONTINUATION",
            "FrameType(0xa)"
        ]
    );
    assert_eq!(
        format!("{:?}", FrameType::PRIORITY_UPDATE),
        "PRIORITY_UPDATE"
    );
    assert!(Flags(0x25).contains(Flags::END_HEADERS.with(Flags::PRIORITY, true)));
    assert!(!Flags(0x5).contains(Flags::PADDED));
    assert_eq!(Flags::NONE.with(Flags::ACK, false), Flags::NONE);
}

#[test]
fn data_frames_report_their_data_and_flow_controlled_size() {
    let bytes = frame(FrameType::DATA, 0x1, 1, b"hello");
    assert_eq!(
        decoded(&bytes).unwrap(),
        Frame::Data(Data {
            stream: StreamId::new(1),
            end_stream: true,
            offset: 9,
            data: b"hello",
            flow_size: 5,
        })
    );
    // Padding counts towards flow control, and the data starts after the
    // padding length.
    let bytes = frame(FrameType::DATA, 0x8, 3, b"\x03hi\0\0\0");
    assert_eq!(
        decoded(&bytes).unwrap(),
        Frame::Data(Data {
            stream: StreamId::new(3),
            end_stream: false,
            offset: 10,
            data: b"hi",
            flow_size: 6,
        })
    );
    // Padding filling the rest of the payload leaves no data.
    let bytes = frame(FrameType::DATA, 0x8, 3, b"\x02\0\0");
    assert!(matches!(
        decoded(&bytes).unwrap(),
        Frame::Data(Data { data: b"", .. })
    ));
}

#[test]
fn padding_errors_are_connection_errors() {
    assert_eq!(
        connection_error(&frame(FrameType::DATA, 0x8, 1, b"\x03\0\0")),
        (ErrorCode::PROTOCOL_ERROR, "padding exceeds the payload")
    );
    assert_eq!(
        connection_error(&frame(FrameType::DATA, 0x8, 1, b"")),
        (
            ErrorCode::FRAME_SIZE_ERROR,
            "padded frame without its padding length"
        )
    );
    assert_eq!(
        connection_error(&frame(FrameType::HEADERS, 0x8, 1, b"\x02\0")),
        (ErrorCode::PROTOCOL_ERROR, "padding exceeds the payload")
    );
    assert_eq!(
        connection_error(&frame(FrameType::DATA, 0x0, 0, b"")),
        (ErrorCode::PROTOCOL_ERROR, "DATA on stream 0")
    );
}

#[test]
fn headers_frames_carry_their_fragment_and_priority() {
    let bytes = frame(FrameType::HEADERS, 0x4 | 0x1, 1, b"\x82");
    assert_eq!(
        decoded(&bytes).unwrap(),
        Frame::Headers(Headers {
            stream: StreamId::new(1),
            end_stream: true,
            end_headers: true,
            priority: None,
            fragment: b"\x82",
        })
    );
    let bytes = frame(
        FrameType::HEADERS,
        0x20 | 0x8,
        5,
        b"\x01\x80\0\0\x03\x10\x82\0",
    );
    assert_eq!(
        decoded(&bytes).unwrap(),
        Frame::Headers(Headers {
            stream: StreamId::new(5),
            end_stream: false,
            end_headers: false,
            priority: Some(Priority {
                exclusive: true,
                dependency: StreamId::new(3),
                weight: 0x10,
            }),
            fragment: b"\x82",
        })
    );
    assert_eq!(
        connection_error(&frame(FrameType::HEADERS, 0x20, 1, b"\0\0\0")),
        (
            ErrorCode::FRAME_SIZE_ERROR,
            "HEADERS too short for its priority"
        )
    );
    // Padding that leaves no room for the priority overlaps it.
    assert_eq!(
        connection_error(&frame(FrameType::HEADERS, 0x28, 1, b"\x02\0\0\0\0\0")),
        (
            ErrorCode::PROTOCOL_ERROR,
            "padding exceeds the HEADERS payload"
        )
    );
    assert_eq!(
        connection_error(&frame(FrameType::HEADERS, 0x4, 0, b"")),
        (ErrorCode::PROTOCOL_ERROR, "HEADERS on stream 0")
    );
}

#[test]
fn priority_frames_are_validated_with_their_scope() {
    let bytes = frame(FrameType::PRIORITY, 0, 3, b"\0\0\0\x01\xff");
    assert_eq!(
        decoded(&bytes).unwrap(),
        Frame::Priority {
            stream: StreamId::new(3),
            priority: Priority {
                exclusive: false,
                dependency: StreamId::new(1),
                weight: 0xff,
            },
        }
    );
    // A wrong length is the stream's error, so the frame is still consumed.
    for payload in [&b"\0\0\0\x01"[..], b"\0\0\0\x01\0\0"] {
        assert_eq!(
            decoded(&frame(FrameType::PRIORITY, 0, 3, payload)).unwrap(),
            Frame::MalformedPriority {
                stream: StreamId::new(3)
            }
        );
    }
    assert_eq!(
        connection_error(&frame(FrameType::PRIORITY, 0, 0, b"\0\0\0\x01\0")),
        (ErrorCode::PROTOCOL_ERROR, "PRIORITY on stream 0")
    );
}

#[test]
fn rst_stream_and_window_update_carry_one_word() {
    assert_eq!(
        decoded(&rst_stream(StreamId::new(7), ErrorCode::CANCEL)).unwrap(),
        Frame::RstStream {
            stream: StreamId::new(7),
            code: ErrorCode::CANCEL
        }
    );
    assert_eq!(
        connection_error(&frame(FrameType::RST_STREAM, 0, 1, b"\0\0\0")),
        (ErrorCode::FRAME_SIZE_ERROR, "RST_STREAM length is not 4")
    );
    assert_eq!(
        connection_error(&frame(FrameType::RST_STREAM, 0, 0, b"\0\0\0\0")),
        (ErrorCode::PROTOCOL_ERROR, "RST_STREAM on stream 0")
    );
    assert_eq!(
        decoded(&window_update(StreamId::ZERO, WINDOW_SIZE_LIMIT)).unwrap(),
        Frame::WindowUpdate {
            stream: StreamId::ZERO,
            increment: WINDOW_SIZE_LIMIT
        }
    );
    // The increment's reserved bit is ignored; zero is the receiver's to judge.
    assert_eq!(
        decoded(&frame(FrameType::WINDOW_UPDATE, 0, 1, b"\x80\0\0\0")).unwrap(),
        Frame::WindowUpdate {
            stream: StreamId::new(1),
            increment: 0
        }
    );
    assert_eq!(
        connection_error(&frame(FrameType::WINDOW_UPDATE, 0, 1, b"\0\0\0\0\0")),
        (ErrorCode::FRAME_SIZE_ERROR, "WINDOW_UPDATE length is not 4")
    );
}

#[test]
fn settings_frames_iterate_their_parameters() {
    let mut bytes = Setting::frame_header(2).to_vec();
    bytes.extend(
        Setting {
            id: SettingId::FRAME_SIZE_LIMIT,
            value: 1 << 20,
        }
        .encode(),
    );
    bytes.extend(
        Setting {
            id: SettingId(0xabcd),
            value: 7,
        }
        .encode(),
    );
    let Frame::Settings(settings) = decoded(&bytes).unwrap() else {
        panic!("settings");
    };
    assert_eq!(settings.len(), 2);
    assert_eq!(
        settings.collect::<Vec<_>>(),
        [
            Setting {
                id: SettingId::FRAME_SIZE_LIMIT,
                value: 1 << 20
            },
            Setting {
                id: SettingId(0xabcd),
                value: 7
            }
        ]
    );
    assert_eq!(
        format!("{settings:?}"),
        "[Setting { id: FRAME_SIZE_LIMIT, value: 1048576 }, Setting { id: SettingId(0xabcd), value: 7 }]"
    );
    assert_eq!(decoded(&settings_ack()).unwrap(), Frame::SettingsAck);
    assert_eq!(
        connection_error(&frame(FrameType::SETTINGS, 0x1, 0, &[0; 6])),
        (
            ErrorCode::FRAME_SIZE_ERROR,
            "SETTINGS acknowledgment with a payload"
        )
    );
    assert_eq!(
        connection_error(&frame(FrameType::SETTINGS, 0, 0, &[0; 5])),
        (
            ErrorCode::FRAME_SIZE_ERROR,
            "SETTINGS length is not a multiple of 6"
        )
    );
    assert_eq!(
        connection_error(&frame(FrameType::SETTINGS, 0, 1, b"")),
        (ErrorCode::PROTOCOL_ERROR, "SETTINGS on a stream")
    );
}

#[test]
fn push_promise_frames_carry_the_promised_stream() {
    let bytes = frame(
        FrameType::PUSH_PROMISE,
        0x4 | 0x8,
        1,
        b"\x01\0\0\0\x02\x82\0",
    );
    assert_eq!(
        decoded(&bytes).unwrap(),
        Frame::PushPromise {
            stream: StreamId::new(1),
            promised: StreamId::new(2),
            end_headers: true,
            fragment: b"\x82",
        }
    );
    assert_eq!(
        connection_error(&frame(FrameType::PUSH_PROMISE, 0, 1, b"\0\0\0")),
        (ErrorCode::FRAME_SIZE_ERROR, "PUSH_PROMISE too short")
    );
    assert_eq!(
        connection_error(&frame(FrameType::PUSH_PROMISE, 0x8, 1, b"\x01\0\0\0\x02")),
        (
            ErrorCode::PROTOCOL_ERROR,
            "padding exceeds the PUSH_PROMISE payload"
        )
    );
    assert_eq!(
        connection_error(&frame(FrameType::PUSH_PROMISE, 0x8, 1, b"\x09\0\0\0\x02")),
        (ErrorCode::PROTOCOL_ERROR, "padding exceeds the payload")
    );
    assert_eq!(
        connection_error(&frame(FrameType::PUSH_PROMISE, 0, 0, b"\0\0\0\x02")),
        (ErrorCode::PROTOCOL_ERROR, "PUSH_PROMISE on stream 0")
    );
}

#[test]
fn ping_and_goaway_belong_to_the_connection() {
    assert_eq!(
        decoded(&ping(true, *b"abcdefgh")).unwrap(),
        Frame::Ping {
            ack: true,
            data: *b"abcdefgh"
        }
    );
    assert_eq!(
        connection_error(&frame(FrameType::PING, 0, 0, &[0; 7])),
        (ErrorCode::FRAME_SIZE_ERROR, "PING length is not 8")
    );
    assert_eq!(
        connection_error(&frame(FrameType::PING, 0, 1, &[0; 8])),
        (ErrorCode::PROTOCOL_ERROR, "PING on a stream")
    );
    let mut bytes = goaway(StreamId::new(9), ErrorCode::ENHANCE_YOUR_CALM, 4).to_vec();
    bytes.extend_from_slice(b"calm");
    assert_eq!(
        decoded(&bytes).unwrap(),
        Frame::GoAway {
            last_stream: StreamId::new(9),
            code: ErrorCode::ENHANCE_YOUR_CALM,
            debug: b"calm"
        }
    );
    assert_eq!(
        connection_error(&frame(FrameType::GOAWAY, 0, 0, &[0; 7])),
        (ErrorCode::FRAME_SIZE_ERROR, "GOAWAY too short")
    );
    assert_eq!(
        connection_error(&frame(FrameType::GOAWAY, 0, 1, &[0; 8])),
        (ErrorCode::PROTOCOL_ERROR, "GOAWAY on a stream")
    );
}

#[test]
fn continuation_priority_update_and_unknown_frames() {
    assert_eq!(
        decoded(&frame(FrameType::CONTINUATION, 0x4, 1, b"\x82")).unwrap(),
        Frame::Continuation {
            stream: StreamId::new(1),
            end_headers: true,
            fragment: b"\x82"
        }
    );
    assert_eq!(
        connection_error(&frame(FrameType::CONTINUATION, 0, 0, b"")),
        (ErrorCode::PROTOCOL_ERROR, "CONTINUATION on stream 0")
    );
    assert_eq!(
        decoded(&frame(FrameType::PRIORITY_UPDATE, 0, 0, b"\0\0\0\x01u=1")).unwrap(),
        Frame::PriorityUpdate {
            prioritized: StreamId::new(1),
            value: b"u=1"
        }
    );
    assert_eq!(
        connection_error(&frame(FrameType::PRIORITY_UPDATE, 0, 0, b"\0\0\0")),
        (ErrorCode::FRAME_SIZE_ERROR, "PRIORITY_UPDATE too short")
    );
    assert_eq!(
        connection_error(&frame(FrameType::PRIORITY_UPDATE, 0, 0, b"\0\0\0\0")),
        (ErrorCode::PROTOCOL_ERROR, "PRIORITY_UPDATE for stream 0")
    );
    assert_eq!(
        connection_error(&frame(FrameType::PRIORITY_UPDATE, 0, 1, b"\0\0\0\x01")),
        (ErrorCode::PROTOCOL_ERROR, "PRIORITY_UPDATE on a stream")
    );
    assert_eq!(
        decoded(&frame(FrameType(0xfa), 0xff, 5, b"anything")).unwrap(),
        Frame::Unknown {
            kind: FrameType(0xfa),
            stream: StreamId::new(5)
        }
    );
}

#[test]
fn frames_over_the_limit_fail_from_their_header() {
    let header = FrameHeader {
        payload_size: LIMIT + 1,
        kind: FrameType::DATA,
        flags: Flags::NONE,
        stream: StreamId::new(1),
    };
    let error = decode(&header.encode(), LIMIT).unwrap_err();
    assert_eq!(error.code(), ErrorCode::FRAME_SIZE_ERROR);
    // At the limit, the frame waits for its payload.
    let header = FrameHeader {
        payload_size: LIMIT,
        ..header
    };
    assert_eq!(decode(&header.encode(), LIMIT), Ok(None));
}

#[test]
fn settings_are_validated_as_they_apply() {
    let mut settings = Settings::default();
    let apply = |settings: &mut Settings, id, value| {
        settings
            .apply(Setting { id, value })
            .map_err(|error| (error.code(), error.reason()))
    };
    for (id, value) in [
        (SettingId::HEADER_TABLE_SIZE, 0),
        (SettingId::ENABLE_PUSH, 0),
        (SettingId::CONCURRENT_STREAM_COUNT_LIMIT, 100),
        (SettingId::INITIAL_WINDOW_SIZE, WINDOW_SIZE_LIMIT),
        (SettingId::FRAME_SIZE_LIMIT, *FRAME_SIZE_LIMIT_RANGE.end()),
        (SettingId::HEADER_LIST_SIZE_LIMIT, 32_768),
        (SettingId::ENABLE_CONNECT_PROTOCOL, 1),
        (SettingId::NO_RFC7540_PRIORITIES, 1),
        (SettingId(0xff), u32::MAX),
    ] {
        apply(&mut settings, id, value).unwrap();
    }
    assert_eq!(
        settings,
        Settings {
            header_table_size: 0,
            enable_push: false,
            concurrent_stream_count_limit: Some(100),
            initial_window_size: WINDOW_SIZE_LIMIT,
            frame_size_limit: *FRAME_SIZE_LIMIT_RANGE.end(),
            header_list_size_limit: Some(32_768),
            enable_connect_protocol: true,
            no_rfc7540_priorities: true,
        }
    );
    let before = settings;
    for (id, value, error) in [
        (
            SettingId::ENABLE_PUSH,
            2,
            (
                ErrorCode::PROTOCOL_ERROR,
                "SETTINGS_ENABLE_PUSH is not 0 or 1",
            ),
        ),
        (
            SettingId::INITIAL_WINDOW_SIZE,
            WINDOW_SIZE_LIMIT + 1,
            (
                ErrorCode::FLOW_CONTROL_ERROR,
                "SETTINGS_INITIAL_WINDOW_SIZE above 2^31-1",
            ),
        ),
        (
            SettingId::FRAME_SIZE_LIMIT,
            FRAME_SIZE_LIMIT_RANGE.start() - 1,
            (
                ErrorCode::PROTOCOL_ERROR,
                "SETTINGS_MAX_FRAME_SIZE out of range",
            ),
        ),
        (
            SettingId::FRAME_SIZE_LIMIT,
            FRAME_SIZE_LIMIT_RANGE.end() + 1,
            (
                ErrorCode::PROTOCOL_ERROR,
                "SETTINGS_MAX_FRAME_SIZE out of range",
            ),
        ),
        (
            SettingId::ENABLE_CONNECT_PROTOCOL,
            2,
            (
                ErrorCode::PROTOCOL_ERROR,
                "SETTINGS_ENABLE_CONNECT_PROTOCOL is not 0 or 1",
            ),
        ),
        (
            SettingId::ENABLE_CONNECT_PROTOCOL,
            0,
            (
                ErrorCode::PROTOCOL_ERROR,
                "SETTINGS_ENABLE_CONNECT_PROTOCOL withdrawn",
            ),
        ),
        (
            SettingId::NO_RFC7540_PRIORITIES,
            2,
            (
                ErrorCode::PROTOCOL_ERROR,
                "SETTINGS_NO_RFC7540_PRIORITIES is not 0 or 1",
            ),
        ),
    ] {
        assert_eq!(
            apply(&mut settings, id, value),
            Err(error),
            "{id:?} {value}"
        );
    }
    assert_eq!(settings, before);
    // Extended CONNECT may be enabled again, and disabled before it was enabled.
    apply(&mut settings, SettingId::ENABLE_CONNECT_PROTOCOL, 1).unwrap();
    let mut initial = Settings::INITIAL;
    apply(&mut initial, SettingId::ENABLE_CONNECT_PROTOCOL, 0).unwrap();
}

#[test]
fn settings_changes_list_what_differs() {
    assert_eq!(Settings::INITIAL.changes(&Settings::INITIAL).count(), 0);
    let changed = Settings {
        header_table_size: 0,
        enable_push: false,
        concurrent_stream_count_limit: Some(100),
        initial_window_size: 1 << 20,
        frame_size_limit: 1 << 15,
        header_list_size_limit: Some(32_768),
        enable_connect_protocol: true,
        no_rfc7540_priorities: true,
    };
    let ids: Vec<_> = changed
        .changes(&Settings::INITIAL)
        .map(|setting| (setting.id.0, setting.value))
        .collect();
    assert_eq!(
        ids,
        [
            (1, 0),
            (2, 0),
            (3, 100),
            (4, 1 << 20),
            (5, 1 << 15),
            (6, 32_768),
            (8, 1),
            (9, 1)
        ]
    );
    // An unlimited value cannot be sent.
    assert_eq!(Settings::INITIAL.changes(&changed).count(), 6);
    let names: Vec<_> = (1..=9).map(|id| format!("{:?}", SettingId(id))).collect();
    assert_eq!(
        names,
        [
            "HEADER_TABLE_SIZE",
            "ENABLE_PUSH",
            "CONCURRENT_STREAM_COUNT_LIMIT",
            "INITIAL_WINDOW_SIZE",
            "FRAME_SIZE_LIMIT",
            "HEADER_LIST_SIZE_LIMIT",
            "SettingId(0x7)",
            "ENABLE_CONNECT_PROTOCOL",
            "NO_RFC7540_PRIORITIES"
        ]
    );
}

#[test]
fn error_codes_and_errors_describe_themselves() {
    assert_eq!(
        ErrorCode::HTTP_1_1_REQUIRED.to_string(),
        "HTTP_1_1_REQUIRED"
    );
    assert_eq!(format!("{:?}", ErrorCode::NO_ERROR), "NO_ERROR");
    assert_eq!(ErrorCode(0xe).name(), None);
    assert_eq!(ErrorCode(0xe).to_string(), "0xe");
    let error = ConnectionError::protocol("bad");
    assert_eq!(
        error.to_string(),
        "HTTP/2 connection error PROTOCOL_ERROR: bad"
    );
}
