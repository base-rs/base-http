// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The `wire` codec: every rule of RFC 6455's framing that the decoder enforces,
//! at every split of its input between chunks, and the encoder's output.
use super::support::{BINARY, CLOSE, CONTINUATION, FIN, PING, PONG, TEXT, raw};
use base_http_websocket::wire::{
    CONTROL_PAYLOAD_SIZE_LIMIT, CloseCode, ClosePayload, ControlKind, Data, Decoder, Encoder,
    Event, Message, MessageKind, Payload, ProtocolError, Role, apply_mask, mask_into,
};

const KEY: [u8; 4] = [0x37, 0xfa, 0x21, 0x3d];

// A frame as the peer of `role` sends it: masked by a client, to a server.
fn sent_to(role: Role, first: u8, payload: &[u8]) -> Vec<u8> {
    raw(first, payload, (role == Role::Server).then_some(KEY))
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Got {
    Text(String),
    Binary(Vec<u8>),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close(Option<(u16, String)>),
}

fn close(close: Option<base_http_websocket::wire::CloseFrame<'_>>) -> Got {
    Got::Close(close.map(|close| (close.code.get(), close.reason.to_string())))
}

// Decode `chunks` piece by piece, joining pieces into messages.
fn by_events(role: Role, chunks: &[Vec<u8>]) -> Result<Vec<Got>, ProtocolError> {
    let mut decoder = Decoder::new(role);
    let mut got = Vec::new();
    let (mut text, mut bytes) = (String::new(), Vec::new());
    for chunk in chunks {
        decoder.input().extend(&chunk.clone());
        while let Some(event) = decoder.next_event()? {
            match event {
                Event::Data(data) => {
                    match data.payload {
                        Payload::Text(piece) => text.push_str(piece),
                        Payload::Binary(piece) => bytes.extend_from_slice(piece),
                        Payload::UncheckedText(_) => unreachable!("text is checked"),
                    }
                    if data.message_end {
                        got.push(match data.payload.kind() {
                            MessageKind::Text => Got::Text(std::mem::take(&mut text)),
                            MessageKind::Binary => Got::Binary(std::mem::take(&mut bytes)),
                        });
                    }
                }
                Event::Ping(payload) => got.push(Got::Ping(payload.to_vec())),
                Event::Pong(payload) => got.push(Got::Pong(payload.to_vec())),
                Event::Close(frame) => got.push(close(frame)),
            }
        }
        assert!(decoder.needs_input() || decoder.is_closed());
    }
    Ok(got)
}

// Decode `chunks` message by message.
fn by_messages(role: Role, chunks: &[Vec<u8>]) -> Result<Vec<Got>, ProtocolError> {
    let mut decoder = Decoder::new(role);
    let mut got = Vec::new();
    for chunk in chunks {
        decoder.input().extend(&chunk.clone());
        while let Some(message) = decoder.next_message()? {
            got.push(match message {
                Message::Text(text) => Got::Text(text.to_string()),
                Message::Binary(bytes) => Got::Binary(bytes.to_vec()),
                Message::UncheckedText(_) => unreachable!("text is checked"),
                Message::Ping(payload) => Got::Ping(payload.to_vec()),
                Message::Pong(payload) => Got::Pong(payload.to_vec()),
                Message::Close(frame) => close(frame),
            });
        }
    }
    Ok(got)
}

fn both(role: Role, chunks: &[Vec<u8>]) -> Result<Vec<Got>, ProtocolError> {
    let events = by_events(role, chunks);
    let messages = by_messages(role, chunks);
    assert_eq!(events, messages, "events and messages disagree");
    events
}

// The protocol error decoding `bytes` reports, both ways, whole and a byte at a time.
fn error(role: Role, bytes: &[u8]) -> ProtocolError {
    let whole = both(role, &[bytes.to_vec()]).unwrap_err();
    let split: Vec<Vec<u8>> = bytes.iter().map(|byte| vec![*byte]).collect();
    assert_eq!(both(role, &split).unwrap_err(), whole);
    whole
}

// A stream of every kind of frame, as the peer of `role` sends it, and the
// messages it holds.
fn conversation(role: Role) -> (Vec<u8>, Vec<Got>) {
    let euro = "€".as_bytes();
    let mut stream = Vec::new();
    // Text in three fragments, a character split between the first two and a
    // ping between them.
    stream.extend(sent_to(role, TEXT, &[b'a', euro[0]]));
    stream.extend(sent_to(role, FIN | PING, b"are you there"));
    stream.extend(sent_to(role, CONTINUATION, &[euro[1], euro[2], b'b']));
    stream.extend(sent_to(role, FIN | CONTINUATION, "ü".as_bytes()));
    // A binary message needing a 16-bit length.
    let large: Vec<u8> = (0..300).map(|index| index as u8).collect();
    stream.extend(sent_to(role, FIN | BINARY, &large));
    // Empty messages and controls.
    stream.extend(sent_to(role, FIN | TEXT, b""));
    stream.extend(sent_to(role, FIN | BINARY, b""));
    stream.extend(sent_to(role, FIN | PONG, b""));
    stream.extend(sent_to(role, FIN | PONG, b"still here"));
    stream.extend(sent_to(role, FIN | PING, b""));
    stream.extend(sent_to(role, FIN | TEXT, "😀 ok".as_bytes()));
    stream.extend(sent_to(role, FIN | CLOSE, b"\x03\xe8bye"));
    // Ignored after the close.
    stream.extend(sent_to(role, FIN | TEXT, b"late"));
    let expected = vec![
        Got::Ping(b"are you there".to_vec()),
        Got::Text("a€bü".to_owned()),
        Got::Binary(large),
        Got::Text(String::new()),
        Got::Binary(Vec::new()),
        Got::Pong(Vec::new()),
        Got::Pong(b"still here".to_vec()),
        Got::Ping(Vec::new()),
        Got::Text("😀 ok".to_owned()),
        Got::Close(Some((1000, "bye".to_owned()))),
    ];
    (stream, expected)
}

#[test]
fn every_split_of_the_input_decodes_the_same() {
    for role in [Role::Server, Role::Client] {
        let (stream, expected) = conversation(role);
        assert_eq!(both(role, std::slice::from_ref(&stream)).unwrap(), expected);
        for split in 0..=stream.len() {
            let chunks = [stream[..split].to_vec(), stream[split..].to_vec()];
            assert_eq!(both(role, &chunks).unwrap(), expected, "split at {split}");
        }
        let bytes: Vec<Vec<u8>> = stream.iter().map(|byte| vec![*byte]).collect();
        assert_eq!(both(role, &bytes).unwrap(), expected);
        // Uneven chunk sizes.
        let mut chunks = Vec::new();
        let (mut start, mut size) = (0, 1);
        while start < stream.len() {
            let end = (start + size).min(stream.len());
            chunks.push(stream[start..end].to_vec());
            start = end;
            size = size * 7 % 23 + 1;
        }
        assert_eq!(both(role, &chunks).unwrap(), expected);
    }
}

#[test]
fn a_header_with_a_64_bit_length_decodes_at_every_split() {
    let payload = vec![7; 0x1_0001];
    let frame = raw(FIN | BINARY, &payload, Some(KEY));
    assert_eq!(&frame[1..10], &[0xff, 0, 0, 0, 0, 0, 1, 0, 1]);
    for split in 0..=14 {
        let chunks = [frame[..split].to_vec(), frame[split..].to_vec()];
        assert_eq!(
            both(Role::Server, &chunks).unwrap(),
            [Got::Binary(payload.clone())]
        );
    }
}

#[test]
fn a_message_in_one_frame_is_borrowed_where_it_arrived() {
    let mut decoder = Decoder::new(Role::Server);
    let frame = raw(FIN | BINARY, b"hello", Some(KEY));
    // Read into the input, as a session reads its body.
    let mut input = decoder.input();
    let spare = input.spare_up_to(frame.len());
    spare.copy_from_slice(&frame);
    let range = spare.as_ptr_range();
    input.filled(frame.len());
    assert!(decoder.decode_message().unwrap());
    let Some(Message::Binary(bytes)) = decoder.message() else {
        panic!("a binary message");
    };
    assert_eq!(bytes, b"hello");
    // After its header, unmasked in place.
    assert_eq!(bytes.as_ptr(), range.start.wrapping_add(frame.len() - 5));
    // Found until the next call to decode.
    assert_eq!(decoder.message(), Some(Message::Binary(b"hello".into())));
    assert!(!decoder.decode_message().unwrap());
    assert_eq!((decoder.message(), decoder.event()), (None, None));
    assert!(decoder.needs_input());
}

#[test]
fn text_is_checked_as_each_piece_arrives() {
    // Invalid text in a first fragment fails before the message ends.
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&raw(TEXT, b"ok\xff", None));
    let failure = decoder.next_event().unwrap_err();
    assert_eq!(failure.code(), CloseCode::INVALID_DATA);
    // And every call after reports it again, ignoring further input.
    assert_eq!(decoder.next_event().unwrap_err(), failure);
    assert_eq!(decoder.next_message().unwrap_err(), failure);
    decoder.input().extend(&raw(FIN | CONTINUATION, b"!", None));
    assert_eq!(decoder.next_event().unwrap_err(), failure);
    // A character no continuation can complete fails at once, mid-frame.
    let mut decoder = Decoder::new(Role::Client);
    let frame = raw(FIN | TEXT, b"a\xe0\x80bcd", None);
    decoder.input().extend(&frame[..5]);
    assert_eq!(
        decoder.next_event().unwrap_err().code(),
        CloseCode::INVALID_DATA
    );
}

#[test]
fn text_ending_within_a_character_fails() {
    for role in [Role::Server, Role::Client] {
        // The message ends within a character.
        let code = error(role, &sent_to(role, FIN | TEXT, b"a\xe2\x82")).code();
        assert_eq!(code, CloseCode::INVALID_DATA);
        // The last fragment ends within the character the first began.
        let mut bytes = sent_to(role, TEXT, b"\xe2");
        bytes.extend(sent_to(role, FIN | CONTINUATION, b"\x82"));
        assert_eq!(error(role, &bytes).code(), CloseCode::INVALID_DATA);
        // A character begun validly that does not continue validly.
        let mut bytes = sent_to(role, TEXT, b"\xf0");
        bytes.extend(sent_to(role, FIN | CONTINUATION, b"\x80\x80\x80"));
        assert_eq!(error(role, &bytes).code(), CloseCode::INVALID_DATA);
        let mut bytes = sent_to(role, TEXT, b"\xf0");
        bytes.extend(sent_to(role, FIN | CONTINUATION, b"\x80"));
        assert_eq!(error(role, &bytes).code(), CloseCode::INVALID_DATA);
    }
}

#[test]
fn a_character_can_span_three_frames() {
    let mut bytes = raw(TEXT, b"a\xe2", None);
    bytes.extend(raw(CONTINUATION, b"\x82", None));
    bytes.extend(raw(CONTINUATION, b"", None));
    bytes.extend(raw(FIN | CONTINUATION, b"\xac", None));
    assert_eq!(
        both(Role::Client, &[bytes]).unwrap(),
        [Got::Text("a€".to_owned())]
    );
}

#[test]
fn frames_breaking_the_rules_fail_with_1002() {
    let protocol = |role: Role, bytes: &[u8]| {
        assert_eq!(
            error(role, bytes).code(),
            CloseCode::PROTOCOL_ERROR,
            "{bytes:?}"
        );
    };
    // Reserved bits without an extension.
    for bits in [0x40, 0x20, 0x10] {
        protocol(Role::Client, &raw(FIN | bits | TEXT, b"a", None));
    }
    // Reserved opcodes.
    for opcode in (3..=7).chain(0xb..=0xf) {
        protocol(Role::Client, &raw(FIN | opcode, b"", None));
    }
    // Control frames fragmented or too long.
    protocol(Role::Client, &raw(PING, b"", None));
    protocol(Role::Client, &raw(FIN | PONG, &[0; 126], None));
    // A 64-bit length with its top bit set.
    protocol(
        Role::Client,
        &[FIN | BINARY, 127, 0x80, 0, 0, 0, 0, 0, 0, 1],
    );
    // Masking the wrong way for the receiver.
    protocol(Role::Server, &raw(FIN | TEXT, b"a", None));
    protocol(Role::Client, &raw(FIN | TEXT, b"a", Some(KEY)));
    // A continuation with no message, and a message within another.
    protocol(Role::Client, &raw(FIN | CONTINUATION, b"a", None));
    let mut bytes = raw(TEXT, b"a", None);
    bytes.extend(raw(FIN | BINARY, b"b", None));
    protocol(Role::Client, &bytes);
    // A close payload of one byte, or with a code not allowed on the wire.
    protocol(Role::Client, &raw(FIN | CLOSE, b"\x03", None));
    for code in [0u16, 999, 1004, 1005, 1006, 1015, 1016, 2999, 5000, 65535] {
        protocol(Role::Client, &raw(FIN | CLOSE, &code.to_be_bytes(), None));
    }
}

#[test]
fn close_frames_carry_any_code_allowed_on_the_wire() {
    for code in (1000u16..=1003).chain(1007..=1014).chain([3000, 4999]) {
        let got = both(Role::Client, &[raw(FIN | CLOSE, &code.to_be_bytes(), None)]);
        assert_eq!(got.unwrap(), [Got::Close(Some((code, String::new())))]);
    }
    let got = both(Role::Client, &[raw(FIN | CLOSE, b"", None)]);
    assert_eq!(got.unwrap(), [Got::Close(None)]);
    // Split between chunks too.
    let got = both(Role::Client, &[vec![FIN | CLOSE], vec![0]]);
    assert_eq!(got.unwrap(), [Got::Close(None)]);
    // A reason that is not UTF-8 fails with 1007.
    let code = error(Role::Client, &raw(FIN | CLOSE, b"\x03\xe8\xff", None)).code();
    assert_eq!(code, CloseCode::INVALID_DATA);
}

#[test]
fn nothing_is_read_after_the_close_frame() {
    let mut decoder = Decoder::new(Role::Client);
    let mut bytes = raw(FIN | CLOSE, b"", None);
    bytes.extend(raw(FIN | TEXT, b"late", None));
    decoder.input().extend(&bytes);
    assert_eq!(decoder.next_event().unwrap(), Some(Event::Close(None)));
    assert!(decoder.is_closed());
    assert_eq!(decoder.next_event().unwrap(), None);
    assert_eq!(decoder.next_message().unwrap(), None);
    // Input after the close is ignored, though the last was not read.
    decoder.input().extend(&raw(FIN | TEXT, b"later", None));
    assert_eq!(decoder.next_event().unwrap(), None);
}

#[test]
fn adding_input_before_reading_the_last_loses_nothing() {
    let mut decoder = Decoder::new(Role::Client);
    let mut bytes = raw(FIN | TEXT, b"one", None);
    bytes.extend(raw(FIN | TEXT, b"two", None));
    decoder.input().extend(&bytes);
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Text("one".into()))
    );
    assert!(!decoder.needs_input());
    decoder.input().extend(&raw(FIN | TEXT, b"three", None));
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Text("two".into()))
    );
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Text("three".into()))
    );
    assert_eq!(decoder.next_message().unwrap(), None);
    assert!(decoder.needs_input());
}

#[test]
fn messages_over_the_limit_fail_with_1009() {
    let decoder = || Decoder::new(Role::Client).with_message_size_limit(10);
    // One frame announcing more than the limit fails at its header.
    let mut one = decoder();
    assert_eq!(one.message_size_limit(), 10);
    one.input().extend(&raw(FIN | BINARY, &[0; 11], None)[..2]);
    let failure = one.next_message().unwrap_err();
    assert_eq!(failure.code(), CloseCode::MESSAGE_TOO_BIG);
    assert_eq!(one.next_message().unwrap_err(), failure);
    // So do fragments that together exceed it.
    let mut fragments = decoder();
    fragments.input().extend(&raw(BINARY, &[0; 6], None));
    assert_eq!(fragments.next_message().unwrap(), None);
    fragments
        .input()
        .extend(&raw(FIN | CONTINUATION, &[0; 5], None)[..2]);
    assert_eq!(
        fragments.next_message().unwrap_err().code(),
        CloseCode::MESSAGE_TOO_BIG
    );
    // A message at the limit is accepted, and pieces are not limited.
    let mut exact = decoder();
    exact.input().extend(&raw(FIN | TEXT, &[b'a'; 10], None));
    assert_eq!(
        exact.next_message().unwrap(),
        Some(Message::Text("aaaaaaaaaa".into()))
    );
    let mut pieces = decoder();
    pieces.input().extend(&raw(FIN | BINARY, &[0; 11], None));
    assert!(pieces.next_event().unwrap().is_some());
    // A frame begun as pieces is limited when assembled.
    let mut mixed = decoder();
    let frame = raw(FIN | BINARY, &[0; 13], None);
    mixed.input().extend(&frame[..4]);
    assert!(mixed.next_event().unwrap().is_some());
    mixed.input().extend(&frame[4..]);
    assert_eq!(
        mixed.next_message().unwrap_err().code(),
        CloseCode::MESSAGE_TOO_BIG
    );
}

#[test]
fn assembled_messages_reuse_their_buffer() {
    let mut decoder = Decoder::new(Role::Client);
    for round in 0..3 {
        let text = format!("round {round}");
        let (first, second) = text.as_bytes().split_at(3);
        let mut bytes = raw(TEXT, first, None);
        bytes.extend(raw(FIN | CONTINUATION, second, None));
        bytes.extend(raw(BINARY, &[round; 3], None));
        bytes.extend(raw(FIN | CONTINUATION, &[round; 2], None));
        decoder.input().extend(&bytes);
        assert_eq!(
            decoder.next_message().unwrap(),
            Some(Message::Text(text.as_str().into()))
        );
        assert_eq!(
            decoder.next_message().unwrap(),
            Some(Message::Binary((&[round; 5]).into()))
        );
        assert_eq!(decoder.next_message().unwrap(), None);
    }
}

#[test]
fn the_rest_of_a_message_begun_as_pieces_is_assembled() {
    let mut decoder = Decoder::new(Role::Client);
    let mut bytes = raw(TEXT, b"one ", None);
    bytes.extend(raw(FIN | CONTINUATION, b"two", None));
    decoder.input().extend(&bytes);
    let Some(Event::Data(Data { payload, .. })) = decoder.next_event().unwrap() else {
        panic!("a piece");
    };
    assert_eq!(payload, Payload::Text("one "));
    assert_eq!(payload.as_bytes(), b"one ");
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Text("two".into()))
    );
}

#[test]
fn the_decoder_describes_itself() {
    let decoder = Decoder::new(Role::Server);
    assert_eq!(decoder.role(), Role::Server);
    assert_eq!(
        format!("{decoder:?}"),
        "Decoder { role: Server, message_size_limit: 16777216, validates_text: true, closed: false, failed: None, .. }"
    );
}

#[test]
fn masking_matches_its_definition_at_every_offset() {
    for length in 0..100 {
        for offset in 0..8 {
            let data: Vec<u8> = (0..length).map(|index| index as u8).collect();
            let mut masked = data.clone();
            apply_mask(&mut masked, KEY, offset);
            for (index, byte) in masked.iter().enumerate() {
                assert_eq!(*byte, data[index] ^ KEY[(offset + index) % 4]);
            }
        }
    }
}

#[test]
fn masking_matches_its_definition_from_every_alignment() {
    // Long data is masked in blocks from a 32-byte boundary, after the bytes
    // before it; short data from where it starts.
    // Under Miri, which interprets every byte, fewer starts and lengths.
    let data: Vec<u8> = (0..3100).map(|index| index as u8).collect();
    let starts = if cfg!(miri) { 0..33 } else { 0..64 };
    let lengths: &[usize] = if cfg!(miri) {
        &[33, 2047, 2048, 2083]
    } else {
        &[31, 32, 33, 65, 236, 2047, 2048, 2049, 2083, 3000]
    };
    for start in starts {
        for &length in lengths {
            for offset in 0..4 {
                let mut masked = data.clone();
                apply_mask(&mut masked[start..start + length], KEY, offset);
                for (index, byte) in masked.iter().enumerate() {
                    let expected = if (start..start + length).contains(&index) {
                        data[index] ^ KEY[(offset + index - start) % 4]
                    } else {
                        data[index]
                    };
                    assert_eq!(*byte, expected);
                }
            }
        }
    }
}

#[test]
fn headers_use_the_shortest_length() {
    let mut server = Encoder::new(Role::Server);
    assert_eq!(server.role(), Role::Server);
    for (length, expected) in [
        (0, vec![0x82, 0]),
        (125, vec![0x82, 125]),
        (126, vec![0x82, 126, 0, 126]),
        (0xffff, vec![0x82, 126, 0xff, 0xff]),
        (0x1_0000, vec![0x82, 127, 0, 0, 0, 0, 0, 1, 0, 0]),
    ] {
        let header = server.data(MessageKind::Binary, true, length, None);
        assert_eq!(header.as_ref(), expected);
    }
    let mut client = Encoder::new(Role::Client);
    let header = client.data(MessageKind::Text, true, 3, Some(KEY));
    assert_eq!(header.as_ref(), [0x81, 0x83, 0x37, 0xfa, 0x21, 0x3d]);
    assert_eq!(header.as_ref().to_vec(), header.as_ref());
    assert_eq!(
        format!("{header:?}"),
        "FrameHeader([129, 131, 55, 250, 33, 61])"
    );
}

#[test]
fn fragments_continue_their_message() {
    let mut encoder = Encoder::new(Role::Server);
    let first = encoder.data(MessageKind::Text, false, 1, None);
    assert!(encoder.is_in_message());
    // Control frames may come between fragments.
    let ping = encoder.control(ControlKind::Ping, 0, None);
    let middle = encoder.data(MessageKind::Text, false, 1, None);
    let last = encoder.data(MessageKind::Text, true, 1, None);
    assert!(!encoder.is_in_message());
    assert_eq!(first.as_ref()[0], TEXT);
    assert_eq!(ping.as_ref()[0], FIN | PING);
    assert_eq!(middle.as_ref()[0], CONTINUATION);
    assert_eq!(last.as_ref()[0], FIN | CONTINUATION);
    let close = encoder.control(ControlKind::Close, 2, None);
    let pong = encoder.control(ControlKind::Pong, CONTROL_PAYLOAD_SIZE_LIMIT, None);
    assert_eq!(close.as_ref(), [FIN | CLOSE, 2]);
    assert_eq!(pong.as_ref(), [FIN | PONG, 125]);
}

#[test]
fn what_a_client_encodes_a_server_decodes() {
    let mut encoder = Encoder::new(Role::Client);
    let mut stream = Vec::new();
    let mut frame = |header: base_http_websocket::wire::FrameHeader, payload: &[u8], key| {
        stream.extend_from_slice(header.as_ref());
        let mut payload = payload.to_vec();
        apply_mask(&mut payload, key, 0);
        stream.extend(payload);
    };
    let keys = [[1, 2, 3, 4], [5, 6, 7, 8], [9, 10, 11, 12]];
    frame(
        encoder.data(MessageKind::Binary, false, 2, Some(keys[0])),
        b"ab",
        keys[0],
    );
    let mut close = ClosePayload::new(CloseCode::GOING_AWAY, "shutting down");
    let length = close.as_ref().len();
    frame(
        encoder.data(MessageKind::Binary, true, 1, Some(keys[1])),
        b"c",
        keys[1],
    );
    // A close payload is masked in place.
    let header = encoder.control(ControlKind::Close, length, Some(keys[2]));
    stream.extend_from_slice(header.as_ref());
    apply_mask(close.as_mut(), keys[2], 0);
    stream.extend_from_slice(close.as_ref());
    assert_eq!(
        both(Role::Server, &[stream]).unwrap(),
        [
            Got::Binary(b"abc".to_vec()),
            Got::Close(Some((1001, "shutting down".to_owned())))
        ]
    );
}

#[test]
#[should_panic(expected = "a message of the other kind is unfinished")]
fn a_message_cannot_begin_within_another() {
    let mut encoder = Encoder::new(Role::Server);
    encoder.data(MessageKind::Text, false, 1, None);
    encoder.data(MessageKind::Binary, true, 1, None);
}

#[test]
#[should_panic(expected = "a control frame's payload is at most 125 bytes")]
fn a_control_frame_cannot_be_long() {
    Encoder::new(Role::Server).control(ControlKind::Ping, 126, None);
}

#[test]
#[should_panic(expected = "a client masks every frame and a server none")]
fn a_server_does_not_mask() {
    Encoder::new(Role::Server).control(ControlKind::Ping, 0, Some(KEY));
}

#[test]
#[should_panic(expected = "a client masks every frame and a server none")]
fn a_client_masks() {
    Encoder::new(Role::Client).data(MessageKind::Text, true, 0, None);
}

#[test]
fn close_payloads_cut_long_reasons_at_a_character() {
    let payload = ClosePayload::new(CloseCode::NORMAL, "bye");
    assert_eq!(payload.as_ref(), b"\x03\xe8bye");
    assert_eq!(
        format!("{payload:?}"),
        "ClosePayload([3, 232, 98, 121, 101])"
    );
    let reason = format!("{}€", "a".repeat(122));
    let payload = ClosePayload::new(CloseCode::new(4000), &reason);
    assert_eq!(payload.as_ref().len(), 2 + 122);
    assert_eq!(ClosePayload::REASON_LENGTH_LIMIT, 123);
}

#[test]
#[should_panic(expected = "close code 1005 cannot be sent")]
fn a_close_code_reserved_for_no_code_cannot_be_sent() {
    ClosePayload::new(CloseCode::new(1005), "");
}

#[test]
fn close_codes_and_errors_describe_themselves() {
    assert_eq!(
        format!("{:?}", CloseCode::MESSAGE_TOO_BIG),
        "CloseCode(1009)"
    );
    assert_eq!(CloseCode::MESSAGE_TOO_BIG.to_string(), "1009");
    let codes = [
        CloseCode::NORMAL,
        CloseCode::GOING_AWAY,
        CloseCode::PROTOCOL_ERROR,
        CloseCode::UNSUPPORTED_DATA,
        CloseCode::INVALID_DATA,
        CloseCode::POLICY_VIOLATION,
        CloseCode::MESSAGE_TOO_BIG,
        CloseCode::MANDATORY_EXTENSION,
        CloseCode::INTERNAL_ERROR,
        CloseCode::SERVICE_RESTART,
        CloseCode::TRY_AGAIN_LATER,
        CloseCode::BAD_GATEWAY,
    ];
    assert!(codes.iter().all(|code| code.is_valid()));
    let failure = error(Role::Client, &raw(FIN | CONTINUATION, b"", None));
    assert_eq!(
        failure.reason(),
        "continuation without a message in progress"
    );
    assert_eq!(
        failure.to_string(),
        "continuation without a message in progress (1002)"
    );
    let source: &dyn std::error::Error = &failure;
    assert!(source.source().is_none());
}

#[test]
fn reading_pieces_while_a_message_is_assembled_hands_out_what_was_assembled() {
    for (opcode, first, rest, kind) in [
        (TEXT, &b"stale-"[..], &b"end"[..], MessageKind::Text),
        (BINARY, &b"\x01\x02"[..], &b"\x03"[..], MessageKind::Binary),
    ] {
        let mut decoder = Decoder::new(Role::Client);
        let mut bytes = raw(opcode, first, None);
        bytes.extend(raw(FIN | CONTINUATION, rest, None)[..2].to_vec());
        decoder.input().extend(&bytes);
        // The message is assembled as far as the chunk goes.
        assert_eq!(decoder.next_message().unwrap(), None);
        let Some(Event::Data(data)) = decoder.next_event().unwrap() else {
            panic!("the assembled piece");
        };
        assert_eq!(data.payload.as_bytes(), first);
        assert_eq!(data.payload.kind(), kind);
        assert!(data.frame_end && !data.message_end);
        // The rest arrives as pieces, and the next message starts afresh.
        decoder.input().extend(rest);
        let Some(Event::Data(data)) = decoder.next_event().unwrap() else {
            panic!("the rest");
        };
        assert_eq!(data.payload.as_bytes(), rest);
        assert!(data.message_end);
        decoder.input().extend(&raw(FIN | TEXT, b"new", None));
        assert_eq!(
            decoder.next_message().unwrap(),
            Some(Message::Text("new".into()))
        );
    }
}

#[test]
fn lengths_in_a_longer_form_than_needed_are_accepted() {
    let mut sixteen = vec![FIN | BINARY, 126, 0, 3];
    sixteen.extend(b"abc");
    let mut sixty_four = vec![FIN | TEXT, 127, 0, 0, 0, 0, 0, 0, 0, 2];
    sixty_four.extend(b"hi");
    assert_eq!(
        both(Role::Client, &[sixteen, sixty_four]).unwrap(),
        [Got::Binary(b"abc".to_vec()), Got::Text("hi".to_owned())]
    );
}

#[test]
fn the_largest_length_is_read_as_pieces_and_refused_as_a_message() {
    let header = vec![
        FIN | BINARY,
        127,
        0x7f,
        0xff,
        0xff,
        0xff,
        0xff,
        0xff,
        0xff,
        0xff,
    ];
    let mut pieces = Decoder::new(Role::Client);
    pieces
        .input()
        .extend(&[header.clone(), vec![1, 2]].concat());
    let Some(Event::Data(data)) = pieces.next_event().unwrap() else {
        panic!("a piece");
    };
    assert_eq!(data.payload.as_bytes(), [1, 2]);
    assert!(!data.frame_end);
    let mut message = Decoder::new(Role::Client);
    message.input().extend(&header);
    assert_eq!(
        message.next_message().unwrap_err().code(),
        CloseCode::MESSAGE_TOO_BIG
    );
}

#[test]
fn a_borrowed_payload_is_masked_while_copied() {
    let mut output = vec![0xaa];
    mask_into(&mut output, b"hello", KEY, 1);
    let mut expected = b"hello".to_vec();
    apply_mask(&mut expected, KEY, 1);
    assert_eq!(output[1..], expected);
    assert_eq!(output[0], 0xaa);
}

#[test]
#[should_panic(expected = "a close frame's payload is empty or begins with a code")]
fn a_close_payload_cannot_be_one_byte() {
    Encoder::new(Role::Server).control(ControlKind::Close, 1, None);
}

#[test]
fn control_frames_between_fragments_are_returned_as_they_arrive() {
    let mut bytes = raw(TEXT, b"one ", None);
    bytes.extend(raw(FIN | PONG, b"", None));
    bytes.extend(raw(FIN | CONTINUATION, b"two", None));
    bytes.extend(raw(BINARY, b"x", None));
    bytes.extend(raw(FIN | CLOSE, b"", None));
    assert_eq!(
        both(Role::Client, &[bytes]).unwrap(),
        [
            Got::Pong(Vec::new()),
            Got::Text("one two".to_owned()),
            Got::Close(None)
        ]
    );
}

#[test]
fn a_message_the_close_interrupts_is_never_handed_out() {
    let mut decoder = Decoder::new(Role::Client);
    let mut bytes = raw(TEXT, b"partial", None);
    bytes.extend(raw(FIN | CLOSE, b"", None));
    decoder.input().extend(&bytes[..9]);
    // The fragment is assembled, then the close arrives.
    assert_eq!(decoder.next_message().unwrap(), None);
    decoder.input().extend(&bytes[9..]);
    assert_eq!(decoder.next_message().unwrap(), Some(Message::Close(None)));
    assert_eq!(decoder.next_event().unwrap(), None);
    assert_eq!(decoder.next_message().unwrap(), None);
}

#[test]
fn a_header_read_as_a_piece_is_still_limited_as_a_message() {
    let mut decoder = Decoder::new(Role::Client).with_message_size_limit(10);
    let frame = raw(FIN | BINARY, &[9; 20], None);
    decoder.input().extend(&frame[..2]);
    assert_eq!(decoder.next_event().unwrap(), None);
    decoder.input().extend(&frame[2..]);
    assert_eq!(
        decoder.next_message().unwrap_err().code(),
        CloseCode::MESSAGE_TOO_BIG
    );
}

#[test]
fn failures_after_an_assembled_message_are_reported() {
    // A header breaking the rules, and text that is not UTF-8 in a frame
    // whole within the chunk.
    for bad in [
        raw(FIN | 0x40 | TEXT, b"a", None),
        raw(FIN | TEXT, b"\xff", None),
    ] {
        let mut decoder = Decoder::new(Role::Client);
        let mut bytes = raw(TEXT, b"one ", None);
        bytes.extend(raw(FIN | CONTINUATION, b"two", None));
        bytes.extend(bad);
        decoder.input().extend(&bytes);
        assert_eq!(
            decoder.next_message().unwrap(),
            Some(Message::Text("one two".into()))
        );
        assert!(decoder.next_message().is_err());
    }
}

#[test]
fn pieces_read_after_a_message_are_not_limited() {
    let mut decoder = Decoder::new(Role::Client).with_message_size_limit(4);
    let mut bytes = raw(FIN | TEXT, b"ok", None);
    bytes.extend(raw(FIN | BINARY, &[1; 10], None));
    decoder.input().extend(&bytes);
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Text("ok".into()))
    );
    let Some(Event::Data(data)) = decoder.next_event().unwrap() else {
        panic!("a piece");
    };
    assert_eq!(data.payload.as_bytes(), [1; 10]);
}

#[test]
fn a_fragment_ending_in_the_start_of_a_surrogate_fails_at_once() {
    let mut decoder = Decoder::new(Role::Client);
    let mut bytes = raw(TEXT, b"a\xed\xa0", None);
    bytes.extend(raw(FIN | PING, b"", None));
    decoder.input().extend(&bytes);
    // The message has not ended, but no continuation can make it text.
    assert_eq!(
        decoder.next_event().unwrap_err().code(),
        CloseCode::INVALID_DATA
    );
}
