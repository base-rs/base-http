// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Text checked as it arrives, unmasked and checked in one pass, and offered
//! as one `&str` per message, where it arrived; the input handed out only to
//! be added to, so that what was found stays to be read.
use base_http_websocket::wire::{CloseCode, Decoder, Event, Message, Payload, Role};

// A server's frame, unmasked, as a client receives it.
fn frame(first: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = vec![first];
    match payload.len() {
        length @ 0..=125 => bytes.push(length as u8),
        length @ 126..=65_535 => {
            bytes.push(126);
            bytes.extend((length as u16).to_be_bytes());
        }
        length => {
            bytes.push(127);
            bytes.extend((length as u64).to_be_bytes());
        }
    }
    bytes.extend(payload);
    bytes
}

// Text of `length` bytes, characters of one to three bytes.
fn text(length: usize) -> String {
    let mut text = String::new();
    for character in "abc é € x".chars().cycle() {
        if text.len() + character.len_utf8() > length {
            break;
        }
        text.push(character);
    }
    while text.len() < length {
        text.push('.');
    }
    text
}

fn message(decoder: &mut Decoder) -> Option<String> {
    match decoder.next_message().unwrap() {
        Some(Message::Text(text)) => Some(text.to_string()),
        None => None,
        Some(other) => panic!("{other:?}"),
    }
}

// The pieces of a message read with `decode_event`, extending the input with
// `rest` when the decoder needs more.
fn pieces(decoder: &mut Decoder, mut rest: &[u8]) -> Vec<u8> {
    let mut pieces = Vec::new();
    loop {
        match decoder.next_event().unwrap() {
            Some(Event::Data(data)) => {
                let Payload::Text(text) = data.payload else {
                    panic!("text");
                };
                pieces.extend(text.as_bytes());
                if data.message_end {
                    return pieces;
                }
            }
            Some(other) => panic!("{other:?}"),
            None => {
                assert!(!rest.is_empty(), "more input needed");
                decoder.input().extend(rest);
                rest = &[];
            }
        }
    }
}

#[test]
fn a_large_text_frame_is_found_where_it_arrived_and_kept() {
    let content = text(4000);
    let mut decoder = Decoder::new(Role::Client);
    // After a ping, which the general path finds, the frame is found whole
    // there too; then by the fast path.
    decoder.input().extend(&frame(0x89, b"!"));
    decoder.input().extend(&frame(0x81, content.as_bytes()));
    decoder.input().extend(&frame(0x81, content.as_bytes()));
    assert_eq!(decoder.next_message().unwrap(), Some(Message::Ping(b"!")));
    assert_eq!(message(&mut decoder).as_deref(), Some(&content[..]));
    assert_eq!(message(&mut decoder).as_deref(), Some(&content[..]));
    // Large, and at least half the storage, it is kept where it is.
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&frame(0x81, content.as_bytes()));
    assert!(decoder.decode_message().unwrap());
    let Some(Message::Text(found)) = decoder.message() else {
        panic!("a message");
    };
    let address = found.as_ptr();
    let owned = decoder.message().unwrap().into_owned();
    let kept = owned.payload().unwrap();
    assert_eq!(kept.as_ptr(), address);
    assert_eq!(kept, content.as_bytes());
}

#[test]
fn a_frame_larger_than_the_step_makes_room_a_step_at_a_time() {
    let content = text(600 * 1024);
    let wire = frame(0x81, content.as_bytes());
    let mut decoder = Decoder::new(Role::Client).with_message_size_limit(1 << 20);
    let mut found = None;
    for piece in wire.chunks(64 * 1024) {
        decoder.input().extend(piece);
        if let Some(text) = message(&mut decoder) {
            found = Some(text);
        }
    }
    assert_eq!(found.as_deref(), Some(&content[..]));
}

#[test]
fn text_assembled_by_message_is_read_on_by_piece() {
    // Text assembled of whole frames is read on as a piece, which the input
    // then grows past.
    for read_size in [64 * 1024, 256] {
        let content = text(8000);
        let wire = [
            frame(0x01, &content.as_bytes()[..4000]),
            frame(0x00, &content.as_bytes()[4000..6000]),
            frame(0x80, &content.as_bytes()[6000..]),
        ]
        .concat();
        let mut decoder = Decoder::new(Role::Client).with_read_size(read_size);
        let cut = wire.len() - 200;
        for piece in wire[..cut].chunks(300) {
            decoder.input().extend(piece);
            assert_eq!(message(&mut decoder), None);
        }
        assert_eq!(pieces(&mut decoder, &wire[cut..]), content.as_bytes());
    }
}

#[test]
fn text_assembled_by_message_is_split_where_frames_end() {
    // The first fragment whole, and part of the second, waiting, read by
    // message; then by piece, the first fragment's text first.
    let content = text(8000);
    let wire = [
        frame(0x01, &content.as_bytes()[..4000]),
        frame(0x80, &content.as_bytes()[4000..]),
    ]
    .concat();
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&wire[..6000]);
    assert_eq!(message(&mut decoder), None);
    decoder.input().extend(&wire[6000..6001]);
    let Some(Event::Data(data)) = decoder.next_event().unwrap() else {
        panic!("a piece");
    };
    assert_eq!(data.payload.as_bytes(), &content.as_bytes()[..4000]);
    assert!(!data.message_end);
    assert_eq!(
        pieces(&mut decoder, &wire[6001..]),
        &content.as_bytes()[4000..]
    );
}

#[test]
fn a_message_ending_in_an_empty_fragment_is_found_whole() {
    // The first fragment checked, then, in another read, an empty last
    // fragment.
    let content = text(3000);
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&frame(0x01, content.as_bytes()));
    assert_eq!(message(&mut decoder), None);
    decoder.input().extend(&frame(0x80, b""));
    assert_eq!(message(&mut decoder).as_deref(), Some(&content[..]));
}

#[test]
fn invalid_text_fails_before_its_frame_is_whole() {
    // By message and by piece, at the first byte that cannot be text.
    let mut payload = text(3000).into_bytes();
    payload[10] = 0xff;
    let wire = frame(0x81, &payload);
    for by_event in [false, true] {
        let mut decoder = Decoder::new(Role::Client);
        decoder.input().extend(&wire[..2000]);
        let error = if by_event {
            decoder.next_event().unwrap_err()
        } else {
            decoder.next_message().unwrap_err()
        };
        assert_eq!(error.code(), CloseCode::INVALID_DATA);
    }
}

#[test]
fn what_was_found_stays_to_be_read_as_input_is_added() {
    // A message in one frame, by the fast path and the general path, a
    // piece, an assembled message, and a control frame: each found, then
    // input added, which the found payload does not see.
    let found = [
        (frame(0x81, "héllo".as_bytes()), false, "héllo".as_bytes()),
        (
            [frame(0x89, b"!"), frame(0x81, "héllo".as_bytes())].concat(),
            false,
            b"!",
        ),
        (frame(0x01, "hé".as_bytes()), true, "hé".as_bytes()),
        (
            [frame(0x01, b"h"), frame(0x80, "éllo".as_bytes())].concat(),
            false,
            "héllo".as_bytes(),
        ),
        (frame(0x89, b"ping"), false, b"ping"),
    ];
    for (wire, by_event, payload) in found {
        let mut decoder = Decoder::new(Role::Client);
        decoder.input().extend(&wire);
        if by_event {
            assert!(decoder.decode_event().unwrap());
        } else {
            assert!(decoder.decode_message().unwrap());
        }
        decoder.input().extend(&[0xff; 100_000]);
        let bytes = match decoder.event().unwrap() {
            Event::Data(data) => data.payload.as_bytes().to_vec(),
            Event::Ping(bytes) => bytes.to_vec(),
            other => panic!("{other:?}"),
        };
        assert_eq!(bytes, payload);
        if let Some(message) = decoder.message() {
            assert_eq!(message.into_owned().payload(), Some(payload));
        }
    }
}

// The bytes of unchecked text.
fn unchecked(message: Option<Message<'_>>) -> Option<Vec<u8>> {
    match message? {
        Message::UncheckedText(bytes) => Some(bytes.to_vec()),
        other => panic!("{other:?}"),
    }
}

#[test]
fn checking_turned_on_during_a_message_starts_at_the_next() {
    // A message found unchecked stays unchecked, by `decode_message` and by
    // `decode_messages`, and the next is checked.
    let wire = [
        frame(0x81, b"\xff\xfe"),
        frame(0x81, b"ok"),
        frame(0x81, b"\xff"),
    ]
    .concat();
    let mut decoder = Decoder::new(Role::Client).with_text_validation(false);
    decoder.input().extend(&wire);
    assert!(decoder.decode_message().unwrap());
    let mut decoder = decoder.with_text_validation(true);
    assert!(decoder.validates_text());
    assert_eq!(unchecked(decoder.message()), Some(b"\xff\xfe".to_vec()));
    let mut seen = Vec::new();
    let error = decoder
        .decode_messages(|message| {
            seen.push(format!("{message:?}"));
            std::ops::ControlFlow::<()>::Continue(())
        })
        .unwrap_err();
    assert_eq!(seen, ["Text(\"ok\")"]);
    assert_eq!(error.code(), CloseCode::INVALID_DATA);

    // A fragment held unchecked: the message it begins stays unchecked.
    let wire = [
        frame(0x01, b"\xff"),
        frame(0x80, b"a"),
        frame(0x81, b"\xfe"),
    ]
    .concat();
    let mut decoder = Decoder::new(Role::Client).with_text_validation(false);
    decoder.input().extend(&wire[..3]);
    assert_eq!(decoder.next_message().unwrap(), None);
    let decoder = decoder.with_text_validation(true);
    // Waiting to start, checking is no failure, and the decoder still asks
    // for input; turned off again, it is off, and on, waiting again.
    assert!(decoder.needs_input());
    assert!(format!("{decoder:?}").contains("validates_text: true, closed: false, failed: None"));
    let decoder = decoder.with_text_validation(false);
    assert!(!decoder.validates_text());
    let mut decoder = decoder.with_text_validation(true);
    assert!(decoder.validates_text());
    decoder.input().extend(&wire[3..]);
    assert_eq!(
        unchecked(decoder.next_message().unwrap()),
        Some(b"\xffa".to_vec())
    );
    assert_eq!(
        decoder.next_message().unwrap_err().code(),
        CloseCode::INVALID_DATA
    );
    // Failed, it says so, and asks for nothing more.
    assert!(format!("{decoder:?}").contains("failed: Some("));
    assert!(!decoder.needs_input());

    // A piece found unchecked, and the rest of its message.
    let wire = [
        frame(0x01, b"\xff"),
        frame(0x80, b"\xfe"),
        frame(0x81, b"ok"),
    ]
    .concat();
    let mut decoder = Decoder::new(Role::Client).with_text_validation(false);
    decoder.input().extend(&wire);
    assert!(decoder.decode_event().unwrap());
    let mut decoder = decoder.with_text_validation(true);
    let mut payloads = Vec::new();
    loop {
        match decoder.event() {
            Some(Event::Data(data)) => payloads.push(format!("{:?}", data.payload)),
            other => panic!("{other:?}"),
        }
        if payloads.len() == 3 {
            break;
        }
        assert!(decoder.decode_event().unwrap());
    }
    assert_eq!(
        payloads,
        [
            format!("{:?}", Payload::UncheckedText(b"\xff")),
            format!("{:?}", Payload::UncheckedText(b"\xfe")),
            format!("{:?}", Payload::Text("ok")),
        ]
    );

    // Turned off, checking stops at once, and on again on a fresh decoder,
    // starts at once.
    let decoder = Decoder::new(Role::Client)
        .with_text_validation(false)
        .with_text_validation(true);
    assert!(decoder.validates_text());
    let mut decoder = decoder.with_text_validation(false);
    decoder.input().extend(&frame(0x81, b"\xff"));
    assert!(!decoder.validates_text());
    assert_eq!(
        unchecked(decoder.next_message().unwrap()),
        Some(b"\xff".to_vec())
    );
}
