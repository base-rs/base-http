// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Text checked in the decode that offers it: a text frame read as a message
//! waits in the input until it is whole, handing out the input releases what
//! was found and forgets what was checked, and whatever is done with the
//! input meanwhile, the decoder never offers text that is not UTF-8, nor
//! panics.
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
        Some(Message::Text(text)) => Some(text.to_owned()),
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
    let kept = decoder.take_payload().unwrap();
    assert_eq!(kept.as_ptr(), address);
    assert_eq!(kept, content.as_bytes());
}

#[test]
fn a_text_frame_read_as_a_message_waits_until_it_is_whole() {
    // Masked, as a server receives it: until the frame is whole, the input
    // holds it as it arrived, neither unmasked nor checked.
    let content = text(3000);
    let key = [7, 1, 9, 4];
    let mut wire = vec![0x81, 0x80 | 126];
    wire.extend((content.len() as u16).to_be_bytes());
    wire.extend(key);
    wire.extend(
        content
            .bytes()
            .enumerate()
            .map(|(index, byte)| byte ^ key[index % 4]),
    );
    let mut decoder = Decoder::new(Role::Server).with_read_size(1024);
    let mut at = 0;
    let mut found = None;
    for piece in wire.chunks(700) {
        let input = decoder.input();
        let spare = input.spare_up_to(piece.len());
        spare.copy_from_slice(piece);
        input.filled(piece.len());
        at += piece.len();
        found = message(&mut decoder);
        if found.is_none() {
            assert_eq!(decoder.input().data(), &wire[..at]);
        }
    }
    assert_eq!(found.as_deref(), Some(&content[..]));
}

#[test]
fn invalid_text_read_as_a_message_fails_once_its_frame_is_whole() {
    let mut payload = text(3000).into_bytes();
    payload[10] = 0xff;
    let wire = frame(0x81, &payload);
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&wire[..2000]);
    assert_eq!(decoder.next_message(), Ok(None));
    decoder.input().extend(&wire[2000..]);
    let error = decoder.next_message().unwrap_err();
    assert_eq!(error.code(), CloseCode::INVALID_DATA);
    // Read as pieces, at the first byte that cannot be text.
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&wire[..2000]);
    let error = decoder.next_event().unwrap_err();
    assert_eq!(error.code(), CloseCode::INVALID_DATA);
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
    // Text assembled of whole frames, forgotten as checked each time the
    // input is handed out, is checked again and read on as a piece.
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
fn a_message_ending_after_its_text_was_handed_out_is_checked_again() {
    // The first fragment checked, the input handed out, then an empty last
    // fragment.
    let content = text(3000);
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&frame(0x01, content.as_bytes()));
    assert_eq!(message(&mut decoder), None);
    decoder.input().extend(&frame(0x80, b""));
    assert_eq!(message(&mut decoder).as_deref(), Some(&content[..]));
}

#[test]
fn handing_out_the_input_releases_what_was_found() {
    // A message in one frame, by the fast path and the general path, a
    // piece, an assembled message, and a control frame: each found, then the
    // input handed out, which releases it, and the decoder reads on.
    let found = [
        (frame(0x81, "héllo".as_bytes()), false),
        (
            [frame(0x89, b"!"), frame(0x81, "héllo".as_bytes())].concat(),
            false,
        ),
        (
            [frame(0x01, "hé".as_bytes()), frame(0x80, b"")].concat(),
            true,
        ),
        (
            [frame(0x01, b"h"), frame(0x80, "éllo".as_bytes())].concat(),
            false,
        ),
        (frame(0x89, b"ping"), false),
    ];
    for (wire, by_event) in found {
        for change in [false, true] {
            let mut decoder = Decoder::new(Role::Client);
            decoder.input().extend(&wire);
            decoder.input().extend(&frame(0x82, b"next"));
            let mut found = 0;
            loop {
                let more = if by_event {
                    decoder.decode_event().unwrap()
                } else {
                    decoder.decode_message().unwrap()
                };
                assert!(more);
                found += 1;
                if !matches!(decoder.message(), Some(Message::Binary(b"next"))) {
                    break;
                }
            }
            assert!(found >= 1);
            if change {
                decoder.input().data_mut().fill(0xff);
            } else {
                decoder.input();
            }
            assert!(decoder.message().is_none());
            assert!(decoder.event().is_none());
            assert!(decoder.take_payload().is_none());
            if !change {
                // Only what was found is gone.
                let mut next = None;
                while let Some(message) = decoder.next_message().unwrap() {
                    if let Message::Binary(bytes) = message {
                        next = Some(bytes.to_vec());
                        break;
                    }
                }
                assert_eq!(next.as_deref(), Some(&b"next"[..]));
            }
        }
    }
}

#[test]
fn held_text_changed_while_the_input_was_handed_out_is_checked_again() {
    // A first fragment held, then its first byte made invalid while the
    // input was handed out: the decoder fails, by message and by piece,
    // rather than offering it.
    for by_event in [false, true] {
        let mut decoder = Decoder::new(Role::Client);
        decoder.input().extend(&frame(0x01, b"hello"));
        assert_eq!(message(&mut decoder), None);
        let input = decoder.input();
        input.data_mut()[0] = 0xff;
        input.extend(&frame(0x80, b" world"));
        let error = if by_event {
            decoder.next_event().unwrap_err()
        } else {
            decoder.next_message().unwrap_err()
        };
        assert_eq!(error.code(), CloseCode::INVALID_DATA);
    }
    // A character held across reads by piece, its first byte made a
    // continuation byte.
    let mut decoder = Decoder::new(Role::Client);
    let euro = "€".as_bytes();
    decoder.input().extend(&[0x81, 4, b'a', euro[0]]);
    let Some(Event::Data(data)) = decoder.next_event().unwrap() else {
        panic!("a piece");
    };
    assert_eq!(data.payload, Payload::Text("a"));
    assert_eq!(decoder.next_event().unwrap(), None);
    let input = decoder.input();
    input.data_mut()[0] = euro[1];
    input.extend(&euro[1..]);
    assert_eq!(
        decoder.next_event().unwrap_err().code(),
        CloseCode::INVALID_DATA
    );
}

#[test]
fn input_consumed_while_handed_out_fails_the_decoder() {
    // A message held in fragments, then the input cleared or cut by whoever
    // was given it: the next decode fails with a protocol error, and nothing
    // panics.
    for consume in [false, true] {
        for by_event in [false, true] {
            // By piece, only an incomplete character is held.
            let mut decoder = Decoder::new(Role::Client);
            if by_event {
                decoder.input().extend(&frame(0x01, &[b'a', 0xe2]));
            } else {
                decoder.input().extend(&frame(0x02, b"held"));
            }
            decoder.input().extend(&frame(0x89, b"!"));
            if by_event {
                assert!(decoder.decode_event().unwrap());
            }
            assert!(decoder.decode_message().unwrap());
            if consume {
                decoder.input().clear();
            } else {
                decoder.input().advance(1);
            }
            let error = if by_event {
                decoder.decode_event().unwrap_err()
            } else {
                decoder.decode_message().unwrap_err()
            };
            assert_eq!(error.code(), CloseCode::PROTOCOL_ERROR);
        }
    }
}
