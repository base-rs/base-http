// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Checked text taken out of the input as it is checked: frozen where it
//! lies, joined, copied when it is small or when the input must move, and
//! kept; and what the decoder offers once input it counted is consumed by
//! whoever was given the input.
use base_http_websocket::wire::{Decoder, Event, Message, Payload, Role};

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

#[test]
fn a_large_text_frame_is_frozen_where_it_arrived_and_kept() {
    let content = text(4000);
    let mut decoder = Decoder::new(Role::Client);
    // After a ping, which the general path finds, the frame is found whole
    // there too; then by the fast path.
    decoder.input().extend(&frame(0x89, b"!"));
    decoder.input().extend(&frame(0x81, content.as_bytes()));
    decoder.input().extend(&frame(0x81, content.as_bytes()));
    assert_eq!(decoder.next_message().unwrap(), Some(Message::Ping(b"!")));
    let address = decoder.input().data().as_ptr();
    assert_eq!(message(&mut decoder).as_deref(), Some(&content[..]));
    // Frozen in place: the input moved past it without copying it.
    let Some(Message::Text(found)) = decoder.message() else {
        panic!("a message");
    };
    assert!(found.as_ptr() > address);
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
fn text_kept_from_large_storage_is_copied_when_small() {
    let content = text(3000);
    let mut decoder = Decoder::new(Role::Client);
    // Behind a large binary message, in large storage.
    decoder.input().extend(&frame(0x82, &[0; 40_000]));
    decoder.input().extend(&frame(0x81, content.as_bytes()));
    assert!(decoder.decode_message().unwrap());
    assert!(decoder.decode_message().unwrap());
    let Some(Message::Text(found)) = decoder.message() else {
        panic!("a message");
    };
    let address = found.as_ptr();
    let kept = decoder.take_payload().unwrap();
    assert_ne!(kept.as_ptr(), address);
    assert_eq!(kept, content.as_bytes());
}

#[test]
fn text_arriving_in_pieces_is_frozen_and_joined() {
    // Read a little at a time, the frame's pieces lie one after another in
    // the room made for it, and join.
    let content = text(3000);
    let wire = frame(0x81, content.as_bytes());
    let mut decoder = Decoder::new(Role::Client).with_read_size(1024);
    let mut found = None;
    for piece in wire.chunks(700) {
        let input = decoder.input();
        let spare = input.spare_up_to(piece.len());
        spare.copy_from_slice(piece);
        input.filled(piece.len());
        if let Some(text) = message(&mut decoder) {
            found = Some(text);
        }
    }
    assert_eq!(found.as_deref(), Some(&content[..]));
}

#[test]
fn frozen_text_is_copied_when_the_input_must_move() {
    let content = text(3000);
    let wire = frame(0x81, content.as_bytes());
    // Added beyond the room the decoder made, the input moves, and the next
    // piece cannot join the text frozen before it, which is copied.
    let mut decoder = Decoder::new(Role::Client).with_read_size(64);
    decoder.input().extend(&wire[..500]);
    assert_eq!(message(&mut decoder), None);
    decoder
        .input()
        .extend(&[&wire[500..], &frame(0x82, &[0; 100_000])[..]].concat());
    assert_eq!(message(&mut decoder).as_deref(), Some(&content[..]));
    // Room reserved ahead is enough: the decoder makes none of its own.
    let mut decoder = Decoder::new(Role::Client).with_read_size(64);
    decoder.input().reserve(100_000);
    decoder.input().extend(&wire[..500]);
    assert_eq!(message(&mut decoder), None);
    decoder.input().extend(&wire[500..]);
    assert_eq!(message(&mut decoder).as_deref(), Some(&content[..]));
    // Read in pieces no larger than the room, a read needing more room than
    // is left copies the frozen text first, without moving the input.
    let content = text(12_000);
    let fragments = [
        frame(0x01, &content.as_bytes()[..6000]),
        frame(0x80, &content.as_bytes()[6000..]),
    ]
    .concat();
    let mut decoder = Decoder::new(Role::Client).with_read_size(256);
    let mut found = None;
    for piece in fragments.chunks(200) {
        let input = decoder.input();
        let spare = input.spare_up_to(piece.len());
        spare.copy_from_slice(piece);
        input.filled(piece.len());
        if let Some(text) = message(&mut decoder) {
            found = Some(text);
        }
    }
    assert_eq!(found.as_deref(), Some(&content[..]));
    // Copied and large, all of it is kept as it is.
    let mut decoder = Decoder::new(Role::Client).with_read_size(256);
    for piece in fragments.chunks(200) {
        decoder.input().extend(piece);
        if decoder.decode_message().unwrap() {
            let kept = decoder.take_payload().unwrap();
            assert_eq!(kept, content.as_bytes());
        }
    }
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
    // Frozen, then copied, text assembled of whole frames is read on as a
    // piece, which the input then grows past.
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
        let mut pieces: Vec<u8> = Vec::new();
        loop {
            match decoder.next_event().unwrap() {
                Some(Event::Data(data)) => {
                    let Payload::Text(text) = data.payload else {
                        panic!("text");
                    };
                    pieces.extend(text.as_bytes());
                    if data.message_end {
                        break;
                    }
                }
                Some(other) => panic!("{other:?}"),
                None => {
                    decoder.input().extend(&wire[cut..]);
                }
            }
        }
        assert_eq!(pieces, content.as_bytes());
    }
}

#[test]
fn frozen_text_assembled_by_message_is_split_where_frames_end() {
    // The first fragment whole and frozen, and part of the second, read by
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
    let Some(Event::Data(data)) = decoder.next_event().unwrap() else {
        panic!("a piece");
    };
    let first = data.payload.as_bytes().to_vec();
    assert!(!data.message_end);
    assert!(first.len() <= 4000 && content.as_bytes().starts_with(&first));
    let mut rest = Vec::new();
    loop {
        match decoder.next_event().unwrap() {
            Some(Event::Data(data)) => {
                rest.extend(data.payload.as_bytes());
                if data.message_end {
                    break;
                }
            }
            Some(other) => panic!("{other:?}"),
            None => decoder.input().extend(&wire[6000..]),
        }
    }
    assert_eq!([first, rest].concat(), content.as_bytes());
}

#[test]
fn what_was_found_in_input_consumed_since_is_not_offered() {
    // Binary data, a piece of it, and a control frame, each found, then the
    // input cleared by whoever was given it: nothing is offered, nothing
    // panics, and the next decode fails.
    let found = [
        (frame(0x82, b"binary"), false),
        ([frame(0x02, b"pie"), frame(0x89, b"!")].concat(), true),
        (frame(0x89, b"ping"), false),
    ];
    for (wire, by_event) in found {
        for consume in [false, true] {
            let mut decoder = Decoder::new(Role::Client);
            decoder.input().extend(&wire);
            if by_event {
                assert!(decoder.decode_event().unwrap());
            } else {
                assert!(decoder.decode_message().unwrap());
            }
            if consume {
                decoder.input().clear();
            } else {
                let length = decoder.input().len();
                decoder.input().advance(length - 1);
            }
            assert!(decoder.message().is_none());
            assert!(decoder.event().is_none());
            assert!(decoder.take_payload().is_none());
            assert!(decoder.decode_message().is_err());
        }
    }
    // Found by the fast path, the same.
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&frame(0x82, b"binary"));
    assert!(decoder.decode_message().unwrap());
    decoder.input().clear();
    assert!(decoder.message().is_none());
    assert!(decoder.decode_message().is_err());
    // Text found stays as it was, whatever became of the input.
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&frame(0x81, "héllo".as_bytes()));
    assert!(decoder.decode_message().unwrap());
    decoder.input().clear();
    assert_eq!(decoder.message(), Some(Message::Text("héllo")));
}

#[test]
fn text_found_then_exposed_is_taken_out_first() {
    // Found, then the input handed out before the text is read: the text is
    // taken out of the input, frozen when large, and stays as it was however
    // the input is changed.
    for length in [300, 3000] {
        for keep_in_large in [false, true] {
            let content = text(length);
            let mut decoder = Decoder::new(Role::Client);
            if keep_in_large {
                decoder.input().extend(&frame(0x82, &[0; 40_000]));
                assert!(decoder.decode_message().unwrap());
            }
            decoder.input().extend(&frame(0x81, content.as_bytes()));
            assert!(decoder.decode_message().unwrap());
            let data = decoder.input().data_mut();
            data.fill(0xff);
            assert_eq!(decoder.message(), Some(Message::Text(&content)));
            let kept = decoder.take_payload().unwrap();
            assert_eq!(kept, content.as_bytes());
        }
    }
}

#[test]
fn a_message_ending_with_its_text_out_of_the_input_is_found() {
    // The first fragment's text taken out when the input is handed out,
    // then an empty last fragment.
    let content = text(3000);
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&frame(0x01, content.as_bytes()));
    assert_eq!(message(&mut decoder), None);
    decoder.input().extend(&frame(0x80, b""));
    assert_eq!(message(&mut decoder).as_deref(), Some(&content[..]));
}

#[test]
fn frozen_text_is_read_on_by_piece_where_frames_end() {
    // A large first fragment frozen when the input is handed out, then
    // read by piece: its text first, then the rest.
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
    let mut rest: Vec<u8> = Vec::new();
    loop {
        match decoder.next_event().unwrap() {
            Some(Event::Data(data)) => {
                rest.extend(data.payload.as_bytes());
                if data.message_end {
                    break;
                }
            }
            Some(other) => panic!("{other:?}"),
            None => decoder.input().extend(&wire[6001..]),
        }
    }
    assert_eq!(rest, &content.as_bytes()[4000..]);
}

#[test]
fn a_large_copied_message_is_kept_as_its_copy() {
    // Small fragments, copied as the input is handed out between them, to
    // more than 16 KiB: kept, the copy itself is taken.
    let content = text(20_000);
    let mut decoder = Decoder::new(Role::Client);
    let pieces: Vec<&[u8]> = content.as_bytes().chunks(1000).collect();
    for (index, piece) in pieces.iter().enumerate() {
        let opcode = if index == 0 { 0x01 } else { 0x00 };
        let fin = if index + 1 == pieces.len() { 0x80 } else { 0 };
        decoder.input().extend(&frame(opcode | fin, piece));
        if decoder.decode_message().unwrap() {
            let kept = decoder.take_payload().unwrap();
            assert_eq!(kept, content.as_bytes());
            return;
        }
    }
    panic!("no message");
}
