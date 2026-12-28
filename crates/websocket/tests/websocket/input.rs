// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The decoder's input: reading into it as a session reads its body, frames
//! of every size arriving however they are read, large frames growing it in
//! bounded steps and kept without a copy, fragmented messages assembled in
//! place, and text left unchecked when asked.
use super::support::{BINARY, CLOSE, CONTINUATION, FIN, PING, TEXT, payload, plain};
use base_http_websocket::wire::{
    CloseCode, Data, Decoder, Encoder, Event, Message, MessageKind, Payload, Role, apply_mask,
};

// The most room the decoder reserves for a frame at a time.
const STEP: usize = 256 * 1024;

// Under Miri, which interprets every byte, inputs are smaller and read in
// fewer ways, but still past the step the input grows by.
const LARGE: usize = if cfg!(miri) { 300_000 } else { 1 << 20 };

// A client's frame: its header, then its payload masked with `key`.
fn masked(first: u8, payload: &[u8], key: [u8; 4]) -> Vec<u8> {
    let mut encoder = Encoder::new(Role::Client);
    let kind = if first & 0xf == TEXT {
        MessageKind::Text
    } else {
        MessageKind::Binary
    };
    let header = encoder.data(kind, first & FIN != 0, payload.len(), Some(key));
    let mut bytes = header.as_ref().to_vec();
    bytes[0] = first | (bytes[0] & 0x70);
    let mut payload = payload.to_vec();
    apply_mask(&mut payload, key, 0);
    bytes.extend(payload);
    bytes
}

// Read up to `step` bytes of `wire` from `at` into the decoder's input,
// returning how many.
fn read(decoder: &mut Decoder, wire: &[u8], at: usize, step: usize) -> usize {
    let mut input = decoder.input();
    let spare = input.spare_up_to(step.min(wire.len() - at));
    let n = spare.len();
    spare.copy_from_slice(&wire[at..at + n]);
    input.filled(n);
    n
}

#[test]
fn frames_of_every_size_arrive_whole_however_they_are_read() {
    let lengths = [0, 1, 125, 126, 65_535, 65_536, LARGE];
    let mut wire = Vec::new();
    for (index, &length) in lengths.iter().enumerate() {
        wire.extend(masked(
            FIN | BINARY,
            &payload(length),
            [index as u8, 2, 3, 4],
        ));
    }
    let steps: &[usize] = if cfg!(miri) {
        &[4096, usize::MAX]
    } else {
        &[1, 7, 4096, usize::MAX]
    };
    for &step in steps {
        let mut decoder = Decoder::new(Role::Server);
        let mut at = 0;
        let mut found = Vec::new();
        while found.len() < lengths.len() {
            if decoder.decode_message().unwrap() {
                let Some(Message::Binary(bytes)) = decoder.message() else {
                    panic!("a binary message");
                };
                found.push(bytes.to_vec());
                continue;
            }
            at += read(&mut decoder, &wire, at, step);
        }
        for (bytes, &length) in found.iter().zip(&lengths) {
            assert_eq!(*bytes, payload(length), "step {step}");
        }
    }
}

#[test]
fn a_large_message_is_kept_without_a_copy() {
    let length = LARGE;
    let wire = masked(FIN | BINARY, &payload(length), [9, 8, 7, 6]);
    let mut decoder = Decoder::new(Role::Server);
    let mut at = 0;
    while !decoder.decode_message().unwrap() {
        // Room for the frame is offered at most a step at a time.
        let n = read(&mut decoder, &wire, at, usize::MAX);
        assert!(n <= STEP.max(decoder.read_size()));
        at += n;
    }
    assert_eq!(at, wire.len());
    // Reserving in steps commits storage in proportion to the frame,
    // however long base-buffer keeps it once emptied.
    assert!(decoder.input().capacity() <= 2 * wire.len());
    let Some(Message::Binary(bytes)) = decoder.message() else {
        panic!("a binary message");
    };
    let address = bytes.as_ptr();
    let owned = decoder.message().unwrap().into_owned();
    let kept = owned.payload().unwrap();
    // Shared where it arrived, unmasked in place.
    assert_eq!(kept.as_ptr(), address);
    assert_eq!(kept, payload(length));
    assert!(!decoder.decode_message().unwrap());
    // The decoder reads on, while the kept message is unchanged.
    decoder
        .input()
        .extend(&masked(FIN | BINARY, b"next", [1, 1, 1, 1]));
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Binary(b"next".into()))
    );
    assert_eq!(kept, payload(length));
}

#[test]
fn a_small_message_kept_is_copied() {
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&plain(FIN | TEXT, b"small"));
    assert!(decoder.decode_message().unwrap());
    let address = decoder.message().map(|message| match message {
        Message::Text(text) => text.as_ptr(),
        _ => panic!("text"),
    });
    let owned = decoder.message().unwrap().into_owned();
    let kept = owned.payload().unwrap();
    assert_eq!(kept, b"small");
    assert_ne!(Some(kept.as_ptr()), address);
}

#[test]
fn a_header_alone_commits_at_most_a_step() {
    let mut encoder = Encoder::new(Role::Client);
    let header = encoder.data(MessageKind::Binary, true, 1 << 40, Some([1, 2, 3, 4]));
    let mut decoder = Decoder::new(Role::Server).with_message_size_limit(usize::MAX);
    decoder.input().extend(header.as_ref());
    assert!(!decoder.decode_message().unwrap());
    let mut input = decoder.input();
    assert!(input.capacity() <= 2 * STEP);
    assert!(input.spare_up_to(usize::MAX).len() <= 2 * STEP);
}

#[test]
fn invalid_text_read_as_pieces_fails_before_its_frame_is_whole() {
    let scale = if cfg!(miri) { 10 } else { 1 };
    let mut text = "valid ".repeat(1000 / scale).into_bytes();
    text.extend(b"\xff");
    text.extend(vec![b'a'; 100_000 / scale]);
    let wire = masked(FIN | TEXT, &text, [1, 2, 3, 4]);
    let mut decoder = Decoder::new(Role::Server);
    let mut at = 0;
    let error = loop {
        match decoder.decode_event() {
            Err(error) => break error,
            Ok(found) => {
                if found {
                    // Only what came before the invalid byte.
                    let Some(Event::Data(data)) = decoder.event() else {
                        panic!("a piece");
                    };
                    assert!(!data.payload.as_bytes().contains(&0xff));
                }
            }
        }
        at += read(&mut decoder, &wire, at, 8192 / scale);
    };
    assert_eq!(error.code(), CloseCode::INVALID_DATA);
    assert!(at < wire.len() / 2, "failed after {at} of {}", wire.len());
}

#[test]
fn text_split_within_a_character_is_whole_once_it_arrives() {
    let text = "é".repeat(if cfg!(miri) { 500 } else { 5000 });
    let wire = masked(FIN | TEXT, text.as_bytes(), [5, 6, 7, 8]);
    for by_event in [false, true] {
        let mut decoder = Decoder::new(Role::Server);
        let mut at = 0;
        let mut got = String::new();
        loop {
            if by_event {
                if decoder.decode_event().unwrap() {
                    let Some(Event::Data(Data {
                        payload: Payload::Text(piece),
                        message_end,
                        ..
                    })) = decoder.event()
                    else {
                        panic!("text");
                    };
                    got.push_str(piece);
                    if message_end {
                        break;
                    }
                    continue;
                }
            } else if decoder.decode_message().unwrap() {
                let Some(Message::Text(whole)) = decoder.message() else {
                    panic!("text");
                };
                got.push_str(&whole);
                break;
            }
            at += read(&mut decoder, &wire, at, 3);
        }
        assert_eq!(got, text);
    }
}

#[test]
fn fragmented_messages_are_assembled_in_place() {
    // Later fragments are moved back over the headers and control frames
    // between them, then unmasked.
    let first = payload(300);
    let second = payload(200);
    let mut wire = plain(BINARY, &first);
    wire.extend(plain(FIN | PING, b"between"));
    wire.extend(plain(CONTINUATION, &second));
    wire.extend(plain(CONTINUATION, b""));
    wire.extend(plain(FIN | CONTINUATION, b"end"));
    wire.extend(plain(FIN | TEXT, "€ after".as_bytes()));
    let whole = [first.as_slice(), &second, b"end"].concat();
    for step in [1, 3, 64, 1000, usize::MAX] {
        let mut decoder = Decoder::new(Role::Client);
        let mut at = 0;
        let mut found = Vec::new();
        while found.len() < 3 {
            if decoder.decode_message().unwrap() {
                found.push(match decoder.message().unwrap() {
                    Message::Binary(bytes) => bytes.to_vec(),
                    Message::Ping(payload) => [&b"ping:"[..], payload].concat(),
                    Message::Text(text) => text.as_bytes().to_vec(),
                    other => panic!("{other:?}"),
                });
                continue;
            }
            at += read(&mut decoder, &wire, at, step);
        }
        assert_eq!(found[0], b"ping:between", "step {step}");
        assert_eq!(found[1], whole, "step {step}");
        assert_eq!(found[2], "€ after".as_bytes(), "step {step}");
    }
}

#[test]
fn reading_pieces_after_a_long_assembly_hands_it_out_first() {
    let first = vec![b'a'; 100];
    let mut wire = plain(TEXT, &first);
    wire.extend(plain(FIN | PING, b"!"));
    wire.extend(plain(CONTINUATION, "é".as_bytes()));
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&wire);
    // The ping between the fragments, then the assembly waits for more.
    assert_eq!(decoder.next_message().unwrap(), Some(Message::Ping(b"!")));
    assert_eq!(decoder.next_message().unwrap(), None);
    // As pieces: what was assembled of the frames that ended, as one.
    let Some(Event::Data(data)) = decoder.next_event().unwrap() else {
        panic!("a piece");
    };
    let assembled = String::from_utf8(first).unwrap() + "é";
    assert_eq!(data.payload, Payload::Text(&assembled));
    assert!(data.frame_end && !data.message_end);
    assert_eq!(decoder.next_event().unwrap(), None);
    decoder.input().extend(&plain(FIN | CONTINUATION, b"z"));
    let Some(Event::Data(data)) = decoder.next_event().unwrap() else {
        panic!("a piece");
    };
    assert_eq!(data.payload, Payload::Text("z"));
    assert!(data.message_end);
}

#[test]
fn a_character_across_frames_after_an_assembly_joins_the_next_piece() {
    // A message assembled as far as a character split between frames, read
    // on as pieces.
    let mut wire = plain(TEXT, &[b'a'; 70]);
    wire.extend(plain(CONTINUATION, &[0xe2]));
    wire.extend(plain(FIN | CONTINUATION, &[0x82, 0xac]));
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&wire[..wire.len() - 2]);
    assert_eq!(decoder.next_message().unwrap(), None);
    let Some(Event::Data(data)) = decoder.next_event().unwrap() else {
        panic!("a piece");
    };
    assert_eq!(data.payload.as_bytes(), [b'a'; 70]);
    assert!(data.frame_end && !data.message_end);
    // The character begun in the second frame is not cut.
    assert_eq!(decoder.next_event().unwrap(), None);
    decoder.input().extend(&wire[wire.len() - 2..]);
    let Some(Event::Data(data)) = decoder.next_event().unwrap() else {
        panic!("a piece");
    };
    assert_eq!(data.payload, Payload::Text("€"));
    assert!(data.message_end);
}

#[test]
fn text_left_unchecked_is_offered_as_bytes() {
    let mut wire = plain(FIN | TEXT, b"ok\xff");
    wire.extend(plain(TEXT, b"a\xe2"));
    wire.extend(plain(FIN | CONTINUATION, b"\x82\xac"));
    let mut decoder = Decoder::new(Role::Client).with_text_validation(false);
    assert!(!decoder.validates_text());
    decoder.input().extend(&wire);
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::UncheckedText(b"ok\xff".into()))
    );
    // As pieces, a piece can end within a character.
    let Some(Event::Data(data)) = decoder.next_event().unwrap() else {
        panic!("a piece");
    };
    assert_eq!(data.payload, Payload::UncheckedText(b"a\xe2"));
    assert_eq!(data.payload.kind(), MessageKind::Text);
    assert_eq!(data.payload.as_bytes(), b"a\xe2");
    // A close reason is still checked.
    let mut decoder = Decoder::new(Role::Client).with_text_validation(false);
    decoder.input().extend(&plain(FIN | CLOSE, b"\x03\xe8\xff"));
    assert_eq!(
        decoder.next_message().unwrap_err().code(),
        CloseCode::INVALID_DATA
    );
}

#[test]
fn a_control_frame_kept_is_copied() {
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&plain(FIN | PING, b"ping"));
    assert!(decoder.decode_event().unwrap());
    assert_eq!(decoder.message(), Some(Message::Ping(b"ping")));
    assert_eq!(
        decoder.message().unwrap().into_owned(),
        Message::Ping(b"ping")
    );
    assert!(!decoder.decode_event().unwrap());
}

#[test]
fn a_16_kib_message_arrives_in_one_read_by_default() {
    // A read is offered room for the frame with the largest header, so that
    // the frame of a 16 KiB message needs no second read for its last bytes.
    for role in [Role::Server, Role::Client] {
        let mut decoder = Decoder::new(role);
        let options = base_http_websocket::Options::default();
        assert_eq!(decoder.read_size(), options.read_size);
        let room = decoder.input().spare_up_to(usize::MAX).len();
        assert_eq!(room, 16 * 1024 + 16);
        let frame = if role == Role::Server {
            masked(FIN | BINARY, &payload(16 * 1024), [1, 2, 3, 4])
        } else {
            plain(FIN | BINARY, &payload(16 * 1024))
        };
        assert!(frame.len() <= room);
        assert_eq!(read(&mut decoder, &frame, 0, usize::MAX), frame.len());
        let Some(Message::Binary(bytes)) = decoder.next_message().unwrap() else {
            panic!("a binary message");
        };
        assert_eq!(bytes, &payload(16 * 1024)[..]);
    }
}

#[test]
fn storage_doubled_by_a_burst_is_kept_once_messages_come_one_a_read() {
    // A burst read in whole reads leaves a frame in part behind a full input,
    // which doubles its storage; one message a read after it empties the
    // input each time, and the doubled storage, within twice the read size,
    // is kept rather than given back and grown again.
    let mut decoder = Decoder::new(Role::Server);
    let burst: Vec<u8> = (0..3000)
        .flat_map(|_| masked(FIN | BINARY, &[3; 16], [1, 2, 3, 4]))
        .collect();
    let mut at = 0;
    while at < burst.len() {
        at += read(&mut decoder, &burst, at, usize::MAX);
        while decoder.next_message().unwrap().is_some() {}
    }
    let doubled = decoder.input().capacity();
    assert!(doubled > decoder.read_size(), "{doubled}");
    assert!(doubled <= 2 * decoder.read_size(), "{doubled}");
    let one = masked(FIN | BINARY, &[3; 16], [1, 2, 3, 4]);
    for _ in 0..40 {
        assert_eq!(read(&mut decoder, &one, 0, usize::MAX), one.len());
        assert!(decoder.next_message().unwrap().is_some());
        assert!(decoder.next_message().unwrap().is_none());
        assert_eq!(decoder.input().capacity(), doubled);
    }
}

#[test]
fn the_decoder_reads_its_read_size() {
    let mut decoder = Decoder::new(Role::Client).with_read_size(4096);
    assert_eq!(decoder.read_size(), 4096);
    assert!(decoder.validates_text());
    assert_eq!(decoder.input().spare_up_to(usize::MAX).len(), 4096);
}

#[test]
fn an_owned_chunk_is_adopted_when_nothing_is_unread() {
    let mut decoder = Decoder::new(Role::Client);
    let chunk = plain(FIN | BINARY, &payload(2000));
    let address = chunk.as_ptr();
    decoder.input().adopt(chunk);
    let Some(Message::Binary(bytes)) = decoder.next_message().unwrap() else {
        panic!("a binary message");
    };
    // Read where it was given, after its 4-byte header.
    assert_eq!(bytes.as_ptr(), address.wrapping_add(4));
    // Kept, it is shared from the adopted vector.
    assert!(decoder.decode_message().is_ok());
    let mut wire = plain(FIN | BINARY, &payload(1000));
    wire.extend(plain(FIN | BINARY, b"split"));
    let (first, rest) = wire.split_at(wire.len() - 3);
    let (first, rest) = (first.to_vec(), rest.to_vec());
    let address = first.as_ptr();
    decoder.input().adopt(first);
    assert!(decoder.decode_message().unwrap());
    let owned = decoder.message().unwrap().into_owned();
    let kept = owned.payload().unwrap();
    assert_eq!(kept.as_ptr(), address.wrapping_add(4));
    // With part of a frame unread, the next chunk is copied after it.
    assert!(!decoder.decode_message().unwrap());
    decoder.input().adopt(rest);
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Binary(b"split".into()))
    );
    assert_eq!(kept, payload(1000));
}

#[test]
fn text_is_checked_from_every_alignment() {
    // A binary message before each text, its length chosen from where the
    // input's storage starts, places the text's payload at every distance
    // from a 32-byte boundary, so that the bytes before the boundary are from
    // none to 31. Text beyond ASCII is found whether its first such byte is
    // before the boundary or in the blocks after it.
    let filler = |length: usize| masked(FIN | BINARY, &vec![7; length], [9, 8, 7, 6]);
    // Long enough to be unmasked from a 32-byte boundary.
    let valid = format!("é{}", "a".repeat(2100));
    let mut first = vec![0xff];
    first.extend_from_slice(&[b'a'; 2100]);
    let mut later = vec![b'a'; 2101];
    later[40] = 0xff;
    let text_header = 8;
    for head in 0..32 {
        let cases: [(&[u8], Option<&str>); 3] = [
            (valid.as_bytes(), Some(valid.as_str())),
            (&first, None),
            (&later, None),
        ];
        for (payload, text) in cases {
            let mut decoder = Decoder::new(Role::Server);
            let start = decoder.input().spare().as_ptr() as usize;
            let before = filler(0).len() + text_header;
            let length = (64 - (start + before + head) % 32) % 32;
            let mut wire = filler(length);
            wire.extend(masked(FIN | TEXT, payload, [3, 1, 4, 1]));
            decoder.input().extend(&wire);
            // A whole frame is unmasked where it arrived, so its payload is
            // at the address the input's data puts it.
            assert_eq!(decoder.input().data().as_ptr() as usize, start);
            let at = start + filler(length).len() + text_header;
            assert_eq!(at.next_multiple_of(32) - at, head);
            assert_eq!(
                decoder.next_message().unwrap(),
                Some(Message::Binary(vec![7; length].as_slice().into()))
            );
            if let Some(text) = text {
                assert_eq!(
                    decoder.next_message().unwrap(),
                    Some(Message::Text(text.into()))
                );
            } else {
                assert_eq!(
                    decoder.next_message().unwrap_err().code(),
                    CloseCode::INVALID_DATA
                );
            }
        }
    }
}

#[test]
fn text_beyond_ascii_is_checked_alike_however_it_is_unmasked() {
    // Text beyond ASCII, then ASCII, then invalid text: the decoder unmasks
    // in two passes for a while after text beyond ASCII, then fuses again.
    let mut wire = Vec::new();
    let mut expected = Vec::new();
    for index in 0..150 {
        let text = if index < 10 || (80..90).contains(&index) {
            format!("é{index}")
        } else {
            format!("a{index}")
        };
        wire.extend(masked(FIN | TEXT, text.as_bytes(), [3, 1, 4, 1]));
        expected.push(text);
    }
    // Pieces of a frame arrive alone, through the general path.
    let mut decoder = Decoder::new(Role::Server);
    for (index, piece) in wire.chunks(5).enumerate() {
        if index % 2 == 0 {
            decoder.input().extend(piece);
        } else {
            decoder.input().adopt(piece.to_vec());
        }
        while let Some(message) = decoder.next_message().unwrap() {
            let Message::Text(text) = message else {
                panic!("text");
            };
            assert_eq!(text, expected.remove(0));
        }
    }
    assert!(expected.is_empty());
    let mut decoder = Decoder::new(Role::Server);
    decoder
        .input()
        .extend(&masked(FIN | TEXT, "é".as_bytes(), [1, 2, 3, 4]));
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Text("é".into()))
    );
    decoder
        .input()
        .extend(&masked(FIN | TEXT, b"\xff", [1, 2, 3, 4]));
    assert_eq!(
        decoder.next_message().unwrap_err().code(),
        CloseCode::INVALID_DATA
    );
}

#[test]
fn headers_and_control_frames_between_fragments_do_not_grow_the_input() {
    // A fragment, then megabytes of empty continuations and pings, then the
    // last fragment: the input keeps no more than a bounded amount of what it
    // consumed between the fragments, by message and by piece, with a
    // character split between the fragments so that a byte stays held.
    for by_event in [false, true] {
        let (first, last): (&[u8], &[u8]) = if by_event {
            (&[0xc3], &[0xa9])
        } else {
            (b"a", b"b")
        };
        let mut wire = plain(TEXT, first);
        let filler = [plain(CONTINUATION, b""), plain(FIN | PING, b"!")].concat();
        for _ in 0..(2 << 20) / filler.len() {
            wire.extend(&filler);
        }
        wire.extend(plain(FIN | CONTINUATION, last));
        let mut decoder = Decoder::new(Role::Client).with_message_size_limit(16);
        let mut text: Vec<u8> = Vec::new();
        let (mut pings, mut largest) = (0, 0);
        for chunk in wire.chunks(64 * 1024) {
            decoder.input().extend(chunk);
            largest = largest.max(decoder.input().capacity());
            loop {
                if by_event {
                    match decoder.next_event().unwrap() {
                        Some(Event::Data(data)) => text.extend(data.payload.as_bytes()),
                        Some(Event::Ping(_)) => pings += 1,
                        Some(other) => panic!("{other:?}"),
                        None => break,
                    }
                } else {
                    match decoder.next_message().unwrap() {
                        Some(Message::Text(whole)) => text.extend(whole.as_bytes()),
                        Some(Message::Ping(_)) => pings += 1,
                        Some(other) => panic!("{other:?}"),
                        None => break,
                    }
                }
            }
        }
        assert_eq!(text, [first, last].concat(), "by event {by_event}");
        assert_eq!(pings, (2 << 20) / filler.len());
        assert!(largest <= 256 * 1024, "the input grew to {largest} bytes");
    }
}

#[test]
fn whole_fragments_of_every_length_are_gathered() {
    // Fragments whose lengths take one, two and eight bytes, whole in the
    // input, masked and not, as binary and as text; then text in more
    // fragments than are kept masked.
    let lengths = [0, 125, 126, 300, 65_536];
    for text in [false, true] {
        for role in [Role::Server, Role::Client] {
            let pieces: Vec<Vec<u8>> = lengths
                .iter()
                .map(|&n| vec![b'a' + n as u8 % 26; n])
                .collect();
            let mut wire = Vec::new();
            for (index, piece) in pieces.iter().enumerate() {
                let opcode = match index {
                    0 if text => TEXT,
                    0 => BINARY,
                    _ => CONTINUATION,
                };
                let fin = if index + 1 == pieces.len() { FIN } else { 0 };
                wire.extend(match role {
                    Role::Server => masked(fin | opcode, piece, [9, 8, 7, 6]),
                    Role::Client => plain(fin | opcode, piece),
                });
            }
            let mut decoder = Decoder::new(role);
            decoder.input().extend(&wire);
            let whole = pieces.concat();
            match decoder.next_message().unwrap() {
                Some(Message::Text(found)) => assert!(text && found.as_bytes() == &whole[..]),
                Some(Message::Binary(found)) => assert!(!text && found == whole),
                other => panic!("{other:?}"),
            }
        }
    }
    let piece = "é and more";
    let mut wire = masked(TEXT, piece.as_bytes(), [1, 2, 3, 4]);
    for _ in 1..39 {
        wire.extend(masked(CONTINUATION, piece.as_bytes(), [5, 6, 7, 8]));
    }
    wire.extend(masked(FIN | CONTINUATION, piece.as_bytes(), [5, 6, 7, 8]));
    let mut decoder = Decoder::new(Role::Server);
    decoder.input().extend(&wire);
    let whole = piece.repeat(40);
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Text(whole.as_str().into()))
    );
}

#[test]
fn the_input_is_fed_by_any_reader() {
    // Each way of reading into the input, which only adds after its data.
    let wire = [plain(FIN | TEXT, b"one"), plain(FIN | TEXT, b"two")].concat();
    let mut decoder = Decoder::new(Role::Client).with_read_size(4096);
    let mut input = decoder.input();
    assert!(input.is_empty());
    assert_eq!(input.read_size(), 4096);
    let spare = input.spare();
    spare[..2].copy_from_slice(&wire[..2]);
    input.filled(2);
    let n = input
        .try_read_from(3, |spare| {
            spare.copy_from_slice(&wire[2..5]);
            Ok::<_, ()>(3)
        })
        .unwrap();
    assert_eq!(n, 3);
    let n = futures_lite::future::block_on(input.read_from(usize::MAX, async |spare| {
        spare[..5].copy_from_slice(&wire[5..]);
        Ok::<_, ()>(5)
    }))
    .unwrap();
    assert_eq!(n, 5);
    assert_eq!(input.len(), wire.len());
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Text("one".into()))
    );
    assert_eq!(
        decoder.next_message().unwrap(),
        Some(Message::Text("two".into()))
    );
}

#[test]
fn decode_messages_reads_every_message_the_input_holds() {
    use std::ops::ControlFlow;
    // Messages in one frame, a fragmented one with a ping between its
    // fragments, text and binary, then a close.
    let mut wire = plain(FIN | TEXT, "héllo".as_bytes());
    wire.extend(plain(FIN | BINARY, &[1, 2, 3]));
    wire.extend(plain(TEXT, b"frag"));
    wire.extend(plain(FIN | PING, b"!"));
    wire.extend(plain(FIN | CONTINUATION, b"ment"));
    wire.extend(plain(FIN | BINARY, &payload(300)));
    wire.extend(plain(FIN | CLOSE, &[0x03, 0xe8]));
    wire.extend(plain(FIN | TEXT, b"after"));
    let all = |decoder: &mut Decoder| {
        let mut seen = Vec::new();
        let flow = decoder
            .decode_messages(|message| {
                seen.push(format!("{message:?}").chars().take(24).collect::<String>());
                ControlFlow::<()>::Continue(())
            })
            .unwrap();
        assert_eq!(flow, ControlFlow::Continue(()));
        seen
    };
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&wire);
    let seen = all(&mut decoder);
    assert_eq!(seen.len(), 6);
    assert_eq!(seen[0], "Text(\"héllo\")");
    assert_eq!(seen[1], "Binary([1, 2, 3])");
    assert_eq!(seen[2], "Ping([33])");
    assert_eq!(seen[3], "Text(\"fragment\")");
    assert!(seen[5].starts_with("Close(Some("));
    assert!(decoder.is_closed());
    // Read a byte at a time, the same.
    let mut decoder = Decoder::new(Role::Client);
    let mut found = Vec::new();
    for byte in &wire {
        decoder.input().extend(&[*byte]);
        found.extend(all(&mut decoder));
    }
    assert_eq!(found, seen);
    // Stopped early, the message it stopped at stays found, to read and
    // take, and the next call reads on after it.
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&wire);
    let flow = decoder.decode_messages(|message| match message {
        Message::Binary(bytes) => ControlFlow::Break(bytes.len()),
        _ => ControlFlow::Continue(()),
    });
    assert_eq!(flow, Ok(ControlFlow::Break(3)));
    assert_eq!(
        decoder.message(),
        Some(Message::Binary((&[1, 2, 3]).into()))
    );
    assert_eq!(
        decoder.message().unwrap().into_owned().payload(),
        Some(&[1, 2, 3][..])
    );
    let flow = decoder.decode_messages(|message| match message {
        Message::Ping(_) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    });
    assert_eq!(flow, Ok(ControlFlow::Break(())));
    assert_eq!(decoder.message(), Some(Message::Ping(b"!")));
    assert_eq!(all(&mut decoder).len(), 3);
    // A violation fails the decoder after the messages before it.
    let mut wire = plain(FIN | TEXT, b"fine");
    wire.extend(plain(FIN | TEXT, b"\xff"));
    for role in [Role::Client, Role::Server] {
        let mut decoder = Decoder::new(role);
        decoder.input().extend(&match role {
            Role::Client => wire.clone(),
            Role::Server => [
                masked(FIN | TEXT, b"fine", [1, 2, 3, 4]),
                masked(FIN | TEXT, b"\xff", [1, 2, 3, 4]),
            ]
            .concat(),
        });
        let mut seen = 0;
        let error = decoder
            .decode_messages(|_| {
                seen += 1;
                ControlFlow::<()>::Continue(())
            })
            .unwrap_err();
        assert_eq!((seen, error.code()), (1, CloseCode::INVALID_DATA));
        assert_eq!(decoder.decode_message(), Err(error));
    }
}

#[test]
fn decode_messages_on_an_empty_input_keeps_its_storage() {
    use std::ops::ControlFlow;
    // Storage grown for a large message stays while large messages keep
    // coming, however often the input is found empty in between.
    let wire = plain(FIN | BINARY, &payload(LARGE));
    let mut decoder = Decoder::new(Role::Client);
    let mut capacity = 0;
    for round in 0..3 {
        decoder.input().extend(&wire);
        for _ in 0..40 {
            let flow = decoder.decode_messages(|_| ControlFlow::<()>::Continue(()));
            assert_eq!(flow, Ok(ControlFlow::Continue(())));
        }
        if round > 0 {
            assert_eq!(decoder.input().capacity(), capacity);
        }
        capacity = decoder.input().capacity();
    }
}
