// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Messages kept with `into_owned`, and sent with `write_message`.

use std::{
    hash::{BuildHasher, RandomState},
    ops::ControlFlow,
};

use base_http::body::BodyBuffer;
use base_http_websocket::{
    session,
    wire::{
        Bytes, CloseCode, CloseFrame, Decoder, Encoder, Message, MessageKind, OwnedMessage, Role,
        Sendable, Text, apply_mask,
    },
};

const KEY: [u8; 4] = [9, 8, 7, 6];

// A client's masked frame of `kind`, the message's last when `fin`.
fn frame(kind: Option<MessageKind>, fin: bool, payload: &[u8]) -> Vec<u8> {
    let mut encoder = Encoder::new(Role::Client);
    let header = match kind {
        Some(kind) => encoder.data(kind, fin, payload.len(), Some(KEY)),
        None => {
            // A continuation, after a first fragment of no length.
            let _ = encoder.data(MessageKind::Binary, false, 0, Some(KEY));
            encoder.data(MessageKind::Binary, fin, payload.len(), Some(KEY))
        }
    };
    let mut frame = header.as_ref().to_vec();
    let start = frame.len();
    frame.extend(payload);
    apply_mask(&mut frame[start..], KEY, 0);
    frame
}

fn masked(kind: MessageKind, payload: &[u8]) -> Vec<u8> {
    frame(Some(kind), true, payload)
}

fn payload(length: usize) -> Vec<u8> {
    (0..length).map(|index| (index % 251) as u8).collect()
}

// Every segment of what `message` writes, as a server sends it.
fn written(message: &impl Sendable) -> Vec<Vec<u8>> {
    let mut buffer = BodyBuffer::new();
    session::write_message(&mut Encoder::new(Role::Server), message, None, &mut buffer);
    buffer.segments().map(<[u8]>::to_vec).collect()
}

// What a client receives from `wire`.
fn received(wire: &[u8]) -> OwnedMessage {
    let mut decoder = Decoder::new(Role::Client).with_message_size_limit(usize::MAX);
    decoder.input().extend(wire);
    decoder.next_message().unwrap().unwrap().into_owned()
}

#[test]
fn messages_are_copy_and_owned_ones_send_and_cloned_by_sharing() {
    fn copy<T: Copy>(_: T) {}
    fn sendable<T: Send + Sync + 'static>(_: &T) {}
    let large = payload(4096);
    let message = Message::Binary(Bytes::from(&large[..]));
    copy(message);
    copy(Text::from("text"));
    let owned = message.into_owned();
    sendable(&owned);
    let clone = owned.clone();
    assert_eq!(
        clone.payload().unwrap().as_ptr(),
        owned.payload().unwrap().as_ptr()
    );
    assert_eq!(clone, owned);
    assert_eq!(owned, message);
    assert_eq!(owned.kind(), Some(MessageKind::Binary));
    assert_eq!(format!("{owned:?}"), format!("{message:?}"));
    assert_eq!(owned.into_payload(), large[..]);
}

#[test]
fn a_large_message_kept_inside_decode_messages_is_shared_where_it_arrived() {
    let large = payload(64 * 1024);
    let mut wire = masked(MessageKind::Binary, b"small");
    wire.extend(masked(MessageKind::Binary, &large));
    wire.extend(masked(MessageKind::Text, b"after"));
    let mut decoder = Decoder::new(Role::Server);
    decoder.input().extend(&wire);
    let mut kept = Vec::new();
    let flow = decoder
        .decode_messages(|message| {
            let address = message.payload().unwrap().as_ptr();
            let owned = message.into_owned();
            kept.push((owned.payload().unwrap().as_ptr() == address, owned));
            ControlFlow::<()>::Continue(())
        })
        .unwrap();
    assert_eq!(flow, ControlFlow::Continue(()));
    // The small ones copied, the large one shared, all as they arrived.
    assert_eq!(
        kept.iter().map(|(shared, _)| *shared).collect::<Vec<_>>(),
        [false, true, false]
    );
    // The decoder reads on into new storage, leaving the kept message as it
    // was.
    for _ in 0..4 {
        decoder
            .input()
            .extend(&masked(MessageKind::Binary, &payload(70_000)));
        assert!(decoder.next_message().unwrap().is_some());
    }
    assert_eq!(kept[0].1, Message::Binary(b"small".into()));
    assert_eq!(kept[1].1, Message::Binary(Bytes::from(&large[..])));
    assert_eq!(kept[2].1, Message::Text("after".into()));
}

#[test]
fn a_shared_message_is_sent_in_one_piece_with_the_header_written_before_it() {
    // Assembled from fragments after a message consumed before it, the
    // header goes over the bytes that message took.
    let large = payload(60 * 1024);
    let assembled = [
        masked(MessageKind::Text, b"first"),
        frame(Some(MessageKind::Binary), false, &large[..1000]),
        frame(None, true, &large[1000..]),
    ]
    .concat();
    for (wire, before) in [(masked(MessageKind::Binary, &large), 0), (assembled, 1)] {
        let mut decoder = Decoder::new(Role::Server);
        decoder.input().extend(&wire);
        for _ in 0..before {
            assert!(decoder.next_message().unwrap().is_some());
        }
        let message = decoder.next_message().unwrap().unwrap();
        // Borrowed, it is copied after its header.
        let borrowed = written(&message);
        assert_eq!(borrowed.len(), 1);
        let kept = message.into_owned();
        // Kept, it is given as it lies, header and payload, in one piece.
        let segments = written(&kept);
        assert_eq!(segments.len(), 1);
        assert_eq!(segments, borrowed);
        assert_eq!(received(&segments[0]), kept);
        // The same piece for every connection, without a copy.
        let mut first = BodyBuffer::new();
        let mut second = BodyBuffer::new();
        session::write_message(&mut Encoder::new(Role::Server), &kept, None, &mut first);
        session::write_message(&mut Encoder::new(Role::Server), &kept, None, &mut second);
        assert_eq!(
            first.segments().next().unwrap().as_ptr(),
            second.segments().next().unwrap().as_ptr()
        );
        // Its payload alone leaves the header out.
        assert_eq!(kept.clone().into_payload(), large[..]);
        // A client masks it, copying it after the header.
        let mut buffer = BodyBuffer::new();
        session::write_message(
            &mut Encoder::new(Role::Client),
            &kept,
            Some(KEY),
            &mut buffer,
        );
        let wire: Vec<u8> = buffer.segments().flatten().copied().collect();
        assert_eq!(wire, masked(MessageKind::Binary, &large));
        // Within a message sent in fragments, the encoder writes a
        // continuation, and the payload is given after it.
        let mut encoder = Encoder::new(Role::Server);
        let _ = encoder.data(MessageKind::Binary, false, 0, None);
        let mut buffer = BodyBuffer::new();
        session::write_message(&mut encoder, &kept, None, &mut buffer);
        let segments: Vec<&[u8]> = buffer.segments().collect();
        assert_eq!(segments.len(), 2);
        assert_eq!(segments[0][0], 0x80);
        assert_eq!(segments[1], &large[..]);
    }
}

#[test]
fn an_assembled_message_without_room_before_it_for_a_header_is_given_after_one() {
    // Gathered at the input's front, with nothing consumed before it, its
    // payload is shared, and its header kept with the payload's first bytes
    // in a block of their own, which is given before the rest of the
    // payload, neither copied for each connection.
    let large = payload(64 * 1024);
    let wire = [
        frame(Some(MessageKind::Binary), false, &large[..1000]),
        frame(None, true, &large[1000..]),
    ]
    .concat();
    let mut decoder = Decoder::new(Role::Server);
    decoder.input().extend(&wire);
    let message = decoder.next_message().unwrap().unwrap();
    let address = message.payload().unwrap().as_ptr();
    let kept = message.into_owned();
    assert_eq!(kept.payload().unwrap().as_ptr(), address);
    let segments = written(&kept);
    assert_eq!(segments.len(), 2);
    let header = [0x82, 127, 0, 0, 0, 0, 0, 1, 0, 0];
    assert_eq!(segments[0].len(), header.len() + 1025);
    assert!(segments[0].starts_with(&header));
    assert!(segments.concat()[header.len()..] == large[..]);
    // The same block for every connection.
    let mut first = BodyBuffer::new();
    let mut second = BodyBuffer::new();
    session::write_message(&mut Encoder::new(Role::Server), &kept, None, &mut first);
    session::write_message(&mut Encoder::new(Role::Server), &kept, None, &mut second);
    assert_eq!(
        first.segments().next().unwrap().as_ptr(),
        second.segments().next().unwrap().as_ptr()
    );
    // The rest of the payload is given where it arrived.
    assert_eq!(
        first.segments().nth(1).unwrap().as_ptr(),
        address.wrapping_add(1025)
    );
    // A client, masking, copies it after a header of its own.
    let mut buffer = BodyBuffer::new();
    session::write_message(
        &mut Encoder::new(Role::Client),
        &kept,
        Some(KEY),
        &mut buffer,
    );
    let wire: Vec<u8> = buffer.segments().flatten().copied().collect();
    assert!(wire == masked(MessageKind::Binary, &large));
    // With a message consumed before it, there is room.
    let mut decoder = Decoder::new(Role::Server);
    decoder
        .input()
        .extend(&[masked(MessageKind::Text, b"first"), wire].concat());
    assert!(decoder.next_message().unwrap().is_some());
    let kept = decoder.next_message().unwrap().unwrap().into_owned();
    assert_eq!(written(&kept).len(), 1);
}

#[test]
fn an_owned_message_without_a_header_before_it_is_given_after_one() {
    // Text whose input had no room before it for a header: fenced, shared,
    // and given after the header.
    let large = payload(4096);
    let mut decoder = Decoder::new(Role::Client);
    let mut input = decoder.input();
    let wire = [&[0x82, 126, 0x10, 0x00][..], &large].concat();
    input.extend(&wire);
    let message = decoder.next_message().unwrap().unwrap();
    let address = message.payload().unwrap().as_ptr();
    let kept = message.into_owned();
    assert_eq!(kept.payload().unwrap().as_ptr(), address);
    assert_eq!(written(&kept).concat(), wire);
    // Copied from anywhere, it is copied with the header before it, and
    // given as one piece.
    let kept = Message::Binary(Bytes::from(&large[..])).into_owned();
    let segments = written(&kept);
    assert_eq!(segments, std::slice::from_ref(&wire));
    assert_eq!(received(&segments.concat()), kept);
    // Small, it is copied after the header.
    let text = Message::Text("hi".into());
    assert_eq!(written(&text), [vec![0x81, 2, b'h', b'i']]);
    assert_eq!(written(&text.into_owned()), [vec![0x81, 2, b'h', b'i']]);
}

#[test]
fn control_frames_and_unchecked_text_are_sent_and_kept() {
    let ping = Message::Ping(b"!");
    assert_eq!(written(&ping), [vec![0x89, 1, b'!']]);
    assert_eq!(received(&written(&ping).concat()), ping);
    let pong = Message::Pong(&[1, 2]);
    assert_eq!(received(&written(&pong).concat()), pong);
    assert_eq!(received(&written(&pong.into_owned()).concat()), pong);
    let close = Message::Close(Some(CloseFrame {
        code: CloseCode::GOING_AWAY,
        reason: "bye",
    }));
    assert_eq!(
        written(&close),
        [vec![0x88, 5, 0x03, 0xe9, b'b', b'y', b'e']]
    );
    assert_eq!(written(&close.into_owned()), written(&close));
    assert_eq!(received(&written(&close).concat()), close);
    assert_eq!(written(&Message::Close(None)), [vec![0x88, 0]]);
    assert_eq!(Message::Close(None).into_owned(), Message::Close(None));
    // A client masks a close frame's payload.
    let mut buffer = BodyBuffer::new();
    session::write_message(
        &mut Encoder::new(Role::Client),
        &close,
        Some(KEY),
        &mut buffer,
    );
    let wire: Vec<u8> = buffer.segments().flatten().copied().collect();
    let mut decoder = Decoder::new(Role::Server);
    decoder.input().extend(&wire);
    assert_eq!(decoder.next_message().unwrap().unwrap(), close);
    // Unchecked text is sent as text.
    let text = Message::UncheckedText(b"ok".into());
    assert_eq!(written(&text), [vec![0x81, 2, b'o', b'k']]);
    assert_eq!(text.into_owned().kind(), Some(MessageKind::Text));
    assert_eq!(close.kind(), None);
    assert_eq!(close.payload(), None);
    assert_eq!(close.into_owned().payload(), None);
    // Control frames and close frames found are kept by copy.
    let mut decoder = Decoder::new(Role::Client);
    decoder
        .input()
        .extend(&[0x89, 2, b'h', b'i', 0x88, 4, 0x03, 0xe8, b'o', b'k']);
    let ping = decoder.next_message().unwrap().unwrap().into_owned();
    assert_eq!(ping, Message::Ping(b"hi"));
    let close = decoder.next_message().unwrap().unwrap().into_owned();
    let Message::Close(Some(frame)) = close.as_message() else {
        panic!("a close frame");
    };
    assert_eq!((frame.code, frame.reason), (CloseCode::NORMAL, "ok"));
}

#[test]
fn bytes_and_text_read_and_compare_as_what_they_hold() {
    let bytes = Bytes::from(&[1u8, 2, 3]);
    assert_eq!(bytes, [1, 2, 3]);
    assert_eq!(bytes, &[1, 2, 3]);
    assert_eq!(bytes, &[1u8, 2, 3][..]);
    assert_eq!(bytes, vec![1, 2, 3]);
    assert_eq!(bytes, [1u8, 2, 3][..]);
    assert_eq!(bytes.as_ref(), [1, 2, 3]);
    assert_eq!(bytes.as_bytes(), [1, 2, 3]);
    assert_eq!(format!("{bytes:?}"), "[1, 2, 3]");
    let hasher = RandomState::new();
    assert_eq!(
        hasher.hash_one(bytes),
        hasher.hash_one(Bytes::from(&[1u8, 2, 3]))
    );
    let text = Text::from("héllo");
    assert_eq!(text, "héllo");
    assert_eq!(text, *"héllo");
    assert_eq!(text, String::from("héllo"));
    assert_eq!(text.as_ref(), "héllo");
    assert_eq!(text.as_bytes(), "héllo".as_bytes());
    assert_eq!(&*text, "héllo");
    assert_eq!(format!("{text} {text:?}"), "héllo \"héllo\"");
    let kept = Message::Text(text).into_owned();
    assert_eq!(kept, Message::Text(text));
    assert_ne!(kept.payload().unwrap().as_ptr(), text.as_bytes().as_ptr());
}

#[test]
fn a_large_message_the_input_does_not_fence_is_copied() {
    // Less than half the input's storage, which a read size of 64 KiB made.
    let mut decoder = Decoder::new(Role::Server).with_read_size(64 * 1024);
    let wire = masked(MessageKind::Binary, &payload(1000));
    let mut input = decoder.input();
    let spare = input.spare_up_to(usize::MAX);
    assert_eq!(spare.len(), 64 * 1024);
    spare[..wire.len()].copy_from_slice(&wire);
    input.filled(wire.len());
    let Some(message) = decoder.next_message().unwrap() else {
        panic!("a message");
    };
    let address = message.payload().unwrap().as_ptr();
    let kept = message.into_owned();
    assert_ne!(kept.payload().unwrap().as_ptr(), address);
    // Sent, it is copied after its header.
    let segments = written(&kept);
    assert_eq!(segments.len(), 1);
    assert_eq!(segments[0].len(), 1004);
}

#[test]
fn the_encoder_writes_the_header_of_any_message() {
    let large = payload(4096);
    let message = Message::Binary(Bytes::from(&large[..]));
    let header = Encoder::new(Role::Server).message(&message, None);
    assert_eq!(header.as_ref(), [0x82, 126, 0x10, 0x00]);
    let kept = message.into_owned();
    let header = Encoder::new(Role::Server).message(&kept, None);
    assert_eq!(header.as_ref(), [0x82, 126, 0x10, 0x00]);
    let text = Message::Text("hi".into()).into_owned();
    assert_eq!(
        Encoder::new(Role::Server).message(&text, None).as_ref(),
        [0x81, 2]
    );
}

#[test]
fn a_message_in_one_frame_after_a_control_frame_is_shared_when_it_reaches_the_floor() {
    // Found by the general path, at least the input's floor, it is shared
    // with the header written before it, and sent in one piece; shorter, it
    // is copied.
    for (length, shared) in [(48 * 1024, true), (1000, false)] {
        let large = payload(length);
        let wire = [frame_ping(), masked(MessageKind::Binary, &large)].concat();
        // Read into storage of 64 KiB, whose floor is 32 KiB.
        let mut decoder = Decoder::new(Role::Server).with_read_size(64 * 1024);
        let mut input = decoder.input();
        let spare = input.spare_up_to(usize::MAX);
        assert_eq!(spare.len(), 64 * 1024);
        spare[..wire.len()].copy_from_slice(&wire);
        input.filled(wire.len());
        assert_eq!(decoder.next_message().unwrap(), Some(Message::Ping(b"!")));
        let message = decoder.next_message().unwrap().unwrap();
        let address = message.payload().unwrap().as_ptr();
        let kept = message.into_owned();
        assert_eq!(kept.payload().unwrap().as_ptr() == address, shared);
        assert_eq!(kept, Message::Binary(Bytes::from(&large[..])));
        assert_eq!(written(&kept).len(), 1);
    }
}

// A client's masked ping of one byte.
fn frame_ping() -> Vec<u8> {
    let mut frame = vec![0x89, 0x81];
    frame.extend(KEY);
    frame.push(b'!' ^ KEY[0]);
    frame
}

#[test]
fn a_message_without_its_header_before_it_is_given_to_each_connection_without_a_copy() {
    // Assembled at the input's front, with nothing before it: the header and
    // first 1025 bytes kept apart once, or all of it, when the rest would be
    // short enough for a body buffer to copy, and the same pieces given to
    // every connection.
    for length in [1025, 1026, 1500, 2049, 2050, 4096] {
        let large = payload(length);
        let wire = [
            frame(Some(MessageKind::Binary), false, &large[..600]),
            frame(None, true, &large[600..]),
        ]
        .concat();
        let mut decoder = Decoder::new(Role::Server);
        decoder.input().extend(&wire);
        let kept = decoder.next_message().unwrap().unwrap().into_owned();
        let mut buffers = [BodyBuffer::new(), BodyBuffer::new()];
        for buffer in &mut buffers {
            session::write_message(&mut Encoder::new(Role::Server), &kept, None, buffer);
        }
        let [first, second] = &buffers;
        let pieces = |buffer: &BodyBuffer| -> Vec<(*const u8, usize)> {
            buffer
                .segments()
                .map(|segment| (segment.as_ptr(), segment.len()))
                .collect()
        };
        assert_eq!(pieces(first), pieces(second), "{length}");
        assert_eq!(pieces(first).len(), if length <= 2049 { 1 } else { 2 });
        let sent: Vec<u8> = first.segments().flatten().copied().collect();
        assert_eq!(received(&sent), kept);
        assert_eq!(kept.payload().unwrap(), large);
    }
}

#[test]
fn a_kept_message_ending_a_fragmented_one_is_given_after_its_continuation() {
    // Sent as the last fragment of a message the encoder is continuing, its
    // header is a continuation's, not the one kept with it, which is left
    // alone: given after that header, the payload not copied.
    for (wire, length) in [
        (
            [
                frame(Some(MessageKind::Binary), false, &payload(4096)[..600]),
                frame(None, true, &payload(4096)[600..]),
            ]
            .concat(),
            4096,
        ),
        (masked(MessageKind::Binary, &payload(4096)), 4096),
    ] {
        let mut decoder = Decoder::new(Role::Server);
        decoder.input().extend(&wire);
        let kept = decoder.next_message().unwrap().unwrap().into_owned();
        let mut encoder = Encoder::new(Role::Server);
        let mut buffer = BodyBuffer::new();
        let first = encoder.data(MessageKind::Binary, false, 3, None);
        buffer.extend(first.as_ref());
        buffer.extend(b"abc");
        session::write_message(&mut encoder, &kept, None, &mut buffer);
        let sent: Vec<u8> = buffer.segments().flatten().copied().collect();
        let mut client = Decoder::new(Role::Client);
        client.input().extend(&sent);
        let received = client.next_message().unwrap().unwrap();
        assert_eq!(received.payload().unwrap().len(), 3 + length);
        assert_eq!(&received.payload().unwrap()[3..], kept.payload().unwrap());
        assert!(
            buffer
                .segments()
                .any(|segment| segment.as_ptr() == kept.payload().unwrap().as_ptr())
        );
    }
}

#[test]
fn a_message_an_application_builds_is_given_to_each_connection_as_one_piece() {
    // Kept from the application's own bytes, a large message is copied once
    // with the header a server sends it with, and every connection is given
    // that one piece; a small one is copied after its header.
    // Text as long as the binary, both sides of the header's 4 and 10 bytes.
    for length in [513, 1024, 1025, 2050, 65535, 65536, 1 << 20] {
        let large = payload(length);
        let text = "é".repeat(length / 2) + if length % 2 == 1 { "a" } else { "" };
        assert_eq!(text.len(), length);
        for message in [
            Message::Binary(Bytes::from(&large[..])),
            Message::Text(Text::from(&text[..])),
        ] {
            let kept = message.into_owned();
            assert_eq!(kept, message);
            let mut buffers = [BodyBuffer::new(), BodyBuffer::new()];
            for buffer in &mut buffers {
                session::write_message(&mut Encoder::new(Role::Server), &kept, None, buffer);
            }
            let [first, second] = &buffers;
            let pieces = |buffer: &BodyBuffer| -> Vec<(*const u8, usize)> {
                buffer
                    .segments()
                    .map(|segment| (segment.as_ptr(), segment.len()))
                    .collect()
            };
            if kept.payload().unwrap().len() > 1024 {
                assert_eq!(pieces(first), pieces(second), "{length}");
                assert_eq!(pieces(first).len(), 1);
            }
            let sent: Vec<u8> = first.segments().flatten().copied().collect();
            assert_eq!(received(&sent), kept);
            assert_eq!(kept.clone().into_payload(), *kept.payload().unwrap());
        }
    }
}

#[test]
fn a_message_made_from_an_applications_buffer_is_adopted_and_given_without_a_copy() {
    // Adopted from 512 bytes, without a copy, and copied below; over 1 KiB,
    // given to every connection as the same pieces, the block of its header
    // and first bytes, whole up to 2049 bytes, and the rest; received as it
    // was sent, by a server and masked by a client.
    for length in [16, 511, 512, 1024, 1025, 2049, 2050, 65535, 65536, 1 << 20] {
        let bytes = payload(length);
        let text = "é".repeat(length / 2) + if length % 2 == 1 { "a" } else { "" };
        let (bytes_at, text_at) = (bytes.as_ptr(), text.as_ptr());
        let adopted = [
            (OwnedMessage::binary(bytes.clone()), None),
            (OwnedMessage::binary(bytes), Some(bytes_at)),
            (OwnedMessage::text(text.clone()), None),
            (OwnedMessage::text(text), Some(text_at)),
        ];
        for (message, at) in adopted {
            let expected: Vec<u8> = message.payload().unwrap().to_vec();
            match message.kind() {
                Some(MessageKind::Text) => {
                    assert!(matches!(message.as_message(), Message::Text(_)))
                }
                _ => assert!(matches!(message.as_message(), Message::Binary(_))),
            }
            if let Some(at) = at {
                assert_eq!(
                    message.payload().unwrap().as_ptr() == at,
                    length >= 512,
                    "{length}"
                );
            }
            let mut buffers = [BodyBuffer::new(), BodyBuffer::new()];
            for buffer in &mut buffers {
                session::write_message(&mut Encoder::new(Role::Server), &message, None, buffer);
            }
            let [first, second] = &buffers;
            let pieces = |buffer: &BodyBuffer| -> Vec<(*const u8, usize)> {
                buffer
                    .segments()
                    .map(|segment| (segment.as_ptr(), segment.len()))
                    .collect()
            };
            if length > 1024 {
                assert_eq!(pieces(first), pieces(second), "{length}");
                assert_eq!(pieces(first).len(), if length <= 2049 { 1 } else { 2 });
            }
            let sent: Vec<u8> = first.segments().flatten().copied().collect();
            assert_eq!(received(&sent), message);
            assert_eq!(received(&sent).payload().unwrap(), &expected[..]);
            let mut masked = BodyBuffer::new();
            session::write_message(
                &mut Encoder::new(Role::Client),
                &message,
                Some(KEY),
                &mut masked,
            );
            let wire: Vec<u8> = masked.segments().flatten().copied().collect();
            let mut server = Decoder::new(Role::Server).with_message_size_limit(usize::MAX);
            server.input().extend(&wire);
            assert_eq!(message, server.next_message().unwrap().unwrap());
            let clone = message.clone();
            assert_eq!(
                clone.payload().unwrap().as_ptr(),
                message.payload().unwrap().as_ptr()
            );
            assert_eq!(message.into_payload(), expected[..]);
        }
    }
}

#[test]
fn adopted_buffers_of_every_owner_are_sent_as_they_are() {
    use base_buffer::SharedBytes;
    // Empty, static, boxed, and a range of a larger block, each received as
    // sent; large, the piece after the block is the adopted bytes themselves.
    assert_eq!(
        received(&written(&OwnedMessage::binary(Vec::new())).concat()),
        Message::Binary((&[][..]).into())
    );
    assert_eq!(
        received(&written(&OwnedMessage::text(String::new())).concat()),
        Message::Text("".into())
    );
    static BYTES: [u8; 4096] = [9; 4096];
    let block = SharedBytes::from(payload(70_000));
    let range = block.range(1000..5096);
    let boxed = payload(3000).into_boxed_slice();
    let boxed_at = boxed.as_ptr();
    for (message, at) in [
        (OwnedMessage::binary(&BYTES[..]), BYTES.as_ptr()),
        (OwnedMessage::binary(boxed), boxed_at),
        (OwnedMessage::binary(range.clone()), range.as_ptr()),
    ] {
        let mut buffer = BodyBuffer::new();
        session::write_message(&mut Encoder::new(Role::Server), &message, None, &mut buffer);
        let pieces: Vec<&[u8]> = buffer.segments().collect();
        assert_eq!(pieces.len(), 2);
        assert_eq!(pieces[1].as_ptr(), at.wrapping_add(1025));
        let sent: Vec<u8> = pieces.concat();
        assert_eq!(received(&sent), message);
    }
    drop(block);
    // Sent as the last fragment of a message the encoder is continuing, then
    // whole, by the same encoder, and the other way about: the whole send
    // uses the block, in one piece up to 2049 bytes and before the rest
    // above, and the continuation never does, whether or not it is built.
    for length in [1025, 2049, 2050, 70_000] {
        let text = "é".repeat(length / 2) + if length % 2 == 1 { "a" } else { "" };
        let whole = if length <= 2049 { 1 } else { 2 };
        for continuation_first in [true, false] {
            let message = OwnedMessage::text(text.clone());
            let mut encoder = Encoder::new(Role::Server);
            let mut buffer = BodyBuffer::new();
            let continue_with = |encoder: &mut Encoder, buffer: &mut BodyBuffer| {
                let first = encoder.data(MessageKind::Text, false, 3, None);
                buffer.extend(first.as_ref());
                buffer.extend(b"abc");
                session::write_message(encoder, &message, None, buffer);
            };
            if continuation_first {
                continue_with(&mut encoder, &mut buffer);
            }
            let before = buffer.segments().count();
            session::write_message(&mut encoder, &message, None, &mut buffer);
            assert_eq!(buffer.segments().count() - before, whole);
            if !continuation_first {
                continue_with(&mut encoder, &mut buffer);
            }
            let sent: Vec<u8> = buffer.segments().flatten().copied().collect();
            let mut client = Decoder::new(Role::Client).with_message_size_limit(usize::MAX);
            client.input().extend(&sent);
            let continued_text = String::from("abc") + &text;
            let continued = Message::Text(continued_text.as_str().into());
            if continuation_first {
                assert_eq!(client.next_message().unwrap().unwrap(), continued);
                assert_eq!(message, client.next_message().unwrap().unwrap());
            } else {
                assert_eq!(message, client.next_message().unwrap().unwrap());
                assert_eq!(client.next_message().unwrap().unwrap(), continued);
            }
        }
    }
}
