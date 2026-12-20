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
        Bytes, CloseCode, CloseFrame, Decoder, Encoder, Message, MessageKind, Role, SharedBytes,
        Text, apply_mask,
    },
};

const KEY: [u8; 4] = [9, 8, 7, 6];

// A client's masked frame of `kind`.
fn masked(kind: MessageKind, payload: &[u8]) -> Vec<u8> {
    let header = Encoder::new(Role::Client).data(kind, true, payload.len(), Some(KEY));
    let mut frame = header.as_ref().to_vec();
    let start = frame.len();
    frame.extend(payload);
    apply_mask(&mut frame[start..], KEY, 0);
    frame
}

fn payload(length: usize) -> Vec<u8> {
    (0..length).map(|index| (index % 251) as u8).collect()
}

// Every segment of what `message` writes, as a server sends it.
fn written(message: &Message<'_>) -> Vec<Vec<u8>> {
    let mut buffer = BodyBuffer::new();
    session::write_message(&mut Encoder::new(Role::Server), message, None, &mut buffer);
    buffer.segments().map(<[u8]>::to_vec).collect()
}

// What a client receives from `wire`.
fn received(wire: &[u8]) -> Message<'static> {
    let mut decoder = Decoder::new(Role::Client).with_message_size_limit(usize::MAX);
    decoder.input().extend(wire);
    decoder.next_message().unwrap().unwrap().into_owned()
}

#[test]
fn an_owned_message_is_send_static_and_cloned_by_sharing() {
    fn sendable<T: Send + Sync + 'static>(_: &T) {}
    let message = Message::Binary(Bytes::from(payload(4096))).into_owned();
    sendable(&message);
    let clone = message.clone();
    assert_eq!(
        clone.payload().unwrap().as_ptr(),
        message.payload().unwrap().as_ptr()
    );
    assert_eq!(clone, message);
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
    assert_eq!(kept[1].1, Message::Binary(Bytes::from(large.clone())));
    assert_eq!(kept[2].1, Message::Text("after".into()));
}

#[test]
fn a_shared_message_is_sent_in_one_piece_with_the_header_written_before_it() {
    let large = payload(64 * 1024);
    let mut decoder = Decoder::new(Role::Server);
    decoder.input().extend(&masked(MessageKind::Binary, &large));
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
    // Its payload, given alone, leaves the header out.
    let payload = Bytes::from(large.clone()).into_shared();
    assert_eq!(payload, large[..]);
    let Message::Binary(bytes) = kept.clone() else {
        panic!("binary");
    };
    assert_eq!(bytes.into_shared(), large[..]);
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
    // Within a message sent in fragments, the encoder writes a continuation,
    // and the payload is given after it.
    let mut encoder = Encoder::new(Role::Server);
    let _ = encoder.data(MessageKind::Binary, false, 0, None);
    let mut buffer = BodyBuffer::new();
    session::write_message(&mut encoder, &kept, None, &mut buffer);
    let segments: Vec<&[u8]> = buffer.segments().collect();
    assert_eq!(segments.len(), 2);
    assert_eq!(segments[0][0], 0x80);
    assert_eq!(segments[1], &large[..]);
}

#[test]
fn a_message_given_owned_is_given_after_its_header() {
    let large = payload(4096);
    let message = Message::Binary(Bytes::from(SharedBytes::from(large.clone())));
    let segments = written(&message);
    assert_eq!(segments.len(), 2);
    assert_eq!(segments[1], large);
    assert_eq!(received(&segments.concat()), message);
    // Small, it is copied after the header.
    let message = Message::Text(Text::from(String::from("hi")));
    assert_eq!(written(&message), [vec![0x81, 2, b'h', b'i']]);
}

#[test]
fn control_frames_and_unchecked_text_are_sent_and_kept() {
    let ping = Message::Ping(b"!".into());
    assert_eq!(written(&ping), [vec![0x89, 1, b'!']]);
    assert_eq!(received(&written(&ping).concat()), ping);
    let pong = Message::Pong((&[1u8, 2][..]).into());
    assert_eq!(received(&written(&pong).concat()), pong);
    let close = Message::Close(Some(CloseFrame {
        code: CloseCode::GOING_AWAY,
        reason: "bye".into(),
    }));
    assert_eq!(
        written(&close),
        [vec![0x88, 5, 0x03, 0xe9, b'b', b'y', b'e']]
    );
    assert_eq!(received(&written(&close).concat()), close);
    assert_eq!(written(&Message::Close(None)), [vec![0x88, 0]]);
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
    assert_eq!(text.kind(), Some(MessageKind::Text));
    assert_eq!(close.kind(), None);
    assert_eq!(close.payload(), None);
    // Control frames and close frames found are kept by copy.
    let mut decoder = Decoder::new(Role::Client);
    decoder
        .input()
        .extend(&[0x89, 2, b'h', b'i', 0x88, 4, 0x03, 0xe8, b'o', b'k']);
    let ping = decoder.next_message().unwrap().unwrap().into_owned();
    assert_eq!(ping, Message::Ping(b"hi".into()));
    let close = decoder.next_message().unwrap().unwrap().into_owned();
    let Message::Close(Some(frame)) = close else {
        panic!("a close frame");
    };
    assert_eq!(
        (frame.code, frame.reason.as_str()),
        (CloseCode::NORMAL, "ok")
    );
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
    assert_eq!(format!("{bytes:?}"), "[1, 2, 3]");
    let owned = bytes.clone().into_owned();
    assert_eq!(owned, bytes);
    assert_ne!(owned.as_ptr(), bytes.as_ptr());
    let hasher = RandomState::new();
    assert_eq!(hasher.hash_one(&bytes), hasher.hash_one(&owned));
    let text = Text::from("héllo");
    assert_eq!(text, "héllo");
    assert_eq!(text, *"héllo");
    assert_eq!(text, String::from("héllo"));
    assert_eq!(text.as_ref(), "héllo");
    assert_eq!(text.as_bytes(), "héllo".as_bytes());
    assert_eq!(format!("{text} {text:?}"), "héllo \"héllo\"");
    assert_eq!(text.clone().into_owned(), text);
    assert_eq!(text.into_bytes(), "héllo".as_bytes());
    let frame = CloseFrame {
        code: CloseCode::NORMAL,
        reason: "done".into(),
    }
    .into_owned();
    assert_eq!(frame.reason, "done");
    // A message borrowed from the input and kept, small, is copied.
    let mut decoder = Decoder::new(Role::Client);
    decoder.input().extend(&[0x82, 3, 1, 2, 3]);
    let Some(Message::Binary(found)) = decoder.next_message().unwrap() else {
        panic!("binary");
    };
    assert_eq!(found.clone().into_shared(), [1, 2, 3]);
    assert_eq!(Bytes::from(&[4u8][..]).into_shared(), [4]);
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
    let Some(Message::Binary(found)) = decoder.next_message().unwrap() else {
        panic!("binary");
    };
    let address = found.as_ptr();
    let kept = found.clone().into_owned();
    assert_ne!(kept.as_ptr(), address);
    assert_ne!(found.into_shared().as_ptr(), address);
    // Sent, it is given after its header.
    let segments = written(&Message::Binary(kept));
    assert_eq!(segments.len(), 1);
    assert_eq!(segments[0].len(), 1004);
}
