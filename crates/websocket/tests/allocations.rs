// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The codec allocates nothing per frame in steady state: decoding pieces and
//! whole messages, assembled or borrowed, and encoding headers and close
//! payloads. Only the chunks the test itself builds allocate.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};

use base_http_websocket::wire::{
    CloseCode, ClosePayload, ControlKind, Decoder, Encoder, Event, Message, MessageKind, Role,
    apply_mask,
};

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

// Counts this thread's allocations, so that tests running beside it do not
// disturb the count.
struct Counting;

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.with(|count| count.set(count.get() + 1));
        unsafe { System.alloc(layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        ALLOCATIONS.with(|count| count.set(count.get() + 1));
        unsafe { System.realloc(pointer, layout, size) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn allocations() -> usize {
    ALLOCATIONS.with(Cell::get)
}

#[test]
fn the_counter_counts() {
    let before = allocations();
    drop(std::hint::black_box(vec![0u8; 1]));
    assert_eq!(allocations(), before + 1);
}

const KEY: [u8; 4] = [9, 8, 7, 6];

// A client's masked frame.
fn frame(encoder: &mut Encoder, kind: MessageKind, last: bool, payload: &[u8]) -> Vec<u8> {
    let header = encoder.data(kind, last, payload.len(), Some(KEY));
    let mut frame = header.as_ref().to_vec();
    let start = frame.len();
    frame.extend_from_slice(payload);
    apply_mask(&mut frame[start..], KEY, 0);
    frame
}

// Chunks of single-frame messages, fragmented text and binary messages split
// between chunks, assembled in turn in one buffer, and control frames, as a
// server receives them.
fn chunks() -> Vec<Vec<u8>> {
    let mut encoder = Encoder::new(Role::Client);
    let mut first = frame(&mut encoder, MessageKind::Text, true, "héllo".as_bytes());
    first.extend(frame(&mut encoder, MessageKind::Binary, true, &[1; 300]));
    first.extend(frame(&mut encoder, MessageKind::Text, false, b"frag"));
    let mut ping = encoder
        .control(ControlKind::Ping, 4, Some(KEY))
        .as_ref()
        .to_vec();
    let start = ping.len();
    ping.extend_from_slice(b"ping");
    apply_mask(&mut ping[start..], KEY, 0);
    first.extend(&ping[..3]);
    let mut second = ping[3..].to_vec();
    second.extend(frame(&mut encoder, MessageKind::Text, true, b"mented"));
    second.extend(frame(&mut encoder, MessageKind::Binary, false, &[2; 100]));
    let mut third = frame(&mut encoder, MessageKind::Binary, true, &[3; 50]);
    third.extend(frame(
        &mut encoder,
        MessageKind::Text,
        false,
        "zwei".as_bytes(),
    ));
    third.extend(frame(
        &mut encoder,
        MessageKind::Text,
        true,
        "drei".as_bytes(),
    ));
    vec![first, second, third]
}

#[test]
fn decoding_in_steady_state_allocates_nothing_per_frame() {
    let rounds = 100;
    let input: Vec<Vec<Vec<u8>>> = (0..rounds + 1).map(|_| chunks()).collect();
    // By message, by piece, and switching between the two, which hands a
    // partly assembled message over as a piece; chunks given borrowed, which
    // are copied into the decoder's input, and owned, which it adopts when it
    // holds nothing unread.
    for (reading, owned) in [
        ("messages", false),
        ("pieces", false),
        ("mixed", false),
        ("messages", true),
        ("pieces", true),
        ("mixed", true),
    ] {
        let mut input = input.clone().into_iter();
        let mut decoder = Decoder::new(Role::Server);
        let read = |decoder: &mut Decoder, chunks: Vec<Vec<u8>>| {
            let mut count = 0;
            let mut by_message = reading != "pieces";
            for chunk in chunks {
                if owned {
                    decoder.input().adopt(chunk);
                } else {
                    decoder.input().extend(&chunk);
                }
                loop {
                    let more = if by_message {
                        let message = decoder.next_message().unwrap();
                        assert!(!matches!(message, Some(Message::Close(_))));
                        message.is_some()
                    } else {
                        let event = decoder.next_event().unwrap();
                        assert!(!matches!(event, Some(Event::Close(_))));
                        event.is_some()
                    };
                    if !more {
                        break;
                    }
                    count += 1;
                    if reading == "mixed" {
                        by_message = !by_message;
                    }
                }
            }
            count
        };
        // The first round grows the input.
        read(&mut decoder, input.next().unwrap());
        let before = allocations();
        let mut count = 0;
        for chunks in input {
            count += read(&mut decoder, chunks);
        }
        // Dropping each chunk deallocates, which is not counted. A chunk
        // adopted costs the handle that shares it, and the next chunk copied
        // after it a block, since the vector has no room: per chunk, never
        // per frame.
        let allocated = allocations() - before;
        if owned {
            assert!(
                allocated <= rounds * 3 * 2,
                "reading {reading} owned: {allocated}"
            );
        } else {
            assert_eq!(allocated, 0, "reading {reading}");
        }
        assert!(count >= rounds * 6);
    }
}

#[test]
fn encoding_allocates_nothing() {
    let mut encoder = Encoder::new(Role::Client);
    let mut payload = vec![0; 1024];
    let before = allocations();
    for _ in 0..100 {
        let header = encoder.data(MessageKind::Binary, true, payload.len(), Some(KEY));
        apply_mask(&mut payload, KEY, 0);
        let mut close = ClosePayload::new(CloseCode::GOING_AWAY, "bye");
        let control = encoder.control(ControlKind::Close, close.as_ref().len(), Some(KEY));
        apply_mask(close.as_mut(), KEY, 0);
        assert!(header.as_ref().len() + control.as_ref().len() > 0);
    }
    assert_eq!(allocations(), before);
}

#[test]
fn fan_out_of_a_large_owned_message_allocates_nothing_per_connection() {
    use base_http::body::BufferList;
    use base_http_websocket::{session, wire::OwnedMessage};
    // Sent unmasked to connections whose buffers are reused, each given the
    // header as its own data and the payload where the message holds it: no
    // allocation for any of them, built, adopted or continuing a message.
    let built = Message::Binary((&vec![7; 4096][..]).into()).into_owned();
    let adopted = OwnedMessage::binary(vec![9; 70_000]);
    let mut connections: Vec<(Encoder, BufferList)> = (0..4)
        .map(|_| (Encoder::new(Role::Server), BufferList::new()))
        .collect();
    for round in 0..3 {
        for message in [&built, &adopted] {
            let before = allocations();
            for (encoder, buffer) in &mut connections {
                session::write_message(encoder, message, None, buffer);
                assert_eq!(buffer.segments().count(), 2);
                buffer.clear();
            }
            if round > 0 {
                assert_eq!(allocations() - before, 0);
            }
        }
        // Several batched into one buffer before a write, each header kept
        // as own data between the payloads.
        let before = allocations();
        for (encoder, buffer) in &mut connections {
            for message in [&built, &adopted, &built] {
                session::write_message(encoder, message, None, buffer);
            }
            assert_eq!(buffer.segments().count(), 6);
            buffer.clear();
        }
        if round > 0 {
            assert_eq!(allocations() - before, 0);
        }
        // The last fragment of a message, after its first.
        let before = allocations();
        for (encoder, buffer) in &mut connections {
            let first = encoder.data(MessageKind::Binary, false, 3, None);
            buffer.extend(first.as_ref());
            buffer.extend(b"abc");
            session::write_message(encoder, &adopted, None, buffer);
            buffer.clear();
        }
        if round > 0 {
            assert_eq!(allocations() - before, 0);
        }
    }
}
