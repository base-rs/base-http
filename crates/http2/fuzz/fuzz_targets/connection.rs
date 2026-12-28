// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Feed a server connection arbitrary frames after the client preface, all
//! at once and in pieces whose sizes the input chooses: the connection must
//! never panic, and both must produce the same events and output.

#![no_main]

use base_buffer::StreamBuffer;
use base_http2::{Connection, Options, Role, frame::PREFACE};
use libfuzzer_sys::fuzz_target;
use std::time::Instant;

fn run(input: &[u8], pieces: &[u8], now: Instant) -> (String, Vec<u8>) {
    let mut connection = Connection::new(Role::Server, Options::default(), now);
    let mut buffer = StreamBuffer::new();
    let mut log = String::new();
    let mut rest = input;
    let mut sizes = pieces.iter().cycle();
    while !rest.is_empty() {
        let size = if pieces.is_empty() {
            rest.len()
        } else {
            (usize::from(*sizes.next().unwrap()) + 1).min(rest.len())
        };
        buffer.extend(&rest[..size]);
        rest = &rest[size..];
        let result = connection.receive(&mut buffer, now);
        while let Some(event) = connection.poll_event() {
            // Read every byte at once, returning its credit.
            if let base_http2::Event::Data { stream, data, .. } = &event {
                connection.release(*stream, data.len());
            }
            log.push_str(&format!("{event:?}\n"));
        }
        if result.is_err() {
            log.push_str(&format!("{result:?}\n"));
            break;
        }
    }
    let output = connection.output();
    let bytes = output.segments().flatten().copied().collect();
    (log, bytes)
}

fuzz_target!(|input: &[u8]| {
    let Some((&count, input)) = input.split_first() else {
        return;
    };
    let (pieces, frames) = input.split_at(usize::from(count % 16).min(input.len()));
    let mut stream = PREFACE.to_vec();
    stream.extend(frames);
    let now = Instant::now();
    let whole = run(&stream, &[], now);
    let split = run(&stream, pieces, now);
    assert_eq!(whole, split);
});
