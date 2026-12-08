// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The `wire` codec's microbenchmark: decoding throughput per frame size,
//! masked and not, read as pieces and as messages; encoding headers; and
//! unmasking against fastwebsockets' and a byte-at-a-time loop.
//!
//! Each case prints one JSON line. Run it pinned to one CPU:
//! `taskset -c 3 target/release/codec [SECONDS_PER_CASE [FILTER]]`, where
//! the filter selects cases by a part of their name, size and masking, as
//! `"decode-message 64 masked"`.
use std::{
    hint::black_box,
    time::{Duration, Instant},
};

use base_http_websocket::wire::{Decoder, Encoder, Event, Message, MessageKind, Role, apply_mask};

const KEY: [u8; 4] = [0x37, 0xfa, 0x21, 0x3d];
// A transport read, as the chunks a session receives.
const CHUNK: usize = 64 * 1024;
const SIZES: [usize; 8] = [2, 16, 64, 125, 1024, 4096, 65536, 1 << 20];

// One frame as a client (masked) or a server sends it.
fn frame(size: usize, masked: bool) -> Vec<u8> {
    let mut encoder = Encoder::new(if masked { Role::Client } else { Role::Server });
    let payload: Vec<u8> = (0..size).map(|index| index as u8).collect();
    let header = encoder.data(MessageKind::Binary, true, size, masked.then_some(KEY));
    let mut frame = header.as_ref().to_vec();
    let start = frame.len();
    frame.extend(payload);
    if masked {
        apply_mask(&mut frame[start..], KEY, 0);
    }
    frame
}

// Enough frames, cut into transport-sized chunks, that a round takes a while.
fn chunks(frame: &[u8], bytes: usize) -> Vec<Vec<u8>> {
    let count = bytes.div_ceil(frame.len());
    let stream: Vec<u8> = frame.repeat(count);
    stream.chunks(CHUNK).map(<[u8]>::to_vec).collect()
}

// Run a case only when its name, size and masking contain the filter, as
// `decode-message 64 masked`.
fn selected(case: &str, size: usize, masked: bool) -> bool {
    let filter = std::env::args().nth(2).unwrap_or_default();
    let masking = if masked { "masked" } else { "unmasked" };
    format!("{case} {size} {masking}").contains(&filter)
}

fn report(case: &str, size: usize, masked: bool, frames: u64, bytes: u64, elapsed: Duration) {
    let seconds = elapsed.as_secs_f64();
    println!(
        "{{\"case\":\"{case}\",\"size\":{size},\"masked\":{masked},\"ns_per_frame\":{:.2},\"gib_per_second\":{:.3}}}",
        seconds * 1e9 / frames as f64,
        bytes as f64 / seconds / (1u64 << 30) as f64,
    );
}

// Decode rounds of `input` until `budget` passes, by pieces or by messages.
fn decode(size: usize, masked: bool, by_message: bool, budget: Duration) {
    let case = if by_message {
        "decode-message"
    } else {
        "decode-event"
    };
    if !selected(case, size, masked) {
        return;
    }
    let frame = frame(size, masked);
    let input = chunks(&frame, 32 << 20);
    let role = if masked { Role::Server } else { Role::Client };
    let (mut frames, mut bytes, mut elapsed) = (0u64, 0u64, Duration::ZERO);
    while elapsed < budget {
        // Copying the input is not timed: a transport gives fresh chunks.
        let round = input.clone();
        let mut decoder = Decoder::new(role);
        let start = Instant::now();
        for chunk in round {
            decoder.push(chunk);
            if by_message {
                while let Some(message) = decoder.next_message().unwrap() {
                    if let Message::Binary(payload) = message {
                        black_box(payload);
                        frames += 1;
                    }
                }
            } else {
                while let Some(event) = decoder.next_event().unwrap() {
                    if let Event::Data(data) = event {
                        black_box(data.payload);
                        frames += u64::from(data.frame_end);
                    }
                }
            }
        }
        elapsed += start.elapsed();
        bytes += (input.len() * CHUNK) as u64;
    }
    report(case, size, masked, frames, bytes, elapsed);
}

fn encode(budget: Duration) {
    if !selected("encode-header", 0, true) {
        return;
    }
    let mut encoder = Encoder::new(Role::Client);
    let (mut frames, mut elapsed) = (0u64, Duration::ZERO);
    while elapsed < budget {
        let start = Instant::now();
        for size in 0..100_000usize {
            black_box(encoder.data(MessageKind::Binary, true, black_box(size), Some(KEY)));
        }
        elapsed += start.elapsed();
        frames += 100_000;
    }
    report("encode-header", 0, true, frames, 0, elapsed);
}

fn unmask(size: usize, budget: Duration) {
    let mut buffer = vec![0u8; size];
    let byte_loop = |buffer: &mut [u8]| {
        for (index, byte) in buffer.iter_mut().enumerate() {
            *byte ^= KEY[index % 4];
        }
    };
    type Unmask<'a> = &'a dyn Fn(&mut [u8]);
    let cases: [(&str, Unmask); 3] = [
        ("unmask-base", &|buffer| apply_mask(buffer, KEY, 0)),
        ("unmask-fastwebsockets", &|buffer| {
            fastwebsockets::unmask(buffer, KEY)
        }),
        ("unmask-byte-loop", &byte_loop),
    ];
    for (case, unmask) in cases {
        if !selected(case, size, true) {
            continue;
        }
        let (mut rounds, mut elapsed) = (0u64, Duration::ZERO);
        while elapsed < budget {
            let start = Instant::now();
            for _ in 0..1000 {
                unmask(black_box(&mut buffer));
            }
            elapsed += start.elapsed();
            rounds += 1000;
        }
        report(case, size, true, rounds, rounds * size as u64, elapsed);
    }
}

fn main() {
    let seconds: f64 = std::env::args()
        .nth(1)
        .map(|seconds| seconds.parse().expect("seconds per case"))
        .unwrap_or(1.0);
    let budget = Duration::from_secs_f64(seconds);
    for size in SIZES {
        for masked in [true, false] {
            for by_message in [false, true] {
                decode(size, masked, by_message, budget);
            }
        }
    }
    encode(budget);
    for size in [64, 4096, 65536] {
        unmask(size, budget);
    }
}
